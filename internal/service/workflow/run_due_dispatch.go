// INPUT: Exact due durable dispatch targets and their immutable canonical Room request envelopes.
// OUTPUT: Fenced outbox redispatch, node-start projection, and the next canonical recovery deadline.
// POS: Workflow crash-recovery stage that consumes durable dispatch truth without rerunning workflow scripts.
package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

const (
	workflowDurableDispatchRecoverySource        = "durable_dispatch_recovery"
	workflowDurableDispatchRecoveryBackoff       = 30 * time.Second
	workflowAcceptedDispatchVerificationInterval = 30 * time.Second
)

// DueDispatchReconcileResult summarizes one bounded durable dispatch recovery batch.
type DueDispatchReconcileResult struct {
	TargetCount  int
	ResumedCount int
	NextDueAt    *time.Time
}

// ReconcileDueDispatches consumes exact due Room-backed outbox entries without re-evaluating definitions or scripts.
func (s *Service) ReconcileDueDispatches(ctx context.Context, limit int) (DueDispatchReconcileResult, error) {
	var result DueDispatchReconcileResult
	if s == nil || s.repo == nil {
		return result, nil
	}
	now := time.Now().UTC()
	if s.nowFn != nil {
		now = s.nowFn().UTC()
	}
	targets, err := s.repo.ListDueNodeDispatchRecoveryTargets(ctx, now, limit)
	if err != nil {
		return result, err
	}
	result.TargetCount = len(targets)

	var firstErr error
	for _, target := range targets {
		recovered, recoveryErr := s.recoverDueNodeDispatch(ctx, target)
		if recoveryErr != nil {
			deferErr := s.repo.DeferNodeDispatchRecovery(
				ctx,
				target,
				now.Add(workflowDurableDispatchRecoveryBackoff),
			)
			recoveryErr = errors.Join(recoveryErr, deferErr)
			if firstErr == nil {
				firstErr = recoveryErr
			}
			continue
		}
		if recovered != nil {
			result.ResumedCount++
		}
	}

	nextDueAt, nextErr := s.repo.NextNodeDispatchRecoveryAt(ctx)
	result.NextDueAt = nextDueAt
	if firstErr != nil {
		return result, firstErr
	}
	return result, nextErr
}

func (s *Service) recoverDueNodeDispatch(
	ctx context.Context,
	target workflowstore.NodeDispatchRecoveryTarget,
) (*protocol.WorkflowRun, error) {
	var unlock func()
	var err error
	ctx, unlock, err = s.lockWorkflowRun(ctx, target.RunID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	run, err := s.repo.GetRun(ctx, target.OwnerUserID, target.RunID)
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, fmt.Errorf("recover Workflow dispatch %s: canonical run not found", target.DispatchID)
	}
	if !workflowRunStatusAutoResumable(run.Status) {
		return nil, nil
	}
	nodeRun, ok := findWorkflowNodeRunByID(run.NodeRuns, target.NodeRunID)
	if !ok {
		return nil, fmt.Errorf("recover Workflow dispatch %s: canonical node run %s not found", target.DispatchID, target.NodeRunID)
	}
	if nodeRun.Dispatch == nil || nodeRun.Dispatch.DispatchID != target.DispatchID {
		return nil, fmt.Errorf("recover Workflow dispatch %s: canonical node dispatch changed", target.DispatchID)
	}
	if workflowNodeRunStatusTerminal(nodeRun.Status) {
		return nil, nil
	}
	dispatch := *nodeRun.Dispatch
	switch dispatch.Status {
	case protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		protocol.WorkflowDispatchStatusFailed:
	default:
		return nil, nil
	}
	if dispatch.Status == protocol.WorkflowDispatchStatusFailed {
		return s.projectFailedNodeDispatch(ctx, *run, nodeRun, dispatch)
	}
	if dispatch.Status != protocol.WorkflowDispatchStatusAccepted && !s.shouldDispatchRoomRun(run) {
		return nil, fmt.Errorf("recover Workflow dispatch %s: Room delivery context is unavailable", target.DispatchID)
	}

	if dispatch.Status == protocol.WorkflowDispatchStatusAccepted &&
		strings.TrimSpace(dispatch.LeaseOwner) != strings.TrimSpace(s.dispatchOwner) {
		return s.replaceDetachedNodeDispatch(ctx, *run, nodeRun, roomrealtime.ChatReceipt{})
	}

	var delivery workflowRoomDeliveryResult
	if dispatch.Status == protocol.WorkflowDispatchStatusAccepted {
		delivery, err = s.verifyAcceptedWorkflowRoomChat(ctx, *run, nodeRun)
	} else {
		delivery, err = s.deliverWorkflowRoomChat(
			ctx,
			*run,
			nodeRun,
			dispatch.Kind,
			roomrealtime.ChatRequest{
				EventObserver: s.observeRoomWorkflowEvent(*run, nodeRun.NodeRunID),
			},
			workflowDurableDispatchRecoverySource,
		)
	}
	if err != nil {
		if errors.Is(err, ErrWorkflowDispatchRuntimeDetached) {
			currentRun := delivery.Run
			if currentRun.RunID == "" {
				currentRun = *run
			}
			if currentNodeRun, found := findWorkflowNodeRunByID(currentRun.NodeRuns, nodeRun.NodeRunID); found {
				nodeRun = currentNodeRun
			}
			return s.replaceDetachedNodeDispatch(ctx, currentRun, nodeRun, delivery.Receipt)
		}
		if errors.Is(err, ErrWorkflowDispatchAmbiguous) {
			return &delivery.Run, err
		}
		if errors.Is(err, ErrRunConflict) ||
			errors.Is(err, workflowstore.ErrNodeDispatchFenceConflict) ||
			errors.Is(err, workflowstore.ErrRunTransitionConflict) {
			return s.repo.GetRun(ctx, target.OwnerUserID, target.RunID)
		}
		if dispatch.Status == protocol.WorkflowDispatchStatusAccepted {
			return &delivery.Run, err
		}
		currentRun := delivery.Run
		if currentRun.RunID == "" {
			currentRun = *run
		}
		if currentNodeRun, found := findWorkflowNodeRunByID(currentRun.NodeRuns, nodeRun.NodeRunID); found {
			nodeRun = currentNodeRun
		}
		return s.recordDueNodeDispatchFailure(ctx, currentRun, nodeRun, err)
	}
	if !delivery.Accepted {
		return nil, nil
	}
	updated, err := s.recordDueNodeDispatchStarted(ctx, delivery.Run, nodeRun, delivery.Dispatch)
	if err != nil {
		return updated, err
	}
	if dispatch.Status == protocol.WorkflowDispatchStatusAccepted {
		deferErr := s.repo.DeferNodeDispatchRecovery(
			ctx,
			target,
			s.nowFn().UTC().Add(workflowAcceptedDispatchVerificationInterval),
		)
		if deferErr != nil {
			return updated, deferErr
		}
	}
	return updated, nil
}

func (s *Service) projectFailedNodeDispatch(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	dispatch protocol.WorkflowDispatch,
) (*protocol.WorkflowRun, error) {
	message := workflowFirstNonEmpty(
		strings.TrimSpace(dispatch.LastError),
		"Workflow node dispatch failed before Room acceptance.",
	)
	projected, err := s.recordDueNodeDispatchFailure(ctx, run, nodeRun, errors.New(message))
	if projected != nil &&
		projected.Status == protocol.WorkflowRunStatusFailed {
		if currentNodeRun, ok := findWorkflowNodeRunByID(projected.NodeRuns, nodeRun.NodeRunID); ok &&
			currentNodeRun.Status == protocol.WorkflowNodeRunStatusFailed &&
			currentNodeRun.Dispatch != nil &&
			currentNodeRun.Dispatch.DispatchID == dispatch.DispatchID &&
			currentNodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusFailed {
			return projected, nil
		}
	}
	return projected, err
}

func (s *Service) replaceDetachedNodeDispatch(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	receipt roomrealtime.ChatReceipt,
) (*protocol.WorkflowRun, error) {
	definition, err := s.definitionForRun(ctx, run)
	if err != nil {
		return &run, err
	}
	policy := workflowActiveReplacementPolicy{
		Reason:               "The durable Room admission is detached from any active runtime in this server process.",
		Source:               "detached_runtime_recovery",
		StopRequired:         false,
		AllowAmbiguous:       true,
		SupersededExternalID: receipt.AdmissionID,
		SupersededReceipt:    workflowRoomChatReceiptMap(receipt),
	}
	replacedRun, replacement, err := s.planActiveRoomNodeReplacement(ctx, run, nodeRun, policy)
	if err != nil {
		return &run, err
	}
	continued, err := s.continueRoomNodeReplacement(
		ctx,
		*definition,
		*replacedRun,
		replacement,
		true,
	)
	if continued == nil {
		continued = replacedRun
	}
	return continued, err
}

func (s *Service) recordDueNodeDispatchStarted(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	dispatch protocol.WorkflowDispatch,
) (*protocol.WorkflowRun, error) {
	if currentNodeRun, ok := findWorkflowNodeRunByID(run.NodeRuns, nodeRun.NodeRunID); ok {
		nodeRun = currentNodeRun
	}
	if workflowNodeRunStatusTerminal(nodeRun.Status) ||
		workflowRunHasDispatchStartedEvent(run, dispatch.DispatchID) {
		return &run, nil
	}
	now := s.nowFn().UTC()
	eventType := "node_dispatch_started"
	message := "Workflow node dispatched to the Room runtime from its durable outbox."
	if workflowNodeRunRetryOfNodeRunID(nodeRun) != "" {
		eventType = "node_retry_dispatched"
		message = "Workflow node retry dispatched to the Room runtime from its durable outbox."
	} else if dispatch.Kind == protocol.WorkflowDispatchKindRoom {
		eventType = "node_room_dispatch_started"
		message = "Workflow room node dispatched to the Room runtime from its durable outbox."
	}
	payload := map[string]any{
		"node_run_id":       nodeRun.NodeRunID,
		"node_key":          nodeRun.NodeKey,
		"attempt":           nodeRun.Attempt,
		"call_key":          workflowNodeRunCallKey(nodeRun),
		"label":             retryWorkflowString(nodeRun, "label"),
		"checkpoint":        retryWorkflowString(nodeRun, "checkpoint"),
		"phase":             retryWorkflowString(nodeRun, "phase"),
		"agent_type":        retryWorkflowString(nodeRun, "agent_type"),
		"dispatch_id":       dispatch.DispatchID,
		"dispatch_epoch":    dispatch.Epoch,
		"idempotency_key":   dispatch.IdempotencyKey,
		"round_id":          dispatch.RoundID,
		"user_message_id":   dispatch.UserMessageID,
		"redispatch_source": workflowDurableDispatchRecoverySource,
	}
	if retryOfNodeRunID := workflowNodeRunRetryOfNodeRunID(nodeRun); retryOfNodeRunID != "" {
		payload["retry_of_node_run_id"] = retryOfNodeRunID
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: eventType,
		Message:   message,
		Payload:   payload,
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateNodeRunStatusGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		protocol.WorkflowNodeRunStatusRunning,
		"",
		&now,
		nil,
		protocol.WorkflowRunStatusRunning,
		nil,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if updatedRun != nil {
		s.notifyWorkflowNodeRunChanged(ctx, eventType, *updatedRun, nodeRun)
	}
	return updatedRun, nil
}

func (s *Service) recordDueNodeDispatchFailure(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	cause error,
) (*protocol.WorkflowRun, error) {
	if workflowNodeRunRetryOfNodeRunID(nodeRun) != "" {
		return s.recordNodeRetryDispatchFailure(ctx, run, nodeRun, cause)
	}
	return s.recordNodeDispatchFailure(ctx, run, nodeRun, workflowScriptAgentCall{
		Key:        workflowNodeRunCallKey(nodeRun),
		Label:      retryWorkflowString(nodeRun, "label"),
		Checkpoint: retryWorkflowString(nodeRun, "checkpoint"),
		Phase:      retryWorkflowString(nodeRun, "phase"),
		AgentType:  retryWorkflowString(nodeRun, "agent_type"),
	}, cause)
}
