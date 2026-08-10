// INPUT: Explicit redispatch_active requests and currently active Room-backed node attempts.
// OUTPUT: Fenced old attempts plus fresh node_run attempts with independent durable dispatch identities.
// POS: Manual active-task replacement boundary; transport replay never reuses a task-bound node attempt.
package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

type workflowActiveReplacementPolicy struct {
	Reason               string
	Source               string
	StopRequired         bool
	AllowAmbiguous       bool
	SupersededExternalID string
	SupersededReceipt    map[string]any
}

// PendingReplacementReconcileResult summarizes one bounded scan of durable
// replacement intents that have not reached a fresh accepted dispatch.
type PendingReplacementReconcileResult struct {
	TargetCount  int
	ResumedCount int
}

// ReconcilePendingNodeReplacements continuously advances durable replacement
// intents created after process startup without rerunning Workflow JavaScript.
func (s *Service) ReconcilePendingNodeReplacements(
	ctx context.Context,
	limit int,
) (PendingReplacementReconcileResult, error) {
	var result PendingReplacementReconcileResult
	if s == nil || s.repo == nil {
		return result, nil
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	throughCreatedAt := s.nowFn().UTC()
	var afterCreatedAt *time.Time
	afterRunID := ""
	var firstErr error
	for result.TargetCount < limit {
		runs, err := s.repo.ListResumableRunsPage(ctx, afterCreatedAt, afterRunID, throughCreatedAt, 100)
		if err != nil {
			return result, errors.Join(firstErr, err)
		}
		if len(runs) == 0 {
			break
		}
		for _, run := range runs {
			if len(workflowPendingRoomNodeReplacements(run.NodeRuns)) == 0 {
				continue
			}
			result.TargetCount++
			recovered, recoverErr := s.reconcilePendingNodeReplacementsForRun(ctx, run)
			if recoverErr != nil {
				if firstErr == nil {
					firstErr = recoverErr
				}
			} else if recovered != nil {
				result.ResumedCount++
			}
			if result.TargetCount >= limit {
				break
			}
		}
		cursorTime := runs[len(runs)-1].CreatedAt
		afterCreatedAt = &cursorTime
		afterRunID = runs[len(runs)-1].RunID
		if len(runs) < 100 {
			break
		}
	}
	return result, firstErr
}

func (s *Service) reconcilePendingNodeReplacementsForRun(
	ctx context.Context,
	candidate protocol.WorkflowRun,
) (*protocol.WorkflowRun, error) {
	var unlock func()
	var err error
	ctx, unlock, err = s.lockWorkflowRun(ctx, candidate.RunID)
	if err != nil {
		return nil, err
	}
	defer unlock()

	run, err := s.repo.GetRun(ctx, candidate.OwnerUserID, candidate.RunID)
	if err != nil || run == nil {
		return run, err
	}
	if !workflowRunStatusAutoResumable(run.Status) ||
		len(workflowPendingRoomNodeReplacements(run.NodeRuns)) == 0 {
		return nil, nil
	}
	definition, err := s.definitionForRun(ctx, *run)
	if err != nil {
		return run, err
	}
	recovered, err := s.continuePendingRoomNodeReplacements(ctx, *definition, *run, false)
	return &recovered, err
}

func (s *Service) replaceActiveRoomNodeRuns(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	reason string,
) (*protocol.WorkflowRun, error) {
	policy := workflowActiveReplacementPolicy{
		Reason:       workflowFirstNonEmpty(strings.TrimSpace(reason), "Explicit replacement of an active Workflow node."),
		Source:       "redispatch_active",
		StopRequired: true,
	}
	current := run
	var err error
	current, err = s.continuePendingRoomNodeReplacements(ctx, definition, current, false)
	if err != nil {
		return &current, err
	}
	for _, previous := range workflowLatestReplaceableNodeRuns(current.NodeRuns) {
		if workflowNodeRunReplacementPending(previous) {
			continue
		}
		replacedRun, replacement, err := s.planActiveRoomNodeReplacement(ctx, current, previous, policy)
		if err != nil {
			return &current, err
		}
		current = *replacedRun
		continued, continueErr := s.continueRoomNodeReplacement(ctx, definition, current, replacement, false)
		if continued != nil {
			current = *continued
		}
		if continueErr != nil {
			return &current, continueErr
		}
	}
	return s.reconcileActiveWorkflowChildRuns(ctx, definition, current)
}

func (s *Service) recoverRoomNodeRunsAfterProcessRestart(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
) (*protocol.WorkflowRun, error) {
	orphans := workflowLatestProcessRestartOrphanedNodeRuns(run.NodeRuns, s.dispatchOwner)
	current, err := s.continuePendingRoomNodeReplacements(ctx, definition, run, true)
	if err != nil {
		return &current, err
	}
	policy := workflowActiveReplacementPolicy{
		Reason:       "The previous server process ended before this Workflow node reached durable terminal truth.",
		Source:       "startup_recovery",
		StopRequired: false,
	}
	for _, original := range orphans {
		previous, ok := findWorkflowNodeRunByID(current.NodeRuns, original.NodeRunID)
		if !ok || workflowNodeRunStatusTerminal(previous.Status) {
			continue
		}
		replacedRun, replacement, planErr := s.planActiveRoomNodeReplacement(ctx, current, previous, policy)
		if planErr != nil {
			return &current, planErr
		}
		current = *replacedRun
		continued, continueErr := s.continueRoomNodeReplacement(ctx, definition, current, replacement, true)
		if continued != nil {
			current = *continued
		}
		if continueErr != nil {
			return &current, continueErr
		}
	}
	return &current, nil
}

func (s *Service) planActiveRoomNodeReplacement(
	ctx context.Context,
	run protocol.WorkflowRun,
	previous protocol.WorkflowNodeRun,
	policy workflowActiveReplacementPolicy,
) (*protocol.WorkflowRun, protocol.WorkflowNodeRun, error) {
	if previous.Dispatch != nil &&
		previous.Dispatch.Status == protocol.WorkflowDispatchStatusAmbiguous &&
		!policy.AllowAmbiguous {
		return &run, protocol.WorkflowNodeRun{}, ErrWorkflowDispatchAmbiguous
	}
	now := s.nowFn()
	replacement := protocol.WorkflowNodeRun{
		NodeRunID:    s.idFactory("wfnr"),
		RunID:        run.RunID,
		NodeID:       previous.NodeID,
		NodeKey:      previous.NodeKey,
		Attempt:      previous.Attempt + 1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: previous.ExecutorType,
		ExecutorRef:  previous.ExecutorRef,
		SessionKey:   run.SessionKey,
		Input:        replacementNodeInput(previous, policy),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    replacement.NodeID,
		EventType: "node_replacement_queued",
		Message:   "Workflow active node replacement intent persisted.",
		Payload: map[string]any{
			"node_run_id":          replacement.NodeRunID,
			"replaces_node_run_id": previous.NodeRunID,
			"replaces_dispatch_id": workflowNodeRunDispatchID(previous),
			"replaces_task_id":     previous.TaskID,
			"node_key":             replacement.NodeKey,
			"attempt":              replacement.Attempt,
			"reason":               policy.Reason,
			"source":               policy.Source,
			"stop_required":        policy.StopRequired,
			"allow_ambiguous":      policy.AllowAmbiguous,
		},
		CreatedAt: now,
	}
	replacementRequest, _ := workflowMap(replacement.Input["replacement_request"])
	if policy.SupersededExternalID != "" {
		replacementRequest["superseded_external_id"] = strings.TrimSpace(policy.SupersededExternalID)
	}
	if len(policy.SupersededReceipt) > 0 {
		replacementRequest["superseded_receipt"] = cloneMap(policy.SupersededReceipt)
	}
	replacedRun, err := s.repo.ReplaceActiveNodeRun(
		ctx,
		run.OwnerUserID,
		run.RunID,
		previous.NodeRunID,
		replacement,
		policy.Reason,
		event,
		workflowRunTransitionGuard(
			run,
			protocol.WorkflowRunStatusQueued,
			protocol.WorkflowRunStatusRunning,
			protocol.WorkflowRunStatusPaused,
		),
	)
	if err != nil {
		resolved, conflictErr := s.resolveWorkflowRunTransitionConflict(ctx, run, err)
		if resolved != nil {
			return resolved, protocol.WorkflowNodeRun{}, conflictErr
		}
		return &run, protocol.WorkflowNodeRun{}, conflictErr
	}
	if replacedRun == nil {
		return &run, protocol.WorkflowNodeRun{}, workflowstore.ErrNodeDispatchStateConflict
	}
	created, ok := findWorkflowNodeRunByID(replacedRun.NodeRuns, replacement.NodeRunID)
	if !ok {
		return replacedRun, protocol.WorkflowNodeRun{}, ErrRunNotFound
	}
	return replacedRun, created, nil
}

func (s *Service) continuePendingRoomNodeReplacements(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	processRestart bool,
) (protocol.WorkflowRun, error) {
	current := run
	for _, pending := range workflowPendingRoomNodeReplacements(run.NodeRuns) {
		candidate, ok := findWorkflowNodeRunByID(current.NodeRuns, pending.NodeRunID)
		if !ok || !workflowNodeRunReplacementNeedsContinuation(candidate) {
			continue
		}
		updated, err := s.continueRoomNodeReplacement(ctx, definition, current, candidate, processRestart)
		if updated != nil {
			current = *updated
		}
		if err != nil {
			return current, err
		}
	}
	return current, nil
}

func (s *Service) continueRoomNodeReplacement(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	replacement protocol.WorkflowNodeRun,
	processRestart bool,
) (*protocol.WorkflowRun, error) {
	request, ok := workflowMap(replacement.Input["replacement_request"])
	if !ok {
		return &run, workflowstore.ErrNodeDispatchStateConflict
	}
	previousNodeRunID := workflowString(request["replaces_node_run_id"])
	previous, ok := findWorkflowNodeRunByID(run.NodeRuns, previousNodeRunID)
	if !ok {
		return &run, fmt.Errorf("%w: replacement source node %q", ErrRunNotFound, previousNodeRunID)
	}
	stopRequired, _ := request["stop_required"].(bool)
	allowAmbiguous, _ := request["allow_ambiguous"].(bool)
	if processRestart {
		stopRequired = false
	}
	supersededReceipt, _ := workflowMap(request["superseded_receipt"])
	if !workflowNodeDispatchTerminal(previous) {
		if stopRequired {
			if err := s.stopReplacedWorkflowExecution(ctx, run, previous); err != nil {
				return &run, err
			}
		}
		updated, err := s.settleReplacedWorkflowDispatch(
			ctx,
			run,
			previous,
			workflowFirstNonEmpty(workflowString(request["reason"]), "Workflow node replacement"),
			workflowString(request["superseded_external_id"]),
			supersededReceipt,
			allowAmbiguous,
		)
		if err != nil {
			return &run, err
		}
		if updated != nil {
			run = *updated
			if currentReplacement, found := findWorkflowNodeRunByID(run.NodeRuns, replacement.NodeRunID); found {
				replacement = currentReplacement
			}
			if currentPrevious, found := findWorkflowNodeRunByID(run.NodeRuns, previous.NodeRunID); found {
				previous = currentPrevious
			}
		}
	}
	dispatched, err := s.dispatchRetriedNodeRun(ctx, definition, run, previous, replacement)
	if dispatched != nil {
		run = *dispatched
	}
	if err != nil {
		return &run, err
	}
	s.notifyWorkflowRunChanged(ctx, "node_replacement_dispatched", run)
	return &run, nil
}

func (s *Service) reconcileActiveWorkflowChildRuns(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
) (*protocol.WorkflowRun, error) {
	current := run
	for _, nodeRun := range workflowLatestRecoverableChildNodeRuns(run.NodeRuns) {
		call := workflowWorkflowCallFromParentNodeRun(nodeRun, protocol.WorkflowRun{})
		updated, err := s.dispatchWorkflowNodeWorkflowCall(
			ctx,
			definition,
			current,
			nodeRun,
			call,
			workflowRetryInt(nodeRun.Input["call_index"]),
			"redispatch_active",
		)
		if updated != nil {
			current = *updated
		}
		if err != nil {
			return &current, err
		}
	}
	return &current, nil
}

func (s *Service) settleReplacedWorkflowDispatch(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	reason string,
	supersededExternalID string,
	supersededReceipt map[string]any,
	allowAmbiguous bool,
) (*protocol.WorkflowRun, error) {
	dispatch := nodeRun.Dispatch
	if dispatch == nil {
		return &run, nil
	}
	outcome := workflowstore.NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   dispatch.DispatchID,
		LeaseOwner:   dispatch.LeaseOwner,
		FencingToken: dispatch.FencingToken,
		ExternalID:   workflowFirstNonEmpty(supersededExternalID, nodeRun.TaskID),
		Receipt:      cloneMap(supersededReceipt),
		Error:        reason,
		OccurredAt:   s.nowFn(),
		Event: protocol.WorkflowEvent{
			EventID:   workflowStableDispatchID("wfe_dispatch_replaced", dispatch.DispatchID, reason),
			RunID:     run.RunID,
			NodeID:    nodeRun.NodeID,
			EventType: "node_dispatch_settled",
			Message:   "Workflow node dispatch was superseded by an explicit replacement.",
			Payload: map[string]any{
				"outcome": "superseded",
				"reason":  reason,
			},
			CreatedAt: s.nowFn(),
		},
	}
	var err error
	switch dispatch.Status {
	case protocol.WorkflowDispatchStatusAccepted:
		_, err = s.repo.MarkNodeDispatchSettled(ctx, outcome)
	case protocol.WorkflowDispatchStatusClaimed:
		_, err = s.repo.MarkNodeDispatchFailed(ctx, outcome)
	case protocol.WorkflowDispatchStatusAmbiguous:
		if !allowAmbiguous {
			return &run, ErrWorkflowDispatchAmbiguous
		}
		_, err = s.repo.MarkNodeDispatchAbandoned(ctx, outcome)
	case protocol.WorkflowDispatchStatusSettled, protocol.WorkflowDispatchStatusFailed:
		return &run, nil
	default:
		return &run, ErrWorkflowDispatchAmbiguous
	}
	if err != nil {
		if errors.Is(err, workflowstore.ErrNodeDispatchFenceConflict) ||
			errors.Is(err, workflowstore.ErrRunTransitionConflict) {
			return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
		}
		return &run, err
	}
	return s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
}

func (s *Service) stopReplacedWorkflowExecution(
	ctx context.Context,
	run protocol.WorkflowRun,
	previous protocol.WorkflowNodeRun,
) error {
	sessionKey := workflowFirstNonEmpty(previous.SessionKey, run.SessionKey)
	if taskID := strings.TrimSpace(previous.TaskID); taskID != "" {
		if s.taskStopper == nil {
			return errors.New("workflow active replacement task stopper is unavailable")
		}
		return s.taskStopper(ctx, sessionKey, taskID)
	}
	if previous.Dispatch == nil || strings.TrimSpace(previous.Dispatch.RoundID) == "" {
		return errors.New("workflow active replacement cannot identify the previous Room execution")
	}
	if s.roundStopper == nil {
		return errors.New("workflow active replacement Room round stopper is unavailable")
	}
	return s.roundStopper(ctx, sessionKey, previous.Dispatch.RoundID)
}

func workflowLatestReplaceableNodeRuns(nodeRuns []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	latest := make(map[string]protocol.WorkflowNodeRun)
	order := make([]string, 0)
	for _, nodeRun := range nodeRuns {
		if nodeRun.ExecutorType != protocol.WorkflowExecutorTypeAgent &&
			nodeRun.ExecutorType != protocol.WorkflowExecutorTypeRoom {
			continue
		}
		if nodeRun.Status != protocol.WorkflowNodeRunStatusPending &&
			nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
			continue
		}
		current, exists := latest[nodeRun.NodeKey]
		if !exists {
			order = append(order, nodeRun.NodeKey)
		}
		if !exists || workflowNodeRunNewer(nodeRun, current) {
			latest[nodeRun.NodeKey] = nodeRun
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(order))
	for _, nodeKey := range order {
		result = append(result, latest[nodeKey])
	}
	return result
}

func workflowRunHasInFlightRoomDispatch(run protocol.WorkflowRun) bool {
	for _, nodeRun := range workflowLatestReplaceableNodeRuns(run.NodeRuns) {
		if nodeRun.Dispatch == nil {
			continue
		}
		switch nodeRun.Dispatch.Status {
		case protocol.WorkflowDispatchStatusClaimed,
			protocol.WorkflowDispatchStatusAmbiguous,
			protocol.WorkflowDispatchStatusAccepted:
			return true
		}
	}
	return false
}

func workflowLatestProcessRestartOrphanedNodeRuns(
	nodeRuns []protocol.WorkflowNodeRun,
	currentDispatchOwner string,
) []protocol.WorkflowNodeRun {
	currentDispatchOwner = strings.TrimSpace(currentDispatchOwner)
	latest := make(map[string]protocol.WorkflowNodeRun)
	order := make([]string, 0)
	for _, nodeRun := range nodeRuns {
		if nodeRun.ExecutorType != protocol.WorkflowExecutorTypeAgent &&
			nodeRun.ExecutorType != protocol.WorkflowExecutorTypeRoom {
			continue
		}
		if nodeRun.Status != protocol.WorkflowNodeRunStatusPending &&
			nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
			continue
		}
		if nodeRun.Dispatch != nil &&
			currentDispatchOwner != "" &&
			strings.TrimSpace(nodeRun.Dispatch.LeaseOwner) == currentDispatchOwner {
			continue
		}
		orphaned := strings.TrimSpace(nodeRun.TaskID) != "" ||
			nodeRun.Status == protocol.WorkflowNodeRunStatusRunning
		if nodeRun.Dispatch != nil {
			orphaned = orphaned ||
				nodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusAccepted ||
				nodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusSettled
		}
		if !orphaned {
			continue
		}
		current, exists := latest[nodeRun.NodeKey]
		if !exists {
			order = append(order, nodeRun.NodeKey)
		}
		if !exists || workflowNodeRunNewer(nodeRun, current) {
			latest[nodeRun.NodeKey] = nodeRun
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(order))
	for _, nodeKey := range order {
		result = append(result, latest[nodeKey])
	}
	return result
}

func workflowPendingRoomNodeReplacements(nodeRuns []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	result := make([]protocol.WorkflowNodeRun, 0)
	for _, nodeRun := range nodeRuns {
		if (nodeRun.ExecutorType == protocol.WorkflowExecutorTypeAgent ||
			nodeRun.ExecutorType == protocol.WorkflowExecutorTypeRoom) &&
			workflowNodeRunReplacementNeedsContinuation(nodeRun) {
			result = append(result, nodeRun)
		}
	}
	return result
}

func workflowLatestRecoverableChildNodeRuns(nodeRuns []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	latest := make(map[string]protocol.WorkflowNodeRun)
	order := make([]string, 0)
	for _, nodeRun := range nodeRuns {
		if !workflowNodeRunUsesWorkflowExecutor(nodeRun) ||
			(nodeRun.Status != protocol.WorkflowNodeRunStatusPending &&
				nodeRun.Status != protocol.WorkflowNodeRunStatusRunning) ||
			workflowNodeRunChildRunID(nodeRun) != "" {
			continue
		}
		callKey := workflowNodeRunCallKey(nodeRun)
		if callKey == "" {
			continue
		}
		current, exists := latest[callKey]
		if !exists {
			order = append(order, callKey)
		}
		if !exists || workflowNodeRunNewer(nodeRun, current) {
			latest[callKey] = nodeRun
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(order))
	for _, callKey := range order {
		result = append(result, latest[callKey])
	}
	return result
}

func workflowNodeRunReplacementPending(nodeRun protocol.WorkflowNodeRun) bool {
	if strings.TrimSpace(nodeRun.TaskID) != "" {
		return false
	}
	_, exists := workflowMap(nodeRun.Input["replacement_request"])
	return exists
}

func workflowNodeRunReplacementNeedsContinuation(nodeRun protocol.WorkflowNodeRun) bool {
	if !workflowNodeRunReplacementPending(nodeRun) {
		return false
	}
	if nodeRun.Dispatch == nil {
		return true
	}
	switch nodeRun.Dispatch.Status {
	case protocol.WorkflowDispatchStatusAccepted, protocol.WorkflowDispatchStatusSettled:
		return false
	default:
		return true
	}
}

func workflowNodeDispatchTerminal(nodeRun protocol.WorkflowNodeRun) bool {
	if nodeRun.Dispatch == nil {
		return false
	}
	return nodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusSettled ||
		nodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusFailed
}

func replacementNodeInput(previous protocol.WorkflowNodeRun, policy workflowActiveReplacementPolicy) map[string]any {
	input := cloneMap(previous.Input)
	if input == nil {
		input = map[string]any{}
	}
	input["replacement_request"] = map[string]any{
		"replaces_node_run_id": previous.NodeRunID,
		"replaces_dispatch_id": workflowNodeRunDispatchID(previous),
		"replaces_task_id":     previous.TaskID,
		"reason":               strings.TrimSpace(policy.Reason),
		"source":               strings.TrimSpace(policy.Source),
		"stop_required":        policy.StopRequired,
		"allow_ambiguous":      policy.AllowAmbiguous,
	}
	return input
}

func workflowNodeRunDispatchID(nodeRun protocol.WorkflowNodeRun) string {
	if nodeRun.Dispatch == nil {
		return ""
	}
	return strings.TrimSpace(nodeRun.Dispatch.DispatchID)
}
