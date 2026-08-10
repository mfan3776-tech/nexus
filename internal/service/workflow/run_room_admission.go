// INPUT: Workflow node Room requests, canonical node attempts, and recovery redispatch sources.
// OUTPUT: Fenced durable dispatch claims plus Room admission receipts using stable transport identities.
// POS: Workflow outbound Room side-effect boundary; callers commit node running state only after acceptance.
package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	sdkpermission "github.com/nexus-research-lab/nexus-agent-sdk-bridge/permission"
	sdkprotocol "github.com/nexus-research-lab/nexus-agent-sdk-bridge/protocol"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

const workflowRoomDispatchLeaseDuration = 45 * time.Second

// ErrWorkflowDispatchAmbiguous 表示 Room 已持久受理请求，但 sender 无法证明 runtime 是否启动。
var ErrWorkflowDispatchAmbiguous = errors.New("workflow Room dispatch outcome is ambiguous")

// ErrWorkflowDispatchRuntimeDetached 表示 Room admission 曾启动，但当前进程已没有匹配的 active round。
// 调用方必须创建 fresh node attempt，不能把同一 admission 重新标记为可运行。
var ErrWorkflowDispatchRuntimeDetached = errors.New("workflow Room dispatch runtime is detached")

type workflowRoomAdmissionRunner interface {
	HandleChatWithReceipt(context.Context, roomrealtime.ChatRequest) (roomrealtime.ChatReceipt, error)
}

type workflowRoomAdmissionReader interface {
	LookupChatAdmissionReceipt(
		context.Context,
		string,
		roomrealtime.ChatRequest,
	) (roomrealtime.ChatReceipt, error)
}

type workflowRoomAdmissionReconciler interface {
	ReconcileChatAdmissionReceipt(
		context.Context,
		string,
		roomrealtime.ChatRequest,
	) (roomrealtime.ChatReceipt, error)
}

type workflowRoomDeliveryResult struct {
	Run      protocol.WorkflowRun
	Dispatch protocol.WorkflowDispatch
	Receipt  roomrealtime.ChatReceipt
	Accepted bool
}

type workflowRoomDispatchRequest struct {
	SessionKey            string                             `json:"session_key"`
	RoomID                string                             `json:"room_id"`
	ConversationID        string                             `json:"conversation_id"`
	AttachmentAgentID     string                             `json:"attachment_agent_id,omitempty"`
	Content               string                             `json:"content"`
	GoalContext           string                             `json:"goal_context,omitempty"`
	GoalID                string                             `json:"goal_id,omitempty"`
	GoalObjectiveRevision int64                              `json:"goal_objective_revision,omitempty"`
	Attachments           []protocol.ChatAttachment          `json:"attachments,omitempty"`
	TargetAgentIDs        []string                           `json:"target_agent_ids,omitempty"`
	ClientRequestID       string                             `json:"client_request_id"`
	ClientMessageID       string                             `json:"client_message_id,omitempty"`
	RoundID               string                             `json:"round_id"`
	UserMessageID         string                             `json:"user_message_id"`
	DeliveryPolicy        protocol.ChatDeliveryPolicy        `json:"delivery_policy,omitempty"`
	BroadcastUserMessage  bool                               `json:"broadcast_user_message"`
	Internal              bool                               `json:"internal"`
	InputOptions          sdkprotocol.OutboundMessageOptions `json:"input_options,omitempty"`
	PermissionMode        sdkpermission.Mode                 `json:"permission_mode,omitempty"`
}

func (s *Service) deliverWorkflowRoomChat(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	kind protocol.WorkflowDispatchKind,
	request roomrealtime.ChatRequest,
	redispatchSource string,
) (workflowRoomDeliveryResult, error) {
	dispatch := workflowRoomDispatchIdentity(run, nodeRun, kind)
	if dispatch.Status == protocol.WorkflowDispatchStatusAccepted ||
		dispatch.Status == protocol.WorkflowDispatchStatusSettled {
		return workflowRoomDeliveryResult{
			Run:      run,
			Dispatch: dispatch,
			Accepted: true,
		}, nil
	}
	if nodeRun.Dispatch != nil {
		storedRequest, err := s.repo.GetNodeDispatchRequest(
			ctx,
			run.OwnerUserID,
			run.RunID,
			nodeRun.NodeRunID,
			dispatch.DispatchID,
		)
		if err != nil {
			return workflowRoomDeliveryResult{Run: run, Dispatch: dispatch}, err
		}
		canonicalRequest, err := workflowRoomChatRequestFromMap(storedRequest)
		if err != nil {
			return workflowRoomDeliveryResult{Run: run, Dispatch: dispatch}, err
		}
		canonicalRequest.PermissionHandler = request.PermissionHandler
		canonicalRequest.EventObserver = request.EventObserver
		request = canonicalRequest
	}
	request.ClientRequestID = dispatch.IdempotencyKey
	request.RoundID = dispatch.RoundID
	request.UserMessageID = dispatch.UserMessageID
	dispatch.RequestFingerprint = roomrealtime.CanonicalChatRequestFingerprint(request)
	requestEnvelope, err := workflowRoomChatRequestMap(request)
	if err != nil {
		return workflowRoomDeliveryResult{Run: run, Dispatch: dispatch}, err
	}

	claimEvent := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: "node_dispatch_claimed",
		Message:   "Workflow node Room dispatch claimed for delivery.",
		Payload: map[string]any{
			"node_run_id":       nodeRun.NodeRunID,
			"node_key":          nodeRun.NodeKey,
			"redispatch_source": strings.TrimSpace(redispatchSource),
		},
		CreatedAt: s.nowFn(),
	}
	claim, err := s.repo.PlanAndClaimNodeDispatch(ctx, workflowstore.NodeDispatchPlan{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		DispatchID:         dispatch.DispatchID,
		Kind:               kind,
		Epoch:              dispatch.Epoch,
		IdempotencyKey:     dispatch.IdempotencyKey,
		RequestFingerprint: dispatch.RequestFingerprint,
		Request:            requestEnvelope,
		LeaseOwner:         s.dispatchOwner,
		LeaseDuration:      workflowRoomDispatchLeaseDuration,
		RoundID:            dispatch.RoundID,
		UserMessageID:      dispatch.UserMessageID,
		RedispatchSource:   strings.TrimSpace(redispatchSource),
		ReclaimAmbiguous:   true,
		Event:              claimEvent,
		Guard: workflowRunTransitionGuard(
			run,
			protocol.WorkflowRunStatusQueued,
			protocol.WorkflowRunStatusRunning,
			protocol.WorkflowRunStatusPaused,
		),
	})
	if err != nil {
		if errors.Is(err, workflowstore.ErrRunTransitionConflict) {
			current, conflictErr := s.resolveWorkflowRunTransitionConflict(ctx, run, err)
			if current != nil {
				return workflowRoomDeliveryResult{Run: *current}, conflictErr
			}
			return workflowRoomDeliveryResult{Run: run}, conflictErr
		}
		return workflowRoomDeliveryResult{Run: run}, err
	}
	current, reloadErr := s.reloadWorkflowRun(ctx, run)
	if reloadErr != nil {
		return workflowRoomDeliveryResult{Run: run}, reloadErr
	}
	result := workflowRoomDeliveryResult{
		Run:      current,
		Dispatch: claim.Dispatch,
		Accepted: claim.AlreadyAccepted,
	}
	if !claim.Acquired {
		return result, nil
	}

	receipt, foundAdmission, lookupErr := s.lookupWorkflowRoomAdmissionForReplay(
		ctx,
		run.OwnerUserID,
		request,
		strings.TrimSpace(redispatchSource) != "",
	)
	if lookupErr != nil {
		result.Run = current
		result.Dispatch = claim.Dispatch
		return result, lookupErr
	}
	if !foundAdmission || !receipt.Started {
		if durableRoom, ok := s.room.(workflowRoomAdmissionRunner); ok {
			receipt, err = durableRoom.HandleChatWithReceipt(ctx, request)
		} else {
			err = s.room.HandleChat(ctx, request)
			if err == nil {
				now := s.nowFn()
				receipt = roomrealtime.ChatReceipt{
					ClientRequestID: request.ClientRequestID,
					RoundID:         request.RoundID,
					UserMessageID:   request.UserMessageID,
					Accepted:        true,
					Started:         true,
					RuntimeAttached: true,
					AcceptedAt:      now,
					StartedAt:       &now,
				}
			}
		}
	}
	if err != nil {
		return s.recordWorkflowRoomDeliveryError(ctx, current, nodeRun, claim.Dispatch, receipt, err)
	}
	if !receipt.Started {
		result.Run = current
		result.Dispatch = claim.Dispatch
		return result, nil
	}
	if !receipt.RuntimeAttached {
		cause := fmt.Errorf(
			"%w: admission %q round %q has no active Room runtime",
			ErrWorkflowDispatchRuntimeDetached,
			strings.TrimSpace(receipt.AdmissionID),
			strings.TrimSpace(receipt.RoundID),
		)
		return s.recordWorkflowRoomDeliveryError(ctx, current, nodeRun, claim.Dispatch, receipt, cause)
	}

	acceptedAt := s.nowFn()
	if !receipt.AcceptedAt.IsZero() {
		acceptedAt = receipt.AcceptedAt.UTC()
	}
	acceptance, err := s.repo.MarkNodeDispatchAccepted(ctx, workflowstore.NodeDispatchAcceptance{
		OwnerUserID:       run.OwnerUserID,
		RunID:             run.RunID,
		NodeRunID:         nodeRun.NodeRunID,
		DispatchID:        claim.Dispatch.DispatchID,
		LeaseOwner:        claim.Dispatch.LeaseOwner,
		FencingToken:      claim.Dispatch.FencingToken,
		ExternalID:        receipt.AdmissionID,
		Receipt:           workflowRoomChatReceiptMap(receipt),
		AcceptedAt:        acceptedAt,
		RecoveryNotBefore: s.nowFn().UTC().Add(workflowAcceptedDispatchVerificationInterval),
		Event: protocol.WorkflowEvent{
			EventID:   s.idFactory("wfe"),
			RunID:     run.RunID,
			NodeID:    nodeRun.NodeID,
			EventType: "node_dispatch_accepted",
			Message:   "Workflow node dispatch was durably accepted by Room.",
			CreatedAt: acceptedAt,
		},
	})
	if err != nil {
		reloaded, reloadErr := s.reloadWorkflowRun(ctx, current)
		if reloadErr == nil {
			if reloaded.Status == protocol.WorkflowRunStatusCancelled {
				cancelledResult := workflowRoomDeliveryResult{
					Run:     reloaded,
					Receipt: receipt,
				}
				if currentNodeRun, ok := findWorkflowNodeRunByID(reloaded.NodeRuns, nodeRun.NodeRunID); ok &&
					currentNodeRun.Dispatch != nil {
					cancelledResult.Dispatch = *currentNodeRun.Dispatch
				}
				cleanupErr := s.stopCancelledWorkflowRoomDelivery(ctx, reloaded, receipt)
				return cancelledResult, errors.Join(
					ErrRunConflict,
					workflowstore.ErrRunTransitionConflict,
					err,
					cleanupErr,
				)
			}
			if currentNodeRun, ok := findWorkflowNodeRunByID(reloaded.NodeRuns, nodeRun.NodeRunID); ok &&
				currentNodeRun.Dispatch != nil &&
				currentNodeRun.Dispatch.DispatchID == claim.Dispatch.DispatchID &&
				(currentNodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusAccepted ||
					currentNodeRun.Dispatch.Status == protocol.WorkflowDispatchStatusSettled) {
				return workflowRoomDeliveryResult{
					Run:      reloaded,
					Dispatch: *currentNodeRun.Dispatch,
					Receipt:  receipt,
					Accepted: true,
				}, nil
			}
		}
		return s.recordWorkflowRoomDeliveryError(
			ctx,
			current,
			nodeRun,
			claim.Dispatch,
			receipt,
			errors.Join(err, reloadErr),
		)
	}
	current, err = s.reloadWorkflowRun(ctx, current)
	if err != nil {
		return workflowRoomDeliveryResult{
			Run:      result.Run,
			Dispatch: acceptance.Dispatch,
			Receipt:  receipt,
			Accepted: true,
		}, errors.Join(ErrWorkflowDispatchAmbiguous, err)
	}
	return workflowRoomDeliveryResult{
		Run:      current,
		Dispatch: acceptance.Dispatch,
		Receipt:  receipt,
		Accepted: true,
	}, nil
}

func (s *Service) lookupWorkflowRoomAdmissionForReplay(
	ctx context.Context,
	ownerUserID string,
	request roomrealtime.ChatRequest,
	replay bool,
) (roomrealtime.ChatReceipt, bool, error) {
	if !replay {
		return roomrealtime.ChatReceipt{}, false, nil
	}
	var (
		receipt roomrealtime.ChatReceipt
		err     error
	)
	switch room := s.room.(type) {
	case workflowRoomAdmissionReconciler:
		receipt, err = room.ReconcileChatAdmissionReceipt(ctx, ownerUserID, request)
	case workflowRoomAdmissionReader:
		receipt, err = room.LookupChatAdmissionReceipt(ctx, ownerUserID, request)
	default:
		return roomrealtime.ChatReceipt{}, false, nil
	}
	if errors.Is(err, roomrealtime.ErrRoomChatAdmissionNotFound) {
		return roomrealtime.ChatReceipt{}, false, nil
	}
	if err != nil {
		return roomrealtime.ChatReceipt{}, false, errors.Join(ErrWorkflowDispatchAmbiguous, err)
	}
	return receipt, true, nil
}

func (s *Service) verifyAcceptedWorkflowRoomChat(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
) (workflowRoomDeliveryResult, error) {
	if nodeRun.Dispatch == nil || nodeRun.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		return workflowRoomDeliveryResult{Run: run}, workflowstore.ErrNodeDispatchStateConflict
	}
	dispatch := *nodeRun.Dispatch
	result := workflowRoomDeliveryResult{
		Run:      run,
		Dispatch: dispatch,
		Accepted: true,
	}
	storedRequest, err := s.repo.GetNodeDispatchRequest(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		dispatch.DispatchID,
	)
	if err != nil {
		return result, err
	}
	request, err := workflowRoomChatRequestFromMap(storedRequest)
	if err != nil {
		return result, err
	}
	request.EventObserver = s.observeRoomWorkflowEvent(run, nodeRun.NodeRunID)
	var receipt roomrealtime.ChatReceipt
	switch room := s.room.(type) {
	case workflowRoomAdmissionReader:
		receipt, err = room.LookupChatAdmissionReceipt(ctx, run.OwnerUserID, request)
	case workflowRoomAdmissionRunner:
		receipt, err = room.HandleChatWithReceipt(ctx, request)
	default:
		return result, nil
	}
	result.Receipt = receipt
	if err != nil {
		return result, err
	}
	if !receipt.Started || !receipt.RuntimeAttached {
		return result, fmt.Errorf(
			"%w: accepted admission %q round %q has no active Room runtime",
			ErrWorkflowDispatchRuntimeDetached,
			strings.TrimSpace(receipt.AdmissionID),
			strings.TrimSpace(receipt.RoundID),
		)
	}
	return result, nil
}

func (s *Service) recordWorkflowRoomDeliveryError(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	dispatch protocol.WorkflowDispatch,
	receipt roomrealtime.ChatReceipt,
	cause error,
) (workflowRoomDeliveryResult, error) {
	outcome := workflowstore.NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   dispatch.DispatchID,
		LeaseOwner:   dispatch.LeaseOwner,
		FencingToken: dispatch.FencingToken,
		ExternalID:   receipt.AdmissionID,
		Receipt:      workflowRoomChatReceiptMap(receipt),
		Error:        cause.Error(),
		OccurredAt:   s.nowFn(),
		Event: protocol.WorkflowEvent{
			EventID: s.idFactory("wfe"),
			RunID:   run.RunID,
			NodeID:  nodeRun.NodeID,
		},
	}
	var err error
	if receipt.Accepted {
		outcome.Event.EventType = "node_dispatch_ambiguous"
		outcome.Event.Message = "Room accepted the Workflow dispatch, but runtime launch could not be confirmed."
		_, err = s.repo.MarkNodeDispatchAmbiguous(ctx, outcome)
	} else {
		outcome.Event.EventType = "node_dispatch_failed"
		outcome.Event.Message = "Workflow node dispatch failed before Room acceptance."
		_, err = s.repo.MarkNodeDispatchFailed(ctx, outcome)
	}
	current, reloadErr := s.reloadWorkflowRun(ctx, run)
	if reloadErr != nil {
		return workflowRoomDeliveryResult{Run: run, Receipt: receipt}, errors.Join(
			ErrWorkflowDispatchAmbiguous,
			cause,
			err,
			reloadErr,
		)
	}
	currentNodeRun, ok := findWorkflowNodeRunByID(current.NodeRuns, nodeRun.NodeRunID)
	if !ok ||
		currentNodeRun.Dispatch == nil ||
		currentNodeRun.Dispatch.DispatchID != dispatch.DispatchID {
		return workflowRoomDeliveryResult{Run: current, Receipt: receipt}, errors.Join(
			ErrWorkflowDispatchAmbiguous,
			cause,
			err,
			workflowstore.ErrNodeDispatchStateConflict,
		)
	}
	currentDispatch := *currentNodeRun.Dispatch
	result := workflowRoomDeliveryResult{
		Run:      current,
		Dispatch: currentDispatch,
		Receipt:  receipt,
	}
	if current.Status == protocol.WorkflowRunStatusCancelled {
		cleanupErr := s.stopCancelledWorkflowRoomDelivery(ctx, current, receipt)
		return result, errors.Join(
			ErrRunConflict,
			workflowstore.ErrRunTransitionConflict,
			cause,
			err,
			cleanupErr,
		)
	}
	switch currentDispatch.Status {
	case protocol.WorkflowDispatchStatusAccepted, protocol.WorkflowDispatchStatusSettled:
		result.Accepted = true
		return result, nil
	case protocol.WorkflowDispatchStatusFailed:
		if !receipt.Accepted {
			return result, errors.Join(cause, err)
		}
		return result, errors.Join(ErrWorkflowDispatchAmbiguous, cause, err)
	case protocol.WorkflowDispatchStatusClaimed, protocol.WorkflowDispatchStatusAmbiguous:
		return result, errors.Join(ErrWorkflowDispatchAmbiguous, cause, err)
	default:
		return result, errors.Join(
			ErrWorkflowDispatchAmbiguous,
			cause,
			err,
			workflowstore.ErrNodeDispatchStateConflict,
		)
	}
}

func (s *Service) stopCancelledWorkflowRoomDelivery(
	ctx context.Context,
	run protocol.WorkflowRun,
	receipt roomrealtime.ChatReceipt,
) error {
	if !receipt.Started && !receipt.RuntimeAttached {
		return nil
	}
	roundID := strings.TrimSpace(receipt.RoundID)
	if roundID == "" || strings.TrimSpace(run.SessionKey) == "" {
		return nil
	}
	if s.roundStopper == nil {
		return errors.New("workflow cancelled Room delivery stopper is unavailable")
	}
	return s.roundStopper(ctx, run.SessionKey, roundID)
}

func workflowRoomDispatchIdentity(
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	kind protocol.WorkflowDispatchKind,
) protocol.WorkflowDispatch {
	if nodeRun.Dispatch != nil {
		return *nodeRun.Dispatch
	}
	epoch := 1
	dispatchID := workflowStableDispatchID("workflow_dispatch", run.RunID, nodeRun.NodeRunID, string(kind), "1")
	return protocol.WorkflowDispatch{
		DispatchID:     dispatchID,
		RunID:          run.RunID,
		NodeRunID:      nodeRun.NodeRunID,
		Kind:           kind,
		Epoch:          epoch,
		IdempotencyKey: dispatchID,
		RoundID:        workflowStableDispatchID("workflow_round", dispatchID),
		UserMessageID:  workflowStableDispatchID("workflow_message", dispatchID),
	}
}

func workflowStableDispatchID(prefix string, values ...string) string {
	hash := sha256.New()
	for _, value := range values {
		_, _ = hash.Write([]byte(strings.TrimSpace(value)))
		_, _ = hash.Write([]byte{0})
	}
	return strings.TrimSpace(prefix) + "_" + hex.EncodeToString(hash.Sum(nil))[:24]
}

func workflowRoomChatRequestMap(request roomrealtime.ChatRequest) (map[string]any, error) {
	envelope := workflowRoomDispatchRequest{
		SessionKey:            request.SessionKey,
		RoomID:                request.RoomID,
		ConversationID:        request.ConversationID,
		AttachmentAgentID:     request.AttachmentAgentID,
		Content:               request.Content,
		GoalContext:           request.GoalContext,
		GoalID:                request.GoalID,
		GoalObjectiveRevision: request.GoalObjectiveRevision,
		Attachments:           request.Attachments,
		TargetAgentIDs:        request.TargetAgentIDs,
		ClientRequestID:       request.ClientRequestID,
		ClientMessageID:       request.ClientMessageID,
		RoundID:               request.RoundID,
		UserMessageID:         request.UserMessageID,
		DeliveryPolicy:        request.DeliveryPolicy,
		BroadcastUserMessage:  request.BroadcastUserMessage,
		Internal:              request.Internal,
		InputOptions:          request.InputOptions,
		PermissionMode:        request.PermissionMode,
	}
	encoded, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("encode Workflow Room dispatch request: %w", err)
	}
	var result map[string]any
	if err = json.Unmarshal(encoded, &result); err != nil {
		return nil, fmt.Errorf("project Workflow Room dispatch request: %w", err)
	}
	return result, nil
}

func workflowRoomChatRequestFromMap(value map[string]any) (roomrealtime.ChatRequest, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return roomrealtime.ChatRequest{}, fmt.Errorf("encode persisted Workflow Room dispatch request: %w", err)
	}
	var envelope workflowRoomDispatchRequest
	if err = json.Unmarshal(encoded, &envelope); err != nil {
		return roomrealtime.ChatRequest{}, fmt.Errorf("decode persisted Workflow Room dispatch request: %w", err)
	}
	if strings.TrimSpace(envelope.SessionKey) == "" ||
		strings.TrimSpace(envelope.ConversationID) == "" ||
		strings.TrimSpace(envelope.ClientRequestID) == "" ||
		strings.TrimSpace(envelope.RoundID) == "" ||
		strings.TrimSpace(envelope.UserMessageID) == "" {
		return roomrealtime.ChatRequest{}, errors.New("persisted Workflow Room dispatch request is incomplete")
	}
	return roomrealtime.ChatRequest{
		SessionKey:            envelope.SessionKey,
		RoomID:                envelope.RoomID,
		ConversationID:        envelope.ConversationID,
		AttachmentAgentID:     envelope.AttachmentAgentID,
		Content:               envelope.Content,
		GoalContext:           envelope.GoalContext,
		GoalID:                envelope.GoalID,
		GoalObjectiveRevision: envelope.GoalObjectiveRevision,
		Attachments:           envelope.Attachments,
		TargetAgentIDs:        envelope.TargetAgentIDs,
		ClientRequestID:       envelope.ClientRequestID,
		ClientMessageID:       envelope.ClientMessageID,
		RoundID:               envelope.RoundID,
		UserMessageID:         envelope.UserMessageID,
		DeliveryPolicy:        envelope.DeliveryPolicy,
		BroadcastUserMessage:  envelope.BroadcastUserMessage,
		Internal:              envelope.Internal,
		InputOptions:          envelope.InputOptions,
		PermissionMode:        envelope.PermissionMode,
	}, nil
}

func workflowRoomChatReceiptMap(receipt roomrealtime.ChatReceipt) map[string]any {
	if !receipt.Accepted && strings.TrimSpace(receipt.AdmissionID) == "" {
		return nil
	}
	result := map[string]any{
		"admission_id":      receipt.AdmissionID,
		"client_request_id": receipt.ClientRequestID,
		"round_id":          receipt.RoundID,
		"user_message_id":   receipt.UserMessageID,
		"duplicate":         receipt.Duplicate,
		"accepted":          receipt.Accepted,
		"started":           receipt.Started,
		"runtime_attached":  receipt.RuntimeAttached,
		"fencing_token":     receipt.FencingToken,
	}
	if !receipt.AcceptedAt.IsZero() {
		result["accepted_at"] = receipt.AcceptedAt.UTC().Format(time.RFC3339Nano)
	}
	if receipt.StartedAt != nil {
		result["started_at"] = receipt.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	return result
}

func workflowRunHasDispatchStartedEvent(run protocol.WorkflowRun, dispatchID string) bool {
	dispatchID = strings.TrimSpace(dispatchID)
	if dispatchID == "" {
		return false
	}
	for _, event := range run.Events {
		if event.EventType != "node_dispatch_started" &&
			event.EventType != "node_room_dispatch_started" &&
			event.EventType != "node_retry_dispatched" {
			continue
		}
		if workflowString(event.Payload["dispatch_id"]) == dispatchID {
			return true
		}
	}
	return false
}
