// INPUT: Failed, cancelled, skipped, or script-failed Workflow attempts selected for explicit retry.
// OUTPUT: New node attempts, script retry transitions, and durable dispatch requests without restarting unrelated work.
// POS: Workflow retry control plane shared by HTTP, MCP, Room actions, and Goal recovery steering.
package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	sdkprotocol "github.com/nexus-research-lab/nexus-agent-sdk-bridge/protocol"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
)

// RetryNodeRun 创建下一次节点尝试，并按 executor 类型派发执行。
func (s *Service) RetryNodeRun(ctx context.Context, runID string, nodeRunID string, request protocol.RetryWorkflowNodeRunRequest) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	ownerUserID := strings.TrimSpace(request.OwnerUserID)
	run, err := s.GetRun(ctx, ownerUserID, runID)
	if err != nil {
		return nil, err
	}
	if !s.shouldDispatchRoomRun(run) {
		return nil, newInvalidInputError("workflow node retry 需要可用的 Room 会话")
	}
	latest, err := retryableNodeRun(*run, nodeRunID)
	if err != nil {
		return nil, err
	}
	definition, err := s.definitionForRun(ctx, *run)
	if err != nil {
		return nil, err
	}

	now := s.nowFn()
	retry := protocol.WorkflowNodeRun{
		NodeRunID:    s.idFactory("wfnr"),
		RunID:        run.RunID,
		NodeID:       latest.NodeID,
		NodeKey:      latest.NodeKey,
		Attempt:      latest.Attempt + 1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: latest.ExecutorType,
		ExecutorRef:  latest.ExecutorRef,
		SessionKey:   run.SessionKey,
		Input:        retryNodeInput(latest, request),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	preserveRetryWorkflowMetadata(latest, &retry)
	queuedEvent := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    retry.NodeID,
		EventType: "node_retry_queued",
		Message:   "Workflow node retry queued.",
		Payload: map[string]any{
			"node_run_id":          retry.NodeRunID,
			"retry_of_node_run_id": latest.NodeRunID,
			"node_key":             retry.NodeKey,
			"attempt":              retry.Attempt,
			"reason":               strings.TrimSpace(request.Reason),
		},
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(*run)
	workflowExecutionClearTerminal(execution)
	execution.UpdatedAt = now
	createdRun, err := s.repo.CreateNodeRunRetryWithExecutionGuarded(
		ctx,
		ownerUserID,
		retry,
		execution,
		queuedEvent,
		workflowRunTransitionGuard(*run),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, *run, err)
	}
	updatedRun, err := s.dispatchRetriedNodeRun(ctx, *definition, *createdRun, latest, retry)
	if updatedRun != nil {
		*updatedRun = workflowRunWithRecovery(*updatedRun)
		s.notifyWorkflowRunChanged(ctx, "node_retry_dispatched", *updatedRun)
	}
	return updatedRun, err
}

func (s *Service) autoRetryWorkflowNodeRun(ctx context.Context, ownerUserID string, runID string, nodeRun protocol.WorkflowNodeRun) bool {
	if !workflowNodeRunStatusRetryable(nodeRun.Status) || !workflowNodeRunAutoRetryAllowed(nodeRun) {
		return false
	}
	_, err := s.RetryNodeRun(ctx, runID, nodeRun.NodeRunID, protocol.RetryWorkflowNodeRunRequest{
		OwnerUserID: ownerUserID,
		Reason:      "Automatic retry from workflow retry policy.",
	})
	return err == nil
}

func retryableNodeRun(run protocol.WorkflowRun, nodeRunID string) (protocol.WorkflowNodeRun, error) {
	nodeRunID = strings.TrimSpace(nodeRunID)
	var selected protocol.WorkflowNodeRun
	for _, item := range run.NodeRuns {
		if strings.TrimSpace(item.NodeRunID) == nodeRunID {
			selected = item
			break
		}
	}
	if strings.TrimSpace(selected.NodeRunID) == "" {
		return protocol.WorkflowNodeRun{}, ErrRunNotFound
	}
	latest := selected
	for _, item := range run.NodeRuns {
		if item.NodeKey == selected.NodeKey && item.Attempt > latest.Attempt {
			latest = item
		}
	}
	if latest.NodeRunID != selected.NodeRunID {
		return protocol.WorkflowNodeRun{}, newInvalidInputError("只能重试该节点最新一次执行尝试")
	}
	if !workflowNodeRunStatusRetryable(selected.Status) {
		return protocol.WorkflowNodeRun{}, newInvalidInputError("只有失败、取消或跳过的节点尝试可以重试")
	}
	return selected, nil
}

func workflowNodeRunStatusRetryable(status protocol.WorkflowNodeRunStatus) bool {
	switch status {
	case protocol.WorkflowNodeRunStatusFailed,
		protocol.WorkflowNodeRunStatusCancelled,
		protocol.WorkflowNodeRunStatusSkipped:
		return true
	default:
		return false
	}
}

func workflowNodeRunAutoRetryAllowed(nodeRun protocol.WorkflowNodeRun) bool {
	retry, ok := workflowMap(nodeRun.Input["retry"])
	if !ok {
		return false
	}
	return workflowRetryMaxAttempts(retry) > nodeRun.Attempt
}

func workflowRetryMaxAttempts(retry map[string]any) int {
	for _, key := range []string{"maxAttempts", "max_attempts", "attempts"} {
		if value := workflowRetryInt(retry[key]); value > 0 {
			return value
		}
	}
	return 0
}

func workflowRetryInt(value any) int {
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	case json.Number:
		if parsed, err := typed.Int64(); err == nil {
			return int(parsed)
		}
	case string:
		if parsed, err := strconv.Atoi(strings.TrimSpace(typed)); err == nil {
			return parsed
		}
	}
	return 0
}

func retryNodeInput(previous protocol.WorkflowNodeRun, request protocol.RetryWorkflowNodeRunRequest) map[string]any {
	input := cloneMap(previous.Input)
	if input == nil {
		input = map[string]any{}
	}
	input["retry_request"] = map[string]any{
		"retry_of_node_run_id": previous.NodeRunID,
		"previous_attempt":     previous.Attempt,
		"reason":               strings.TrimSpace(request.Reason),
		"input":                cloneMap(request.Input),
	}
	return input
}

func (s *Service) dispatchRetriedNodeRun(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	previous protocol.WorkflowNodeRun,
	retry protocol.WorkflowNodeRun,
) (*protocol.WorkflowRun, error) {
	if workflowNodeRunUsesWorkflowExecutor(retry) {
		return s.dispatchRetriedWorkflowNodeRun(ctx, definition, run, previous, retry)
	}
	if workflowNodeRunUsesToolExecutor(retry) {
		return s.dispatchRetriedToolNodeRun(ctx, definition, run, previous, retry)
	}
	contextValue, defaultTargetAgentIDs, err := s.resolveRoomRunContextAndDefaultTargets(ctx, run.ConversationID)
	if err != nil {
		return s.recordNodeRetryDispatchFailure(ctx, run, retry, err)
	}
	targetAgentIDs, err := workflowNodeRunTargetAgentIDs(contextValue, defaultTargetAgentIDs, retry)
	if err != nil {
		return s.recordNodeRetryDispatchFailure(ctx, run, retry, err)
	}
	metadata := retryNodeMetadata(definition, run, previous, retry)
	workflowAddTargetAgentMetadata(metadata, targetAgentIDs)
	dispatchKind := protocol.WorkflowDispatchKindAgent
	if retry.ExecutorType == protocol.WorkflowExecutorTypeRoom {
		dispatchKind = protocol.WorkflowDispatchKindRoom
	}
	delivery, err := s.deliverWorkflowRoomChat(ctx, run, retry, dispatchKind, roomrealtime.ChatRequest{
		SessionKey:           run.SessionKey,
		RoomID:               run.RoomID,
		ConversationID:       run.ConversationID,
		Content:              renderRoomNodeRetryInstruction(definition, run, previous, retry),
		TargetAgentIDs:       targetAgentIDs,
		BroadcastUserMessage: true,
		Internal:             true,
		EventObserver:        s.observeRoomWorkflowEvent(run, retry.NodeRunID),
		InputOptions: sdkprotocol.OutboundMessageOptions{
			Synthetic: true,
			Purpose:   "workflow_node_retry",
			Metadata:  metadata,
		},
	}, "")
	if err != nil {
		if errors.Is(err, ErrWorkflowDispatchAmbiguous) ||
			delivery.Dispatch.Status != protocol.WorkflowDispatchStatusFailed {
			return &delivery.Run, err
		}
		return s.recordNodeRetryDispatchFailure(ctx, delivery.Run, retry, err)
	}
	if !delivery.Accepted {
		return &delivery.Run, nil
	}
	run = delivery.Run
	if currentNodeRun, ok := findWorkflowNodeRunByID(run.NodeRuns, retry.NodeRunID); ok {
		retry = currentNodeRun
	}
	if workflowNodeRunStatusTerminal(retry.Status) ||
		workflowRunHasDispatchStartedEvent(run, delivery.Dispatch.DispatchID) {
		return &run, nil
	}
	now := s.nowFn()
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    retry.NodeID,
		EventType: "node_retry_dispatched",
		Message:   "Workflow node retry dispatched to the Room runtime.",
		Payload: map[string]any{
			"node_run_id":          retry.NodeRunID,
			"retry_of_node_run_id": previous.NodeRunID,
			"node_key":             retry.NodeKey,
			"attempt":              retry.Attempt,
			"phase":                retryWorkflowString(retry, "phase"),
			"agent_type":           retryWorkflowString(retry, "agent_type"),
			"target_agent_ids":     targetAgentIDs,
			"dispatch_id":          delivery.Dispatch.DispatchID,
			"dispatch_epoch":       delivery.Dispatch.Epoch,
			"idempotency_key":      delivery.Dispatch.IdempotencyKey,
			"round_id":             delivery.Dispatch.RoundID,
			"user_message_id":      delivery.Dispatch.UserMessageID,
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateNodeRunStatusGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		retry.NodeRunID,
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
	return updatedRun, nil
}

func (s *Service) dispatchRetriedWorkflowNodeRun(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	previous protocol.WorkflowNodeRun,
	retry protocol.WorkflowNodeRun,
) (*protocol.WorkflowRun, error) {
	call := workflowWorkflowCallFromRetryNodeRun(retry)
	if strings.TrimSpace(call.Key) == "" {
		call.Key = workflowNodeRunCallKey(previous)
	}
	if strings.TrimSpace(call.Name) == "" && strings.TrimSpace(call.WorkflowID) == "" {
		return s.recordNodeRetryDispatchFailure(ctx, run, retry, newInvalidInputError("workflow node retry 缺少 workflow_id 或 name"))
	}
	updatedRun, err := s.dispatchWorkflowNodeWorkflowCall(ctx, definition, run, retry, call, workflowNodeRunCallIndex(retry), "retry")
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "workflow_child_retry_dispatched", *updatedRun)
	}
	return updatedRun, err
}

func (s *Service) dispatchRetriedToolNodeRun(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	previous protocol.WorkflowNodeRun,
	retry protocol.WorkflowNodeRun,
) (*protocol.WorkflowRun, error) {
	call := workflowToolCallFromRetryNodeRun(retry)
	if strings.TrimSpace(call.Key) == "" {
		call.Key = workflowNodeRunCallKey(previous)
	}
	if strings.TrimSpace(call.Name) == "" {
		return s.recordNodeRetryDispatchFailure(ctx, run, retry, newInvalidInputError("workflow tool node retry 缺少 tool name"))
	}
	updatedRun, err := s.dispatchWorkflowNodeToolCall(ctx, definition, run, retry, call, workflowNodeRunCallIndex(retry), "retry")
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "workflow_tool_retry_dispatched", *updatedRun)
	}
	if err == nil && updatedRun != nil && workflowRunStatusAutoResumable(updatedRun.Status) {
		resumedRun, resumeErr := s.resumeWorkflowRunUnlocked(ctx, run.OwnerUserID, run.RunID, workflowResumeOptions{
			ResumeEvent: &workflowResumeEvent{
				Source: "workflow_tool_retry_completed",
			},
		})
		if resumeErr != nil {
			return resumedRun, resumeErr
		}
		if resumedRun != nil {
			updatedRun = resumedRun
		}
	}
	return updatedRun, err
}

func (s *Service) recordNodeRetryDispatchFailure(ctx context.Context, run protocol.WorkflowRun, retry protocol.WorkflowNodeRun, cause error) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	message := "Workflow node retry could not be dispatched to the Room runtime."
	if cause != nil {
		message = cause.Error()
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    retry.NodeID,
		EventType: "node_retry_dispatch_failed",
		Message:   message,
		Payload: map[string]any{
			"node_run_id": retry.NodeRunID,
			"node_key":    retry.NodeKey,
			"attempt":     retry.Attempt,
		},
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	workflowExecutionSetTerminal(execution, protocol.WorkflowRunStatusFailed, protocol.WorkflowRunTerminalKindNode, event, message)
	execution.UpdatedAt = now
	failedRun, err := s.repo.UpdateNodeRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		retry.NodeRunID,
		protocol.WorkflowNodeRunStatusFailed,
		message,
		nil,
		&now,
		protocol.WorkflowRunStatusFailed,
		&now,
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if failedRun != nil {
		s.notifyWorkflowNodeRunChanged(ctx, "node_retry_dispatch_failed", *failedRun, retry)
	}
	return failedRun, cause
}

func workflowWorkflowCallFromRetryNodeRun(nodeRun protocol.WorkflowNodeRun) workflowScriptWorkflowCall {
	return workflowScriptWorkflowCall{
		Key:                workflowNodeRunCallKey(nodeRun),
		Name:               workflowString(nodeRun.Input["workflow_name"]),
		WorkflowID:         workflowString(nodeRun.Input["workflow_id"]),
		Label:              workflowString(nodeRun.Input["label"]),
		Checkpoint:         workflowString(nodeRun.Input["checkpoint"]),
		Phase:              workflowString(nodeRun.Input["phase"]),
		Args:               nodeRun.Input["args"],
		Metadata:           workflowStringMetadata(nodeRun.Input["metadata"]),
		StructuredMetadata: workflowStructuredMetadata(nodeRun.Input["metadata"]),
	}
}

func workflowStringMetadata(value any) map[string]string {
	source, ok := workflowMap(value)
	if !ok || len(source) == 0 {
		return nil
	}
	metadata := make(map[string]string, len(source))
	for key, raw := range source {
		key = strings.TrimSpace(key)
		text := strings.TrimSpace(workflowScriptMetadataStringValue(raw))
		if key == "" || text == "" {
			continue
		}
		metadata[key] = text
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}

func workflowNodeRunCallIndex(nodeRun protocol.WorkflowNodeRun) int {
	return workflowRetryInt(nodeRun.Input["call_index"])
}

func renderRoomNodeRetryInstruction(definition protocol.WorkflowDefinition, run protocol.WorkflowRun, previous protocol.WorkflowNodeRun, retry protocol.WorkflowNodeRun) string {
	var builder strings.Builder
	builder.WriteString("Retry this workflow node in the current Room.\n\n")
	builder.WriteString("Workflow: ")
	builder.WriteString(definition.Title)
	builder.WriteString("\nWorkflow ID: ")
	builder.WriteString(definition.WorkflowID)
	builder.WriteString("\nRun ID: ")
	builder.WriteString(run.RunID)
	builder.WriteString("\nNode: ")
	builder.WriteString(retry.NodeKey)
	if nodeTitle := workflowNodeTitle(definition.Nodes, retry.NodeKey); nodeTitle != "" {
		builder.WriteString(" - ")
		builder.WriteString(nodeTitle)
	}
	builder.WriteString("\nAttempt: ")
	builder.WriteString(fmt.Sprintf("%d", retry.Attempt))
	builder.WriteString("\nRetry of node run: ")
	builder.WriteString(previous.NodeRunID)
	builder.WriteString("\n\nTask metadata for this retry:\n```json\n")
	metadata := retryNodeMetadata(definition, run, previous, retry)
	if encoded, err := json.MarshalIndent(metadata, "", "  "); err == nil {
		builder.Write(encoded)
	}
	builder.WriteString("\n```\n")
	builder.WriteString("When launching the retry subagent or task, pass these metadata fields. If the task tool has no metadata field, include this JSON in the subagent prompt.\n")
	builder.WriteString("\n")
	workflowWriteCommandContext(&builder, run)
	if previous.TaskID != "" {
		builder.WriteString("\nPrevious task ID: ")
		builder.WriteString(previous.TaskID)
	}
	if previous.Error != "" {
		builder.WriteString("\nPrevious error: ")
		builder.WriteString(previous.Error)
	}
	builder.WriteString("\n\nRetry input:\n```json\n")
	if encoded, err := json.MarshalIndent(retry.Input, "", "  "); err == nil {
		builder.Write(encoded)
	}
	builder.WriteString("\n```\n\n")
	if schema, ok := workflowMap(retry.Input["schema"]); ok && len(schema) > 0 {
		if encoded, err := json.MarshalIndent(schema, "", "  "); err == nil {
			builder.WriteString("Structured output schema:\n```json\n")
			builder.Write(encoded)
			builder.WriteString("\n```\n\n")
		}
	}
	if prompt := strings.TrimSpace(workflowString(retry.Input["prompt"])); prompt != "" {
		builder.WriteString("Workflow node prompt:\n")
		builder.WriteString(prompt)
		builder.WriteString("\n\n")
	}
	builder.WriteString("Execute only this node attempt. Preserve evidence, report the node result back to the Room, and do not rerun unrelated workflow nodes unless explicitly needed to recover this retry.")
	return builder.String()
}

func retryNodeMetadata(definition protocol.WorkflowDefinition, run protocol.WorkflowRun, previous protocol.WorkflowNodeRun, retry protocol.WorkflowNodeRun) map[string]string {
	metadata := map[string]string{
		"workflow_id":          definition.WorkflowID,
		"run_id":               run.RunID,
		"node_key":             retry.NodeKey,
		"node_run_id":          retry.NodeRunID,
		"retry_of_node_run_id": previous.NodeRunID,
	}
	for _, key := range []string{"goal_id", "goal_task_id", "workflow_call_key", "workflow_call_label", "workflow_checkpoint", "workflow_phase", "workflow_agent_type"} {
		if value := retryWorkflowString(retry, key); value != "" {
			metadata[key] = value
		}
	}
	if strings.TrimSpace(run.GoalID) != "" {
		metadata["goal_id"] = strings.TrimSpace(run.GoalID)
	}
	if strings.TrimSpace(run.GoalTaskID) != "" {
		metadata["goal_task_id"] = strings.TrimSpace(run.GoalTaskID)
	}
	if value := retryWorkflowString(retry, "call_key"); value != "" && metadata["workflow_call_key"] == "" {
		metadata["workflow_call_key"] = value
	}
	if value := retryWorkflowString(retry, "label"); value != "" && metadata["workflow_call_label"] == "" {
		metadata["workflow_call_label"] = value
	}
	if value := retryWorkflowString(retry, "checkpoint"); value != "" && metadata["workflow_checkpoint"] == "" {
		metadata["workflow_checkpoint"] = value
	}
	if value := retryWorkflowString(retry, "phase"); value != "" && metadata["workflow_phase"] == "" {
		metadata["workflow_phase"] = value
	}
	if value := retryWorkflowString(retry, "agent_type"); value != "" && metadata["workflow_agent_type"] == "" {
		metadata["workflow_agent_type"] = value
	}
	return metadata
}

func preserveRetryWorkflowMetadata(previous protocol.WorkflowNodeRun, retry *protocol.WorkflowNodeRun) {
	if retry == nil {
		return
	}
	if retry.Input == nil {
		retry.Input = map[string]any{}
	}
	for _, key := range []string{"call_key", "label", "checkpoint", "phase", "agent_type", "workflow_call_key", "workflow_call_label", "workflow_checkpoint", "workflow_phase", "workflow_agent_type", "goal_id", "goal_task_id"} {
		if retryWorkflowString(*retry, key) != "" {
			continue
		}
		if value := retryWorkflowStringFromMap(previous.Output, key); value != "" {
			retry.Input[key] = value
		}
	}
}

func retryWorkflowString(nodeRun protocol.WorkflowNodeRun, key string) string {
	if value := retryWorkflowStringFromMap(nodeRun.Input, key); value != "" {
		return value
	}
	if metadata, ok := workflowMap(nodeRun.Input["metadata"]); ok {
		if value := retryWorkflowStringFromMap(metadata, key); value != "" {
			return value
		}
	}
	if value := retryWorkflowStringFromMap(nodeRun.Output, key); value != "" {
		return value
	}
	return ""
}

func retryWorkflowStringFromMap(values map[string]any, key string) string {
	if len(values) == 0 {
		return ""
	}
	return strings.TrimSpace(workflowString(values[key]))
}

func workflowNodeTitle(nodes []protocol.WorkflowNode, nodeKey string) string {
	for _, node := range nodes {
		if node.NodeKey == nodeKey {
			return strings.TrimSpace(node.Title)
		}
	}
	return ""
}
