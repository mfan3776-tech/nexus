package goal

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// RecordWorkflowEvent 把绑定到 Goal 的 workflow 进度写入 Goal 事件流。
func (s *Service) RecordWorkflowEvent(ctx context.Context, event protocol.WorkflowChangeEvent) error {
	if err := s.ensureEnabled(); err != nil {
		return err
	}
	goalID := strings.TrimSpace(event.GoalID)
	if goalID == "" {
		return nil
	}
	item, err := s.repo.GetGoal(ctx, goalID)
	if err != nil {
		return err
	}
	if item == nil {
		return nil
	}
	return s.appendEvent(ctx, *item, "workflow_changed", protocol.GoalUpdateSourceSystem, "", workflowGoalEventPayload(event))
}

func workflowGoalEventPayload(event protocol.WorkflowChangeEvent) map[string]any {
	payload := map[string]any{
		"action":      strings.TrimSpace(event.Action),
		"workflow_id": strings.TrimSpace(event.WorkflowID),
	}
	if runID := strings.TrimSpace(event.RunID); runID != "" {
		payload["run_id"] = runID
	}
	if trigger := strings.TrimSpace(event.Trigger); trigger != "" {
		payload["trigger"] = trigger
	}
	if commandName := strings.TrimSpace(event.CommandName); commandName != "" {
		payload["command_name"] = commandName
	}
	if nodeRunID := strings.TrimSpace(event.NodeRunID); nodeRunID != "" {
		payload["node_run_id"] = nodeRunID
	}
	if nodeKey := strings.TrimSpace(event.NodeKey); nodeKey != "" {
		payload["node_key"] = nodeKey
	}
	if event.Attempt > 0 {
		payload["attempt"] = event.Attempt
	}
	if phase := strings.TrimSpace(event.Phase); phase != "" {
		payload["phase"] = phase
	}
	if agentType := strings.TrimSpace(event.AgentType); agentType != "" {
		payload["agent_type"] = agentType
	}
	if roomID := strings.TrimSpace(event.RoomID); roomID != "" {
		payload["room_id"] = roomID
	}
	if conversationID := strings.TrimSpace(event.ConversationID); conversationID != "" {
		payload["conversation_id"] = conversationID
	}
	if goalTaskID := strings.TrimSpace(event.GoalTaskID); goalTaskID != "" {
		payload["goal_task_id"] = goalTaskID
	}
	if event.Status != "" {
		payload["status"] = string(event.Status)
	}
	if event.NodeStatus != "" {
		payload["node_status"] = string(event.NodeStatus)
	}
	if latestPhase := strings.TrimSpace(event.LatestPhase); latestPhase != "" {
		payload["latest_phase"] = latestPhase
	}
	workflowGoalEventPayloadRecovery(payload, event)
	workflowGoalEventPayloadStringList(payload, "active_node_run_ids", event.ActiveNodeRunIDs)
	workflowGoalEventPayloadStringList(payload, "redispatch_active_node_run_ids", event.RedispatchActiveNodeRunIDs)
	workflowGoalEventPayloadStringList(payload, "retryable_node_run_ids", event.RetryableNodeRunIDs)
	if event.NodeCount > 0 {
		payload["node_count"] = event.NodeCount
		payload["active_node_count"] = event.ActiveNodeCount
		payload["completed_node_count"] = event.CompletedNodeCount
		payload["failed_node_count"] = event.FailedNodeCount
		payload["retryable_node_count"] = event.RetryableNodeCount
		payload["redispatch_active_node_count"] = event.RedispatchActiveNodeCount
	}
	return payload
}

func workflowGoalEventPayloadRecovery(payload map[string]any, event protocol.WorkflowChangeEvent) {
	recoveryState := strings.TrimSpace(event.RecoveryState)
	recoveryNextAction := strings.TrimSpace(event.RecoveryNextAction)
	if recoveryState == "" &&
		recoveryNextAction == "" &&
		!event.RecoveryCanResume &&
		!event.RecoveryCanRetry &&
		!event.RecoveryCanRedispatchActive &&
		!event.RecoveryCanPause &&
		!event.RecoveryCanCancel {
		return
	}
	if recoveryState != "" {
		payload["recovery_state"] = recoveryState
	}
	if recoveryNextAction != "" {
		payload["recovery_next_action"] = recoveryNextAction
	}
	payload["recovery_can_resume"] = event.RecoveryCanResume
	payload["recovery_can_retry"] = event.RecoveryCanRetry
	payload["recovery_can_redispatch_active"] = event.RecoveryCanRedispatchActive
	payload["recovery_can_pause"] = event.RecoveryCanPause
	payload["recovery_can_cancel"] = event.RecoveryCanCancel
}

func workflowGoalEventPayloadStringList(payload map[string]any, key string, values []string) {
	if len(values) == 0 {
		return
	}
	items := make([]string, 0, len(values))
	for _, value := range values {
		if item := strings.TrimSpace(value); item != "" {
			items = append(items, item)
		}
	}
	if len(items) > 0 {
		payload[key] = items
	}
}
