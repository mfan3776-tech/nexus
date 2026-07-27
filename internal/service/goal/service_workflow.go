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
	if event.RunRevision > 0 {
		payload["run_revision"] = event.RunRevision
	}
	if event.LastEventSequence > 0 {
		payload["last_event_sequence"] = event.LastEventSequence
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
	if childRunID := strings.TrimSpace(event.ChildRunID); childRunID != "" {
		payload["child_run_id"] = childRunID
	}
	if childWorkflowID := strings.TrimSpace(event.ChildWorkflowID); childWorkflowID != "" {
		payload["child_workflow_id"] = childWorkflowID
	}
	if event.ChildStatus != "" {
		payload["child_status"] = string(event.ChildStatus)
	}
	if event.ChildRunReused {
		payload["child_run_reused"] = true
	}
	if childRunReuseReason := strings.TrimSpace(event.ChildRunReuseReason); childRunReuseReason != "" {
		payload["child_run_reuse_reason"] = childRunReuseReason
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
	workflowGoalEventPayloadSuggestedActions(payload, event.RecoverySuggestedActions)
	workflowGoalEventPayloadProvenance(payload, event.WorkflowProvenance)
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

func workflowGoalEventPayloadProvenance(payload map[string]any, provenance *protocol.WorkflowRunProvenance) {
	if provenance == nil {
		return
	}
	item := map[string]any{}
	workflowGoalEventPayloadString(item, "workflow_id", provenance.WorkflowID)
	workflowGoalEventPayloadString(item, "name", provenance.Name)
	workflowGoalEventPayloadString(item, "title", provenance.Title)
	workflowGoalEventPayloadString(item, "command_name", provenance.CommandName)
	workflowGoalEventPayloadString(item, "definition_source", provenance.DefinitionSource)
	workflowGoalEventPayloadString(item, "file_source_type", provenance.FileSourceType)
	workflowGoalEventPayloadString(item, "file_path", provenance.FilePath)
	workflowGoalEventPayloadString(item, "trace_path", provenance.TracePath)
	workflowGoalEventPayloadString(item, "source_script_path", provenance.SourceScriptPath)
	workflowGoalEventPayloadString(item, "script_path", provenance.ScriptPath)
	workflowGoalEventPayloadString(item, "template_id", provenance.TemplateID)
	workflowGoalEventPayloadString(item, "template_title", provenance.TemplateTitle)
	workflowGoalEventPayloadStringList(item, "capabilities", provenance.Capabilities)
	if len(provenance.Phases) > 0 {
		phases := make([]map[string]any, 0, len(provenance.Phases))
		for _, phase := range provenance.Phases {
			phaseItem := map[string]any{}
			workflowGoalEventPayloadString(phaseItem, "title", phase.Title)
			workflowGoalEventPayloadString(phaseItem, "detail", phase.Detail)
			if len(phaseItem) > 0 {
				phases = append(phases, phaseItem)
			}
		}
		if len(phases) > 0 {
			item["phases"] = phases
		}
	}
	workflowGoalEventPayloadInt64(item, "subagent_count", provenance.SubagentCount)
	workflowGoalEventPayloadInt64(item, "transcript_count", provenance.TranscriptCount)
	workflowGoalEventPayloadInt64(item, "tool_use_event_count", provenance.ToolUseEventCount)
	if trace := workflowGoalEventPayloadClaudeTrace(provenance.ClaudeTrace); len(trace) > 0 {
		item["claude_trace"] = trace
	}
	if len(item) > 0 {
		payload["workflow_provenance"] = item
	}
}

func workflowGoalEventPayloadClaudeTrace(trace *protocol.WorkflowClaudeTrace) map[string]any {
	if trace == nil {
		return nil
	}
	item := map[string]any{}
	workflowGoalEventPayloadString(item, "run_id", trace.RunID)
	workflowGoalEventPayloadString(item, "workflow_name", trace.WorkflowName)
	workflowGoalEventPayloadString(item, "status", trace.Status)
	workflowGoalEventPayloadString(item, "summary", trace.Summary)
	workflowGoalEventPayloadString(item, "timestamp", trace.Timestamp)
	workflowGoalEventPayloadString(item, "default_model", trace.DefaultModel)
	workflowGoalEventPayloadString(item, "script_path", trace.ScriptPath)
	workflowGoalEventPayloadInt64(item, "agent_count", trace.AgentCount)
	workflowGoalEventPayloadInt64(item, "duration_ms", trace.DurationMs)
	workflowGoalEventPayloadInt64(item, "total_tokens", trace.TotalTokens)
	workflowGoalEventPayloadInt64(item, "total_tool_calls", trace.TotalToolCalls)
	workflowGoalEventPayloadInt64(item, "logs_count", trace.LogsCount)
	if subagents := workflowGoalEventPayloadClaudeSubagents(trace.Subagents); len(subagents) > 0 {
		item["subagents"] = subagents
	}
	return item
}

func workflowGoalEventPayloadClaudeSubagents(summary *protocol.WorkflowClaudeSubagentSummary) map[string]any {
	if summary == nil {
		return nil
	}
	item := map[string]any{}
	workflowGoalEventPayloadString(item, "directory", summary.Directory)
	workflowGoalEventPayloadInt64(item, "agent_count", summary.AgentCount)
	workflowGoalEventPayloadInt64(item, "transcript_count", summary.TranscriptCount)
	workflowGoalEventPayloadInt64(item, "message_count", summary.MessageCount)
	workflowGoalEventPayloadInt64(item, "tool_use_event_count", summary.ToolUseEventCount)
	workflowGoalEventPayloadInt64(item, "input_tokens", summary.InputTokens)
	workflowGoalEventPayloadInt64(item, "output_tokens", summary.OutputTokens)
	workflowGoalEventPayloadInt64(item, "max_spawn_depth", summary.MaxSpawnDepth)
	if len(summary.AgentTypes) > 0 {
		agentTypes := map[string]int64{}
		for key, value := range summary.AgentTypes {
			if key = strings.TrimSpace(key); key != "" && value > 0 {
				agentTypes[key] = value
			}
		}
		if len(agentTypes) > 0 {
			item["agent_types"] = agentTypes
		}
	}
	return item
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

func workflowGoalEventPayloadSuggestedActions(payload map[string]any, actions []protocol.WorkflowRunSuggestedAction) {
	if len(actions) == 0 {
		return
	}
	items := make([]map[string]any, 0, len(actions))
	for _, action := range actions {
		item := workflowGoalEventPayloadSuggestedAction(action)
		if len(item) > 0 {
			items = append(items, item)
		}
	}
	if len(items) > 0 {
		payload["recovery_suggested_actions"] = items
	}
}

func workflowGoalEventPayloadSuggestedAction(action protocol.WorkflowRunSuggestedAction) map[string]any {
	item := map[string]any{}
	workflowGoalEventPayloadString(item, "action", action.Action)
	workflowGoalEventPayloadString(item, "tool", action.Tool)
	if action.Priority > 0 {
		item["priority"] = action.Priority
	}
	workflowGoalEventPayloadString(item, "kind", action.Kind)
	workflowGoalEventPayloadString(item, "reason", action.Reason)
	if len(action.Args) > 0 {
		item["args"] = cloneMap(action.Args)
	}
	workflowGoalEventPayloadString(item, "node_run_id", action.NodeRunID)
	workflowGoalEventPayloadString(item, "node_key", action.NodeKey)
	workflowGoalEventPayloadString(item, "status", action.Status)
	workflowGoalEventPayloadString(item, "checkpoint_key", action.CheckpointKey)
	workflowGoalEventPayloadString(item, "checkpoint", action.Checkpoint)
	workflowGoalEventPayloadString(item, "phase", action.Phase)
	if len(action.ResponseSchema) > 0 {
		item["response_schema"] = cloneMap(action.ResponseSchema)
	}
	workflowGoalEventPayloadSuggestedResponseFields(item, action.ResponseFields)
	workflowGoalEventPayloadString(item, "agent_type", action.AgentType)
	workflowGoalEventPayloadStringList(item, "active_node_run_ids", action.ActiveNodeRunIDs)
	workflowGoalEventPayloadStringList(item, "node_run_ids", action.NodeRunIDs)
	workflowGoalEventPayloadSuggestedNodeContexts(item, action.NodeContexts)
	return item
}

func workflowGoalEventPayloadSuggestedResponseFields(
	payload map[string]any,
	fields []protocol.WorkflowRunSuggestedResponseField,
) {
	if len(fields) == 0 {
		return
	}
	items := make([]map[string]any, 0, len(fields))
	for _, field := range fields {
		item := map[string]any{}
		workflowGoalEventPayloadString(item, "key", field.Key)
		workflowGoalEventPayloadString(item, "type", field.Type)
		if field.Required {
			item["required"] = true
		}
		workflowGoalEventPayloadString(item, "title", field.Title)
		workflowGoalEventPayloadString(item, "description", field.Description)
		workflowGoalEventPayloadStringList(item, "enum", field.Enum)
		if len(item) > 0 {
			items = append(items, item)
		}
	}
	if len(items) > 0 {
		payload["response_fields"] = items
	}
}

func workflowGoalEventPayloadSuggestedNodeContexts(payload map[string]any, contexts []protocol.WorkflowRunSuggestedNodeContext) {
	if len(contexts) == 0 {
		return
	}
	items := make([]map[string]any, 0, len(contexts))
	for _, context := range contexts {
		item := map[string]any{}
		workflowGoalEventPayloadString(item, "node_run_id", context.NodeRunID)
		workflowGoalEventPayloadString(item, "node_key", context.NodeKey)
		workflowGoalEventPayloadString(item, "status", context.Status)
		workflowGoalEventPayloadString(item, "phase", context.Phase)
		workflowGoalEventPayloadString(item, "agent_type", context.AgentType)
		if len(item) > 0 {
			items = append(items, item)
		}
	}
	if len(items) > 0 {
		payload["node_contexts"] = items
	}
}

func workflowGoalEventPayloadString(payload map[string]any, key string, value string) {
	if item := strings.TrimSpace(value); item != "" {
		payload[key] = item
	}
}

func workflowGoalEventPayloadInt64(payload map[string]any, key string, value int64) {
	if value > 0 {
		payload[key] = value
	}
}
