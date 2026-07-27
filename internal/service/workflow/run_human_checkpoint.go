package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func (s *Service) recordRunScriptWaitingForHuman(ctx context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun, result workflowScriptResult) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	artifacts, err := s.persistWorkflowScriptArtifacts(ctx, run, result, now)
	if err != nil {
		return nil, err
	}
	if len(artifacts) > 0 {
		run, err = s.reloadWorkflowRun(ctx, run)
		if err != nil {
			return nil, err
		}
	}
	phases := workflowScriptPhaseNames(result.Checkpoints)
	payload := map[string]any{
		"workflow_id":      definition.WorkflowID,
		"pending":          true,
		"agent_calls":      workflowAgentCallSummaries(result.AgentCalls),
		"workflow_calls":   workflowChildCallSummaries(result.WorkflowCalls),
		"room_calls":       workflowRoomCallSummaries(result.RoomCalls),
		"tool_calls":       workflowToolCallSummaries(result.ToolCalls),
		"human_calls":      workflowHumanCallSummaries(result.HumanCalls),
		"checkpoint_count": len(result.Checkpoints),
		"checkpoints":      result.Checkpoints,
		"phase_count":      len(phases),
		"phases":           phases,
		"artifact_count":   len(artifacts),
		"artifacts":        workflowArtifactSummaries(artifacts),
		"log_count":        len(result.Logs),
		"logs":             result.Logs,
	}
	if workflowScriptResultStateCaptured(result) {
		payload["state"] = cloneMap(result.State)
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_waiting_for_human",
		Message:   "Workflow JS script is waiting for a human checkpoint.",
		Payload:   payload,
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	execution.Script.Status = protocol.WorkflowRunScriptStatusWaitingForHuman
	workflowExecutionClearTerminal(execution)
	workflowExecutionCaptureCommittedState(execution, result)
	execution.Script.Failure = nil
	execution.WaitingHumanCheckpoints = workflowExecutionWaitingHumanSnapshots(result)
	execution.FinalResult = nil
	workflowExecutionUpdatePhase(execution, result.Checkpoints)
	execution.UpdatedAt = now
	updatedRun, err := s.repo.UpdateRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusPaused,
		run.Summary,
		"",
		&now,
		nil,
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_waiting_for_human", *updatedRun)
	}
	return updatedRun, err
}

func workflowRunResumeState(run protocol.WorkflowRun, resume *workflowResumeEvent) map[string]any {
	if resume == nil {
		return nil
	}
	checkpointKey := workflowLatestWaitingHumanCheckpointKey(run, strings.TrimSpace(resume.CheckpointKey))
	if checkpointKey == "" {
		return nil
	}
	state := workflowScriptState(run)
	if state == nil {
		state = map[string]any{}
	}
	checkpoints, _ := workflowMap(state["__human_checkpoints"])
	if checkpoints == nil {
		checkpoints = map[string]any{}
	}
	current, _ := workflowMap(checkpoints[checkpointKey])
	next := cloneMap(current)
	if next == nil {
		next = map[string]any{}
	}
	next["status"] = "resumed"
	next["response"] = workflowHumanResumeResponse(resume)
	if reason := strings.TrimSpace(resume.Reason); reason != "" {
		next["reason"] = reason
	}
	checkpoints[checkpointKey] = next
	state["__human_checkpoints"] = checkpoints
	return normalizeWorkflowScriptState(state)
}

func workflowHumanResumeResponse(resume *workflowResumeEvent) any {
	if resume == nil || resume.Response == nil {
		return true
	}
	if normalized, ok := normalizeWorkflowScriptMetadataValue(resume.Response); ok {
		return normalized
	}
	return true
}

func workflowLatestWaitingHumanCheckpointKey(run protocol.WorkflowRun, requestedKey string) string {
	requestedKey = strings.TrimSpace(requestedKey)
	if run.Execution != nil && run.Execution.Version > 0 {
		for _, checkpoint := range run.Execution.WaitingHumanCheckpoints {
			key := strings.TrimSpace(checkpoint.Key)
			if requestedKey != "" && key == requestedKey {
				return key
			}
			if requestedKey == "" && key != "" {
				return key
			}
		}
		return ""
	}
	state := workflowScriptState(run)
	checkpoints, _ := workflowMap(state["__human_checkpoints"])
	if requestedKey != "" {
		if workflowHumanCheckpointWaiting(checkpoints[requestedKey]) {
			return requestedKey
		}
		return ""
	}
	events := workflowExecutionEvents(run)
	for index := len(events) - 1; index >= 0; index-- {
		event := events[index]
		if event.EventType != "script_waiting_for_human" {
			continue
		}
		for _, call := range workflowHumanCallSummaryMaps(event.Payload["human_calls"]) {
			key := workflowString(call["key"])
			if key != "" && workflowHumanCheckpointWaiting(checkpoints[key]) {
				return key
			}
		}
	}
	return ""
}

func workflowHumanCallSummaryMaps(value any) []map[string]any {
	switch typed := value.(type) {
	case []map[string]any:
		return typed
	case []any:
		items := make([]map[string]any, 0, len(typed))
		for _, raw := range typed {
			if item, ok := workflowMap(raw); ok {
				items = append(items, item)
			}
		}
		return items
	default:
		return nil
	}
}

func workflowHumanCheckpointWaiting(value any) bool {
	item, ok := workflowMap(value)
	if !ok {
		return false
	}
	return strings.EqualFold(workflowString(item["status"]), "waiting")
}

func workflowHumanCallSummaries(calls []workflowScriptHumanCall) []map[string]any {
	if len(calls) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(calls))
	for index, call := range calls {
		item := map[string]any{
			"index":      index,
			"key":        call.Key,
			"label":      call.Label,
			"checkpoint": call.Checkpoint,
			"phase":      call.Phase,
			"prompt":     call.Prompt,
			"metadata":   cloneMap(call.StructuredMetadata),
		}
		if len(call.Schema) > 0 {
			item["schema"] = cloneMap(call.Schema)
		}
		result = append(result, item)
	}
	return result
}
