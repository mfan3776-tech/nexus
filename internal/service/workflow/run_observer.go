package workflow

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

type workflowRoomTaskEvent struct {
	Subtype    string
	TaskID     string
	WorkflowID string
	RunID      string
	NodeRunID  string
	NodeKey    string
	Status     protocol.WorkflowNodeRunStatus
	StatusRaw  string
	Output     map[string]any
	Error      string
	EventTime  time.Time
}

func (s *Service) observeRoomWorkflowEvent(run protocol.WorkflowRun, preferredNodeRunID ...string) roomrealtime.RoomEventObserver {
	preferred := ""
	if len(preferredNodeRunID) > 0 {
		preferred = strings.TrimSpace(preferredNodeRunID[0])
	}
	return func(ctx context.Context, event protocol.EventMessage) {
		if s == nil || s.repo == nil {
			return
		}
		taskEvent, ok := workflowRoomTaskEventFromRoomEvent(event, s.nowFn())
		if !ok {
			return
		}
		if !workflowRoomTaskEventMatchesRun(run, taskEvent, preferred) {
			return
		}
		currentRun, err := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
		if err != nil || currentRun == nil || currentRun.Status == protocol.WorkflowRunStatusCancelled {
			return
		}
		taskEvent = workflowRoomTaskEventWithSchemaValidation(*currentRun, taskEvent, preferred)
		startedAt := taskEvent.EventTime
		var finishedAt *time.Time
		if workflowNodeRunStatusTerminal(taskEvent.Status) {
			finishedAt = &startedAt
		}
		workflowEvent := protocol.WorkflowEvent{
			EventID:   s.idFactory("wfe"),
			RunID:     run.RunID,
			EventType: workflowNodeTaskEventType(taskEvent.Status),
			Message:   workflowNodeTaskMessage(taskEvent),
			Payload:   taskEvent.Output,
			CreatedAt: taskEvent.EventTime,
		}
		updatedNodeRun, _ := s.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
			RunID:              run.RunID,
			TaskID:             taskEvent.TaskID,
			SessionKey:         workflowFirstNonEmpty(event.SessionKey, run.SessionKey),
			Status:             taskEvent.Status,
			Output:             taskEvent.Output,
			Error:              taskEvent.Error,
			StartedAt:          &startedAt,
			FinishedAt:         finishedAt,
			Event:              workflowEvent,
			PreferredNodeRunID: workflowFirstNonEmpty(taskEvent.NodeRunID, preferred),
			PreferredNodeKey:   taskEvent.NodeKey,
		})
		if updatedNodeRun != nil &&
			(strings.TrimSpace(updatedNodeRun.NodeRunID) != "") {
			updatedRun, updatedRunErr := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
			if updatedRunErr != nil || updatedRun == nil {
				return
			}
			s.notifyWorkflowNodeRunChanged(ctx, workflowNodeTaskEventType(updatedNodeRun.Status), *updatedRun, *updatedNodeRun)
			if workflowNodeRunStatusTerminal(updatedNodeRun.Status) {
				if !workflowRunStatusAutoResumable(updatedRun.Status) {
					return
				}
				if s.autoRetryWorkflowNodeRun(ctx, run.OwnerUserID, run.RunID, *updatedNodeRun) {
					return
				}
				if workflowNodeRunCallKey(*updatedNodeRun) != "" {
					_, _ = s.resumeWorkflowRun(ctx, run.OwnerUserID, run.RunID, workflowResumeOptions{
						ResumeEvent: &workflowResumeEvent{
							Source: "room_task_update",
						},
					})
				}
			}
		}
	}
}

func workflowRoomTaskEventFromRoomEvent(event protocol.EventMessage, fallback time.Time) (workflowRoomTaskEvent, bool) {
	if event.EventType != protocol.EventTypeMessage {
		return workflowRoomTaskEvent{}, false
	}
	message := event.Data
	if nested, ok := workflowMap(message["message"]); ok {
		message = nested
	}
	metadata, _ := workflowMap(message["metadata"])
	progress, hasProgress := workflowTaskProgressBlock(message["content"])

	subtype := workflowString(metadata["subtype"])
	if subtype == "" && hasProgress {
		subtype = "task_progress"
	}
	if !workflowTaskSubtypeSupported(subtype) {
		return workflowRoomTaskEvent{}, false
	}
	taskID := workflowFirstNonEmpty(workflowString(metadata["task_id"]), workflowString(progress["task_id"]))
	if taskID == "" {
		return workflowRoomTaskEvent{}, false
	}
	statusRaw := workflowFirstNonEmpty(workflowString(metadata["status"]), workflowString(progress["status"]))
	status := workflowNodeRunStatusFromTask(subtype, statusRaw)
	if status == "" {
		return workflowRoomTaskEvent{}, false
	}
	eventTime := workflowRoomEventTime(event, fallback)
	output := workflowTaskOutput(message, metadata, progress, event, subtype, taskID, statusRaw, eventTime)
	status = workflowNodeRunStatusFromOutput(status, output)
	return workflowRoomTaskEvent{
		Subtype:    subtype,
		TaskID:     taskID,
		WorkflowID: workflowFirstNonEmpty(workflowString(metadata["workflow_id"]), workflowString(progress["workflow_id"])),
		RunID:      workflowFirstNonEmpty(workflowString(metadata["run_id"]), workflowString(progress["run_id"])),
		NodeRunID:  workflowFirstNonEmpty(workflowString(metadata["node_run_id"]), workflowString(progress["node_run_id"])),
		NodeKey:    workflowFirstNonEmpty(workflowString(metadata["node_key"]), workflowString(progress["node_key"])),
		Status:     status,
		StatusRaw:  statusRaw,
		Output:     output,
		Error:      workflowTaskError(status, statusRaw, message, metadata),
		EventTime:  eventTime,
	}, true
}

func workflowRoomTaskEventMatchesRun(run protocol.WorkflowRun, taskEvent workflowRoomTaskEvent, preferredNodeRunID string) bool {
	if taskEvent.WorkflowID != "" && taskEvent.WorkflowID != strings.TrimSpace(run.WorkflowID) {
		return false
	}
	if taskEvent.RunID != "" && taskEvent.RunID != strings.TrimSpace(run.RunID) {
		return false
	}
	return taskEvent.WorkflowID != "" ||
		taskEvent.RunID != "" ||
		taskEvent.NodeRunID != "" ||
		taskEvent.NodeKey != "" ||
		strings.TrimSpace(preferredNodeRunID) != ""
}

func workflowTaskSubtypeSupported(subtype string) bool {
	switch strings.TrimSpace(subtype) {
	case "task_started", "task_updated", "task_notification", "task_progress":
		return true
	default:
		return false
	}
}

func workflowNodeRunStatusFromTask(subtype string, status string) protocol.WorkflowNodeRunStatus {
	switch strings.TrimSpace(subtype) {
	case "task_started", "task_progress":
		return protocol.WorkflowNodeRunStatusRunning
	}
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "complete", "succeeded", "success", "done":
		return protocol.WorkflowNodeRunStatusSucceeded
	case "failed", "failure", "error":
		return protocol.WorkflowNodeRunStatusFailed
	case "stopped", "killed", "cancelled", "canceled":
		return protocol.WorkflowNodeRunStatusCancelled
	case "skipped":
		return protocol.WorkflowNodeRunStatusSkipped
	case "", "running", "started", "in_progress", "pending":
		return protocol.WorkflowNodeRunStatusRunning
	default:
		return protocol.WorkflowNodeRunStatusRunning
	}
}

func workflowNodeRunStatusFromOutput(current protocol.WorkflowNodeRunStatus, output map[string]any) protocol.WorkflowNodeRunStatus {
	if current != protocol.WorkflowNodeRunStatusSucceeded {
		return current
	}
	patch, ok := workflowMap(output["patch"])
	if !ok {
		return current
	}
	switch strings.ToLower(strings.TrimSpace(workflowString(patch["status"]))) {
	case "failed", "failure", "error":
		return protocol.WorkflowNodeRunStatusFailed
	case "stopped", "killed", "cancelled", "canceled":
		return protocol.WorkflowNodeRunStatusCancelled
	case "skipped":
		return protocol.WorkflowNodeRunStatusSkipped
	default:
		return current
	}
}

func workflowNodeRunStatusTerminal(status protocol.WorkflowNodeRunStatus) bool {
	switch status {
	case protocol.WorkflowNodeRunStatusSucceeded,
		protocol.WorkflowNodeRunStatusFailed,
		protocol.WorkflowNodeRunStatusSkipped,
		protocol.WorkflowNodeRunStatusCancelled:
		return true
	default:
		return false
	}
}

func workflowNodeTaskEventType(status protocol.WorkflowNodeRunStatus) string {
	switch status {
	case protocol.WorkflowNodeRunStatusSucceeded:
		return "node_task_succeeded"
	case protocol.WorkflowNodeRunStatusFailed:
		return "node_task_failed"
	case protocol.WorkflowNodeRunStatusCancelled:
		return "node_task_cancelled"
	case protocol.WorkflowNodeRunStatusSkipped:
		return "node_task_skipped"
	default:
		return "node_task_running"
	}
}

func workflowNodeTaskMessage(taskEvent workflowRoomTaskEvent) string {
	switch taskEvent.Status {
	case protocol.WorkflowNodeRunStatusSucceeded:
		return "Workflow node task succeeded."
	case protocol.WorkflowNodeRunStatusFailed:
		return "Workflow node task failed."
	case protocol.WorkflowNodeRunStatusCancelled:
		return "Workflow node task was cancelled."
	case protocol.WorkflowNodeRunStatusSkipped:
		return "Workflow node task was skipped."
	default:
		return "Workflow node task is running."
	}
}

func workflowTaskOutput(
	message map[string]any,
	metadata map[string]any,
	progress map[string]any,
	event protocol.EventMessage,
	subtype string,
	taskID string,
	statusRaw string,
	eventTime time.Time,
) map[string]any {
	output := map[string]any{
		"subtype":     subtype,
		"task_id":     taskID,
		"event_time":  eventTime.Format(time.RFC3339Nano),
		"message_id":  workflowString(message["message_id"]),
		"session_key": workflowFirstNonEmpty(event.SessionKey, workflowString(message["session_key"])),
		"agent_id":    workflowFirstNonEmpty(event.AgentID, workflowString(message["agent_id"]), workflowString(metadata["agent_id"])),
	}
	if statusRaw != "" {
		output["status"] = statusRaw
	}
	for _, key := range []string{"agent_type", "description", "model", "name", "output_file", "parent_task_id", "team_name", "tool_use_id", "transcript_path"} {
		if value := workflowFirstNonEmpty(workflowString(metadata[key]), workflowString(progress[key])); value != "" {
			output[key] = value
		}
	}
	for _, key := range []string{"workflow_id", "run_id", "node_key", "node_run_id", "goal_id", "goal_task_id", "workflow_call_key", "workflow_call_label", "workflow_checkpoint", "workflow_phase", "workflow_agent_type"} {
		if value := workflowFirstNonEmpty(workflowString(metadata[key]), workflowString(progress[key])); value != "" {
			output[key] = value
		}
	}
	if patch, ok := workflowMap(metadata["patch"]); ok && len(patch) > 0 {
		output["patch"] = patch
	}
	if usage, ok := workflowMap(metadata["usage"]); ok && len(usage) > 0 {
		output["usage"] = usage
	} else if usage, ok := workflowMap(progress["usage"]); ok && len(usage) > 0 {
		output["usage"] = usage
	}
	if content := workflowString(message["content"]); content != "" {
		output["content"] = content
	}
	return output
}

func workflowTaskError(status protocol.WorkflowNodeRunStatus, statusRaw string, message map[string]any, metadata map[string]any) string {
	if status != protocol.WorkflowNodeRunStatusFailed && status != protocol.WorkflowNodeRunStatusCancelled {
		return ""
	}
	for _, key := range []string{"error", "summary", "reason"} {
		if value := workflowString(metadata[key]); value != "" {
			return value
		}
	}
	if patch, ok := workflowMap(metadata["patch"]); ok {
		for _, key := range []string{"error", "summary", "reason"} {
			if value := workflowString(patch[key]); value != "" {
				return value
			}
		}
	}
	if content := workflowString(message["content"]); content != "" {
		return content
	}
	return statusRaw
}

func workflowRoomTaskEventWithSchemaValidation(
	run protocol.WorkflowRun,
	taskEvent workflowRoomTaskEvent,
	preferredNodeRunID string,
) workflowRoomTaskEvent {
	if taskEvent.Status != protocol.WorkflowNodeRunStatusSucceeded {
		return taskEvent
	}
	nodeRun, ok := workflowRoomTaskEventNodeRun(run, taskEvent, preferredNodeRunID)
	if !ok {
		return taskEvent
	}
	issues := workflowValidateWorkflowNodeRunOutputSchema(nodeRun, taskEvent.Output)
	if len(issues) == 0 {
		return taskEvent
	}
	next := taskEvent
	next.Status = protocol.WorkflowNodeRunStatusFailed
	next.StatusRaw = "schema_invalid"
	next.Error = "Workflow node output does not match schema: " + strings.Join(issues, ", ")
	next.Output = cloneMap(taskEvent.Output)
	next.Output["schema_validation"] = map[string]any{
		"status": "failed",
		"issues": issues,
	}
	return next
}

func workflowRoomTaskEventNodeRun(
	run protocol.WorkflowRun,
	taskEvent workflowRoomTaskEvent,
	preferredNodeRunID string,
) (protocol.WorkflowNodeRun, bool) {
	for _, nodeRunID := range []string{taskEvent.NodeRunID, preferredNodeRunID} {
		if nodeRun, ok := findWorkflowNodeRunByID(run.NodeRuns, nodeRunID); ok {
			return nodeRun, true
		}
	}
	taskID := strings.TrimSpace(taskEvent.TaskID)
	if taskID != "" {
		for _, nodeRun := range run.NodeRuns {
			if strings.TrimSpace(nodeRun.TaskID) == taskID {
				return nodeRun, true
			}
		}
	}
	nodeKey := strings.TrimSpace(taskEvent.NodeKey)
	if nodeKey != "" {
		for _, nodeRun := range run.NodeRuns {
			if strings.TrimSpace(nodeRun.NodeKey) == nodeKey && workflowNodeRunStatusActive(nodeRun.Status) {
				return nodeRun, true
			}
		}
	}
	return protocol.WorkflowNodeRun{}, false
}

func workflowValidateWorkflowNodeRunOutputSchema(nodeRun protocol.WorkflowNodeRun, output map[string]any) []string {
	schema, ok := workflowMap(nodeRun.Input["schema"])
	if !ok || len(schema) == 0 {
		return nil
	}
	candidate := nodeRun
	candidate.Output = cloneMap(output)
	value := workflowNodeRunResultValue(candidate)
	return workflowValidateHumanCheckpointSchemaValue(value, cloneMap(schema), "output")
}

func workflowRoomEventTime(event protocol.EventMessage, fallback time.Time) time.Time {
	if event.Timestamp > 0 {
		return time.UnixMilli(event.Timestamp).UTC()
	}
	if fallback.IsZero() {
		return time.Now().UTC()
	}
	return fallback.UTC()
}

func workflowTaskProgressBlock(content any) (map[string]any, bool) {
	if block, ok := workflowMap(content); ok && workflowString(block["type"]) == "task_progress" {
		return block, true
	}
	values, ok := content.([]any)
	if !ok {
		return nil, false
	}
	for _, value := range values {
		block, ok := workflowMap(value)
		if !ok || workflowString(block["type"]) != "task_progress" {
			continue
		}
		return block, true
	}
	return nil, false
}

func workflowMap(value any) (map[string]any, bool) {
	switch typed := value.(type) {
	case map[string]any:
		return typed, true
	case protocol.Message:
		return map[string]any(typed), true
	default:
		return nil, false
	}
}

func workflowString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(typed)
	case []byte:
		return strings.TrimSpace(string(typed))
	default:
		return strings.TrimSpace(fmt.Sprint(typed))
	}
}

func workflowFirstNonEmpty(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
