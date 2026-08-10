// INPUT: Room runtime task lifecycle events and their owner-scoped Workflow run/attempt identity.
// OUTPUT: Idempotent atomic task/dispatch terminal updates plus post-commit Workflow notifications and continuation.
// POS: Async Room task callback adapter; storage owns the revision/terminal-truth linearization point.
package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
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
		updatedRun, updatedNodeRun, persistErr := s.persistRoomWorkflowTaskEvent(ctx, run, event, taskEvent, preferred)
		if persistErr != nil {
			s.logger.ErrorContext(
				ctx,
				"持久化 Workflow Room task 与 dispatch settlement 失败",
				"workflow_id", run.WorkflowID,
				"run_id", run.RunID,
				"node_run_id", workflowFirstNonEmpty(taskEvent.NodeRunID, preferred),
				"task_id", taskEvent.TaskID,
				"task_status", taskEvent.Status,
				"err", persistErr,
			)
			return
		}
		if updatedRun == nil || updatedNodeRun == nil || strings.TrimSpace(updatedNodeRun.NodeRunID) == "" {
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

func workflowRoomTaskDispatchSettlement(
	run protocol.WorkflowRun,
	taskEvent workflowRoomTaskEvent,
	preferredNodeRunID string,
) *workflowstore.NodeDispatchOutcome {
	if !workflowNodeRunStatusTerminal(taskEvent.Status) {
		return nil
	}
	nodeRun, ok := workflowRoomTaskEventNodeRun(run, taskEvent, preferredNodeRunID)
	if !ok || nodeRun.Dispatch == nil {
		return nil
	}
	dispatch := *nodeRun.Dispatch
	switch dispatch.Status {
	case protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		protocol.WorkflowDispatchStatusSettled:
	default:
		return nil
	}
	eventID := workflowStableDispatchID(
		"wfe_dispatch_settled",
		dispatch.DispatchID,
		taskEvent.TaskID,
		string(taskEvent.Status),
	)
	return &workflowstore.NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   dispatch.DispatchID,
		LeaseOwner:   dispatch.LeaseOwner,
		FencingToken: dispatch.FencingToken,
		ExternalID:   taskEvent.TaskID,
		Receipt: map[string]any{
			"task_id": taskEvent.TaskID,
			"status":  taskEvent.Status,
			"error":   taskEvent.Error,
		},
		Error:      taskEvent.Error,
		OccurredAt: taskEvent.EventTime,
		Event: protocol.WorkflowEvent{
			EventID:   eventID,
			RunID:     run.RunID,
			NodeID:    nodeRun.NodeID,
			EventType: "node_dispatch_settled",
			Message:   "Workflow node Room dispatch reached a terminal task outcome.",
			CreatedAt: taskEvent.EventTime,
		},
	}
}

func (s *Service) persistRoomWorkflowTaskEvent(
	ctx context.Context,
	run protocol.WorkflowRun,
	event protocol.EventMessage,
	taskEvent workflowRoomTaskEvent,
	preferredNodeRunID string,
) (*protocol.WorkflowRun, *protocol.WorkflowNodeRun, error) {
	conflictCount := 0
	for {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		currentRun, err := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
		if err != nil {
			return nil, nil, err
		}
		if currentRun == nil || workflowRunStatusTerminal(currentRun.Status) {
			return nil, nil, nil
		}
		validatedTaskEvent := workflowRoomTaskEventWithSchemaValidation(*currentRun, taskEvent, preferredNodeRunID)
		startedAt := validatedTaskEvent.EventTime
		var finishedAt *time.Time
		if workflowNodeRunStatusTerminal(validatedTaskEvent.Status) {
			finishedAt = &startedAt
		}
		workflowEvent := protocol.WorkflowEvent{
			EventID:   workflowRoomTaskEventID(run.RunID, event, validatedTaskEvent),
			RunID:     run.RunID,
			EventType: workflowNodeTaskEventType(validatedTaskEvent.Status),
			Message:   workflowNodeTaskMessage(validatedTaskEvent),
			Payload:   validatedTaskEvent.Output,
			CreatedAt: validatedTaskEvent.EventTime,
		}
		updatedNodeRun, applyErr := s.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
			OwnerUserID:        run.OwnerUserID,
			RunID:              run.RunID,
			TaskID:             validatedTaskEvent.TaskID,
			SessionKey:         workflowFirstNonEmpty(event.SessionKey, run.SessionKey),
			Status:             validatedTaskEvent.Status,
			Output:             validatedTaskEvent.Output,
			Error:              validatedTaskEvent.Error,
			StartedAt:          &startedAt,
			FinishedAt:         finishedAt,
			Event:              workflowEvent,
			DispatchSettlement: workflowRoomTaskDispatchSettlement(*currentRun, validatedTaskEvent, preferredNodeRunID),
			PreferredNodeRunID: workflowFirstNonEmpty(validatedTaskEvent.NodeRunID, preferredNodeRunID),
			PreferredNodeKey:   validatedTaskEvent.NodeKey,
			Guard: workflowstore.RunTransitionGuard{
				ExpectedRevision: currentRun.Revision,
				AllowedStatuses: []protocol.WorkflowRunStatus{
					protocol.WorkflowRunStatusQueued,
					protocol.WorkflowRunStatusRunning,
					protocol.WorkflowRunStatusPaused,
				},
			},
		})
		if errors.Is(applyErr, workflowstore.ErrRunTransitionConflict) {
			conflictCount++
			if !workflowWaitForRoomTaskReconcile(ctx, conflictCount) {
				return nil, nil, ctx.Err()
			}
			continue
		}
		if applyErr != nil {
			return nil, nil, applyErr
		}
		if updatedNodeRun == nil {
			return nil, nil, nil
		}
		updatedRun, reloadErr := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
		if reloadErr != nil {
			return nil, nil, reloadErr
		}
		if updatedRun == nil || workflowRunStatusTerminal(updatedRun.Status) {
			return nil, nil, nil
		}
		currentNodeRun, ok := findWorkflowNodeRunByID(updatedRun.NodeRuns, updatedNodeRun.NodeRunID)
		if !ok ||
			currentNodeRun.Status != updatedNodeRun.Status ||
			currentNodeRun.TaskID != updatedNodeRun.TaskID ||
			!currentNodeRun.UpdatedAt.Equal(updatedNodeRun.UpdatedAt) {
			return nil, nil, nil
		}
		return updatedRun, &currentNodeRun, nil
	}
}

func workflowWaitForRoomTaskReconcile(ctx context.Context, conflictCount int) bool {
	delay := time.Millisecond
	for step := 1; step < conflictCount && delay < 25*time.Millisecond; step++ {
		delay *= 2
	}
	if delay > 25*time.Millisecond {
		delay = 25 * time.Millisecond
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func workflowRoomTaskEventID(runID string, event protocol.EventMessage, taskEvent workflowRoomTaskEvent) string {
	output := cloneMap(taskEvent.Output)
	delete(output, "event_time")
	delete(output, "session_key")
	fingerprint := map[string]any{
		"run_id":       strings.TrimSpace(runID),
		"task_id":      strings.TrimSpace(taskEvent.TaskID),
		"subtype":      strings.TrimSpace(taskEvent.Subtype),
		"status":       taskEvent.Status,
		"status_raw":   strings.TrimSpace(taskEvent.StatusRaw),
		"workflow_id":  strings.TrimSpace(taskEvent.WorkflowID),
		"node_run_id":  strings.TrimSpace(taskEvent.NodeRunID),
		"node_key":     strings.TrimSpace(taskEvent.NodeKey),
		"error":        strings.TrimSpace(taskEvent.Error),
		"output":       output,
		"message_type": event.EventType,
	}
	sourceID := workflowFirstNonEmpty(
		event.MessageID,
		workflowString(taskEvent.Output["message_id"]),
	)
	if sourceID != "" {
		fingerprint["source_id"] = sourceID
	}
	encoded, _ := json.Marshal(fingerprint)
	digest := sha256.Sum256(encoded)
	return fmt.Sprintf("wfe-room-%x", digest[:16])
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
