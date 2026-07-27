// INPUT: Persisted WorkflowRun rows, legacy execution events, and normalized JS runtime results.
// OUTPUT: Versioned canonical execution snapshots and committed script state projections.
// POS: Durable execution truth shared by dispatch, recovery, HTTP, MCP, Room, and Goal projections.
package workflow

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

const workflowRunExecutionSnapshotVersion = 2

func workflowRunTransitionGuard(
	run protocol.WorkflowRun,
	allowedStatuses ...protocol.WorkflowRunStatus,
) workflowstore.RunTransitionGuard {
	if len(allowedStatuses) == 0 {
		allowedStatuses = []protocol.WorkflowRunStatus{run.Status}
	}
	return workflowstore.RunTransitionGuard{
		ExpectedRevision: run.Revision,
		AllowedStatuses:  allowedStatuses,
	}
}

func (s *Service) resolveWorkflowRunTransitionConflict(
	ctx context.Context,
	run protocol.WorkflowRun,
	err error,
) (*protocol.WorkflowRun, error) {
	if !errors.Is(err, workflowstore.ErrRunTransitionConflict) {
		return nil, err
	}
	current, getErr := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
	if getErr != nil {
		return nil, errors.Join(err, getErr)
	}
	return current, errors.Join(ErrRunConflict, err)
}

func (s *Service) reloadWorkflowRun(ctx context.Context, run protocol.WorkflowRun) (protocol.WorkflowRun, error) {
	current, err := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		return protocol.WorkflowRun{}, err
	}
	if current == nil {
		return protocol.WorkflowRun{}, ErrRunNotFound
	}
	return *current, nil
}

func (s *Service) resolveWorkflowRunValueTransitionConflict(
	ctx context.Context,
	run protocol.WorkflowRun,
	err error,
) (protocol.WorkflowRun, error) {
	current, transitionErr := s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	if current != nil {
		return *current, transitionErr
	}
	return run, transitionErr
}

func newWorkflowRunExecutionSnapshot(now time.Time) *protocol.WorkflowRunExecutionSnapshot {
	return &protocol.WorkflowRunExecutionSnapshot{
		Version: workflowRunExecutionSnapshotVersion,
		Script: protocol.WorkflowRunScriptSnapshot{
			Status:  protocol.WorkflowRunScriptStatusNotStarted,
			Attempt: 1,
		},
		UpdatedAt: now.UTC(),
	}
}

func workflowRunExecutionSnapshot(run protocol.WorkflowRun) *protocol.WorkflowRunExecutionSnapshot {
	if run.Execution != nil && run.Execution.Version > 0 {
		return cloneWorkflowRunExecutionSnapshot(run.Execution)
	}
	return workflowLegacyRunExecutionSnapshot(run)
}

func workflowRunCommittedState(run protocol.WorkflowRun) (map[string]any, bool) {
	if run.Execution != nil && run.Execution.Version > 0 {
		if !run.Execution.Script.StateCaptured {
			return nil, false
		}
		state := cloneWorkflowExecutionMap(run.Execution.Script.State)
		if state == nil {
			state = map[string]any{}
		}
		return state, true
	}
	return workflowLegacyScriptState(run)
}

func workflowExecutionEvents(run protocol.WorkflowRun) []protocol.WorkflowEvent {
	if run.Execution == nil && run.ExecutionEvents != nil {
		return run.ExecutionEvents
	}
	return run.Events
}

func workflowLegacyScriptState(run protocol.WorkflowRun) (map[string]any, bool) {
	var state map[string]any
	captured := false
	for _, event := range workflowExecutionEvents(run) {
		switch event.EventType {
		case "script_yielded", "script_completed", "script_waiting_for_human", "run_resumed":
		default:
			continue
		}
		rawState, exists := event.Payload["state"]
		if !exists {
			continue
		}
		next, ok := workflowMap(rawState)
		if !ok {
			continue
		}
		normalized := normalizeWorkflowScriptState(next)
		if normalized == nil {
			normalized = map[string]any{}
		}
		state = workflowScriptStateWithResumeOverrides(state, normalized)
		captured = true
	}
	if !captured {
		return nil, false
	}
	if state == nil {
		state = map[string]any{}
	}
	return cloneWorkflowExecutionMap(state), true
}

func workflowLegacyRunExecutionSnapshot(run protocol.WorkflowRun) *protocol.WorkflowRunExecutionSnapshot {
	events := workflowExecutionEvents(run)
	execution := newWorkflowRunExecutionSnapshot(run.UpdatedAt)
	execution.LastEventSequence = run.LastEventSequence
	if len(events) > 0 {
		execution.LastEventID = events[len(events)-1].EventID
	}
	execution.LatestPhase = workflowLatestPhaseFromEvents(events)
	execution.Script.Attempt = 1
	for _, event := range events {
		if event.EventType == "script_retry_started" {
			execution.Script.Attempt++
		}
	}
	if state, captured := workflowLegacyScriptState(run); captured {
		execution.Script.State = state
		execution.Script.StateCaptured = true
	}
	execution.Script.Status = workflowLegacyScriptStatus(events)
	if execution.Script.Status == protocol.WorkflowRunScriptStatusFailed {
		if failedEvent := workflowLatestEventOfType(events, "script_failed"); failedEvent != nil {
			failure := &protocol.WorkflowRunScriptFailure{
				Error:    workflowFirstNonEmpty(workflowString(failedEvent.Payload["error"]), failedEvent.Message),
				EventID:  failedEvent.EventID,
				Attempt:  execution.Script.Attempt,
				FailedAt: failedEvent.CreatedAt,
			}
			if rawState, exists := failedEvent.Payload["state"]; exists {
				if state, ok := workflowMap(rawState); ok {
					failure.State = normalizeWorkflowScriptState(state)
					if failure.State == nil {
						failure.State = map[string]any{}
					}
					failure.StateCaptured = true
				}
			}
			execution.Script.Failure = failure
		}
	}
	if execution.Script.Status == protocol.WorkflowRunScriptStatusCompleted {
		if completedEvent := workflowLatestEventOfType(events, "script_completed"); completedEvent != nil {
			if value, exists := completedEvent.Payload["value"]; exists {
				execution.FinalResult = &protocol.WorkflowRunFinalResultSnapshot{
					Value:       cloneWorkflowExecutionValue(value),
					EventID:     completedEvent.EventID,
					CompletedAt: completedEvent.CreatedAt,
				}
			}
		}
	}
	execution.WaitingHumanCheckpoints = workflowLegacyWaitingHumanSnapshots(events, execution.Script.State)
	execution.Terminal = workflowLegacyTerminalSnapshot(run, events)
	return execution
}

func workflowLegacyTerminalSnapshot(run protocol.WorkflowRun, executionEvents []protocol.WorkflowEvent) *protocol.WorkflowRunTerminalSnapshot {
	var selected *protocol.WorkflowEvent
	seen := map[string]struct{}{}
	for _, events := range [][]protocol.WorkflowEvent{executionEvents, run.Events} {
		for index := range events {
			event := events[index]
			if _, ok := workflowTerminalFromEvent(event); !ok {
				continue
			}
			if event.EventID != "" {
				if _, exists := seen[event.EventID]; exists {
					continue
				}
				seen[event.EventID] = struct{}{}
			}
			if selected == nil ||
				event.EventSequence > selected.EventSequence ||
				(event.EventSequence == selected.EventSequence && event.CreatedAt.After(selected.CreatedAt)) {
				next := event
				selected = &next
			}
		}
	}
	if selected == nil {
		return nil
	}
	terminal, _ := workflowTerminalFromEvent(*selected)
	return terminal
}

func workflowTerminalFromEvent(event protocol.WorkflowEvent) (*protocol.WorkflowRunTerminalSnapshot, bool) {
	status := protocol.WorkflowRunStatus("")
	kind := protocol.WorkflowRunTerminalKind("")
	switch strings.TrimSpace(event.EventType) {
	case "script_failed":
		status = protocol.WorkflowRunStatusFailed
		kind = protocol.WorkflowRunTerminalKindScript
	case "script_completed":
		status, _, _ = workflowRunStatusFromScriptValue(event.Payload["value"])
		kind = protocol.WorkflowRunTerminalKindResult
	case "room_dispatch_failed":
		status = protocol.WorkflowRunStatusFailed
		kind = protocol.WorkflowRunTerminalKindDispatch
	case "node_dispatch_failed", "node_retry_dispatch_failed", "workflow_child_dispatch_failed":
		status = protocol.WorkflowRunStatusFailed
		kind = protocol.WorkflowRunTerminalKindNode
	case "run_cancelled":
		status = protocol.WorkflowRunStatusCancelled
		kind = protocol.WorkflowRunTerminalKindControl
	default:
		return nil, false
	}
	return &protocol.WorkflowRunTerminalSnapshot{
		Status:     status,
		Kind:       kind,
		EventID:    strings.TrimSpace(event.EventID),
		Message:    workflowFirstNonEmpty(workflowString(event.Payload["error"]), event.Message),
		OccurredAt: event.CreatedAt.UTC(),
	}, true
}

func workflowLegacyScriptStatus(events []protocol.WorkflowEvent) protocol.WorkflowRunScriptStatus {
	for index := len(events) - 1; index >= 0; index-- {
		switch events[index].EventType {
		case "script_completed":
			return protocol.WorkflowRunScriptStatusCompleted
		case "script_failed":
			return protocol.WorkflowRunScriptStatusFailed
		case "script_retry_started":
			return protocol.WorkflowRunScriptStatusRetrying
		case "script_waiting_for_human":
			return protocol.WorkflowRunScriptStatusWaitingForHuman
		case "script_yielded":
			return protocol.WorkflowRunScriptStatusYielded
		case "run_resumed":
			return protocol.WorkflowRunScriptStatusRunning
		case "run_cancelled":
			return protocol.WorkflowRunScriptStatusCancelled
		case "run_created":
			return protocol.WorkflowRunScriptStatusNotStarted
		}
	}
	return protocol.WorkflowRunScriptStatusNotStarted
}

func workflowLatestPhaseFromEvents(events []protocol.WorkflowEvent) string {
	for index := len(events) - 1; index >= 0; index-- {
		if phase := latestWorkflowEventPhase(events[index].Payload); phase != "" {
			return phase
		}
	}
	return ""
}

func workflowLatestEventOfType(events []protocol.WorkflowEvent, eventType string) *protocol.WorkflowEvent {
	for index := len(events) - 1; index >= 0; index-- {
		if events[index].EventType == eventType {
			result := events[index]
			return &result
		}
	}
	return nil
}

func workflowLegacyWaitingHumanSnapshots(events []protocol.WorkflowEvent, state map[string]any) []protocol.WorkflowRunHumanCheckpointSnapshot {
	checkpoints, _ := workflowMap(state["__human_checkpoints"])
	if len(checkpoints) == 0 {
		return nil
	}
	detailsByKey := map[string]map[string]any{}
	orderedKeys := []string{}
	seen := map[string]struct{}{}
	for _, event := range events {
		if event.EventType != "script_waiting_for_human" {
			continue
		}
		for _, call := range workflowHumanCallSummaryMaps(event.Payload["human_calls"]) {
			key := workflowString(call["key"])
			if key == "" {
				continue
			}
			if _, exists := seen[key]; !exists {
				orderedKeys = append(orderedKeys, key)
				seen[key] = struct{}{}
			}
			detailsByKey[key] = cloneWorkflowExecutionMap(call)
		}
	}
	remaining := make([]string, 0)
	for key, raw := range checkpoints {
		if !workflowHumanCheckpointWaiting(raw) {
			continue
		}
		if _, exists := seen[key]; !exists {
			remaining = append(remaining, key)
		}
	}
	sort.Strings(remaining)
	orderedKeys = append(orderedKeys, remaining...)
	result := make([]protocol.WorkflowRunHumanCheckpointSnapshot, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		if !workflowHumanCheckpointWaiting(checkpoints[key]) {
			continue
		}
		details := cloneWorkflowExecutionMap(detailsByKey[key])
		if details == nil {
			details = map[string]any{"key": key}
		} else {
			details["key"] = key
		}
		result = append(result, protocol.WorkflowRunHumanCheckpointSnapshot{Key: key, Details: details})
	}
	return result
}

func workflowExecutionCaptureCommittedState(execution *protocol.WorkflowRunExecutionSnapshot, result workflowScriptResult) {
	if execution == nil || !workflowScriptResultStateCaptured(result) {
		return
	}
	execution.Script.State = cloneWorkflowExecutionMap(result.State)
	if execution.Script.State == nil {
		execution.Script.State = map[string]any{}
	}
	execution.Script.StateCaptured = true
}

func workflowScriptResultStateCaptured(result workflowScriptResult) bool {
	return result.StateCaptured || result.State != nil
}

func workflowExecutionUpdatePhase(execution *protocol.WorkflowRunExecutionSnapshot, checkpoints []workflowScriptCheckpoint) {
	if execution == nil {
		return
	}
	phases := workflowScriptPhaseNames(checkpoints)
	if len(phases) > 0 {
		execution.LatestPhase = strings.TrimSpace(phases[len(phases)-1])
	}
}

func workflowExecutionWaitingHumanSnapshots(result workflowScriptResult) []protocol.WorkflowRunHumanCheckpointSnapshot {
	calls := workflowHumanCallSummaries(result.HumanCalls)
	items := make([]protocol.WorkflowRunHumanCheckpointSnapshot, 0, len(calls))
	for _, call := range calls {
		key := workflowString(call["key"])
		if key == "" {
			continue
		}
		details := cloneWorkflowExecutionMap(call)
		details["key"] = key
		items = append(items, protocol.WorkflowRunHumanCheckpointSnapshot{Key: key, Details: details})
	}
	return items
}

func workflowExecutionRemoveWaitingHuman(execution *protocol.WorkflowRunExecutionSnapshot, checkpointKey string) {
	if execution == nil {
		return
	}
	checkpointKey = strings.TrimSpace(checkpointKey)
	if checkpointKey == "" {
		return
	}
	result := make([]protocol.WorkflowRunHumanCheckpointSnapshot, 0, len(execution.WaitingHumanCheckpoints))
	for _, checkpoint := range execution.WaitingHumanCheckpoints {
		if strings.TrimSpace(checkpoint.Key) != checkpointKey {
			result = append(result, checkpoint)
		}
	}
	execution.WaitingHumanCheckpoints = result
}

func workflowExecutionSetTerminal(
	execution *protocol.WorkflowRunExecutionSnapshot,
	status protocol.WorkflowRunStatus,
	kind protocol.WorkflowRunTerminalKind,
	event protocol.WorkflowEvent,
	message string,
) {
	if execution == nil {
		return
	}
	execution.Version = workflowRunExecutionSnapshotVersion
	execution.Terminal = &protocol.WorkflowRunTerminalSnapshot{
		Status:     status,
		Kind:       kind,
		EventID:    strings.TrimSpace(event.EventID),
		Message:    strings.TrimSpace(message),
		OccurredAt: event.CreatedAt.UTC(),
	}
}

func workflowExecutionClearTerminal(execution *protocol.WorkflowRunExecutionSnapshot) {
	if execution == nil {
		return
	}
	execution.Version = workflowRunExecutionSnapshotVersion
	execution.Terminal = nil
}

func cloneWorkflowRunExecutionSnapshot(source *protocol.WorkflowRunExecutionSnapshot) *protocol.WorkflowRunExecutionSnapshot {
	if source == nil {
		return nil
	}
	result := *source
	result.Script = source.Script
	result.Script.State = cloneWorkflowExecutionMap(source.Script.State)
	if source.Script.Failure != nil {
		failure := *source.Script.Failure
		failure.State = cloneWorkflowExecutionMap(source.Script.Failure.State)
		result.Script.Failure = &failure
	}
	if source.FinalResult != nil {
		finalResult := *source.FinalResult
		finalResult.Value = cloneWorkflowExecutionValue(source.FinalResult.Value)
		result.FinalResult = &finalResult
	}
	if source.Terminal != nil {
		terminal := *source.Terminal
		result.Terminal = &terminal
	}
	result.WaitingHumanCheckpoints = make([]protocol.WorkflowRunHumanCheckpointSnapshot, 0, len(source.WaitingHumanCheckpoints))
	for _, checkpoint := range source.WaitingHumanCheckpoints {
		result.WaitingHumanCheckpoints = append(result.WaitingHumanCheckpoints, protocol.WorkflowRunHumanCheckpointSnapshot{
			Key:     checkpoint.Key,
			Details: cloneWorkflowExecutionMap(checkpoint.Details),
		})
	}
	return &result
}

func cloneWorkflowExecutionMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		result[key] = cloneWorkflowExecutionValue(value)
	}
	return result
}

func cloneWorkflowExecutionValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneWorkflowExecutionMap(typed)
	case []any:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, cloneWorkflowExecutionValue(item))
		}
		return result
	case []map[string]any:
		result := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, cloneWorkflowExecutionMap(item))
		}
		return result
	default:
		return typed
	}
}
