// INPUT: Persisted workflow run snapshots with events and node attempts.
// OUTPUT: Protocol recovery, progress, and action summaries attached to workflow runs.
// POS: Pure projection layer shared by HTTP/UI responses and runtime-facing workflow surfaces.
package workflow

import (
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func workflowRunWithRecovery(run protocol.WorkflowRun) protocol.WorkflowRun {
	if state, captured := workflowRunCommittedState(run); captured {
		run.State = state
	} else {
		run.State = nil
	}
	run.LatestPhase = latestWorkflowRunPhase(run)
	run.Progress = workflowRunProgress(run)
	run.Recovery = workflowRunRecovery(run)
	run.Provenance = workflowRunProvenance(run)
	run.CompletedResults = workflowCompletedHelperResultsForRun(run)
	return run
}

func workflowRunsWithRecovery(items []protocol.WorkflowRun) []protocol.WorkflowRun {
	if len(items) == 0 {
		return items
	}
	result := make([]protocol.WorkflowRun, 0, len(items))
	for _, item := range items {
		result = append(result, workflowRunWithRecovery(item))
	}
	return result
}

func workflowRunProgress(run protocol.WorkflowRun) *protocol.WorkflowRunProgress {
	latestNodeRuns := workflowLatestNodeRunAttempts(run.NodeRuns)
	progress := &protocol.WorkflowRunProgress{
		NodeCount:    len(latestNodeRuns),
		NodeRunCount: len(run.NodeRuns),
	}
	for _, nodeRun := range latestNodeRuns {
		switch nodeRun.Status {
		case protocol.WorkflowNodeRunStatusPending:
			progress.PendingNodeCount++
			progress.ActiveNodeCount++
		case protocol.WorkflowNodeRunStatusRunning:
			progress.RunningNodeCount++
			progress.ActiveNodeCount++
		case protocol.WorkflowNodeRunStatusSucceeded:
			progress.SucceededNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusFailed:
			progress.FailedNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusSkipped:
			progress.SkippedNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusCancelled:
			progress.CancelledNodeCount++
			progress.CompletedNodeCount++
		}
		if workflowNodeRunStatusRetryable(nodeRun.Status) {
			progress.RetryableNodeCount++
		}
	}
	return progress
}

func workflowRunRecovery(run protocol.WorkflowRun) *protocol.WorkflowRunRecovery {
	activeNodes := workflowRunActiveNodeRuns(run)
	retryableNodes := workflowRunRetryableNodeRuns(run)
	redispatchActiveNodes := workflowRunRedispatchActiveNodeRuns(run)
	waitingHuman := workflowRunWaitingHumanCheckpoint(run)
	canRetryFailedScript := workflowRunCanRetryFailedScript(run) && len(retryableNodes) == 0
	canResume := workflowRunCanResume(run, activeNodes, waitingHuman)
	canPause := workflowRunCanPause(run.Status)
	canCancel := !workflowRunStatusTerminal(run.Status)
	recovery := &protocol.WorkflowRunRecovery{
		State:                      workflowRunRecoveryState(run, activeNodes, retryableNodes, waitingHuman, canRetryFailedScript),
		NextAction:                 workflowRunRecoveryNextAction(run, activeNodes, retryableNodes, waitingHuman, canRetryFailedScript),
		CanResume:                  canResume,
		CanRetry:                   len(retryableNodes) > 0 || canRetryFailedScript,
		CanRedispatchActive:        len(redispatchActiveNodes) > 0,
		CanPause:                   canPause,
		CanCancel:                  canCancel,
		ActiveNodeRunIDs:           workflowNodeRunIDs(activeNodes),
		RedispatchActiveNodeRunIDs: workflowNodeRunIDs(redispatchActiveNodes),
		RetryableNodeRunIDs:        workflowNodeRunIDs(retryableNodes),
		WaitingHumanCheckpoint:     waitingHuman,
	}
	recovery.SuggestedActions = workflowRunSuggestedActions(run, activeNodes, retryableNodes, redispatchActiveNodes, waitingHuman, canResume, canRetryFailedScript, canPause, canCancel)
	return recovery
}

func workflowRunActiveNodeRuns(run protocol.WorkflowRun) []protocol.WorkflowNodeRun {
	result := []protocol.WorkflowNodeRun{}
	for _, nodeRun := range workflowLatestNodeRunAttempts(run.NodeRuns) {
		if nodeRun.Status != protocol.WorkflowNodeRunStatusPending && nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
			continue
		}
		if strings.TrimSpace(nodeRun.TaskID) == "" && !workflowNodeRunActiveChildSnapshot(nodeRun) {
			continue
		}
		result = append(result, nodeRun)
	}
	return result
}

func workflowRunRetryableNodeRuns(run protocol.WorkflowRun) []protocol.WorkflowNodeRun {
	result := []protocol.WorkflowNodeRun{}
	for _, nodeRun := range workflowLatestNodeRunAttempts(run.NodeRuns) {
		if workflowNodeRunStatusRetryable(nodeRun.Status) {
			result = append(result, nodeRun)
		}
	}
	return result
}

func workflowRunRedispatchActiveNodeRuns(run protocol.WorkflowRun) []protocol.WorkflowNodeRun {
	result := []protocol.WorkflowNodeRun{}
	for _, nodeRun := range workflowLatestNodeRunAttempts(run.NodeRuns) {
		if workflowNodeRunRedispatchActiveSnapshot(run.Status, nodeRun) {
			result = append(result, nodeRun)
		}
	}
	return result
}

func workflowNodeRunActiveChildSnapshot(nodeRun protocol.WorkflowNodeRun) bool {
	if nodeRun.ExecutorType != protocol.WorkflowExecutorTypeWorkflow {
		return false
	}
	return workflowNodeRunChildRunID(nodeRun) != "" || workflowNodeRunWorkflowID(nodeRun) != ""
}

func workflowNodeRunWorkflowID(nodeRun protocol.WorkflowNodeRun) string {
	for _, source := range []map[string]any{nodeRun.Output, nodeRun.Input} {
		if source == nil {
			continue
		}
		if value := workflowString(source["child_workflow_id"]); value != "" {
			return value
		}
	}
	return ""
}

func workflowRunWaitingHumanCheckpoint(run protocol.WorkflowRun) map[string]any {
	if run.Execution != nil && run.Execution.Version > 0 {
		if len(run.Execution.WaitingHumanCheckpoints) == 0 {
			return nil
		}
		checkpoint := run.Execution.WaitingHumanCheckpoints[0]
		result := cloneWorkflowExecutionMap(checkpoint.Details)
		if result == nil {
			result = map[string]any{}
		}
		result["key"] = checkpoint.Key
		return result
	}
	checkpointKey := workflowLatestWaitingHumanCheckpointKey(run, "")
	if checkpointKey == "" {
		return nil
	}
	events := workflowExecutionEvents(run)
	for index := len(events) - 1; index >= 0; index-- {
		event := events[index]
		if event.EventType != "script_waiting_for_human" {
			continue
		}
		for _, call := range workflowHumanCallSummaryMaps(event.Payload["human_calls"]) {
			if workflowString(call["key"]) != checkpointKey {
				continue
			}
			result := cloneMap(call)
			if result == nil {
				result = map[string]any{}
			}
			result["key"] = checkpointKey
			return result
		}
	}
	return map[string]any{"key": checkpointKey}
}

func workflowRunCanResume(run protocol.WorkflowRun, activeNodes []protocol.WorkflowNodeRun, waitingHuman map[string]any) bool {
	switch run.Status {
	case protocol.WorkflowRunStatusPaused:
		return true
	case protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning:
		return len(waitingHuman) > 0 || len(activeNodes) == 0
	default:
		return false
	}
}

func workflowRunCanRetryFailedScript(run protocol.WorkflowRun) bool {
	if run.Status != protocol.WorkflowRunStatusFailed {
		return false
	}
	if run.Execution != nil && run.Execution.Version > 0 {
		failure := run.Execution.Script.Failure
		if run.Execution.Script.Status != protocol.WorkflowRunScriptStatusFailed || failure == nil {
			return false
		}
		if terminal := run.Execution.Terminal; terminal != nil {
			return terminal.Status == protocol.WorkflowRunStatusFailed &&
				terminal.Kind == protocol.WorkflowRunTerminalKindScript &&
				strings.TrimSpace(terminal.EventID) != "" &&
				strings.TrimSpace(terminal.EventID) == strings.TrimSpace(failure.EventID)
		}
		return run.Execution.Version < workflowRunExecutionSnapshotVersion &&
			strings.TrimSpace(run.Execution.LastEventID) != "" &&
			strings.TrimSpace(run.Execution.LastEventID) == strings.TrimSpace(failure.EventID) &&
			run.Execution.LastEventSequence == run.LastEventSequence
	}
	events := workflowExecutionEvents(run)
	for index := len(events) - 1; index >= 0; index-- {
		eventType := strings.TrimSpace(events[index].EventType)
		switch {
		case eventType == "":
			continue
		case eventType == "script_failed":
			return true
		case eventType == "script_retry_started" || eventType == "run_resumed" || eventType == "run_created":
			continue
		case strings.Contains(eventType, "failed") || workflowRunTerminalEventType(eventType):
			return false
		}
	}
	return false
}

func workflowRunTerminalEventType(eventType string) bool {
	switch eventType {
	case "script_completed", "run_cancelled", "room_dispatch_failed":
		return true
	default:
		return false
	}
}

func workflowRunCanPause(status protocol.WorkflowRunStatus) bool {
	return status == protocol.WorkflowRunStatusQueued || status == protocol.WorkflowRunStatusRunning
}

func workflowRunRecoveryState(
	run protocol.WorkflowRun,
	activeNodes []protocol.WorkflowNodeRun,
	retryableNodes []protocol.WorkflowNodeRun,
	waitingHuman map[string]any,
	canRetryFailedScript bool,
) string {
	if len(retryableNodes) > 0 {
		return "retryable_node"
	}
	if len(waitingHuman) > 0 {
		return "waiting_for_human"
	}
	if len(activeNodes) > 0 {
		return "waiting_for_node"
	}
	if canRetryFailedScript {
		return "failed_script"
	}
	switch run.Status {
	case protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning:
		return "resumable"
	case protocol.WorkflowRunStatusPaused:
		return "paused"
	case protocol.WorkflowRunStatusSucceeded:
		return "succeeded"
	case protocol.WorkflowRunStatusFailed:
		return "failed"
	case protocol.WorkflowRunStatusCancelled:
		return "cancelled"
	default:
		return string(run.Status)
	}
}

func workflowRunRecoveryNextAction(
	run protocol.WorkflowRun,
	activeNodes []protocol.WorkflowNodeRun,
	retryableNodes []protocol.WorkflowNodeRun,
	waitingHuman map[string]any,
	canRetryFailedScript bool,
) string {
	if len(retryableNodes) > 0 {
		return "retry_workflow_node"
	}
	if len(waitingHuman) > 0 {
		return "resume_workflow"
	}
	if len(activeNodes) > 0 {
		return "wait_for_active_nodes"
	}
	if workflowRunStatusResumable(run.Status, true) {
		return "resume_workflow"
	}
	if canRetryFailedScript {
		return "retry_failed_script"
	}
	return "none"
}

func workflowRunSuggestedActions(
	run protocol.WorkflowRun,
	activeNodes []protocol.WorkflowNodeRun,
	retryableNodes []protocol.WorkflowNodeRun,
	redispatchActiveNodes []protocol.WorkflowNodeRun,
	waitingHuman map[string]any,
	canResume bool,
	canRetryFailedScript bool,
	canPause bool,
	canCancel bool,
) []protocol.WorkflowRunSuggestedAction {
	result := []protocol.WorkflowRunSuggestedAction{}
	for _, nodeRun := range retryableNodes {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:    "retry_workflow_node",
			Tool:      "retry_workflow_node",
			Priority:  10,
			Kind:      "primary",
			Reason:    "Retry the latest failed, cancelled, or skipped node attempt before restarting the workflow.",
			Args:      map[string]any{"run_id": run.RunID, "node_run_id": nodeRun.NodeRunID},
			NodeRunID: nodeRun.NodeRunID,
			NodeKey:   nodeRun.NodeKey,
			Status:    string(nodeRun.Status),
			Phase:     workflowNodeRunRecoveryPhase(nodeRun),
			AgentType: workflowNodeRunRecoveryAgentType(nodeRun),
		})
	}
	if len(waitingHuman) > 0 && canResume {
		args := map[string]any{"run_id": run.RunID}
		checkpointKey := workflowString(waitingHuman["key"])
		if checkpointKey != "" {
			args["checkpoint_key"] = checkpointKey
		}
		responseSchema := workflowHumanCheckpointResponseSchema(waitingHuman["schema"])
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:         "resume_human_checkpoint",
			Tool:           "resume_workflow",
			Priority:       10,
			Kind:           "primary",
			Reason:         "Resume the workflow by answering the waiting human checkpoint.",
			Args:           args,
			CheckpointKey:  checkpointKey,
			Checkpoint:     workflowString(waitingHuman["checkpoint"]),
			Phase:          workflowString(waitingHuman["phase"]),
			ResponseSchema: responseSchema,
			ResponseFields: workflowHumanCheckpointResponseFields(responseSchema),
		})
	} else if canResume {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:   "resume_workflow",
			Tool:     "resume_workflow",
			Priority: 10,
			Kind:     "primary",
			Reason:   "Resume the workflow because it has no active node task but is still queued or running.",
			Args:     map[string]any{"run_id": run.RunID},
		})
	}
	if canRetryFailedScript {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:   "retry_failed_script",
			Tool:     "resume_workflow",
			Priority: 10,
			Kind:     "primary",
			Reason:   "Retry the failed workflow JS script from the last persisted checkpoint state.",
			Args:     map[string]any{"run_id": run.RunID, "retry_failed_script": true},
		})
	}
	if len(activeNodes) > 0 {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:           "wait_for_active_nodes",
			Priority:         20,
			Kind:             "wait",
			Reason:           "Active node tasks or child workflows are still running; wait for their callbacks before resuming.",
			ActiveNodeRunIDs: workflowNodeRunIDs(activeNodes),
			NodeContexts:     workflowRunSuggestedNodeContexts(activeNodes),
		})
	}
	if len(redispatchActiveNodes) > 0 {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:       "redispatch_active_nodes",
			Tool:         "resume_workflow",
			Priority:     30,
			Kind:         "fallback",
			Reason:       "Only redispatch when the listed active node task or child workflow startup is known stale, disconnected, or lost.",
			Args:         map[string]any{"run_id": run.RunID, "redispatch_active": true},
			NodeRunIDs:   workflowNodeRunIDs(redispatchActiveNodes),
			NodeContexts: workflowRunSuggestedNodeContexts(redispatchActiveNodes),
		})
	}
	if canPause {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:   "pause_workflow",
			Tool:     "pause_workflow",
			Priority: 80,
			Kind:     "control",
			Reason:   "Pause automatic workflow progress while preserving the run for later resume.",
			Args:     map[string]any{"run_id": run.RunID},
		})
	}
	if canCancel {
		result = append(result, protocol.WorkflowRunSuggestedAction{
			Action:   "cancel_workflow",
			Tool:     "cancel_workflow",
			Priority: 90,
			Kind:     "control",
			Reason:   "Cancel this workflow run when the objective is obsolete or the run should not continue.",
			Args:     map[string]any{"run_id": run.RunID},
		})
	}
	return result
}

func workflowNodeRunIDs(items []protocol.WorkflowNodeRun) []string {
	result := []string{}
	seen := map[string]struct{}{}
	for _, item := range items {
		nodeRunID := strings.TrimSpace(item.NodeRunID)
		if nodeRunID == "" {
			continue
		}
		if _, exists := seen[nodeRunID]; exists {
			continue
		}
		seen[nodeRunID] = struct{}{}
		result = append(result, nodeRunID)
	}
	return result
}

func workflowRunSuggestedNodeContexts(items []protocol.WorkflowNodeRun) []protocol.WorkflowRunSuggestedNodeContext {
	if len(items) == 0 {
		return nil
	}
	result := make([]protocol.WorkflowRunSuggestedNodeContext, 0, len(items))
	for _, item := range items {
		context := protocol.WorkflowRunSuggestedNodeContext{
			NodeRunID: strings.TrimSpace(item.NodeRunID),
			NodeKey:   strings.TrimSpace(item.NodeKey),
			Status:    string(item.Status),
			Phase:     workflowNodeRunRecoveryPhase(item),
			AgentType: workflowNodeRunRecoveryAgentType(item),
		}
		if context.NodeRunID == "" && context.NodeKey == "" {
			continue
		}
		result = append(result, context)
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowNodeRunRecoveryPhase(nodeRun protocol.WorkflowNodeRun) string {
	return workflowNodeRunRecoveryString(nodeRun, "workflow_phase", "phase")
}

func workflowNodeRunRecoveryAgentType(nodeRun protocol.WorkflowNodeRun) string {
	return workflowNodeRunRecoveryString(nodeRun, "workflow_agent_type", "agent_type")
}

func workflowNodeRunRecoveryString(nodeRun protocol.WorkflowNodeRun, keys ...string) string {
	for _, source := range workflowNodeRunRecoverySources(nodeRun) {
		for _, key := range keys {
			if value := strings.TrimSpace(workflowString(source[key])); value != "" {
				return value
			}
		}
	}
	return ""
}

func workflowNodeRunRecoverySources(nodeRun protocol.WorkflowNodeRun) []map[string]any {
	sources := make([]map[string]any, 0, 3)
	if len(nodeRun.Output) > 0 {
		sources = append(sources, nodeRun.Output)
	}
	if len(nodeRun.Input) > 0 {
		sources = append(sources, nodeRun.Input)
		if metadata, ok := workflowMap(nodeRun.Input["metadata"]); ok && len(metadata) > 0 {
			sources = append(sources, metadata)
		}
	}
	return sources
}
