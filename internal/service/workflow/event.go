// INPUT: Workflow definition and run changes emitted by service transitions.
// OUTPUT: Normalized change notifications and event helper projections for UI, Room, and Goal observers.
// POS: Workflow service notification boundary; storage commits remain the canonical state mutation point.
package workflow

import (
	"context"
	"strconv"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

type workflowChangeNotifier interface {
	NotifyWorkflowChanged(context.Context, protocol.WorkflowChangeEvent)
}

// ChangeNotifierFunc 将函数适配为 workflow 变更广播器。
type ChangeNotifierFunc func(context.Context, protocol.WorkflowChangeEvent)

func (fn ChangeNotifierFunc) NotifyWorkflowChanged(ctx context.Context, event protocol.WorkflowChangeEvent) {
	if fn != nil {
		fn(ctx, event)
	}
}

func (s *Service) notifyWorkflowDefinitionChanged(ctx context.Context, action string, definition protocol.WorkflowDefinition) {
	if s == nil || s.notifier == nil {
		return
	}
	s.notifier.NotifyWorkflowChanged(ctx, protocol.WorkflowChangeEvent{
		Action:     strings.TrimSpace(action),
		WorkflowID: strings.TrimSpace(definition.WorkflowID),
		RoomID:     strings.TrimSpace(definition.RoomID),
	})
}

func (s *Service) notifyWorkflowRunChanged(ctx context.Context, action string, run protocol.WorkflowRun) {
	if s == nil || s.notifier == nil {
		return
	}
	event := protocol.WorkflowChangeEvent{
		Action:            strings.TrimSpace(action),
		WorkflowID:        strings.TrimSpace(run.WorkflowID),
		RunID:             strings.TrimSpace(run.RunID),
		RunRevision:       run.Revision,
		LastEventSequence: run.LastEventSequence,
		Trigger:           workflowRunTrigger(run),
		CommandName:       workflowRunCommandName(run),
		RoomID:            strings.TrimSpace(run.RoomID),
		ConversationID:    strings.TrimSpace(run.ConversationID),
		GoalID:            strings.TrimSpace(run.GoalID),
		GoalTaskID:        strings.TrimSpace(run.GoalTaskID),
		Status:            run.Status,
		LatestPhase:       latestWorkflowRunPhase(run),
	}
	workflowApplyRunSnapshot(&event, run)
	s.notifier.NotifyWorkflowChanged(ctx, event)
}

func (s *Service) notifyWorkflowNodeRunChanged(ctx context.Context, action string, run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun) {
	if s == nil || s.notifier == nil {
		return
	}
	event := protocol.WorkflowChangeEvent{
		Action:              strings.TrimSpace(action),
		WorkflowID:          strings.TrimSpace(run.WorkflowID),
		RunID:               strings.TrimSpace(run.RunID),
		RunRevision:         run.Revision,
		LastEventSequence:   run.LastEventSequence,
		Trigger:             workflowRunTrigger(run),
		CommandName:         workflowRunCommandName(run),
		NodeRunID:           strings.TrimSpace(nodeRun.NodeRunID),
		NodeKey:             strings.TrimSpace(nodeRun.NodeKey),
		Attempt:             nodeRun.Attempt,
		Phase:               workflowNodeRunPhase(nodeRun),
		AgentType:           workflowNodeRunAgentType(nodeRun),
		ChildRunID:          workflowNodeRunChildRunID(nodeRun),
		ChildWorkflowID:     workflowNodeRunWorkflowID(nodeRun),
		ChildStatus:         workflowNodeRunChildStatus(nodeRun),
		ChildRunReused:      workflowNodeRunChildRunReused(nodeRun),
		ChildRunReuseReason: workflowNodeRunChildRunReuseReason(nodeRun),
		RoomID:              strings.TrimSpace(run.RoomID),
		ConversationID:      strings.TrimSpace(run.ConversationID),
		GoalID:              strings.TrimSpace(run.GoalID),
		GoalTaskID:          strings.TrimSpace(run.GoalTaskID),
		Status:              run.Status,
		NodeStatus:          nodeRun.Status,
		LatestPhase:         latestWorkflowRunPhase(run),
	}
	workflowApplyRunSnapshot(&event, run)
	s.notifier.NotifyWorkflowChanged(ctx, event)
}

func workflowNodeRunPhase(nodeRun protocol.WorkflowNodeRun) string {
	return strings.TrimSpace(workflowString(nodeRun.Input["phase"]))
}

func workflowNodeRunAgentType(nodeRun protocol.WorkflowNodeRun) string {
	return strings.TrimSpace(workflowFirstNonEmpty(
		workflowString(nodeRun.Input["agent_type"]),
		workflowString(nodeRun.Input["workflow_agent_type"]),
	))
}

func workflowNodeRunChildStatus(nodeRun protocol.WorkflowNodeRun) protocol.WorkflowRunStatus {
	status := strings.TrimSpace(workflowFirstNonEmpty(
		workflowString(nodeRun.Output["status"]),
		workflowString(nodeRun.Input["status"]),
	))
	if status == "" {
		return ""
	}
	return protocol.WorkflowRunStatus(status)
}

func workflowNodeRunChildRunReuseReason(nodeRun protocol.WorkflowNodeRun) string {
	return strings.TrimSpace(workflowFirstNonEmpty(
		workflowString(nodeRun.Output["child_run_reuse_reason"]),
		workflowString(nodeRun.Input["child_run_reuse_reason"]),
	))
}

func workflowApplyRunSnapshot(event *protocol.WorkflowChangeEvent, run protocol.WorkflowRun) {
	if event == nil {
		return
	}
	projected := workflowRunWithRecovery(run)
	if phase := strings.TrimSpace(projected.LatestPhase); phase != "" {
		event.LatestPhase = phase
	}
	if projected.Progress != nil {
		event.NodeCount = projected.Progress.NodeCount
		event.ActiveNodeCount = projected.Progress.ActiveNodeCount
		event.CompletedNodeCount = projected.Progress.CompletedNodeCount
		event.FailedNodeCount = projected.Progress.FailedNodeCount
		event.RetryableNodeCount = projected.Progress.RetryableNodeCount
	}
	if projected.Recovery != nil {
		event.RecoveryState = strings.TrimSpace(projected.Recovery.State)
		event.RecoveryNextAction = strings.TrimSpace(projected.Recovery.NextAction)
		event.RecoveryCanResume = projected.Recovery.CanResume
		event.RecoveryCanRetry = projected.Recovery.CanRetry
		event.RecoveryCanRedispatchActive = projected.Recovery.CanRedispatchActive
		event.RecoveryCanPause = projected.Recovery.CanPause
		event.RecoveryCanCancel = projected.Recovery.CanCancel
		event.ActiveNodeRunIDs = append([]string(nil), projected.Recovery.ActiveNodeRunIDs...)
		event.RedispatchActiveNodeRunIDs = append([]string(nil), projected.Recovery.RedispatchActiveNodeRunIDs...)
		event.RetryableNodeRunIDs = append([]string(nil), projected.Recovery.RetryableNodeRunIDs...)
		event.RecoverySuggestedActions = cloneWorkflowRunSuggestedActions(projected.Recovery.SuggestedActions)
		event.RedispatchActiveNodeCount = len(projected.Recovery.RedispatchActiveNodeRunIDs)
	}
	event.WorkflowProvenance = workflowRunEventProvenance(projected.Provenance)
}

func cloneWorkflowRunSuggestedActions(items []protocol.WorkflowRunSuggestedAction) []protocol.WorkflowRunSuggestedAction {
	if len(items) == 0 {
		return nil
	}
	result := make([]protocol.WorkflowRunSuggestedAction, 0, len(items))
	for _, item := range items {
		next := item
		next.Args = cloneMap(item.Args)
		next.ResponseSchema = cloneMap(item.ResponseSchema)
		next.ResponseFields = append([]protocol.WorkflowRunSuggestedResponseField(nil), item.ResponseFields...)
		next.ActiveNodeRunIDs = append([]string(nil), item.ActiveNodeRunIDs...)
		next.NodeRunIDs = append([]string(nil), item.NodeRunIDs...)
		next.NodeContexts = append([]protocol.WorkflowRunSuggestedNodeContext(nil), item.NodeContexts...)
		result = append(result, next)
	}
	return result
}

func workflowNodeRunRedispatchActiveSnapshot(runStatus protocol.WorkflowRunStatus, nodeRun protocol.WorkflowNodeRun) bool {
	if runStatus != protocol.WorkflowRunStatusQueued && runStatus != protocol.WorkflowRunStatusRunning {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending:
		return workflowNodeRunReplacementNeedsContinuation(nodeRun)
	case protocol.WorkflowNodeRunStatusRunning:
	default:
		return false
	}
	if strings.TrimSpace(nodeRun.TaskID) != "" {
		return true
	}
	return workflowNodeRunRecoverableChildStartupSnapshot(nodeRun)
}

func workflowNodeRunRecoverableChildStartupSnapshot(nodeRun protocol.WorkflowNodeRun) bool {
	if nodeRun.ExecutorType != protocol.WorkflowExecutorTypeWorkflow || workflowNodeRunChildRunID(nodeRun) != "" {
		return false
	}
	for _, source := range []map[string]any{nodeRun.Output, nodeRun.Input} {
		if source == nil {
			continue
		}
		if workflowString(source["child_workflow_id"]) != "" {
			return true
		}
	}
	return false
}

func workflowLatestNodeRunAttempts(items []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	orderedKeys := make([]string, 0, len(items))
	latest := make(map[string]protocol.WorkflowNodeRun, len(items))
	for index, item := range items {
		key := workflowNodeRunAttemptKey(index, item)
		existing, ok := latest[key]
		if !ok {
			orderedKeys = append(orderedKeys, key)
			latest[key] = item
			continue
		}
		if item.Attempt >= existing.Attempt {
			latest[key] = item
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		result = append(result, latest[key])
	}
	return result
}

func workflowNodeRunAttemptKey(index int, item protocol.WorkflowNodeRun) string {
	if key := strings.TrimSpace(item.NodeKey); key != "" {
		return "node_key:" + key
	}
	if key := strings.TrimSpace(item.NodeID); key != "" {
		return "node_id:" + key
	}
	if key := strings.TrimSpace(item.NodeRunID); key != "" {
		return "node_run_id:" + key
	}
	return "index:" + strconv.Itoa(index)
}

func workflowRunTrigger(run protocol.WorkflowRun) string {
	return workflowString(run.Input["trigger"])
}

func workflowRunCommandName(run protocol.WorkflowRun) string {
	return strings.TrimLeft(workflowString(run.Input["command_name"]), "/")
}

func latestWorkflowRunPhase(run protocol.WorkflowRun) string {
	if run.Execution != nil && run.Execution.Version > 0 {
		return strings.TrimSpace(run.Execution.LatestPhase)
	}
	events := workflowExecutionEvents(run)
	for index := len(events) - 1; index >= 0; index-- {
		event := events[index]
		if phase := latestWorkflowEventPhase(event.Payload); phase != "" {
			return phase
		}
	}
	return ""
}

func latestWorkflowEventPhase(payload map[string]any) string {
	if len(payload) == 0 {
		return ""
	}
	switch phases := payload["phases"].(type) {
	case []any:
		for index := len(phases) - 1; index >= 0; index-- {
			if phase := workflowString(phases[index]); phase != "" {
				return phase
			}
		}
	case []string:
		for index := len(phases) - 1; index >= 0; index-- {
			if phase := strings.TrimSpace(phases[index]); phase != "" {
				return phase
			}
		}
	}
	checkpoints, ok := payload["checkpoints"].([]any)
	if !ok {
		return ""
	}
	for index := len(checkpoints) - 1; index >= 0; index-- {
		checkpoint, _ := workflowMap(checkpoints[index])
		data, _ := workflowMap(checkpoint["data"])
		if workflowString(data["type"]) != "phase" {
			continue
		}
		if phase := workflowString(checkpoint["name"]); phase != "" {
			return phase
		}
	}
	return ""
}
