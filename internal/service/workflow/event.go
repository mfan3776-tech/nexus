package workflow

import (
	"context"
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
	s.notifier.NotifyWorkflowChanged(ctx, protocol.WorkflowChangeEvent{
		Action:         strings.TrimSpace(action),
		WorkflowID:     strings.TrimSpace(run.WorkflowID),
		RunID:          strings.TrimSpace(run.RunID),
		Trigger:        workflowRunTrigger(run),
		CommandName:    workflowRunCommandName(run),
		RoomID:         strings.TrimSpace(run.RoomID),
		ConversationID: strings.TrimSpace(run.ConversationID),
		GoalID:         strings.TrimSpace(run.GoalID),
		GoalTaskID:     strings.TrimSpace(run.GoalTaskID),
		Status:         run.Status,
		LatestPhase:    latestWorkflowRunPhase(run),
	})
}

func (s *Service) notifyWorkflowNodeRunChanged(ctx context.Context, action string, run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun) {
	if s == nil || s.notifier == nil {
		return
	}
	s.notifier.NotifyWorkflowChanged(ctx, protocol.WorkflowChangeEvent{
		Action:         strings.TrimSpace(action),
		WorkflowID:     strings.TrimSpace(run.WorkflowID),
		RunID:          strings.TrimSpace(run.RunID),
		Trigger:        workflowRunTrigger(run),
		CommandName:    workflowRunCommandName(run),
		NodeRunID:      strings.TrimSpace(nodeRun.NodeRunID),
		NodeKey:        strings.TrimSpace(nodeRun.NodeKey),
		Attempt:        nodeRun.Attempt,
		RoomID:         strings.TrimSpace(run.RoomID),
		ConversationID: strings.TrimSpace(run.ConversationID),
		GoalID:         strings.TrimSpace(run.GoalID),
		GoalTaskID:     strings.TrimSpace(run.GoalTaskID),
		Status:         run.Status,
		NodeStatus:     nodeRun.Status,
	})
}

func workflowRunTrigger(run protocol.WorkflowRun) string {
	return workflowString(run.Input["trigger"])
}

func workflowRunCommandName(run protocol.WorkflowRun) string {
	return strings.TrimLeft(workflowString(run.Input["command_name"]), "/")
}

func latestWorkflowRunPhase(run protocol.WorkflowRun) string {
	for index := len(run.Events) - 1; index >= 0; index-- {
		event := run.Events[index]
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
