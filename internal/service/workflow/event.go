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
		RoomID:         strings.TrimSpace(run.RoomID),
		ConversationID: strings.TrimSpace(run.ConversationID),
		GoalID:         strings.TrimSpace(run.GoalID),
		GoalTaskID:     strings.TrimSpace(run.GoalTaskID),
		Status:         run.Status,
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
