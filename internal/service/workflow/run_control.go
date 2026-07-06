package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// PauseRun 暂停 workflow run，已派发节点可以继续回写，但不会自动推进下一步。
func (s *Service) PauseRun(ctx context.Context, runID string, request protocol.PauseWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	run, err := s.GetRun(ctx, request.OwnerUserID, runID)
	if err != nil {
		return nil, err
	}
	if workflowRunStatusTerminal(run.Status) || run.Status == protocol.WorkflowRunStatusPaused {
		return run, nil
	}
	now := s.nowFn()
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "run_paused",
		Message:   "Workflow run paused.",
		Payload: map[string]any{
			"reason": strings.TrimSpace(request.Reason),
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateRunControlStatus(ctx, request.OwnerUserID, run.RunID, protocol.WorkflowRunStatusPaused, "", nil, false, event)
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "run_paused", *updatedRun)
	}
	return updatedRun, err
}

// CancelRun 取消 workflow run，并把尚未结束的节点尝试标记为 cancelled。
func (s *Service) CancelRun(ctx context.Context, runID string, request protocol.CancelWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	run, err := s.GetRun(ctx, request.OwnerUserID, runID)
	if err != nil {
		return nil, err
	}
	if workflowRunStatusTerminal(run.Status) {
		return run, nil
	}
	now := s.nowFn()
	reason := workflowFirstNonEmpty(strings.TrimSpace(request.Reason), "Workflow run cancelled.")
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "run_cancelled",
		Message:   "Workflow run cancelled.",
		Payload: map[string]any{
			"reason": reason,
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateRunControlStatus(ctx, request.OwnerUserID, run.RunID, protocol.WorkflowRunStatusCancelled, reason, &now, true, event)
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "run_cancelled", *updatedRun)
	}
	return updatedRun, err
}

func workflowRunStatusTerminal(status protocol.WorkflowRunStatus) bool {
	switch status {
	case protocol.WorkflowRunStatusSucceeded,
		protocol.WorkflowRunStatusFailed,
		protocol.WorkflowRunStatusCancelled:
		return true
	default:
		return false
	}
}
