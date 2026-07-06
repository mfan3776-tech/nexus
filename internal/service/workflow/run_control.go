package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

type workflowTaskStopper func(context.Context, string, string) error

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
	stopResult := s.stopWorkflowRunTasks(ctx, *run)
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "run_cancelled",
		Message:   "Workflow run cancelled.",
		Payload: map[string]any{
			"reason":           reason,
			"stopped_task_ids": stopResult.StoppedTaskIDs,
			"stop_errors":      stopResult.Errors,
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateRunControlStatus(ctx, request.OwnerUserID, run.RunID, protocol.WorkflowRunStatusCancelled, reason, &now, true, event)
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "run_cancelled", *updatedRun)
	}
	return updatedRun, err
}

type workflowTaskStopResult struct {
	StoppedTaskIDs []string
	Errors         []map[string]string
}

func (s *Service) stopWorkflowRunTasks(ctx context.Context, run protocol.WorkflowRun) workflowTaskStopResult {
	var result workflowTaskStopResult
	if s == nil || s.taskStopper == nil {
		return result
	}
	seen := map[string]struct{}{}
	for _, nodeRun := range run.NodeRuns {
		if !workflowNodeRunHasActiveTask(nodeRun) {
			continue
		}
		taskID := strings.TrimSpace(nodeRun.TaskID)
		sessionKey := workflowFirstNonEmpty(nodeRun.SessionKey, run.SessionKey)
		if taskID == "" || sessionKey == "" {
			continue
		}
		seenKey := sessionKey + "\x00" + taskID
		if _, exists := seen[seenKey]; exists {
			continue
		}
		seen[seenKey] = struct{}{}
		if err := s.taskStopper(ctx, sessionKey, taskID); err != nil {
			result.Errors = append(result.Errors, map[string]string{
				"task_id":     taskID,
				"session_key": sessionKey,
				"error":       err.Error(),
			})
			continue
		}
		result.StoppedTaskIDs = append(result.StoppedTaskIDs, taskID)
	}
	return result
}

func workflowNodeRunHasActiveTask(nodeRun protocol.WorkflowNodeRun) bool {
	if strings.TrimSpace(nodeRun.TaskID) == "" {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending, protocol.WorkflowNodeRunStatusRunning:
		return true
	default:
		return false
	}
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
