// INPUT: User control commands, active node/task identities, child workflow runs, and Room round dispatches.
// OUTPUT: Durable pause/cancel transitions, external stop attempts, child cancellation, and terminal control truth.
// POS: Workflow run control stage; durable cancellation fences precede best-effort runtime cleanup.
package workflow

import (
	"context"
	"errors"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

type workflowTaskStopper func(context.Context, string, string) error
type workflowRoundStopper func(context.Context, string, string) error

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
	execution := workflowRunExecutionSnapshot(*run)
	execution.UpdatedAt = now
	updatedRun, err := s.repo.UpdateRunControlStatusWithExecutionGuarded(
		ctx,
		request.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusPaused,
		"",
		nil,
		false,
		execution,
		event,
		workflowRunTransitionGuard(*run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, *run, err)
	}
	if updatedRun != nil {
		*updatedRun = workflowRunWithRecovery(*updatedRun)
		s.notifyWorkflowRunChanged(ctx, "run_paused", *updatedRun)
	}
	return updatedRun, err
}

// CancelRun 取消 workflow run，并把尚未结束的节点尝试标记为 cancelled。
func (s *Service) CancelRun(ctx context.Context, runID string, request protocol.CancelWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return s.cancelWorkflowRun(ctx, runID, request, map[string]struct{}{})
}

func (s *Service) cancelWorkflowRun(ctx context.Context, runID string, request protocol.CancelWorkflowRunRequest, visited map[string]struct{}) (*protocol.WorkflowRun, error) {
	normalizedRunID := strings.TrimSpace(runID)
	if normalizedRunID == "" {
		return nil, ErrRunNotFound
	}
	if _, exists := visited[normalizedRunID]; exists {
		return s.GetRun(ctx, request.OwnerUserID, normalizedRunID)
	}
	visited[normalizedRunID] = struct{}{}

	for {
		run, err := s.GetRun(ctx, request.OwnerUserID, normalizedRunID)
		if err != nil {
			return nil, err
		}
		if workflowRunStatusTerminal(run.Status) {
			return run, nil
		}

		now := s.nowFn()
		reason := workflowFirstNonEmpty(strings.TrimSpace(request.Reason), "Workflow run cancelled.")
		stopRun := *run
		childRunIDs := activeWorkflowChildRunIDs(stopRun)
		execution := workflowRunExecutionSnapshot(stopRun)
		execution.Script.Status = protocol.WorkflowRunScriptStatusCancelled
		execution.WaitingHumanCheckpoints = nil
		workflowExecutionSetTerminal(
			execution,
			protocol.WorkflowRunStatusCancelled,
			protocol.WorkflowRunTerminalKindControl,
			protocol.WorkflowEvent{CreatedAt: now},
			reason,
		)
		execution.UpdatedAt = now
		markedRun, markErr := s.repo.UpdateRunControlStatusWithExecutionGuarded(
			ctx,
			request.OwnerUserID,
			stopRun.RunID,
			protocol.WorkflowRunStatusCancelled,
			reason,
			&now,
			true,
			execution,
			protocol.WorkflowEvent{},
			workflowRunTransitionGuard(
				*run,
				protocol.WorkflowRunStatusQueued,
				protocol.WorkflowRunStatusRunning,
				protocol.WorkflowRunStatusPaused,
			),
		)
		if markErr != nil {
			if errors.Is(markErr, workflowstore.ErrRunTransitionConflict) {
				current, currentErr := s.repo.GetRun(ctx, request.OwnerUserID, normalizedRunID)
				if currentErr != nil {
					return nil, errors.Join(markErr, currentErr)
				}
				if current == nil || workflowRunStatusTerminal(current.Status) {
					return current, nil
				}
				continue
			}
			return nil, markErr
		}
		if markedRun != nil {
			run = markedRun
		}

		stopResult := s.stopWorkflowRunTasks(ctx, stopRun)
		childCancelResult := s.cancelWorkflowChildRuns(ctx, request.OwnerUserID, childRunIDs, reason, visited)
		currentRun, reloadErr := s.reloadWorkflowRun(ctx, *run)
		if reloadErr != nil {
			return nil, reloadErr
		}
		run = &currentRun
		event := protocol.WorkflowEvent{
			EventID:   s.idFactory("wfe"),
			RunID:     run.RunID,
			EventType: "run_cancelled",
			Message:   "Workflow run cancelled.",
			Payload: map[string]any{
				"reason":                  reason,
				"stopped_task_ids":        stopResult.StoppedTaskIDs,
				"stopped_round_ids":       stopResult.StoppedRoundIDs,
				"stop_errors":             stopResult.Errors,
				"cancelled_child_run_ids": childCancelResult.CancelledRunIDs,
				"child_run_ids":           childRunIDs,
				"child_cancel_errors":     childCancelResult.Errors,
			},
			CreatedAt: now,
		}
		execution = workflowRunExecutionSnapshot(*run)
		execution.Script.Status = protocol.WorkflowRunScriptStatusCancelled
		execution.WaitingHumanCheckpoints = nil
		workflowExecutionSetTerminal(execution, protocol.WorkflowRunStatusCancelled, protocol.WorkflowRunTerminalKindControl, event, reason)
		execution.UpdatedAt = now
		updatedRun, err := s.repo.UpdateRunControlStatusWithExecutionGuarded(
			ctx,
			request.OwnerUserID,
			run.RunID,
			protocol.WorkflowRunStatusCancelled,
			reason,
			&now,
			true,
			execution,
			event,
			workflowRunTransitionGuard(*run),
		)
		if err != nil {
			if errors.Is(err, workflowstore.ErrRunTransitionConflict) {
				current, currentErr := s.repo.GetRun(ctx, request.OwnerUserID, run.RunID)
				if currentErr != nil {
					return nil, errors.Join(err, currentErr)
				}
				if current != nil && current.Status == protocol.WorkflowRunStatusCancelled {
					*current = workflowRunWithRecovery(*current)
					return current, nil
				}
			}
			return s.resolveWorkflowRunTransitionConflict(ctx, *run, err)
		}
		if updatedRun != nil {
			*updatedRun = workflowRunWithRecovery(*updatedRun)
			s.notifyWorkflowRunChanged(ctx, "run_cancelled", *updatedRun)
		}
		return updatedRun, err
	}
}

type workflowChildCancelResult struct {
	CancelledRunIDs []string
	Errors          []map[string]string
}

func (s *Service) cancelWorkflowChildRuns(ctx context.Context, ownerUserID string, childRunIDs []string, reason string, visited map[string]struct{}) workflowChildCancelResult {
	var result workflowChildCancelResult
	for _, childRunID := range childRunIDs {
		childRunID = strings.TrimSpace(childRunID)
		if childRunID == "" {
			continue
		}
		childRun, err := s.cancelWorkflowRun(ctx, childRunID, protocol.CancelWorkflowRunRequest{
			OwnerUserID: ownerUserID,
			Reason:      reason,
		}, visited)
		if err != nil {
			result.Errors = append(result.Errors, map[string]string{
				"child_run_id": childRunID,
				"error":        err.Error(),
			})
			continue
		}
		if childRun != nil && childRun.Status == protocol.WorkflowRunStatusCancelled {
			result.CancelledRunIDs = append(result.CancelledRunIDs, childRunID)
		}
	}
	return result
}

func activeWorkflowChildRunIDs(run protocol.WorkflowRun) []string {
	var ids []string
	seen := map[string]struct{}{}
	for _, nodeRun := range run.NodeRuns {
		if !workflowNodeRunUsesWorkflowExecutor(nodeRun) || !workflowNodeRunStatusActive(nodeRun.Status) {
			continue
		}
		childRunID := workflowNodeRunChildRunID(nodeRun)
		if childRunID == "" {
			continue
		}
		if _, exists := seen[childRunID]; exists {
			continue
		}
		seen[childRunID] = struct{}{}
		ids = append(ids, childRunID)
	}
	return ids
}

func workflowNodeRunStatusActive(status protocol.WorkflowNodeRunStatus) bool {
	switch status {
	case protocol.WorkflowNodeRunStatusPending, protocol.WorkflowNodeRunStatusRunning:
		return true
	default:
		return false
	}
}

type workflowTaskStopResult struct {
	StoppedTaskIDs  []string
	StoppedRoundIDs []string
	Errors          []map[string]string
}

func (s *Service) stopWorkflowRunTasks(ctx context.Context, run protocol.WorkflowRun) workflowTaskStopResult {
	var result workflowTaskStopResult
	if s == nil {
		return result
	}
	seenTasks := map[string]struct{}{}
	seenRounds := map[string]struct{}{}
	for _, nodeRun := range run.NodeRuns {
		if !workflowNodeRunStatusActive(nodeRun.Status) {
			continue
		}
		taskID := strings.TrimSpace(nodeRun.TaskID)
		sessionKey := workflowFirstNonEmpty(nodeRun.SessionKey, run.SessionKey)
		if sessionKey == "" {
			continue
		}
		if taskID != "" && s.taskStopper != nil {
			seenKey := sessionKey + "\x00" + taskID
			if _, exists := seenTasks[seenKey]; !exists {
				seenTasks[seenKey] = struct{}{}
				if err := s.taskStopper(ctx, sessionKey, taskID); err != nil {
					result.Errors = append(result.Errors, map[string]string{
						"task_id":     taskID,
						"session_key": sessionKey,
						"error":       err.Error(),
					})
				} else {
					result.StoppedTaskIDs = append(result.StoppedTaskIDs, taskID)
					continue
				}
			} else {
				continue
			}
		}
		if s.roundStopper == nil || !workflowNodeRunHasActiveDispatch(nodeRun) {
			continue
		}
		roundID := strings.TrimSpace(nodeRun.Dispatch.RoundID)
		if roundID == "" {
			continue
		}
		seenKey := sessionKey + "\x00" + roundID
		if _, exists := seenRounds[seenKey]; exists {
			continue
		}
		seenRounds[seenKey] = struct{}{}
		if err := s.roundStopper(ctx, sessionKey, roundID); err != nil {
			result.Errors = append(result.Errors, map[string]string{
				"round_id":    roundID,
				"session_key": sessionKey,
				"error":       err.Error(),
			})
			continue
		}
		result.StoppedRoundIDs = append(result.StoppedRoundIDs, roundID)
	}
	return result
}

func workflowNodeRunHasActiveDispatch(nodeRun protocol.WorkflowNodeRun) bool {
	if nodeRun.Dispatch == nil {
		return false
	}
	switch nodeRun.Dispatch.Status {
	case protocol.WorkflowDispatchStatusPlanned,
		protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted:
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
