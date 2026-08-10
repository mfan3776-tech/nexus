// INPUT: Resume requests, persisted run snapshots, active node state, and explicit retry flags.
// OUTPUT: Script continuation, recovery-aware dispatch decisions, and canonical run refreshes.
// POS: Workflow continuation entrypoint used by HTTP, MCP, lifecycle recovery, Room events, and Goal steering.
package workflow

import (
	"context"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

// ResumeRun 恢复一个可继续推进的 Room workflow run。
func (s *Service) ResumeRun(ctx context.Context, runID string, request protocol.ResumeWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	run, err := s.resumeWorkflowRun(ctx, request.OwnerUserID, runID, workflowResumeOptions{
		IncludePaused:     true,
		RetryFailedScript: request.RetryFailedScript,
		Dispatch: workflowDispatchOptions{
			RedispatchActiveCalls:  request.RedispatchActive,
			RedispatchMissingTasks: true,
		},
		ResumeEvent: &workflowResumeEvent{
			Reason:        request.Reason,
			Source:        "manual",
			CheckpointKey: request.CheckpointKey,
			Response:      request.Response,
		},
	})
	if run != nil {
		*run = workflowRunWithRecovery(*run)
	}
	return run, err
}

// ResumeActiveRuns 恢复匹配范围内仍可推进的 workflow runs。
func (s *Service) ResumeActiveRuns(ctx context.Context, request protocol.ResumeWorkflowRunsRequest) (protocol.WorkflowRunList, error) {
	if s == nil || s.repo == nil {
		return protocol.WorkflowRunList{}, nil
	}
	filter := workflowstore.RunFilter{
		OwnerUserID:    strings.TrimSpace(request.OwnerUserID),
		WorkflowID:     strings.TrimSpace(request.WorkflowID),
		RoomID:         strings.TrimSpace(request.RoomID),
		ConversationID: strings.TrimSpace(request.ConversationID),
		Limit:          request.Limit,
	}
	if err := applyWorkflowRunGoalScope(&filter, request.GoalID, request.GoalScope); err != nil {
		return protocol.WorkflowRunList{}, err
	}
	runs, err := s.repo.ListRuns(ctx, filter)
	if err != nil {
		return protocol.WorkflowRunList{}, err
	}
	items := make([]protocol.WorkflowRun, 0, len(runs))
	for _, run := range runs {
		if !s.shouldDispatchRoomRun(&run) || !workflowRunStatusAutoResumable(run.Status) {
			items = append(items, workflowRunWithRecovery(run))
			continue
		}
		resumed, resumeErr := s.resumeWorkflowRun(ctx, request.OwnerUserID, run.RunID, workflowResumeOptions{
			Dispatch: workflowDispatchOptions{
				RedispatchActiveCalls:  request.RedispatchActive,
				RedispatchMissingTasks: true,
			},
			ResumeEvent: &workflowResumeEvent{
				Reason: request.Reason,
				Source: "active_scan",
			},
		})
		if resumeErr != nil {
			return protocol.WorkflowRunList{}, resumeErr
		}
		if resumed == nil {
			continue
		}
		items = append(items, workflowRunWithRecovery(*resumed))
	}
	return protocol.WorkflowRunList{Items: items}, nil
}

// ResumeAllActiveRuns 恢复所有 owner 中仍可推进的 workflow runs。
func (s *Service) ResumeAllActiveRuns(ctx context.Context, limit int) (int, error) {
	if s == nil || s.repo == nil {
		return 0, nil
	}
	batchSize := limit
	if batchSize <= 0 || batchSize > 100 {
		batchSize = 100
	}
	throughCreatedAt := s.nowFn().UTC()
	var afterCreatedAt *time.Time
	afterRunID := ""
	resumedCount := 0
	var firstErr error
	for {
		runs, err := s.repo.ListResumableRunsPage(ctx, afterCreatedAt, afterRunID, throughCreatedAt, batchSize)
		if err != nil {
			return resumedCount, err
		}
		if len(runs) == 0 {
			break
		}
		cursorTime := runs[len(runs)-1].CreatedAt
		cursorRunID := runs[len(runs)-1].RunID
		for _, run := range runs {
			if !s.shouldDispatchRoomRun(&run) || !workflowRunStatusAutoResumable(run.Status) {
				continue
			}
			resumed, resumeErr := s.resumeWorkflowRun(ctx, run.OwnerUserID, run.RunID, workflowResumeOptions{
				ProcessRestart: true,
				Dispatch: workflowDispatchOptions{
					RedispatchMissingTasks: true,
					ResumeEvent: &workflowResumeEvent{
						Source: "startup_recovery",
					},
				},
			})
			if resumeErr != nil {
				if firstErr == nil {
					firstErr = resumeErr
				}
				continue
			}
			if resumed != nil {
				resumedCount++
			}
		}
		afterCreatedAt = &cursorTime
		afterRunID = cursorRunID
		if len(runs) < batchSize {
			break
		}
	}
	return resumedCount, firstErr
}

type workflowResumeOptions struct {
	IncludePaused     bool
	RetryFailedScript bool
	ProcessRestart    bool
	ResumeEvent       *workflowResumeEvent
	Dispatch          workflowDispatchOptions
}

func (s *Service) resumeWorkflowRun(ctx context.Context, ownerUserID string, runID string, options workflowResumeOptions) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	var unlock func()
	var err error
	ctx, unlock, err = s.lockWorkflowRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	return s.resumeWorkflowRunUnlocked(ctx, ownerUserID, runID, options)
}

func (s *Service) resumeWorkflowRunUnlocked(ctx context.Context, ownerUserID string, runID string, options workflowResumeOptions) (*protocol.WorkflowRun, error) {
	run, err := s.repo.GetRun(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(runID))
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, ErrRunNotFound
	}
	if options.RetryFailedScript {
		return s.retryFailedScriptRunUnlocked(ctx, *run, options)
	}
	if !s.shouldDispatchRoomRun(run) || !workflowRunStatusResumable(run.Status, options.IncludePaused) {
		return run, nil
	}
	if err := workflowValidateResumeCheckpoint(*run, options.ResumeEvent); err != nil {
		return nil, err
	}
	if run.Status == protocol.WorkflowRunStatusPaused && options.ResumeEvent != nil {
		options.Dispatch = workflowDispatchOptionsForRun(*run, options.Dispatch)
		resumed, resumeErr := s.recordRunResumed(ctx, *run, options.ResumeEvent)
		if resumeErr != nil {
			return nil, resumeErr
		}
		if resumed != nil {
			run = resumed
		}
		options.ResumeEvent = nil
		options.Dispatch.ResumeEvent = nil
	}
	definition, err := s.definitionForRun(ctx, *run)
	if err != nil {
		return s.recordRunDispatchFailure(ctx, *run, err)
	}
	if options.ProcessRestart {
		recovered, recoverErr := s.recoverRoomNodeRunsAfterProcessRestart(ctx, *definition, *run)
		if recoverErr != nil {
			return recovered, recoverErr
		}
		if recovered != nil {
			run = recovered
		}
		if workflowRunHasInFlightRoomDispatch(*run) {
			return run, nil
		}
	}
	if options.Dispatch.RedispatchActiveCalls {
		if options.ResumeEvent != nil {
			resumed, resumeErr := s.recordRunResumed(ctx, *run, options.ResumeEvent)
			if resumeErr != nil {
				return nil, resumeErr
			}
			if resumed != nil {
				run = resumed
			}
		}
		return s.replaceActiveRoomNodeRuns(
			ctx,
			*definition,
			*run,
			workflowResumeReason(options.ResumeEvent),
		)
	}
	dispatchOptions := options.Dispatch
	if dispatchOptions.ResumeEvent == nil {
		dispatchOptions.ResumeEvent = options.ResumeEvent
	}
	return s.dispatchCreatedRun(ctx, *definition, run, dispatchOptions)
}

func workflowResumeReason(resume *workflowResumeEvent) string {
	if resume == nil {
		return ""
	}
	return strings.TrimSpace(resume.Reason)
}

func (s *Service) retryFailedScriptRunUnlocked(ctx context.Context, run protocol.WorkflowRun, options workflowResumeOptions) (*protocol.WorkflowRun, error) {
	if !s.shouldDispatchRoomRun(&run) {
		return &run, nil
	}
	if !workflowRunCanRetryFailedScript(run) {
		return nil, newInvalidInputError("workflow run 不是可重试的 JS 脚本失败")
	}
	definition, err := s.definitionForRun(ctx, run)
	if err != nil {
		return s.recordRunDispatchFailure(ctx, run, err)
	}
	restarted, err := s.recordRunScriptRetryStarted(ctx, run, options.ResumeEvent)
	if err != nil {
		return nil, err
	}
	if restarted == nil {
		restarted = &run
	}
	dispatchOptions := options.Dispatch
	dispatchOptions.ResumeEvent = nil
	return s.dispatchCreatedRun(ctx, *definition, restarted, dispatchOptions)
}

func workflowValidateResumeCheckpoint(run protocol.WorkflowRun, resume *workflowResumeEvent) error {
	if resume == nil || strings.TrimSpace(resume.CheckpointKey) == "" {
		return workflowValidateHumanCheckpointResponseSchema(run, resume)
	}
	if workflowLatestWaitingHumanCheckpointKey(run, strings.TrimSpace(resume.CheckpointKey)) == "" {
		return newInvalidInputError("human checkpoint 不存在或已恢复")
	}
	return workflowValidateHumanCheckpointResponseSchema(run, resume)
}

func workflowRunStatusResumable(status protocol.WorkflowRunStatus, includePaused bool) bool {
	switch status {
	case protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning:
		return true
	case protocol.WorkflowRunStatusPaused:
		return includePaused
	default:
		return false
	}
}

func workflowRunStatusAutoResumable(status protocol.WorkflowRunStatus) bool {
	return workflowRunStatusResumable(status, false)
}

func applyWorkflowRunGoalScope(filter *workflowstore.RunFilter, goalID string, scope protocol.WorkflowRunGoalScope) error {
	if filter == nil {
		return nil
	}
	goalID = strings.TrimSpace(goalID)
	normalizedScope := protocol.WorkflowRunGoalScope(strings.ToLower(strings.TrimSpace(string(scope))))
	switch normalizedScope {
	case "":
		filter.GoalID = goalID
		return nil
	case protocol.WorkflowRunGoalScopeRoom:
		filter.GoalID = ""
		filter.GoalIDEmpty = false
		return nil
	case protocol.WorkflowRunGoalScopeCurrentGoal, protocol.WorkflowRunGoalScopeGoal:
		if goalID == "" {
			return newInvalidInputError("goal_scope requires goal_id")
		}
		filter.GoalID = goalID
		return nil
	case protocol.WorkflowRunGoalScopeUnbound:
		filter.GoalID = ""
		filter.GoalIDEmpty = true
		return nil
	default:
		return newInvalidInputError("unsupported workflow goal_scope")
	}
}
