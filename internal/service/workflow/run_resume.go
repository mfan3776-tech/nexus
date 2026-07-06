package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// ResumeRun 恢复一个可继续推进的 Room workflow run。
func (s *Service) ResumeRun(ctx context.Context, runID string, request protocol.ResumeWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return s.resumeWorkflowRun(ctx, request.OwnerUserID, runID)
}

func (s *Service) resumeWorkflowRun(ctx context.Context, ownerUserID string, runID string) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	s.resumeMu.Lock()
	defer s.resumeMu.Unlock()

	run, err := s.repo.GetRun(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(runID))
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, ErrRunNotFound
	}
	if !s.shouldDispatchRoomRun(run) || !workflowRunStatusResumable(run.Status) {
		return run, nil
	}
	definition, err := s.definitionForRun(ctx, *run)
	if err != nil {
		return s.recordRunDispatchFailure(ctx, *run, err)
	}
	return s.dispatchCreatedRun(ctx, *definition, run)
}

func workflowRunStatusResumable(status protocol.WorkflowRunStatus) bool {
	switch status {
	case protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowRunStatusPaused:
		return true
	default:
		return false
	}
}
