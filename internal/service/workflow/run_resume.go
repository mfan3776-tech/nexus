package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func (s *Service) resumeWorkflowRun(ctx context.Context, ownerUserID string, runID string) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	s.resumeMu.Lock()
	defer s.resumeMu.Unlock()

	run, err := s.GetRun(ctx, strings.TrimSpace(ownerUserID), strings.TrimSpace(runID))
	if err != nil {
		return nil, err
	}
	if run == nil || !s.shouldDispatchRoomRun(run) || !workflowRunStatusResumable(run.Status) {
		return run, nil
	}
	definition, err := s.GetDefinition(ctx, run.OwnerUserID, run.WorkflowID)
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
