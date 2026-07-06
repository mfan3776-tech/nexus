package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

// ResumeRun 恢复一个可继续推进的 Room workflow run。
func (s *Service) ResumeRun(ctx context.Context, runID string, request protocol.ResumeWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return s.resumeWorkflowRun(ctx, request.OwnerUserID, runID)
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
	runs, err := s.repo.ListRuns(ctx, filter)
	if err != nil {
		return protocol.WorkflowRunList{}, err
	}
	items := make([]protocol.WorkflowRun, 0, len(runs))
	for _, run := range runs {
		if !s.shouldDispatchRoomRun(&run) || !workflowRunStatusResumable(run.Status) {
			items = append(items, run)
			continue
		}
		resumed, resumeErr := s.resumeWorkflowRun(ctx, request.OwnerUserID, run.RunID)
		if resumeErr != nil {
			return protocol.WorkflowRunList{}, resumeErr
		}
		if resumed == nil {
			continue
		}
		items = append(items, *resumed)
	}
	return protocol.WorkflowRunList{Items: items}, nil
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
