// INPUT: Owner-scoped run id, an event_sequence cursor, and a bounded page size.
// OUTPUT: A fixed-watermark durable audit page with explicit gap/ahead recovery semantics.
// POS: Canonical event cursor boundary shared by HTTP, MCP, and future runtime recovery consumers.
package workflow

import (
	"context"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const (
	defaultWorkflowEventPageLimit = 100
	maxWorkflowEventPageLimit     = 500
)

// ListRunEvents reads one stable page from a run's durable audit stream.
// Event sequence is the cursor; run revision remains an independent aggregate version.
func (s *Service) ListRunEvents(
	ctx context.Context,
	ownerUserID string,
	runID string,
	afterSequence int64,
	limit int,
) (protocol.WorkflowEventPage, error) {
	if s == nil || s.repo == nil {
		return protocol.WorkflowEventPage{}, ErrRunNotFound
	}
	if afterSequence < 0 {
		return protocol.WorkflowEventPage{}, newInvalidInputError("workflow after_sequence 不能小于 0")
	}
	if limit == 0 {
		limit = defaultWorkflowEventPageLimit
	}
	if limit < 1 || limit > maxWorkflowEventPageLimit {
		return protocol.WorkflowEventPage{}, newInvalidInputError("workflow event limit 必须在 1 到 500 之间")
	}
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return protocol.WorkflowEventPage{}, newInvalidInputError("workflow run_id 不能为空")
	}

	window, err := s.repo.ReadEventWindow(
		ctx,
		strings.TrimSpace(ownerUserID),
		runID,
		afterSequence,
		limit+1,
	)
	if err != nil {
		return protocol.WorkflowEventPage{}, err
	}
	if window == nil {
		return protocol.WorkflowEventPage{}, ErrRunNotFound
	}

	page := protocol.WorkflowEventPage{
		RunID:                  window.RunID,
		AfterSequence:          afterSequence,
		NextAfterSequence:      afterSequence,
		RunRevision:            window.RunRevision,
		LastEventSequence:      window.LastEventSequence,
		FirstAvailableSequence: window.FirstAvailableSequence,
		CursorState:            protocol.WorkflowEventCursorStateOK,
		Events:                 []protocol.WorkflowEvent{},
	}
	if afterSequence > window.LastEventSequence {
		return workflowEventCursorGap(
			page,
			protocol.WorkflowEventCursorStateAhead,
			afterSequence,
			window.LastEventSequence,
		), nil
	}
	if afterSequence > 0 && !window.AfterSequenceExists {
		availableSequence := window.FirstAvailableSequence
		if len(window.Events) > 0 {
			availableSequence = window.Events[0].EventSequence
		}
		return workflowEventCursorGap(
			page,
			protocol.WorkflowEventCursorStateHistoryGap,
			afterSequence,
			availableSequence,
		), nil
	}
	if window.FirstAvailableSequence > 0 && afterSequence+1 < window.FirstAvailableSequence {
		return workflowEventCursorGap(
			page,
			protocol.WorkflowEventCursorStateHistoryGap,
			afterSequence+1,
			window.FirstAvailableSequence,
		), nil
	}

	expectedSequence := afterSequence + 1
	for _, event := range window.Events {
		if event.EventSequence != expectedSequence {
			return workflowEventCursorGap(
				page,
				protocol.WorkflowEventCursorStateHistoryGap,
				expectedSequence,
				event.EventSequence,
			), nil
		}
		expectedSequence++
	}

	events := window.Events
	if len(events) > limit {
		events = events[:limit]
	}
	page.Events = append(page.Events, events...)
	if len(page.Events) > 0 {
		page.NextAfterSequence = page.Events[len(page.Events)-1].EventSequence
	}
	if page.NextAfterSequence < page.LastEventSequence && len(window.Events) <= limit {
		return workflowEventCursorGap(
			page,
			protocol.WorkflowEventCursorStateHistoryGap,
			page.NextAfterSequence+1,
			page.LastEventSequence,
		), nil
	}
	page.HasMore = page.NextAfterSequence < page.LastEventSequence
	page.CaughtUp = !page.HasMore
	return page, nil
}

func workflowEventCursorGap(
	page protocol.WorkflowEventPage,
	state protocol.WorkflowEventCursorState,
	expectedSequence int64,
	availableSequence int64,
) protocol.WorkflowEventPage {
	page.NextAfterSequence = page.AfterSequence
	page.HasMore = false
	page.CaughtUp = false
	page.CursorState = state
	page.Events = []protocol.WorkflowEvent{}
	page.Gap = &protocol.WorkflowEventCursorGap{
		ExpectedSequence:        expectedSequence,
		AvailableSequence:       availableSequence,
		RequiresSnapshotRefresh: true,
	}
	return page
}
