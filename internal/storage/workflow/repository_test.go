package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/protocol"

	_ "modernc.org/sqlite"
)

func TestRepositoryWorkflowDefinitionAndRun(t *testing.T) {
	repository := newTestRepository(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := time.Date(2026, 7, 3, 14, 0, 0, 0, time.UTC)
	definition := protocol.WorkflowDefinition{
		WorkflowID:     "wf-1",
		OwnerUserID:    "owner-1",
		Scope:          "room",
		RoomID:         "room-1",
		Name:           "room-audit",
		Title:          "Room audit",
		Description:    "Audit a room task",
		CommandName:    "room-audit",
		CommandEnabled: true,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         "export const meta = { name: 'room-audit' };",
		Metadata:       map[string]any{"source": "test"},
		CreatedAt:      now,
		UpdatedAt:      now,
		Nodes: []protocol.WorkflowNode{
			{
				NodeID:       "node-1",
				WorkflowID:   "wf-1",
				NodeKey:      "discover",
				Title:        "Discover",
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Position:     map[string]any{"x": 1},
				CreatedAt:    now,
				UpdatedAt:    now,
			},
			{
				NodeID:       "node-2",
				WorkflowID:   "wf-1",
				NodeKey:      "synthesize",
				Title:        "Synthesize",
				ExecutorType: protocol.WorkflowExecutorTypeRoom,
				DependsOn:    []string{"discover"},
				CreatedAt:    now,
				UpdatedAt:    now,
			},
		},
	}

	created, err := repository.CreateDefinition(ctx, definition)
	if err != nil {
		t.Fatal(err)
	}
	if created.WorkflowID != definition.WorkflowID || len(created.Nodes) != 2 {
		t.Fatalf("created workflow = %+v", created)
	}
	if created.Nodes[1].DependsOn[0] != "discover" {
		t.Fatalf("depends_on = %+v, want discover", created.Nodes[1].DependsOn)
	}

	draftDefinition := definition
	draftDefinition.WorkflowID = "wf-draft"
	draftDefinition.Name = "draft-flow"
	draftDefinition.CommandName = "draft-flow"
	draftDefinition.Status = protocol.WorkflowDefinitionStatusDraft
	draftDefinition.Nodes = nil
	if _, err := repository.CreateDefinition(ctx, draftDefinition); err != nil {
		t.Fatal(err)
	}

	commands, err := repository.ListCommandDefinitions(ctx, "owner-1", "room-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(commands) != 1 || commands[0].CommandName != "room-audit" {
		t.Fatalf("commands = %+v", commands)
	}
	definitions, err := repository.ListDefinitions(ctx, "owner-1", "room-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(definitions) != 2 || !workflowDefinitionListHasNodeCount(definitions, "wf-1", 2) {
		t.Fatalf("definitions = %+v", definitions)
	}

	run := protocol.WorkflowRun{
		RunID:          "run-1",
		WorkflowID:     "wf-1",
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     "room:group:conversation-1",
		GoalID:         "goal-1",
		Status:         protocol.WorkflowRunStatusQueued,
		Input:          map[string]any{"trigger": "test"},
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	event := protocol.WorkflowEvent{
		EventID:   "event-1",
		RunID:     "run-1",
		EventType: "run_created",
		Message:   "created",
		Payload:   map[string]any{"workflow_id": "wf-1"},
		CreatedAt: now,
	}
	nodeRuns := []protocol.WorkflowNodeRun{
		{
			NodeRunID:    "node-run-1",
			RunID:        "run-1",
			NodeID:       "node-1",
			NodeKey:      "discover",
			Attempt:      1,
			Status:       protocol.WorkflowNodeRunStatusPending,
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
			Input:        map[string]any{"trigger": "test"},
			CreatedAt:    now,
			UpdatedAt:    now,
		},
	}
	createdRun, err := repository.CreateRun(ctx, run, event, nodeRuns)
	if err != nil {
		t.Fatal(err)
	}
	if createdRun.RunID != "run-1" || len(createdRun.Events) != 1 || len(createdRun.NodeRuns) != 1 {
		t.Fatalf("created run = %+v", createdRun)
	}
	startedAt := now.Add(time.Minute)
	nodeRun, err := repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID: "owner-1",
		RunID:       "run-1",
		TaskID:      "task-1",
		SessionKey:  "room:group:conversation-1",
		Status:      protocol.WorkflowNodeRunStatusRunning,
		Output:      map[string]any{"description": "Discover evidence"},
		StartedAt:   &startedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "event-2",
			RunID:     "run-1",
			EventType: "node_task_running",
			Message:   "running",
			CreatedAt: startedAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: createdRun.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{createdRun.Status},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if nodeRun == nil || nodeRun.TaskID != "task-1" || nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
		t.Fatalf("node run after task update = %+v", nodeRun)
	}

	runs, err := repository.ListRuns(ctx, RunFilter{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].RunID != "run-1" || len(runs[0].NodeRuns) != 1 || len(runs[0].Events) != 2 {
		t.Fatalf("runs = %+v", runs)
	}
	if runs[0].NodeRuns[0].TaskID != "task-1" || runs[0].NodeRuns[0].Output["description"] != "Discover evidence" {
		t.Fatalf("runs[0].NodeRuns = %+v", runs[0].NodeRuns)
	}

	otherGoalRun := run
	otherGoalRun.RunID = "run-2"
	otherGoalRun.GoalID = "goal-2"
	otherGoalRun.CreatedAt = now.Add(2 * time.Minute)
	otherGoalRun.UpdatedAt = otherGoalRun.CreatedAt
	otherGoalEvent := event
	otherGoalEvent.EventID = "event-other-goal"
	otherGoalEvent.RunID = otherGoalRun.RunID
	otherGoalEvent.CreatedAt = otherGoalRun.CreatedAt
	if _, err := repository.CreateRun(ctx, otherGoalRun, otherGoalEvent, nil); err != nil {
		t.Fatal(err)
	}
	unboundRun := run
	unboundRun.RunID = "run-3"
	unboundRun.GoalID = ""
	unboundRun.CreatedAt = now.Add(3 * time.Minute)
	unboundRun.UpdatedAt = unboundRun.CreatedAt
	unboundEvent := event
	unboundEvent.EventID = "event-unbound"
	unboundEvent.RunID = unboundRun.RunID
	unboundEvent.CreatedAt = unboundRun.CreatedAt
	if _, err := repository.CreateRun(ctx, unboundRun, unboundEvent, nil); err != nil {
		t.Fatal(err)
	}
	goalRuns, err := repository.ListRuns(ctx, RunFilter{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(goalRuns) != 1 || goalRuns[0].RunID != "run-1" || goalRuns[0].GoalID != "goal-1" {
		t.Fatalf("goal filtered runs = %+v", goalRuns)
	}
	unboundRuns, err := repository.ListRuns(ctx, RunFilter{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalIDEmpty:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(unboundRuns) != 1 || unboundRuns[0].RunID != "run-3" || unboundRuns[0].GoalID != "" {
		t.Fatalf("unbound filtered runs = %+v", unboundRuns)
	}

	childRun := protocol.WorkflowRun{
		RunID:          "run-child",
		WorkflowID:     "workflow-child",
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     "room:group:conversation-1",
		GoalID:         "goal-1",
		Status:         protocol.WorkflowRunStatusRunning,
		Input: map[string]any{
			"trigger":             "workflow_child",
			"parent_run_id":       "run-1",
			"parent_node_run_id":  "node-run-1",
			"workflow_call_key":   "workflow:child",
			"workflow_call_label": "child",
		},
		CreatedAt: now.Add(4 * time.Minute),
		UpdatedAt: now.Add(4 * time.Minute),
	}
	childEvent := event
	childEvent.EventID = "event-child"
	childEvent.RunID = childRun.RunID
	childEvent.CreatedAt = childRun.CreatedAt
	if _, err := repository.CreateRun(ctx, childRun, childEvent, nil); err != nil {
		t.Fatal(err)
	}
	foundChildRun, err := repository.FindChildRun(ctx, "owner-1", "run-1", "node-run-1", "workflow:child")
	if err != nil {
		t.Fatal(err)
	}
	if foundChildRun == nil ||
		foundChildRun.RunID != "run-child" ||
		workflowStoreString(foundChildRun.Input["parent_run_id"]) != "run-1" ||
		workflowStoreString(foundChildRun.Input["workflow_call_key"]) != "workflow:child" {
		t.Fatalf("found child run = %+v", foundChildRun)
	}
	missingChildRun, err := repository.FindChildRun(ctx, "owner-1", "run-1", "node-run-1", "workflow:other")
	if err != nil {
		t.Fatal(err)
	}
	if missingChildRun != nil {
		t.Fatalf("unexpected child run for wrong call key = %+v", missingChildRun)
	}
}

func TestRepositoryLegacyRunLoadsFullExecutionHistoryAndLatestAuditTail(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC)
	definition := protocol.WorkflowDefinition{
		WorkflowID:     "wf-legacy-history",
		OwnerUserID:    "owner-legacy-history",
		Scope:          "user",
		Name:           "legacy-history",
		Title:          "Legacy history",
		CommandName:    "legacy-history",
		CommandEnabled: true,
		Status:         protocol.WorkflowDefinitionStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if _, err := repository.CreateDefinition(ctx, definition); err != nil {
		t.Fatal(err)
	}
	run, err := repository.CreateRun(ctx, protocol.WorkflowRun{
		RunID:       "run-legacy-history",
		WorkflowID:  definition.WorkflowID,
		OwnerUserID: definition.OwnerUserID,
		Status:      protocol.WorkflowRunStatusRunning,
		CreatedAt:   now,
		UpdatedAt:   now,
	}, protocol.WorkflowEvent{
		EventID:   "event-legacy-created",
		RunID:     "run-legacy-history",
		EventType: "run_created",
		CreatedAt: now,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if run.Execution != nil {
		t.Fatalf("legacy run unexpectedly has snapshot: %+v", run.Execution)
	}
	for index := 0; index < 125; index++ {
		_, err = repository.UpdateRunStatus(
			ctx,
			definition.OwnerUserID,
			run.RunID,
			protocol.WorkflowRunStatusRunning,
			"",
			"",
			nil,
			nil,
			protocol.WorkflowEvent{
				EventID:   fmt.Sprintf("event-legacy-%03d", index),
				RunID:     run.RunID,
				EventType: "script_yielded",
				Payload: map[string]any{
					"state":  map[string]any{"cursor": index},
					"phases": []string{fmt.Sprintf("phase-%03d", index)},
				},
				CreatedAt: now.Add(time.Duration(index+1) * time.Second),
			},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := repository.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Events) != 100 ||
		loaded.Events[0].EventSequence != 27 ||
		loaded.Events[99].EventSequence != 126 {
		t.Fatalf("latest audit tail = %+v", loaded.Events)
	}
	if len(loaded.ExecutionEvents) != 126 ||
		loaded.ExecutionEvents[0].EventSequence != 1 ||
		loaded.ExecutionEvents[125].EventSequence != 126 {
		t.Fatalf("legacy execution history = %+v", loaded.ExecutionEvents)
	}
	items, err := repository.ListRuns(ctx, RunFilter{OwnerUserID: definition.OwnerUserID, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || len(items[0].Events) != 50 || len(items[0].ExecutionEvents) != 126 {
		t.Fatalf("legacy list hydration = %+v", items)
	}
}

func TestWorkflowExecutionSnapshotMigrationBackfillsLegacyEventPositions(t *testing.T) {
	db, err := sql.Open("sqlite", "file:workflow-migration-backfill-test?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00051_workflows.sql")
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00052_workflow_node_runs.sql")

	now := time.Date(2026, 7, 4, 13, 30, 0, 0, time.UTC)
	if _, err = db.Exec(`
INSERT INTO workflow_definitions (
	workflow_id, owner_user_id, scope, name, title, command_enabled, status, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"migration-workflow",
		"migration-owner",
		"user",
		"migration-workflow",
		"Migration workflow",
		false,
		protocol.WorkflowDefinitionStatusActive,
		now,
		now,
	); err != nil {
		t.Fatal(err)
	}
	for _, runID := range []string{"migration-run-events", "migration-run-empty"} {
		if _, err = db.Exec(`
INSERT INTO workflow_runs (
	run_id, workflow_id, owner_user_id, status, created_at, updated_at
) VALUES (?, ?, ?, ?, ?, ?)`,
			runID,
			"migration-workflow",
			"migration-owner",
			protocol.WorkflowRunStatusRunning,
			now,
			now,
		); err != nil {
			t.Fatal(err)
		}
	}
	legacyEvents := []struct {
		eventID   string
		createdAt time.Time
	}{
		{eventID: "migration-event-z", createdAt: now.Add(time.Second)},
		{eventID: "migration-event-early", createdAt: now},
		{eventID: "migration-event-a", createdAt: now.Add(time.Second)},
	}
	for _, event := range legacyEvents {
		if _, err = db.Exec(`
INSERT INTO workflow_events (event_id, run_id, event_type, created_at)
VALUES (?, ?, ?, ?)`,
			event.eventID,
			"migration-run-events",
			"legacy_event",
			event.createdAt,
		); err != nil {
			t.Fatal(err)
		}
	}

	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00053_workflow_run_execution_snapshot.sql")

	var revision int64
	var lastEventSequence int64
	var snapshotJSON string
	if err = db.QueryRow(`
SELECT revision, last_event_sequence, execution_snapshot_json
FROM workflow_runs
WHERE run_id = ?`, "migration-run-events").Scan(&revision, &lastEventSequence, &snapshotJSON); err != nil {
		t.Fatal(err)
	}
	if revision != 3 || lastEventSequence != 3 || snapshotJSON != "{}" {
		t.Fatalf("legacy run backfill = revision:%d sequence:%d snapshot:%q", revision, lastEventSequence, snapshotJSON)
	}
	if err = db.QueryRow(`
SELECT revision, last_event_sequence
FROM workflow_runs
WHERE run_id = ?`, "migration-run-empty").Scan(&revision, &lastEventSequence); err != nil {
		t.Fatal(err)
	}
	if revision != 1 || lastEventSequence != 0 {
		t.Fatalf("eventless legacy run backfill = revision:%d sequence:%d", revision, lastEventSequence)
	}

	rows, err := db.Query(`
SELECT event_id, event_sequence, run_revision
FROM workflow_events
WHERE run_id = ?
ORDER BY event_sequence ASC`, "migration-run-events")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var positions []string
	for rows.Next() {
		var eventID string
		var eventSequence int64
		var runRevision int64
		if err = rows.Scan(&eventID, &eventSequence, &runRevision); err != nil {
			t.Fatal(err)
		}
		positions = append(positions, fmt.Sprintf("%s:%d:%d", eventID, eventSequence, runRevision))
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	wantPositions := []string{
		"migration-event-early:1:1",
		"migration-event-a:2:2",
		"migration-event-z:3:3",
	}
	if fmt.Sprint(positions) != fmt.Sprint(wantPositions) {
		t.Fatalf("legacy event positions = %v, want %v", positions, wantPositions)
	}
}

func TestRepositoryRejectsCrossRunEventWithoutPartialMutation(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 14, 0, 0, 0, time.UTC)
	first, _ := createRepositoryRunFixture(t, repository, "cross-event-first", "owner-first", now, false)
	second, _ := createRepositoryRunFixture(t, repository, "cross-event-second", "owner-second", now.Add(time.Second), false)

	_, err := repository.UpdateRunStatus(
		ctx,
		first.OwnerUserID,
		first.RunID,
		protocol.WorkflowRunStatusRunning,
		"must rollback",
		"",
		nil,
		nil,
		protocol.WorkflowEvent{
			EventID:   "event-cross-run-mismatch",
			RunID:     second.RunID,
			EventType: "run_resumed",
			CreatedAt: now.Add(2 * time.Second),
		},
	)
	if err == nil || !strings.Contains(err.Error(), "does not match target run_id") {
		t.Fatalf("cross-run event error = %v", err)
	}

	firstAfter, err := repository.GetRun(ctx, first.OwnerUserID, first.RunID)
	if err != nil {
		t.Fatal(err)
	}
	secondAfter, err := repository.GetRun(ctx, second.OwnerUserID, second.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if firstAfter.Status != protocol.WorkflowRunStatusQueued ||
		firstAfter.Summary != "" ||
		firstAfter.Revision != first.Revision ||
		firstAfter.LastEventSequence != first.LastEventSequence ||
		len(firstAfter.Events) != 1 {
		t.Fatalf("target run mutated after event mismatch: %+v", firstAfter)
	}
	if secondAfter.Revision != second.Revision ||
		secondAfter.LastEventSequence != second.LastEventSequence ||
		len(secondAfter.Events) != 1 {
		t.Fatalf("mismatched event run mutated: %+v", secondAfter)
	}
}

func TestRepositoryRejectsCrossRunInitialNodeWithoutPartialMutation(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 14, 30, 0, 0, time.UTC)
	existing, _ := createRepositoryRunFixture(t, repository, "cross-node-existing", "owner-existing", now, false)
	definition := protocol.WorkflowDefinition{
		WorkflowID:     "cross-node-new-workflow",
		OwnerUserID:    "owner-new",
		Scope:          "user",
		Name:           "cross-node-new",
		Title:          "Cross node new",
		CommandEnabled: false,
		Status:         protocol.WorkflowDefinitionStatusActive,
		CreatedAt:      now.Add(time.Second),
		UpdatedAt:      now.Add(time.Second),
	}
	if _, err := repository.CreateDefinition(ctx, definition); err != nil {
		t.Fatal(err)
	}
	newRun := protocol.WorkflowRun{
		RunID:       "cross-node-new-run",
		WorkflowID:  definition.WorkflowID,
		OwnerUserID: definition.OwnerUserID,
		Status:      protocol.WorkflowRunStatusQueued,
		CreatedAt:   now.Add(2 * time.Second),
		UpdatedAt:   now.Add(2 * time.Second),
	}
	_, err := repository.CreateRun(
		ctx,
		newRun,
		protocol.WorkflowEvent{
			EventID:   "cross-node-new-created",
			RunID:     newRun.RunID,
			EventType: "run_created",
			CreatedAt: newRun.CreatedAt,
		},
		[]protocol.WorkflowNodeRun{
			{
				NodeRunID:    "cross-node-injected",
				RunID:        existing.RunID,
				NodeKey:      "injected",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusPending,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				CreatedAt:    newRun.CreatedAt,
				UpdatedAt:    newRun.UpdatedAt,
			},
		},
	)
	if err == nil || !strings.Contains(err.Error(), "does not match target run_id") {
		t.Fatalf("cross-run initial node error = %v", err)
	}

	rolledBack, err := repository.GetRun(ctx, newRun.OwnerUserID, newRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if rolledBack != nil {
		t.Fatalf("cross-run create persisted target run: %+v", rolledBack)
	}
	existingAfter, err := repository.GetRun(ctx, existing.OwnerUserID, existing.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if existingAfter.Revision != existing.Revision ||
		existingAfter.LastEventSequence != existing.LastEventSequence ||
		len(existingAfter.Events) != len(existing.Events) ||
		len(existingAfter.NodeRuns) != 0 {
		t.Fatalf("cross-run create mutated existing aggregate: %+v", existingAfter)
	}
}

func TestRepositoryWrongOwnerNodeMutationsRollback(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 15, 0, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "wrong-owner", "owner-correct", now, true)

	dynamic := protocol.WorkflowNodeRun{
		NodeRunID:    "wrong-owner-dynamic",
		RunID:        run.RunID,
		NodeKey:      "dynamic",
		Attempt:      1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: protocol.WorkflowExecutorTypeAgent,
		CreatedAt:    now.Add(time.Second),
		UpdatedAt:    now.Add(time.Second),
	}
	if _, err := repository.CreateDynamicNodeRun(ctx, "owner-wrong", dynamic, protocol.WorkflowEvent{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong-owner dynamic node error = %v", err)
	}

	retry := nodeRun
	retry.NodeRunID = "wrong-owner-retry"
	retry.Attempt = 2
	retry.CreatedAt = now.Add(2 * time.Second)
	retry.UpdatedAt = retry.CreatedAt
	if _, err := repository.CreateNodeRunRetry(ctx, "owner-wrong", retry, protocol.WorkflowEvent{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong-owner node retry error = %v", err)
	}

	if _, err := repository.UpdateNodeRunStatus(
		ctx,
		"owner-wrong",
		run.RunID,
		nodeRun.NodeRunID,
		protocol.WorkflowNodeRunStatusSucceeded,
		"",
		nil,
		nil,
		protocol.WorkflowRunStatusRunning,
		nil,
		protocol.WorkflowEvent{},
	); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong-owner node status error = %v", err)
	}

	after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision != run.Revision ||
		after.LastEventSequence != run.LastEventSequence ||
		len(after.NodeRuns) != 1 ||
		after.NodeRuns[0].NodeRunID != nodeRun.NodeRunID ||
		after.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusPending {
		t.Fatalf("wrong-owner mutation partially committed: %+v", after)
	}
}

func TestRepositoryEventlessAggregateMutationsAdvanceRevisionOnce(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 16, 0, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "eventless-revision", "owner-revision", now, true)
	wantRevision := run.Revision
	wantEventSequence := run.LastEventSequence

	assertRevision := func(label string, item *protocol.WorkflowRun) {
		t.Helper()
		wantRevision++
		if item == nil ||
			item.Revision != wantRevision ||
			item.LastEventSequence != wantEventSequence {
			t.Fatalf("%s revision/watermark = %+v, want revision %d and sequence %d", label, item, wantRevision, wantEventSequence)
		}
	}

	updated, err := repository.UpdateNodeRunInput(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		map[string]any{"call_key": "eventless"},
	)
	if err != nil {
		t.Fatal(err)
	}
	assertRevision("node input", updated)

	startedAt := now.Add(time.Minute)
	if _, err = repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		TaskID:             "task-eventless",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		StartedAt:          &startedAt,
		PreferredNodeRunID: nodeRun.NodeRunID,
		Guard: RunTransitionGuard{
			ExpectedRevision: updated.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{updated.Status},
		},
	}); err != nil {
		t.Fatal(err)
	}
	updated, err = repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	assertRevision("task update", updated)

	finishedAt := now.Add(2 * time.Minute)
	updated, err = repository.UpdateNodeRunStatus(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		protocol.WorkflowNodeRunStatusSucceeded,
		"",
		nil,
		&finishedAt,
		protocol.WorkflowRunStatusRunning,
		nil,
		protocol.WorkflowEvent{},
	)
	if err != nil {
		t.Fatal(err)
	}
	assertRevision("node status", updated)

	dynamic := protocol.WorkflowNodeRun{
		NodeRunID:    "eventless-dynamic",
		RunID:        run.RunID,
		NodeKey:      "dynamic",
		Attempt:      1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: protocol.WorkflowExecutorTypeAgent,
		CreatedAt:    now.Add(3 * time.Minute),
		UpdatedAt:    now.Add(3 * time.Minute),
	}
	updated, err = repository.CreateDynamicNodeRun(ctx, run.OwnerUserID, dynamic, protocol.WorkflowEvent{})
	if err != nil {
		t.Fatal(err)
	}
	assertRevision("dynamic node", updated)

	retry := nodeRun
	retry.NodeRunID = "eventless-retry"
	retry.Attempt = 2
	retry.Status = protocol.WorkflowNodeRunStatusPending
	retry.CreatedAt = now.Add(4 * time.Minute)
	retry.UpdatedAt = retry.CreatedAt
	updated, err = repository.CreateNodeRunRetry(ctx, run.OwnerUserID, retry, protocol.WorkflowEvent{})
	if err != nil {
		t.Fatal(err)
	}
	assertRevision("node retry", updated)

	artifact := protocol.WorkflowArtifact{
		ArtifactID: "eventless-artifact",
		RunID:      run.RunID,
		Kind:       "json",
		Title:      "Eventless artifact",
		Content:    `{"ok":true}`,
		CreatedAt:  now.Add(5 * time.Minute),
	}
	if err = repository.CreateArtifacts(ctx, []protocol.WorkflowArtifact{artifact}); err != nil {
		t.Fatal(err)
	}
	updated, err = repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	assertRevision("artifact", updated)

	if err = repository.CreateArtifacts(ctx, []protocol.WorkflowArtifact{artifact}); err != nil {
		t.Fatal(err)
	}
	afterDuplicate, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterDuplicate.Revision != wantRevision ||
		afterDuplicate.LastEventSequence != wantEventSequence {
		t.Fatalf("idempotent artifact changed revision: %+v", afterDuplicate)
	}

	eventTime := now.Add(6 * time.Minute)
	withEvent, err := repository.UpdateNodeRunStatus(
		ctx,
		run.OwnerUserID,
		run.RunID,
		dynamic.NodeRunID,
		protocol.WorkflowNodeRunStatusRunning,
		"",
		&eventTime,
		nil,
		protocol.WorkflowRunStatusRunning,
		nil,
		protocol.WorkflowEvent{
			EventID:   "event-after-eventless",
			RunID:     run.RunID,
			EventType: "dynamic_node_started",
			CreatedAt: eventTime,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	wantRevision++
	wantEventSequence++
	if withEvent.Revision != wantRevision ||
		withEvent.LastEventSequence != wantEventSequence ||
		withEvent.Events[len(withEvent.Events)-1].RunRevision != wantRevision {
		t.Fatalf("event mutation did not advance once: %+v", withEvent)
	}
}

func TestRepositoryGuardedSnapshotTransitionRejectsStaleRevision(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 17, 0, 0, 0, time.UTC)
	run, _ := createRepositoryRunFixture(t, repository, "guarded-transition", "owner-guarded", now, false)

	cancelEvent := protocol.WorkflowEvent{
		EventID:   "guarded-cancelled",
		RunID:     run.RunID,
		EventType: "run_cancelled",
		CreatedAt: now.Add(time.Second),
	}
	cancelExecution := &protocol.WorkflowRunExecutionSnapshot{
		Version: 2,
		Script: protocol.WorkflowRunScriptSnapshot{
			Status:  protocol.WorkflowRunScriptStatusCancelled,
			Attempt: 1,
		},
		Terminal: &protocol.WorkflowRunTerminalSnapshot{
			Status:     protocol.WorkflowRunStatusCancelled,
			Kind:       protocol.WorkflowRunTerminalKindControl,
			EventID:    cancelEvent.EventID,
			OccurredAt: cancelEvent.CreatedAt,
		},
		UpdatedAt: cancelEvent.CreatedAt,
	}
	cancelled, err := repository.UpdateRunControlStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusCancelled,
		"cancel wins",
		&cancelEvent.CreatedAt,
		false,
		cancelExecution,
		cancelEvent,
		RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{protocol.WorkflowRunStatusQueued},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	staleEvent := protocol.WorkflowEvent{
		EventID:   "guarded-stale-script-completed",
		RunID:     run.RunID,
		EventType: "script_completed",
		CreatedAt: now.Add(2 * time.Second),
	}
	staleExecution := &protocol.WorkflowRunExecutionSnapshot{
		Version: 2,
		Script: protocol.WorkflowRunScriptSnapshot{
			Status:  protocol.WorkflowRunScriptStatusCompleted,
			Attempt: 1,
		},
		Terminal: &protocol.WorkflowRunTerminalSnapshot{
			Status:     protocol.WorkflowRunStatusSucceeded,
			Kind:       protocol.WorkflowRunTerminalKindResult,
			EventID:    staleEvent.EventID,
			OccurredAt: staleEvent.CreatedAt,
		},
		UpdatedAt: staleEvent.CreatedAt,
	}
	_, err = repository.UpdateRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusSucceeded,
		"stale completion",
		"",
		nil,
		&staleEvent.CreatedAt,
		staleExecution,
		staleEvent,
		RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning},
		},
	)
	if !errors.Is(err, ErrRunTransitionConflict) {
		t.Fatalf("stale transition error = %v", err)
	}

	after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	staleEventStored := false
	for _, event := range after.Events {
		if event.EventType == staleEvent.EventType {
			staleEventStored = true
			break
		}
	}
	if after.Status != protocol.WorkflowRunStatusCancelled ||
		after.Revision != cancelled.Revision ||
		after.LastEventSequence != cancelled.LastEventSequence ||
		after.Execution == nil ||
		after.Execution.Terminal == nil ||
		after.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindControl ||
		after.Execution.Terminal.EventID != cancelEvent.EventID ||
		staleEventStored {
		t.Fatalf("stale transition overwrote cancellation: %+v", after)
	}
}

func TestRepositoryGuardedTaskUpdatePreservesCancelledTerminalTruth(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 18, 0, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "task-cancel-guard", "owner-task-cancel", now, true)

	startedAt := now.Add(time.Second)
	_, err := repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             "task-cancel-guard",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		StartedAt:          &startedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "task-cancel-guard-started",
			RunID:     run.RunID,
			EventType: "node_task_running",
			CreatedAt: startedAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	running, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}

	advanced, err := repository.UpdateRunStatus(
		ctx,
		run.OwnerUserID,
		run.RunID,
		running.Status,
		running.Summary,
		running.Error,
		running.StartedAt,
		running.FinishedAt,
		protocol.WorkflowEvent{},
	)
	if err != nil {
		t.Fatal(err)
	}
	staleProgressAt := now.Add(2 * time.Second)
	_, err = repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             "task-cancel-guard",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		StartedAt:          &staleProgressAt,
		Event: protocol.WorkflowEvent{
			EventID:   "task-cancel-guard-stale-progress",
			RunID:     run.RunID,
			EventType: "node_task_running",
			CreatedAt: staleProgressAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: running.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{running.Status},
		},
	})
	if !errors.Is(err, ErrRunTransitionConflict) {
		t.Fatalf("stale active task update error = %v", err)
	}

	cancelledAt := now.Add(3 * time.Second)
	cancelEvent := protocol.WorkflowEvent{
		EventID:   "task-cancel-guard-cancelled",
		RunID:     run.RunID,
		EventType: "run_cancelled",
		CreatedAt: cancelledAt,
	}
	cancelExecution := &protocol.WorkflowRunExecutionSnapshot{
		Version: 2,
		Script: protocol.WorkflowRunScriptSnapshot{
			Status:  protocol.WorkflowRunScriptStatusCancelled,
			Attempt: 1,
		},
		Terminal: &protocol.WorkflowRunTerminalSnapshot{
			Status:     protocol.WorkflowRunStatusCancelled,
			Kind:       protocol.WorkflowRunTerminalKindControl,
			EventID:    cancelEvent.EventID,
			OccurredAt: cancelEvent.CreatedAt,
		},
		UpdatedAt: cancelledAt,
	}
	cancelled, err := repository.UpdateRunControlStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusCancelled,
		"cancel wins",
		&cancelledAt,
		true,
		cancelExecution,
		cancelEvent,
		RunTransitionGuard{
			ExpectedRevision: advanced.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{advanced.Status},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	finishedAt := now.Add(4 * time.Second)
	lateNode, err := repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             "task-cancel-guard",
		Status:             protocol.WorkflowNodeRunStatusSucceeded,
		FinishedAt:         &finishedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "task-cancel-guard-late-success",
			RunID:     run.RunID,
			EventType: "node_task_succeeded",
			CreatedAt: finishedAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: running.Revision,
			AllowedStatuses: []protocol.WorkflowRunStatus{
				protocol.WorkflowRunStatusQueued,
				protocol.WorkflowRunStatusRunning,
				protocol.WorkflowRunStatusPaused,
			},
		},
	})
	if err != nil || lateNode != nil {
		t.Fatalf("late task update = node:%+v err:%v", lateNode, err)
	}

	after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != protocol.WorkflowRunStatusCancelled ||
		len(after.NodeRuns) != 1 ||
		after.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		after.Revision != cancelled.Revision ||
		after.LastEventSequence != cancelled.LastEventSequence ||
		len(after.Events) != len(cancelled.Events) ||
		after.Execution == nil ||
		after.Execution.Terminal == nil ||
		after.Execution.Terminal.EventID != cancelEvent.EventID {
		t.Fatalf("late task update changed cancelled truth: %+v", after)
	}
	for _, event := range after.Events {
		if event.EventID == "task-cancel-guard-late-success" {
			t.Fatalf("late task event was persisted: %+v", event)
		}
	}

	wrongOwnerNode, err := repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID:        "other-owner",
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             "task-cancel-guard",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		Guard: RunTransitionGuard{
			ExpectedRevision: cancelled.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{protocol.WorkflowRunStatusCancelled},
		},
	})
	if err != nil || wrongOwnerNode != nil {
		t.Fatalf("wrong-owner task update = node:%+v err:%v", wrongOwnerNode, err)
	}
}

func TestRepositoryTaskUpdateIsIdempotentAndFirstTerminalWins(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 18, 30, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "task-idempotency", "owner-task-idempotency", now, true)
	startedAt := now.Add(time.Second)
	startUpdate := NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             "task-idempotency",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		StartedAt:          &startedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "task-idempotency-started",
			RunID:     run.RunID,
			EventType: "node_task_running",
			CreatedAt: startedAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	}
	if _, err := repository.ApplyNodeRunTaskUpdate(ctx, startUpdate); err != nil {
		t.Fatal(err)
	}
	afterStart, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	startUpdate.Guard.ExpectedRevision = afterStart.Revision
	duplicate, err := repository.ApplyNodeRunTaskUpdate(ctx, startUpdate)
	if err != nil || duplicate != nil {
		t.Fatalf("duplicate running update = node:%+v err:%v", duplicate, err)
	}
	afterDuplicate, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterDuplicate.Revision != afterStart.Revision ||
		afterDuplicate.LastEventSequence != afterStart.LastEventSequence ||
		len(afterDuplicate.Events) != len(afterStart.Events) {
		t.Fatalf("duplicate running update changed run: %+v", afterDuplicate)
	}

	finishedAt := now.Add(2 * time.Second)
	successUpdate := NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             "task-idempotency",
		Status:             protocol.WorkflowNodeRunStatusSucceeded,
		FinishedAt:         &finishedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "task-idempotency-succeeded",
			RunID:     run.RunID,
			EventType: "node_task_succeeded",
			CreatedAt: finishedAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: afterStart.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{afterStart.Status},
		},
	}
	if _, err := repository.ApplyNodeRunTaskUpdate(ctx, successUpdate); err != nil {
		t.Fatal(err)
	}
	afterSuccess, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	successUpdate.Guard.ExpectedRevision = afterSuccess.Revision
	duplicate, err = repository.ApplyNodeRunTaskUpdate(ctx, successUpdate)
	if err != nil || duplicate != nil {
		t.Fatalf("duplicate terminal update = node:%+v err:%v", duplicate, err)
	}
	conflictingUpdate := successUpdate
	conflictingUpdate.Status = protocol.WorkflowNodeRunStatusFailed
	conflictingUpdate.Error = "late failure"
	conflictingUpdate.Event = protocol.WorkflowEvent{
		EventID:   "task-idempotency-late-failed",
		RunID:     run.RunID,
		EventType: "node_task_failed",
		CreatedAt: now.Add(3 * time.Second),
	}
	conflicting, err := repository.ApplyNodeRunTaskUpdate(ctx, conflictingUpdate)
	if err != nil || conflicting != nil {
		t.Fatalf("conflicting terminal update = node:%+v err:%v", conflicting, err)
	}
	afterTerminalReplay, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterTerminalReplay.NodeRuns) != 1 ||
		afterTerminalReplay.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		afterTerminalReplay.Revision != afterSuccess.Revision ||
		afterTerminalReplay.LastEventSequence != afterSuccess.LastEventSequence ||
		len(afterTerminalReplay.Events) != len(afterSuccess.Events) {
		t.Fatalf("terminal replay changed first result: %+v", afterTerminalReplay)
	}
}

func TestRepositoryTaskUpdateDoesNotRebindTerminalAttemptToRetry(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 4, 19, 0, 0, 0, time.UTC)
	run, firstAttempt := createRepositoryRunFixture(t, repository, "task-retry-isolation", "owner-task-retry", now, true)
	failedAt := now.Add(time.Second)
	failedRun, err := repository.UpdateNodeRunStatus(
		ctx,
		run.OwnerUserID,
		run.RunID,
		firstAttempt.NodeRunID,
		protocol.WorkflowNodeRunStatusFailed,
		"first attempt failed before task binding",
		&failedAt,
		&failedAt,
		protocol.WorkflowRunStatusRunning,
		nil,
		protocol.WorkflowEvent{
			EventID:   "task-retry-isolation-failed",
			RunID:     run.RunID,
			EventType: "node_failed",
			CreatedAt: failedAt,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	retryAttempt := protocol.WorkflowNodeRun{
		NodeRunID:    "task-retry-isolation-node-run-2",
		RunID:        run.RunID,
		NodeID:       firstAttempt.NodeID,
		NodeKey:      firstAttempt.NodeKey,
		Attempt:      2,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: firstAttempt.ExecutorType,
		CreatedAt:    now.Add(2 * time.Second),
		UpdatedAt:    now.Add(2 * time.Second),
	}
	withRetry, err := repository.CreateNodeRunRetry(
		ctx,
		run.OwnerUserID,
		retryAttempt,
		protocol.WorkflowEvent{
			EventID:   "task-retry-isolation-retry",
			RunID:     run.RunID,
			EventType: "node_retry_started",
			CreatedAt: retryAttempt.CreatedAt,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	lateStartedAt := now.Add(3 * time.Second)
	late, err := repository.ApplyNodeRunTaskUpdate(ctx, NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: firstAttempt.NodeRunID,
		TaskID:             "task-from-terminal-attempt",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		StartedAt:          &lateStartedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "task-retry-isolation-late-start",
			RunID:     run.RunID,
			EventType: "node_task_running",
			CreatedAt: lateStartedAt,
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: withRetry.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{withRetry.Status},
		},
	})
	if err != nil || late != nil {
		t.Fatalf("late old-attempt update = node:%+v err:%v failedRun:%+v", late, err, failedRun)
	}
	after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision != withRetry.Revision ||
		after.LastEventSequence != withRetry.LastEventSequence ||
		len(after.NodeRuns) != 2 {
		t.Fatalf("late old-attempt update changed run: %+v", after)
	}
	for _, candidate := range after.NodeRuns {
		if candidate.NodeRunID == retryAttempt.NodeRunID &&
			(candidate.Status != protocol.WorkflowNodeRunStatusPending || candidate.TaskID != "") {
			t.Fatalf("retry attempt was rebound by old task: %+v", candidate)
		}
	}
}

func TestRepositoryReplaceActiveNodeRunIsAtomicAndFenced(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 9, 0, 0, 0, time.UTC)
	run, previous := createRepositoryRunFixture(t, repository, "active-replacement", "replacement-owner", now, true)
	reason := "explicitly replace the disconnected active attempt"
	replacement := protocol.WorkflowNodeRun{
		NodeRunID:    "active-replacement-node-run-2",
		RunID:        run.RunID,
		NodeID:       previous.NodeID,
		NodeKey:      previous.NodeKey,
		Attempt:      previous.Attempt + 1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: previous.ExecutorType,
		ExecutorRef:  previous.ExecutorRef,
		SessionKey:   "room:group:replacement",
		Input: map[string]any{
			"replacement_request": map[string]any{
				"replaces_node_run_id": previous.NodeRunID,
			},
		},
		CreatedAt: now.Add(time.Minute),
		UpdatedAt: now.Add(time.Minute),
	}
	event := protocol.WorkflowEvent{
		EventID:   "active-replacement-queued",
		RunID:     run.RunID,
		NodeID:    previous.NodeID,
		EventType: "node_replacement_queued",
		Message:   "replacement queued",
		Payload: map[string]any{
			"node_run_id":          replacement.NodeRunID,
			"replaces_node_run_id": previous.NodeRunID,
			"attempt":              replacement.Attempt,
		},
		CreatedAt: replacement.CreatedAt,
	}
	replaced, err := repository.ReplaceActiveNodeRun(
		ctx,
		run.OwnerUserID,
		run.RunID,
		previous.NodeRunID,
		replacement,
		reason,
		event,
		RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if replaced == nil ||
		replaced.Revision != run.Revision+1 ||
		replaced.LastEventSequence != run.LastEventSequence+1 ||
		len(replaced.NodeRuns) != 2 {
		t.Fatalf("replaced run = %+v", replaced)
	}
	var cancelled protocol.WorkflowNodeRun
	var created protocol.WorkflowNodeRun
	for _, nodeRun := range replaced.NodeRuns {
		switch nodeRun.NodeRunID {
		case previous.NodeRunID:
			cancelled = nodeRun
		case replacement.NodeRunID:
			created = nodeRun
		}
	}
	if cancelled.NodeRunID == "" ||
		cancelled.Status != protocol.WorkflowNodeRunStatusCancelled ||
		cancelled.Error != reason ||
		cancelled.FinishedAt == nil ||
		!cancelled.FinishedAt.Equal(replacement.CreatedAt) {
		t.Fatalf("cancelled previous attempt = %+v", cancelled)
	}
	if created.NodeRunID == "" ||
		created.Attempt != previous.Attempt+1 ||
		created.Status != protocol.WorkflowNodeRunStatusPending ||
		created.NodeKey != previous.NodeKey {
		t.Fatalf("created replacement attempt = %+v", created)
	}
	replacementEvent, ok := workflowRepositoryEventByID(replaced.Events, event.EventID)
	if !ok ||
		replacementEvent.EventType != event.EventType ||
		replacementEvent.EventSequence != replaced.LastEventSequence ||
		replacementEvent.RunRevision != replaced.Revision {
		t.Fatalf("replacement event = %+v ok=%v run=%+v", replacementEvent, ok, replaced)
	}

	attemptThree := replacement
	attemptThree.NodeRunID = "active-replacement-node-run-3"
	attemptThree.Attempt = replacement.Attempt + 1
	attemptThree.CreatedAt = replacement.CreatedAt.Add(time.Minute)
	attemptThree.UpdatedAt = attemptThree.CreatedAt
	staleEvent := event
	staleEvent.EventID = "active-replacement-stale"
	staleEvent.Payload = map[string]any{"node_run_id": attemptThree.NodeRunID}
	if _, err = repository.ReplaceActiveNodeRun(
		ctx,
		run.OwnerUserID,
		run.RunID,
		replacement.NodeRunID,
		attemptThree,
		reason,
		staleEvent,
		RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	); !errors.Is(err, ErrRunTransitionConflict) {
		t.Fatalf("stale replacement error = %v, want %v", err, ErrRunTransitionConflict)
	}

	duplicateEvent := staleEvent
	duplicateEvent.EventID = "active-replacement-duplicate"
	if _, err = repository.ReplaceActiveNodeRun(
		ctx,
		run.OwnerUserID,
		run.RunID,
		previous.NodeRunID,
		attemptThree,
		reason,
		duplicateEvent,
		RunTransitionGuard{
			ExpectedRevision: replaced.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{replaced.Status},
		},
	); !errors.Is(err, ErrNodeDispatchStateConflict) {
		t.Fatalf("duplicate replacement error = %v, want %v", err, ErrNodeDispatchStateConflict)
	}

	afterRejected, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterRejected.Revision != replaced.Revision ||
		afterRejected.LastEventSequence != replaced.LastEventSequence ||
		len(afterRejected.NodeRuns) != 2 ||
		workflowRepositoryNodeAttemptExists(afterRejected.NodeRuns, previous.NodeKey, attemptThree.Attempt) {
		t.Fatalf("rejected replacements changed run = %+v", afterRejected)
	}
}

func TestRepositoryNodeDispatchClaimIsIdempotentAndHydratesLatestEpoch(t *testing.T) {
	repository := newTestRepository(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := time.Date(2026, 7, 27, 10, 0, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "dispatch-claim", "dispatch-owner", now, true)

	basePlan := NodeDispatchPlan{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		DispatchID:         "dispatch-claim-1",
		Kind:               protocol.WorkflowDispatchKindAgent,
		Epoch:              1,
		IdempotencyKey:     "workflow:dispatch-claim:epoch:1",
		RequestFingerprint: "sha256:dispatch-claim-request",
		Request: map[string]any{
			"content":          "canonical dispatch request",
			"target_agent_ids": []any{"agent-host"},
		},
		LeaseDuration: time.Minute,
		RoundID:       "dispatch-claim-round",
		UserMessageID: "dispatch-claim-message",
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	}
	type claimResult struct {
		result *NodeDispatchClaimResult
		err    error
	}
	results := make(chan claimResult, 2)
	for index, worker := range []string{"dispatch-worker-a", "dispatch-worker-b"} {
		plan := basePlan
		plan.LeaseOwner = worker
		plan.Event = protocol.WorkflowEvent{
			EventID:   fmt.Sprintf("dispatch-claim-event-%d", index),
			EventType: "node_dispatch_claimed",
			CreatedAt: now.Add(time.Duration(index) * time.Second),
		}
		go func() {
			result, err := repository.PlanAndClaimNodeDispatch(ctx, plan)
			results <- claimResult{result: result, err: err}
		}()
	}
	var acquired *NodeDispatchClaimResult
	var observed *NodeDispatchClaimResult
	for range 2 {
		item := <-results
		if item.err != nil {
			t.Fatal(item.err)
		}
		if item.result.Acquired {
			if acquired != nil {
				t.Fatalf("multiple dispatch claims acquired: first=%+v second=%+v", acquired, item.result)
			}
			acquired = item.result
		} else {
			observed = item.result
		}
	}
	if acquired == nil || observed == nil {
		t.Fatalf("claim results = acquired:%+v observed:%+v", acquired, observed)
	}
	if acquired.Dispatch.Status != protocol.WorkflowDispatchStatusClaimed ||
		acquired.Dispatch.FencingToken != 1 ||
		acquired.Dispatch.Attempt != 1 ||
		acquired.RunRevision != run.Revision+1 {
		t.Fatalf("acquired claim = %+v", acquired)
	}
	if observed.Dispatch.DispatchID != acquired.Dispatch.DispatchID ||
		observed.Dispatch.LeaseOwner != acquired.Dispatch.LeaseOwner ||
		observed.Dispatch.FencingToken != acquired.Dispatch.FencingToken ||
		observed.AlreadyAccepted {
		t.Fatalf("contending claim did not observe current lease: %+v", observed)
	}

	loaded, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Revision != acquired.RunRevision ||
		len(loaded.NodeRuns) != 1 ||
		loaded.NodeRuns[0].Dispatch == nil ||
		loaded.NodeRuns[0].Dispatch.DispatchID != acquired.Dispatch.DispatchID {
		t.Fatalf("hydrated dispatch run = %+v", loaded)
	}
	storedRequest, err := repository.GetNodeDispatchRequest(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		acquired.Dispatch.DispatchID,
	)
	if err != nil {
		t.Fatal(err)
	}
	if storedRequest["content"] != "canonical dispatch request" ||
		len(storedRequest["target_agent_ids"].([]any)) != 1 {
		t.Fatalf("stored dispatch request = %+v", storedRequest)
	}
	if _, err = repository.GetNodeDispatchRequest(
		ctx,
		"other-owner",
		run.RunID,
		nodeRun.NodeRunID,
		acquired.Dispatch.DispatchID,
	); !errors.Is(err, ErrNodeDispatchNotFound) {
		t.Fatalf("wrong-owner request error = %v, want %v", err, ErrNodeDispatchNotFound)
	}

	mismatch := basePlan
	mismatch.LeaseOwner = "dispatch-worker-c"
	mismatch.RequestFingerprint = "sha256:different-request"
	mismatch.Event = protocol.WorkflowEvent{EventID: "dispatch-claim-mismatch"}
	if _, err = repository.PlanAndClaimNodeDispatch(ctx, mismatch); !errors.Is(err, ErrNodeDispatchIdentityConflict) {
		t.Fatalf("identity mismatch error = %v, want %v", err, ErrNodeDispatchIdentityConflict)
	}

	secondEpoch := basePlan
	secondEpoch.DispatchID = "dispatch-claim-2"
	secondEpoch.Epoch = 2
	secondEpoch.LeaseOwner = "dispatch-worker-c"
	secondEpoch.Guard.ExpectedRevision = loaded.Revision
	secondEpoch.Event = protocol.WorkflowEvent{EventID: "dispatch-claim-epoch-2"}
	if _, err = repository.PlanAndClaimNodeDispatch(ctx, secondEpoch); !errors.Is(err, ErrNodeDispatchIdentityConflict) {
		t.Fatalf("reused idempotency key error = %v, want %v", err, ErrNodeDispatchIdentityConflict)
	}

	failed, err := repository.MarkNodeDispatchFailed(ctx, NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   acquired.Dispatch.DispatchID,
		LeaseOwner:   acquired.Dispatch.LeaseOwner,
		FencingToken: acquired.Dispatch.FencingToken,
		Error:        "definitive local send failure",
		Event:        protocol.WorkflowEvent{EventID: "dispatch-claim-failed"},
	})
	if err != nil {
		t.Fatal(err)
	}
	secondEpoch.IdempotencyKey = "workflow:dispatch-claim:epoch:2"
	secondEpoch.RequestFingerprint = "sha256:dispatch-claim-request-2"
	secondEpoch.Guard.ExpectedRevision = failed.RunRevision
	secondEpoch.Event = protocol.WorkflowEvent{EventID: "dispatch-claim-epoch-2-acquired"}
	secondClaim, err := repository.PlanAndClaimNodeDispatch(ctx, secondEpoch)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if !secondClaim.Acquired ||
		latest.NodeRuns[0].Dispatch == nil ||
		latest.NodeRuns[0].Dispatch.Epoch != 2 ||
		latest.NodeRuns[0].Dispatch.DispatchID != secondEpoch.DispatchID {
		t.Fatalf("latest dispatch epoch = claim:%+v run:%+v", secondClaim, latest)
	}
}

func TestRepositoryNodeDispatchExpiredLeaseFencesStaleAcceptanceAndReplaysAccepted(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 11, 0, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "dispatch-fence", "dispatch-owner", now, true)
	plan := NodeDispatchPlan{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		DispatchID:         "dispatch-fence-1",
		Kind:               protocol.WorkflowDispatchKindRoom,
		Epoch:              1,
		IdempotencyKey:     "workflow:dispatch-fence:epoch:1",
		RequestFingerprint: "sha256:dispatch-fence-request",
		LeaseOwner:         "dispatch-worker-1",
		LeaseDuration:      time.Minute,
		RoundID:            "dispatch-fence-round",
		UserMessageID:      "dispatch-fence-message",
		Event:              protocol.WorkflowEvent{EventID: "dispatch-fence-claimed-1"},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	}
	first, err := repository.PlanAndClaimNodeDispatch(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repository.db.ExecContext(
		ctx,
		"UPDATE workflow_dispatches SET lease_expires_at = ? WHERE dispatch_id = ?",
		time.Now().UTC().Add(-time.Minute),
		plan.DispatchID,
	); err != nil {
		t.Fatal(err)
	}

	plan.LeaseOwner = "dispatch-worker-2"
	plan.Guard.ExpectedRevision = first.RunRevision
	plan.Event = protocol.WorkflowEvent{EventID: "dispatch-fence-claimed-2"}
	reclaimed, err := repository.PlanAndClaimNodeDispatch(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if !reclaimed.Acquired ||
		reclaimed.Dispatch.FencingToken != 2 ||
		reclaimed.Dispatch.Attempt != 2 ||
		reclaimed.Dispatch.LeaseOwner != "dispatch-worker-2" {
		t.Fatalf("reclaimed dispatch = %+v", reclaimed)
	}

	staleAcceptance := NodeDispatchAcceptance{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   plan.DispatchID,
		LeaseOwner:   "dispatch-worker-1",
		FencingToken: first.Dispatch.FencingToken,
		ExternalID:   "task-stale",
		AcceptedAt:   now.Add(time.Minute),
		Event:        protocol.WorkflowEvent{EventID: "dispatch-fence-stale-accepted"},
	}
	if _, err = repository.MarkNodeDispatchAccepted(ctx, staleAcceptance); !errors.Is(err, ErrNodeDispatchFenceConflict) {
		t.Fatalf("stale fencing error = %v, want %v", err, ErrNodeDispatchFenceConflict)
	}
	staleAcceptance.OwnerUserID = "other-owner"
	staleAcceptance.LeaseOwner = reclaimed.Dispatch.LeaseOwner
	staleAcceptance.FencingToken = reclaimed.Dispatch.FencingToken
	if _, err = repository.MarkNodeDispatchAccepted(ctx, staleAcceptance); !errors.Is(err, ErrNodeDispatchNotFound) {
		t.Fatalf("wrong owner error = %v, want %v", err, ErrNodeDispatchNotFound)
	}

	acceptance := staleAcceptance
	acceptance.OwnerUserID = run.OwnerUserID
	acceptance.ExternalID = "task-accepted"
	acceptance.Receipt = map[string]any{"duplicate": false}
	acceptance.Event = protocol.WorkflowEvent{EventID: "dispatch-fence-accepted"}
	accepted, err := repository.MarkNodeDispatchAccepted(ctx, acceptance)
	if err != nil {
		t.Fatal(err)
	}
	if !accepted.Applied ||
		accepted.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		accepted.Dispatch.ExternalID != "task-accepted" ||
		accepted.Dispatch.Receipt["duplicate"] != false {
		t.Fatalf("accepted dispatch = %+v", accepted)
	}
	replayed, err := repository.MarkNodeDispatchAccepted(ctx, acceptance)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Applied ||
		replayed.RunRevision != accepted.RunRevision ||
		replayed.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("accepted replay = %+v, first = %+v", replayed, accepted)
	}

	plan.Guard.ExpectedRevision = first.RunRevision
	plan.Event = protocol.WorkflowEvent{EventID: "dispatch-fence-plan-after-accepted"}
	alreadyAccepted, err := repository.PlanAndClaimNodeDispatch(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if alreadyAccepted.Acquired ||
		!alreadyAccepted.AlreadyAccepted ||
		alreadyAccepted.RunRevision != accepted.RunRevision {
		t.Fatalf("plan replay after acceptance = %+v", alreadyAccepted)
	}
}

func TestRepositoryNodeDispatchGuardsOwnerRunNodeAndAmbiguousOutcome(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 12, 0, 0, 0, time.UTC)
	run, nodeRun := createRepositoryRunFixture(t, repository, "dispatch-guard", "dispatch-owner", now, true)
	plan := NodeDispatchPlan{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		DispatchID:         "dispatch-guard-1",
		Kind:               protocol.WorkflowDispatchKindAgent,
		Epoch:              1,
		IdempotencyKey:     "workflow:dispatch-guard:epoch:1",
		RequestFingerprint: "sha256:dispatch-guard-request",
		LeaseOwner:         "dispatch-worker",
		LeaseDuration:      time.Minute,
		Event:              protocol.WorkflowEvent{EventID: "dispatch-guard-claimed"},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	}
	wrongOwner := plan
	wrongOwner.OwnerUserID = "other-owner"
	wrongOwner.Event = protocol.WorkflowEvent{EventID: "dispatch-guard-wrong-owner"}
	if _, err := repository.PlanAndClaimNodeDispatch(ctx, wrongOwner); !errors.Is(err, ErrRunTransitionConflict) {
		t.Fatalf("wrong owner claim error = %v, want %v", err, ErrRunTransitionConflict)
	}
	staleRun := plan
	staleRun.Guard.ExpectedRevision = run.Revision + 10
	staleRun.Event = protocol.WorkflowEvent{EventID: "dispatch-guard-stale-run"}
	if _, err := repository.PlanAndClaimNodeDispatch(ctx, staleRun); !errors.Is(err, ErrRunTransitionConflict) {
		t.Fatalf("stale run claim error = %v, want %v", err, ErrRunTransitionConflict)
	}

	claimed, err := repository.PlanAndClaimNodeDispatch(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	ambiguous, err := repository.MarkNodeDispatchAmbiguous(ctx, NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   plan.DispatchID,
		LeaseOwner:   claimed.Dispatch.LeaseOwner,
		FencingToken: claimed.Dispatch.FencingToken,
		Error:        "sender lost acknowledgement",
		OccurredAt:   now.Add(time.Minute),
		Event:        protocol.WorkflowEvent{EventID: "dispatch-guard-ambiguous"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ambiguous.Applied ||
		ambiguous.Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous ||
		ambiguous.Dispatch.LastError != "sender lost acknowledgement" {
		t.Fatalf("ambiguous dispatch = %+v", ambiguous)
	}
	if retry, err := repository.PlanAndClaimNodeDispatch(ctx, plan); err != nil ||
		retry.Acquired ||
		retry.AlreadyAccepted ||
		retry.Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous {
		t.Fatalf("ambiguous plan replay = result:%+v err:%v", retry, err)
	}

	reconcilePlan := plan
	reconcilePlan.ReclaimAmbiguous = true
	reconcilePlan.LeaseOwner = "dispatch-reconciler"
	reconcilePlan.Guard.ExpectedRevision = ambiguous.RunRevision
	reconcilePlan.Event = protocol.WorkflowEvent{EventID: "dispatch-guard-reconcile-claimed"}
	reclaimed, err := repository.PlanAndClaimNodeDispatch(ctx, reconcilePlan)
	if err != nil {
		t.Fatal(err)
	}
	if !reclaimed.Acquired ||
		reclaimed.Dispatch.Status != protocol.WorkflowDispatchStatusClaimed ||
		reclaimed.Dispatch.LeaseOwner != reconcilePlan.LeaseOwner ||
		reclaimed.Dispatch.FencingToken != claimed.Dispatch.FencingToken+1 ||
		reclaimed.Dispatch.Attempt != claimed.Dispatch.Attempt+1 {
		t.Fatalf("ambiguous dispatch reclaim = %+v", reclaimed)
	}
	if _, err = repository.MarkNodeDispatchAccepted(ctx, NodeDispatchAcceptance{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   plan.DispatchID,
		LeaseOwner:   claimed.Dispatch.LeaseOwner,
		FencingToken: claimed.Dispatch.FencingToken,
		ExternalID:   "task-stale-late-accepted",
		AcceptedAt:   now.Add(2 * time.Minute),
		Event:        protocol.WorkflowEvent{EventID: "dispatch-guard-stale-late-accepted"},
	}); !errors.Is(err, ErrNodeDispatchFenceConflict) {
		t.Fatalf("stale ambiguous acceptance error = %v, want %v", err, ErrNodeDispatchFenceConflict)
	}

	lateAccepted, err := repository.MarkNodeDispatchAccepted(ctx, NodeDispatchAcceptance{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   plan.DispatchID,
		LeaseOwner:   reclaimed.Dispatch.LeaseOwner,
		FencingToken: reclaimed.Dispatch.FencingToken,
		ExternalID:   "task-late-accepted",
		AcceptedAt:   now.Add(2 * time.Minute),
		Event:        protocol.WorkflowEvent{EventID: "dispatch-guard-late-accepted"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !lateAccepted.Applied ||
		lateAccepted.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		lateAccepted.Dispatch.LastError != "" {
		t.Fatalf("late accepted dispatch = %+v", lateAccepted)
	}

	if _, err = repository.db.ExecContext(
		ctx,
		"UPDATE workflow_node_runs SET status = ? WHERE node_run_id = ?",
		protocol.WorkflowNodeRunStatusSucceeded,
		nodeRun.NodeRunID,
	); err != nil {
		t.Fatal(err)
	}
	terminalPlan := plan
	terminalPlan.DispatchID = "dispatch-guard-2"
	terminalPlan.Epoch = 2
	terminalPlan.IdempotencyKey = "workflow:dispatch-guard:epoch:2"
	terminalPlan.Guard.ExpectedRevision = lateAccepted.RunRevision
	terminalPlan.Event = protocol.WorkflowEvent{EventID: "dispatch-guard-terminal-node"}
	if _, err = repository.PlanAndClaimNodeDispatch(ctx, terminalPlan); !errors.Is(err, ErrNodeDispatchStateConflict) {
		t.Fatalf("terminal node claim error = %v, want %v", err, ErrNodeDispatchStateConflict)
	}
}

func TestRepositoryNodeDispatchLateOutcomesDoNotMutateTerminalRun(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 13, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		apply func(protocol.WorkflowRun, protocol.WorkflowNodeRun, protocol.WorkflowDispatch, protocol.WorkflowEvent) error
	}{
		{
			name: "accepted",
			apply: func(run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun, dispatch protocol.WorkflowDispatch, event protocol.WorkflowEvent) error {
				_, err := repository.MarkNodeDispatchAccepted(ctx, NodeDispatchAcceptance{
					OwnerUserID:  run.OwnerUserID,
					RunID:        run.RunID,
					NodeRunID:    nodeRun.NodeRunID,
					DispatchID:   dispatch.DispatchID,
					LeaseOwner:   dispatch.LeaseOwner,
					FencingToken: dispatch.FencingToken,
					ExternalID:   "late-task",
					Event:        event,
				})
				return err
			},
		},
		{
			name: "failed",
			apply: func(run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun, dispatch protocol.WorkflowDispatch, event protocol.WorkflowEvent) error {
				_, err := repository.MarkNodeDispatchFailed(ctx, NodeDispatchOutcome{
					OwnerUserID:  run.OwnerUserID,
					RunID:        run.RunID,
					NodeRunID:    nodeRun.NodeRunID,
					DispatchID:   dispatch.DispatchID,
					LeaseOwner:   dispatch.LeaseOwner,
					FencingToken: dispatch.FencingToken,
					Error:        "late failure",
					Event:        event,
				})
				return err
			},
		},
		{
			name: "ambiguous",
			apply: func(run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun, dispatch protocol.WorkflowDispatch, event protocol.WorkflowEvent) error {
				_, err := repository.MarkNodeDispatchAmbiguous(ctx, NodeDispatchOutcome{
					OwnerUserID:  run.OwnerUserID,
					RunID:        run.RunID,
					NodeRunID:    nodeRun.NodeRunID,
					DispatchID:   dispatch.DispatchID,
					LeaseOwner:   dispatch.LeaseOwner,
					FencingToken: dispatch.FencingToken,
					Error:        "late ambiguity",
					Event:        event,
				})
				return err
			},
		},
	}
	for index, testCase := range cases {
		prefix := "dispatch-terminal-" + testCase.name
		run, nodeRun := createRepositoryRunFixture(
			t,
			repository,
			prefix,
			"dispatch-terminal-owner",
			now.Add(time.Duration(index)*time.Minute),
			true,
		)
		claim, err := repository.PlanAndClaimNodeDispatch(ctx, NodeDispatchPlan{
			OwnerUserID:        run.OwnerUserID,
			RunID:              run.RunID,
			NodeRunID:          nodeRun.NodeRunID,
			DispatchID:         prefix + "-dispatch",
			Kind:               protocol.WorkflowDispatchKindAgent,
			Epoch:              1,
			IdempotencyKey:     prefix + "-idempotency",
			RequestFingerprint: prefix + "-fingerprint",
			LeaseOwner:         prefix + "-worker",
			LeaseDuration:      time.Minute,
			Event:              protocol.WorkflowEvent{EventID: prefix + "-claimed"},
			Guard: RunTransitionGuard{
				ExpectedRevision: run.Revision,
				AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		cancelledAt := now.Add(time.Duration(index+1) * time.Minute)
		cancelled, err := repository.UpdateRunControlStatus(
			ctx,
			run.OwnerUserID,
			run.RunID,
			protocol.WorkflowRunStatusCancelled,
			"user cancelled before external acknowledgement",
			&cancelledAt,
			true,
			protocol.WorkflowEvent{
				EventID:   prefix + "-cancelled",
				EventType: "run_cancelled",
				CreatedAt: cancelledAt,
			},
		)
		if err != nil {
			t.Fatal(err)
		}
		err = testCase.apply(
			*cancelled,
			nodeRun,
			claim.Dispatch,
			protocol.WorkflowEvent{EventID: prefix + "-late-" + testCase.name},
		)
		if !errors.Is(err, ErrRunTransitionConflict) {
			t.Fatalf("%s late outcome error = %v, want %v", testCase.name, err, ErrRunTransitionConflict)
		}
		after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if after.Status != protocol.WorkflowRunStatusCancelled ||
			after.Revision != cancelled.Revision ||
			after.LastEventSequence != cancelled.LastEventSequence ||
			len(after.Events) != len(cancelled.Events) ||
			len(after.NodeRuns) != 1 ||
			after.NodeRuns[0].Dispatch == nil ||
			after.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
			after.NodeRuns[0].Dispatch.SettledAt == nil ||
			after.NodeRuns[0].Dispatch.FencingToken != claim.Dispatch.FencingToken {
			t.Fatalf("%s late outcome changed terminal truth: before=%+v after=%+v", testCase.name, cancelled, after)
		}
	}
}

func createRepositoryRunFixture(
	t *testing.T,
	repository *Repository,
	prefix string,
	ownerUserID string,
	now time.Time,
	withNode bool,
) (*protocol.WorkflowRun, protocol.WorkflowNodeRun) {
	t.Helper()
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID:     prefix + "-workflow",
		OwnerUserID:    ownerUserID,
		Scope:          "user",
		Name:           prefix,
		Title:          prefix,
		CommandEnabled: false,
		Status:         protocol.WorkflowDefinitionStatusActive,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	var nodeRun protocol.WorkflowNodeRun
	if withNode {
		node := protocol.WorkflowNode{
			NodeID:       prefix + "-node",
			WorkflowID:   definition.WorkflowID,
			NodeKey:      "initial",
			Title:        "Initial",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
		definition.Nodes = []protocol.WorkflowNode{node}
		nodeRun = protocol.WorkflowNodeRun{
			NodeRunID:    prefix + "-node-run",
			RunID:        prefix + "-run",
			NodeID:       node.NodeID,
			NodeKey:      node.NodeKey,
			Attempt:      1,
			Status:       protocol.WorkflowNodeRunStatusPending,
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
	}
	if _, err := repository.CreateDefinition(ctx, definition); err != nil {
		t.Fatal(err)
	}
	run := protocol.WorkflowRun{
		RunID:       prefix + "-run",
		WorkflowID:  definition.WorkflowID,
		OwnerUserID: ownerUserID,
		Status:      protocol.WorkflowRunStatusQueued,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	nodeRuns := []protocol.WorkflowNodeRun(nil)
	if withNode {
		nodeRuns = []protocol.WorkflowNodeRun{nodeRun}
	}
	created, err := repository.CreateRun(ctx, run, protocol.WorkflowEvent{
		EventID:   prefix + "-created",
		RunID:     run.RunID,
		EventType: "run_created",
		CreatedAt: now,
	}, nodeRuns)
	if err != nil {
		t.Fatal(err)
	}
	return created, nodeRun
}

func newTestRepository(t *testing.T) *Repository {
	t.Helper()
	db, err := sql.Open("sqlite", "file:workflow-repository-test?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00051_workflows.sql")
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00052_workflow_node_runs.sql")
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00053_workflow_run_execution_snapshot.sql")
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00054_workflow_resumable_created_cursor.sql")
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00055_workflow_dispatches.sql")
	return NewRepository(config.Config{DatabaseDriver: "sqlite"}, db)
}

func workflowRepositoryEventByID(events []protocol.WorkflowEvent, eventID string) (protocol.WorkflowEvent, bool) {
	for _, event := range events {
		if event.EventID == eventID {
			return event, true
		}
	}
	return protocol.WorkflowEvent{}, false
}

func workflowRepositoryNodeAttemptExists(nodeRuns []protocol.WorkflowNodeRun, nodeKey string, attempt int) bool {
	for _, nodeRun := range nodeRuns {
		if nodeRun.NodeKey == nodeKey && nodeRun.Attempt == attempt {
			return true
		}
	}
	return false
}

func workflowDefinitionListHasNodeCount(items []protocol.WorkflowDefinition, workflowID string, count int) bool {
	for _, item := range items {
		if item.WorkflowID == workflowID && len(item.Nodes) == count {
			return true
		}
	}
	return false
}

func applyWorkflowMigrationFile(t *testing.T, db *sql.DB, path string) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	upSQL := strings.Split(string(body), "-- +goose Down")[0]
	upSQL = strings.ReplaceAll(upSQL, "-- +goose Up", "")
	for _, statement := range strings.Split(upSQL, ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("exec migration %s statement %q: %v", path, statement, err)
		}
	}
}
