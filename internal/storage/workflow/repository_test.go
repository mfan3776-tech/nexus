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
		RunID:      "run-1",
		TaskID:     "task-1",
		SessionKey: "room:group:conversation-1",
		Status:     protocol.WorkflowNodeRunStatusRunning,
		Output:     map[string]any{"description": "Discover evidence"},
		StartedAt:  &startedAt,
		Event: protocol.WorkflowEvent{
			EventID:   "event-2",
			RunID:     "run-1",
			EventType: "node_task_running",
			Message:   "running",
			CreatedAt: startedAt,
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
		RunID:              run.RunID,
		TaskID:             "task-eventless",
		Status:             protocol.WorkflowNodeRunStatusRunning,
		StartedAt:          &startedAt,
		PreferredNodeRunID: nodeRun.NodeRunID,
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
	return NewRepository(config.Config{DatabaseDriver: "sqlite"}, db)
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
