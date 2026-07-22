package workflow

import (
	"context"
	"database/sql"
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

func newTestRepository(t *testing.T) *Repository {
	t.Helper()
	db, err := sql.Open("sqlite", "file:workflow-repository-test?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00050_workflows.sql")
	applyWorkflowMigrationFile(t, db, "../../../db/migrations/sqlite/00051_workflow_node_runs.sql")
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
