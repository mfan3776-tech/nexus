package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/nexus-research-lab/nexus/internal/handler/handlertest"
	handlershared "github.com/nexus-research-lab/nexus/internal/handler/shared"
	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

func TestWriteWorkflowErrorMapsConcurrentRunChangeToConflict(t *testing.T) {
	handler := New(handlershared.NewAPI(nil), nil)
	recorder := httptest.NewRecorder()

	handler.writeWorkflowError(
		recorder,
		errors.Join(workflowsvc.ErrRunConflict, workflowstore.ErrRunTransitionConflict),
	)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("workflow conflict HTTP status = %d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestHandleListRunEventsReturnsStableCursorPageAndValidatesQuery(t *testing.T) {
	cfg := handlertest.NewConfig(t)
	handlertest.MigrateSQLite(t, cfg.DatabaseURL)
	db := handlertest.OpenSQLite(t, cfg.DatabaseURL)
	defer func() { _ = db.Close() }()

	repo := workflowstore.NewRepository(cfg, db)
	service := workflowsvc.NewService(repo)
	handler := New(handlershared.NewAPI(nil), service)
	ctx := workflowOwnerContext("owner-events")
	now := time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC)
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-events",
		Name:        "event-api-flow",
		Title:       "Event API flow",
		Script:      "return true",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(ctx, protocol.WorkflowRun{
		RunID:       "run-event-api",
		WorkflowID:  definition.WorkflowID,
		OwnerUserID: "owner-events",
		Status:      protocol.WorkflowRunStatusRunning,
		CreatedAt:   now,
		UpdatedAt:   now,
	}, protocol.WorkflowEvent{
		EventID:   "event-api-1",
		EventType: "run_created",
		CreatedAt: now,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.UpdateRunStatus(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusRunning,
		"",
		"",
		nil,
		nil,
		protocol.WorkflowEvent{
			EventID:   "event-api-2",
			EventType: "script_yielded",
			CreatedAt: now.Add(time.Second),
		},
	); err != nil {
		t.Fatal(err)
	}

	request := workflowRunRequest(
		httptest.NewRequest(http.MethodGet, "/nexus/v1/workflow-runs/run-event-api/events?after_sequence=0&limit=1", nil).WithContext(ctx),
		run.RunID,
	)
	recorder := httptest.NewRecorder()
	handler.HandleListRunEvents(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("event cursor HTTP status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Success bool                       `json:"success"`
		Data    protocol.WorkflowEventPage `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Success ||
		payload.Data.RunID != run.RunID ||
		payload.Data.NextAfterSequence != 1 ||
		!payload.Data.HasMore ||
		len(payload.Data.Events) != 1 {
		t.Fatalf("event cursor HTTP payload = %+v", payload)
	}

	for _, rawQuery := range []string{
		"after_sequence=-1",
		"after_sequence=nope",
		"limit=0",
		"limit=501",
	} {
		request = workflowRunRequest(
			httptest.NewRequest(http.MethodGet, "/nexus/v1/workflow-runs/run-event-api/events?"+rawQuery, nil).WithContext(ctx),
			run.RunID,
		)
		recorder = httptest.NewRecorder()
		handler.HandleListRunEvents(recorder, request)
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("invalid query %q status = %d body=%s", rawQuery, recorder.Code, recorder.Body.String())
		}
	}

	request = workflowRunRequest(
		httptest.NewRequest(http.MethodGet, "/nexus/v1/workflow-runs/run-event-api/events", nil).WithContext(workflowOwnerContext("owner-other")),
		run.RunID,
	)
	recorder = httptest.NewRecorder()
	handler.HandleListRunEvents(recorder, request)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("wrong-owner event cursor status = %d body=%s", recorder.Code, recorder.Body.String())
	}
}

func TestHandleRecommendWorkflowsScopesOwnerAndReturnsProjection(t *testing.T) {
	cfg := handlertest.NewConfig(t)
	handlertest.MigrateSQLite(t, cfg.DatabaseURL)
	db := handlertest.OpenSQLite(t, cfg.DatabaseURL)
	defer func() { _ = db.Close() }()

	service := workflowsvc.NewService(workflowstore.NewRepository(cfg, db))
	handler := New(handlershared.NewAPI(nil), service)
	ctx := workflowOwnerContext("owner-a")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-a",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "release-orchestrator",
		Title:       "Release Orchestrator",
		Description: "Coordinate release verification.",
		Script:      "return await agent('verify release')",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-a",
		Metadata: map[string]any{
			"when_to_use":  "Use for long-running release verification with retry.",
			"capabilities": []string{"agent", "retry", "room"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	body := []byte(`{
  "room_id": "room-1",
  "conversation_id": "conversation-1",
  "session_key": "room:conversation-1",
  "goal_id": "goal-1",
  "task": "Run long-running release verification with retry",
  "capabilities": ["agent", "retry"],
  "limit": 5
}`)
	request := httptest.NewRequest(http.MethodPost, "/nexus/v1/workflow-recommendations", bytes.NewReader(body)).WithContext(ctx)
	recorder := httptest.NewRecorder()

	handler.HandleRecommendWorkflows(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("recommend HTTP status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Success bool                                `json:"success"`
		Data    protocol.WorkflowRecommendationList `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("recommend response JSON = %v", err)
	}
	if !payload.Success ||
		payload.Data.Scope.RoomID != "room-1" ||
		payload.Data.Scope.GoalID != "goal-1" ||
		len(payload.Data.Items) != 1 ||
		payload.Data.Items[0].Name != "release-orchestrator" ||
		payload.Data.Items[0].WorkflowID != definition.WorkflowID {
		t.Fatalf("recommend response = %+v", payload)
	}
	if payload.Data.CurrentGoalRunPreflight == nil ||
		payload.Data.CurrentGoalRunPreflight.GoalScope != "current_goal" {
		t.Fatalf("recommend preflight = %+v", payload.Data.CurrentGoalRunPreflight)
	}
	if payload.Data.RunPreflight == nil ||
		payload.Data.RunPreflight.GoalScope != "current_goal" {
		t.Fatalf("recommend scoped preflight = %+v", payload.Data.RunPreflight)
	}
}

func TestHandleRecommendWorkflowsPreflightsUnboundRunsWithoutGoal(t *testing.T) {
	cfg := handlertest.NewConfig(t)
	handlertest.MigrateSQLite(t, cfg.DatabaseURL)
	db := handlertest.OpenSQLite(t, cfg.DatabaseURL)
	defer func() { _ = db.Close() }()

	repo := workflowstore.NewRepository(cfg, db)
	service := workflowsvc.NewService(repo)
	handler := New(handlershared.NewAPI(nil), service)
	ctx := workflowOwnerContext("owner-a")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-a",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "release-orchestrator",
		Title:       "Release Orchestrator",
		Description: "Coordinate release verification.",
		Script:      "return await agent('verify release')",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-a",
		Metadata: map[string]any{
			"when_to_use":  "Use for long-running release verification with retry.",
			"capabilities": []string{"agent", "retry", "room"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 22, 8, 0, 0, 0, time.UTC)
	if _, err := repo.CreateRun(ctx,
		protocol.WorkflowRun{
			RunID:          "run-release-unbound",
			WorkflowID:     definition.WorkflowID,
			OwnerUserID:    "owner-a",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			SessionKey:     "room:conversation-1",
			Status:         protocol.WorkflowRunStatusFailed,
			Input: map[string]any{
				"command_name": "release-orchestrator",
				"trigger":      "workflow_tool",
			},
			CreatedAt: now,
			UpdatedAt: now,
		},
		protocol.WorkflowEvent{
			EventID:   "event-release-unbound",
			RunID:     "run-release-unbound",
			EventType: "script_yielded",
			Payload:   map[string]any{"latest_phase": "Verify"},
			CreatedAt: now,
		},
		[]protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-release-failed",
				RunID:        "run-release-unbound",
				NodeKey:      "verify",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Error:        "missing evidence",
				CreatedAt:    now,
				UpdatedAt:    now,
			},
		},
	); err != nil {
		t.Fatal(err)
	}

	body := []byte(`{
  "room_id": "room-1",
  "conversation_id": "conversation-1",
  "session_key": "room:conversation-1",
  "task": "Resume long-running release verification with retry",
  "capabilities": ["agent", "retry"],
  "limit": 5
}`)
	request := httptest.NewRequest(http.MethodPost, "/nexus/v1/workflow-recommendations", bytes.NewReader(body)).WithContext(ctx)
	recorder := httptest.NewRecorder()

	handler.HandleRecommendWorkflows(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("recommend HTTP status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Success bool                                `json:"success"`
		Data    protocol.WorkflowRecommendationList `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("recommend response JSON = %v", err)
	}
	if !payload.Success ||
		payload.Data.RunPreflight == nil ||
		payload.Data.RunPreflight.GoalScope != "unbound" ||
		payload.Data.RunPreflight.Count != 1 ||
		payload.Data.RunPreflight.Items[0].RunID != "run-release-unbound" {
		t.Fatalf("recommend unbound preflight = %+v", payload)
	}
	if payload.Data.CurrentGoalRunPreflight != nil {
		t.Fatalf("unbound recommend must not include current Goal preflight: %+v", payload.Data.CurrentGoalRunPreflight)
	}
	if len(payload.Data.Items) != 1 {
		t.Fatalf("recommend items = %+v", payload.Data.Items)
	}
	first := payload.Data.Items[0]
	if first.ExistingRunGoalScope != "unbound" ||
		len(first.ExistingRuns) != 1 ||
		first.ExistingRuns[0].RunID != "run-release-unbound" ||
		len(first.CurrentGoalRuns) != 0 {
		t.Fatalf("recommend unbound existing run projection = %+v", first)
	}
	if len(first.SuggestedNextTools) != 4 ||
		first.SuggestedNextTools[1].Name != "list_workflow_runs" ||
		first.SuggestedNextTools[1].Args["goal_scope"] != "unbound" ||
		first.SuggestedNextTools[2].Name != "get_workflow_run" ||
		first.SuggestedNextTools[2].Args["goal_scope"] != "unbound" {
		t.Fatalf("recommend unbound next tools = %+v", first.SuggestedNextTools)
	}
}

func workflowOwnerContext(ownerUserID string) context.Context {
	return authctx.WithPrincipal(context.Background(), &authctx.Principal{
		UserID:     ownerUserID,
		Username:   ownerUserID,
		Role:       authctx.RoleOwner,
		AuthMethod: authctx.AuthMethodPassword,
	})
}

func workflowRunRequest(request *http.Request, runID string) *http.Request {
	routeContext := chi.NewRouteContext()
	routeContext.URLParams.Add("run_id", runID)
	return request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, routeContext))
}
