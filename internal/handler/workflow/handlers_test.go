package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nexus-research-lab/nexus/internal/handler/handlertest"
	handlershared "github.com/nexus-research-lab/nexus/internal/handler/shared"
	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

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
}

func workflowOwnerContext(ownerUserID string) context.Context {
	return authctx.WithPrincipal(context.Background(), &authctx.Principal{
		UserID:     ownerUserID,
		Username:   ownerUserID,
		Role:       authctx.RoleOwner,
		AuthMethod: authctx.AuthMethodPassword,
	})
}
