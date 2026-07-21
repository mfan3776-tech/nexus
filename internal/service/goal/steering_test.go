package goal

import (
	"context"
	"strings"
	"testing"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestServiceQueuesObjectiveUpdateSteering(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	dispatcher := &fakeGuidanceDispatcher{}
	service.SetGuidanceDispatcher(dispatcher)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Original",
	})
	if err != nil {
		t.Fatal(err)
	}
	updatedObjective := "Updated <goal>"
	if _, err := service.Update(ctx, created.ID, protocol.UpdateGoalRequest{Objective: &updatedObjective}); err != nil {
		t.Fatal(err)
	}
	if len(dispatcher.items) != 1 {
		t.Fatalf("guidance = %#v, want one objective update steering item", dispatcher.items)
	}
	item := dispatcher.items[0]
	if item.sessionKey != created.SessionKey ||
		item.contextName != "goal" ||
		!strings.Contains(item.content, "active thread goal objective") ||
		!strings.Contains(item.content, "existing, tracked Goal") ||
		!strings.Contains(item.content, "Updated &lt;goal&gt;") ||
		strings.Contains(item.content, "Nexus Goal") {
		t.Fatalf("guidance item = %#v, want escaped objective update steering", item)
	}
}

func TestServiceUpdateSameObjectiveDoesNotQueueObjectiveSteering(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	dispatcher := &fakeGuidanceDispatcher{}
	service.SetGuidanceDispatcher(dispatcher)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Same objective",
	})
	if err != nil {
		t.Fatal(err)
	}
	sameObjective := "Same objective"
	updated, err := service.Update(ctx, created.ID, protocol.UpdateGoalRequest{Objective: &sameObjective})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Version != created.Version {
		t.Fatalf("updated version = %d, want unchanged %d", updated.Version, created.Version)
	}
	if len(dispatcher.items) != 0 {
		t.Fatalf("guidance = %#v, want no objective update steering", dispatcher.items)
	}
	if len(repo.events) != 1 {
		t.Fatalf("events = %#v, want no update event for unchanged objective", repo.events)
	}
}

func TestServiceQueuesBudgetLimitSteering(t *testing.T) {
	repo := newMemoryRepository()
	budget := int64(10)
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	dispatcher := &fakeGuidanceDispatcher{}
	service.SetGuidanceDispatcher(dispatcher)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey:  "agent:nexus:ws:dm:chat",
		Objective:   "Budget <work>",
		TokenBudget: &budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.RecordUsageForSession(ctx, created.SessionKey, protocol.GoalUsage{TotalTokens: 10}, "round-1"); err != nil {
		t.Fatal(err)
	}
	if len(dispatcher.items) != 1 {
		t.Fatalf("guidance = %#v, want one budget limit steering item", dispatcher.items)
	}
	if item := dispatcher.items[0]; item.sessionKey != created.SessionKey ||
		item.contextName != "goal" ||
		!strings.Contains(item.content, "active thread goal") ||
		!strings.Contains(item.content, "existing, tracked Goal") ||
		!strings.Contains(item.content, "reached its token budget") ||
		!strings.Contains(item.content, "<objective>") ||
		!strings.Contains(item.content, "</objective>") ||
		!strings.Contains(item.content, "budget_limited") ||
		!strings.Contains(item.content, "Budget &lt;work&gt;") ||
		strings.Contains(item.content, "<untrusted_objective>") ||
		strings.Contains(item.content, "Budget <work>") ||
		strings.Contains(item.content, "Nexus Goal") {
		t.Fatalf("guidance item = %#v, want budget limit steering", item)
	}
}

func TestServiceQueuesWorkflowRecoverySteering(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	dispatcher := &fakeGuidanceDispatcher{}
	service.SetGuidanceDispatcher(dispatcher)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "room:group:workflow-steering",
		Objective:  "Recover workflow before completion",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.RecordWorkflowEvent(ctx, protocol.WorkflowChangeEvent{
		Action:              "node_task_failed",
		WorkflowID:          "wf-1",
		RunID:               "run-1",
		CommandName:         "deep-research",
		NodeRunID:           "node-run-latest",
		NodeKey:             "verify",
		Attempt:             2,
		Phase:               "Verification",
		AgentType:           "code-modernization:legacy-analyst",
		GoalID:              created.ID,
		Status:              protocol.WorkflowRunStatusRunning,
		NodeStatus:          protocol.WorkflowNodeRunStatusFailed,
		LatestPhase:         "Verify",
		RecoveryState:       "retryable_node",
		RecoveryNextAction:  "retry_workflow_node",
		RecoveryCanRetry:    true,
		RecoveryCanPause:    true,
		RecoveryCanCancel:   true,
		RetryableNodeRunIDs: []string{"node-run-verify"},
		NodeCount:           4,
		ActiveNodeCount:     1,
		CompletedNodeCount:  3,
		FailedNodeCount:     1,
		RetryableNodeCount:  1,
	}); err != nil {
		t.Fatal(err)
	}

	if len(dispatcher.items) != 1 {
		t.Fatalf("guidance = %#v, want one workflow recovery steering item", dispatcher.items)
	}
	item := dispatcher.items[0]
	if item.sessionKey != created.SessionKey ||
		item.contextName != "goal" ||
		item.objectiveRevision != created.ObjectiveRevision() ||
		!strings.HasPrefix(item.roundID, "goal_event_") ||
		!strings.Contains(item.content, "Workflow recovery context:") ||
		!strings.Contains(item.content, "not as a new user request") ||
		!strings.Contains(item.content, "Workflow /deep-research run-1 (wf-1)") ||
		!strings.Contains(item.content, "phase Verify") ||
		!strings.Contains(item.content, "dispatch_phase Verification") ||
		!strings.Contains(item.content, "agent_type code-modernization:legacy-analyst") ||
		!strings.Contains(item.content, "recovery retryable_node") ||
		!strings.Contains(item.content, "next retry_workflow_node") ||
		!strings.Contains(item.content, "node verify attempt 2") ||
		!strings.Contains(item.content, "capabilities retry,pause,cancel") ||
		!strings.Contains(item.content, "inspect_tool mcp__nexus_workflow__get_workflow_run args {\"run_id\":\"run-1\"}") ||
		!strings.Contains(item.content, "next_tool mcp__nexus_workflow__retry_workflow_node args") ||
		!strings.Contains(item.content, "\"node_run_id\":\"node-run-verify\"") ||
		!strings.Contains(item.content, "\"reason\":\"Goal workflow recovery: retry retryable node\"") {
		t.Fatalf("guidance item = %#v, want workflow recovery steering", item)
	}
}

func TestServiceSkipsNonActionableWorkflowRecoverySteering(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	dispatcher := &fakeGuidanceDispatcher{}
	service.SetGuidanceDispatcher(dispatcher)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "room:group:workflow-waiting",
		Objective:  "Wait for workflow node",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.RecordWorkflowEvent(ctx, protocol.WorkflowChangeEvent{
		Action:             "node_task_running",
		WorkflowID:         "wf-1",
		RunID:              "run-1",
		CommandName:        "deep-research",
		NodeRunID:          "node-run-discover",
		NodeKey:            "discover",
		GoalID:             created.ID,
		Status:             protocol.WorkflowRunStatusRunning,
		NodeStatus:         protocol.WorkflowNodeRunStatusRunning,
		LatestPhase:        "Discover",
		RecoveryState:      "waiting_for_node",
		RecoveryNextAction: "wait_for_active_nodes",
		NodeCount:          2,
		ActiveNodeCount:    1,
		CompletedNodeCount: 1,
	}); err != nil {
		t.Fatal(err)
	}

	if len(dispatcher.items) != 0 {
		t.Fatalf("guidance = %#v, want no steering for ordinary waiting workflow event", dispatcher.items)
	}
}
