package goal

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

type fakeRoomGoalCompletionReadiness struct {
	blocker   string
	err       error
	goalID    string
	agentID   string
	roundID   string
	callCount int
}

func (f *fakeRoomGoalCompletionReadiness) RoomGoalCompletionBlocker(
	_ context.Context,
	item protocol.Goal,
	agentID string,
	roundID string,
) (string, error) {
	f.callCount++
	f.goalID = item.ID
	f.agentID = agentID
	f.roundID = roundID
	return f.blocker, f.err
}

func TestServiceCreateAndCurrentGoal(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()

	created, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Ship goal mode",
		CreatedBy:  "user",
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.ID != "goal_1" || created.Status != protocol.GoalStatusActive {
		t.Fatalf("created = %#v, want active goal_1", created)
	}
	if created.TokenBudget != nil {
		t.Fatalf("TokenBudget = %#v, want nil when omitted", created.TokenBudget)
	}

	current, err := service.Current(context.Background(), "agent:nexus:ws:dm:chat")
	if err != nil {
		t.Fatal(err)
	}
	if current.ID != created.ID {
		t.Fatalf("Current ID = %q, want %q", current.ID, created.ID)
	}
	if _, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Second",
	}); !errors.Is(err, ErrGoalConflict) {
		t.Fatalf("duplicate create error = %v, want ErrGoalConflict", err)
	}
}

func TestServiceCreateReplacesCurrentGoalWhenExplicitlyRequested(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()
	budget := int64(100)

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey:  "agent:nexus:ws:dm:replace-current",
		Objective:   "Original objective",
		TokenBudget: &budget,
		Metadata: map[string]any{
			"old_scope": "discard-me",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	used, err := service.RecordUsageForGoal(ctx, created.ID, protocol.GoalUsage{TotalTokens: 12}, "round-usage")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.RecordContinuationProgress(ctx, created.ID, "round-progress", false); err != nil {
		t.Fatal(err)
	}
	if _, err = service.Pause(ctx, created.ID); err != nil {
		t.Fatal(err)
	}

	replaced, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey:      created.SessionKey,
		Objective:       "Replacement objective",
		ReplaceExisting: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if replaced.ID != created.ID || replaced.Objective != "Replacement objective" || replaced.Status != protocol.GoalStatusActive {
		t.Fatalf("replaced = %#v, want same active Goal with replacement objective", replaced)
	}
	if replaced.Usage != used.Usage {
		t.Fatalf("usage = %#v, want preserved %#v", replaced.Usage, used.Usage)
	}
	if replaced.TokenBudget != nil {
		t.Fatalf("TokenBudget = %#v, want replacement request to clear omitted budget", replaced.TokenBudget)
	}
	if replaced.ContinuationCount != 0 || replaced.EmptyProgressCount != 0 {
		t.Fatalf("continuation counters = %d/%d, want reset", replaced.ContinuationCount, replaced.EmptyProgressCount)
	}
	if _, ok := replaced.Metadata["old_scope"]; ok {
		t.Fatalf("metadata = %#v, want replacement metadata to discard old scope", replaced.Metadata)
	}
	if len(repo.goals) != 1 {
		t.Fatalf("goal count = %d, want one replaced Goal", len(repo.goals))
	}
}

func TestServiceCreateGoalEventSourceFollowsCreator(t *testing.T) {
	for _, tc := range []struct {
		name      string
		createdBy string
		roundID   string
		want      protocol.GoalUpdateSource
	}{
		{name: "user default", createdBy: "", want: protocol.GoalUpdateSourceUser},
		{name: "model tool", createdBy: "model", roundID: "round-model", want: protocol.GoalUpdateSourceModel},
		{name: "app server", createdBy: "app_server", want: protocol.GoalUpdateSourceExternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newMemoryRepository()
			service := NewService(config.Config{GoalEnabled: true}, repo)
			service.nowFn = fixedClock()
			service.idFactory = sequentialID()

			if _, err := service.Create(context.Background(), protocol.CreateGoalRequest{
				SessionKey: "agent:nexus:ws:dm:" + strings.ReplaceAll(tc.name, " ", "-"),
				Objective:  "Ship goal mode",
				CreatedBy:  tc.createdBy,
				RoundID:    tc.roundID,
			}); err != nil {
				t.Fatal(err)
			}
			if len(repo.events) != 1 || repo.events[0].Source != tc.want {
				t.Fatalf("events = %#v, want source %q", repo.events, tc.want)
			}
			if repo.events[0].RoundID != tc.roundID {
				t.Fatalf("event round_id = %q, want %q", repo.events[0].RoundID, tc.roundID)
			}
		})
	}
}

func TestServiceCreateFillsEmptyPreviewFromGoal(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	preview := &fakePreviewFiller{}
	service.SetPreviewFiller(preview)

	created, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Ship goal mode",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.items) != 1 || preview.items[0].sessionKey != created.SessionKey || preview.items[0].title != created.Objective {
		t.Fatalf("preview items = %#v, want created goal objective", preview.items)
	}
	if len(preview.titleSchedules) != 1 || preview.titleSchedules[0].fallbackTitle != created.Objective {
		t.Fatalf("title schedules = %#v, want goal title generation", preview.titleSchedules)
	}
}

func TestServiceCreateUsesLoopTitleAsPreviewFallback(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	preview := &fakePreviewFiller{}
	service.SetPreviewFiller(preview)

	created, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey:  "room:group:conversation_1",
		Objective:   "按 Loop「Knip Until Clean」推进这个 Room Goal。\n\n目标\n执行 knip 清理。",
		OwnerUserID: "owner-1",
		Metadata: map[string]any{
			protocol.GoalMetadataRoomGoalLoopTitle: "Knip Until Clean",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.items) != 1 || preview.items[0].title != "Knip Until Clean" {
		t.Fatalf("preview items = %#v, want loop title fallback", preview.items)
	}
	if len(preview.titleSchedules) != 1 ||
		preview.titleSchedules[0].goal.ID != created.ID ||
		preview.titleSchedules[0].ownerUserID != "owner-1" ||
		preview.titleSchedules[0].fallbackTitle != "Knip Until Clean" {
		t.Fatalf("title schedules = %#v, want loop title generation", preview.titleSchedules)
	}
}

func TestServiceCurrentOptionalAllowsMissingGoal(t *testing.T) {
	service := NewService(config.Config{GoalEnabled: true}, newMemoryRepository())

	current, err := service.CurrentOptional(context.Background(), "agent:nexus:ws:dm:chat")
	if err != nil {
		t.Fatal(err)
	}
	if current != nil {
		t.Fatalf("CurrentOptional() = %#v, want nil", current)
	}
	if _, err := service.Current(context.Background(), "agent:nexus:ws:dm:chat"); !errors.Is(err, ErrGoalNotFound) {
		t.Fatalf("Current() error = %v, want ErrGoalNotFound", err)
	}
}

func TestServiceBroadcastsGoalEvents(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	broadcaster := &fakeGoalBroadcaster{}
	service.SetEventBroadcaster(broadcaster)

	created, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Broadcast status",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(broadcaster.events) != 1 || broadcaster.events[0].EventType != protocol.EventTypeGoalCreated {
		t.Fatalf("events = %#v, want goal_created", broadcaster.events)
	}

	if _, err := service.Pause(context.Background(), created.ID); err != nil {
		t.Fatal(err)
	}
	if len(broadcaster.events) != 2 || broadcaster.events[1].EventType != protocol.EventTypeGoalStatusChanged {
		t.Fatalf("events = %#v, want goal_status_changed", broadcaster.events)
	}
	if broadcaster.events[1].Data["goal_event_type"] != "paused" {
		t.Fatalf("payload = %#v, want paused goal_event_type", broadcaster.events[1].Data)
	}

	if _, err := service.Clear(context.Background(), created.ID); err != nil {
		t.Fatal(err)
	}
	if len(broadcaster.events) != 3 || broadcaster.events[2].EventType != protocol.EventTypeGoalCleared {
		t.Fatalf("events = %#v, want goal_cleared", broadcaster.events)
	}
	if broadcaster.events[2].Data["goal_event_type"] != "cleared" {
		t.Fatalf("payload = %#v, want cleared goal_event_type", broadcaster.events[2].Data)
	}
}

func TestServiceRecordsWorkflowEventsForGoal(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	broadcaster := &fakeGoalBroadcaster{}
	service.SetEventBroadcaster(broadcaster)

	created, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:room:chat",
		Objective:  "Track workflow progress",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.RecordWorkflowEvent(context.Background(), protocol.WorkflowChangeEvent{
		Action:                      "node_task_succeeded",
		WorkflowID:                  "wf-1",
		RunID:                       "run-1",
		Trigger:                     "workflow_tool",
		CommandName:                 "deep-research",
		NodeRunID:                   "node-run-1",
		NodeKey:                     "verify",
		Attempt:                     2,
		Phase:                       "Verification",
		AgentType:                   "code-modernization:legacy-analyst",
		ChildRunID:                  "run-child",
		ChildWorkflowID:             "wf-child",
		ChildStatus:                 protocol.WorkflowRunStatusRunning,
		ChildRunReused:              true,
		ChildRunReuseReason:         "parent_node_run_identity",
		RoomID:                      "room-1",
		ConversationID:              "conversation-1",
		GoalID:                      created.ID,
		GoalTaskID:                  "goal-task-1",
		Status:                      protocol.WorkflowRunStatusRunning,
		NodeStatus:                  protocol.WorkflowNodeRunStatusSucceeded,
		LatestPhase:                 "Verify",
		RecoveryState:               "retryable_node",
		RecoveryNextAction:          "retry_workflow_node",
		RecoveryCanRetry:            true,
		RecoveryCanRedispatchActive: true,
		RecoveryCanPause:            true,
		RecoveryCanCancel:           true,
		ActiveNodeRunIDs:            []string{"node-active"},
		RedispatchActiveNodeRunIDs:  []string{"node-active"},
		RetryableNodeRunIDs:         []string{"node-retry"},
		WorkflowProvenance: &protocol.WorkflowRunProvenance{
			WorkflowID:       "wf-1",
			Title:            "Deep research",
			CommandName:      "deep-research",
			DefinitionSource: "file",
			FilePath:         "/Users/test/.claude/workflows/deep-research.js",
			TracePath:        "/Users/test/.claude/projects/nexus/workflows/run-claude.json",
			SubagentCount:    2,
			TranscriptCount:  2,
			ClaudeTrace: &protocol.WorkflowClaudeTrace{
				RunID: "claude-run-1",
				Subagents: &protocol.WorkflowClaudeSubagentSummary{
					AgentCount:      2,
					TranscriptCount: 2,
					AgentTypes:      map[string]int64{"general-purpose": 2},
				},
			},
		},
		RecoverySuggestedActions: []protocol.WorkflowRunSuggestedAction{
			{
				Action:    "retry_workflow_node",
				Tool:      "retry_workflow_node",
				Priority:  10,
				Kind:      "primary",
				Args:      map[string]any{"run_id": "run-1", "node_run_id": "node-retry"},
				NodeRunID: "node-retry",
				NodeKey:   "verify",
				Status:    string(protocol.WorkflowNodeRunStatusFailed),
				Phase:     "Verification",
				AgentType: "code-modernization:legacy-analyst",
			},
			{
				Action:           "wait_for_active_nodes",
				Priority:         20,
				Kind:             "wait",
				ActiveNodeRunIDs: []string{"node-active"},
				NodeContexts: []protocol.WorkflowRunSuggestedNodeContext{
					{
						NodeRunID: "node-active",
						NodeKey:   "research",
						Status:    string(protocol.WorkflowNodeRunStatusRunning),
						Phase:     "Research",
						AgentType: "general-purpose",
					},
				},
			},
			{
				Action:        "resume_human_checkpoint",
				Tool:          "resume_workflow",
				Priority:      30,
				Kind:          "primary",
				Args:          map[string]any{"run_id": "run-1", "checkpoint_key": "approval"},
				CheckpointKey: "approval",
				Checkpoint:    "Release approval",
				Phase:         "Approval",
				ResponseSchema: map[string]any{
					"type":     "object",
					"required": []any{"approved"},
				},
				ResponseFields: []protocol.WorkflowRunSuggestedResponseField{
					{
						Key:      "approved",
						Type:     "boolean",
						Required: true,
						Title:    "Approved",
					},
				},
			},
		},
		NodeCount:                 4,
		ActiveNodeCount:           1,
		CompletedNodeCount:        3,
		FailedNodeCount:           1,
		RetryableNodeCount:        1,
		RedispatchActiveNodeCount: 1,
	}); err != nil {
		t.Fatal(err)
	}

	events, err := service.Events(context.Background(), created.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[1].EventType != "workflow_changed" {
		t.Fatalf("goal events = %+v", events)
	}
	if events[1].Payload["workflow_id"] != "wf-1" ||
		events[1].Payload["run_id"] != "run-1" ||
		events[1].Payload["trigger"] != "workflow_tool" ||
		events[1].Payload["command_name"] != "deep-research" ||
		events[1].Payload["node_key"] != "verify" ||
		events[1].Payload["attempt"] != 2 ||
		events[1].Payload["phase"] != "Verification" ||
		events[1].Payload["agent_type"] != "code-modernization:legacy-analyst" ||
		events[1].Payload["child_run_id"] != "run-child" ||
		events[1].Payload["child_workflow_id"] != "wf-child" ||
		events[1].Payload["child_status"] != "running" ||
		events[1].Payload["child_run_reused"] != true ||
		events[1].Payload["child_run_reuse_reason"] != "parent_node_run_identity" ||
		events[1].Payload["latest_phase"] != "Verify" ||
		events[1].Payload["recovery_state"] != "retryable_node" ||
		events[1].Payload["recovery_next_action"] != "retry_workflow_node" ||
		events[1].Payload["recovery_can_resume"] != false ||
		events[1].Payload["recovery_can_retry"] != true ||
		events[1].Payload["recovery_can_redispatch_active"] != true ||
		events[1].Payload["recovery_can_pause"] != true ||
		events[1].Payload["recovery_can_cancel"] != true ||
		!reflect.DeepEqual(events[1].Payload["active_node_run_ids"], []string{"node-active"}) ||
		!reflect.DeepEqual(events[1].Payload["redispatch_active_node_run_ids"], []string{"node-active"}) ||
		!reflect.DeepEqual(events[1].Payload["retryable_node_run_ids"], []string{"node-retry"}) ||
		events[1].Payload["node_count"] != 4 ||
		events[1].Payload["active_node_count"] != 1 ||
		events[1].Payload["completed_node_count"] != 3 ||
		events[1].Payload["failed_node_count"] != 1 ||
		events[1].Payload["retryable_node_count"] != 1 ||
		events[1].Payload["redispatch_active_node_count"] != 1 ||
		events[1].Payload["node_status"] != string(protocol.WorkflowNodeRunStatusSucceeded) {
		t.Fatalf("workflow goal event payload = %+v", events[1].Payload)
	}
	provenance, ok := events[1].Payload["workflow_provenance"].(map[string]any)
	if !ok {
		t.Fatalf("workflow provenance payload = %+v", events[1].Payload["workflow_provenance"])
	}
	claudeTrace, _ := provenance["claude_trace"].(map[string]any)
	if provenance["definition_source"] != "file" ||
		provenance["file_path"] != "/Users/test/.claude/workflows/deep-research.js" ||
		provenance["trace_path"] != "/Users/test/.claude/projects/nexus/workflows/run-claude.json" ||
		goalTestNumber(provenance["subagent_count"]) != 2 ||
		goalTestNumber(provenance["transcript_count"]) != 2 ||
		claudeTrace["run_id"] != "claude-run-1" {
		t.Fatalf("workflow provenance payload = %+v", provenance)
	}
	suggestedActions, ok := events[1].Payload["recovery_suggested_actions"].([]map[string]any)
	if !ok || len(suggestedActions) != 3 {
		t.Fatalf("suggested actions = %#v", events[1].Payload["recovery_suggested_actions"])
	}
	retryArgs, _ := suggestedActions[0]["args"].(map[string]any)
	if suggestedActions[0]["action"] != "retry_workflow_node" ||
		suggestedActions[0]["tool"] != "retry_workflow_node" ||
		suggestedActions[0]["priority"] != 10 ||
		suggestedActions[0]["phase"] != "Verification" ||
		suggestedActions[0]["agent_type"] != "code-modernization:legacy-analyst" ||
		retryArgs["run_id"] != "run-1" ||
		retryArgs["node_run_id"] != "node-retry" {
		t.Fatalf("retry suggested action = %+v", suggestedActions[0])
	}
	nodeContexts, ok := suggestedActions[1]["node_contexts"].([]map[string]any)
	if !ok || len(nodeContexts) != 1 ||
		nodeContexts[0]["node_run_id"] != "node-active" ||
		nodeContexts[0]["phase"] != "Research" ||
		nodeContexts[0]["agent_type"] != "general-purpose" {
		t.Fatalf("wait suggested action = %+v", suggestedActions[1])
	}
	responseSchema, _ := suggestedActions[2]["response_schema"].(map[string]any)
	responseFields, ok := suggestedActions[2]["response_fields"].([]map[string]any)
	if suggestedActions[2]["action"] != "resume_human_checkpoint" ||
		responseSchema["type"] != "object" ||
		!ok ||
		len(responseFields) != 1 ||
		responseFields[0]["key"] != "approved" ||
		responseFields[0]["type"] != "boolean" ||
		responseFields[0]["required"] != true ||
		responseFields[0]["title"] != "Approved" {
		t.Fatalf("human suggested action = %+v", suggestedActions[2])
	}
	if len(broadcaster.events) != 2 ||
		broadcaster.events[1].EventType != protocol.EventTypeGoalProgress ||
		broadcaster.events[1].Data["goal_event_type"] != "workflow_changed" {
		t.Fatalf("broadcast events = %+v", broadcaster.events)
	}
}

func TestServiceBroadcastsContinuationSuppressedEvent(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	broadcaster := &fakeGoalBroadcaster{}
	service.SetEventBroadcaster(broadcaster)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Broadcast suppression",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.RecordContinuationProgress(ctx, created.ID, "goal_continuation_1", false); err != nil {
		t.Fatal(err)
	}
	if len(broadcaster.events) != 2 || broadcaster.events[1].EventType != protocol.EventTypeGoalContinuation {
		t.Fatalf("events = %#v, want goal_continuation for suppressed continuation", broadcaster.events)
	}
	if broadcaster.events[1].Data["goal_event_type"] != "continuation_suppressed" {
		t.Fatalf("payload = %#v, want continuation_suppressed goal_event_type", broadcaster.events[1].Data)
	}
}

func TestServiceStateTransitions(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Long task",
	})
	if err != nil {
		t.Fatal(err)
	}
	paused, err := service.Pause(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if paused.Status != protocol.GoalStatusPaused {
		t.Fatalf("paused status = %q, want paused", paused.Status)
	}
	if _, err := service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{}); !errors.Is(err, ErrGoalInvalidState) {
		t.Fatalf("model complete paused error = %v, want ErrGoalInvalidState", err)
	}
	resumed, err := service.Resume(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := service.CompleteByModel(ctx, resumed.ID, protocol.CompleteGoalRequest{Summary: "done", RoundID: "round-1"})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != protocol.GoalStatusComplete || completed.CompletedAt == nil {
		t.Fatalf("completed = %#v, want terminal complete", completed)
	}
	if _, err := service.Resume(ctx, completed.ID); !errors.Is(err, ErrGoalInvalidState) {
		t.Fatalf("resume complete error = %v, want ErrGoalInvalidState", err)
	}
	current, err := service.CurrentOptional(ctx, created.SessionKey)
	if err != nil {
		t.Fatal(err)
	}
	if current != nil {
		t.Fatalf("current = %#v, want nil after complete", current)
	}
	stored, err := repo.GetGoal(ctx, completed.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored == nil || stored.Status != protocol.GoalStatusComplete {
		t.Fatalf("stored = %#v, want completed history retained", stored)
	}
}

func TestServiceEditCompletedGoalDoesNotReactivateCurrentGoal(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Finish first objective",
	})
	if err != nil {
		t.Fatal(err)
	}
	completed, err := service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{})
	if err != nil {
		t.Fatal(err)
	}
	updatedObjective := "Continue with revised objective"
	if _, err = service.Update(ctx, completed.ID, protocol.UpdateGoalRequest{
		Objective: &updatedObjective,
	}); !errors.Is(err, ErrGoalInvalidState) {
		t.Fatalf("update completed goal error = %v, want ErrGoalInvalidState", err)
	}
	current, err := service.CurrentOptional(ctx, created.SessionKey)
	if err != nil {
		t.Fatal(err)
	}
	if current != nil {
		t.Fatalf("current = %#v, want nil after completed goal update attempt", current)
	}
}

func TestServiceUpdateObjectiveFillsEmptyPreviewFromGoal(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	preview := &fakePreviewFiller{}
	service.SetPreviewFiller(preview)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Initial goal objective",
	})
	if err != nil {
		t.Fatal(err)
	}
	preview.items = nil

	updatedObjective := "Revised goal objective"
	updated, err := service.Update(ctx, created.ID, protocol.UpdateGoalRequest{
		Objective: &updatedObjective,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(preview.items) != 1 || preview.items[0].sessionKey != updated.SessionKey || preview.items[0].title != updated.Objective {
		t.Fatalf("preview items = %#v, want updated goal objective", preview.items)
	}
}

func TestServiceUpdateObjectiveReactivatesPausedGoalWithoutResume(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:replace-paused",
		Objective:  "Original objective",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = service.Pause(ctx, created.ID); err != nil {
		t.Fatal(err)
	}
	replacement := "Replacement objective"
	updated, err := service.Update(ctx, created.ID, protocol.UpdateGoalRequest{Objective: &replacement})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Objective != replacement || updated.Status != protocol.GoalStatusActive {
		t.Fatalf("updated = %#v, want replacement objective activated directly", updated)
	}
}

func TestServiceModelStatusUpdateFlushesButDoesNotClearRuntimeAccountingEarly(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Complete from tool",
	})
	if err != nil {
		t.Fatal(err)
	}
	accountant := &fakeExternalMutationAccountant{
		service: service,
		usage:   protocol.GoalUsage{InputTokens: 4, OutputTokens: 5},
		roundID: "round-running",
	}
	service.SetExternalMutationAccountant(accountant)

	completed, err := service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{RoundID: "round-running"})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != protocol.GoalStatusComplete {
		t.Fatalf("completed status = %q, want complete", completed.Status)
	}
	if len(accountant.sessionKeys) != 1 || accountant.sessionKeys[0] != created.SessionKey {
		t.Fatalf("accountant flush=%#v, want one best-effort flush for model update", accountant.sessionKeys)
	}
	if len(accountant.clearedSessionKeys) != 0 {
		t.Fatalf("accountant clear=%#v, want no early clear for model update", accountant.clearedSessionKeys)
	}
}

func TestServiceCompleteByModelRequiresRoomGoalCollaborationEvidence(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "room:group:conversation-1",
		Objective:  "完成房间协作目标",
		Metadata: map[string]any{
			protocol.GoalMetadataRoomGoalScope:                 "room",
			protocol.GoalMetadataRoomGoalLeadAgentID:           "agent-lead",
			protocol.GoalMetadataRoomGoalCollaborationRequired: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err = service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{RoundID: "round-lead", AgentID: "agent-lead"}); !errors.Is(err, ErrGoalInvalidState) {
		t.Fatalf("CompleteByModel error = %v, want ErrGoalInvalidState before collaborator evidence", err)
	}
	current, err := service.Current(ctx, created.SessionKey)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != protocol.GoalStatusActive {
		t.Fatalf("status = %q, want active after rejected completion", current.Status)
	}

	if _, err = service.RecordRoomGoalCollaborationEvidence(ctx, created.ID, "round-peer", "agent-peer"); err != nil {
		t.Fatal(err)
	}
	completed, err := service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{RoundID: "round-lead-final", AgentID: "agent-lead"})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != protocol.GoalStatusComplete {
		t.Fatalf("status = %q, want complete after collaborator evidence", completed.Status)
	}
	if !RoomCollaborationObserved(*completed) {
		t.Fatalf("metadata = %#v, want collaboration observed", completed.Metadata)
	}
}

func TestServiceCompleteByModelKeepsRoomGoalActiveWhileRoomWorkIsOutstanding(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	readiness := &fakeRoomGoalCompletionReadiness{
		blocker: "agent agent-peer still has an active Room slot",
	}
	service.SetRoomGoalCompletionReadiness(readiness)
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: protocol.BuildRoomSharedSessionKey("conversation-readiness"),
		Objective:  "wait for all Room work",
		CreatedBy:  "model",
		AgentID:    "agent-lead",
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{
		AgentID: "agent-lead",
		RoundID: "round-lead",
	})
	if !errors.Is(err, ErrGoalInvalidState) || !strings.Contains(err.Error(), readiness.blocker) {
		t.Fatalf("CompleteByModel error = %v, want outstanding Room work rejection", err)
	}
	current, currentErr := service.Current(ctx, created.SessionKey)
	if currentErr != nil {
		t.Fatal(currentErr)
	}
	if current.Status != protocol.GoalStatusActive {
		t.Fatalf("status = %q, want active after readiness rejection", current.Status)
	}
	if readiness.callCount != 1 || readiness.goalID != created.ID || readiness.agentID != "agent-lead" || readiness.roundID != "round-lead" {
		t.Fatalf("readiness call = count:%d goal:%q agent:%q round:%q", readiness.callCount, readiness.goalID, readiness.agentID, readiness.roundID)
	}

	readiness.blocker = ""
	completed, err := service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{
		AgentID: "agent-lead",
		RoundID: "round-lead-final",
	})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != protocol.GoalStatusComplete || readiness.callCount != 2 {
		t.Fatalf("completed = %#v calls=%d, want complete after Room work drains", completed, readiness.callCount)
	}
}

func TestServiceCompleteByModelDoesNotApplyRoomReadinessToDMGoal(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	readiness := &fakeRoomGoalCompletionReadiness{blocker: "must not be consulted"}
	service.SetRoomGoalCompletionReadiness(readiness)

	created, err := service.Create(context.Background(), protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:readiness",
		Objective:  "complete DM goal",
	})
	if err != nil {
		t.Fatal(err)
	}
	completed, err := service.CompleteByModel(context.Background(), created.ID, protocol.CompleteGoalRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != protocol.GoalStatusComplete || readiness.callCount != 0 {
		t.Fatalf("completed = %#v calls=%d, want DM completion without Room gate", completed, readiness.callCount)
	}
}

func TestServiceCompleteByModelRetriesConcurrentGoalVersion(t *testing.T) {
	repo := &staleOnceUsageRepository{
		memoryRepository: newMemoryRepository(),
		concurrentUsage:  protocol.GoalUsage{TotalTokens: 7},
	}
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()
	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: protocol.BuildRoomSharedSessionKey("complete-version-race"),
		Objective:  "Complete after concurrent usage",
		CreatedBy:  "model",
		AgentID:    "agent-lead",
	})
	if err != nil {
		t.Fatal(err)
	}
	repo.staleGoalID = created.ID
	completed, err := service.CompleteByModel(ctx, created.ID, protocol.CompleteGoalRequest{AgentID: "agent-lead"})
	if err != nil {
		t.Fatal(err)
	}
	if !repo.injected || completed.Status != protocol.GoalStatusComplete || completed.Usage.Total() != 7 {
		t.Fatalf("completed = %#v injected=%v, want retried terminal mutation", completed, repo.injected)
	}
}

func TestServiceBlockByModelAllowsEmptyReason(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Wait for external input",
	})
	if err != nil {
		t.Fatal(err)
	}
	blocked, err := service.BlockByModel(ctx, created.ID, protocol.BlockGoalRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if blocked.Status != protocol.GoalStatusBlocked || blocked.BlockedAt == nil {
		t.Fatalf("blocked = %#v, want blocked status", blocked)
	}
	if len(repo.events) != 2 || repo.events[1].EventType != "blocked" {
		t.Fatalf("events = %#v, want blocked event", repo.events)
	}
	if _, ok := repo.events[1].Payload["reason"]; ok {
		t.Fatalf("blocked payload = %#v, want no synthetic reason", repo.events[1].Payload)
	}
}

func TestServiceRejectsOversizedObjective(t *testing.T) {
	repo := newMemoryRepository()
	service := NewService(config.Config{GoalEnabled: true}, repo)
	service.nowFn = fixedClock()
	service.idFactory = sequentialID()
	ctx := context.Background()
	oversized := strings.Repeat("x", maxGoalObjectiveRunes+1)

	_, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "   ",
	})
	assertGoalInvalidInputMessage(t, err, goalObjectiveEmptyMessage)

	_, err = service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  oversized,
	})
	assertGoalInvalidInputMessage(t, err, goalObjectiveTooLongMessage)

	created, err := service.Create(ctx, protocol.CreateGoalRequest{
		SessionKey: "agent:nexus:ws:dm:chat",
		Objective:  "Valid goal",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Update(ctx, created.ID, protocol.UpdateGoalRequest{
		Objective: &oversized,
	}); err != nil {
		assertGoalInvalidInputMessage(t, err, goalObjectiveTooLongMessage)
	} else {
		t.Fatal("Update oversized objective error = nil, want ErrGoalInvalidInput")
	}
}

func goalTestNumber(value any) int {
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	default:
		return 0
	}
}
