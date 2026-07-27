package websocket

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestBroadcastWorkflowChangedPublishesAppEvent(t *testing.T) {
	handler := &Handler{appEventSubs: newAppEventSubscriptionRegistry()}
	sender := &fakeAppEventSender{
		key:    "sender-1",
		events: make(chan protocol.EventMessage, 1),
	}
	handler.appEventSubs.Subscribe(sender)

	handler.BroadcastWorkflowChanged(context.Background(), protocol.WorkflowChangeEvent{
		Action:                      "script_yielded",
		WorkflowID:                  "wf-1",
		RunID:                       "run-1",
		RunRevision:                 17,
		LastEventSequence:           14,
		Trigger:                     "slash_command",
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
		GoalID:                      "goal-1",
		GoalTaskID:                  "goal-task-1",
		Status:                      protocol.WorkflowRunStatusRunning,
		NodeStatus:                  protocol.WorkflowNodeRunStatusRunning,
		LatestPhase:                 "Verify",
		RecoveryState:               "waiting_for_node",
		RecoveryNextAction:          "wait_for_active_nodes",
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
			ClaudeTrace: &protocol.WorkflowClaudeTrace{
				RunID: "claude-run-1",
			},
		},
		RecoverySuggestedActions: []protocol.WorkflowRunSuggestedAction{
			{
				Action:    "retry_workflow_node",
				Tool:      "retry_workflow_node",
				Priority:  10,
				Args:      map[string]any{"run_id": "run-1", "node_run_id": "node-retry"},
				NodeRunID: "node-retry",
				Phase:     "Verification",
				AgentType: "code-modernization:legacy-analyst",
			},
			{
				Action:           "wait_for_active_nodes",
				Priority:         20,
				ActiveNodeRunIDs: []string{"node-active"},
				NodeContexts: []protocol.WorkflowRunSuggestedNodeContext{
					{NodeRunID: "node-active", NodeKey: "verify", Phase: "Verification", AgentType: "general-purpose"},
				},
			},
		},
		NodeCount:                 4,
		ActiveNodeCount:           1,
		CompletedNodeCount:        3,
		FailedNodeCount:           1,
		RetryableNodeCount:        1,
		RedispatchActiveNodeCount: 1,
	})

	select {
	case event := <-sender.events:
		if event.EventType != protocol.EventTypeWorkflowChanged ||
			event.RoomID != "room-1" ||
			event.ConversationID != "conversation-1" ||
			event.Data["workflow_id"] != "wf-1" ||
			event.Data["run_id"] != "run-1" ||
			event.Data["run_revision"] != int64(17) ||
			event.Data["last_event_sequence"] != int64(14) ||
			event.Data["trigger"] != "slash_command" ||
			event.Data["command_name"] != "deep-research" ||
			event.Data["node_key"] != "verify" ||
			event.Data["attempt"] != 2 ||
			event.Data["phase"] != "Verification" ||
			event.Data["agent_type"] != "code-modernization:legacy-analyst" ||
			event.Data["child_run_id"] != "run-child" ||
			event.Data["child_workflow_id"] != "wf-child" ||
			event.Data["child_status"] != "running" ||
			event.Data["child_run_reused"] != true ||
			event.Data["child_run_reuse_reason"] != "parent_node_run_identity" ||
			event.Data["goal_id"] != "goal-1" ||
			event.Data["goal_task_id"] != "goal-task-1" ||
			event.Data["latest_phase"] != "Verify" ||
			event.Data["recovery_state"] != "waiting_for_node" ||
			event.Data["recovery_next_action"] != "wait_for_active_nodes" ||
			event.Data["recovery_can_resume"] != false ||
			event.Data["recovery_can_retry"] != false ||
			event.Data["recovery_can_redispatch_active"] != true ||
			event.Data["recovery_can_pause"] != true ||
			event.Data["recovery_can_cancel"] != true ||
			!reflect.DeepEqual(event.Data["active_node_run_ids"], []string{"node-active"}) ||
			!reflect.DeepEqual(event.Data["redispatch_active_node_run_ids"], []string{"node-active"}) ||
			!reflect.DeepEqual(event.Data["retryable_node_run_ids"], []string{"node-retry"}) ||
			event.Data["node_count"] != 4 ||
			event.Data["active_node_count"] != 1 ||
			event.Data["completed_node_count"] != 3 ||
			event.Data["failed_node_count"] != 1 ||
			event.Data["retryable_node_count"] != 1 ||
			event.Data["redispatch_active_node_count"] != 1 ||
			event.Data["status"] != "running" {
			t.Fatalf("workflow event = %+v", event)
		}
		provenance, ok := event.Data["workflow_provenance"].(*protocol.WorkflowRunProvenance)
		if !ok ||
			provenance.DefinitionSource != "file" ||
			provenance.FilePath != "/Users/test/.claude/workflows/deep-research.js" ||
			provenance.TracePath != "/Users/test/.claude/projects/nexus/workflows/run-claude.json" ||
			provenance.SubagentCount != 2 ||
			provenance.ClaudeTrace == nil ||
			provenance.ClaudeTrace.RunID != "claude-run-1" {
			t.Fatalf("workflow provenance = %+v", event.Data["workflow_provenance"])
		}
		suggestedActions, ok := event.Data["recovery_suggested_actions"].([]protocol.WorkflowRunSuggestedAction)
		if !ok || len(suggestedActions) != 2 ||
			suggestedActions[0].Action != "retry_workflow_node" ||
			suggestedActions[0].AgentType != "code-modernization:legacy-analyst" ||
			len(suggestedActions[1].NodeContexts) != 1 ||
			suggestedActions[1].NodeContexts[0].NodeRunID != "node-active" {
			t.Fatalf("workflow suggested actions = %+v", event.Data["recovery_suggested_actions"])
		}
	case <-time.After(time.Second):
		t.Fatal("workflow_changed event was not broadcast")
	}
}

type fakeAppEventSender struct {
	key    string
	closed bool
	events chan protocol.EventMessage
}

func (s *fakeAppEventSender) Key() string    { return s.key }
func (s *fakeAppEventSender) IsClosed() bool { return s.closed }
func (s *fakeAppEventSender) SendEvent(_ context.Context, event protocol.EventMessage) error {
	s.events <- event
	return nil
}
