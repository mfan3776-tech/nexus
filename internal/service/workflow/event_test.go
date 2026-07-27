package workflow

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestNotifyWorkflowNodeRunChangedIncludesRunSnapshot(t *testing.T) {
	notifier := &fakeWorkflowChangeNotifier{}
	service := &Service{notifier: notifier}
	run := protocol.WorkflowRun{
		WorkflowID:        "wf-1",
		RunID:             "run-1",
		RoomID:            "room-1",
		ConversationID:    "conversation-1",
		GoalID:            "goal-1",
		GoalTaskID:        "goal-task-1",
		Status:            protocol.WorkflowRunStatusRunning,
		Revision:          9,
		LastEventSequence: 7,
		Input:             map[string]any{"trigger": "workflow_tool", "command_name": "deep-research"},
		Events: []protocol.WorkflowEvent{
			{
				EventID:   "event-phase",
				RunID:     "run-1",
				EventType: "script_yielded",
				Payload:   map[string]any{"phases": []any{"Discovery", "Verify"}},
				CreatedAt: time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC),
			},
		},
		NodeRuns: []protocol.WorkflowNodeRun{
			{NodeRunID: "node-running", NodeKey: "running", Status: protocol.WorkflowNodeRunStatusRunning, TaskID: "task-running"},
			{
				NodeRunID:    "node-pending",
				NodeKey:      "pending",
				Status:       protocol.WorkflowNodeRunStatusPending,
				ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
				Output:       map[string]any{"child_workflow_id": "wf-child"},
			},
			{NodeRunID: "node-stale-failed", NodeKey: "succeeded", Attempt: 1, Status: protocol.WorkflowNodeRunStatusFailed},
			{NodeRunID: "node-succeeded", NodeKey: "succeeded", Attempt: 2, Status: protocol.WorkflowNodeRunStatusSucceeded},
			{
				NodeRunID: "node-failed",
				NodeKey:   "failed",
				Status:    protocol.WorkflowNodeRunStatusFailed,
				Input:     map[string]any{"phase": "Verification", "agent_type": "code-modernization:legacy-analyst"},
			},
			{NodeRunID: "node-skipped", NodeKey: "skipped", Status: protocol.WorkflowNodeRunStatusSkipped},
		},
	}
	nodeRun := run.NodeRuns[4]

	service.notifyWorkflowNodeRunChanged(context.Background(), "node_task_failed", run, nodeRun)

	if len(notifier.events) != 1 {
		t.Fatalf("workflow notifications = %+v", notifier.events)
	}
	event := notifier.events[0]
	if event.Action != "node_task_failed" ||
		event.WorkflowID != "wf-1" ||
		event.RunID != "run-1" ||
		event.RunRevision != 9 ||
		event.LastEventSequence != 7 ||
		event.Trigger != "workflow_tool" ||
		event.CommandName != "deep-research" ||
		event.NodeRunID != "node-failed" ||
		event.NodeKey != "failed" ||
		event.Phase != "Verification" ||
		event.AgentType != "code-modernization:legacy-analyst" ||
		event.Status != protocol.WorkflowRunStatusRunning ||
		event.NodeStatus != protocol.WorkflowNodeRunStatusFailed ||
		event.LatestPhase != "Verify" ||
		event.NodeCount != 5 ||
		event.ActiveNodeCount != 2 ||
		event.CompletedNodeCount != 3 ||
		event.FailedNodeCount != 1 ||
		event.RetryableNodeCount != 2 ||
		event.RedispatchActiveNodeCount != 2 ||
		event.RecoveryState != "retryable_node" ||
		event.RecoveryNextAction != "retry_workflow_node" ||
		event.RecoveryCanResume ||
		!event.RecoveryCanRetry ||
		!event.RecoveryCanRedispatchActive ||
		!event.RecoveryCanPause ||
		!event.RecoveryCanCancel ||
		!reflect.DeepEqual(event.ActiveNodeRunIDs, []string{"node-running", "node-pending"}) ||
		!reflect.DeepEqual(event.RedispatchActiveNodeRunIDs, []string{"node-running", "node-pending"}) ||
		!reflect.DeepEqual(event.RetryableNodeRunIDs, []string{"node-failed", "node-skipped"}) {
		t.Fatalf("workflow event snapshot = %+v", event)
	}
	retryAction := workflowRunSuggestedActionByName(event.RecoverySuggestedActions, "retry_workflow_node")
	if retryAction == nil ||
		retryAction.NodeRunID != "node-failed" ||
		retryAction.Phase != "Verification" ||
		retryAction.AgentType != "code-modernization:legacy-analyst" ||
		workflowString(retryAction.Args["node_run_id"]) != "node-failed" {
		t.Fatalf("retry action = %+v", retryAction)
	}
	waitAction := workflowRunSuggestedActionByName(event.RecoverySuggestedActions, "wait_for_active_nodes")
	if waitAction == nil ||
		!reflect.DeepEqual(waitAction.ActiveNodeRunIDs, []string{"node-running", "node-pending"}) ||
		len(waitAction.NodeContexts) != 2 ||
		waitAction.NodeContexts[0].NodeRunID != "node-running" ||
		waitAction.NodeContexts[1].NodeRunID != "node-pending" {
		t.Fatalf("wait action = %+v", waitAction)
	}
}
