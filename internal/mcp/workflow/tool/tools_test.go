package tool

import (
	"testing"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestWorkflowRecoveryOutputUsesProtocolProjection(t *testing.T) {
	run := protocol.WorkflowRun{
		RunID:       "run-projected",
		Status:      protocol.WorkflowRunStatusRunning,
		LatestPhase: "Projected",
		Progress: &protocol.WorkflowRunProgress{
			NodeCount:          7,
			NodeRunCount:       9,
			ActiveNodeCount:    3,
			CompletedNodeCount: 4,
			RetryableNodeCount: 2,
		},
		NodeRuns: []protocol.WorkflowNodeRun{
			{NodeRunID: "node-raw-failed", NodeKey: "raw", Attempt: 1, Status: protocol.WorkflowNodeRunStatusFailed},
			{NodeRunID: "node-projected-retry", NodeKey: "projected-retry", Attempt: 1, Status: protocol.WorkflowNodeRunStatusSucceeded},
			{
				NodeRunID: "node-projected-active",
				NodeKey:   "projected-active",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusCancelled,
				Input: map[string]any{
					"agent_type": "code-modernization:legacy-analyst",
					"phase":      "Verification",
				},
			},
		},
		Recovery: &protocol.WorkflowRunRecovery{
			State:                      "service_projection",
			NextAction:                 "service_next_action",
			CanResume:                  true,
			CanRetry:                   true,
			CanRedispatchActive:        true,
			CanPause:                   false,
			CanCancel:                  true,
			ActiveNodeRunIDs:           []string{"node-projected-active"},
			RedispatchActiveNodeRunIDs: []string{"node-projected-active"},
			RetryableNodeRunIDs:        []string{"node-projected-retry"},
			SuggestedActions: []protocol.WorkflowRunSuggestedAction{
				{
					Action:     "redispatch_active_nodes",
					Tool:       "resume_workflow",
					Priority:   30,
					Kind:       "fallback",
					Args:       map[string]any{"run_id": "run-projected", "redispatch_active": true},
					NodeRunIDs: []string{"node-projected-active"},
					NodeContexts: []protocol.WorkflowRunSuggestedNodeContext{
						{
							NodeRunID: "node-projected-active",
							NodeKey:   "projected-active",
							Status:    "cancelled",
							Phase:     "Verification",
							AgentType: "code-modernization:legacy-analyst",
						},
					},
				},
			},
		},
	}

	if latest := latestRunPhaseValue(run); latest != "Projected" {
		t.Fatalf("latest phase = %q", latest)
	}
	progress := workflowRunProgressOutput(run)
	if progress["node_count"] != 7 || progress["retryable_node_count"] != 2 {
		t.Fatalf("progress should come from protocol projection: %+v", progress)
	}
	if retryable := retryableNodeRunOutputs(run); len(retryable) != 1 || retryable[0]["node_run_id"] != "node-projected-retry" {
		t.Fatalf("retryable outputs should come from protocol projection: %+v", retryable)
	}
	if activeIDs := activeNodeRunIDs(run); len(activeIDs) != 1 || activeIDs[0] != "node-projected-active" {
		t.Fatalf("active ids should come from protocol projection: %+v", activeIDs)
	}
	recovery := workflowRecoveryOutput(run)
	if recovery["state"] != "service_projection" ||
		recovery["next_action"] != "service_next_action" ||
		recovery["can_resume"] != true ||
		recovery["can_pause"] != false {
		t.Fatalf("recovery should come from protocol projection: %+v", recovery)
	}
	retryableNodes := recovery["retryable_node_runs"].([]map[string]any)
	if len(retryableNodes) != 1 || retryableNodes[0]["node_run_id"] != "node-projected-retry" {
		t.Fatalf("recovery retryable nodes should follow projected ids: %+v", retryableNodes)
	}
	activeNodes := recovery["active_node_runs"].([]map[string]any)
	if len(activeNodes) != 1 ||
		activeNodes[0]["workflow_phase"] != "Verification" ||
		activeNodes[0]["workflow_agent_type"] != "code-modernization:legacy-analyst" {
		t.Fatalf("recovery active nodes should expose workflow routing context: %+v", activeNodes)
	}
	suggestedTools := recovery["suggested_tools"].([]map[string]any)
	if len(suggestedTools) != 1 ||
		suggestedTools[0]["name"] != "resume_workflow" ||
		suggestedTools[0]["args"].(map[string]any)["redispatch_active"] != true {
		t.Fatalf("suggested tools should be derived from projected actions: %+v", suggestedTools)
	}
	suggestedActions := recovery["suggested_actions"].([]map[string]any)
	if len(suggestedActions) != 1 {
		t.Fatalf("suggested actions should be projected: %+v", suggestedActions)
	}
	contexts := suggestedActions[0]["node_contexts"].([]map[string]any)
	if len(contexts) != 1 ||
		contexts[0]["phase"] != "Verification" ||
		contexts[0]["agent_type"] != "code-modernization:legacy-analyst" {
		t.Fatalf("suggested actions should expose node routing context: %+v", suggestedActions)
	}
}

func TestWorkflowRecoveryOutputExposesFailedScriptRetryAction(t *testing.T) {
	run := protocol.WorkflowRun{
		RunID:  "run-script-failed",
		Status: protocol.WorkflowRunStatusFailed,
		Recovery: &protocol.WorkflowRunRecovery{
			State:      "failed_script",
			NextAction: "retry_failed_script",
			CanRetry:   true,
			CanCancel:  true,
			SuggestedActions: []protocol.WorkflowRunSuggestedAction{
				{
					Action:   "retry_failed_script",
					Tool:     "resume_workflow",
					Priority: 10,
					Kind:     "primary",
					Reason:   "Retry the failed workflow JS script from the last persisted checkpoint state.",
					Args:     map[string]any{"run_id": "run-script-failed", "retry_failed_script": true},
				},
			},
		},
	}

	recovery := workflowRecoveryOutput(run)
	if recovery["state"] != "failed_script" ||
		recovery["next_action"] != "retry_failed_script" ||
		recovery["can_retry"] != true ||
		recovery["can_resume"] != false {
		t.Fatalf("failed script recovery output = %+v", recovery)
	}
	suggestedTools := recovery["suggested_tools"].([]map[string]any)
	if len(suggestedTools) != 1 ||
		suggestedTools[0]["name"] != "resume_workflow" ||
		suggestedTools[0]["args"].(map[string]any)["retry_failed_script"] != true {
		t.Fatalf("failed script suggested tools = %+v", suggestedTools)
	}
	suggestedActions := recovery["suggested_actions"].([]map[string]any)
	if len(suggestedActions) != 1 ||
		suggestedActions[0]["action"] != "retry_failed_script" ||
		suggestedActions[0]["tool"] != "resume_workflow" ||
		suggestedActions[0]["args"].(map[string]any)["run_id"] != "run-script-failed" {
		t.Fatalf("failed script suggested actions = %+v", suggestedActions)
	}
}
