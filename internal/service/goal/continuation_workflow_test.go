package goal

import (
	"strings"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestWorkflowContinuationSummaryIncludesReadyToCallToolHints(t *testing.T) {
	tests := []struct {
		name    string
		payload map[string]any
		want    []string
	}{
		{
			name: "retryable node",
			payload: map[string]any{
				"workflow_id":          "wf-1",
				"run_id":               "run-retry",
				"node_run_id":          "node-failed",
				"latest_phase":         "Verify",
				"phase":                "Verification",
				"agent_type":           "code-modernization:legacy-analyst",
				"recovery_state":       "retryable_node",
				"recovery_next_action": "retry_workflow_node",
				"recovery_can_retry":   true,
			},
			want: []string{
				"phase Verify",
				"dispatch_phase Verification",
				"agent_type code-modernization:legacy-analyst",
				"inspect_tool mcp__nexus_workflow__get_workflow_run args {\"run_id\":\"run-retry\"}",
				"next_tool mcp__nexus_workflow__retry_workflow_node args",
				"\"node_run_id\":\"node-failed\"",
				"\"reason\":\"Goal workflow recovery: retry retryable node\"",
				"\"run_id\":\"run-retry\"",
			},
		},
		{
			name: "redispatch active",
			payload: map[string]any{
				"workflow_id":                    "wf-1",
				"run_id":                         "run-redispatch",
				"phase":                          "Recovery",
				"workflow_agent_type":            "general-purpose",
				"recovery_state":                 "waiting_for_node",
				"recovery_next_action":           "wait_for_active_nodes",
				"recovery_can_redispatch_active": true,
				"redispatch_active_node_count":   1,
			},
			want: []string{
				"phase Recovery",
				"agent_type general-purpose",
				"inspect_tool mcp__nexus_workflow__get_workflow_run args {\"run_id\":\"run-redispatch\"}",
				"next_tool mcp__nexus_workflow__resume_workflow args",
				"\"reason\":\"Goal workflow recovery: redispatch active workflow nodes\"",
				"\"redispatch_active\":true",
				"\"run_id\":\"run-redispatch\"",
			},
		},
		{
			name: "human resume",
			payload: map[string]any{
				"workflow_id":          "wf-1",
				"run_id":               "run-human",
				"recovery_state":       "waiting_for_human",
				"recovery_next_action": "resume_workflow",
				"recovery_can_resume":  true,
			},
			want: []string{
				"inspect_tool mcp__nexus_workflow__get_workflow_run args {\"run_id\":\"run-human\"}",
				"next_tool mcp__nexus_workflow__resume_workflow args",
				"\"reason\":\"Goal workflow recovery: resume workflow run\"",
				"\"run_id\":\"run-human\"",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			summary, key := workflowContinuationSummary(protocol.GoalEvent{
				ID:        "event-1",
				EventType: "workflow_changed",
				Payload:   tt.payload,
				CreatedAt: time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC),
			})
			if key == "" || summary == "" {
				t.Fatalf("summary=%q key=%q, want populated values", summary, key)
			}
			for _, want := range tt.want {
				if !strings.Contains(summary, want) {
					t.Fatalf("summary missing %q: %s", want, summary)
				}
			}
		})
	}
}
