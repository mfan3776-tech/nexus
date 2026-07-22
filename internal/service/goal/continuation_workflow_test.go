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
				"workflow_provenance": map[string]any{
					"definition_source": "file",
					"file_source_type":  "claude_project_run_trace",
					"file_path":         "/Users/test/.claude/workflows/deep-research.js",
					"trace_path":        "/Users/test/.claude/projects/nexus/workflows/run-claude.json",
					"subagent_count":    2,
					"transcript_count":  2,
					"capabilities":      []string{"agent", "parallel"},
					"claude_trace": map[string]any{
						"run_id": "claude-run-1",
					},
				},
				"recovery_suggested_actions": []map[string]any{
					{
						"action":      "retry_workflow_node",
						"tool":        "retry_workflow_node",
						"priority":    10,
						"kind":        "primary",
						"node_run_id": "node-failed",
						"phase":       "Verification",
						"agent_type":  "code-modernization:legacy-analyst",
						"args":        map[string]any{"run_id": "run-retry", "node_run_id": "node-failed"},
					},
				},
			},
			want: []string{
				"phase Verify",
				"dispatch_phase Verification",
				"agent_type code-modernization:legacy-analyst",
				"provenance source file file_type claude_project_run_trace file /Users/test/.claude/workflows/deep-research.js trace /Users/test/.claude/projects/nexus/workflows/run-claude.json claude_run claude-run-1 subagents 2 transcripts 2 workflow_capabilities agent,parallel",
				"suggested_actions retry_workflow_node tool retry_workflow_node priority 10 kind primary node node-failed phase Verification agent_type code-modernization:legacy-analyst args {\"node_run_id\":\"node-failed\",\"run_id\":\"run-retry\"}",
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
				"recovery_suggested_actions": []map[string]any{
					{
						"action":       "redispatch_active_nodes",
						"tool":         "resume_workflow",
						"priority":     30,
						"kind":         "fallback",
						"node_run_ids": []string{"node-active"},
						"args":         map[string]any{"run_id": "run-redispatch", "redispatch_active": true},
						"node_contexts": []map[string]any{
							{
								"node_run_id": "node-active",
								"node_key":    "research",
								"phase":       "Recovery",
								"agent_type":  "general-purpose",
							},
						},
					},
				},
			},
			want: []string{
				"phase Recovery",
				"agent_type general-purpose",
				"suggested_actions redispatch_active_nodes tool resume_workflow priority 30 kind fallback nodes node-active args {\"redispatch_active\":true,\"run_id\":\"run-redispatch\"} contexts [research phase Recovery agent_type general-purpose]",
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
				"recovery_suggested_actions": []map[string]any{
					{
						"action":         "resume_human_checkpoint",
						"tool":           "resume_workflow",
						"priority":       10,
						"kind":           "primary",
						"checkpoint_key": "approval",
						"checkpoint":     "Release approval",
						"phase":          "Review",
						"response_fields": []map[string]any{
							{
								"key":      "approved",
								"type":     "boolean",
								"required": true,
							},
							{
								"key":  "mode",
								"type": "string",
								"enum": []string{"ship", "hold"},
							},
						},
						"args": map[string]any{"run_id": "run-human", "checkpoint_key": "approval"},
					},
				},
			},
			want: []string{
				"suggested_actions resume_human_checkpoint tool resume_workflow priority 10 kind primary phase Review response_fields approved:boolean(required),mode:string[ship|hold] args {\"checkpoint_key\":\"approval\",\"run_id\":\"run-human\"}",
				"inspect_tool mcp__nexus_workflow__get_workflow_run args {\"run_id\":\"run-human\"}",
				"next_tool mcp__nexus_workflow__resume_workflow args",
				"\"reason\":\"Goal workflow recovery: resume workflow run\"",
				"\"run_id\":\"run-human\"",
			},
		},
		{
			name: "failed script retry",
			payload: map[string]any{
				"workflow_id":          "wf-1",
				"run_id":               "run-script",
				"status":               string(protocol.WorkflowRunStatusFailed),
				"recovery_state":       "failed_script",
				"recovery_next_action": "retry_failed_script",
				"recovery_can_retry":   true,
				"recovery_suggested_actions": []map[string]any{
					{
						"action":   "retry_failed_script",
						"tool":     "resume_workflow",
						"priority": 10,
						"kind":     "primary",
						"args": map[string]any{
							"run_id":              "run-script",
							"retry_failed_script": true,
						},
					},
				},
			},
			want: []string{
				"recovery failed_script",
				"next retry_failed_script",
				"suggested_actions retry_failed_script tool resume_workflow priority 10 kind primary args {\"retry_failed_script\":true,\"run_id\":\"run-script\"}",
				"inspect_tool mcp__nexus_workflow__get_workflow_run args {\"run_id\":\"run-script\"}",
				"next_tool mcp__nexus_workflow__resume_workflow args",
				"\"reason\":\"Goal workflow recovery: retry failed workflow script\"",
				"\"retry_failed_script\":true",
				"\"run_id\":\"run-script\"",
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

func TestWorkflowRecoveryToolGuidanceMentionsFailedScriptRetry(t *testing.T) {
	guidance := workflowRecoveryToolGuidanceLine()
	for _, want := range []string{
		"failed-script retry",
		"retry_failed_script=true",
		"recovery.suggested_actions",
		"retry_failed_script",
	} {
		if !strings.Contains(guidance, want) {
			t.Fatalf("guidance missing %q: %s", want, guidance)
		}
	}
}
