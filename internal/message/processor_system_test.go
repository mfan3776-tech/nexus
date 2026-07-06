package message

import (
	"testing"

	sdkprotocol "github.com/nexus-research-lab/nexus-agent-sdk-bridge/protocol"
)

func TestProcessorPreservesWorkflowTaskMetadata(t *testing.T) {
	processor := NewProcessor(MessageContext{
		SessionKey: "room:group:conversation-1",
		AgentID:    "agent-1",
		RoundID:    "round-1",
		ParentID:   "round-1",
	}, "")

	output := processor.Process(sdkprotocol.ReceivedMessage{
		Type: sdkprotocol.MessageTypeTaskStarted,
		TaskStarted: &sdkprotocol.TaskStartedMessage{
			TaskID:      "task-1",
			Description: "Audit node",
			Additional: map[string]any{
				"workflow_id":       "wf-1",
				"run_id":            "run-1",
				"node_key":          "audit",
				"node_run_id":       "node-run-1",
				"goal_id":           "goal-1",
				"goal_task_id":      "goal-task-1",
				"workflow_call_key": "v2:call",
			},
		},
	})
	if len(output.DurableMessages) != 1 {
		t.Fatalf("task_started durable messages = %+v", output.DurableMessages)
	}
	metadata, _ := output.DurableMessages[0]["metadata"].(map[string]any)
	for _, key := range []string{"workflow_id", "run_id", "node_key", "node_run_id", "goal_id", "goal_task_id", "workflow_call_key"} {
		if metadata[key] == "" {
			t.Fatalf("workflow task metadata %s missing: %+v", key, metadata)
		}
	}
}
