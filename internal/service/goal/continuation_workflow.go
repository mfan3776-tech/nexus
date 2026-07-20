// INPUT: Recent Goal workflow_changed events.
// OUTPUT: Compact Workflow recovery context for hidden Goal continuations.
// POS: Goal-loop projection that lets the lead model consume Workflow recovery facts without replaying Goal events.
package goal

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const (
	goalContinuationWorkflowEventLimit   = 20
	goalContinuationWorkflowSummaryLimit = 3
)

func (s *Service) continuationWorkflowRecoveryNote(ctx context.Context, goalID string) (string, error) {
	events, err := s.repo.ListEvents(ctx, strings.TrimSpace(goalID), goalContinuationWorkflowEventLimit)
	if err != nil {
		return "", err
	}
	summaries := workflowContinuationSummaries(events, goalContinuationWorkflowSummaryLimit)
	if len(summaries) == 0 {
		return "", nil
	}
	var builder strings.Builder
	builder.WriteString("Workflow recovery context:\n")
	builder.WriteString("- These are recent `workflow_changed` events for this Goal. Treat them as runtime state, inspect details before acting, and choose Workflow tools only when they advance the Goal.\n")
	for _, summary := range summaries {
		builder.WriteString("- ")
		builder.WriteString(summary)
		builder.WriteString("\n")
	}
	builder.WriteString("- ")
	builder.WriteString(workflowRecoveryToolGuidanceLine())
	return strings.TrimSpace(builder.String()), nil
}

func workflowRecoverySteeringPrompt(event protocol.GoalEvent) string {
	if !workflowRecoverySteeringActionable(event.Payload) {
		return ""
	}
	summary, _ := workflowContinuationSummary(event)
	if summary == "" {
		return ""
	}
	var builder strings.Builder
	builder.WriteString("Workflow recovery context:\n")
	builder.WriteString("- A Goal-bound Workflow run changed while this Goal is active. Treat this as runtime state, not as a new user request.\n")
	builder.WriteString("- ")
	builder.WriteString(summary)
	builder.WriteString("\n")
	builder.WriteString("- ")
	builder.WriteString(workflowRecoveryToolGuidanceLine())
	return strings.TrimSpace(builder.String())
}

func workflowRecoverySteeringActionable(payload map[string]any) bool {
	if workflowContinuationBool(payload, "recovery_can_retry") ||
		workflowContinuationBool(payload, "recovery_can_resume") ||
		workflowContinuationBool(payload, "recovery_can_redispatch_active") {
		return true
	}
	switch workflowContinuationString(payload, "recovery_state") {
	case "retryable_node", "waiting_for_human", "resumable":
		return true
	}
	switch workflowContinuationString(payload, "recovery_next_action") {
	case "retry_workflow_node", "resume_workflow":
		return true
	}
	return workflowContinuationString(payload, "status") == string(protocol.WorkflowRunStatusFailed)
}

func workflowRecoveryToolGuidanceLine() string {
	return "Use `mcp__nexus_workflow__get_workflow_run` before recovery when details matter. Use `mcp__nexus_workflow__retry_workflow_node` for retryable nodes and `mcp__nexus_workflow__resume_workflow` for resumable runs, human checkpoints, or explicit active-node redispatch."
}

func workflowContinuationSummaries(events []protocol.GoalEvent, limit int) []string {
	if limit <= 0 {
		return nil
	}
	items := append([]protocol.GoalEvent(nil), events...)
	sort.SliceStable(items, func(left, right int) bool {
		if items[left].CreatedAt.Equal(items[right].CreatedAt) {
			return items[left].ID > items[right].ID
		}
		return items[left].CreatedAt.After(items[right].CreatedAt)
	})
	seen := make(map[string]struct{}, limit)
	result := make([]string, 0, limit)
	for _, event := range items {
		if strings.TrimSpace(event.EventType) != "workflow_changed" {
			continue
		}
		summary, key := workflowContinuationSummary(event)
		if summary == "" || key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, summary)
		if len(result) >= limit {
			break
		}
	}
	return result
}

func workflowContinuationSummary(event protocol.GoalEvent) (string, string) {
	payload := event.Payload
	runID := workflowContinuationString(payload, "run_id")
	workflowID := workflowContinuationString(payload, "workflow_id")
	key := runID
	if key == "" {
		key = workflowID
	}
	if key == "" {
		return "", ""
	}
	label := "Workflow"
	if command := workflowContinuationString(payload, "command_name"); command != "" {
		label = fmt.Sprintf("Workflow /%s", command)
	}
	identity := key
	if runID != "" && workflowID != "" {
		identity = fmt.Sprintf("%s (%s)", runID, workflowID)
	}
	parts := []string{fmt.Sprintf("%s %s", label, identity)}
	workflowContinuationAppendPart(&parts, "status", workflowContinuationString(payload, "status"))
	workflowContinuationAppendPart(&parts, "phase", workflowContinuationString(payload, "latest_phase"))
	workflowContinuationAppendPart(&parts, "recovery", workflowContinuationString(payload, "recovery_state"))
	workflowContinuationAppendPart(&parts, "next", workflowContinuationString(payload, "recovery_next_action"))
	if node := workflowContinuationNode(payload); node != "" {
		parts = append(parts, node)
	}
	if progress := workflowContinuationProgress(payload); progress != "" {
		parts = append(parts, progress)
	}
	if capabilities := workflowContinuationCapabilities(payload); capabilities != "" {
		parts = append(parts, "capabilities "+capabilities)
	}
	return strings.Join(parts, "; "), key
}

func workflowContinuationAppendPart(parts *[]string, label string, value string) {
	if value == "" {
		return
	}
	*parts = append(*parts, fmt.Sprintf("%s %s", label, value))
}

func workflowContinuationNode(payload map[string]any) string {
	nodeKey := workflowContinuationString(payload, "node_key")
	if nodeKey == "" {
		nodeKey = workflowContinuationString(payload, "node_run_id")
	}
	if nodeKey == "" {
		return ""
	}
	if attempt, ok := workflowContinuationNumber(payload, "attempt"); ok && attempt > 1 {
		return fmt.Sprintf("node %s attempt %d", nodeKey, attempt)
	}
	return "node " + nodeKey
}

func workflowContinuationProgress(payload map[string]any) string {
	nodeCount, ok := workflowContinuationNumber(payload, "node_count")
	if !ok || nodeCount <= 0 {
		return ""
	}
	completed, _ := workflowContinuationNumber(payload, "completed_node_count")
	failed, _ := workflowContinuationNumber(payload, "failed_node_count")
	retryable, _ := workflowContinuationNumber(payload, "retryable_node_count")
	active, _ := workflowContinuationNumber(payload, "active_node_count")
	redispatch, _ := workflowContinuationNumber(payload, "redispatch_active_node_count")
	return fmt.Sprintf("progress %d/%d completed, active %d, failed %d, retryable %d, redispatch_active %d", completed, nodeCount, active, failed, retryable, redispatch)
}

func workflowContinuationCapabilities(payload map[string]any) string {
	items := []string{}
	for _, item := range []struct {
		key   string
		label string
	}{
		{key: "recovery_can_resume", label: "resume"},
		{key: "recovery_can_retry", label: "retry"},
		{key: "recovery_can_redispatch_active", label: "redispatch_active"},
		{key: "recovery_can_pause", label: "pause"},
		{key: "recovery_can_cancel", label: "cancel"},
	} {
		if workflowContinuationBool(payload, item.key) {
			items = append(items, item.label)
		}
	}
	return strings.Join(items, ",")
}

func workflowContinuationString(payload map[string]any, key string) string {
	if payload == nil {
		return ""
	}
	value, _ := payload[key].(string)
	return strings.TrimSpace(value)
}

func workflowContinuationBool(payload map[string]any, key string) bool {
	if payload == nil {
		return false
	}
	value, _ := payload[key].(bool)
	return value
}

func workflowContinuationNumber(payload map[string]any, key string) (int, bool) {
	if payload == nil {
		return 0, false
	}
	switch value := payload[key].(type) {
	case int:
		return value, true
	case int64:
		return int(value), true
	case float64:
		return int(value), true
	default:
		return 0, false
	}
}
