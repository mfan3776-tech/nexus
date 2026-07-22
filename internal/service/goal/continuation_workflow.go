// INPUT: Recent Goal workflow_changed events.
// OUTPUT: Compact Workflow recovery context for hidden Goal continuations.
// POS: Goal-loop projection that lets the lead model consume Workflow recovery facts without replaying Goal events.
package goal

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const (
	goalContinuationWorkflowEventLimit   = 20
	goalContinuationWorkflowSummaryLimit = 3
	workflowSuggestedActionSummaryLimit  = 3
	workflowSuggestedContextSummaryLimit = 2
	workflowSuggestedResponseFieldLimit  = 4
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
	if workflowContinuationFailedScriptRetry(payload) ||
		workflowContinuationRetryable(payload) ||
		workflowContinuationResumable(payload) ||
		workflowContinuationBool(payload, "recovery_can_redispatch_active") {
		return true
	}
	return workflowContinuationString(payload, "status") == string(protocol.WorkflowRunStatusFailed)
}

func workflowRecoveryToolGuidanceLine() string {
	return "Use `mcp__nexus_workflow__get_workflow_run` before recovery when details matter. Use `mcp__nexus_workflow__retry_workflow_node` for retryable nodes and `mcp__nexus_workflow__resume_workflow` for resumable runs, human checkpoints, explicit active-node redispatch, or failed-script retry. For failed scripts, pass `retry_failed_script=true` only when `recovery.suggested_actions` says `retry_failed_script`. For human checkpoints, include a `response` matching `response_fields`/`response_schema`; wait or ask if the answer is not available."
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
	workflowContinuationAppendPart(&parts, "phase", workflowContinuationFirstNonEmpty(payload, "latest_phase", "phase"))
	workflowContinuationAppendDispatchContext(&parts, payload)
	workflowContinuationAppendPart(&parts, "recovery", workflowContinuationString(payload, "recovery_state"))
	workflowContinuationAppendPart(&parts, "next", workflowContinuationString(payload, "recovery_next_action"))
	if provenance := workflowContinuationProvenance(payload); provenance != "" {
		parts = append(parts, provenance)
	}
	if actions := workflowContinuationSuggestedActions(payload); actions != "" {
		parts = append(parts, actions)
	}
	if node := workflowContinuationNode(payload); node != "" {
		parts = append(parts, node)
	}
	if progress := workflowContinuationProgress(payload); progress != "" {
		parts = append(parts, progress)
	}
	if capabilities := workflowContinuationCapabilities(payload); capabilities != "" {
		parts = append(parts, "capabilities "+capabilities)
	}
	if hints := workflowContinuationToolHints(payload); hints != "" {
		parts = append(parts, hints)
	}
	return strings.Join(parts, "; "), key
}

func workflowContinuationAppendPart(parts *[]string, label string, value string) {
	if value == "" {
		return
	}
	*parts = append(*parts, fmt.Sprintf("%s %s", label, value))
}

func workflowContinuationAppendDispatchContext(parts *[]string, payload map[string]any) {
	latestPhase := workflowContinuationString(payload, "latest_phase")
	dispatchPhase := workflowContinuationString(payload, "phase")
	if dispatchPhase != "" && latestPhase != "" && dispatchPhase != latestPhase {
		workflowContinuationAppendPart(parts, "dispatch_phase", dispatchPhase)
	}
	workflowContinuationAppendPart(parts, "agent_type", workflowContinuationFirstNonEmpty(payload, "agent_type", "workflow_agent_type"))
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

func workflowContinuationSuggestedActions(payload map[string]any) string {
	actions := workflowContinuationMaps(payload, "recovery_suggested_actions")
	if len(actions) == 0 {
		return ""
	}
	limit := len(actions)
	if limit > workflowSuggestedActionSummaryLimit {
		limit = workflowSuggestedActionSummaryLimit
	}
	items := make([]string, 0, limit+1)
	for _, action := range actions[:limit] {
		if item := workflowContinuationSuggestedAction(action); item != "" {
			items = append(items, item)
		}
	}
	if len(actions) > limit {
		items = append(items, fmt.Sprintf("+%d more", len(actions)-limit))
	}
	if len(items) == 0 {
		return ""
	}
	return "suggested_actions " + strings.Join(items, " | ")
}

func workflowContinuationSuggestedAction(action map[string]any) string {
	name := workflowContinuationFirstNonEmpty(action, "action", "tool")
	if name == "" {
		return ""
	}
	parts := []string{name}
	workflowContinuationAppendPart(&parts, "tool", workflowContinuationString(action, "tool"))
	if priority, ok := workflowContinuationNumber(action, "priority"); ok && priority > 0 {
		parts = append(parts, fmt.Sprintf("priority %d", priority))
	}
	workflowContinuationAppendPart(&parts, "kind", workflowContinuationString(action, "kind"))
	if node := workflowContinuationFirstNonEmpty(action, "node_key", "node_run_id"); node != "" {
		parts = append(parts, "node "+node)
	}
	if nodeIDs := workflowContinuationSuggestedActionNodeIDs(action); len(nodeIDs) > 0 {
		parts = append(parts, "nodes "+strings.Join(nodeIDs, ","))
	}
	workflowContinuationAppendPart(&parts, "phase", workflowContinuationString(action, "phase"))
	workflowContinuationAppendPart(&parts, "agent_type", workflowContinuationString(action, "agent_type"))
	if fields := workflowContinuationSuggestedResponseFields(action); fields != "" {
		parts = append(parts, "response_fields "+fields)
	}
	if args := workflowContinuationMap(action, "args"); len(args) > 0 {
		parts = append(parts, "args "+workflowContinuationCompactJSON(args))
	}
	if contexts := workflowContinuationSuggestedNodeContexts(action); contexts != "" {
		parts = append(parts, contexts)
	}
	return strings.Join(parts, " ")
}

func workflowContinuationProvenance(payload map[string]any) string {
	provenance := workflowContinuationMap(payload, "workflow_provenance")
	if len(provenance) == 0 {
		return ""
	}
	parts := []string{}
	workflowContinuationAppendPart(&parts, "source", workflowContinuationString(provenance, "definition_source"))
	workflowContinuationAppendPart(&parts, "file_type", workflowContinuationString(provenance, "file_source_type"))
	workflowContinuationAppendPart(&parts, "file", workflowContinuationString(provenance, "file_path"))
	workflowContinuationAppendPart(&parts, "script", workflowContinuationString(provenance, "script_path"))
	workflowContinuationAppendPart(&parts, "trace", workflowContinuationString(provenance, "trace_path"))
	trace := workflowContinuationMap(provenance, "claude_trace")
	workflowContinuationAppendPart(&parts, "claude_run", workflowContinuationString(trace, "run_id"))
	if subagentCount := workflowContinuationProvenanceSubagentCount(provenance, trace); subagentCount > 0 {
		parts = append(parts, fmt.Sprintf("subagents %d", subagentCount))
	}
	if transcriptCount := workflowContinuationProvenanceTranscriptCount(provenance, trace); transcriptCount > 0 {
		parts = append(parts, fmt.Sprintf("transcripts %d", transcriptCount))
	}
	if capabilities := workflowContinuationStringList(provenance, "capabilities"); len(capabilities) > 0 {
		parts = append(parts, "workflow_capabilities "+strings.Join(capabilities, ","))
	}
	if len(parts) == 0 {
		return ""
	}
	return "provenance " + strings.Join(parts, " ")
}

func workflowContinuationProvenanceSubagentCount(provenance map[string]any, trace map[string]any) int {
	if value, ok := workflowContinuationNumber(provenance, "subagent_count"); ok && value > 0 {
		return value
	}
	if subagents := workflowContinuationMap(trace, "subagents"); len(subagents) > 0 {
		if value, ok := workflowContinuationNumber(subagents, "agent_count"); ok && value > 0 {
			return value
		}
	}
	if value, ok := workflowContinuationNumber(trace, "agent_count"); ok && value > 0 {
		return value
	}
	return 0
}

func workflowContinuationProvenanceTranscriptCount(provenance map[string]any, trace map[string]any) int {
	if value, ok := workflowContinuationNumber(provenance, "transcript_count"); ok && value > 0 {
		return value
	}
	if subagents := workflowContinuationMap(trace, "subagents"); len(subagents) > 0 {
		if value, ok := workflowContinuationNumber(subagents, "transcript_count"); ok && value > 0 {
			return value
		}
	}
	return 0
}

func workflowContinuationSuggestedResponseFields(action map[string]any) string {
	fields := workflowContinuationMaps(action, "response_fields")
	if len(fields) == 0 {
		return ""
	}
	limit := len(fields)
	if limit > workflowSuggestedResponseFieldLimit {
		limit = workflowSuggestedResponseFieldLimit
	}
	items := make([]string, 0, limit+1)
	for _, field := range fields[:limit] {
		if item := workflowContinuationSuggestedResponseField(field); item != "" {
			items = append(items, item)
		}
	}
	if len(fields) > limit {
		items = append(items, fmt.Sprintf("+%d more", len(fields)-limit))
	}
	return strings.Join(items, ",")
}

func workflowContinuationSuggestedResponseField(field map[string]any) string {
	key := workflowContinuationString(field, "key")
	if key == "" {
		return ""
	}
	fieldType := workflowContinuationString(field, "type")
	if fieldType == "" {
		fieldType = "unknown"
	}
	item := key + ":" + fieldType
	if values := workflowContinuationStringList(field, "enum"); len(values) > 0 {
		item += "[" + strings.Join(values, "|") + "]"
	}
	if workflowContinuationBool(field, "required") {
		item += "(required)"
	}
	return item
}

func workflowContinuationSuggestedActionNodeIDs(action map[string]any) []string {
	if nodeIDs := workflowContinuationStringList(action, "node_run_ids"); len(nodeIDs) > 0 {
		return nodeIDs
	}
	return workflowContinuationStringList(action, "active_node_run_ids")
}

func workflowContinuationSuggestedNodeContexts(action map[string]any) string {
	contexts := workflowContinuationMaps(action, "node_contexts")
	if len(contexts) == 0 {
		return ""
	}
	limit := len(contexts)
	if limit > workflowSuggestedContextSummaryLimit {
		limit = workflowSuggestedContextSummaryLimit
	}
	items := make([]string, 0, limit+1)
	for _, context := range contexts[:limit] {
		if item := workflowContinuationSuggestedNodeContext(context); item != "" {
			items = append(items, item)
		}
	}
	if len(contexts) > limit {
		items = append(items, fmt.Sprintf("+%d more", len(contexts)-limit))
	}
	if len(items) == 0 {
		return ""
	}
	return "contexts [" + strings.Join(items, ", ") + "]"
}

func workflowContinuationSuggestedNodeContext(context map[string]any) string {
	name := workflowContinuationFirstNonEmpty(context, "node_key", "node_run_id")
	parts := []string{}
	if name != "" {
		parts = append(parts, name)
	}
	workflowContinuationAppendPart(&parts, "status", workflowContinuationString(context, "status"))
	workflowContinuationAppendPart(&parts, "phase", workflowContinuationString(context, "phase"))
	workflowContinuationAppendPart(&parts, "agent_type", workflowContinuationString(context, "agent_type"))
	return strings.Join(parts, " ")
}

func workflowContinuationToolHints(payload map[string]any) string {
	runID := workflowContinuationString(payload, "run_id")
	if runID == "" {
		return ""
	}
	items := []string{
		workflowContinuationToolHint(
			"inspect_tool",
			"mcp__nexus_workflow__get_workflow_run",
			map[string]any{"run_id": runID},
		),
	}
	if hint := workflowContinuationNextToolHint(payload, runID); hint != "" {
		items = append(items, hint)
	}
	return strings.Join(items, "; ")
}

func workflowContinuationNextToolHint(payload map[string]any, runID string) string {
	switch {
	case workflowContinuationFailedScriptRetry(payload):
		return workflowContinuationToolHint(
			"next_tool",
			"mcp__nexus_workflow__resume_workflow",
			map[string]any{
				"run_id":              runID,
				"retry_failed_script": true,
				"reason":              "Goal workflow recovery: retry failed workflow script",
			},
		)
	case workflowContinuationRetryable(payload):
		nodeRunID := workflowContinuationFirstString(payload, "retryable_node_run_ids")
		if nodeRunID == "" {
			nodeRunID = workflowContinuationString(payload, "node_run_id")
		}
		if nodeRunID == "" {
			return ""
		}
		return workflowContinuationToolHint(
			"next_tool",
			"mcp__nexus_workflow__retry_workflow_node",
			map[string]any{
				"run_id":      runID,
				"node_run_id": nodeRunID,
				"reason":      "Goal workflow recovery: retry retryable node",
			},
		)
	case workflowContinuationBool(payload, "recovery_can_redispatch_active"):
		return workflowContinuationToolHint(
			"next_tool",
			"mcp__nexus_workflow__resume_workflow",
			map[string]any{
				"run_id":            runID,
				"redispatch_active": true,
				"reason":            "Goal workflow recovery: redispatch active workflow nodes",
			},
		)
	case workflowContinuationResumable(payload):
		return workflowContinuationToolHint(
			"next_tool",
			"mcp__nexus_workflow__resume_workflow",
			map[string]any{
				"run_id": runID,
				"reason": "Goal workflow recovery: resume workflow run",
			},
		)
	default:
		return ""
	}
}

func workflowContinuationRetryable(payload map[string]any) bool {
	return workflowContinuationBool(payload, "recovery_can_retry") ||
		workflowContinuationString(payload, "recovery_state") == "retryable_node" ||
		workflowContinuationString(payload, "recovery_next_action") == "retry_workflow_node" ||
		workflowContinuationNumberPositive(payload, "retryable_node_count")
}

func workflowContinuationFailedScriptRetry(payload map[string]any) bool {
	return workflowContinuationString(payload, "recovery_state") == "failed_script" ||
		workflowContinuationString(payload, "recovery_next_action") == "retry_failed_script" ||
		workflowContinuationSuggestedActionExists(payload, "retry_failed_script")
}

func workflowContinuationSuggestedActionExists(payload map[string]any, actionName string) bool {
	actionName = strings.TrimSpace(actionName)
	if actionName == "" {
		return false
	}
	for _, action := range workflowContinuationMaps(payload, "recovery_suggested_actions") {
		if workflowContinuationFirstNonEmpty(action, "action", "tool") == actionName {
			return true
		}
	}
	return false
}

func workflowContinuationResumable(payload map[string]any) bool {
	return workflowContinuationBool(payload, "recovery_can_resume") ||
		workflowContinuationString(payload, "recovery_state") == "waiting_for_human" ||
		workflowContinuationString(payload, "recovery_state") == "resumable" ||
		workflowContinuationString(payload, "recovery_next_action") == "resume_workflow"
}

func workflowContinuationToolHint(label string, tool string, args map[string]any) string {
	data, err := json.Marshal(args)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%s %s args %s", label, tool, string(data))
}

func workflowContinuationString(payload map[string]any, key string) string {
	if payload == nil {
		return ""
	}
	value, _ := payload[key].(string)
	return strings.TrimSpace(value)
}

func workflowContinuationFirstNonEmpty(payload map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := workflowContinuationString(payload, key); value != "" {
			return value
		}
	}
	return ""
}

func workflowContinuationFirstString(payload map[string]any, key string) string {
	values := workflowContinuationStringList(payload, key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func workflowContinuationStringList(payload map[string]any, key string) []string {
	if payload == nil {
		return nil
	}
	switch values := payload[key].(type) {
	case []string:
		items := make([]string, 0, len(values))
		for _, value := range values {
			if item := strings.TrimSpace(value); item != "" {
				items = append(items, item)
			}
		}
		return items
	case []any:
		items := make([]string, 0, len(values))
		for _, value := range values {
			if item, ok := value.(string); ok {
				if item = strings.TrimSpace(item); item != "" {
					items = append(items, item)
				}
			}
		}
		return items
	default:
		return nil
	}
}

func workflowContinuationMap(payload map[string]any, key string) map[string]any {
	if payload == nil {
		return nil
	}
	value, _ := payload[key].(map[string]any)
	return value
}

func workflowContinuationMaps(payload map[string]any, key string) []map[string]any {
	if payload == nil {
		return nil
	}
	switch values := payload[key].(type) {
	case []map[string]any:
		items := make([]map[string]any, 0, len(values))
		for _, value := range values {
			if value != nil {
				items = append(items, value)
			}
		}
		return items
	case []any:
		items := make([]map[string]any, 0, len(values))
		for _, value := range values {
			if item, ok := value.(map[string]any); ok && item != nil {
				items = append(items, item)
			}
		}
		return items
	default:
		return nil
	}
}

func workflowContinuationBool(payload map[string]any, key string) bool {
	if payload == nil {
		return false
	}
	value, _ := payload[key].(bool)
	return value
}

func workflowContinuationNumberPositive(payload map[string]any, key string) bool {
	value, ok := workflowContinuationNumber(payload, key)
	return ok && value > 0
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

func workflowContinuationCompactJSON(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	if len(data) <= 240 {
		return string(data)
	}
	return string(data[:237]) + "..."
}
