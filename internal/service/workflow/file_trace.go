package workflow

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const claudeWorkflowSubagentSummaryLimit = 512

func (s *Service) definitionFromClaudeWorkflowTraceFile(path string, ownerUserID string) (protocol.WorkflowDefinition, bool, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return protocol.WorkflowDefinition{}, false, err
	}
	var trace map[string]any
	if err := json.Unmarshal(body, &trace); err != nil {
		return protocol.WorkflowDefinition{}, false, nil
	}
	script := workflowString(trace["script"])
	if script == "" {
		return protocol.WorkflowDefinition{}, false, nil
	}
	scriptPath := workflowString(trace["scriptPath"])
	sourcePath := path
	if scriptPath != "" {
		if currentScript, err := os.ReadFile(scriptPath); err == nil && strings.TrimSpace(string(currentScript)) != "" {
			script = string(currentScript)
			sourcePath = scriptPath
		}
	}
	identityPath := workflowFirstNonEmpty(scriptPath, path)
	meta := workflowFileMeta(script)
	baseName := strings.TrimSuffix(filepath.Base(identityPath), filepath.Ext(identityPath))
	name := normalizeSlug(workflowFirstNonEmpty(meta["name"], workflowString(trace["workflowName"]), baseName))
	title := workflowFirstNonEmpty(meta["name"], workflowString(trace["workflowName"]), name)
	description := workflowFirstNonEmpty(meta["description"], workflowString(trace["summary"]), meta["whenToUse"])
	now := s.nowFn()
	metadata := map[string]any{
		"source":           "file",
		"file_source_type": "claude_project_run_trace",
		"file_path":        sourcePath,
		"trace_path":       path,
	}
	if scriptPath != "" {
		metadata["source_script_path"] = scriptPath
	}
	if whenToUse := strings.TrimSpace(meta["whenToUse"]); whenToUse != "" {
		metadata["when_to_use"] = whenToUse
	}
	if phases := workflowFirstNonNil(workflowFilePhases(script), trace["phases"]); phases != nil {
		metadata["phases"] = phases
	}
	if traceMetadata := claudeWorkflowTraceMetadata(path, trace); len(traceMetadata) > 0 {
		metadata["claude_run_trace"] = traceMetadata
	}
	commandEnabled := !reservedWorkflowCommandName(name)
	commandName := name
	if !commandEnabled {
		commandName = ""
	}
	if aliases := workflowFileCommandAliases(identityPath, commandName); len(aliases) > 0 {
		metadata["command_aliases"] = workflowCommandAliasesMetadata(aliases)
	}
	return protocol.WorkflowDefinition{
		WorkflowID:     workflowFileID(identityPath),
		OwnerUserID:    strings.TrimSpace(ownerUserID),
		Scope:          "user",
		Name:           name,
		Title:          title,
		Description:    description,
		CommandName:    commandName,
		CommandEnabled: commandEnabled,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         script,
		Metadata:       metadata,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, true, nil
}

func claudeWorkflowTraceMetadata(path string, trace map[string]any) map[string]any {
	metadata := map[string]any{}
	for _, key := range []string{
		"runId",
		"workflowName",
		"scriptPath",
		"status",
		"summary",
		"timestamp",
		"defaultModel",
		"error",
	} {
		if value := workflowString(trace[key]); value != "" {
			metadata[claudeWorkflowTraceMetadataKey(key)] = value
		}
	}
	for _, key := range []string{"args", "result", "workflowProgress"} {
		if value, exists := trace[key]; exists && value != nil {
			metadata[claudeWorkflowTraceMetadataKey(key)] = value
		}
	}
	for _, key := range []string{
		"startTime",
		"durationMs",
		"agentCount",
		"totalTokens",
		"totalToolCalls",
	} {
		if value, exists := trace[key]; exists && value != nil {
			metadata[claudeWorkflowTraceMetadataKey(key)] = value
		}
	}
	if logs, ok := trace["logs"].([]any); ok {
		metadata["logs_count"] = len(logs)
	}
	if subagents := claudeWorkflowSubagentTraceMetadata(path, trace); len(subagents) > 0 {
		metadata["subagents"] = subagents
	}
	return metadata
}

func claudeWorkflowTraceMetadataKey(key string) string {
	var builder strings.Builder
	for index, r := range key {
		if r >= 'A' && r <= 'Z' {
			if index > 0 {
				builder.WriteByte('_')
			}
			builder.WriteRune(r + ('a' - 'A'))
			continue
		}
		builder.WriteRune(r)
	}
	return builder.String()
}

func claudeWorkflowSubagentTraceMetadata(tracePath string, trace map[string]any) map[string]any {
	runID := workflowString(trace["runId"])
	if runID == "" {
		return nil
	}
	dir := filepath.Join(filepath.Dir(filepath.Dir(tracePath)), "subagents", "workflows", runID)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	agentsByID := map[string]map[string]any{}
	agentTypes := map[string]int{}
	var metaCount int
	var transcriptCount int
	var maxSpawnDepth int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		switch {
		case strings.HasSuffix(entry.Name(), ".meta.json"):
			agentID := strings.TrimSuffix(entry.Name(), ".meta.json")
			if agentID == "" {
				continue
			}
			meta, ok := claudeWorkflowSubagentMeta(path)
			if !ok {
				continue
			}
			metaCount++
			agent := claudeWorkflowSubagentSummaryForID(agentsByID, agentID)
			agent["agent_id"] = agentID
			agent["meta_path"] = path
			if agentType := workflowString(meta["agentType"]); agentType != "" {
				agent["agent_type"] = agentType
				agentTypes[agentType]++
			}
			if spawnDepth := workflowTraceInt(meta["spawnDepth"]); spawnDepth > 0 {
				agent["spawn_depth"] = spawnDepth
				if spawnDepth > maxSpawnDepth {
					maxSpawnDepth = spawnDepth
				}
			}
		case strings.HasSuffix(entry.Name(), ".jsonl"):
			agentID := strings.TrimSuffix(entry.Name(), ".jsonl")
			if agentID == "" {
				continue
			}
			transcriptCount++
			agent := claudeWorkflowSubagentSummaryForID(agentsByID, agentID)
			agent["agent_id"] = agentID
			agent["transcript_path"] = path
			for key, value := range claudeWorkflowSubagentTranscriptSummary(path) {
				agent[key] = value
			}
		}
	}
	agentIDs := make([]string, 0, len(agentsByID))
	for agentID := range agentsByID {
		agentIDs = append(agentIDs, agentID)
	}
	sort.Strings(agentIDs)
	agents := make([]any, 0, min(len(agentIDs), claudeWorkflowSubagentSummaryLimit))
	aggregate := map[string]any{
		"directory":        dir,
		"agent_count":      len(agentIDs),
		"meta_count":       metaCount,
		"transcript_count": transcriptCount,
		"agent_types":      agentTypes,
		"max_spawn_depth":  maxSpawnDepth,
	}
	var messageCount int64
	var assistantMessageCount int64
	var userMessageCount int64
	var attachmentMessageCount int64
	var toolUseEventCount int64
	var toolUseBlockCount int64
	var toolResultBlockCount int64
	var inputTokens int64
	var outputTokens int64
	var cacheReadInputTokens int64
	var cacheCreationInputTokens int64
	var firstTimestamp string
	var lastTimestamp string
	for index, agentID := range agentIDs {
		agent := agentsByID[agentID]
		messageCount += workflowTraceInt(agent["message_count"])
		assistantMessageCount += workflowTraceInt(agent["assistant_message_count"])
		userMessageCount += workflowTraceInt(agent["user_message_count"])
		attachmentMessageCount += workflowTraceInt(agent["attachment_message_count"])
		toolUseEventCount += workflowTraceInt(agent["tool_use_event_count"])
		toolUseBlockCount += workflowTraceInt(agent["tool_use_block_count"])
		toolResultBlockCount += workflowTraceInt(agent["tool_result_block_count"])
		inputTokens += workflowTraceInt(agent["input_tokens"])
		outputTokens += workflowTraceInt(agent["output_tokens"])
		cacheReadInputTokens += workflowTraceInt(agent["cache_read_input_tokens"])
		cacheCreationInputTokens += workflowTraceInt(agent["cache_creation_input_tokens"])
		firstTimestamp = workflowEarlierTimestamp(firstTimestamp, workflowString(agent["first_timestamp"]))
		lastTimestamp = workflowLaterTimestamp(lastTimestamp, workflowString(agent["last_timestamp"]))
		if index < claudeWorkflowSubagentSummaryLimit {
			agents = append(agents, agent)
		}
	}
	aggregate["message_count"] = messageCount
	aggregate["assistant_message_count"] = assistantMessageCount
	aggregate["user_message_count"] = userMessageCount
	aggregate["attachment_message_count"] = attachmentMessageCount
	aggregate["tool_use_event_count"] = toolUseEventCount
	aggregate["tool_use_block_count"] = toolUseBlockCount
	aggregate["tool_result_block_count"] = toolResultBlockCount
	aggregate["input_tokens"] = inputTokens
	aggregate["output_tokens"] = outputTokens
	aggregate["cache_read_input_tokens"] = cacheReadInputTokens
	aggregate["cache_creation_input_tokens"] = cacheCreationInputTokens
	if firstTimestamp != "" {
		aggregate["first_timestamp"] = firstTimestamp
	}
	if lastTimestamp != "" {
		aggregate["last_timestamp"] = lastTimestamp
	}
	if len(agents) > 0 {
		aggregate["agents"] = agents
		aggregate["summarized_agent_count"] = len(agents)
	}
	if len(agentIDs) > len(agents) {
		aggregate["agents_truncated"] = true
	}
	return aggregate
}

func claudeWorkflowSubagentSummaryForID(items map[string]map[string]any, agentID string) map[string]any {
	if item, exists := items[agentID]; exists {
		return item
	}
	item := map[string]any{"agent_id": agentID}
	items[agentID] = item
	return item
}

func claudeWorkflowSubagentMeta(path string) (map[string]any, bool) {
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	var meta map[string]any
	if err := json.Unmarshal(body, &meta); err != nil {
		return nil, false
	}
	return meta, true
}

func claudeWorkflowSubagentTranscriptSummary(path string) map[string]any {
	summary := map[string]any{}
	if info, err := os.Stat(path); err == nil {
		summary["transcript_size_bytes"] = info.Size()
		summary["transcript_mod_time"] = info.ModTime().UTC().Format("2006-01-02T15:04:05Z07:00")
	}
	file, err := os.Open(path)
	if err != nil {
		summary["transcript_error"] = err.Error()
		return summary
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	stopReasons := map[string]int{}
	var messageCount int64
	var assistantMessageCount int64
	var userMessageCount int64
	var attachmentMessageCount int64
	var toolUseEventCount int64
	var toolUseBlockCount int64
	var toolResultBlockCount int64
	var inputTokens int64
	var outputTokens int64
	var cacheReadInputTokens int64
	var cacheCreationInputTokens int64
	var firstTimestamp string
	var lastTimestamp string
	for {
		var item map[string]any
		err := decoder.Decode(&item)
		if err == io.EOF {
			break
		}
		if err != nil {
			summary["transcript_error"] = err.Error()
			break
		}
		messageCount++
		timestamp := workflowString(item["timestamp"])
		firstTimestamp = workflowEarlierTimestamp(firstTimestamp, timestamp)
		lastTimestamp = workflowLaterTimestamp(lastTimestamp, timestamp)
		switch workflowString(item["type"]) {
		case "assistant":
			assistantMessageCount++
		case "user":
			userMessageCount++
		case "attachment":
			attachmentMessageCount++
		case "tool_use":
			toolUseEventCount++
		}
		message, _ := workflowMap(item["message"])
		if stopReason := workflowString(message["stop_reason"]); stopReason != "" {
			stopReasons[stopReason]++
		}
		if usage, ok := workflowMap(message["usage"]); ok {
			inputTokens += workflowTraceInt(usage["input_tokens"])
			outputTokens += workflowTraceInt(usage["output_tokens"])
			cacheReadInputTokens += workflowTraceInt(usage["cache_read_input_tokens"])
			cacheCreationInputTokens += workflowTraceInt(usage["cache_creation_input_tokens"])
		}
		for _, block := range workflowTraceContentBlocks(message["content"]) {
			switch workflowString(block["type"]) {
			case "tool_use":
				toolUseBlockCount++
			case "tool_result":
				toolResultBlockCount++
			}
		}
	}
	summary["message_count"] = messageCount
	summary["assistant_message_count"] = assistantMessageCount
	summary["user_message_count"] = userMessageCount
	summary["attachment_message_count"] = attachmentMessageCount
	summary["tool_use_event_count"] = toolUseEventCount
	summary["tool_use_block_count"] = toolUseBlockCount
	summary["tool_result_block_count"] = toolResultBlockCount
	summary["input_tokens"] = inputTokens
	summary["output_tokens"] = outputTokens
	summary["cache_read_input_tokens"] = cacheReadInputTokens
	summary["cache_creation_input_tokens"] = cacheCreationInputTokens
	if firstTimestamp != "" {
		summary["first_timestamp"] = firstTimestamp
	}
	if lastTimestamp != "" {
		summary["last_timestamp"] = lastTimestamp
	}
	if len(stopReasons) > 0 {
		summary["stop_reasons"] = stopReasons
	}
	return summary
}

func workflowTraceContentBlocks(value any) []map[string]any {
	values, ok := value.([]any)
	if !ok {
		return nil
	}
	blocks := make([]map[string]any, 0, len(values))
	for _, item := range values {
		block, ok := workflowMap(item)
		if !ok {
			continue
		}
		blocks = append(blocks, block)
	}
	return blocks
}

func workflowTraceInt(value any) int64 {
	switch typed := value.(type) {
	case nil:
		return 0
	case int:
		return int64(typed)
	case int64:
		return typed
	case float64:
		return int64(typed)
	case json.Number:
		number, _ := typed.Int64()
		return number
	default:
		return 0
	}
}

func workflowEarlierTimestamp(current string, candidate string) string {
	candidate = strings.TrimSpace(candidate)
	if candidate == "" {
		return current
	}
	if current == "" || candidate < current {
		return candidate
	}
	return current
}

func workflowLaterTimestamp(current string, candidate string) string {
	candidate = strings.TrimSpace(candidate)
	if candidate == "" {
		return current
	}
	if current == "" || candidate > current {
		return candidate
	}
	return current
}
