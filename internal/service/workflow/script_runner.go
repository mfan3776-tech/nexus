package workflow

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const (
	workflowScriptTimeout       = 15 * time.Second
	workflowScriptSandboxMillis = 1000
	workflowScriptOutputLimit   = 256 * 1024
)

//go:embed runner_node_bootstrap.js
var workflowNodeBootstrap string

type workflowScriptExecutor func(context.Context, protocol.WorkflowDefinition, protocol.WorkflowRun) (workflowScriptResult, error)

type workflowScriptResult struct {
	Value         any                          `json:"value,omitempty"`
	Pending       bool                         `json:"pending,omitempty"`
	State         map[string]any               `json:"state,omitempty"`
	AgentCalls    []workflowScriptAgentCall    `json:"agent_calls,omitempty"`
	WorkflowCalls []workflowScriptWorkflowCall `json:"workflow_calls,omitempty"`
	RoomCalls     []workflowScriptRoomCall     `json:"room_calls,omitempty"`
	ToolCalls     []workflowScriptToolCall     `json:"tool_calls,omitempty"`
	HumanCalls    []workflowScriptHumanCall    `json:"human_calls,omitempty"`
	Checkpoints   []workflowScriptCheckpoint   `json:"checkpoints,omitempty"`
	Artifacts     []workflowScriptArtifact     `json:"artifacts,omitempty"`
	Logs          []workflowScriptLog          `json:"logs,omitempty"`
}

type workflowScriptAgentCall struct {
	Key                string            `json:"key,omitempty"`
	Prompt             string            `json:"prompt"`
	Label              string            `json:"label,omitempty"`
	Checkpoint         string            `json:"checkpoint,omitempty"`
	AgentType          string            `json:"agent_type,omitempty"`
	Phase              string            `json:"phase,omitempty"`
	Schema             map[string]any    `json:"schema,omitempty"`
	Metadata           map[string]string `json:"metadata_strings,omitempty"`
	StructuredMetadata map[string]any    `json:"metadata,omitempty"`
	Retry              map[string]any    `json:"retry,omitempty"`
}

type workflowScriptRoomCall struct {
	Key                string            `json:"key,omitempty"`
	Prompt             string            `json:"prompt"`
	Label              string            `json:"label,omitempty"`
	Checkpoint         string            `json:"checkpoint,omitempty"`
	Phase              string            `json:"phase,omitempty"`
	Metadata           map[string]string `json:"metadata_strings,omitempty"`
	StructuredMetadata map[string]any    `json:"metadata,omitempty"`
}

type workflowScriptToolCall struct {
	Key                string            `json:"key,omitempty"`
	Server             string            `json:"server,omitempty"`
	Name               string            `json:"name"`
	Arguments          map[string]any    `json:"arguments,omitempty"`
	Label              string            `json:"label,omitempty"`
	Checkpoint         string            `json:"checkpoint,omitempty"`
	Phase              string            `json:"phase,omitempty"`
	Metadata           map[string]string `json:"metadata_strings,omitempty"`
	StructuredMetadata map[string]any    `json:"metadata,omitempty"`
	Retry              map[string]any    `json:"retry,omitempty"`
}

type workflowScriptWorkflowCall struct {
	Key                string            `json:"key,omitempty"`
	Name               string            `json:"name,omitempty"`
	WorkflowID         string            `json:"workflow_id,omitempty"`
	ScriptPath         string            `json:"script_path,omitempty"`
	ResumeFromRunID    string            `json:"resume_from_run_id,omitempty"`
	Label              string            `json:"label,omitempty"`
	Checkpoint         string            `json:"checkpoint,omitempty"`
	Phase              string            `json:"phase,omitempty"`
	Args               any               `json:"args,omitempty"`
	Metadata           map[string]string `json:"metadata_strings,omitempty"`
	StructuredMetadata map[string]any    `json:"metadata,omitempty"`
	Retry              map[string]any    `json:"retry,omitempty"`
}

type workflowScriptHumanCall struct {
	Key                string            `json:"key,omitempty"`
	Prompt             string            `json:"prompt"`
	Label              string            `json:"label,omitempty"`
	Checkpoint         string            `json:"checkpoint,omitempty"`
	Phase              string            `json:"phase,omitempty"`
	Schema             map[string]any    `json:"schema,omitempty"`
	Metadata           map[string]string `json:"metadata_strings,omitempty"`
	StructuredMetadata map[string]any    `json:"metadata,omitempty"`
}

type workflowScriptCheckpoint struct {
	Name string `json:"name"`
	Data any    `json:"data,omitempty"`
}

type workflowScriptArtifact struct {
	Kind      string `json:"kind,omitempty"`
	Title     string `json:"title,omitempty"`
	URI       string `json:"uri,omitempty"`
	Content   string `json:"content,omitempty"`
	NodeKey   string `json:"node_key,omitempty"`
	NodeRunID string `json:"node_run_id,omitempty"`
}

type workflowScriptLog struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}

func executeWorkflowScriptWithNode(ctx context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		return workflowScriptResult{}, fmt.Errorf("workflow JS runtime requires node: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, workflowScriptTimeout)
	defer cancel()

	completedResults := workflowCompletedHelperResultsForScript(run)
	payload := map[string]any{
		"script":            definition.Script,
		"input":             run.Input,
		"args":              workflowScriptArgs(run.Input),
		"workflow":          definition,
		"run":               run,
		"node_runs":         run.NodeRuns,
		"completed_results": completedResults,
		// Legacy alias kept so older workflow scripts generated before the helper
		// result bus rename can still resume from persisted node attempts.
		"completed_agent_results": completedResults,
		"state":                   workflowScriptState(run),
		"budget":                  workflowScriptBudget(run.Input),
		"timeout_ms":              workflowScriptSandboxMillis,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return workflowScriptResult{}, err
	}

	stdout := &workflowScriptOutputBuffer{limit: workflowScriptOutputLimit}
	stderr := &workflowScriptOutputBuffer{limit: workflowScriptOutputLimit}
	command := exec.CommandContext(waitCtx, nodePath, "-e", workflowNodeBootstrap)
	command.Stdin = bytes.NewReader(encoded)
	command.Stdout = stdout
	command.Stderr = stderr
	runErr := command.Run()
	if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
		return workflowScriptResult{}, errors.New("workflow JS script timed out")
	}

	responseBody := strings.TrimSpace(stdout.String())
	var response struct {
		OK            bool                         `json:"ok"`
		Error         string                       `json:"error"`
		Value         any                          `json:"value"`
		Pending       bool                         `json:"pending"`
		State         map[string]any               `json:"state"`
		AgentCalls    []workflowScriptAgentCall    `json:"agent_calls"`
		WorkflowCalls []workflowScriptWorkflowCall `json:"workflow_calls"`
		RoomCalls     []workflowScriptRoomCall     `json:"room_calls"`
		ToolCalls     []workflowScriptToolCall     `json:"tool_calls"`
		HumanCalls    []workflowScriptHumanCall    `json:"human_calls"`
		Checkpoints   []workflowScriptCheckpoint   `json:"checkpoints"`
		Artifacts     []workflowScriptArtifact     `json:"artifacts"`
		Logs          []workflowScriptLog          `json:"logs"`
	}
	if responseBody != "" {
		if err := json.Unmarshal([]byte(responseBody), &response); err != nil {
			return workflowScriptResult{}, fmt.Errorf("workflow JS runtime returned invalid JSON: %w; stderr: %s", err, strings.TrimSpace(stderr.String()))
		}
	}
	if runErr != nil {
		if response.Error != "" {
			return workflowScriptResult{}, errors.New(response.Error)
		}
		return workflowScriptResult{}, fmt.Errorf("workflow JS runtime failed: %w; stderr: %s", runErr, strings.TrimSpace(stderr.String()))
	}
	if !response.OK {
		if response.Error != "" {
			return workflowScriptResult{}, errors.New(response.Error)
		}
		return workflowScriptResult{}, errors.New("workflow JS runtime did not complete")
	}
	return workflowScriptResult{
		Value:         response.Value,
		Pending:       response.Pending,
		State:         normalizeWorkflowScriptState(response.State),
		AgentCalls:    normalizeWorkflowScriptAgentCalls(response.AgentCalls),
		WorkflowCalls: normalizeWorkflowScriptWorkflowCalls(response.WorkflowCalls),
		RoomCalls:     normalizeWorkflowScriptRoomCalls(response.RoomCalls),
		ToolCalls:     normalizeWorkflowScriptToolCalls(response.ToolCalls),
		HumanCalls:    normalizeWorkflowScriptHumanCalls(response.HumanCalls),
		Checkpoints:   response.Checkpoints,
		Artifacts:     normalizeWorkflowScriptArtifacts(response.Artifacts),
		Logs:          response.Logs,
	}, nil
}

func workflowScriptState(run protocol.WorkflowRun) map[string]any {
	var state map[string]any
	for _, event := range run.Events {
		switch event.EventType {
		case "script_yielded", "script_completed", "script_waiting_for_human", "run_resumed":
		default:
			continue
		}
		next, ok := workflowMap(event.Payload["state"])
		if !ok || len(next) == 0 {
			continue
		}
		state = workflowScriptStateWithResumeOverrides(state, normalizeWorkflowScriptState(next))
	}
	return state
}

func workflowScriptStateWithResumeOverrides(current map[string]any, next map[string]any) map[string]any {
	if len(current) == 0 || len(next) == 0 {
		return next
	}
	currentCheckpoints, _ := workflowMap(current["__human_checkpoints"])
	nextCheckpoints, _ := workflowMap(next["__human_checkpoints"])
	if len(currentCheckpoints) == 0 || len(nextCheckpoints) == 0 {
		return next
	}
	for key, currentValue := range currentCheckpoints {
		currentItem, ok := workflowMap(currentValue)
		if !ok || !strings.EqualFold(workflowString(currentItem["status"]), "resumed") {
			continue
		}
		nextItem, ok := workflowMap(nextCheckpoints[key])
		if !ok || !strings.EqualFold(workflowString(nextItem["status"]), "waiting") {
			continue
		}
		nextCheckpoints[key] = currentItem
	}
	return next
}

func workflowScriptArgs(input map[string]any) any {
	if input == nil {
		return ""
	}
	if args, ok := input["args"]; ok {
		return args
	}
	if prompt, ok := input["prompt"].(string); ok {
		return strings.TrimSpace(prompt)
	}
	return ""
}

func workflowScriptBudget(input map[string]any) map[string]any {
	budget, _ := workflowMap(input["goal_budget"])
	total := workflowScriptBudgetInt(budget["total"])
	used := workflowScriptBudgetInt(budget["used"])
	remaining := workflowScriptBudgetInt(budget["remaining"])
	if total > 0 && remaining == 0 {
		remaining = total - used
		if remaining < 0 {
			remaining = 0
		}
	}
	return map[string]any{
		"total":     total,
		"used":      used,
		"remaining": remaining,
	}
}

func workflowScriptBudgetInt(value any) int64 {
	switch typed := value.(type) {
	case int:
		return int64(typed)
	case int64:
		return typed
	case float64:
		return int64(typed)
	case json.Number:
		if parsed, err := typed.Int64(); err == nil {
			return parsed
		}
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64); err == nil {
			return parsed
		}
	}
	return 0
}

func normalizeWorkflowScriptAgentCalls(calls []workflowScriptAgentCall) []workflowScriptAgentCall {
	result := make([]workflowScriptAgentCall, 0, len(calls))
	for _, call := range calls {
		call.Key = strings.TrimSpace(call.Key)
		call.Prompt = strings.TrimSpace(call.Prompt)
		call.Label = strings.TrimSpace(call.Label)
		call.Checkpoint = strings.TrimSpace(call.Checkpoint)
		call.AgentType = strings.TrimSpace(call.AgentType)
		call.Phase = strings.TrimSpace(call.Phase)
		call.StructuredMetadata = normalizeWorkflowScriptStructuredMetadata(call.StructuredMetadata)
		call.Metadata = normalizeWorkflowScriptStringMetadata(call.Metadata)
		if len(call.Metadata) == 0 && len(call.StructuredMetadata) > 0 {
			call.Metadata = workflowScriptStringMetadata(call.StructuredMetadata)
		}
		if len(call.StructuredMetadata) == 0 && len(call.Metadata) > 0 {
			call.StructuredMetadata = workflowScriptStructuredMetadataFromStrings(call.Metadata)
		}
		if call.Prompt == "" {
			continue
		}
		result = append(result, call)
	}
	return result
}

func normalizeWorkflowScriptWorkflowCalls(calls []workflowScriptWorkflowCall) []workflowScriptWorkflowCall {
	result := make([]workflowScriptWorkflowCall, 0, len(calls))
	for _, call := range calls {
		call.Key = strings.TrimSpace(call.Key)
		call.Name = strings.TrimLeft(strings.TrimSpace(call.Name), "/")
		call.WorkflowID = strings.TrimSpace(call.WorkflowID)
		call.ScriptPath = strings.TrimSpace(call.ScriptPath)
		call.ResumeFromRunID = strings.TrimSpace(call.ResumeFromRunID)
		call.Label = strings.TrimSpace(call.Label)
		call.Checkpoint = strings.TrimSpace(call.Checkpoint)
		call.Phase = strings.TrimSpace(call.Phase)
		call.StructuredMetadata = normalizeWorkflowScriptStructuredMetadata(call.StructuredMetadata)
		call.Metadata = normalizeWorkflowScriptStringMetadata(call.Metadata)
		if len(call.Metadata) == 0 && len(call.StructuredMetadata) > 0 {
			call.Metadata = workflowScriptStringMetadata(call.StructuredMetadata)
		}
		if len(call.StructuredMetadata) == 0 && len(call.Metadata) > 0 {
			call.StructuredMetadata = workflowScriptStructuredMetadataFromStrings(call.Metadata)
		}
		if len(call.Retry) > 0 {
			call.Retry = cloneMap(call.Retry)
		}
		if call.Name == "" && call.WorkflowID == "" && call.ScriptPath == "" && call.ResumeFromRunID == "" {
			continue
		}
		result = append(result, call)
	}
	return result
}

func normalizeWorkflowScriptRoomCalls(calls []workflowScriptRoomCall) []workflowScriptRoomCall {
	result := make([]workflowScriptRoomCall, 0, len(calls))
	for _, call := range calls {
		call.Key = strings.TrimSpace(call.Key)
		call.Prompt = strings.TrimSpace(call.Prompt)
		call.Label = strings.TrimSpace(call.Label)
		call.Checkpoint = strings.TrimSpace(call.Checkpoint)
		call.Phase = strings.TrimSpace(call.Phase)
		call.StructuredMetadata = normalizeWorkflowScriptStructuredMetadata(call.StructuredMetadata)
		call.Metadata = normalizeWorkflowScriptStringMetadata(call.Metadata)
		if len(call.Metadata) == 0 && len(call.StructuredMetadata) > 0 {
			call.Metadata = workflowScriptStringMetadata(call.StructuredMetadata)
		}
		if len(call.StructuredMetadata) == 0 && len(call.Metadata) > 0 {
			call.StructuredMetadata = workflowScriptStructuredMetadataFromStrings(call.Metadata)
		}
		if call.Prompt == "" {
			continue
		}
		result = append(result, call)
	}
	return result
}

func normalizeWorkflowScriptToolCalls(calls []workflowScriptToolCall) []workflowScriptToolCall {
	result := make([]workflowScriptToolCall, 0, len(calls))
	for _, call := range calls {
		call.Key = strings.TrimSpace(call.Key)
		call.Server = normalizeWorkflowToolServer(call.Server)
		call.Name = normalizeWorkflowToolName(call.Name)
		call.Label = strings.TrimSpace(call.Label)
		call.Checkpoint = strings.TrimSpace(call.Checkpoint)
		call.Phase = strings.TrimSpace(call.Phase)
		call.StructuredMetadata = normalizeWorkflowScriptStructuredMetadata(call.StructuredMetadata)
		call.Metadata = normalizeWorkflowScriptStringMetadata(call.Metadata)
		if len(call.Metadata) == 0 && len(call.StructuredMetadata) > 0 {
			call.Metadata = workflowScriptStringMetadata(call.StructuredMetadata)
		}
		if len(call.StructuredMetadata) == 0 && len(call.Metadata) > 0 {
			call.StructuredMetadata = workflowScriptStructuredMetadataFromStrings(call.Metadata)
		}
		if len(call.Retry) > 0 {
			call.Retry = cloneMap(call.Retry)
		}
		if len(call.Arguments) > 0 {
			call.Arguments = cloneMap(call.Arguments)
		}
		if call.Name == "" {
			continue
		}
		result = append(result, call)
	}
	return result
}

func normalizeWorkflowScriptHumanCalls(calls []workflowScriptHumanCall) []workflowScriptHumanCall {
	result := make([]workflowScriptHumanCall, 0, len(calls))
	for _, call := range calls {
		call.Key = strings.TrimSpace(call.Key)
		call.Prompt = strings.TrimSpace(call.Prompt)
		call.Label = strings.TrimSpace(call.Label)
		call.Checkpoint = strings.TrimSpace(call.Checkpoint)
		call.Phase = strings.TrimSpace(call.Phase)
		if len(call.Schema) > 0 {
			call.Schema = cloneMap(call.Schema)
		}
		call.StructuredMetadata = normalizeWorkflowScriptStructuredMetadata(call.StructuredMetadata)
		call.Metadata = normalizeWorkflowScriptStringMetadata(call.Metadata)
		if len(call.Metadata) == 0 && len(call.StructuredMetadata) > 0 {
			call.Metadata = workflowScriptStringMetadata(call.StructuredMetadata)
		}
		if len(call.StructuredMetadata) == 0 && len(call.Metadata) > 0 {
			call.StructuredMetadata = workflowScriptStructuredMetadataFromStrings(call.Metadata)
		}
		if call.Key == "" || call.Prompt == "" {
			continue
		}
		result = append(result, call)
	}
	return result
}

func normalizeWorkflowScriptStringMetadata(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	metadata := make(map[string]string, len(input))
	for key, value := range input {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		metadata[key] = value
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}

func normalizeWorkflowScriptStructuredMetadata(input map[string]any) map[string]any {
	if len(input) == 0 {
		return nil
	}
	metadata := make(map[string]any, len(input))
	for key, value := range input {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		normalized, ok := normalizeWorkflowScriptMetadataValue(value)
		if !ok {
			continue
		}
		metadata[key] = normalized
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}

func normalizeWorkflowScriptState(input map[string]any) map[string]any {
	if len(input) == 0 {
		return nil
	}
	state := make(map[string]any, len(input))
	for key, value := range input {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		normalized, ok := normalizeWorkflowScriptMetadataValue(value)
		if ok {
			state[key] = normalized
		}
	}
	if len(state) == 0 {
		return nil
	}
	return state
}

func normalizeWorkflowScriptMetadataValue(value any) (any, bool) {
	switch typed := value.(type) {
	case nil:
		return nil, false
	case string:
		trimmed := strings.TrimSpace(typed)
		if trimmed == "" {
			return nil, false
		}
		return trimmed, true
	case []any:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			normalized, ok := normalizeWorkflowScriptMetadataValue(item)
			if ok {
				result = append(result, normalized)
			}
		}
		return result, len(result) > 0
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			key = strings.TrimSpace(key)
			if key == "" {
				continue
			}
			normalized, ok := normalizeWorkflowScriptMetadataValue(item)
			if ok {
				result[key] = normalized
			}
		}
		return result, len(result) > 0
	case bool, float64, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return typed, true
	default:
		text := workflowString(typed)
		if text == "" {
			return nil, false
		}
		return text, true
	}
}

func workflowScriptStructuredMetadataFromStrings(input map[string]string) map[string]any {
	if len(input) == 0 {
		return nil
	}
	metadata := make(map[string]any, len(input))
	for key, value := range input {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key != "" && value != "" {
			metadata[key] = value
		}
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}

func workflowScriptStringMetadata(input map[string]any) map[string]string {
	if len(input) == 0 {
		return nil
	}
	metadata := make(map[string]string, len(input))
	for key, value := range input {
		key = strings.TrimSpace(key)
		text := workflowScriptMetadataStringValue(value)
		if key != "" && text != "" {
			metadata[key] = text
		}
	}
	if len(metadata) == 0 {
		return nil
	}
	return metadata
}

func workflowScriptMetadataStringValue(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(typed)
	case []any:
		parts := make([]string, 0, len(typed))
		for _, item := range typed {
			text := workflowScriptMetadataStringValue(item)
			if text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, ",")
	case []string:
		parts := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := strings.TrimSpace(item); text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, ",")
	default:
		if encoded, err := json.Marshal(typed); err == nil {
			text := strings.TrimSpace(string(encoded))
			if strings.HasPrefix(text, `"`) && strings.HasSuffix(text, `"`) {
				var decoded string
				if err := json.Unmarshal([]byte(text), &decoded); err == nil {
					return strings.TrimSpace(decoded)
				}
			}
			if text != "" && text != "null" {
				return text
			}
		}
		return workflowString(typed)
	}
}

func normalizeWorkflowScriptArtifacts(artifacts []workflowScriptArtifact) []workflowScriptArtifact {
	result := make([]workflowScriptArtifact, 0, len(artifacts))
	for _, artifact := range artifacts {
		artifact.Kind = strings.TrimSpace(artifact.Kind)
		if artifact.Kind == "" {
			artifact.Kind = "text"
		}
		artifact.Title = strings.TrimSpace(artifact.Title)
		if artifact.Title == "" {
			artifact.Title = "Workflow artifact"
		}
		artifact.URI = strings.TrimSpace(artifact.URI)
		artifact.NodeKey = strings.TrimSpace(artifact.NodeKey)
		artifact.NodeRunID = strings.TrimSpace(artifact.NodeRunID)
		if artifact.URI == "" && strings.TrimSpace(artifact.Content) == "" {
			continue
		}
		result = append(result, artifact)
	}
	return result
}

type workflowHelperResultState struct {
	nodeRun protocol.WorkflowNodeRun
	value   any
	ready   bool
}

func workflowCompletedHelperResults(run protocol.WorkflowRun) map[string]any {
	states := workflowCompletedHelperResultStates(run)
	results := map[string]any{}
	for callKey, state := range states {
		if state.ready {
			results[callKey] = state.value
		}
	}
	if len(results) == 0 {
		return nil
	}
	return results
}

func workflowCompletedHelperResultsForScript(run protocol.WorkflowRun) map[string]any {
	states := workflowCompletedHelperResultStates(run)
	results := map[string]any{}
	for callKey, state := range states {
		if !state.ready {
			continue
		}
		results[callKey] = map[string]any{
			"__nexus_workflow_result":       true,
			"__nexus_workflow_agent_result": true,
			"status":                        string(state.nodeRun.Status),
			"value":                         state.value,
			"error":                         strings.TrimSpace(state.nodeRun.Error),
			"node_run_id":                   strings.TrimSpace(state.nodeRun.NodeRunID),
			"node_key":                      strings.TrimSpace(state.nodeRun.NodeKey),
			"executor_type":                 string(state.nodeRun.ExecutorType),
			"attempt":                       state.nodeRun.Attempt,
		}
	}
	if len(results) == 0 {
		return nil
	}
	return results
}

func workflowCompletedHelperResultsForRun(run protocol.WorkflowRun) map[string]protocol.WorkflowRunCompletedResult {
	states := workflowCompletedHelperResultStates(run)
	results := map[string]protocol.WorkflowRunCompletedResult{}
	for callKey, state := range states {
		if !state.ready {
			continue
		}
		results[callKey] = protocol.WorkflowRunCompletedResult{
			CallKey:      callKey,
			NodeRunID:    strings.TrimSpace(state.nodeRun.NodeRunID),
			NodeKey:      strings.TrimSpace(state.nodeRun.NodeKey),
			Status:       state.nodeRun.Status,
			ExecutorType: state.nodeRun.ExecutorType,
			Attempt:      state.nodeRun.Attempt,
			Value:        state.value,
			Error:        strings.TrimSpace(state.nodeRun.Error),
		}
	}
	if len(results) == 0 {
		return nil
	}
	return results
}

func workflowCompletedHelperResultStates(run protocol.WorkflowRun) map[string]workflowHelperResultState {
	states := map[string]workflowHelperResultState{}
	for _, nodeRun := range run.NodeRuns {
		callKey := workflowNodeRunCallKey(nodeRun)
		if callKey == "" {
			continue
		}
		state, exists := states[callKey]
		if exists && !workflowNodeRunNewer(nodeRun, state.nodeRun) {
			continue
		}
		next := workflowHelperResultState{nodeRun: nodeRun}
		switch nodeRun.Status {
		case protocol.WorkflowNodeRunStatusSucceeded:
			next.value = workflowNodeRunResultValue(nodeRun)
			next.ready = true
		case protocol.WorkflowNodeRunStatusFailed,
			protocol.WorkflowNodeRunStatusCancelled,
			protocol.WorkflowNodeRunStatusSkipped:
			next.value = workflowNodeRunTerminalResultValue(nodeRun)
			next.ready = true
		}
		states[callKey] = next
	}
	return states
}

func workflowNodeRunCallKey(nodeRun protocol.WorkflowNodeRun) string {
	for _, source := range []map[string]any{nodeRun.Input, nodeRun.Output} {
		if source == nil {
			continue
		}
		if value := workflowFirstNonEmpty(
			workflowString(source["call_key"]),
			workflowString(source["workflow_call_key"]),
		); value != "" {
			return value
		}
	}
	return ""
}

func workflowNodeRunNewer(candidate protocol.WorkflowNodeRun, current protocol.WorkflowNodeRun) bool {
	if candidate.Attempt != current.Attempt {
		return candidate.Attempt > current.Attempt
	}
	if !candidate.CreatedAt.Equal(current.CreatedAt) {
		return candidate.CreatedAt.After(current.CreatedAt)
	}
	return candidate.NodeRunID > current.NodeRunID
}

func workflowNodeRunResultValue(nodeRun protocol.WorkflowNodeRun) any {
	if patch, ok := workflowNodeRunPatchValue(nodeRun); ok {
		return patch
	}
	if structured, ok := workflowNodeRunStructuredContentValue(nodeRun); ok {
		return structured
	}
	if len(nodeRun.Output) > 0 {
		return cloneMap(nodeRun.Output)
	}
	return map[string]any{"status": "succeeded"}
}

func workflowNodeRunPatchValue(nodeRun protocol.WorkflowNodeRun) (map[string]any, bool) {
	if patch, ok := workflowMap(nodeRun.Output["patch"]); ok && len(patch) > 0 {
		return cloneMap(patch), true
	}
	return nil, false
}

func workflowNodeRunTerminalResultValue(nodeRun protocol.WorkflowNodeRun) map[string]any {
	status := string(nodeRun.Status)
	if patch, ok := workflowNodeRunPatchValue(nodeRun); ok {
		if workflowString(patch["status"]) == "" {
			patch["status"] = status
		}
		if workflowString(patch["error"]) == "" && strings.TrimSpace(nodeRun.Error) != "" {
			patch["error"] = strings.TrimSpace(nodeRun.Error)
		}
		return patch
	}
	result := map[string]any{}
	if len(nodeRun.Output) > 0 {
		result = cloneMap(nodeRun.Output)
	}
	result["status"] = status
	if err := strings.TrimSpace(nodeRun.Error); err != "" {
		result["error"] = err
	}
	return result
}

func workflowNodeRunStructuredContentValue(nodeRun protocol.WorkflowNodeRun) (any, bool) {
	content := strings.TrimSpace(workflowString(nodeRun.Output["content"]))
	if content == "" {
		return nil, false
	}
	for _, candidate := range []string{content, workflowJSONFenceContent(content)} {
		candidate = strings.TrimSpace(candidate)
		if candidate == "" {
			continue
		}
		var decoded any
		if err := json.Unmarshal([]byte(candidate), &decoded); err != nil {
			continue
		}
		switch decoded.(type) {
		case map[string]any, []any:
			return decoded, true
		default:
			return nil, false
		}
	}
	return nil, false
}

func workflowJSONFenceContent(content string) string {
	lines := strings.Split(strings.TrimSpace(content), "\n")
	if len(lines) < 3 || !strings.HasPrefix(strings.TrimSpace(lines[0]), "```") {
		return ""
	}
	fenceInfo := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(lines[0]), "```"))
	if fenceInfo != "" && !strings.EqualFold(fenceInfo, "json") {
		return ""
	}
	for index := len(lines) - 1; index > 0; index-- {
		if strings.TrimSpace(lines[index]) == "```" {
			return strings.Join(lines[1:index], "\n")
		}
	}
	return ""
}

type workflowScriptOutputBuffer struct {
	buffer    bytes.Buffer
	limit     int
	truncated int
}

func (b *workflowScriptOutputBuffer) Write(payload []byte) (int, error) {
	if b.limit <= 0 {
		return len(payload), nil
	}
	remaining := b.limit - b.buffer.Len()
	if remaining > 0 {
		writeLen := len(payload)
		if writeLen > remaining {
			writeLen = remaining
		}
		_, _ = b.buffer.Write(payload[:writeLen])
		if writeLen < len(payload) {
			b.truncated += len(payload) - writeLen
		}
	} else {
		b.truncated += len(payload)
	}
	return len(payload), nil
}

func (b *workflowScriptOutputBuffer) String() string {
	result := b.buffer.String()
	if b.truncated > 0 {
		result += fmt.Sprintf("\n\n[output truncated: %d bytes omitted]", b.truncated)
	}
	return result
}
