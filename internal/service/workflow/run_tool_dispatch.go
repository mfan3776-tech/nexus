package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func (s *Service) dispatchWorkflowToolCalls(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	calls []workflowScriptToolCall,
	options workflowDispatchOptions,
	resumeSource string,
	autoResume bool,
) (*protocol.WorkflowRun, error) {
	if len(calls) == 0 {
		return &run, nil
	}
	current := run
	usedNodeRuns := map[string]struct{}{}
	dispatched := false
	for index, call := range calls {
		selected, selectedTracked := workflowTrackedToolCallNodeRun(current.NodeRuns, call.Key, usedNodeRuns)
		nextRun := current
		redispatchSource := ""
		if resumeSource != "" {
			redispatchSource = resumeSource
		}
		if selectedTracked {
			if !workflowToolCallRedispatchable(current.Events, selected, options) {
				continue
			}
		} else {
			var err error
			selected, nextRun, err = s.nodeRunForToolCall(ctx, current, call, usedNodeRuns, index)
			if err != nil {
				return s.recordRunDispatchFailure(ctx, current, err)
			}
		}
		current = nextRun
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		updatedRun, err := s.dispatchWorkflowNodeToolCall(ctx, definition, current, selected, call, index, redispatchSource)
		dispatched = true
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	if autoResume && dispatched && workflowRunStatusAutoResumable(current.Status) {
		resumedRun, err := s.resumeWorkflowRunUnlocked(ctx, current.OwnerUserID, current.RunID, workflowResumeOptions{
			ResumeEvent: &workflowResumeEvent{Source: "workflow_tool_call_completed"},
		})
		if err != nil {
			return resumedRun, err
		}
		if resumedRun != nil {
			current = *resumedRun
		}
	}
	return &current, nil
}

func workflowToolCallsMayDispatch(run protocol.WorkflowRun, calls []workflowScriptToolCall, options workflowDispatchOptions) bool {
	usedNodeRuns := map[string]struct{}{}
	for _, call := range calls {
		selected, selectedTracked := workflowTrackedToolCallNodeRun(run.NodeRuns, call.Key, usedNodeRuns)
		if !selectedTracked {
			return true
		}
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		if workflowToolCallRedispatchable(run.Events, selected, options) {
			return true
		}
	}
	return false
}

func workflowToolCallRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun, options workflowDispatchOptions) bool {
	if options.RedispatchActiveCalls && workflowToolNodeRunStartupRedispatchable(events, nodeRun) {
		return true
	}
	return options.RedispatchMissingTasks && workflowToolNodeRunMissingResultRedispatchable(events, nodeRun)
}

func workflowToolNodeRunStartupRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun) bool {
	if workflowToolNodeRunHasRedispatch(events, nodeRun.NodeRunID) {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending, protocol.WorkflowNodeRunStatusRunning:
		return true
	default:
		return false
	}
}

func workflowToolNodeRunMissingResultRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun) bool {
	if workflowToolNodeRunHasRedispatch(events, nodeRun.NodeRunID) {
		return false
	}
	if workflowToolNodeRunCompleted(events, nodeRun.NodeRunID) {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending, protocol.WorkflowNodeRunStatusRunning:
		return true
	default:
		return false
	}
}

func workflowToolNodeRunHasRedispatch(events []protocol.WorkflowEvent, nodeRunID string) bool {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return false
	}
	for _, event := range events {
		if workflowString(event.Payload["node_run_id"]) != nodeRunID {
			continue
		}
		if event.EventType == "workflow_tool_call_started" && workflowString(event.Payload["redispatch_source"]) != "" {
			return true
		}
	}
	return false
}

func workflowToolNodeRunCompleted(events []protocol.WorkflowEvent, nodeRunID string) bool {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return false
	}
	for _, event := range events {
		if workflowString(event.Payload["node_run_id"]) != nodeRunID {
			continue
		}
		switch event.EventType {
		case "workflow_tool_call_succeeded", "workflow_tool_call_failed":
			return true
		}
	}
	return false
}

func (s *Service) dispatchWorkflowNodeToolCall(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptToolCall,
	callIndex int,
	redispatchSource string,
) (*protocol.WorkflowRun, error) {
	nodeRun = workflowNodeRunWithToolCallInput(nodeRun, call)
	persistedRun, err := s.repo.UpdateNodeRunInput(ctx, run.OwnerUserID, run.RunID, nodeRun.NodeRunID, nodeRun.Input)
	if err != nil {
		return nil, err
	}
	if persistedRun != nil {
		run = *persistedRun
		if persistedNodeRun, ok := findWorkflowNodeRunByID(run.NodeRuns, nodeRun.NodeRunID); ok {
			nodeRun = persistedNodeRun
		}
	}
	startedRun, err := s.recordWorkflowToolCallStarted(ctx, run, nodeRun, call, callIndex, redispatchSource)
	if err != nil {
		return nil, err
	}
	if startedRun != nil {
		run = *startedRun
	}
	if s.toolRunner == nil {
		return s.recordWorkflowToolCallResult(ctx, definition, run, nodeRun, call, callIndex, ToolResponse{}, errors.New("workflow tool runner is not configured"))
	}
	response, runErr := s.toolRunner(ctx, workflowToolRequest(definition, run, nodeRun, call))
	return s.recordWorkflowToolCallResult(ctx, definition, run, nodeRun, call, callIndex, response, runErr)
}

func (s *Service) recordWorkflowToolCallStarted(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptToolCall,
	callIndex int,
	redispatchSource string,
) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	payload := map[string]any{
		"node_run_id": nodeRun.NodeRunID,
		"node_key":    nodeRun.NodeKey,
		"call_key":    call.Key,
		"call_index":  callIndex,
		"server":      workflowToolCallServer(call),
		"name":        workflowToolCallName(call),
		"label":       call.Label,
		"checkpoint":  call.Checkpoint,
	}
	if redispatchSource != "" {
		payload["redispatch_source"] = redispatchSource
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: "workflow_tool_call_started",
		Message:   "Workflow tool call started.",
		Payload:   payload,
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateNodeRunStatusGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		protocol.WorkflowNodeRunStatusRunning,
		"",
		&now,
		nil,
		protocol.WorkflowRunStatusRunning,
		nil,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if updatedRun != nil {
		s.notifyWorkflowNodeRunChanged(ctx, "workflow_tool_call_started", *updatedRun, nodeRun)
	}
	return updatedRun, err
}

func (s *Service) recordWorkflowToolCallResult(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptToolCall,
	callIndex int,
	response ToolResponse,
	cause error,
) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	status := protocol.WorkflowNodeRunStatusSucceeded
	errorMessage := ""
	if cause != nil || response.IsError {
		status = protocol.WorkflowNodeRunStatusFailed
		errorMessage = workflowToolCallErrorMessage(response, cause)
	}
	output := workflowToolNodeOutput(call, response, status, errorMessage)
	eventType := "workflow_tool_call_succeeded"
	message := "Workflow tool call completed."
	if status == protocol.WorkflowNodeRunStatusFailed {
		eventType = "workflow_tool_call_failed"
		message = "Workflow tool call failed."
	}
	payload := map[string]any{
		"node_run_id": nodeRun.NodeRunID,
		"node_key":    nodeRun.NodeKey,
		"call_key":    call.Key,
		"call_index":  callIndex,
		"server":      workflowToolCallServer(call),
		"name":        workflowToolCallName(call),
		"label":       call.Label,
		"checkpoint":  call.Checkpoint,
		"status":      string(status),
	}
	if retryOfNodeRunID := workflowNodeRunRetryOfNodeRunID(nodeRun); retryOfNodeRunID != "" {
		payload["retry_of_node_run_id"] = retryOfNodeRunID
	}
	if errorMessage != "" {
		payload["error"] = errorMessage
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: eventType,
		Message:   message,
		Payload:   payload,
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateNodeRunResultGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		status,
		errorMessage,
		output,
		&now,
		&now,
		workflowRunStatusAfterToolNodeUpdate(run.Status),
		nil,
		event,
		workflowRunTransitionGuard(
			run,
			protocol.WorkflowRunStatusQueued,
			protocol.WorkflowRunStatusRunning,
			protocol.WorkflowRunStatusPaused,
		),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if updatedRun != nil {
		updatedNodeRun := nodeRun
		if candidate, ok := findWorkflowNodeRunByID(updatedRun.NodeRuns, nodeRun.NodeRunID); ok {
			updatedNodeRun = candidate
		}
		s.notifyWorkflowNodeRunChanged(ctx, eventType, *updatedRun, updatedNodeRun)
		if workflowRunStatusAutoResumable(updatedRun.Status) &&
			workflowNodeRunStatusRetryable(updatedNodeRun.Status) &&
			workflowNodeRunAutoRetryAllowed(updatedNodeRun) {
			retriedRun, retryErr := s.RetryNodeRun(ctx, run.RunID, updatedNodeRun.NodeRunID, protocol.RetryWorkflowNodeRunRequest{
				OwnerUserID: run.OwnerUserID,
				Reason:      "Automatic retry from workflow retry policy.",
			})
			if retryErr != nil {
				return updatedRun, retryErr
			}
			if retriedRun != nil {
				return retriedRun, nil
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if cause != nil {
		return updatedRun, nil
	}
	return updatedRun, nil
}

func workflowRunStatusAfterToolNodeUpdate(current protocol.WorkflowRunStatus) protocol.WorkflowRunStatus {
	if current == protocol.WorkflowRunStatusPaused {
		return protocol.WorkflowRunStatusPaused
	}
	return protocol.WorkflowRunStatusRunning
}

func workflowNodeRunWithToolCallInput(nodeRun protocol.WorkflowNodeRun, call workflowScriptToolCall) protocol.WorkflowNodeRun {
	input := cloneMap(nodeRun.Input)
	if input == nil {
		input = map[string]any{}
	}
	workflowSetNodeRunInputString(input, "call_key", call.Key)
	workflowSetNodeRunInputString(input, "tool_call_key", call.Key)
	workflowSetNodeRunInputString(input, "label", call.Label)
	workflowSetNodeRunInputString(input, "checkpoint", call.Checkpoint)
	workflowSetNodeRunInputString(input, "phase", call.Phase)
	workflowSetNodeRunInputString(input, "tool_server", workflowToolCallServer(call))
	workflowSetNodeRunInputString(input, "tool_name", workflowToolCallName(call))
	if len(call.Arguments) > 0 {
		input["arguments"] = cloneMap(call.Arguments)
	}
	if len(call.Retry) > 0 {
		input["retry"] = cloneMap(call.Retry)
	}
	if metadata := workflowToolCallStructuredMetadata(call); len(metadata) > 0 {
		input["metadata"] = metadata
	}
	nodeRun.Input = input
	if nodeRun.ExecutorType == "" {
		nodeRun.ExecutorType = protocol.WorkflowExecutorTypeTool
	}
	if nodeRun.ExecutorRef == "" {
		nodeRun.ExecutorRef = workflowToolExecutorRef(call)
	}
	return nodeRun
}

func workflowToolRequest(
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptToolCall,
) ToolRequest {
	return ToolRequest{
		OwnerUserID:        run.OwnerUserID,
		CurrentAgentID:     workflowToolCurrentAgentID(run),
		SessionKey:         run.SessionKey,
		RoomID:             run.RoomID,
		ConversationID:     run.ConversationID,
		SourceContextType:  "room",
		SourceContextID:    run.RoomID,
		SourceContextLabel: workflowFirstNonEmpty(workflowString(run.Input["source_context_label"]), run.RoomID),
		GoalID:             run.GoalID,
		GoalTaskID:         run.GoalTaskID,
		WorkflowID:         definition.WorkflowID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		NodeKey:            nodeRun.NodeKey,
		Server:             workflowToolCallServer(call),
		Name:               workflowToolCallName(call),
		Arguments:          cloneMap(call.Arguments),
		Metadata:           workflowToolCallStructuredMetadata(call),
	}
}

func workflowToolCurrentAgentID(run protocol.WorkflowRun) string {
	return workflowFirstNonEmpty(
		workflowString(run.Input["agent_id"]),
		workflowString(run.Input["current_agent_id"]),
		workflowString(run.Input["currentAgentId"]),
	)
}

func (s *Service) nodeRunForToolCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptToolCall,
	used map[string]struct{},
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	if nodeRunID := workflowScriptToolMetadata(call, "node_run_id"); nodeRunID != "" {
		nodeRun, ok := findAvailableWorkflowNodeRunByID(run.NodeRuns, nodeRunID, used)
		if !ok || !workflowNodeRunUsesToolExecutor(nodeRun) {
			return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced unavailable tool node_run_id %q", nodeRunID)
		}
		return nodeRun, run, nil
	}
	preferredKey := normalizeSlug(workflowFirstNonEmpty(workflowScriptToolMetadata(call, "node_key"), call.Label))
	if preferredKey != "" {
		if nodeRun, ok := findAvailableWorkflowNodeRunByKey(run.NodeRuns, preferredKey, used); ok {
			if !workflowNodeRunUsesToolExecutor(nodeRun) {
				return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced non-tool node %q", preferredKey)
			}
			return nodeRun, run, nil
		}
		return s.createDynamicNodeRunForToolCall(ctx, run, call, preferredKey, callIndex)
	}
	if nodeRun, ok := singleAvailableToolExecutorNodeRun(run.NodeRuns, used); ok {
		return nodeRun, run, nil
	}
	return s.createDynamicNodeRunForToolCall(ctx, run, call, "", callIndex)
}

func (s *Service) createDynamicNodeRunForToolCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptToolCall,
	parentNodeKey string,
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	now := s.nowFn()
	nodeKey := uniqueDynamicWorkflowToolNodeKey(run.NodeRuns, call, parentNodeKey, callIndex)
	input := workflowNodeRunToolCallInput(map[string]any{
		"dynamic":    true,
		"call_index": callIndex,
		"run_input":  cloneMap(run.Input),
	}, call)
	if parentNodeKey != "" {
		input["parent_node_key"] = parentNodeKey
	}
	nodeRun := protocol.WorkflowNodeRun{
		NodeRunID:    s.idFactory("wfnr"),
		RunID:        run.RunID,
		NodeKey:      nodeKey,
		Attempt:      1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: protocol.WorkflowExecutorTypeTool,
		ExecutorRef:  workflowToolExecutorRef(call),
		SessionKey:   run.SessionKey,
		Input:        input,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "dynamic_node_queued",
		Message:   "Workflow script created a dynamic tool node run.",
		Payload: map[string]any{
			"node_run_id":     nodeRun.NodeRunID,
			"node_key":        nodeRun.NodeKey,
			"call_key":        call.Key,
			"parent_node_key": parentNodeKey,
			"label":           call.Label,
			"checkpoint":      call.Checkpoint,
			"call_index":      callIndex,
			"executor_type":   string(protocol.WorkflowExecutorTypeTool),
			"server":          workflowToolCallServer(call),
			"name":            workflowToolCallName(call),
		},
		CreatedAt: now,
	}
	createdRun, err := s.repo.CreateDynamicNodeRunGuarded(
		ctx,
		run.OwnerUserID,
		nodeRun,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		current, transitionErr := s.resolveWorkflowRunValueTransitionConflict(ctx, run, err)
		return protocol.WorkflowNodeRun{}, current, transitionErr
	}
	if createdRun == nil {
		return protocol.WorkflowNodeRun{}, run, ErrRunNotFound
	}
	createdNodeRun, ok := findWorkflowNodeRunByID(createdRun.NodeRuns, nodeRun.NodeRunID)
	if !ok {
		return protocol.WorkflowNodeRun{}, *createdRun, fmt.Errorf("dynamic workflow tool node run not found after create: %s", nodeRun.NodeRunID)
	}
	return createdNodeRun, *createdRun, nil
}

func workflowNodeRunToolCallInput(input map[string]any, call workflowScriptToolCall) map[string]any {
	if input == nil {
		input = map[string]any{}
	}
	workflowSetNodeRunInputString(input, "call_key", call.Key)
	workflowSetNodeRunInputString(input, "tool_call_key", call.Key)
	workflowSetNodeRunInputString(input, "label", call.Label)
	workflowSetNodeRunInputString(input, "checkpoint", call.Checkpoint)
	workflowSetNodeRunInputString(input, "phase", call.Phase)
	workflowSetNodeRunInputString(input, "tool_server", workflowToolCallServer(call))
	workflowSetNodeRunInputString(input, "tool_name", workflowToolCallName(call))
	if len(call.Arguments) > 0 {
		input["arguments"] = cloneMap(call.Arguments)
	}
	if len(call.Retry) > 0 {
		input["retry"] = cloneMap(call.Retry)
	}
	if metadata := workflowToolCallStructuredMetadata(call); len(metadata) > 0 {
		input["metadata"] = metadata
	}
	return input
}

func workflowToolNodeOutput(call workflowScriptToolCall, response ToolResponse, status protocol.WorkflowNodeRunStatus, errorMessage string) map[string]any {
	patch := map[string]any{
		"status":        string(status),
		"tool_call_key": call.Key,
		"server":        workflowFirstNonEmpty(strings.TrimSpace(response.Server), workflowToolCallServer(call)),
		"name":          workflowFirstNonEmpty(strings.TrimSpace(response.Name), workflowToolCallName(call)),
		"is_error":      response.IsError,
	}
	if len(response.Content) > 0 {
		patch["content"] = cloneWorkflowToolContent(response.Content)
	}
	if len(response.StructuredContent) > 0 {
		patch["structured_content"] = cloneMap(response.StructuredContent)
	}
	if len(response.Meta) > 0 {
		patch["meta"] = cloneMap(response.Meta)
	}
	if errorMessage != "" {
		patch["error"] = errorMessage
	}
	return map[string]any{
		"tool_call_key": call.Key,
		"tool_server":   workflowToolCallServer(call),
		"tool_name":     workflowToolCallName(call),
		"status":        string(status),
		"patch":         patch,
	}
}

func workflowToolCallErrorMessage(response ToolResponse, cause error) string {
	if cause != nil {
		return strings.TrimSpace(cause.Error())
	}
	if text := workflowToolContentText(response.Content); text != "" {
		return text
	}
	return "workflow tool returned an error result"
}

func workflowToolContentText(content []map[string]any) string {
	for _, item := range content {
		for _, key := range []string{"text", "content"} {
			if text := strings.TrimSpace(workflowString(item[key])); text != "" {
				return text
			}
		}
	}
	return ""
}

func cloneWorkflowToolContent(source []map[string]any) []map[string]any {
	if len(source) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(source))
	for _, item := range source {
		if len(item) == 0 {
			continue
		}
		result = append(result, cloneMap(item))
	}
	return result
}

func workflowToolCallServer(call workflowScriptToolCall) string {
	if server := normalizeWorkflowToolServer(call.Server); server != "" {
		return server
	}
	server, _ := parseWorkflowToolRef(call.Name)
	return normalizeWorkflowToolServer(server)
}

func workflowToolCallName(call workflowScriptToolCall) string {
	server := normalizeWorkflowToolServer(call.Server)
	parsedServer, parsedName := parseWorkflowToolRef(call.Name)
	if server == "" && parsedServer != "" {
		return normalizeWorkflowToolName(parsedName)
	}
	return normalizeWorkflowToolName(call.Name)
}

func workflowToolExecutorRef(call workflowScriptToolCall) string {
	server := workflowToolCallServer(call)
	name := workflowToolCallName(call)
	if server == "" {
		return name
	}
	return server + "." + name
}

func parseWorkflowToolRef(value string) (string, string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", ""
	}
	if strings.HasPrefix(value, "mcp__") {
		parts := strings.Split(value, "__")
		if len(parts) >= 3 && strings.TrimSpace(parts[1]) != "" {
			return parts[1], strings.Join(parts[2:], "__")
		}
	}
	if index := strings.Index(value, "."); index > 0 && index+1 < len(value) {
		return value[:index], value[index+1:]
	}
	return "", value
}

func normalizeWorkflowToolServer(value string) string {
	return strings.TrimSpace(value)
}

func normalizeWorkflowToolName(value string) string {
	value = strings.TrimSpace(value)
	_, name := parseWorkflowToolRef(value)
	name = strings.TrimSpace(name)
	return strings.TrimLeft(name, "/")
}

func workflowToolCallStructuredMetadata(call workflowScriptToolCall) map[string]any {
	if len(call.StructuredMetadata) > 0 {
		return cloneMap(call.StructuredMetadata)
	}
	return workflowScriptStructuredMetadataFromStrings(call.Metadata)
}

func workflowScriptToolMetadata(call workflowScriptToolCall, key string) string {
	if value := strings.TrimSpace(call.Metadata[key]); value != "" {
		return value
	}
	return workflowScriptMetadataStringValue(call.StructuredMetadata[key])
}

func workflowToolCallSummaries(calls []workflowScriptToolCall) []map[string]any {
	if len(calls) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(calls))
	for index, call := range calls {
		result = append(result, map[string]any{
			"index":      index,
			"key":        call.Key,
			"server":     workflowToolCallServer(call),
			"name":       workflowToolCallName(call),
			"label":      call.Label,
			"checkpoint": call.Checkpoint,
			"phase":      call.Phase,
			"node_key":   workflowScriptToolMetadata(call, "node_key"),
		})
	}
	return result
}

func singleAvailableToolExecutorNodeRun(nodeRuns []protocol.WorkflowNodeRun, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	var selected protocol.WorkflowNodeRun
	count := 0
	for _, nodeRun := range nodeRuns {
		if !workflowNodeRunDispatchable(nodeRun, used) || !workflowNodeRunUsesToolExecutor(nodeRun) {
			continue
		}
		selected = nodeRun
		count++
	}
	return selected, count == 1
}

func workflowNodeRunUsesToolExecutor(nodeRun protocol.WorkflowNodeRun) bool {
	return nodeRun.ExecutorType == protocol.WorkflowExecutorTypeTool
}

func workflowTrackedToolCallNodeRun(nodeRuns []protocol.WorkflowNodeRun, callKey string, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	callKey = strings.TrimSpace(callKey)
	if callKey == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	var selected protocol.WorkflowNodeRun
	for _, nodeRun := range nodeRuns {
		if _, exists := used[nodeRun.NodeRunID]; exists {
			continue
		}
		if !workflowNodeRunUsesToolExecutor(nodeRun) || workflowNodeRunCallKey(nodeRun) != callKey {
			continue
		}
		if strings.TrimSpace(selected.NodeRunID) == "" || workflowNodeRunNewer(nodeRun, selected) {
			selected = nodeRun
		}
	}
	if strings.TrimSpace(selected.NodeRunID) == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	return selected, true
}

func uniqueDynamicWorkflowToolNodeKey(nodeRuns []protocol.WorkflowNodeRun, call workflowScriptToolCall, parentNodeKey string, callIndex int) string {
	base := normalizeSlug(workflowFirstNonEmpty(parentNodeKey, workflowScriptToolMetadata(call, "node_key"), call.Label, call.Name))
	if base == "" {
		base = "tool"
	}
	existing := make(map[string]struct{}, len(nodeRuns))
	for _, nodeRun := range nodeRuns {
		existing[normalizeSlug(nodeRun.NodeKey)] = struct{}{}
	}
	if _, exists := existing[base]; !exists {
		return base
	}
	for suffix := callIndex + 1; ; suffix++ {
		candidate := fmt.Sprintf("%s-%d", base, suffix+1)
		if _, exists := existing[candidate]; !exists {
			return candidate
		}
	}
}

func workflowToolCallFromRetryNodeRun(nodeRun protocol.WorkflowNodeRun) workflowScriptToolCall {
	return workflowScriptToolCall{
		Key:                workflowNodeRunCallKey(nodeRun),
		Server:             workflowString(nodeRun.Input["tool_server"]),
		Name:               workflowString(nodeRun.Input["tool_name"]),
		Arguments:          workflowToolCallArguments(nodeRun.Input["arguments"]),
		Label:              workflowString(nodeRun.Input["label"]),
		Checkpoint:         workflowString(nodeRun.Input["checkpoint"]),
		Phase:              workflowString(nodeRun.Input["phase"]),
		Metadata:           workflowStringMetadata(nodeRun.Input["metadata"]),
		StructuredMetadata: workflowStructuredMetadata(nodeRun.Input["metadata"]),
		Retry:              workflowNodeRunRetryPolicy(nodeRun),
	}
}

func workflowToolCallArguments(value any) map[string]any {
	args, ok := workflowMap(value)
	if !ok || len(args) == 0 {
		return nil
	}
	return cloneMap(args)
}
