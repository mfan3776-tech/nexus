// INPUT: JS room(...) helper calls, Room identity, persisted node attempts, and recovery dispatch options.
// OUTPUT: Durable Room node dispatches, Room delivery events, and resume-safe room call results.
// POS: Workflow Room-node dispatcher that keeps Room synthesis work in the same recovery model as agent nodes.
package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	sdkprotocol "github.com/nexus-research-lab/nexus-agent-sdk-bridge/protocol"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
)

func (s *Service) dispatchWorkflowRoomCalls(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	calls []workflowScriptRoomCall,
	options workflowDispatchOptions,
	resumeSource string,
) (*protocol.WorkflowRun, error) {
	if len(calls) == 0 {
		return &run, nil
	}
	contextValue, _, err := s.resolveRoomRunContextAndDefaultTargets(ctx, run.ConversationID)
	if err != nil {
		return s.recordRunDispatchFailure(ctx, run, err)
	}
	current := run
	usedNodeRuns := map[string]struct{}{}
	for index, call := range calls {
		selected, selectedTracked := workflowTrackedRoomCallNodeRun(current.NodeRuns, call.Key, usedNodeRuns)
		nextRun := current
		redispatchSource := ""
		if resumeSource != "" {
			redispatchSource = resumeSource
		}
		if selectedTracked {
			if !workflowRoomCallRedispatchable(current.Events, selected, options) {
				continue
			}
		} else {
			selected, nextRun, err = s.nodeRunForRoomCall(ctx, current, call, usedNodeRuns, index)
			if err != nil {
				return s.recordRunDispatchFailure(ctx, current, err)
			}
		}
		current = nextRun
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		targetAgentIDs, err := workflowRoomCallTargetAgentIDs(contextValue, selected, call)
		if err != nil {
			return s.recordNodeDispatchFailure(ctx, current, selected, workflowRoomCallAsAgentCall(call), err)
		}
		updatedRun, err := s.dispatchWorkflowNodeRoomCall(ctx, definition, current, selected, call, index, targetAgentIDs, redispatchSource)
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	return &current, nil
}

func workflowRoomCallsMayDispatch(run protocol.WorkflowRun, calls []workflowScriptRoomCall, options workflowDispatchOptions) bool {
	usedNodeRuns := map[string]struct{}{}
	for _, call := range calls {
		selected, selectedTracked := workflowTrackedRoomCallNodeRun(run.NodeRuns, call.Key, usedNodeRuns)
		if !selectedTracked {
			return true
		}
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		if workflowRoomCallRedispatchable(run.Events, selected, options) {
			return true
		}
	}
	return false
}

func workflowRoomCallRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun, options workflowDispatchOptions) bool {
	if options.RedispatchActiveCalls && workflowNodeRunStartupRedispatchable(events, nodeRun) {
		return true
	}
	return options.RedispatchMissingTasks && workflowNodeRunMissingTaskRedispatchable(events, nodeRun)
}

func (s *Service) dispatchWorkflowNodeRoomCall(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptRoomCall,
	callIndex int,
	targetAgentIDs []string,
	redispatchSource string,
) (*protocol.WorkflowRun, error) {
	nodeRun = workflowNodeRunWithRoomCallInput(nodeRun, call)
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
	metadata := workflowNodeRoomCallMetadata(definition, run, nodeRun, call)
	workflowAddTargetAgentMetadata(metadata, targetAgentIDs)
	delivery, err := s.deliverWorkflowRoomChat(ctx, run, nodeRun, protocol.WorkflowDispatchKindRoom, roomrealtime.ChatRequest{
		SessionKey:           run.SessionKey,
		RoomID:               run.RoomID,
		ConversationID:       run.ConversationID,
		Content:              renderRoomNodeInstruction(definition, run, nodeRun, workflowRoomCallAsAgentCall(call), metadata),
		TargetAgentIDs:       targetAgentIDs,
		BroadcastUserMessage: true,
		Internal:             true,
		EventObserver:        s.observeRoomWorkflowEvent(run, nodeRun.NodeRunID),
		InputOptions: sdkprotocol.OutboundMessageOptions{
			Synthetic: true,
			Purpose:   "workflow_room_node",
			Metadata:  metadata,
		},
	}, redispatchSource)
	if err != nil {
		if errors.Is(err, ErrWorkflowDispatchAmbiguous) ||
			delivery.Dispatch.Status != protocol.WorkflowDispatchStatusFailed {
			return &delivery.Run, err
		}
		return s.recordNodeDispatchFailure(ctx, delivery.Run, nodeRun, workflowRoomCallAsAgentCall(call), err)
	}
	if !delivery.Accepted {
		return &delivery.Run, nil
	}
	run = delivery.Run
	if currentNodeRun, ok := findWorkflowNodeRunByID(run.NodeRuns, nodeRun.NodeRunID); ok {
		nodeRun = currentNodeRun
	}
	if workflowNodeRunStatusTerminal(nodeRun.Status) ||
		workflowRunHasDispatchStartedEvent(run, delivery.Dispatch.DispatchID) {
		return &run, nil
	}
	now := s.nowFn()
	payload := map[string]any{
		"node_run_id":      nodeRun.NodeRunID,
		"node_key":         nodeRun.NodeKey,
		"call_key":         call.Key,
		"call_index":       callIndex,
		"label":            call.Label,
		"checkpoint":       call.Checkpoint,
		"phase":            call.Phase,
		"agent_type":       workflowScriptRoomMetadata(call, "agent_type"),
		"target_agent_ids": targetAgentIDs,
		"dispatch_id":      delivery.Dispatch.DispatchID,
		"dispatch_epoch":   delivery.Dispatch.Epoch,
		"idempotency_key":  delivery.Dispatch.IdempotencyKey,
		"round_id":         delivery.Dispatch.RoundID,
		"user_message_id":  delivery.Dispatch.UserMessageID,
	}
	if redispatchSource != "" {
		payload["redispatch_source"] = redispatchSource
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: "node_room_dispatch_started",
		Message:   "Workflow room node dispatched to the Room runtime.",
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
		s.notifyWorkflowNodeRunChanged(ctx, "node_room_dispatch_started", *updatedRun, nodeRun)
	}
	return updatedRun, err
}

func workflowNodeRunWithRoomCallInput(nodeRun protocol.WorkflowNodeRun, call workflowScriptRoomCall) protocol.WorkflowNodeRun {
	input := cloneMap(nodeRun.Input)
	if input == nil {
		input = map[string]any{}
	}
	workflowSetNodeRunInputString(input, "call_key", call.Key)
	workflowSetNodeRunInputString(input, "room_call_key", call.Key)
	workflowSetNodeRunInputString(input, "label", call.Label)
	workflowSetNodeRunInputString(input, "checkpoint", call.Checkpoint)
	workflowSetNodeRunInputString(input, "phase", call.Phase)
	workflowSetNodeRunInputString(input, "agent_type", workflowScriptRoomMetadata(call, "agent_type"))
	workflowSetNodeRunInputString(input, "prompt", call.Prompt)
	if metadata := workflowRoomCallStructuredMetadata(call); len(metadata) > 0 {
		input["metadata"] = metadata
	}
	nodeRun.Input = input
	if nodeRun.ExecutorType == "" {
		nodeRun.ExecutorType = protocol.WorkflowExecutorTypeRoom
	}
	return nodeRun
}

func (s *Service) nodeRunForRoomCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptRoomCall,
	used map[string]struct{},
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	if nodeRunID := workflowScriptRoomMetadata(call, "node_run_id"); nodeRunID != "" {
		nodeRun, ok := findAvailableWorkflowNodeRunByID(run.NodeRuns, nodeRunID, used)
		if !ok || !workflowNodeRunUsesRoomExecutor(nodeRun) {
			return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced unavailable room node_run_id %q", nodeRunID)
		}
		return nodeRun, run, nil
	}
	preferredKey := normalizeSlug(workflowFirstNonEmpty(workflowScriptRoomMetadata(call, "node_key"), call.Label))
	if preferredKey != "" {
		if nodeRun, ok := findAvailableWorkflowNodeRunByKey(run.NodeRuns, preferredKey, used); ok {
			if !workflowNodeRunUsesRoomExecutor(nodeRun) {
				return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced non-room node %q", preferredKey)
			}
			return nodeRun, run, nil
		}
		return s.createDynamicNodeRunForRoomCall(ctx, run, call, preferredKey, callIndex)
	}
	if nodeRun, ok := singleAvailableRoomExecutorNodeRun(run.NodeRuns, used); ok {
		return nodeRun, run, nil
	}
	return s.createDynamicNodeRunForRoomCall(ctx, run, call, "", callIndex)
}

func (s *Service) createDynamicNodeRunForRoomCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptRoomCall,
	parentNodeKey string,
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	now := s.nowFn()
	nodeKey := uniqueDynamicWorkflowRoomNodeKey(run.NodeRuns, call, parentNodeKey, callIndex)
	input := map[string]any{
		"dynamic":    true,
		"call_key":   call.Key,
		"call_index": callIndex,
		"label":      call.Label,
		"checkpoint": call.Checkpoint,
		"phase":      call.Phase,
		"agent_type": workflowScriptRoomMetadata(call, "agent_type"),
		"prompt":     call.Prompt,
		"metadata":   call.Metadata,
		"run_input":  cloneMap(run.Input),
	}
	if parentNodeKey != "" {
		input["parent_node_key"] = parentNodeKey
	}
	nodeRun := protocol.WorkflowNodeRun{
		NodeRunID:    s.idFactory("wfnr"),
		RunID:        run.RunID,
		NodeKey:      nodeKey,
		Attempt:      1,
		Status:       protocol.WorkflowNodeRunStatusPending,
		ExecutorType: protocol.WorkflowExecutorTypeRoom,
		SessionKey:   run.SessionKey,
		Input:        input,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "dynamic_node_queued",
		Message:   "Workflow script created a dynamic room node run.",
		Payload: map[string]any{
			"node_run_id":     nodeRun.NodeRunID,
			"node_key":        nodeRun.NodeKey,
			"call_key":        call.Key,
			"parent_node_key": parentNodeKey,
			"label":           call.Label,
			"checkpoint":      call.Checkpoint,
			"call_index":      callIndex,
			"executor_type":   string(protocol.WorkflowExecutorTypeRoom),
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
		return protocol.WorkflowNodeRun{}, *createdRun, fmt.Errorf("dynamic workflow room node run not found after create: %s", nodeRun.NodeRunID)
	}
	return createdNodeRun, *createdRun, nil
}

func workflowRoomCallTargetAgentIDs(contextValue *protocol.ConversationContextAggregate, nodeRun protocol.WorkflowNodeRun, call workflowScriptRoomCall) ([]string, error) {
	if refs := workflowRoomCallTargetRefs(nodeRun, call); len(refs) > 0 {
		return workflowTargetAgentIDsForRefs(contextValue, refs)
	}
	agentType := workflowFirstNonEmpty(
		workflowScriptRoomMetadata(call, "agent_type"),
		workflowString(nodeRun.Input["agent_type"]),
		workflowString(nodeRun.Input["workflow_agent_type"]),
	)
	if targets := workflowAgentIDsForType(contextValue, agentType); len(targets) > 0 {
		return targets, nil
	}
	if agentType != "" {
		return nil, fmt.Errorf("workflow room agent type has no matching room member: %s", agentType)
	}
	return nil, nil
}

func workflowRoomCallTargetRefs(nodeRun protocol.WorkflowNodeRun, call workflowScriptRoomCall) []string {
	refs := workflowMetadataTargetRefs(call.Metadata)
	if len(refs) == 0 {
		refs = workflowInputTargetRefs(nodeRun.Input)
	}
	if len(refs) == 0 && nodeRun.ExecutorType == protocol.WorkflowExecutorTypeRoom {
		refs = appendWorkflowTargetRefs(refs, nodeRun.ExecutorRef)
	}
	return refs
}

func workflowNodeRoomCallMetadata(definition protocol.WorkflowDefinition, run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun, call workflowScriptRoomCall) map[string]string {
	metadata := workflowNodeCallMetadata(definition, run, nodeRun, workflowRoomCallAsAgentCall(call))
	metadata["workflow_executor_type"] = string(protocol.WorkflowExecutorTypeRoom)
	if call.Key != "" {
		metadata["workflow_room_call_key"] = call.Key
	}
	return metadata
}

func workflowRoomCallAsAgentCall(call workflowScriptRoomCall) workflowScriptAgentCall {
	return workflowScriptAgentCall{
		Key:                call.Key,
		Prompt:             call.Prompt,
		Label:              call.Label,
		Checkpoint:         call.Checkpoint,
		Phase:              call.Phase,
		Metadata:           call.Metadata,
		StructuredMetadata: call.StructuredMetadata,
	}
}

func workflowScriptRoomMetadata(call workflowScriptRoomCall, key string) string {
	if value := strings.TrimSpace(call.Metadata[key]); value != "" {
		return value
	}
	return workflowScriptMetadataStringValue(call.StructuredMetadata[key])
}

func workflowRoomCallStructuredMetadata(call workflowScriptRoomCall) map[string]any {
	if len(call.StructuredMetadata) > 0 {
		return cloneMap(call.StructuredMetadata)
	}
	return workflowScriptStructuredMetadataFromStrings(call.Metadata)
}

func workflowRoomCallSummaries(calls []workflowScriptRoomCall) []map[string]any {
	if len(calls) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(calls))
	for index, call := range calls {
		result = append(result, map[string]any{
			"index":      index,
			"key":        call.Key,
			"label":      call.Label,
			"checkpoint": call.Checkpoint,
			"phase":      call.Phase,
			"node_key":   workflowScriptRoomMetadata(call, "node_key"),
		})
	}
	return result
}

func singleAvailableRoomExecutorNodeRun(nodeRuns []protocol.WorkflowNodeRun, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	var selected protocol.WorkflowNodeRun
	count := 0
	for _, nodeRun := range nodeRuns {
		if !workflowNodeRunDispatchable(nodeRun, used) || !workflowNodeRunUsesRoomExecutor(nodeRun) {
			continue
		}
		selected = nodeRun
		count++
	}
	return selected, count == 1
}

func workflowNodeRunUsesRoomExecutor(nodeRun protocol.WorkflowNodeRun) bool {
	return nodeRun.ExecutorType == protocol.WorkflowExecutorTypeRoom
}

func workflowTrackedRoomCallNodeRun(nodeRuns []protocol.WorkflowNodeRun, callKey string, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	callKey = strings.TrimSpace(callKey)
	if callKey == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	var selected protocol.WorkflowNodeRun
	for _, nodeRun := range nodeRuns {
		if _, exists := used[nodeRun.NodeRunID]; exists {
			continue
		}
		if !workflowNodeRunUsesRoomExecutor(nodeRun) || workflowNodeRunCallKey(nodeRun) != callKey {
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

func uniqueDynamicWorkflowRoomNodeKey(nodeRuns []protocol.WorkflowNodeRun, call workflowScriptRoomCall, parentNodeKey string, callIndex int) string {
	base := normalizeSlug(workflowFirstNonEmpty(parentNodeKey, workflowScriptRoomMetadata(call, "node_key"), call.Label, call.Checkpoint))
	if base == "" {
		base = "room"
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
