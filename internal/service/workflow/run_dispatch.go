package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode"

	sdkprotocol "github.com/nexus-research-lab/nexus-agent-sdk-bridge/protocol"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomsvc "github.com/nexus-research-lab/nexus/internal/service/room"
)

type roomRunner interface {
	HandleChat(context.Context, roomsvc.ChatRequest) error
	GetConversationContext(context.Context, string) (*protocol.ConversationContextAggregate, error)
}

type workflowDispatchOptions struct {
	RedispatchActiveCalls bool
	ResumeEvent           *workflowResumeEvent
}

type workflowResumeEvent struct {
	Reason string
	Source string
}

var workflowTargetRefKeys = []string{
	"target_agent_ids",
	"targetAgentIds",
	"target_agent_id",
	"targetAgentId",
	"agent_id",
	"agentId",
	"target_agent",
	"targetAgent",
	"target_agent_name",
	"targetAgentName",
	"agent_name",
	"agentName",
}

func (s *Service) dispatchCreatedRun(ctx context.Context, definition protocol.WorkflowDefinition, run *protocol.WorkflowRun, options ...workflowDispatchOptions) (*protocol.WorkflowRun, error) {
	if run == nil || !s.shouldDispatchRoomRun(run) {
		return run, nil
	}
	dispatchOptions := workflowDispatchOptions{}
	if len(options) > 0 {
		dispatchOptions = options[0]
	}
	executor := s.scriptExecutor
	if executor == nil {
		executor = executeWorkflowScriptWithNode
	}
	scriptResult, err := executor(ctx, definition, *run)
	if err != nil {
		current, resumeErr := s.recordRunResumed(ctx, *run, dispatchOptions.ResumeEvent)
		if resumeErr != nil {
			return nil, resumeErr
		}
		return s.recordRunScriptFailure(ctx, *current, err)
	}
	if len(scriptResult.AgentCalls) == 0 {
		current, err := s.recordRunResumed(ctx, *run, dispatchOptions.ResumeEvent)
		if err != nil {
			return nil, err
		}
		if scriptResult.Pending {
			return s.recordRunScriptYielded(ctx, definition, *current, scriptResult)
		}
		return s.recordRunScriptCompleted(ctx, *current, scriptResult)
	}
	return s.dispatchWorkflowAgentCalls(ctx, definition, *run, scriptResult, dispatchOptions)
}

func (s *Service) dispatchWorkflowAgentCalls(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	scriptResult workflowScriptResult,
	options workflowDispatchOptions,
) (*protocol.WorkflowRun, error) {
	contextValue, defaultTargetAgentIDs, err := s.resolveRoomRunContextAndDefaultTargets(ctx, run.ConversationID)
	if err != nil {
		return s.recordRunDispatchFailure(ctx, run, err)
	}
	current := run
	resumeSource := ""
	if options.ResumeEvent != nil {
		resumeSource = strings.TrimSpace(options.ResumeEvent.Source)
	}
	mayDispatch := workflowAgentCallsMayDispatch(current, scriptResult.AgentCalls, options.RedispatchActiveCalls)
	if options.ResumeEvent != nil && (mayDispatch || current.Status == protocol.WorkflowRunStatusPaused) {
		updatedRun, err := s.recordRunResumed(ctx, current, options.ResumeEvent)
		if err != nil {
			return nil, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
		options.ResumeEvent = nil
	}
	if mayDispatch && (scriptResult.Pending || len(scriptResult.Checkpoints) > 0 || len(scriptResult.Logs) > 0) {
		updatedRun, err := s.recordRunScriptYielded(ctx, definition, current, scriptResult)
		if err != nil {
			return nil, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	usedNodeRuns := map[string]struct{}{}
	for index, call := range scriptResult.AgentCalls {
		selected, selectedTracked := workflowTrackedAgentCallNodeRun(current.NodeRuns, call.Key, usedNodeRuns)
		nextRun := current
		redispatchSource := ""
		if resumeSource == "startup_recovery" {
			redispatchSource = resumeSource
		}
		if selectedTracked {
			if !options.RedispatchActiveCalls || !workflowNodeRunStartupRedispatchable(current.Events, selected) {
				continue
			}
		} else {
			var err error
			selected, nextRun, err = s.nodeRunForAgentCall(ctx, definition, current, call, usedNodeRuns, index)
			if err != nil {
				return s.recordRunDispatchFailure(ctx, current, err)
			}
		}
		current = nextRun
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		targetAgentIDs, err := workflowAgentCallTargetAgentIDs(contextValue, defaultTargetAgentIDs, selected, call)
		if err != nil {
			return s.recordNodeDispatchFailure(ctx, current, selected, call, err)
		}
		if options.ResumeEvent != nil {
			updatedRun, err := s.recordRunResumed(ctx, current, options.ResumeEvent)
			if err != nil {
				return nil, err
			}
			if updatedRun != nil {
				current = *updatedRun
			}
			options.ResumeEvent = nil
		}
		updatedRun, err := s.dispatchWorkflowNodeAgentCall(ctx, definition, current, selected, call, index, targetAgentIDs, redispatchSource)
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	return &current, nil
}

func workflowAgentCallsMayDispatch(run protocol.WorkflowRun, calls []workflowScriptAgentCall, redispatchActiveCalls bool) bool {
	usedNodeRuns := map[string]struct{}{}
	for _, call := range calls {
		selected, selectedTracked := workflowTrackedAgentCallNodeRun(run.NodeRuns, call.Key, usedNodeRuns)
		if !selectedTracked {
			return true
		}
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		if redispatchActiveCalls && workflowNodeRunStartupRedispatchable(run.Events, selected) {
			return true
		}
	}
	return false
}

func (s *Service) shouldDispatchRoomRun(run *protocol.WorkflowRun) bool {
	return s != nil &&
		s.repo != nil &&
		s.room != nil &&
		strings.TrimSpace(run.RoomID) != "" &&
		strings.TrimSpace(run.ConversationID) != "" &&
		strings.TrimSpace(run.SessionKey) != ""
}

func (s *Service) resolveRoomRunContextAndDefaultTargets(ctx context.Context, conversationID string) (*protocol.ConversationContextAggregate, []string, error) {
	contextValue, err := s.room.GetConversationContext(ctx, strings.TrimSpace(conversationID))
	if err != nil {
		return nil, nil, err
	}
	if contextValue == nil {
		return nil, nil, fmt.Errorf("workflow room conversation not found: %s", strings.TrimSpace(conversationID))
	}
	return contextValue, workflowDefaultTargetAgentIDs(contextValue), nil
}

func workflowDefaultTargetAgentIDs(contextValue *protocol.ConversationContextAggregate) []string {
	if contextValue == nil {
		return nil
	}
	hostAgentID := strings.TrimSpace(contextValue.Room.HostAgentID)
	if hostAgentID != "" && isRoomMemberAgent(contextValue.Members, hostAgentID) {
		return []string{hostAgentID}
	}
	agentIDs := make([]string, 0, 1)
	for _, member := range contextValue.Members {
		if strings.TrimSpace(member.MemberType) != protocol.MemberTypeAgent {
			continue
		}
		agentID := strings.TrimSpace(member.MemberAgentID)
		if agentID == "" {
			continue
		}
		agentIDs = append(agentIDs, agentID)
	}
	if len(agentIDs) == 1 {
		return agentIDs
	}
	return nil
}

func isRoomMemberAgent(members []protocol.MemberRecord, agentID string) bool {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return false
	}
	for _, member := range members {
		if strings.TrimSpace(member.MemberType) == protocol.MemberTypeAgent &&
			strings.TrimSpace(member.MemberAgentID) == agentID {
			return true
		}
	}
	return false
}

func workflowAgentCallTargetAgentIDs(
	contextValue *protocol.ConversationContextAggregate,
	defaultTargetAgentIDs []string,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptAgentCall,
) ([]string, error) {
	if refs := workflowNodeRunTargetRefs(nodeRun, call); len(refs) > 0 {
		return workflowTargetAgentIDsForRefs(contextValue, refs)
	}
	if targets := workflowAgentIDsForType(contextValue, call.AgentType); len(targets) > 0 {
		return targets, nil
	}
	if strings.TrimSpace(call.AgentType) != "" {
		return nil, fmt.Errorf("workflow agent type has no matching room member: %s", strings.TrimSpace(call.AgentType))
	}
	return append([]string(nil), defaultTargetAgentIDs...), nil
}

func workflowNodeRunTargetAgentIDs(
	contextValue *protocol.ConversationContextAggregate,
	defaultTargetAgentIDs []string,
	nodeRun protocol.WorkflowNodeRun,
) ([]string, error) {
	if refs := workflowNodeRunInputTargetRefs(nodeRun); len(refs) > 0 {
		return workflowTargetAgentIDsForRefs(contextValue, refs)
	}
	if targets := workflowAgentIDsForType(contextValue, workflowFirstNonEmpty(
		workflowString(nodeRun.Input["agent_type"]),
		workflowString(nodeRun.Input["workflow_agent_type"]),
	)); len(targets) > 0 {
		return targets, nil
	}
	if agentType := workflowFirstNonEmpty(
		workflowString(nodeRun.Input["agent_type"]),
		workflowString(nodeRun.Input["workflow_agent_type"]),
	); agentType != "" {
		return nil, fmt.Errorf("workflow agent type has no matching room member: %s", agentType)
	}
	return append([]string(nil), defaultTargetAgentIDs...), nil
}

func workflowNodeRunTargetRefs(nodeRun protocol.WorkflowNodeRun, call workflowScriptAgentCall) []string {
	refs := workflowMetadataTargetRefs(call.Metadata)
	if len(refs) == 0 {
		refs = appendWorkflowTargetRefs(refs, workflowNodeRunExecutorRefTarget(nodeRun))
	}
	return refs
}

func workflowNodeRunInputTargetRefs(nodeRun protocol.WorkflowNodeRun) []string {
	refs := workflowInputTargetRefs(nodeRun.Input)
	if len(refs) == 0 {
		refs = appendWorkflowTargetRefs(refs, workflowNodeRunExecutorRefTarget(nodeRun))
	}
	return refs
}

func workflowNodeRunExecutorRefTarget(nodeRun protocol.WorkflowNodeRun) string {
	if nodeRun.ExecutorType != "" && nodeRun.ExecutorType != protocol.WorkflowExecutorTypeAgent {
		return ""
	}
	return strings.TrimSpace(nodeRun.ExecutorRef)
}

func workflowMetadataTargetRefs(metadata map[string]string) []string {
	if len(metadata) == 0 {
		return nil
	}
	refs := make([]string, 0, 2)
	for _, key := range workflowTargetRefKeys {
		refs = appendWorkflowTargetRefs(refs, metadata[key])
	}
	return refs
}

func workflowInputTargetRefs(input map[string]any) []string {
	if len(input) == 0 {
		return nil
	}
	refs := make([]string, 0, 2)
	for _, key := range workflowTargetRefKeys {
		refs = appendWorkflowTargetRefs(refs, workflowString(input[key]))
	}
	if metadata, ok := workflowMap(input["metadata"]); ok {
		for _, key := range workflowTargetRefKeys {
			refs = appendWorkflowTargetRefs(refs, workflowString(metadata[key]))
		}
	}
	return refs
}

func appendWorkflowTargetRefs(refs []string, value string) []string {
	for _, part := range strings.FieldsFunc(value, func(r rune) bool {
		return r == ',' || r == ';' || r == '\n' || r == '\r' || r == '\t'
	}) {
		part = strings.TrimSpace(part)
		if part != "" {
			refs = append(refs, part)
		}
	}
	return refs
}

func workflowTargetAgentIDsForRefs(contextValue *protocol.ConversationContextAggregate, refs []string) ([]string, error) {
	targets := make([]string, 0, len(refs))
	seen := map[string]struct{}{}
	for _, ref := range refs {
		agentID := workflowAgentIDForRef(contextValue, ref)
		if agentID == "" {
			return nil, fmt.Errorf("workflow target agent is not a room member: %s", strings.TrimSpace(ref))
		}
		if _, exists := seen[agentID]; exists {
			continue
		}
		seen[agentID] = struct{}{}
		targets = append(targets, agentID)
	}
	return targets, nil
}

func workflowAgentIDForRef(contextValue *protocol.ConversationContextAggregate, ref string) string {
	ref = strings.TrimSpace(ref)
	if ref == "" || contextValue == nil {
		return ""
	}
	if isRoomMemberAgent(contextValue.Members, ref) {
		return ref
	}
	refKey := workflowAgentTargetKey(ref)
	for _, agent := range contextValue.MemberAgents {
		if !isRoomMemberAgent(contextValue.Members, agent.AgentID) {
			continue
		}
		if workflowAgentMatchesTargetKey(agent, refKey) {
			return strings.TrimSpace(agent.AgentID)
		}
	}
	return ""
}

func workflowAgentIDsForType(contextValue *protocol.ConversationContextAggregate, agentType string) []string {
	keys := workflowAgentTypeKeys(agentType)
	if len(keys) == 0 || contextValue == nil {
		return nil
	}
	for _, agent := range contextValue.MemberAgents {
		if !isRoomMemberAgent(contextValue.Members, agent.AgentID) {
			continue
		}
		for _, key := range keys {
			if workflowAgentMatchesTargetKey(agent, key) {
				return []string{strings.TrimSpace(agent.AgentID)}
			}
		}
	}
	for _, member := range contextValue.Members {
		agentID := strings.TrimSpace(member.MemberAgentID)
		if strings.TrimSpace(member.MemberType) != protocol.MemberTypeAgent || agentID == "" {
			continue
		}
		for _, key := range keys {
			if workflowAgentTargetKey(agentID) == key {
				return []string{agentID}
			}
		}
	}
	return nil
}

func workflowAgentTypeKeys(value string) []string {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	keys := []string{workflowAgentTargetKey(value)}
	if index := strings.LastIndexAny(value, ":/"); index >= 0 && index+1 < len(value) {
		keys = append(keys, workflowAgentTargetKey(value[index+1:]))
	}
	result := make([]string, 0, len(keys))
	seen := map[string]struct{}{}
	for _, key := range keys {
		if key == "" {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, key)
	}
	return result
}

func workflowAgentMatchesTargetKey(agent protocol.Agent, key string) bool {
	if key == "" {
		return false
	}
	for _, value := range []string{agent.AgentID, agent.Name, agent.DisplayName, agent.Headline} {
		if workflowAgentTargetKey(value) == key {
			return true
		}
	}
	for _, tag := range agent.VibeTags {
		if workflowAgentTargetKey(tag) == key {
			return true
		}
	}
	return false
}

func workflowAgentTargetKey(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var builder strings.Builder
	lastDash := false
	for _, item := range value {
		if unicode.IsLetter(item) || unicode.IsDigit(item) {
			builder.WriteRune(item)
			lastDash = false
			continue
		}
		if !lastDash && builder.Len() > 0 {
			builder.WriteRune('-')
			lastDash = true
		}
	}
	return strings.Trim(builder.String(), "-")
}

func workflowAddTargetAgentMetadata(metadata map[string]string, targetAgentIDs []string) {
	if len(targetAgentIDs) == 0 {
		return
	}
	metadata["target_agent_ids"] = strings.Join(targetAgentIDs, ",")
}

func (s *Service) recordRunDispatched(ctx context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun, targetAgentIDs []string) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "room_dispatch_started",
		Message:   "Workflow run dispatched to the Room runtime.",
		Payload: map[string]any{
			"workflow_id":      definition.WorkflowID,
			"command_name":     definition.CommandName,
			"target_agent_ids": targetAgentIDs,
		},
		CreatedAt: now,
	}
	return s.repo.UpdateRunStatus(ctx, run.OwnerUserID, run.RunID, protocol.WorkflowRunStatusRunning, "", "", &now, nil, event)
}

func (s *Service) recordRunResumed(ctx context.Context, run protocol.WorkflowRun, resume *workflowResumeEvent) (*protocol.WorkflowRun, error) {
	if resume == nil {
		return &run, nil
	}
	now := s.nowFn()
	source := workflowFirstNonEmpty(strings.TrimSpace(resume.Source), "unknown")
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "run_resumed",
		Message:   "Workflow run resumed.",
		Payload: map[string]any{
			"reason": strings.TrimSpace(resume.Reason),
			"source": source,
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateRunControlStatus(ctx, run.OwnerUserID, run.RunID, protocol.WorkflowRunStatusRunning, "", nil, false, event)
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "run_resumed", *updatedRun)
		return updatedRun, err
	}
	return &run, err
}

func (s *Service) recordRunScriptCompleted(ctx context.Context, run protocol.WorkflowRun, result workflowScriptResult) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	artifacts, err := s.persistWorkflowScriptArtifacts(ctx, run, result, now)
	if err != nil {
		return nil, err
	}
	runStatus, summary, errorMessage := workflowRunStatusFromScriptValue(result.Value)
	phases := workflowScriptPhaseNames(result.Checkpoints)
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_completed",
		Message:   "Workflow JS script completed.",
		Payload: map[string]any{
			"value":            result.Value,
			"checkpoint_count": len(result.Checkpoints),
			"checkpoints":      result.Checkpoints,
			"phase_count":      len(phases),
			"phases":           phases,
			"artifact_count":   len(artifacts),
			"artifacts":        workflowArtifactSummaries(artifacts),
			"log_count":        len(result.Logs),
			"logs":             result.Logs,
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateRunStatus(ctx, run.OwnerUserID, run.RunID, runStatus, summary, errorMessage, &now, &now, event)
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_completed", *updatedRun)
	}
	return updatedRun, err
}

func (s *Service) recordRunScriptYielded(ctx context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun, result workflowScriptResult) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	artifacts, err := s.persistWorkflowScriptArtifacts(ctx, run, result, now)
	if err != nil {
		return nil, err
	}
	phases := workflowScriptPhaseNames(result.Checkpoints)
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_yielded",
		Message:   "Workflow JS script yielded pending calls.",
		Payload: map[string]any{
			"workflow_id":      definition.WorkflowID,
			"pending":          result.Pending,
			"agent_calls":      workflowAgentCallSummaries(result.AgentCalls),
			"workflow_calls":   workflowChildCallSummaries(result.WorkflowCalls),
			"checkpoint_count": len(result.Checkpoints),
			"checkpoints":      result.Checkpoints,
			"phase_count":      len(phases),
			"phases":           phases,
			"artifact_count":   len(artifacts),
			"artifacts":        workflowArtifactSummaries(artifacts),
			"log_count":        len(result.Logs),
			"logs":             result.Logs,
		},
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateRunStatus(ctx, run.OwnerUserID, run.RunID, protocol.WorkflowRunStatusRunning, run.Summary, "", &now, nil, event)
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_yielded", *updatedRun)
	}
	return updatedRun, err
}

func workflowScriptPhaseNames(checkpoints []workflowScriptCheckpoint) []string {
	names := make([]string, 0, len(checkpoints))
	for _, checkpoint := range checkpoints {
		name := strings.TrimSpace(checkpoint.Name)
		data, _ := workflowMap(checkpoint.Data)
		if name == "" || workflowString(data["type"]) != "phase" {
			continue
		}
		names = append(names, name)
	}
	return names
}

func (s *Service) recordRunScriptFailure(ctx context.Context, run protocol.WorkflowRun, cause error) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	message := "Workflow JS script could not be executed."
	if cause != nil {
		message = cause.Error()
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_failed",
		Message:   message,
		CreatedAt: now,
	}
	failedRun, err := s.repo.UpdateRunStatus(ctx, run.OwnerUserID, run.RunID, protocol.WorkflowRunStatusFailed, "", message, nil, &now, event)
	if err != nil {
		return nil, err
	}
	if failedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_failed", *failedRun)
	}
	return failedRun, cause
}

func (s *Service) recordRunDispatchFailure(ctx context.Context, run protocol.WorkflowRun, cause error) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	message := "Workflow run could not be dispatched to the Room runtime."
	if cause != nil {
		message = cause.Error()
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "room_dispatch_failed",
		Message:   message,
		CreatedAt: now,
	}
	failedRun, err := s.repo.UpdateRunStatus(ctx, run.OwnerUserID, run.RunID, protocol.WorkflowRunStatusFailed, "", message, nil, &now, event)
	if err != nil {
		return nil, err
	}
	if failedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "room_dispatch_failed", *failedRun)
	}
	return failedRun, cause
}

func (s *Service) dispatchWorkflowNodeAgentCall(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptAgentCall,
	callIndex int,
	targetAgentIDs []string,
	redispatchSource string,
) (*protocol.WorkflowRun, error) {
	nodeRun = workflowNodeRunWithAgentCallInput(nodeRun, call)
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
	metadata := workflowNodeCallMetadata(definition, run, nodeRun, call)
	workflowAddTargetAgentMetadata(metadata, targetAgentIDs)
	if err := s.room.HandleChat(ctx, roomsvc.ChatRequest{
		SessionKey:           run.SessionKey,
		RoomID:               run.RoomID,
		ConversationID:       run.ConversationID,
		Content:              renderRoomNodeInstruction(definition, run, nodeRun, call, metadata),
		TargetAgentIDs:       targetAgentIDs,
		RoundID:              s.idFactory("workflow_round"),
		ReqID:                nodeRun.NodeRunID,
		BroadcastUserMessage: true,
		Internal:             true,
		EventObserver:        s.observeRoomWorkflowEvent(run, nodeRun.NodeRunID),
		InputOptions: sdkprotocol.OutboundMessageOptions{
			Synthetic: true,
			Purpose:   "workflow_node",
			Metadata:  metadata,
		},
	}); err != nil {
		return s.recordNodeDispatchFailure(ctx, run, nodeRun, call, err)
	}
	now := s.nowFn()
	payload := map[string]any{
		"node_run_id":      nodeRun.NodeRunID,
		"node_key":         nodeRun.NodeKey,
		"call_key":         call.Key,
		"call_index":       callIndex,
		"label":            call.Label,
		"checkpoint":       call.Checkpoint,
		"target_agent_ids": targetAgentIDs,
	}
	if redispatchSource != "" {
		payload["redispatch_source"] = redispatchSource
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: "node_dispatch_started",
		Message:   "Workflow node dispatched to the Room runtime.",
		Payload:   payload,
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateNodeRunStatus(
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
	)
	if updatedRun != nil {
		s.notifyWorkflowNodeRunChanged(ctx, "node_dispatch_started", *updatedRun, nodeRun)
	}
	return updatedRun, err
}

func workflowNodeRunWithAgentCallInput(nodeRun protocol.WorkflowNodeRun, call workflowScriptAgentCall) protocol.WorkflowNodeRun {
	input := cloneMap(nodeRun.Input)
	if input == nil {
		input = map[string]any{}
	}
	workflowSetNodeRunInputString(input, "call_key", call.Key)
	workflowSetNodeRunInputString(input, "label", call.Label)
	workflowSetNodeRunInputString(input, "checkpoint", call.Checkpoint)
	workflowSetNodeRunInputString(input, "phase", call.Phase)
	workflowSetNodeRunInputString(input, "agent_type", call.AgentType)
	workflowSetNodeRunInputString(input, "prompt", call.Prompt)
	if len(call.Schema) > 0 {
		input["schema"] = cloneMap(call.Schema)
	}
	if len(call.Retry) > 0 {
		input["retry"] = cloneMap(call.Retry)
	}
	if len(call.Metadata) > 0 {
		metadata := make(map[string]any, len(call.Metadata))
		for key, value := range call.Metadata {
			key = strings.TrimSpace(key)
			value = strings.TrimSpace(value)
			if key == "" || value == "" {
				continue
			}
			metadata[key] = value
		}
		if len(metadata) > 0 {
			input["metadata"] = metadata
		}
	}
	nodeRun.Input = input
	return nodeRun
}

func workflowSetNodeRunInputString(input map[string]any, key string, value string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return
	}
	input[key] = value
}

func (s *Service) recordNodeDispatchFailure(ctx context.Context, run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun, call workflowScriptAgentCall, cause error) (*protocol.WorkflowRun, error) {
	nodeRun = workflowNodeRunWithAgentCallInput(nodeRun, call)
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
	now := s.nowFn()
	message := "Workflow node could not be dispatched to the Room runtime."
	if cause != nil {
		message = cause.Error()
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: "node_dispatch_failed",
		Message:   message,
		Payload: map[string]any{
			"node_run_id": nodeRun.NodeRunID,
			"node_key":    nodeRun.NodeKey,
			"label":       call.Label,
			"checkpoint":  call.Checkpoint,
		},
		CreatedAt: now,
	}
	failedRun, err := s.repo.UpdateNodeRunStatus(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		protocol.WorkflowNodeRunStatusFailed,
		message,
		nil,
		&now,
		protocol.WorkflowRunStatusFailed,
		&now,
		event,
	)
	if err != nil {
		return nil, err
	}
	if failedRun != nil {
		s.notifyWorkflowNodeRunChanged(ctx, "node_dispatch_failed", *failedRun, nodeRun)
	}
	return failedRun, cause
}

func renderRoomRunInstruction(definition protocol.WorkflowDefinition, run protocol.WorkflowRun) string {
	var builder strings.Builder
	builder.WriteString("Run this saved workflow in the current Room.\n\n")
	builder.WriteString("Workflow: ")
	builder.WriteString(definition.Title)
	builder.WriteString("\n")
	if commandName := strings.TrimSpace(definition.CommandName); commandName != "" {
		builder.WriteString("Command: /")
		builder.WriteString(commandName)
		builder.WriteString("\n")
	}
	builder.WriteString("Workflow ID: ")
	builder.WriteString(definition.WorkflowID)
	builder.WriteString("\nRun ID: ")
	builder.WriteString(run.RunID)
	if goalID := strings.TrimSpace(run.GoalID); goalID != "" {
		builder.WriteString("\nGoal ID: ")
		builder.WriteString(goalID)
	}
	if goalTaskID := strings.TrimSpace(run.GoalTaskID); goalTaskID != "" {
		builder.WriteString("\nGoal task ID: ")
		builder.WriteString(goalTaskID)
	}
	builder.WriteString("\n\n")
	if len(run.Input) > 0 {
		if encoded, err := json.MarshalIndent(run.Input, "", "  "); err == nil {
			builder.WriteString("Run input:\n```json\n")
			builder.Write(encoded)
			builder.WriteString("\n```\n\n")
		}
	}
	if len(definition.Nodes) > 0 {
		builder.WriteString("DAG nodes:\n")
		for index, node := range definition.Nodes {
			builder.WriteString(fmt.Sprintf("%d. %s - %s", index+1, node.NodeKey, node.Title))
			if nodeRunID := nodeRunIDForNodeKey(run.NodeRuns, node.NodeKey); nodeRunID != "" {
				builder.WriteString(" (node_run_id: ")
				builder.WriteString(nodeRunID)
				builder.WriteString(")")
			}
			if len(node.DependsOn) > 0 {
				builder.WriteString(" (depends on: ")
				builder.WriteString(strings.Join(node.DependsOn, ", "))
				builder.WriteString(")")
			}
			if node.ExecutorType != "" {
				builder.WriteString(" [executor: ")
				builder.WriteString(string(node.ExecutorType))
				builder.WriteString("]")
			}
			builder.WriteString("\n")
		}
		builder.WriteString("\n")
	}
	if manifest := workflowNodeRunManifest(definition, run); len(manifest) > 0 {
		if encoded, err := json.MarshalIndent(manifest, "", "  "); err == nil {
			builder.WriteString("Node task metadata contract:\n```json\n")
			builder.Write(encoded)
			builder.WriteString("\n```\n")
			builder.WriteString("When launching a subagent or task for a node, pass the matching metadata fields. If the task tool has no metadata field, include this JSON in the subagent prompt.\n\n")
		}
	}
	script := strings.TrimSpace(definition.Script)
	if script != "" {
		builder.WriteString("Reusable JS workflow script:\n```js\n")
		builder.WriteString(script)
		builder.WriteString("\n```\n\n")
	}
	builder.WriteString("Execute the workflow as an orchestration plan. Use Room members or subagents when a node can run independently, preserve evidence for each node, and synthesize the final result back into the Room goal.")
	return builder.String()
}

func renderRoomNodeInstruction(
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptAgentCall,
	metadata map[string]string,
) string {
	var builder strings.Builder
	builder.WriteString("Run this workflow node in the current Room.\n\n")
	builder.WriteString("Workflow: ")
	builder.WriteString(definition.Title)
	builder.WriteString("\nWorkflow ID: ")
	builder.WriteString(definition.WorkflowID)
	builder.WriteString("\nRun ID: ")
	builder.WriteString(run.RunID)
	if goalID := strings.TrimSpace(run.GoalID); goalID != "" {
		builder.WriteString("\nGoal ID: ")
		builder.WriteString(goalID)
	}
	if goalTaskID := strings.TrimSpace(run.GoalTaskID); goalTaskID != "" {
		builder.WriteString("\nGoal task ID: ")
		builder.WriteString(goalTaskID)
	}
	builder.WriteString("\nNode: ")
	builder.WriteString(nodeRun.NodeKey)
	if nodeTitle := workflowNodeTitle(definition.Nodes, nodeRun.NodeKey); nodeTitle != "" {
		builder.WriteString(" - ")
		builder.WriteString(nodeTitle)
	}
	builder.WriteString("\nNode run ID: ")
	builder.WriteString(nodeRun.NodeRunID)
	builder.WriteString("\nAttempt: ")
	builder.WriteString(fmt.Sprintf("%d", nodeRun.Attempt))
	if nodeRun.ExecutorType != "" {
		builder.WriteString("\nExecutor: ")
		builder.WriteString(string(nodeRun.ExecutorType))
	}
	if call.Label != "" {
		builder.WriteString("\nScript label: ")
		builder.WriteString(call.Label)
	}
	if call.Key != "" {
		builder.WriteString("\nScript call key: ")
		builder.WriteString(call.Key)
	}
	if call.Checkpoint != "" {
		builder.WriteString("\nCheckpoint: ")
		builder.WriteString(call.Checkpoint)
	}
	if call.Phase != "" {
		builder.WriteString("\nPhase: ")
		builder.WriteString(call.Phase)
	}
	if call.AgentType != "" {
		builder.WriteString("\nRequested agent type: ")
		builder.WriteString(call.AgentType)
	}
	builder.WriteString("\n\nTask metadata:\n```json\n")
	if encoded, err := json.MarshalIndent(metadata, "", "  "); err == nil {
		builder.Write(encoded)
	}
	builder.WriteString("\n```\n")
	builder.WriteString("When launching a subagent or task for this node, pass these metadata fields. If the task tool has no metadata field, include this JSON in the subagent prompt.\n\n")
	workflowWriteCommandContext(&builder, run)
	if len(nodeRun.Input) > 0 {
		if encoded, err := json.MarshalIndent(nodeRun.Input, "", "  "); err == nil {
			builder.WriteString("Node input:\n```json\n")
			builder.Write(encoded)
			builder.WriteString("\n```\n\n")
		}
	}
	if len(call.Schema) > 0 {
		if encoded, err := json.MarshalIndent(call.Schema, "", "  "); err == nil {
			builder.WriteString("Structured output schema:\n```json\n")
			builder.Write(encoded)
			builder.WriteString("\n```\n\n")
		}
	}
	builder.WriteString("Workflow node prompt:\n")
	builder.WriteString(call.Prompt)
	builder.WriteString("\n\nExecute only this node attempt, preserve evidence, and report progress or completion back to the Room.")
	return builder.String()
}

func workflowWriteCommandContext(builder *strings.Builder, run protocol.WorkflowRun) {
	if builder == nil {
		return
	}
	contextValue, ok := workflowMap(run.Input["command_context"])
	if !ok || len(contextValue) == 0 {
		return
	}
	commandName := workflowString(contextValue["command_name"])
	description := workflowString(contextValue["description"])
	argumentHint := workflowString(contextValue["argument_hint"])
	commandFilePath := workflowString(contextValue["command_file_path"])
	commandBody := workflowString(contextValue["command_body"])
	builder.WriteString("Claude slash command context:\n")
	if commandName != "" {
		builder.WriteString("Command: /")
		builder.WriteString(commandName)
		builder.WriteString("\n")
	}
	if description != "" {
		builder.WriteString("Description: ")
		builder.WriteString(description)
		builder.WriteString("\n")
	}
	if argumentHint != "" {
		builder.WriteString("Argument hint: ")
		builder.WriteString(argumentHint)
		builder.WriteString("\n")
	}
	if commandFilePath != "" {
		builder.WriteString("Command file: ")
		builder.WriteString(commandFilePath)
		builder.WriteString("\n")
	}
	if commandBody != "" {
		builder.WriteString("Command markdown:\n````markdown\n")
		builder.WriteString(commandBody)
		builder.WriteString("\n````\n")
	} else if encoded, err := json.MarshalIndent(contextValue, "", "  "); err == nil {
		builder.WriteString("Command metadata:\n```json\n")
		builder.Write(encoded)
		builder.WriteString("\n```\n")
	}
	builder.WriteString("\n")
}

func workflowNodeRunManifest(definition protocol.WorkflowDefinition, run protocol.WorkflowRun) []map[string]string {
	if len(definition.Nodes) == 0 || len(run.NodeRuns) == 0 {
		return nil
	}
	items := make([]map[string]string, 0, len(definition.Nodes))
	for _, node := range definition.Nodes {
		nodeRunID := nodeRunIDForNodeKey(run.NodeRuns, node.NodeKey)
		if nodeRunID == "" {
			continue
		}
		item := map[string]string{
			"workflow_id": definition.WorkflowID,
			"run_id":      run.RunID,
			"node_key":    node.NodeKey,
			"node_run_id": nodeRunID,
		}
		if goalID := strings.TrimSpace(run.GoalID); goalID != "" {
			item["goal_id"] = goalID
		}
		if goalTaskID := strings.TrimSpace(run.GoalTaskID); goalTaskID != "" {
			item["goal_task_id"] = goalTaskID
		}
		items = append(items, item)
	}
	return items
}

func nodeRunIDForNodeKey(nodeRuns []protocol.WorkflowNodeRun, nodeKey string) string {
	nodeKey = strings.TrimSpace(nodeKey)
	for _, nodeRun := range nodeRuns {
		if strings.TrimSpace(nodeRun.NodeKey) == nodeKey {
			return strings.TrimSpace(nodeRun.NodeRunID)
		}
	}
	return ""
}

func (s *Service) nodeRunForAgentCall(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	call workflowScriptAgentCall,
	used map[string]struct{},
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	if nodeRunID := workflowScriptMetadata(call, "node_run_id"); nodeRunID != "" {
		nodeRun, ok := findAvailableWorkflowNodeRunByID(run.NodeRuns, nodeRunID, used)
		if !ok {
			return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced unavailable node_run_id %q", nodeRunID)
		}
		return nodeRun, run, nil
	}

	preferredKey := normalizeSlug(workflowFirstNonEmpty(workflowScriptMetadata(call, "node_key"), call.Label))
	if preferredKey != "" {
		if nodeRun, ok := findAvailableWorkflowNodeRunByKey(run.NodeRuns, preferredKey, used); ok {
			return nodeRun, run, nil
		}
		return s.createDynamicNodeRunForAgentCall(ctx, run, call, preferredKey, callIndex)
	}

	if nodeRun, ok := singleAvailableWorkflowNodeRun(run.NodeRuns, used); ok {
		return nodeRun, run, nil
	}
	return s.createDynamicNodeRunForAgentCall(ctx, run, call, "", callIndex)
}

func (s *Service) createDynamicNodeRunForAgentCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptAgentCall,
	parentNodeKey string,
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	now := s.nowFn()
	nodeKey := uniqueDynamicWorkflowNodeKey(run.NodeRuns, call, parentNodeKey, callIndex)
	input := map[string]any{
		"dynamic":    true,
		"call_key":   call.Key,
		"call_index": callIndex,
		"label":      call.Label,
		"checkpoint": call.Checkpoint,
		"phase":      call.Phase,
		"agent_type": call.AgentType,
		"prompt":     call.Prompt,
		"schema":     call.Schema,
		"metadata":   call.Metadata,
		"retry":      call.Retry,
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
		ExecutorType: protocol.WorkflowExecutorTypeAgent,
		SessionKey:   run.SessionKey,
		Input:        input,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "dynamic_node_queued",
		Message:   "Workflow script created a dynamic node run.",
		Payload: map[string]any{
			"node_run_id":     nodeRun.NodeRunID,
			"node_key":        nodeRun.NodeKey,
			"call_key":        call.Key,
			"parent_node_key": parentNodeKey,
			"label":           call.Label,
			"checkpoint":      call.Checkpoint,
			"call_index":      callIndex,
		},
		CreatedAt: now,
	}
	createdRun, err := s.repo.CreateDynamicNodeRun(ctx, run.OwnerUserID, nodeRun, event)
	if err != nil {
		return protocol.WorkflowNodeRun{}, run, err
	}
	if createdRun == nil {
		return protocol.WorkflowNodeRun{}, run, ErrRunNotFound
	}
	createdNodeRun, ok := findWorkflowNodeRunByID(createdRun.NodeRuns, nodeRun.NodeRunID)
	if !ok {
		return protocol.WorkflowNodeRun{}, *createdRun, fmt.Errorf("dynamic workflow node run not found after create: %s", nodeRun.NodeRunID)
	}
	return createdNodeRun, *createdRun, nil
}

func workflowNodeCallMetadata(definition protocol.WorkflowDefinition, run protocol.WorkflowRun, nodeRun protocol.WorkflowNodeRun, call workflowScriptAgentCall) map[string]string {
	metadata := map[string]string{
		"workflow_id": definition.WorkflowID,
		"run_id":      run.RunID,
		"node_key":    nodeRun.NodeKey,
		"node_run_id": nodeRun.NodeRunID,
	}
	if goalID := strings.TrimSpace(run.GoalID); goalID != "" {
		metadata["goal_id"] = goalID
	}
	if goalTaskID := strings.TrimSpace(run.GoalTaskID); goalTaskID != "" {
		metadata["goal_task_id"] = goalTaskID
	}
	if call.Label != "" {
		metadata["workflow_call_label"] = call.Label
	}
	if call.Key != "" {
		metadata["workflow_call_key"] = call.Key
	}
	if call.Checkpoint != "" {
		metadata["workflow_checkpoint"] = call.Checkpoint
	}
	if call.Phase != "" {
		metadata["workflow_phase"] = call.Phase
	}
	if call.AgentType != "" {
		metadata["workflow_agent_type"] = call.AgentType
	}
	for key, value := range call.Metadata {
		if _, reserved := metadata[key]; reserved {
			continue
		}
		metadata[key] = value
	}
	return metadata
}

func workflowRunStatusFromScriptValue(value any) (protocol.WorkflowRunStatus, string, string) {
	status := protocol.WorkflowRunStatusSucceeded
	summary := ""
	errorMessage := ""
	if payload, ok := value.(map[string]any); ok {
		summary = workflowString(payload["summary"])
		errorMessage = workflowString(payload["error"])
		switch strings.ToLower(strings.TrimSpace(workflowString(payload["status"]))) {
		case "failed", "failure", "error":
			status = protocol.WorkflowRunStatusFailed
			errorMessage = workflowFirstNonEmpty(workflowString(payload["error"]), summary)
		case "needs_retry", "needs-retry", "needs retry", "retry":
			status = protocol.WorkflowRunStatusFailed
			errorMessage = workflowFirstNonEmpty(workflowString(payload["error"]), summary)
		case "cancelled", "canceled":
			status = protocol.WorkflowRunStatusCancelled
			errorMessage = workflowFirstNonEmpty(workflowString(payload["error"]), summary)
		case "":
			if errorMessage != "" {
				status = protocol.WorkflowRunStatusFailed
			}
		default:
			errorMessage = ""
		}
	}
	return status, summary, errorMessage
}

func workflowScriptMetadata(call workflowScriptAgentCall, key string) string {
	if call.Metadata == nil {
		return ""
	}
	return strings.TrimSpace(call.Metadata[key])
}

func workflowAgentCallSummaries(calls []workflowScriptAgentCall) []map[string]any {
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
			"agent_type": call.AgentType,
			"node_key":   workflowScriptMetadata(call, "node_key"),
		})
	}
	return result
}

func workflowChildCallSummaries(calls []workflowScriptWorkflowCall) []map[string]any {
	if len(calls) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(calls))
	for index, call := range calls {
		result = append(result, map[string]any{
			"index":       index,
			"key":         call.Key,
			"name":        call.Name,
			"workflow_id": call.WorkflowID,
			"label":       call.Label,
			"checkpoint":  call.Checkpoint,
			"phase":       call.Phase,
			"args":        call.Args,
		})
	}
	return result
}

func (s *Service) persistWorkflowScriptArtifacts(ctx context.Context, run protocol.WorkflowRun, result workflowScriptResult, createdAt time.Time) ([]protocol.WorkflowArtifact, error) {
	if len(result.Artifacts) == 0 {
		return nil, nil
	}
	artifacts := make([]protocol.WorkflowArtifact, 0, len(result.Artifacts))
	for _, item := range result.Artifacts {
		artifact := protocol.WorkflowArtifact{
			ArtifactID: workflowArtifactID(run.RunID, item),
			RunID:      run.RunID,
			NodeID:     workflowArtifactNodeID(run.NodeRuns, item),
			Kind:       item.Kind,
			Title:      item.Title,
			URI:        item.URI,
			Content:    item.Content,
			CreatedAt:  createdAt,
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts, s.repo.CreateArtifacts(ctx, artifacts)
}

func workflowArtifactID(runID string, item workflowScriptArtifact) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		strings.TrimSpace(runID),
		item.NodeRunID,
		item.NodeKey,
		item.Kind,
		item.Title,
		item.URI,
		item.Content,
	}, "\x00")))
	return "wfa-" + fmt.Sprintf("%x", sum[:])[:40]
}

func workflowArtifactNodeID(nodeRuns []protocol.WorkflowNodeRun, item workflowScriptArtifact) string {
	if item.NodeRunID != "" {
		if nodeRun, ok := findWorkflowNodeRunByID(nodeRuns, item.NodeRunID); ok {
			return strings.TrimSpace(nodeRun.NodeID)
		}
	}
	if item.NodeKey != "" {
		for _, nodeRun := range nodeRuns {
			if strings.TrimSpace(nodeRun.NodeKey) == item.NodeKey {
				return strings.TrimSpace(nodeRun.NodeID)
			}
		}
	}
	return ""
}

func workflowArtifactSummaries(artifacts []protocol.WorkflowArtifact) []map[string]any {
	if len(artifacts) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(artifacts))
	for _, artifact := range artifacts {
		result = append(result, map[string]any{
			"artifact_id": artifact.ArtifactID,
			"node_id":     artifact.NodeID,
			"kind":        artifact.Kind,
			"title":       artifact.Title,
			"uri":         artifact.URI,
		})
	}
	return result
}

func findAvailableWorkflowNodeRunByID(nodeRuns []protocol.WorkflowNodeRun, nodeRunID string, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	for _, nodeRun := range nodeRuns {
		if strings.TrimSpace(nodeRun.NodeRunID) != nodeRunID || !workflowNodeRunDispatchable(nodeRun, used) {
			continue
		}
		return nodeRun, true
	}
	return protocol.WorkflowNodeRun{}, false
}

func findAvailableWorkflowNodeRunByKey(nodeRuns []protocol.WorkflowNodeRun, nodeKey string, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	nodeKey = normalizeSlug(nodeKey)
	if nodeKey == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	for _, nodeRun := range nodeRuns {
		if normalizeSlug(nodeRun.NodeKey) != nodeKey || !workflowNodeRunDispatchable(nodeRun, used) {
			continue
		}
		return nodeRun, true
	}
	return protocol.WorkflowNodeRun{}, false
}

func singleAvailableWorkflowNodeRun(nodeRuns []protocol.WorkflowNodeRun, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	var selected protocol.WorkflowNodeRun
	count := 0
	for _, nodeRun := range nodeRuns {
		if !workflowNodeRunDispatchable(nodeRun, used) {
			continue
		}
		selected = nodeRun
		count++
	}
	return selected, count == 1
}

func workflowNodeRunDispatchable(nodeRun protocol.WorkflowNodeRun, used map[string]struct{}) bool {
	if _, exists := used[nodeRun.NodeRunID]; exists {
		return false
	}
	return nodeRun.Status == protocol.WorkflowNodeRunStatusPending && strings.TrimSpace(nodeRun.TaskID) == ""
}

func workflowTrackedAgentCallNodeRun(nodeRuns []protocol.WorkflowNodeRun, callKey string, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	callKey = strings.TrimSpace(callKey)
	if callKey == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	var selected protocol.WorkflowNodeRun
	for _, nodeRun := range nodeRuns {
		if _, exists := used[nodeRun.NodeRunID]; exists {
			continue
		}
		if workflowNodeRunCallKey(nodeRun) != callKey {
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

func workflowNodeRunStartupRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun) bool {
	if workflowNodeRunHasRedispatch(events, nodeRun.NodeRunID) {
		return false
	}
	if workflowNodeDispatchStartedCount(events, nodeRun.NodeRunID) > 1 {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending:
		return strings.TrimSpace(nodeRun.TaskID) == ""
	case protocol.WorkflowNodeRunStatusRunning:
		return true
	default:
		return false
	}
}

func workflowNodeRunHasRedispatch(events []protocol.WorkflowEvent, nodeRunID string) bool {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return false
	}
	for _, event := range events {
		if event.EventType != "node_dispatch_started" || workflowString(event.Payload["node_run_id"]) != nodeRunID {
			continue
		}
		if workflowString(event.Payload["redispatch_source"]) != "" {
			return true
		}
	}
	return false
}

func workflowNodeDispatchStartedCount(events []protocol.WorkflowEvent, nodeRunID string) int {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return 0
	}
	count := 0
	for _, event := range events {
		if event.EventType != "node_dispatch_started" || workflowString(event.Payload["node_run_id"]) != nodeRunID {
			continue
		}
		count++
	}
	return count
}

func findWorkflowNodeRunByID(nodeRuns []protocol.WorkflowNodeRun, nodeRunID string) (protocol.WorkflowNodeRun, bool) {
	nodeRunID = strings.TrimSpace(nodeRunID)
	for _, nodeRun := range nodeRuns {
		if strings.TrimSpace(nodeRun.NodeRunID) == nodeRunID {
			return nodeRun, true
		}
	}
	return protocol.WorkflowNodeRun{}, false
}

func uniqueDynamicWorkflowNodeKey(nodeRuns []protocol.WorkflowNodeRun, call workflowScriptAgentCall, parentNodeKey string, callIndex int) string {
	base := normalizeSlug(workflowFirstNonEmpty(parentNodeKey, workflowScriptMetadata(call, "node_key"), call.Label, call.Checkpoint))
	if base == "" {
		base = "agent"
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
