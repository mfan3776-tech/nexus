// INPUT: JS workflow helper calls, persisted node attempts, Room context, and dispatch recovery options.
// OUTPUT: Agent node scheduling, dynamic node creation, durable dispatch claims, and run progression events.
// POS: Workflow script execution dispatcher that bridges reusable definitions to Room-backed agent work.
package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	sdkprotocol "github.com/nexus-research-lab/nexus-agent-sdk-bridge/protocol"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
)

type roomRunner interface {
	HandleChat(context.Context, roomrealtime.ChatRequest) error
	GetConversationContext(context.Context, string) (*protocol.ConversationContextAggregate, error)
}

type workflowDispatchOptions struct {
	RedispatchActiveCalls  bool
	RedispatchMissingTasks bool
	ResumeEvent            *workflowResumeEvent
}

type workflowResumeEvent struct {
	Reason        string
	Source        string
	CheckpointKey string
	Response      any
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
	dispatchOptions = workflowDispatchOptionsForRun(*run, dispatchOptions)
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
		return s.recordRunScriptFailure(ctx, *current, err, scriptResult)
	}
	if len(scriptResult.HumanCalls) > 0 {
		current := *run
		if len(scriptResult.AgentCalls) > 0 || len(scriptResult.WorkflowCalls) > 0 || len(scriptResult.RoomCalls) > 0 || len(scriptResult.ToolCalls) > 0 {
			updatedRun, err := s.dispatchWorkflowPendingCalls(ctx, definition, current, scriptResult, dispatchOptions)
			if err != nil {
				return updatedRun, err
			}
			if updatedRun != nil {
				current = *updatedRun
			}
			dispatchOptions.ResumeEvent = nil
		}
		if dispatchOptions.ResumeEvent != nil {
			updatedRun, err := s.recordRunResumed(ctx, current, dispatchOptions.ResumeEvent)
			if err != nil {
				return nil, err
			}
			if updatedRun != nil {
				current = *updatedRun
			}
		}
		return s.recordRunScriptWaitingForHuman(ctx, definition, current, scriptResult)
	}
	if len(scriptResult.AgentCalls) == 0 && len(scriptResult.WorkflowCalls) == 0 && len(scriptResult.RoomCalls) == 0 && len(scriptResult.ToolCalls) == 0 {
		current, err := s.recordRunResumed(ctx, *run, dispatchOptions.ResumeEvent)
		if err != nil {
			return nil, err
		}
		if scriptResult.Pending {
			return s.recordRunScriptYielded(ctx, definition, *current, scriptResult)
		}
		return s.recordRunScriptCompleted(ctx, *current, scriptResult)
	}
	return s.dispatchWorkflowPendingCalls(ctx, definition, *run, scriptResult, dispatchOptions)
}

func (s *Service) dispatchWorkflowPendingCalls(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	scriptResult workflowScriptResult,
	options workflowDispatchOptions,
) (*protocol.WorkflowRun, error) {
	current := run
	resumeSource := ""
	if options.ResumeEvent != nil {
		resumeSource = strings.TrimSpace(options.ResumeEvent.Source)
	}
	mayDispatchAgents := workflowAgentCallsMayDispatch(current, scriptResult.AgentCalls, options)
	mayDispatchWorkflows := workflowChildCallsMayDispatch(current, scriptResult.WorkflowCalls, options)
	mayDispatchRooms := workflowRoomCallsMayDispatch(current, scriptResult.RoomCalls, options)
	mayDispatchTools := workflowToolCallsMayDispatch(current, scriptResult.ToolCalls, options)
	mayDispatch := mayDispatchAgents || mayDispatchWorkflows || mayDispatchRooms || mayDispatchTools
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
	if len(scriptResult.WorkflowCalls) > 0 {
		updatedRun, err := s.dispatchWorkflowChildCalls(ctx, definition, current, scriptResult.WorkflowCalls, options, resumeSource)
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	if len(scriptResult.RoomCalls) > 0 {
		updatedRun, err := s.dispatchWorkflowRoomCalls(ctx, definition, current, scriptResult.RoomCalls, options, resumeSource)
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	if len(scriptResult.ToolCalls) > 0 {
		autoResumeToolCalls := len(scriptResult.AgentCalls) == 0 &&
			len(scriptResult.WorkflowCalls) == 0 &&
			len(scriptResult.RoomCalls) == 0 &&
			len(scriptResult.HumanCalls) == 0
		updatedRun, err := s.dispatchWorkflowToolCalls(ctx, definition, current, scriptResult.ToolCalls, options, resumeSource, autoResumeToolCalls)
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	if len(scriptResult.AgentCalls) == 0 {
		return &current, nil
	}
	contextValue, defaultTargetAgentIDs, err := s.resolveRoomRunContextAndDefaultTargets(ctx, run.ConversationID)
	if err != nil {
		return s.recordRunDispatchFailure(ctx, run, err)
	}
	usedNodeRuns := map[string]struct{}{}
	for index, call := range scriptResult.AgentCalls {
		selected, selectedTracked := workflowTrackedAgentCallNodeRun(current.NodeRuns, call.Key, usedNodeRuns)
		nextRun := current
		redispatchSource := ""
		if resumeSource != "" {
			redispatchSource = resumeSource
		}
		if selectedTracked {
			if !workflowAgentCallRedispatchable(current.Events, selected, options) {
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

func (s *Service) dispatchWorkflowChildCalls(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	calls []workflowScriptWorkflowCall,
	options workflowDispatchOptions,
	resumeSource string,
) (*protocol.WorkflowRun, error) {
	current := run
	usedNodeRuns := map[string]struct{}{}
	for index, call := range calls {
		selected, selectedTracked := workflowTrackedWorkflowCallNodeRun(current.NodeRuns, call.Key, usedNodeRuns)
		nextRun := current
		redispatchSource := ""
		if resumeSource != "" {
			redispatchSource = resumeSource
		}
		if selectedTracked {
			if !workflowChildCallRedispatchable(current.Events, selected, options) {
				continue
			}
		} else {
			var err error
			selected, nextRun, err = s.nodeRunForWorkflowCall(ctx, current, call, usedNodeRuns, index)
			if err != nil {
				return s.recordRunDispatchFailure(ctx, current, err)
			}
		}
		current = nextRun
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		updatedRun, err := s.dispatchWorkflowNodeWorkflowCall(ctx, definition, current, selected, call, index, redispatchSource)
		if err != nil {
			return updatedRun, err
		}
		if updatedRun != nil {
			current = *updatedRun
		}
	}
	return &current, nil
}

func workflowAgentCallsMayDispatch(run protocol.WorkflowRun, calls []workflowScriptAgentCall, options workflowDispatchOptions) bool {
	usedNodeRuns := map[string]struct{}{}
	for _, call := range calls {
		selected, selectedTracked := workflowTrackedAgentCallNodeRun(run.NodeRuns, call.Key, usedNodeRuns)
		if !selectedTracked {
			return true
		}
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		if workflowAgentCallRedispatchable(run.Events, selected, options) {
			return true
		}
	}
	return false
}

func workflowChildCallsMayDispatch(run protocol.WorkflowRun, calls []workflowScriptWorkflowCall, options workflowDispatchOptions) bool {
	usedNodeRuns := map[string]struct{}{}
	for _, call := range calls {
		selected, selectedTracked := workflowTrackedWorkflowCallNodeRun(run.NodeRuns, call.Key, usedNodeRuns)
		if !selectedTracked {
			return true
		}
		usedNodeRuns[selected.NodeRunID] = struct{}{}
		if workflowChildCallRedispatchable(run.Events, selected, options) {
			return true
		}
	}
	return false
}

func workflowAgentCallRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun, options workflowDispatchOptions) bool {
	if options.RedispatchActiveCalls && workflowNodeRunStartupRedispatchable(events, nodeRun) {
		return true
	}
	return options.RedispatchMissingTasks && workflowNodeRunMissingTaskRedispatchable(events, nodeRun)
}

func workflowChildCallRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun, options workflowDispatchOptions) bool {
	if options.RedispatchActiveCalls && workflowChildNodeRunStartupRedispatchable(events, nodeRun) {
		return true
	}
	return options.RedispatchMissingTasks && workflowChildNodeRunMissingTaskRedispatchable(events, nodeRun)
}

func workflowDispatchOptionsForRun(run protocol.WorkflowRun, options workflowDispatchOptions) workflowDispatchOptions {
	if run.Status == protocol.WorkflowRunStatusPaused {
		options.RedispatchMissingTasks = false
	}
	return options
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
	refs := workflowMetadataTargetRefs(workflowAgentCallStringMetadata(call))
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

func workflowAgentCallStructuredMetadata(call workflowScriptAgentCall) map[string]any {
	if len(call.StructuredMetadata) > 0 {
		return cloneStructuredWorkflowMetadata(call.StructuredMetadata)
	}
	return workflowScriptStructuredMetadataFromStrings(call.Metadata)
}

func workflowAgentCallStringMetadata(call workflowScriptAgentCall) map[string]string {
	if len(call.Metadata) > 0 {
		return normalizeWorkflowScriptStringMetadata(call.Metadata)
	}
	return workflowScriptStringMetadata(call.StructuredMetadata)
}

func workflowWorkflowCallStructuredMetadata(call workflowScriptWorkflowCall) map[string]any {
	if len(call.StructuredMetadata) > 0 {
		return cloneStructuredWorkflowMetadata(call.StructuredMetadata)
	}
	return workflowScriptStructuredMetadataFromStrings(call.Metadata)
}

func cloneStructuredWorkflowMetadata(source map[string]any) map[string]any {
	if len(source) == 0 {
		return nil
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		normalized, ok := normalizeWorkflowScriptMetadataValue(value)
		if ok {
			result[key] = normalized
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowStructuredMetadata(value any) map[string]any {
	source, ok := workflowMap(value)
	if !ok || len(source) == 0 {
		return nil
	}
	return normalizeWorkflowScriptStructuredMetadata(source)
}

func workflowInputTargetRefs(input map[string]any) []string {
	if len(input) == 0 {
		return nil
	}
	refs := make([]string, 0, 2)
	for _, key := range workflowTargetRefKeys {
		refs = appendWorkflowTargetRefsValue(refs, input[key])
	}
	if metadata, ok := workflowMap(input["metadata"]); ok {
		for _, key := range workflowTargetRefKeys {
			refs = appendWorkflowTargetRefsValue(refs, metadata[key])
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

func appendWorkflowTargetRefsValue(refs []string, value any) []string {
	switch typed := value.(type) {
	case []any:
		for _, item := range typed {
			refs = appendWorkflowTargetRefsValue(refs, item)
		}
		return refs
	case []string:
		for _, item := range typed {
			refs = appendWorkflowTargetRefs(refs, item)
		}
		return refs
	default:
		return appendWorkflowTargetRefs(refs, workflowScriptMetadataStringValue(value))
	}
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
	updatedRun, err := s.repo.UpdateRunStatusGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusRunning,
		"",
		"",
		&now,
		nil,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	return updatedRun, nil
}

func (s *Service) recordRunResumed(ctx context.Context, run protocol.WorkflowRun, resume *workflowResumeEvent) (*protocol.WorkflowRun, error) {
	if resume == nil {
		return &run, nil
	}
	now := s.nowFn()
	source := workflowFirstNonEmpty(strings.TrimSpace(resume.Source), "unknown")
	payload := map[string]any{
		"reason": strings.TrimSpace(resume.Reason),
		"source": source,
	}
	if checkpointKey := strings.TrimSpace(resume.CheckpointKey); checkpointKey != "" {
		payload["checkpoint_key"] = checkpointKey
	}
	resolvedCheckpointKey := workflowLatestWaitingHumanCheckpointKey(run, strings.TrimSpace(resume.CheckpointKey))
	state := workflowRunResumeState(run, resume)
	if state != nil {
		payload["state"] = state
		if resolvedCheckpointKey != "" {
			payload["resolved_checkpoint_key"] = resolvedCheckpointKey
		}
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "run_resumed",
		Message:   "Workflow run resumed.",
		Payload:   payload,
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	execution.Script.Status = protocol.WorkflowRunScriptStatusRunning
	workflowExecutionClearTerminal(execution)
	if state != nil {
		execution.Script.State = cloneWorkflowExecutionMap(state)
		execution.Script.StateCaptured = true
	}
	workflowExecutionRemoveWaitingHuman(execution, resolvedCheckpointKey)
	execution.UpdatedAt = now
	updatedRun, err := s.repo.UpdateRunControlStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusRunning,
		"",
		nil,
		false,
		execution,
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
		s.notifyWorkflowRunChanged(ctx, "run_resumed", *updatedRun)
		return updatedRun, err
	}
	return &run, err
}

func (s *Service) recordRunScriptRetryStarted(ctx context.Context, run protocol.WorkflowRun, resume *workflowResumeEvent) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	source := "manual"
	reason := "Retry failed workflow JS script."
	checkpointKey := ""
	if resume != nil {
		source = workflowFirstNonEmpty(strings.TrimSpace(resume.Source), source)
		reason = workflowFirstNonEmpty(strings.TrimSpace(resume.Reason), reason)
		checkpointKey = strings.TrimSpace(resume.CheckpointKey)
	}
	payload := map[string]any{
		"reason": reason,
		"source": source,
	}
	if checkpointKey != "" {
		payload["checkpoint_key"] = checkpointKey
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_retry_started",
		Message:   "Workflow JS script retry started.",
		Payload:   payload,
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	if execution.Script.Attempt < 1 {
		execution.Script.Attempt = 1
	}
	execution.Script.Attempt++
	execution.Script.Status = protocol.WorkflowRunScriptStatusRetrying
	workflowExecutionClearTerminal(execution)
	execution.WaitingHumanCheckpoints = nil
	execution.FinalResult = nil
	execution.UpdatedAt = now
	updatedRun, err := s.repo.RestartRunForScriptRetryWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusFailed),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_retry_started", *updatedRun)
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
	if len(artifacts) > 0 {
		run, err = s.reloadWorkflowRun(ctx, run)
		if err != nil {
			return nil, err
		}
	}
	runStatus, summary, errorMessage := workflowRunStatusFromScriptValue(result.Value)
	phases := workflowScriptPhaseNames(result.Checkpoints)
	payload := map[string]any{
		"value":            result.Value,
		"checkpoint_count": len(result.Checkpoints),
		"checkpoints":      result.Checkpoints,
		"phase_count":      len(phases),
		"phases":           phases,
		"artifact_count":   len(artifacts),
		"artifacts":        workflowArtifactSummaries(artifacts),
		"log_count":        len(result.Logs),
		"logs":             result.Logs,
	}
	if workflowScriptResultStateCaptured(result) {
		payload["state"] = cloneMap(result.State)
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_completed",
		Message:   "Workflow JS script completed.",
		Payload:   payload,
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	execution.Script.Status = protocol.WorkflowRunScriptStatusCompleted
	workflowExecutionCaptureCommittedState(execution, result)
	execution.Script.Failure = nil
	execution.WaitingHumanCheckpoints = nil
	execution.FinalResult = &protocol.WorkflowRunFinalResultSnapshot{Value: cloneWorkflowExecutionValue(result.Value), EventID: event.EventID, CompletedAt: now}
	workflowExecutionSetTerminal(execution, runStatus, protocol.WorkflowRunTerminalKindResult, event, errorMessage)
	workflowExecutionUpdatePhase(execution, result.Checkpoints)
	execution.UpdatedAt = now
	updatedRun, err := s.repo.UpdateRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		runStatus,
		summary,
		errorMessage,
		&now,
		&now,
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if updatedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_completed", *updatedRun)
		if _, parentErr := s.recordWorkflowChildRunTerminal(ctx, *updatedRun); parentErr != nil && err == nil {
			err = parentErr
		}
	}
	return updatedRun, err
}

func (s *Service) recordRunScriptYielded(ctx context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun, result workflowScriptResult) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	artifacts, err := s.persistWorkflowScriptArtifacts(ctx, run, result, now)
	if err != nil {
		return nil, err
	}
	if len(artifacts) > 0 {
		run, err = s.reloadWorkflowRun(ctx, run)
		if err != nil {
			return nil, err
		}
	}
	phases := workflowScriptPhaseNames(result.Checkpoints)
	payload := map[string]any{
		"workflow_id":      definition.WorkflowID,
		"pending":          result.Pending,
		"agent_calls":      workflowAgentCallSummaries(result.AgentCalls),
		"workflow_calls":   workflowChildCallSummaries(result.WorkflowCalls),
		"room_calls":       workflowRoomCallSummaries(result.RoomCalls),
		"tool_calls":       workflowToolCallSummaries(result.ToolCalls),
		"human_calls":      workflowHumanCallSummaries(result.HumanCalls),
		"checkpoint_count": len(result.Checkpoints),
		"checkpoints":      result.Checkpoints,
		"phase_count":      len(phases),
		"phases":           phases,
		"artifact_count":   len(artifacts),
		"artifacts":        workflowArtifactSummaries(artifacts),
		"log_count":        len(result.Logs),
		"logs":             result.Logs,
	}
	if workflowScriptResultStateCaptured(result) {
		payload["state"] = cloneMap(result.State)
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_yielded",
		Message:   "Workflow JS script yielded pending calls.",
		Payload:   payload,
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	execution.Script.Status = protocol.WorkflowRunScriptStatusYielded
	workflowExecutionClearTerminal(execution)
	workflowExecutionCaptureCommittedState(execution, result)
	execution.Script.Failure = nil
	execution.WaitingHumanCheckpoints = nil
	execution.FinalResult = nil
	workflowExecutionUpdatePhase(execution, result.Checkpoints)
	execution.UpdatedAt = now
	updatedRun, err := s.repo.UpdateRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusRunning,
		run.Summary,
		"",
		&now,
		nil,
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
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

func (s *Service) recordRunScriptFailure(ctx context.Context, run protocol.WorkflowRun, cause error, results ...workflowScriptResult) (*protocol.WorkflowRun, error) {
	now := s.nowFn()
	message := "Workflow JS script could not be executed."
	if cause != nil {
		message = cause.Error()
	}
	var result workflowScriptResult
	if len(results) > 0 {
		result = results[0]
	}
	artifacts, err := s.persistWorkflowScriptArtifacts(ctx, run, result, now)
	if err != nil {
		return nil, err
	}
	if len(artifacts) > 0 {
		run, err = s.reloadWorkflowRun(ctx, run)
		if err != nil {
			return nil, err
		}
	}
	phases := workflowScriptPhaseNames(result.Checkpoints)
	payload := map[string]any{
		"error":            message,
		"pending":          result.Pending,
		"agent_calls":      workflowAgentCallSummaries(result.AgentCalls),
		"workflow_calls":   workflowChildCallSummaries(result.WorkflowCalls),
		"room_calls":       workflowRoomCallSummaries(result.RoomCalls),
		"tool_calls":       workflowToolCallSummaries(result.ToolCalls),
		"human_calls":      workflowHumanCallSummaries(result.HumanCalls),
		"checkpoint_count": len(result.Checkpoints),
		"checkpoints":      result.Checkpoints,
		"phase_count":      len(phases),
		"phases":           phases,
		"artifact_count":   len(artifacts),
		"artifacts":        workflowArtifactSummaries(artifacts),
		"log_count":        len(result.Logs),
		"logs":             result.Logs,
	}
	if workflowScriptResultStateCaptured(result) {
		payload["state"] = cloneMap(result.State)
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "script_failed",
		Message:   message,
		Payload:   payload,
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	execution.Script.Status = protocol.WorkflowRunScriptStatusFailed
	execution.Script.Failure = &protocol.WorkflowRunScriptFailure{
		Error:         message,
		State:         cloneWorkflowExecutionMap(result.State),
		StateCaptured: workflowScriptResultStateCaptured(result),
		EventID:       event.EventID,
		Attempt:       execution.Script.Attempt,
		FailedAt:      now,
	}
	if execution.Script.Failure.StateCaptured && execution.Script.Failure.State == nil {
		execution.Script.Failure.State = map[string]any{}
	}
	workflowExecutionSetTerminal(execution, protocol.WorkflowRunStatusFailed, protocol.WorkflowRunTerminalKindScript, event, message)
	execution.WaitingHumanCheckpoints = nil
	execution.FinalResult = nil
	workflowExecutionUpdatePhase(execution, result.Checkpoints)
	execution.UpdatedAt = now
	failedRun, err := s.repo.UpdateRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusFailed,
		"",
		message,
		nil,
		&now,
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if failedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "script_failed", *failedRun)
		if _, parentErr := s.recordWorkflowChildRunTerminal(ctx, *failedRun); parentErr != nil && err == nil {
			err = parentErr
		}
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
	execution := workflowRunExecutionSnapshot(run)
	workflowExecutionSetTerminal(execution, protocol.WorkflowRunStatusFailed, protocol.WorkflowRunTerminalKindDispatch, event, message)
	execution.UpdatedAt = now
	failedRun, err := s.repo.UpdateRunStatusWithExecutionGuarded(
		ctx,
		run.OwnerUserID,
		run.RunID,
		protocol.WorkflowRunStatusFailed,
		"",
		message,
		nil,
		&now,
		execution,
		event,
		workflowRunTransitionGuard(
			run,
			protocol.WorkflowRunStatusQueued,
			protocol.WorkflowRunStatusRunning,
			protocol.WorkflowRunStatusFailed,
		),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if failedRun != nil {
		s.notifyWorkflowRunChanged(ctx, "room_dispatch_failed", *failedRun)
		if _, parentErr := s.recordWorkflowChildRunTerminal(ctx, *failedRun); parentErr != nil && err == nil {
			err = parentErr
		}
	}
	return failedRun, cause
}

func (s *Service) recordWorkflowChildRunTerminal(ctx context.Context, childRun protocol.WorkflowRun) (*protocol.WorkflowRun, error) {
	parentRunID := workflowString(childRun.Input["parent_run_id"])
	parentNodeRunID := workflowString(childRun.Input["parent_node_run_id"])
	if parentRunID == "" || parentNodeRunID == "" {
		return nil, nil
	}
	parentRun, err := s.repo.GetRun(ctx, childRun.OwnerUserID, parentRunID)
	if err != nil || parentRun == nil {
		return parentRun, err
	}
	if parentRun.Status == protocol.WorkflowRunStatusCancelled {
		return parentRun, nil
	}
	parentNodeRun, ok := findWorkflowNodeRunByID(parentRun.NodeRuns, parentNodeRunID)
	if !ok {
		return parentRun, nil
	}
	if workflowNodeRunChildRunID(parentNodeRun) == childRun.RunID && workflowNodeRunStatusTerminal(parentNodeRun.Status) {
		return parentRun, nil
	}

	now := s.nowFn()
	nodeStatus, terminal := workflowNodeRunStatusFromChildRunStatus(childRun.Status)
	if !terminal {
		return parentRun, nil
	}
	call := workflowWorkflowCallFromParentNodeRun(parentNodeRun, childRun)
	output := workflowChildRunNodeOutput(call, childRun, workflowNodeRunChildRunReused(parentNodeRun))
	payload := map[string]any{
		"node_run_id":       parentNodeRun.NodeRunID,
		"node_key":          parentNodeRun.NodeKey,
		"call_key":          workflowNodeRunCallKey(parentNodeRun),
		"child_workflow_id": childRun.WorkflowID,
		"child_run_id":      childRun.RunID,
		"child_status":      childRun.Status,
	}
	if call.ScriptPath != "" {
		payload["script_path"] = call.ScriptPath
	}
	if retryOfNodeRunID := workflowString(childRun.Input["retry_of_node_run_id"]); retryOfNodeRunID != "" {
		payload["retry_of_node_run_id"] = retryOfNodeRunID
	}
	if redispatchSource := workflowString(childRun.Input["redispatch_source"]); redispatchSource != "" {
		payload["redispatch_source"] = redispatchSource
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     parentRun.RunID,
		NodeID:    parentNodeRun.NodeID,
		EventType: "workflow_child_run_completed",
		Message:   "Workflow child run completed.",
		Payload:   payload,
		CreatedAt: now,
	}
	updatedRun, err := s.repo.UpdateNodeRunResultGuarded(
		ctx,
		parentRun.OwnerUserID,
		parentRun.RunID,
		parentNodeRun.NodeRunID,
		nodeStatus,
		workflowChildRunNodeError(childRun),
		output,
		&now,
		&now,
		workflowRunStatusAfterChildNodeUpdate(parentRun.Status),
		nil,
		event,
		workflowRunTransitionGuard(
			*parentRun,
			protocol.WorkflowRunStatusQueued,
			protocol.WorkflowRunStatusRunning,
			protocol.WorkflowRunStatusPaused,
		),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, *parentRun, err)
	}
	if updatedRun != nil {
		updatedNodeRun := parentNodeRun
		if candidate, ok := findWorkflowNodeRunByID(updatedRun.NodeRuns, parentNodeRun.NodeRunID); ok {
			updatedNodeRun = candidate
		}
		s.notifyWorkflowNodeRunChanged(ctx, "workflow_child_run_completed", *updatedRun, updatedNodeRun)
		if workflowRunStatusAutoResumable(updatedRun.Status) &&
			workflowNodeRunStatusRetryable(updatedNodeRun.Status) &&
			workflowNodeRunAutoRetryAllowed(updatedNodeRun) {
			retriedRun, retryErr := s.RetryNodeRun(ctx, parentRun.RunID, updatedNodeRun.NodeRunID, protocol.RetryWorkflowNodeRunRequest{
				OwnerUserID: parentRun.OwnerUserID,
				Reason:      "Automatic retry from workflow retry policy.",
			})
			if retryErr != nil {
				return updatedRun, retryErr
			}
			if retriedRun != nil {
				return retriedRun, nil
			}
		}
		if workflowRunStatusAutoResumable(updatedRun.Status) {
			resumedRun, resumeErr := s.resumeWorkflowRunUnlocked(ctx, parentRun.OwnerUserID, parentRun.RunID, workflowResumeOptions{
				ResumeEvent: &workflowResumeEvent{
					Source: "workflow_child_run_completed",
				},
			})
			if resumeErr != nil {
				return resumedRun, resumeErr
			}
			if resumedRun != nil {
				updatedRun = resumedRun
			}
		}
	}
	return updatedRun, nil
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
	delivery, err := s.deliverWorkflowRoomChat(ctx, run, nodeRun, protocol.WorkflowDispatchKindAgent, roomrealtime.ChatRequest{
		SessionKey:           run.SessionKey,
		RoomID:               run.RoomID,
		ConversationID:       run.ConversationID,
		Content:              renderRoomNodeInstruction(definition, run, nodeRun, call, metadata),
		TargetAgentIDs:       targetAgentIDs,
		BroadcastUserMessage: true,
		Internal:             true,
		EventObserver:        s.observeRoomWorkflowEvent(run, nodeRun.NodeRunID),
		InputOptions: sdkprotocol.OutboundMessageOptions{
			Synthetic: true,
			Purpose:   "workflow_node",
			Metadata:  metadata,
		},
	}, redispatchSource)
	if err != nil {
		if errors.Is(err, ErrWorkflowDispatchAmbiguous) ||
			delivery.Dispatch.Status != protocol.WorkflowDispatchStatusFailed {
			return &delivery.Run, err
		}
		return s.recordNodeDispatchFailure(ctx, delivery.Run, nodeRun, call, err)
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
		"agent_type":       call.AgentType,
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
		EventType: "node_dispatch_started",
		Message:   "Workflow node dispatched to the Room runtime.",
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
		s.notifyWorkflowNodeRunChanged(ctx, "node_dispatch_started", *updatedRun, nodeRun)
	}
	return updatedRun, err
}

func (s *Service) dispatchWorkflowNodeWorkflowCall(
	ctx context.Context,
	definition protocol.WorkflowDefinition,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptWorkflowCall,
	callIndex int,
	redispatchSource string,
) (*protocol.WorkflowRun, error) {
	nodeRun = workflowNodeRunWithWorkflowCallInput(nodeRun, call)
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
	childRun, childReused, childErr := s.createWorkflowChildRun(ctx, run, nodeRun, call)
	if childRun == nil {
		return s.recordWorkflowChildDispatchFailure(ctx, run, nodeRun, call, childErr)
	}
	nodeStatus, childTerminal := workflowNodeRunStatusFromChildRunStatus(childRun.Status)
	if childTerminal {
		currentRun, getErr := s.repo.GetRun(ctx, run.OwnerUserID, run.RunID)
		if getErr != nil {
			return nil, getErr
		}
		if currentRun != nil {
			if currentNodeRun, ok := findWorkflowNodeRunByID(currentRun.NodeRuns, nodeRun.NodeRunID); ok &&
				workflowNodeRunChildRunID(currentNodeRun) == childRun.RunID &&
				workflowNodeRunStatusTerminal(currentNodeRun.Status) {
				return currentRun, nil
			}
		}
	}

	now := s.nowFn()
	var finishedAt *time.Time
	eventType := "workflow_child_run_started"
	message := "Workflow child run started."
	if childTerminal {
		finishedAt = &now
		eventType = "workflow_child_run_completed"
		message = "Workflow child run completed."
	}
	output := workflowChildRunNodeOutput(call, *childRun, childReused)
	payload := map[string]any{
		"node_run_id":       nodeRun.NodeRunID,
		"node_key":          nodeRun.NodeKey,
		"call_key":          call.Key,
		"call_index":        callIndex,
		"label":             call.Label,
		"checkpoint":        call.Checkpoint,
		"workflow_id":       call.WorkflowID,
		"name":              call.Name,
		"child_workflow_id": childRun.WorkflowID,
		"child_run_id":      childRun.RunID,
		"child_status":      childRun.Status,
	}
	if call.ScriptPath != "" {
		payload["script_path"] = call.ScriptPath
	}
	if retryOfNodeRunID := workflowNodeRunRetryOfNodeRunID(nodeRun); retryOfNodeRunID != "" {
		payload["retry_of_node_run_id"] = retryOfNodeRunID
	}
	if redispatchSource != "" {
		payload["redispatch_source"] = redispatchSource
	}
	if childReused {
		payload["child_run_reused"] = true
		payload["child_run_reuse_reason"] = "parent_node_run_identity"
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
		nodeStatus,
		workflowChildRunNodeError(*childRun),
		output,
		&now,
		finishedAt,
		workflowRunStatusAfterChildNodeUpdate(run.Status),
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
	}
	if err != nil {
		return nil, err
	}
	if childTerminal && updatedRun != nil && workflowRunStatusAutoResumable(updatedRun.Status) {
		resumedRun, resumeErr := s.resumeWorkflowRunUnlocked(ctx, run.OwnerUserID, run.RunID, workflowResumeOptions{
			ResumeEvent: &workflowResumeEvent{
				Source: "workflow_child_run_completed",
			},
		})
		if resumeErr != nil {
			return resumedRun, resumeErr
		}
		if resumedRun != nil {
			updatedRun = resumedRun
		}
	}
	if childErr != nil && childTerminal {
		childErr = nil
	}
	return updatedRun, childErr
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
	if metadata := workflowAgentCallStructuredMetadata(call); len(metadata) > 0 {
		input["metadata"] = metadata
	}
	nodeRun.Input = input
	return nodeRun
}

func workflowNodeRunWithWorkflowCallInput(nodeRun protocol.WorkflowNodeRun, call workflowScriptWorkflowCall) protocol.WorkflowNodeRun {
	nodeRun.Input = workflowNodeRunWorkflowCallInput(cloneMap(nodeRun.Input), call)
	if nodeRun.ExecutorType == "" {
		nodeRun.ExecutorType = protocol.WorkflowExecutorTypeWorkflow
	}
	if nodeRun.ExecutorRef == "" {
		nodeRun.ExecutorRef = workflowChildCallExecutorRef(call)
	}
	return nodeRun
}

func workflowNodeRunWorkflowCallInput(input map[string]any, call workflowScriptWorkflowCall) map[string]any {
	if input == nil {
		input = map[string]any{}
	}
	workflowSetNodeRunInputString(input, "call_key", call.Key)
	workflowSetNodeRunInputString(input, "workflow_call_key", call.Key)
	workflowSetNodeRunInputString(input, "label", call.Label)
	workflowSetNodeRunInputString(input, "checkpoint", call.Checkpoint)
	workflowSetNodeRunInputString(input, "phase", call.Phase)
	workflowSetNodeRunInputString(input, "workflow_name", call.Name)
	workflowSetNodeRunInputString(input, "workflow_id", call.WorkflowID)
	workflowSetNodeRunInputString(input, "script_path", call.ScriptPath)
	workflowSetNodeRunInputString(input, "resume_from_run_id", call.ResumeFromRunID)
	if call.Args != nil {
		input["args"] = call.Args
	}
	if len(call.Retry) > 0 {
		input["retry"] = cloneMap(call.Retry)
	}
	if metadata := workflowWorkflowCallStructuredMetadata(call); len(metadata) > 0 {
		input["metadata"] = metadata
	}
	return input
}

func workflowSetNodeRunInputString(input map[string]any, key string, value string) {
	value = strings.TrimSpace(value)
	if value == "" {
		return
	}
	input[key] = value
}

func (s *Service) createWorkflowChildRun(
	ctx context.Context,
	parentRun protocol.WorkflowRun,
	parentNodeRun protocol.WorkflowNodeRun,
	call workflowScriptWorkflowCall,
) (*protocol.WorkflowRun, bool, error) {
	existingRun, err := s.findExistingWorkflowChildRun(ctx, parentRun, parentNodeRun, call)
	if err != nil {
		return nil, false, err
	}
	if existingRun != nil {
		return existingRun, true, nil
	}

	request := protocol.CreateWorkflowRunRequest{
		OwnerUserID:     parentRun.OwnerUserID,
		RoomID:          parentRun.RoomID,
		ConversationID:  parentRun.ConversationID,
		SessionKey:      parentRun.SessionKey,
		GoalID:          parentRun.GoalID,
		GoalTaskID:      parentRun.GoalTaskID,
		ScriptPath:      call.ScriptPath,
		ResumeFromRunID: call.ResumeFromRunID,
		Input:           workflowChildRunInput(parentRun, parentNodeRun, call),
	}
	if request.ResumeFromRunID != "" && strings.TrimSpace(call.WorkflowID) == "" && normalizeCommandName(call.Name) == "" && strings.TrimSpace(call.ScriptPath) == "" {
		run, err := s.resumeWorkflowChildRunFromID(ctx, request.ResumeFromRunID, request)
		return run, false, err
	}
	if workflowID := strings.TrimSpace(call.WorkflowID); workflowID != "" {
		run, err := s.CreateRun(ctx, workflowID, request)
		return run, false, err
	}
	if name := normalizeCommandName(call.Name); name != "" {
		run, err := s.CreateRunFromCommand(ctx, name, request)
		return run, false, err
	}
	if scriptPath := strings.TrimSpace(call.ScriptPath); scriptPath != "" {
		run, err := s.CreateRunFromScriptPath(ctx, scriptPath, request)
		return run, false, err
	}
	return nil, false, newInvalidInputError("workflow child call 缺少 workflow_id、name 或 script_path")
}

func (s *Service) resumeWorkflowChildRunFromID(ctx context.Context, runID string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, ErrRunNotFound
	}
	run, err := s.repo.GetRun(ctx, strings.TrimSpace(request.OwnerUserID), strings.TrimSpace(runID))
	if err != nil {
		return nil, err
	}
	if run == nil {
		return nil, ErrRunNotFound
	}
	if err := validateResumeRunCreateScope(*run, request); err != nil {
		return nil, err
	}
	resumed, err := s.resumeWorkflowRun(ctx, request.OwnerUserID, runID, workflowResumeOptions{
		IncludePaused: true,
		Dispatch: workflowDispatchOptions{
			RedispatchMissingTasks: true,
		},
		ResumeEvent: &workflowResumeEvent{
			Reason: "resumeFromRunId child workflow request.",
			Source: "resume_from_run_id",
		},
	})
	if resumed != nil {
		*resumed = workflowRunWithRecovery(*resumed)
	}
	return resumed, err
}

func (s *Service) findExistingWorkflowChildRun(
	ctx context.Context,
	parentRun protocol.WorkflowRun,
	parentNodeRun protocol.WorkflowNodeRun,
	call workflowScriptWorkflowCall,
) (*protocol.WorkflowRun, error) {
	if s == nil || s.repo == nil {
		return nil, nil
	}
	return s.repo.FindChildRun(ctx, parentRun.OwnerUserID, parentRun.RunID, parentNodeRun.NodeRunID, call.Key)
}

func workflowChildRunInput(parentRun protocol.WorkflowRun, parentNodeRun protocol.WorkflowNodeRun, call workflowScriptWorkflowCall) map[string]any {
	input := map[string]any{
		"trigger":             "workflow_child",
		"parent_workflow_id":  parentRun.WorkflowID,
		"parent_run_id":       parentRun.RunID,
		"parent_node_run_id":  parentNodeRun.NodeRunID,
		"parent_node_key":     parentNodeRun.NodeKey,
		"workflow_call_key":   call.Key,
		"workflow_call_label": call.Label,
		"checkpoint":          call.Checkpoint,
		"phase":               call.Phase,
		"args":                call.Args,
	}
	if agentID := workflowToolCurrentAgentID(parentRun); agentID != "" {
		input["agent_id"] = agentID
	}
	if label := workflowString(parentRun.Input["source_context_label"]); label != "" {
		input["source_context_label"] = label
	}
	if call.WorkflowID != "" {
		input["workflow_id"] = call.WorkflowID
	}
	if call.ScriptPath != "" {
		input["script_path"] = call.ScriptPath
	}
	if call.Name != "" {
		input["command_name"] = normalizeCommandName(call.Name)
	}
	if call.ResumeFromRunID != "" {
		input["resume_from_run_id"] = call.ResumeFromRunID
	}
	if metadata := workflowWorkflowCallStructuredMetadata(call); len(metadata) > 0 {
		input["metadata"] = metadata
	}
	if len(call.Retry) > 0 {
		input["retry"] = cloneMap(call.Retry)
	}
	if retryRequest, ok := workflowMap(parentNodeRun.Input["retry_request"]); ok && len(retryRequest) > 0 {
		input["retry_request"] = cloneMap(retryRequest)
		input["redispatch_source"] = "retry"
		if retryOfNodeRunID := workflowString(retryRequest["retry_of_node_run_id"]); retryOfNodeRunID != "" {
			input["retry_of_node_run_id"] = retryOfNodeRunID
		}
	}
	return input
}

func workflowChildRunNodeOutput(call workflowScriptWorkflowCall, childRun protocol.WorkflowRun, childReused bool) map[string]any {
	output := map[string]any{
		"workflow_call_key": call.Key,
		"child_run_id":      childRun.RunID,
		"child_workflow_id": childRun.WorkflowID,
		"status":            string(childRun.Status),
	}
	if childReused {
		output["child_run_reused"] = true
		output["child_run_reuse_reason"] = "parent_node_run_identity"
	}
	if call.WorkflowID != "" {
		output["workflow_id"] = call.WorkflowID
	}
	if call.ScriptPath != "" {
		output["script_path"] = call.ScriptPath
	}
	if call.Name != "" {
		output["workflow_name"] = normalizeCommandName(call.Name)
	}
	if call.ResumeFromRunID != "" {
		output["resume_from_run_id"] = call.ResumeFromRunID
	}
	if childRun.Summary != "" {
		output["summary"] = childRun.Summary
	}
	if childRun.Error != "" {
		output["error"] = childRun.Error
	}
	return output
}

func workflowChildRunNodeError(childRun protocol.WorkflowRun) string {
	if childRun.Status != protocol.WorkflowRunStatusFailed && childRun.Status != protocol.WorkflowRunStatusCancelled {
		return ""
	}
	return workflowFirstNonEmpty(childRun.Error, childRun.Summary)
}

func workflowRunStatusAfterChildNodeUpdate(current protocol.WorkflowRunStatus) protocol.WorkflowRunStatus {
	if current == protocol.WorkflowRunStatusPaused {
		return protocol.WorkflowRunStatusPaused
	}
	return protocol.WorkflowRunStatusRunning
}

func workflowNodeRunStatusFromChildRunStatus(status protocol.WorkflowRunStatus) (protocol.WorkflowNodeRunStatus, bool) {
	switch status {
	case protocol.WorkflowRunStatusSucceeded:
		return protocol.WorkflowNodeRunStatusSucceeded, true
	case protocol.WorkflowRunStatusFailed:
		return protocol.WorkflowNodeRunStatusFailed, true
	case protocol.WorkflowRunStatusCancelled:
		return protocol.WorkflowNodeRunStatusCancelled, true
	default:
		return protocol.WorkflowNodeRunStatusRunning, false
	}
}

func workflowWorkflowCallFromParentNodeRun(nodeRun protocol.WorkflowNodeRun, childRun protocol.WorkflowRun) workflowScriptWorkflowCall {
	return workflowScriptWorkflowCall{
		Key:                workflowNodeRunCallKey(nodeRun),
		Name:               workflowFirstNonEmpty(workflowString(nodeRun.Input["workflow_name"]), workflowString(childRun.Input["command_name"])),
		WorkflowID:         workflowFirstNonEmpty(workflowString(nodeRun.Input["workflow_id"]), childRun.WorkflowID),
		ScriptPath:         workflowFirstNonEmpty(workflowString(nodeRun.Input["script_path"]), workflowString(childRun.Input["script_path"])),
		Label:              workflowString(nodeRun.Input["label"]),
		Checkpoint:         workflowString(nodeRun.Input["checkpoint"]),
		Phase:              workflowString(nodeRun.Input["phase"]),
		Args:               nodeRun.Input["args"],
		Metadata:           workflowStringMetadata(nodeRun.Input["metadata"]),
		StructuredMetadata: workflowStructuredMetadata(nodeRun.Input["metadata"]),
		Retry:              workflowNodeRunRetryPolicy(nodeRun),
	}
}

func workflowNodeRunRetryPolicy(nodeRun protocol.WorkflowNodeRun) map[string]any {
	retry, ok := workflowMap(nodeRun.Input["retry"])
	if !ok || len(retry) == 0 {
		return nil
	}
	return cloneMap(retry)
}

func (s *Service) recordWorkflowChildDispatchFailure(
	ctx context.Context,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	call workflowScriptWorkflowCall,
	cause error,
) (*protocol.WorkflowRun, error) {
	nodeRun = workflowNodeRunWithWorkflowCallInput(nodeRun, call)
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
	message := "Workflow child run could not be started."
	if cause != nil {
		message = cause.Error()
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		NodeID:    nodeRun.NodeID,
		EventType: "workflow_child_dispatch_failed",
		Message:   message,
		Payload: map[string]any{
			"node_run_id": nodeRun.NodeRunID,
			"node_key":    nodeRun.NodeKey,
			"call_key":    call.Key,
			"workflow_id": call.WorkflowID,
			"name":        call.Name,
			"label":       call.Label,
			"checkpoint":  call.Checkpoint,
		},
		CreatedAt: now,
	}
	execution := workflowRunExecutionSnapshot(run)
	workflowExecutionSetTerminal(execution, protocol.WorkflowRunStatusFailed, protocol.WorkflowRunTerminalKindNode, event, message)
	execution.UpdatedAt = now
	failedRun, err := s.repo.UpdateNodeRunStatusWithExecutionGuarded(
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
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
	}
	if failedRun != nil {
		s.notifyWorkflowNodeRunChanged(ctx, "workflow_child_dispatch_failed", *failedRun, nodeRun)
	}
	return failedRun, cause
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
	execution := workflowRunExecutionSnapshot(run)
	workflowExecutionSetTerminal(execution, protocol.WorkflowRunStatusFailed, protocol.WorkflowRunTerminalKindNode, event, message)
	execution.UpdatedAt = now
	failedRun, err := s.repo.UpdateNodeRunStatusWithExecutionGuarded(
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
		execution,
		event,
		workflowRunTransitionGuard(run, protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning),
	)
	if err != nil {
		return s.resolveWorkflowRunTransitionConflict(ctx, run, err)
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
		return protocol.WorkflowNodeRun{}, *createdRun, fmt.Errorf("dynamic workflow node run not found after create: %s", nodeRun.NodeRunID)
	}
	return createdNodeRun, *createdRun, nil
}

func (s *Service) nodeRunForWorkflowCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptWorkflowCall,
	used map[string]struct{},
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	if nodeRunID := workflowScriptWorkflowMetadata(call, "node_run_id"); nodeRunID != "" {
		nodeRun, ok := findAvailableWorkflowNodeRunByID(run.NodeRuns, nodeRunID, used)
		if !ok || !workflowNodeRunUsesWorkflowExecutor(nodeRun) {
			return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced unavailable workflow node_run_id %q", nodeRunID)
		}
		return nodeRun, run, nil
	}

	preferredKey := normalizeSlug(workflowFirstNonEmpty(workflowScriptWorkflowMetadata(call, "node_key"), call.Label))
	if preferredKey != "" {
		if nodeRun, ok := findAvailableWorkflowNodeRunByKey(run.NodeRuns, preferredKey, used); ok {
			if !workflowNodeRunUsesWorkflowExecutor(nodeRun) {
				return protocol.WorkflowNodeRun{}, run, fmt.Errorf("workflow script referenced non-workflow node %q", preferredKey)
			}
			return nodeRun, run, nil
		}
		return s.createDynamicNodeRunForWorkflowCall(ctx, run, call, preferredKey, callIndex)
	}

	if nodeRun, ok := singleAvailableWorkflowExecutorNodeRun(run.NodeRuns, used); ok {
		return nodeRun, run, nil
	}
	return s.createDynamicNodeRunForWorkflowCall(ctx, run, call, "", callIndex)
}

func (s *Service) createDynamicNodeRunForWorkflowCall(
	ctx context.Context,
	run protocol.WorkflowRun,
	call workflowScriptWorkflowCall,
	parentNodeKey string,
	callIndex int,
) (protocol.WorkflowNodeRun, protocol.WorkflowRun, error) {
	now := s.nowFn()
	nodeKey := uniqueDynamicWorkflowChildNodeKey(run.NodeRuns, call, parentNodeKey, callIndex)
	input := workflowNodeRunWorkflowCallInput(map[string]any{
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
		ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
		ExecutorRef:  workflowChildCallExecutorRef(call),
		SessionKey:   run.SessionKey,
		Input:        input,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	event := protocol.WorkflowEvent{
		EventID:   s.idFactory("wfe"),
		RunID:     run.RunID,
		EventType: "dynamic_node_queued",
		Message:   "Workflow script created a dynamic workflow node run.",
		Payload: map[string]any{
			"node_run_id":     nodeRun.NodeRunID,
			"node_key":        nodeRun.NodeKey,
			"call_key":        call.Key,
			"workflow_id":     call.WorkflowID,
			"name":            call.Name,
			"parent_node_key": parentNodeKey,
			"label":           call.Label,
			"checkpoint":      call.Checkpoint,
			"call_index":      callIndex,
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
		return protocol.WorkflowNodeRun{}, *createdRun, fmt.Errorf("dynamic workflow child node run not found after create: %s", nodeRun.NodeRunID)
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
	for key, value := range workflowAgentCallStringMetadata(call) {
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
	if value := strings.TrimSpace(call.Metadata[key]); value != "" {
		return value
	}
	return workflowScriptMetadataStringValue(call.StructuredMetadata[key])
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
		item := map[string]any{
			"index":       index,
			"key":         call.Key,
			"name":        call.Name,
			"workflow_id": call.WorkflowID,
			"script_path": call.ScriptPath,
			"label":       call.Label,
			"checkpoint":  call.Checkpoint,
			"phase":       call.Phase,
			"args":        call.Args,
		}
		if len(call.Retry) > 0 {
			item["retry"] = cloneMap(call.Retry)
		}
		result = append(result, item)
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

func singleAvailableWorkflowExecutorNodeRun(nodeRuns []protocol.WorkflowNodeRun, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	var selected protocol.WorkflowNodeRun
	count := 0
	for _, nodeRun := range nodeRuns {
		if !workflowNodeRunDispatchable(nodeRun, used) || !workflowNodeRunUsesWorkflowExecutor(nodeRun) {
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

func workflowNodeRunUsesWorkflowExecutor(nodeRun protocol.WorkflowNodeRun) bool {
	return nodeRun.ExecutorType == protocol.WorkflowExecutorTypeWorkflow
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

func workflowTrackedWorkflowCallNodeRun(nodeRuns []protocol.WorkflowNodeRun, callKey string, used map[string]struct{}) (protocol.WorkflowNodeRun, bool) {
	callKey = strings.TrimSpace(callKey)
	if callKey == "" {
		return protocol.WorkflowNodeRun{}, false
	}
	var selected protocol.WorkflowNodeRun
	for _, nodeRun := range nodeRuns {
		if _, exists := used[nodeRun.NodeRunID]; exists {
			continue
		}
		if !workflowNodeRunUsesWorkflowExecutor(nodeRun) || workflowNodeRunCallKey(nodeRun) != callKey {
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

func workflowNodeRunMissingTaskRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun) bool {
	if workflowNodeRunHasRedispatch(events, nodeRun.NodeRunID) {
		return false
	}
	if workflowNodeDispatchStartedCount(events, nodeRun.NodeRunID) > 1 {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning:
		return strings.TrimSpace(nodeRun.TaskID) == ""
	default:
		return false
	}
}

func workflowChildNodeRunStartupRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun) bool {
	if workflowNodeRunChildRunID(nodeRun) != "" || workflowChildNodeRunHasRedispatch(events, nodeRun.NodeRunID) {
		return false
	}
	if workflowChildNodeRunStartedCount(events, nodeRun.NodeRunID) > 1 {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning:
		return true
	default:
		return false
	}
}

func workflowChildNodeRunMissingTaskRedispatchable(events []protocol.WorkflowEvent, nodeRun protocol.WorkflowNodeRun) bool {
	if workflowNodeRunChildRunID(nodeRun) != "" || workflowChildNodeRunHasRedispatch(events, nodeRun.NodeRunID) {
		return false
	}
	if workflowChildNodeRunStartedCount(events, nodeRun.NodeRunID) > 1 {
		return false
	}
	switch nodeRun.Status {
	case protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning:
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
		if !workflowNodeDispatchStartedEvent(event, nodeRunID) {
			continue
		}
		if workflowString(event.Payload["redispatch_source"]) != "" {
			return true
		}
	}
	return false
}

func workflowChildNodeRunHasRedispatch(events []protocol.WorkflowEvent, nodeRunID string) bool {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return false
	}
	for _, event := range events {
		if event.EventType != "workflow_child_run_started" || workflowString(event.Payload["node_run_id"]) != nodeRunID {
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
		if !workflowNodeDispatchStartedEvent(event, nodeRunID) {
			continue
		}
		count++
	}
	return count
}

func workflowNodeDispatchStartedEvent(event protocol.WorkflowEvent, nodeRunID string) bool {
	switch event.EventType {
	case "node_dispatch_started", "node_room_dispatch_started":
	default:
		return false
	}
	return workflowString(event.Payload["node_run_id"]) == strings.TrimSpace(nodeRunID)
}

func workflowChildNodeRunStartedCount(events []protocol.WorkflowEvent, nodeRunID string) int {
	nodeRunID = strings.TrimSpace(nodeRunID)
	if nodeRunID == "" {
		return 0
	}
	count := 0
	for _, event := range events {
		if event.EventType != "workflow_child_run_started" || workflowString(event.Payload["node_run_id"]) != nodeRunID {
			continue
		}
		count++
	}
	return count
}

func workflowNodeRunChildRunID(nodeRun protocol.WorkflowNodeRun) string {
	for _, source := range []map[string]any{nodeRun.Output, nodeRun.Input} {
		if source == nil {
			continue
		}
		if value := workflowString(source["child_run_id"]); value != "" {
			return value
		}
	}
	return ""
}

func workflowNodeRunChildRunReused(nodeRun protocol.WorkflowNodeRun) bool {
	for _, source := range []map[string]any{nodeRun.Output, nodeRun.Input} {
		if source == nil {
			continue
		}
		value, ok := source["child_run_reused"].(bool)
		if ok && value {
			return true
		}
	}
	return false
}

func workflowNodeRunRetryOfNodeRunID(nodeRun protocol.WorkflowNodeRun) string {
	if retryRequest, ok := workflowMap(nodeRun.Input["retry_request"]); ok {
		return workflowString(retryRequest["retry_of_node_run_id"])
	}
	return ""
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

func workflowScriptWorkflowMetadata(call workflowScriptWorkflowCall, key string) string {
	if value := strings.TrimSpace(call.Metadata[key]); value != "" {
		return value
	}
	return workflowScriptMetadataStringValue(call.StructuredMetadata[key])
}

func workflowChildCallExecutorRef(call workflowScriptWorkflowCall) string {
	if workflowID := strings.TrimSpace(call.WorkflowID); workflowID != "" {
		return workflowID
	}
	if name := normalizeCommandName(call.Name); name != "" {
		return "/" + name
	}
	if scriptPath := strings.TrimSpace(call.ScriptPath); scriptPath != "" {
		return scriptPath
	}
	return ""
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

func uniqueDynamicWorkflowChildNodeKey(nodeRuns []protocol.WorkflowNodeRun, call workflowScriptWorkflowCall, parentNodeKey string, callIndex int) string {
	base := normalizeSlug(workflowFirstNonEmpty(parentNodeKey, workflowScriptWorkflowMetadata(call, "node_key"), call.Label, call.Name, call.WorkflowID, call.Checkpoint))
	if base == "" {
		base = "workflow"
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
