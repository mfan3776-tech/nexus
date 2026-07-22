package workflow

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const (
	defaultWorkflowRecommendationLimit             = 5
	defaultWorkflowRecommendationRunPreflightLimit = 10
	maxWorkflowRecommendationLimit                 = 10
	workflowRecommendationExistingRunLimit         = 3
)

type workflowRecommendationCandidate struct {
	Command protocol.WorkflowCommand
	Match   protocol.WorkflowRecommendationMatch
}

// RecommendWorkflows recommends reusable workflow commands for a Room/Goal task.
func (s *Service) RecommendWorkflows(ctx context.Context, request protocol.RecommendWorkflowRequest) (protocol.WorkflowRecommendationList, error) {
	request.Task = strings.TrimSpace(request.Task)
	if request.Task == "" {
		return protocol.WorkflowRecommendationList{}, newInvalidInputError("workflow recommendation task 不能为空")
	}
	request.OwnerUserID = strings.TrimSpace(request.OwnerUserID)
	request.RoomID = strings.TrimSpace(request.RoomID)
	request.ConversationID = strings.TrimSpace(request.ConversationID)
	request.SessionKey = strings.TrimSpace(request.SessionKey)
	request.GoalID = strings.TrimSpace(request.GoalID)

	commands, err := s.ListCommands(ctx, request.OwnerUserID, request.RoomID)
	if err != nil {
		return protocol.WorkflowRecommendationList{}, err
	}
	scopedRuns, runScope, err := s.workflowRecommendationScopedRuns(ctx, request)
	if err != nil {
		return protocol.WorkflowRecommendationList{}, err
	}
	return RecommendWorkflowCommands(commands.Items, scopedRuns, runScope, request), nil
}

// RecommendWorkflowCommands builds the shared Workflow recommendation projection from commands and scoped Room/Goal runs.
func RecommendWorkflowCommands(
	commands []protocol.WorkflowCommand,
	scopedRuns []protocol.WorkflowRun,
	runScope protocol.WorkflowRunGoalScope,
	request protocol.RecommendWorkflowRequest,
) protocol.WorkflowRecommendationList {
	request.Task = strings.TrimSpace(request.Task)
	request.RoomID = strings.TrimSpace(request.RoomID)
	request.ConversationID = strings.TrimSpace(request.ConversationID)
	request.SessionKey = strings.TrimSpace(request.SessionKey)
	request.GoalID = strings.TrimSpace(request.GoalID)
	requestedCapabilities := workflowRecommendationCapabilities(request.Capabilities)
	inferredCapabilities := workflowRecommendationInferredCapabilities(request.Task)
	candidates := workflowRecommendations(
		commands,
		request.Task,
		requestedCapabilities,
		inferredCapabilities,
		workflowRecommendationLimit(request.Limit),
	)
	result := protocol.WorkflowRecommendationList{
		Domain:                "workflow",
		Action:                "recommend_workflows",
		Task:                  request.Task,
		Scope:                 workflowRecommendationScope(request),
		DecisionGuidance:      workflowRecommendationDecisionGuidance(request),
		RequestedCapabilities: requestedCapabilities,
		InferredCapabilities:  inferredCapabilities,
		Items:                 workflowRecommendationOutputs(candidates, request, scopedRuns, runScope),
	}
	if runScope != "" {
		runPreflight := workflowRecommendationRunPreflightOutput(scopedRuns, runScope)
		result.RunPreflight = runPreflight
		if runScope == protocol.WorkflowRunGoalScopeCurrentGoal || runScope == protocol.WorkflowRunGoalScopeGoal {
			result.CurrentGoalRunPreflight = runPreflight
		}
	}
	if len(candidates) == 0 {
		fallback := workflowRecommendationFallback()
		result.Fallback = &fallback
	}
	return result
}

func (s *Service) workflowRecommendationScopedRuns(ctx context.Context, request protocol.RecommendWorkflowRequest) ([]protocol.WorkflowRun, protocol.WorkflowRunGoalScope, error) {
	runScope := workflowRecommendationRunScope(request)
	if runScope == "" {
		return nil, "", nil
	}
	runs, err := s.ListScopedRoomRuns(
		ctx,
		request.OwnerUserID,
		request.RoomID,
		request.ConversationID,
		request.GoalID,
		runScope,
		defaultWorkflowRecommendationRunPreflightLimit,
	)
	if err != nil {
		return nil, "", err
	}
	if runs.Items == nil {
		return []protocol.WorkflowRun{}, runScope, nil
	}
	return runs.Items, runScope, nil
}

func workflowRecommendationRunScope(request protocol.RecommendWorkflowRequest) protocol.WorkflowRunGoalScope {
	if strings.TrimSpace(request.GoalID) != "" {
		return protocol.WorkflowRunGoalScopeCurrentGoal
	}
	if strings.TrimSpace(request.RoomID) != "" && strings.TrimSpace(request.ConversationID) != "" {
		return protocol.WorkflowRunGoalScopeUnbound
	}
	return ""
}

func workflowRecommendations(
	commands []protocol.WorkflowCommand,
	task string,
	requestedCapabilities []string,
	inferredCapabilities []string,
	limit int,
) []workflowRecommendationCandidate {
	taskTokens := workflowRecommendationTokens(task)
	taskText := strings.ToLower(task)
	items := []workflowRecommendationCandidate{}
	for _, command := range commands {
		if command.Source != "workflow" || !command.Enabled || strings.TrimSpace(command.WorkflowID) == "" {
			continue
		}
		match := workflowRecommendationScore(command, taskText, taskTokens, requestedCapabilities, inferredCapabilities)
		if match.Score <= 0 {
			continue
		}
		items = append(items, workflowRecommendationCandidate{Command: command, Match: match})
	}
	sort.SliceStable(items, func(left, right int) bool {
		if items[left].Match.Score == items[right].Match.Score {
			return strings.TrimSpace(items[left].Command.CommandName) < strings.TrimSpace(items[right].Command.CommandName)
		}
		return items[left].Match.Score > items[right].Match.Score
	})
	if limit > 0 && len(items) > limit {
		return items[:limit]
	}
	return items
}

func workflowRecommendationScore(
	command protocol.WorkflowCommand,
	taskText string,
	taskTokens map[string]struct{},
	requestedCapabilities []string,
	inferredCapabilities []string,
) protocol.WorkflowRecommendationMatch {
	score := 0
	reasons := []string{}
	matchedTerms := []string{}

	commandName := strings.ToLower(strings.TrimSpace(command.CommandName))
	if commandName != "" && strings.Contains(taskText, commandName) {
		score += 20
		reasons = append(reasons, "task mentions the workflow command name")
		matchedTerms = append(matchedTerms, commandName)
	}
	if matched := workflowRecommendationMatchedTerms(taskTokens, command.Title, command.Description, command.WhenToUse, command.ArgumentHint); len(matched) > 0 {
		score += len(matched) * 2
		reasons = append(reasons, "task matches workflow title, description, when_to_use, or argument hints")
		matchedTerms = append(matchedTerms, matched...)
	}
	if phaseMatches := workflowRecommendationPhaseMatches(taskTokens, command.Phases); len(phaseMatches) > 0 {
		score += len(phaseMatches)
		reasons = append(reasons, "task matches workflow phase names")
		matchedTerms = append(matchedTerms, phaseMatches...)
	}

	matchedCapabilities := workflowRecommendationMatchedCapabilities(command.Capabilities, requestedCapabilities, inferredCapabilities)
	if len(matchedCapabilities) > 0 {
		score += len(matchedCapabilities) * 6
		reasons = append(reasons, "workflow capabilities match the task signals")
	}
	if score > 0 && command.RequiresCommandOrchestration {
		score += 2
		reasons = append(reasons, "workflow command alias can orchestrate prerequisite Room work before launch")
	}
	if command.ClaudeTrace != nil && command.ClaudeTrace.Subagents != nil && command.ClaudeTrace.Subagents.AgentCount > 0 &&
		workflowRecommendationContainsCapability(matchedCapabilities, "agent") {
		score += 2
		reasons = append(reasons, "synced Claude trace shows prior subagent fan-out")
	}

	return protocol.WorkflowRecommendationMatch{
		Score:               score,
		Confidence:          workflowRecommendationConfidence(score),
		Reasons:             workflowRecommendationUnique(reasons),
		MatchedCapabilities: workflowRecommendationUnique(matchedCapabilities),
		MatchedTerms:        workflowRecommendationUnique(matchedTerms),
	}
}

func workflowRecommendationOutputs(items []workflowRecommendationCandidate, request protocol.RecommendWorkflowRequest, scopedRuns []protocol.WorkflowRun, runScope protocol.WorkflowRunGoalScope) []protocol.WorkflowRecommendation {
	result := make([]protocol.WorkflowRecommendation, 0, len(items))
	for _, item := range items {
		existingRuns := workflowRecommendationMatchingRuns(item.Command, scopedRuns, workflowRecommendationExistingRunLimit)
		output := workflowRecommendationCommandOutput(item.Command)
		output.Match = item.Match
		output.SuggestedNextTools = workflowRecommendationNextTools(item.Command, request, existingRuns, runScope)
		if len(existingRuns) > 0 {
			output.ExistingRuns = workflowRecommendationRunSummaries(existingRuns)
			output.ExistingRunGoalScope = string(runScope)
			output.ExistingRunGuidance = workflowRecommendationExistingRunGuidance(runScope)
			if runScope == protocol.WorkflowRunGoalScopeCurrentGoal || runScope == protocol.WorkflowRunGoalScopeGoal {
				output.CurrentGoalRuns = output.ExistingRuns
			}
		}
		result = append(result, output)
	}
	return result
}

func workflowRecommendationCommandOutput(item protocol.WorkflowCommand) protocol.WorkflowRecommendation {
	return protocol.WorkflowRecommendation{
		Name:                         item.CommandName,
		Title:                        item.Title,
		Description:                  item.Description,
		WorkflowID:                   item.WorkflowID,
		WhenToUse:                    item.WhenToUse,
		ArgumentHint:                 item.ArgumentHint,
		RequiresCommandOrchestration: item.RequiresCommandOrchestration,
		DefinitionSource:             item.DefinitionSource,
		TemplateID:                   item.TemplateID,
		TemplateTitle:                item.TemplateTitle,
		Capabilities:                 append([]string(nil), item.Capabilities...),
		FilePath:                     item.FilePath,
		CommandFilePath:              item.CommandFilePath,
		ArgsTemplate:                 cloneMap(item.ArgsTemplate),
		Phases:                       append([]protocol.WorkflowCommandPhase(nil), item.Phases...),
		ClaudeTrace:                  item.ClaudeTrace,
	}
}

func workflowRecommendationNextTools(command protocol.WorkflowCommand, request protocol.RecommendWorkflowRequest, existingRuns []protocol.WorkflowRun, runScope protocol.WorkflowRunGoalScope) []protocol.WorkflowRecommendationNextTool {
	inspectArgs := map[string]any{
		"workflow_id":          command.WorkflowID,
		"include_script":       false,
		"include_command_body": false,
	}
	startArgs := map[string]any{"workflow_id": command.WorkflowID}
	if name := strings.TrimSpace(command.CommandName); name != "" {
		startArgs["name"] = name
	}
	tools := []protocol.WorkflowRecommendationNextTool{
		{
			Name:   "get_workflow_definition",
			Args:   inspectArgs,
			Reason: "Inspect phases, DAG nodes, aliases, and args before launching when details matter.",
		},
	}
	if runPreflight := workflowRecommendationRunPreflightTool(request); runPreflight != nil {
		tools = append(tools, *runPreflight)
	}
	for _, run := range existingRuns {
		if runID := strings.TrimSpace(run.RunID); runID != "" {
			tools = append(tools, protocol.WorkflowRecommendationNextTool{
				Name: "get_workflow_run",
				Args: map[string]any{
					"run_id":     runID,
					"goal_scope": string(runScope),
				},
				Reason: workflowRecommendationExistingRunInspectReason(runScope),
			})
		}
	}
	startTool := protocol.WorkflowRecommendationNextTool{
		Name:   "start_workflow",
		Args:   startArgs,
		Reason: "Launch after confirming the workflow matches the task and shaping args from argument_hint or args_template.",
	}
	if strings.TrimSpace(command.ArgumentHint) != "" {
		startTool.ArgumentHint = command.ArgumentHint
	}
	if len(command.ArgsTemplate) > 0 {
		startTool.ArgsTemplate = cloneMap(command.ArgsTemplate)
	}
	if command.RequiresCommandOrchestration {
		startTool.RequiresCommandOrchestration = true
	}
	return append(tools, startTool)
}

func workflowRecommendationRunPreflightOutput(runs []protocol.WorkflowRun, runScope protocol.WorkflowRunGoalScope) *protocol.WorkflowRecommendationRunPreflight {
	return &protocol.WorkflowRecommendationRunPreflight{
		GoalScope: string(runScope),
		Count:     len(runs),
		Items:     workflowRecommendationRunSummaries(runs),
		Guidance:  workflowRecommendationRunPreflightGuidance(runScope),
	}
}

func workflowRecommendationRunSummaries(items []protocol.WorkflowRun) []protocol.WorkflowRecommendationRunSummary {
	result := make([]protocol.WorkflowRecommendationRunSummary, 0, len(items))
	for _, item := range items {
		result = append(result, workflowRecommendationRunSummary(item))
	}
	return result
}

func workflowRecommendationRunSummary(run protocol.WorkflowRun) protocol.WorkflowRecommendationRunSummary {
	run = workflowRunWithRecovery(run)
	return protocol.WorkflowRecommendationRunSummary{
		RunID:             run.RunID,
		WorkflowID:        run.WorkflowID,
		Status:            run.Status,
		Trigger:           workflowRecommendationStringValue(run.Input["trigger"]),
		CommandName:       workflowRecommendationStringValue(run.Input["command_name"]),
		GoalID:            run.GoalID,
		LatestPhase:       workflowRecommendationLatestRunPhase(run),
		Progress:          run.Progress,
		RetryableNodeRuns: workflowRecommendationRetryableNodeRuns(run),
		ActiveNodeRunIDs:  workflowRecommendationActiveNodeRunIDs(run),
		Recovery:          run.Recovery,
		CreatedAt:         run.CreatedAt,
		UpdatedAt:         run.UpdatedAt,
	}
}

func workflowRecommendationRetryableNodeRuns(run protocol.WorkflowRun) []protocol.WorkflowNodeRun {
	if run.Recovery != nil {
		return workflowRecommendationNodeRunsByIDs(run.NodeRuns, run.Recovery.RetryableNodeRunIDs)
	}
	result := []protocol.WorkflowNodeRun{}
	for _, item := range workflowRecommendationLatestNodeRunAttempts(run.NodeRuns) {
		if workflowRecommendationRetryableNodeStatus(item.Status) {
			result = append(result, item)
		}
	}
	return result
}

func workflowRecommendationActiveNodeRunIDs(run protocol.WorkflowRun) []string {
	if run.Recovery != nil {
		return append([]string(nil), run.Recovery.ActiveNodeRunIDs...)
	}
	result := []string{}
	for _, item := range workflowRecommendationLatestNodeRunAttempts(run.NodeRuns) {
		switch item.Status {
		case protocol.WorkflowNodeRunStatusPending, protocol.WorkflowNodeRunStatusRunning:
			if nodeRunID := strings.TrimSpace(item.NodeRunID); nodeRunID != "" {
				result = append(result, nodeRunID)
			}
		}
	}
	return result
}

func workflowRecommendationNodeRunsByIDs(nodeRuns []protocol.WorkflowNodeRun, ids []string) []protocol.WorkflowNodeRun {
	if len(ids) == 0 {
		return nil
	}
	byID := make(map[string]protocol.WorkflowNodeRun, len(nodeRuns))
	for _, nodeRun := range nodeRuns {
		nodeRunID := strings.TrimSpace(nodeRun.NodeRunID)
		if nodeRunID != "" {
			byID[nodeRunID] = nodeRun
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(ids))
	for _, rawID := range ids {
		nodeRunID := strings.TrimSpace(rawID)
		if nodeRunID == "" {
			continue
		}
		if nodeRun, ok := byID[nodeRunID]; ok {
			result = append(result, nodeRun)
		}
	}
	return result
}

func workflowRecommendationLatestNodeRunAttempts(items []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	orderedKeys := make([]string, 0, len(items))
	latest := make(map[string]protocol.WorkflowNodeRun, len(items))
	for index, item := range items {
		key := workflowRecommendationNodeRunAttemptKey(index, item)
		existing, ok := latest[key]
		if !ok {
			orderedKeys = append(orderedKeys, key)
			latest[key] = item
			continue
		}
		if item.Attempt >= existing.Attempt {
			latest[key] = item
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		result = append(result, latest[key])
	}
	return result
}

func workflowRecommendationNodeRunAttemptKey(index int, item protocol.WorkflowNodeRun) string {
	if key := strings.TrimSpace(item.NodeKey); key != "" {
		return "node_key:" + key
	}
	if key := strings.TrimSpace(item.NodeID); key != "" {
		return "node_id:" + key
	}
	if key := strings.TrimSpace(item.NodeRunID); key != "" {
		return "node_run_id:" + key
	}
	return "index:" + strconv.Itoa(index)
}

func workflowRecommendationRetryableNodeStatus(status protocol.WorkflowNodeRunStatus) bool {
	switch status {
	case protocol.WorkflowNodeRunStatusFailed,
		protocol.WorkflowNodeRunStatusCancelled,
		protocol.WorkflowNodeRunStatusSkipped:
		return true
	default:
		return false
	}
}

func workflowRecommendationMatchingRuns(command protocol.WorkflowCommand, runs []protocol.WorkflowRun, limit int) []protocol.WorkflowRun {
	if len(runs) == 0 || limit <= 0 {
		return nil
	}
	workflowID := strings.TrimSpace(command.WorkflowID)
	commandName := strings.TrimSpace(command.CommandName)
	result := make([]protocol.WorkflowRun, 0, limit)
	for _, run := range runs {
		if workflowID != "" && strings.TrimSpace(run.WorkflowID) == workflowID {
			result = append(result, run)
		} else if commandName != "" && strings.EqualFold(workflowRecommendationStringValue(run.Input["command_name"]), commandName) {
			result = append(result, run)
		} else {
			continue
		}
		if len(result) >= limit {
			break
		}
	}
	return result
}

func workflowRecommendationRunPreflightTool(request protocol.RecommendWorkflowRequest) *protocol.WorkflowRecommendationNextTool {
	runScope := workflowRecommendationRunScope(request)
	if runScope == "" {
		return nil
	}
	switch runScope {
	case protocol.WorkflowRunGoalScopeCurrentGoal, protocol.WorkflowRunGoalScopeGoal:
		return &protocol.WorkflowRecommendationNextTool{
			Name: "list_workflow_runs",
			Args: map[string]any{
				"goal_scope": "current_goal",
				"limit":      defaultWorkflowRecommendationRunPreflightLimit,
			},
			Reason: workflowRecommendationRunPreflightToolReason(runScope),
		}
	case protocol.WorkflowRunGoalScopeUnbound:
		return &protocol.WorkflowRecommendationNextTool{
			Name: "list_workflow_runs",
			Args: map[string]any{
				"goal_scope": "unbound",
				"limit":      defaultWorkflowRecommendationRunPreflightLimit,
			},
			Reason: workflowRecommendationRunPreflightToolReason(runScope),
		}
	default:
		return nil
	}
}

func workflowRecommendationExistingRunGuidance(scope protocol.WorkflowRunGoalScope) string {
	switch scope {
	case protocol.WorkflowRunGoalScopeUnbound:
		return "Inspect or recover these unbound Room workflow runs before starting another run for the same reusable workflow."
	case protocol.WorkflowRunGoalScopeRoom:
		return "Inspect or recover these Room workflow runs before starting another run for the same reusable workflow."
	default:
		return "Inspect or recover these current Goal-bound workflow runs before starting another run for the same reusable workflow."
	}
}

func workflowRecommendationExistingRunInspectReason(scope protocol.WorkflowRunGoalScope) string {
	switch scope {
	case protocol.WorkflowRunGoalScopeUnbound:
		return "Inspect this existing unbound Room workflow run and follow recovery.suggested_actions before starting another run."
	case protocol.WorkflowRunGoalScopeRoom:
		return "Inspect this existing Room workflow run and follow recovery.suggested_actions before starting another run."
	default:
		return "Inspect this existing current Goal workflow run and follow recovery.suggested_actions before starting another run."
	}
}

func workflowRecommendationRunPreflightGuidance(scope protocol.WorkflowRunGoalScope) string {
	switch scope {
	case protocol.WorkflowRunGoalScopeUnbound:
		return "Review unbound Room workflow runs before starting another long-running workflow without an active Goal; recover, wait, retry, resume, pause, or cancel existing runs when their recovery.suggested_actions say so."
	case protocol.WorkflowRunGoalScopeRoom:
		return "Review Room workflow runs before starting another long-running workflow; recover, wait, retry, resume, pause, or cancel existing runs when their recovery.suggested_actions say so."
	default:
		return "Review current Goal workflow runs before starting another long-running workflow; recover, wait, retry, resume, pause, or cancel existing runs when their recovery.suggested_actions say so."
	}
}

func workflowRecommendationRunPreflightToolReason(scope protocol.WorkflowRunGoalScope) string {
	switch scope {
	case protocol.WorkflowRunGoalScopeUnbound:
		return "Check unbound Room workflow runs before starting another long-running workflow without an active Goal, so a continuation can recover or wait instead of duplicating orchestration."
	case protocol.WorkflowRunGoalScopeRoom:
		return "Check Room workflow runs before starting another long-running workflow, so a continuation can recover or wait instead of duplicating orchestration."
	default:
		return "Check current Goal workflow runs before starting another long-running workflow, so a continuation can recover or wait instead of duplicating orchestration."
	}
}

func workflowRecommendationScope(request protocol.RecommendWorkflowRequest) protocol.WorkflowRecommendationScope {
	return protocol.WorkflowRecommendationScope{
		RoomID:         strings.TrimSpace(request.RoomID),
		ConversationID: strings.TrimSpace(request.ConversationID),
		SessionKey:     strings.TrimSpace(request.SessionKey),
		GoalID:         strings.TrimSpace(request.GoalID),
	}
}

func workflowRecommendationDecisionGuidance(request protocol.RecommendWorkflowRequest) protocol.WorkflowRecommendationDecisionGuidance {
	selectionFlow := []string{
		"Use recommend_workflows or list_workflows to find candidates.",
		"Use get_workflow_definition when the script, phases, args, or command alias behavior matters.",
		"Use start_workflow only after choosing a matching reusable workflow and shaping args.",
		"Use get_workflow_run and recovery.suggested_actions for long-running recovery decisions.",
	}
	switch workflowRecommendationRunScope(request) {
	case protocol.WorkflowRunGoalScopeCurrentGoal, protocol.WorkflowRunGoalScopeGoal:
		selectionFlow = append(selectionFlow[:2], append([]string{
			"Use list_workflow_runs with goal_scope=current_goal before starting a new run when a Goal is active, so existing runs can be recovered, waited on, or reused.",
		}, selectionFlow[2:]...)...)
	case protocol.WorkflowRunGoalScopeUnbound:
		selectionFlow = append(selectionFlow[:2], append([]string{
			"Use list_workflow_runs with goal_scope=unbound before starting a new run when no Goal is active, so existing Room runs can be recovered, waited on, or reused.",
		}, selectionFlow[2:]...)...)
	}
	return protocol.WorkflowRecommendationDecisionGuidance{
		UseWorkflowWhen: []string{
			"The work is reusable, multi-step, long-running, checkpointed, or expected to coordinate multiple Room agents.",
			"The user invokes a Workflow slash command or asks to run a saved workflow.",
			"The task needs durable retry, resume, pause, cancel, human checkpoints, tool calls, or child workflow orchestration.",
		},
		AvoidWorkflowWhen: []string{
			"The task is a one-shot answer, a small direct edit, or ordinary chat without reusable orchestration value.",
			"No visible workflow matches the task and creating a new workflow would add ceremony without improving the result.",
		},
		SelectionFlow: selectionFlow,
	}
}

func workflowRecommendationFallback() protocol.WorkflowRecommendationFallback {
	return protocol.WorkflowRecommendationFallback{
		Reason: "No enabled workflow command matched the task strongly enough.",
		SuggestedNextTools: []protocol.WorkflowRecommendationNextTool{
			{
				Name:   "list_workflow_templates",
				Args:   map[string]any{},
				Reason: "Inspect reusable templates before creating a new workflow for recurring or long-running work.",
			},
			{
				Name:   "create_workflow",
				Args:   map[string]any{},
				Reason: "Create a template-backed reusable workflow only when the task should become durable Room orchestration.",
			},
		},
	}
}

func workflowRecommendationLimit(limit int) int {
	if limit <= 0 {
		return defaultWorkflowRecommendationLimit
	}
	if limit > maxWorkflowRecommendationLimit {
		return maxWorkflowRecommendationLimit
	}
	return limit
}

func workflowRecommendationCapabilities(values []string) []string {
	result := []string{}
	for _, value := range values {
		normalized := workflowRecommendationCapability(value)
		if normalized != "" {
			result = append(result, normalized)
		}
	}
	return workflowRecommendationUnique(result)
}

func workflowRecommendationInferredCapabilities(task string) []string {
	text := strings.ToLower(task)
	candidates := []struct {
		capability string
		keywords   []string
	}{
		{capability: "agent", keywords: []string{"subagent", "sub-agent", "agent", "子agent", "子 agent", "子智能体", "智能体", "多智能体", "派发"}},
		{capability: "parallel", keywords: []string{"parallel", "fan-out", "fanout", "并行", "分支", "多路"}},
		{capability: "checkpoint", keywords: []string{"checkpoint", "resume", "long-running", "long running", "断点", "恢复", "长时间", "长流程", "持久"}},
		{capability: "retry", keywords: []string{"retry", "failed", "failure", "重试", "失败", "断掉"}},
		{capability: "human", keywords: []string{"human", "approval", "confirm", "人工", "确认", "审批"}},
		{capability: "room", keywords: []string{"room", "房间", "群聊", "协作"}},
		{capability: "tool", keywords: []string{"tool", "mcp", "工具", "调用"}},
		{capability: "workflow", keywords: []string{"workflow", "workflows", "工作流"}},
	}
	result := []string{}
	for _, candidate := range candidates {
		for _, keyword := range candidate.keywords {
			if strings.Contains(text, keyword) {
				result = append(result, candidate.capability)
				break
			}
		}
	}
	return workflowRecommendationUnique(result)
}

func workflowRecommendationMatchedCapabilities(commandCapabilities []string, requested []string, inferred []string) []string {
	commandSet := map[string]struct{}{}
	for _, value := range commandCapabilities {
		if normalized := workflowRecommendationCapability(value); normalized != "" {
			commandSet[normalized] = struct{}{}
		}
	}
	matches := []string{}
	for _, value := range append(append([]string{}, requested...), inferred...) {
		if _, ok := commandSet[value]; ok {
			matches = append(matches, value)
		}
	}
	return workflowRecommendationUnique(matches)
}

func workflowRecommendationCapability(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	switch value {
	case "subagent", "subagents", "agent-routing":
		return "agent"
	case "resume", "state":
		return "checkpoint"
	case "room-executor":
		return "room"
	default:
		return value
	}
}

func workflowRecommendationMatchedTerms(taskTokens map[string]struct{}, values ...string) []string {
	matches := []string{}
	for _, value := range values {
		valueTokens := workflowRecommendationTokens(value)
		for token := range taskTokens {
			if _, ok := valueTokens[token]; ok {
				matches = append(matches, token)
			}
		}
	}
	return workflowRecommendationUnique(matches)
}

func workflowRecommendationPhaseMatches(taskTokens map[string]struct{}, phases []protocol.WorkflowCommandPhase) []string {
	matches := []string{}
	for _, phase := range phases {
		matches = append(matches, workflowRecommendationMatchedTerms(taskTokens, phase.Title, phase.Detail)...)
	}
	return workflowRecommendationUnique(matches)
}

func workflowRecommendationTokens(text string) map[string]struct{} {
	result := map[string]struct{}{}
	for _, token := range strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) {
		token = strings.TrimSpace(token)
		if len([]rune(token)) < 2 {
			continue
		}
		if workflowRecommendationStopword(token) {
			continue
		}
		result[token] = struct{}{}
	}
	return result
}

func workflowRecommendationStopword(token string) bool {
	switch token {
	case "a", "an", "and", "are", "as", "be", "by", "for", "from", "in", "into", "is", "it", "needs", "need",
		"of", "on", "or", "that", "the", "this", "to", "use", "uses", "using", "when", "with", "work":
		return true
	default:
		return false
	}
}

func workflowRecommendationConfidence(score int) string {
	switch {
	case score >= 18:
		return "high"
	case score >= 8:
		return "medium"
	default:
		return "low"
	}
}

func workflowRecommendationContainsCapability(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func workflowRecommendationUnique(values []string) []string {
	result := []string{}
	seen := map[string]struct{}{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	return result
}

func workflowRecommendationLatestRunPhase(run protocol.WorkflowRun) string {
	if value := strings.TrimSpace(run.LatestPhase); value != "" {
		return value
	}
	for index := len(run.Events) - 1; index >= 0; index-- {
		payload := run.Events[index].Payload
		if value := workflowRecommendationStringValue(payload["latest_phase"]); value != "" {
			return value
		}
		if value := workflowRecommendationStringValue(payload["workflow_phase"]); value != "" {
			return value
		}
		if value := workflowRecommendationLatestPhaseFromList(payload["phases"]); value != "" {
			return value
		}
		if value := workflowRecommendationLatestCheckpoint(payload["checkpoints"]); value != "" {
			return value
		}
	}
	return ""
}

func workflowRecommendationLatestPhaseFromList(value any) string {
	switch phases := value.(type) {
	case []any:
		for index := len(phases) - 1; index >= 0; index-- {
			if phase := workflowRecommendationStringValue(phases[index]); phase != "" {
				return phase
			}
		}
	case []string:
		for index := len(phases) - 1; index >= 0; index-- {
			if phase := strings.TrimSpace(phases[index]); phase != "" {
				return phase
			}
		}
	}
	return ""
}

func workflowRecommendationLatestCheckpoint(value any) string {
	checkpoints, ok := value.([]any)
	if !ok {
		return ""
	}
	for index := len(checkpoints) - 1; index >= 0; index-- {
		checkpoint, ok := checkpoints[index].(map[string]any)
		if !ok {
			continue
		}
		if value := workflowRecommendationStringValue(checkpoint["name"]); value != "" {
			return value
		}
		if value := workflowRecommendationStringValue(checkpoint["key"]); value != "" {
			return value
		}
	}
	return ""
}

func workflowRecommendationStringValue(value any) string {
	return strings.TrimLeft(workflowString(value), "/")
}
