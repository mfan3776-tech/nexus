package tool

import (
	"context"
	"errors"
	"sort"
	"strings"
	"unicode"

	sdktool "github.com/nexus-research-lab/nexus/internal/mcp/sdktool"
	"github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const (
	defaultWorkflowRecommendationLimit             = 5
	defaultWorkflowRecommendationRunPreflightLimit = 10
	maxWorkflowRecommendationLimit                 = 10
	workflowRecommendationExistingRunLimit         = 3
)

type workflowRecommendation struct {
	Command protocol.WorkflowCommand
	Match   workflowRecommendationMatch
}

type workflowRecommendationMatch struct {
	Score               int
	Confidence          string
	Reasons             []string
	MatchedCapabilities []string
	MatchedTerms        []string
}

func recommendWorkflows(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name: "recommend_workflows",
		Description: "Recommend existing reusable Room workflows for the current task before starting or creating one. " +
			"Use this when deciding whether a task should run through Workflow, especially for long-running, checkpointed, reusable, or subagent-coordinating work.",
		SearchHint: "workflow recommend choose when to use dynamic workflows match task reusable slash command subagent checkpoint retry",
		AlwaysLoad: true,
		InputSchema: objectSchema(map[string]any{
			"task": map[string]any{
				"type":        "string",
				"description": "The current user task, Goal objective, or planned work to match against existing workflows.",
			},
			"capabilities": map[string]any{
				"type":        "array",
				"description": "Optional desired workflow capabilities, such as agent, parallel, room, tool, human, checkpoint, retry, or workflow.",
				"items":       map[string]any{"type": "string"},
			},
			"limit": map[string]any{
				"type":        "integer",
				"description": "Maximum recommendations to return. Defaults to 5, capped at 10.",
			},
		}, "task"),
		Annotations: &sdktool.ToolAnnotations{
			ReadOnlyHint: true,
			ReadOnly:     true,
		},
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			if svc == nil {
				return errorResult(errWorkflowServiceMissing), nil
			}
			ownerUserID, roomID, conversationID, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			task := strings.TrimSpace(firstStringArg(args, "task", "prompt", "objective"))
			if task == "" {
				return errorResult(errors.New("missing task for workflow recommendation")), nil
			}
			commands, err := svc.ListCommands(scopedToolContext(ctx, sctx), ownerUserID, roomID)
			if err != nil {
				return errorResult(err), nil
			}
			requestedCapabilities := workflowRecommendationCapabilities(workflowStringSlice(args["capabilities"]))
			inferredCapabilities := workflowRecommendationInferredCapabilities(task)
			recommendations := workflowRecommendations(
				commands.Items,
				task,
				requestedCapabilities,
				inferredCapabilities,
				workflowRecommendationLimit(args),
			)
			currentGoalRuns, err := workflowRecommendationCurrentGoalRuns(ctx, svc, sctx, ownerUserID, roomID, conversationID)
			if err != nil {
				return errorResult(err), nil
			}
			payload := map[string]any{
				"domain":                 "workflow",
				"action":                 "recommend_workflows",
				"task":                   task,
				"scope":                  workflowRecommendationScope(roomID, conversationID, sctx),
				"decision_guidance":      workflowRecommendationDecisionGuidance(sctx),
				"requested_capabilities": requestedCapabilities,
				"inferred_capabilities":  inferredCapabilities,
				"items":                  workflowRecommendationOutputs(recommendations, sctx, currentGoalRuns),
			}
			if currentGoalRuns != nil {
				payload["current_goal_run_preflight"] = workflowRecommendationRunPreflightOutput(currentGoalRuns)
			}
			if len(recommendations) == 0 {
				payload["fallback"] = workflowRecommendationFallback()
			}
			return jsonResult(payload), nil
		},
	}
}

func workflowRecommendations(
	commands []protocol.WorkflowCommand,
	task string,
	requestedCapabilities []string,
	inferredCapabilities []string,
	limit int,
) []workflowRecommendation {
	taskTokens := workflowRecommendationTokens(task)
	taskText := strings.ToLower(task)
	items := []workflowRecommendation{}
	for _, command := range commands {
		if command.Source != "workflow" || !command.Enabled || strings.TrimSpace(command.WorkflowID) == "" {
			continue
		}
		match := workflowRecommendationScore(command, taskText, taskTokens, requestedCapabilities, inferredCapabilities)
		if match.Score <= 0 {
			continue
		}
		items = append(items, workflowRecommendation{Command: command, Match: match})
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
) workflowRecommendationMatch {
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

	return workflowRecommendationMatch{
		Score:               score,
		Confidence:          workflowRecommendationConfidence(score),
		Reasons:             workflowRecommendationUnique(reasons),
		MatchedCapabilities: workflowRecommendationUnique(matchedCapabilities),
		MatchedTerms:        workflowRecommendationUnique(matchedTerms),
	}
}

func workflowRecommendationOutputs(items []workflowRecommendation, sctx contract.ServerContext, currentGoalRuns []protocol.WorkflowRun) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		output := workflowCommandOutput(item.Command)
		existingRuns := workflowRecommendationMatchingRuns(item.Command, currentGoalRuns, workflowRecommendationExistingRunLimit)
		output["match"] = map[string]any{
			"score":                item.Match.Score,
			"confidence":           item.Match.Confidence,
			"reasons":              item.Match.Reasons,
			"matched_capabilities": item.Match.MatchedCapabilities,
			"matched_terms":        item.Match.MatchedTerms,
		}
		if len(existingRuns) > 0 {
			output["current_goal_runs"] = workflowRunSummaries(existingRuns)
			output["existing_run_guidance"] = "Inspect or recover these current Goal-bound workflow runs before starting another run for the same reusable workflow."
		}
		output["suggested_next_tools"] = workflowRecommendationNextTools(item.Command, sctx, existingRuns)
		result = append(result, output)
	}
	return result
}

func workflowRecommendationNextTools(command protocol.WorkflowCommand, sctx contract.ServerContext, existingRuns []protocol.WorkflowRun) []map[string]any {
	inspectArgs := map[string]any{
		"workflow_id":          command.WorkflowID,
		"include_script":       false,
		"include_command_body": false,
	}
	startArgs := map[string]any{"workflow_id": command.WorkflowID}
	if name := strings.TrimSpace(command.CommandName); name != "" {
		startArgs["name"] = name
	}
	tools := []map[string]any{
		{
			"name":   "get_workflow_definition",
			"args":   inspectArgs,
			"reason": "Inspect phases, DAG nodes, aliases, and args before launching when details matter.",
		},
	}
	if runPreflight := workflowRecommendationRunPreflightTool(sctx); runPreflight != nil {
		tools = append(tools, runPreflight)
	}
	for _, run := range existingRuns {
		if runID := strings.TrimSpace(run.RunID); runID != "" {
			tools = append(tools, map[string]any{
				"name": "get_workflow_run",
				"args": map[string]any{
					"run_id":     runID,
					"goal_scope": "current_goal",
				},
				"reason": "Inspect this existing current Goal workflow run and follow recovery.suggested_actions before starting another run.",
			})
		}
	}
	tools = append(tools,
		map[string]any{
			"name":   "start_workflow",
			"args":   startArgs,
			"reason": "Launch after confirming the workflow matches the task and shaping args from argument_hint or args_template.",
		},
	)
	if strings.TrimSpace(command.ArgumentHint) != "" {
		tools[len(tools)-1]["argument_hint"] = command.ArgumentHint
	}
	if len(command.ArgsTemplate) > 0 {
		tools[len(tools)-1]["args_template"] = command.ArgsTemplate
	}
	if command.RequiresCommandOrchestration {
		tools[len(tools)-1]["requires_command_orchestration"] = true
	}
	return tools
}

func workflowRecommendationCurrentGoalRuns(
	ctx context.Context,
	svc contract.Service,
	sctx contract.ServerContext,
	ownerUserID string,
	roomID string,
	conversationID string,
) ([]protocol.WorkflowRun, error) {
	goalID := strings.TrimSpace(sctx.CurrentGoalID)
	if goalID == "" {
		return nil, nil
	}
	runs, err := svc.ListRoomRuns(
		scopedToolContext(ctx, sctx),
		ownerUserID,
		roomID,
		conversationID,
		goalID,
		defaultWorkflowRecommendationRunPreflightLimit,
	)
	if err != nil {
		return nil, err
	}
	if runs.Items == nil {
		return []protocol.WorkflowRun{}, nil
	}
	return runs.Items, nil
}

func workflowRecommendationRunPreflightOutput(runs []protocol.WorkflowRun) map[string]any {
	return map[string]any{
		"goal_scope": "current_goal",
		"count":      len(runs),
		"items":      workflowRunSummaries(runs),
		"guidance":   "Review current Goal workflow runs before starting another long-running workflow; recover, wait, retry, resume, pause, or cancel existing runs when their recovery.suggested_actions say so.",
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
		} else if commandName != "" && strings.EqualFold(workflowStringValue(run.Input["command_name"]), commandName) {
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

func workflowRecommendationRunPreflightTool(sctx contract.ServerContext) map[string]any {
	if strings.TrimSpace(sctx.CurrentGoalID) == "" {
		return nil
	}
	return map[string]any{
		"name": "list_workflow_runs",
		"args": map[string]any{
			"goal_scope": "current_goal",
			"limit":      10,
		},
		"reason": "Check current Goal workflow runs before starting another long-running workflow, so a continuation can recover or wait instead of duplicating orchestration.",
	}
}

func workflowRecommendationScope(roomID string, conversationID string, sctx contract.ServerContext) map[string]any {
	scope := map[string]any{
		"room_id":         roomID,
		"conversation_id": conversationID,
	}
	if goalID := strings.TrimSpace(sctx.CurrentGoalID); goalID != "" {
		scope["goal_id"] = goalID
	}
	return scope
}

func workflowRecommendationDecisionGuidance(sctx contract.ServerContext) map[string]any {
	selectionFlow := []string{
		"Use recommend_workflows or list_workflows to find candidates.",
		"Use get_workflow_definition when the script, phases, args, or command alias behavior matters.",
		"Use start_workflow only after choosing a matching reusable workflow and shaping args.",
		"Use get_workflow_run and recovery.suggested_actions for long-running recovery decisions.",
	}
	if strings.TrimSpace(sctx.CurrentGoalID) != "" {
		selectionFlow = append(selectionFlow[:2], append([]string{
			"Use list_workflow_runs with goal_scope=current_goal before starting a new run when a Goal is active, so existing runs can be recovered, waited on, or reused.",
		}, selectionFlow[2:]...)...)
	}
	return map[string]any{
		"use_workflow_when": []string{
			"The work is reusable, multi-step, long-running, checkpointed, or expected to coordinate multiple Room agents.",
			"The user invokes a Workflow slash command or asks to run a saved workflow.",
			"The task needs durable retry, resume, pause, cancel, human checkpoints, tool calls, or child workflow orchestration.",
		},
		"avoid_workflow_when": []string{
			"The task is a one-shot answer, a small direct edit, or ordinary chat without reusable orchestration value.",
			"No visible workflow matches the task and creating a new workflow would add ceremony without improving the result.",
		},
		"selection_flow": selectionFlow,
	}
}

func workflowRecommendationFallback() map[string]any {
	return map[string]any{
		"reason": "No enabled workflow command matched the task strongly enough.",
		"suggested_next_tools": []map[string]any{
			{
				"name":   "list_workflow_templates",
				"args":   map[string]any{},
				"reason": "Inspect reusable templates before creating a new workflow for recurring or long-running work.",
			},
			{
				"name":   "create_workflow",
				"args":   map[string]any{},
				"reason": "Create a template-backed reusable workflow only when the task should become durable Room orchestration.",
			},
		},
	}
}

func workflowRecommendationLimit(args map[string]any) int {
	limit := intArg(args, "limit")
	if limit <= 0 {
		return defaultWorkflowRecommendationLimit
	}
	if limit > maxWorkflowRecommendationLimit {
		return maxWorkflowRecommendationLimit
	}
	return limit
}

func workflowRecommendationCapabilities(values []string) []string {
	result := make([]string, 0, len(values))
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
