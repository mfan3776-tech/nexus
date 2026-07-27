package tool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	sdktool "github.com/nexus-research-lab/nexus/internal/mcp/sdktool"
	"github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

var errWorkflowServiceMissing = errors.New("nexus_workflow service is not configured")

func listWorkflowTemplates(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "list_workflow_templates",
		Description: "List built-in reusable workflow templates that can be saved with create_workflow. Use this before creating a new Room workflow from scratch.",
		SearchHint:  "workflow templates create_workflow dynamic workflows reusable JS DAG subagent human tool",
		AlwaysLoad:  true,
		InputSchema: objectSchema(map[string]any{}),
		Annotations: &sdktool.ToolAnnotations{
			ReadOnlyHint: true,
			ReadOnly:     true,
		},
		Handler: func(_ context.Context, _ map[string]any) (sdktool.ToolResult, error) {
			if svc == nil {
				return errorResult(errWorkflowServiceMissing), nil
			}
			if _, _, _, err := requireWorkflowScope(sctx); err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "list_workflow_templates",
				"items":  workflowTemplateOutputs(svc.ListTemplates().Items),
			}), nil
		},
	}
}

func listWorkflows(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "list_workflows",
		Description: "List reusable workflow commands available in this Room. Use this before start_workflow when the workflow name is unclear.",
		SearchHint:  "workflow dynamic workflows slash command reusable Workflow({name,args}) list available",
		AlwaysLoad:  true,
		InputSchema: objectSchema(map[string]any{}),
		Annotations: &sdktool.ToolAnnotations{
			ReadOnlyHint: true,
			ReadOnly:     true,
		},
		Handler: func(ctx context.Context, _ map[string]any) (sdktool.ToolResult, error) {
			if svc == nil {
				return errorResult(errWorkflowServiceMissing), nil
			}
			ownerUserID, roomID, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			items, err := svc.ListCommands(scopedToolContext(ctx, sctx), ownerUserID, roomID)
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "list_workflows",
				"items":  workflowCommandOutputs(items.Items),
			}), nil
		},
	}
}

func getWorkflowDefinition(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "get_workflow_definition",
		Description: "Inspect one reusable workflow definition before starting it. Use after list_workflows when you need the JS script, phases, DAG nodes, or slash-command alias details to decide whether and how to run it.",
		SearchHint:  "workflow definition script phases DAG nodes slash command alias args template inspect before start_workflow",
		AlwaysLoad:  true,
		InputSchema: getWorkflowDefinitionSchema(),
		Annotations: &sdktool.ToolAnnotations{
			ReadOnlyHint: true,
			ReadOnly:     true,
		},
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			if svc == nil {
				return errorResult(errWorkflowServiceMissing), nil
			}
			ownerUserID, _, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			command, err := visibleWorkflowCommand(ctx, svc, sctx, args)
			if err != nil {
				return errorResult(err), nil
			}
			definition, err := svc.GetDefinition(scopedToolContext(ctx, sctx), ownerUserID, command.WorkflowID)
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain":          "workflow",
				"action":          "get_workflow_definition",
				"matched_command": workflowCommandOutput(command),
				"definition": workflowDefinitionOutput(
					definition,
					boolArg(args, "include_script", true),
					boolArg(args, "include_command_body", false),
				),
			}), nil
		},
	}
}

func createWorkflow(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "create_workflow",
		Description: "Create and save a reusable Nexus workflow definition in this Room. Use a template_id from list_workflow_templates when possible; pass script only when the workflow needs custom JS orchestration.",
		SearchHint:  "create workflow reusable JS workflow template dynamic workflows DAG subagent slash command room goal",
		AlwaysLoad:  true,
		InputSchema: createWorkflowSchema(),
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			if svc == nil {
				return errorResult(errWorkflowServiceMissing), nil
			}
			ownerUserID, roomID, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			commandEnabled := boolArg(args, "command_enabled", true)
			request := protocol.CreateWorkflowDefinitionRequest{
				OwnerUserID:    ownerUserID,
				Scope:          workflowCreateScope(args),
				RoomID:         roomID,
				Name:           stringValue(args["name"]),
				Title:          stringValue(args["title"]),
				Description:    stringValue(args["description"]),
				TemplateID:     stringValue(args["template_id"]),
				CommandName:    workflowNameArg(map[string]any{"name": args["command_name"]}),
				CommandEnabled: &commandEnabled,
				Script:         stringValue(args["script"]),
				Nodes:          workflowCreateNodesArg(args["nodes"]),
				Metadata:       workflowCreateMetadataArg(args, sctx),
			}
			definition, err := svc.CreateDefinition(scopedToolContext(ctx, sctx), request)
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain":              "workflow",
				"action":              "create_workflow",
				"definition":          workflowDefinitionOutput(definition, true, false),
				"command":             workflowDefinitionCommandOutput(definition),
				"suggested_next_tool": workflowStartWorkflowSuggestion(definition),
			}), nil
		},
	}
}

func startWorkflow(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name: "start_workflow",
		Description: "Start a reusable Nexus workflow from this Room. This is the model-visible equivalent of Claude Code " +
			"Workflow({name,args}) or Workflow({scriptPath,args}); pass workflow_id from list_workflows, a slash command name, or a Claude workflow scriptPath. It checks matching active or recoverable runs in the current Goal/unbound Room scope before creating a new run and returns start_workflow_preflight_required when recovery should happen first; use allow_duplicate=true only after deciding a separate run is intentional. Use it for reusable multi-step work, subagent dispatch, checkpointed long-running execution, or scripted Room/Goal orchestration.",
		SearchHint:  "Workflow({name,args}) Workflow({scriptPath,args}) start workflow workflow_id dynamic workflows slash command subagent checkpoint room goal",
		AlwaysLoad:  true,
		InputSchema: startWorkflowSchema(),
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			if svc == nil {
				return errorResult(errWorkflowServiceMissing), nil
			}
			ownerUserID, roomID, conversationID, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			workflowID := workflowIDArg(args)
			commandName := workflowNameArg(args)
			scriptPath := workflowScriptPathArg(args)
			resumeFromRunID := workflowResumeFromRunIDArg(args)
			if workflowID == "" && commandName == "" && scriptPath == "" && resumeFromRunID == "" {
				return errorResult(errors.New("missing workflow name, workflow_id, script_path, or resume_from_run_id")), nil
			}
			if scriptPath != "" && workflowID == "" {
				definition, err := svc.ResolveDefinitionFromScriptPath(scopedToolContext(ctx, sctx), ownerUserID, scriptPath)
				if err != nil {
					return errorResult(err), nil
				}
				workflowID = definition.WorkflowID
				if commandName == "" {
					commandName = workflowNameArg(map[string]any{"name": definition.CommandName})
				}
			}
			if resumeFromRunID != "" && workflowID == "" && commandName == "" && scriptPath == "" {
				run, err := workflowResumeFromRunID(ctx, svc, sctx, resumeFromRunID, args)
				if err != nil {
					return errorResult(err), nil
				}
				return jsonResult(map[string]any{
					"domain": "workflow",
					"action": "start_workflow_resumed",
					"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
				}), nil
			}
			goalID, goalScope := workflowStartPreflightScope(sctx)
			allowDuplicate := boolArg(args, "allow_duplicate", false)
			if !allowDuplicate && resumeFromRunID == "" {
				preflight, err := workflowStartPreflight(ctx, svc, sctx, ownerUserID, roomID, conversationID, goalID, goalScope, workflowID, commandName, scriptPath)
				if err != nil {
					return errorResult(err), nil
				}
				if preflight != nil {
					return jsonResult(preflight), nil
				}
			}
			request := protocol.CreateWorkflowRunRequest{
				OwnerUserID:    ownerUserID,
				RoomID:         roomID,
				ConversationID: conversationID,
				SessionKey:     strings.TrimSpace(sctx.CurrentSessionKey),
				GoalID:         strings.TrimSpace(sctx.CurrentGoalID),
				GoalTaskID:     strings.TrimSpace(sctx.CurrentGoalTaskID),
			}
			var run *protocol.WorkflowRun
			if workflowID != "" {
				request.Input = workflowRunInputForWorkflowID(workflowID, commandName, args, sctx)
				request.ScriptPath = scriptPath
				request.ResumeFromRunID = resumeFromRunID
				request.Decision = workflowStartWorkflowDecision(workflowID, commandName, scriptPath, sctx, !allowDuplicate, allowDuplicate)
				run, err = svc.CreateRun(scopedToolContext(ctx, sctx), workflowID, request)
			} else {
				request.Input = workflowRunInput(commandName, args, sctx)
				request.ResumeFromRunID = resumeFromRunID
				request.Decision = workflowStartWorkflowDecision("", commandName, "", sctx, !allowDuplicate, allowDuplicate)
				run, err = svc.CreateRunFromCommand(scopedToolContext(ctx, sctx), commandName, request)
			}
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "start_workflow",
				"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
			}), nil
		},
	}
}

func workflowResumeFromRunID(
	ctx context.Context,
	svc contract.Service,
	sctx contract.ServerContext,
	runID string,
	args map[string]any,
) (*protocol.WorkflowRun, error) {
	ownerUserID, _, _, err := requireWorkflowScope(sctx)
	if err != nil {
		return nil, err
	}
	if _, err := scopedWorkflowRun(ctx, svc, sctx, runID, args); err != nil {
		return nil, err
	}
	return svc.ResumeRun(scopedToolContext(ctx, sctx), runID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      ownerUserID,
		Reason:           workflowResumeFromRunIDReason(args),
		RedispatchActive: boolArg(args, "redispatch_active", false),
	})
}

func listWorkflowRuns(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "list_workflow_runs",
		Description: "List recent workflow runs in this Room conversation. Defaults to the current Goal when one is active; pass goal_scope=room to inspect all Room runs. Use this to find paused, failed, or running workflow runs before get_workflow_run, pause_workflow, cancel_workflow, resume_workflow, or retry_workflow_node.",
		SearchHint:  "workflow runs current goal status paused failed running pause cancel resume retry room conversation list",
		AlwaysLoad:  true,
		InputSchema: listWorkflowRunsSchema(),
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
			goalID, goalScope := workflowRunGoalScope(args, sctx)
			items, err := svc.ListScopedRoomRuns(scopedToolContext(ctx, sctx), ownerUserID, roomID, conversationID, goalID, goalScope, workflowRunLimit(args))
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "list_workflow_runs",
				"scope": map[string]any{
					"room_id":         roomID,
					"conversation_id": conversationID,
					"goal_scope":      string(goalScope),
					"goal_id":         goalID,
				},
				"items": workflowRunSummaries(items.Items),
			}), nil
		},
	}
}

func getWorkflowRun(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "get_workflow_run",
		Description: "Get one workflow run in this Room conversation, including node attempts, events, and artifacts needed for workflow recovery.",
		SearchHint:  "workflow run details node_run_id status error events artifacts checkpoint logs pause cancel retry resume get",
		AlwaysLoad:  true,
		InputSchema: workflowRunControlSchema(map[string]any{
			"run_id": stringSchema("Workflow run id."),
		}, "run_id"),
		Annotations: &sdktool.ToolAnnotations{
			ReadOnlyHint: true,
			ReadOnly:     true,
		},
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			run, err := scopedWorkflowRun(ctx, svc, sctx, stringValue(args["run_id"]), args)
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "get_workflow_run",
				"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
			}), nil
		},
	}
}

func resumeWorkflow(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "resume_workflow",
		Description: "Resume a paused or resumable workflow run in this Room conversation.",
		SearchHint:  "workflow resume paused resumable continue checkpoint long running",
		AlwaysLoad:  true,
		InputSchema: workflowRunControlSchema(map[string]any{
			"run_id":         stringSchema("Workflow run id."),
			"reason":         stringSchema("Optional reason for the resume event."),
			"checkpoint_key": stringSchema("Optional human checkpoint key to resolve. Defaults to the latest waiting checkpoint."),
			"redispatch_active": map[string]any{
				"type":        "boolean",
				"description": "Set true only when a listed active node task or child workflow startup is known stale, disconnected, or lost. Defaults to false to avoid duplicate subagent or child workflow work.",
			},
			"retry_failed_script": map[string]any{
				"type":        "boolean",
				"description": "Set true only when recovery.suggested_actions asks to retry_failed_script for a failed JS workflow script. Defaults to false so ordinary resume does not restart failed runs.",
			},
			"response": map[string]any{
				"description": "Optional JSON response returned to the workflow script's human()/waitForUser()/confirm() call. Defaults to true.",
				"anyOf": []map[string]any{
					{"type": "object"},
					{"type": "array"},
					{"type": "string"},
					{"type": "number"},
					{"type": "boolean"},
				},
			},
		}, "run_id"),
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			ownerUserID, _, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			runID := stringValue(args["run_id"])
			if _, err := scopedWorkflowRun(ctx, svc, sctx, runID, args); err != nil {
				return errorResult(err), nil
			}
			run, err := svc.ResumeRun(scopedToolContext(ctx, sctx), runID, protocol.ResumeWorkflowRunRequest{
				OwnerUserID:       ownerUserID,
				Reason:            stringValue(args["reason"]),
				CheckpointKey:     stringValue(args["checkpoint_key"]),
				Response:          args["response"],
				RedispatchActive:  boolArg(args, "redispatch_active", false),
				RetryFailedScript: boolArg(args, "retry_failed_script", false),
			})
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "resume_workflow",
				"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
			}), nil
		},
	}
}

func pauseWorkflow(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "pause_workflow",
		Description: "Pause a running workflow in this Room conversation so it will not automatically advance until resumed.",
		SearchHint:  "workflow pause running stop automatic resume checkpoint long running",
		AlwaysLoad:  true,
		InputSchema: workflowRunControlSchema(map[string]any{
			"run_id": stringSchema("Workflow run id."),
			"reason": stringSchema("Optional reason for the pause event."),
		}, "run_id"),
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			ownerUserID, _, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			runID := stringValue(args["run_id"])
			if _, err := scopedWorkflowRun(ctx, svc, sctx, runID, args); err != nil {
				return errorResult(err), nil
			}
			run, err := svc.PauseRun(scopedToolContext(ctx, sctx), runID, protocol.PauseWorkflowRunRequest{
				OwnerUserID: ownerUserID,
				Reason:      stringValue(args["reason"]),
			})
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "pause_workflow",
				"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
			}), nil
		},
	}
}

func cancelWorkflow(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "cancel_workflow",
		Description: "Cancel a workflow run in this Room conversation and stop active workflow node tasks when possible.",
		SearchHint:  "workflow cancel stop running active node tasks long running",
		AlwaysLoad:  true,
		InputSchema: workflowRunControlSchema(map[string]any{
			"run_id": stringSchema("Workflow run id."),
			"reason": stringSchema("Optional reason for the cancel event."),
		}, "run_id"),
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			ownerUserID, _, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			runID := stringValue(args["run_id"])
			if _, err := scopedWorkflowRun(ctx, svc, sctx, runID, args); err != nil {
				return errorResult(err), nil
			}
			run, err := svc.CancelRun(scopedToolContext(ctx, sctx), runID, protocol.CancelWorkflowRunRequest{
				OwnerUserID: ownerUserID,
				Reason:      stringValue(args["reason"]),
			})
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "cancel_workflow",
				"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
			}), nil
		},
	}
}

func retryWorkflowNode(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name:        "retry_workflow_node",
		Description: "Retry the latest failed, cancelled, or skipped workflow node attempt in this Room conversation. Use node_run_id from get_workflow_run.",
		SearchHint:  "workflow retry node failed cancelled skipped node_run_id attempt",
		AlwaysLoad:  true,
		InputSchema: workflowRunControlSchema(map[string]any{
			"run_id":      stringSchema("Workflow run id."),
			"node_run_id": stringSchema("The failed, cancelled, or skipped node attempt id to retry. It must be the latest attempt for that node."),
			"reason":      stringSchema("Optional reason for the retry event."),
			"input": map[string]any{
				"type":        "object",
				"description": "Optional retry input override.",
			},
		}, "run_id", "node_run_id"),
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			ownerUserID, _, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			runID := stringValue(args["run_id"])
			if _, err := scopedWorkflowRun(ctx, svc, sctx, runID, args); err != nil {
				return errorResult(err), nil
			}
			run, err := svc.RetryNodeRun(scopedToolContext(ctx, sctx), runID, stringValue(args["node_run_id"]), protocol.RetryWorkflowNodeRunRequest{
				OwnerUserID: ownerUserID,
				Reason:      stringValue(args["reason"]),
				Input:       objectArg(args, "input"),
			})
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "retry_workflow_node",
				"run":    workflowRunDetailWithRelatedChildRuns(ctx, svc, sctx, run),
			}), nil
		},
	}
}

func workflowRunInput(commandName string, args map[string]any, sctx contract.ServerContext) map[string]any {
	input := map[string]any{
		"trigger":      "workflow_tool",
		"command_name": commandName,
	}
	if agentID := strings.TrimSpace(sctx.CurrentAgentID); agentID != "" {
		input["agent_id"] = agentID
	}
	if label := strings.TrimSpace(sctx.SourceContextLabel); label != "" {
		input["source_context_label"] = label
	}
	if rawArgs, ok := args["args"]; ok {
		input["args"] = rawArgs
		if prompt := strings.TrimSpace(stringValue(args["prompt"])); prompt != "" {
			input["prompt"] = prompt
		}
	} else if prompt := strings.TrimSpace(stringValue(args["prompt"])); prompt != "" {
		input["args"] = prompt
		input["prompt"] = prompt
	}
	if correlationID := strings.TrimSpace(stringValue(args["correlation_id"])); correlationID != "" {
		input["correlation_id"] = correlationID
	}
	if resumeFromRunID := workflowResumeFromRunIDArg(args); resumeFromRunID != "" {
		input["resume_from_run_id"] = resumeFromRunID
	}
	scriptPath := workflowScriptPathArg(args)
	if scriptPath != "" {
		input["script_path"] = scriptPath
	}
	input["raw"] = workflowRawCall(commandName, input["args"], scriptPath)
	if len(sctx.GoalBudget) > 0 {
		input["goal_budget"] = sctx.GoalBudget
	}
	return input
}

func workflowResumeFromRunIDArg(args map[string]any) string {
	return strings.TrimSpace(firstStringArg(args, "resume_from_run_id", "resumeFromRunId", "resume_run_id", "run_id"))
}

func workflowScriptPathArg(args map[string]any) string {
	return strings.TrimSpace(firstStringArg(args, "script_path", "scriptPath"))
}

func workflowResumeFromRunIDReason(args map[string]any) string {
	if reason := strings.TrimSpace(stringValue(args["reason"])); reason != "" {
		return reason
	}
	return "resumeFromRunId start_workflow request."
}

func workflowStartPreflight(
	ctx context.Context,
	svc contract.Service,
	sctx contract.ServerContext,
	ownerUserID string,
	roomID string,
	conversationID string,
	goalID string,
	goalScope protocol.WorkflowRunGoalScope,
	workflowID string,
	commandName string,
	scriptPath string,
) (map[string]any, error) {
	runs, err := svc.ListScopedRoomRuns(scopedToolContext(ctx, sctx), ownerUserID, roomID, conversationID, goalID, goalScope, 10)
	if err != nil {
		return nil, err
	}
	attentionRuns := workflowStartPreflightAttentionRuns(runs.Items, workflowID, commandName)
	if len(attentionRuns) == 0 {
		return nil, nil
	}
	return map[string]any{
		"domain": "workflow",
		"action": "start_workflow_preflight_required",
		"reason": "Existing matching workflow runs need recovery, waiting, retry, resume, pause, or cancellation before starting another run.",
		"scope": map[string]any{
			"room_id":         roomID,
			"conversation_id": conversationID,
			"goal_scope":      string(goalScope),
			"goal_id":         goalID,
		},
		"preflight": map[string]any{
			"checked":       true,
			"goal_scope":    string(goalScope),
			"count":         len(attentionRuns),
			"checked_count": len(runs.Items),
		},
		"matching_runs":        workflowRunSummaries(attentionRuns),
		"suggested_next_tools": workflowStartPreflightSuggestedTools(attentionRuns, goalScope),
		"override": map[string]any{
			"tool":   "start_workflow",
			"args":   workflowStartWorkflowOverrideArgs(workflowID, commandName, scriptPath),
			"reason": "Pass allow_duplicate=true only after inspecting the matching runs and deciding a separate run is intentional.",
		},
	}, nil
}

func workflowStartPreflightScope(sctx contract.ServerContext) (string, protocol.WorkflowRunGoalScope) {
	if goalID := strings.TrimSpace(sctx.CurrentGoalID); goalID != "" {
		return goalID, protocol.WorkflowRunGoalScopeCurrentGoal
	}
	return "", protocol.WorkflowRunGoalScopeUnbound
}

func workflowStartPreflightAttentionRuns(runs []protocol.WorkflowRun, workflowID string, commandName string) []protocol.WorkflowRun {
	result := []protocol.WorkflowRun{}
	for _, run := range runs {
		if !workflowStartPreflightMatches(run, workflowID, commandName) || !workflowStartPreflightNeedsAttention(run) {
			continue
		}
		result = append(result, run)
		if len(result) >= 3 {
			break
		}
	}
	return result
}

func workflowStartPreflightMatches(run protocol.WorkflowRun, workflowID string, commandName string) bool {
	workflowID = strings.TrimSpace(workflowID)
	commandName = strings.TrimSpace(commandName)
	if workflowID != "" && strings.TrimSpace(run.WorkflowID) == workflowID {
		return true
	}
	if commandName != "" && strings.EqualFold(workflowStringValue(run.Input["command_name"]), commandName) {
		return true
	}
	return false
}

func workflowStartPreflightNeedsAttention(run protocol.WorkflowRun) bool {
	switch run.Status {
	case protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning, protocol.WorkflowRunStatusPaused:
		return true
	}
	if run.Recovery == nil {
		return false
	}
	return run.Recovery.CanResume ||
		run.Recovery.CanRetry ||
		run.Recovery.CanRedispatchActive ||
		run.Recovery.CanPause ||
		run.Recovery.CanCancel
}

func workflowStartPreflightSuggestedTools(runs []protocol.WorkflowRun, goalScope protocol.WorkflowRunGoalScope) []map[string]any {
	result := []map[string]any{}
	for _, run := range runs {
		runID := strings.TrimSpace(run.RunID)
		if runID == "" {
			continue
		}
		result = append(result, map[string]any{
			"name": "get_workflow_run",
			"args": map[string]any{
				"run_id":     runID,
				"goal_scope": string(goalScope),
			},
			"reason": "Inspect recovery.suggested_actions before starting another matching workflow run.",
		})
	}
	return result
}

func workflowStartWorkflowDecision(workflowID string, commandName string, scriptPath string, sctx contract.ServerContext, preflightChecked bool, allowDuplicate bool) map[string]any {
	goalScope := "unbound"
	goalID := strings.TrimSpace(sctx.CurrentGoalID)
	if goalID != "" {
		goalScope = "current_goal"
	}
	selected := map[string]any{
		"suggested_next_tools": []map[string]any{
			{
				"name":   "start_workflow",
				"args":   workflowStartWorkflowDecisionStartArgs(workflowID, commandName, scriptPath),
				"reason": "Already launched through model-visible start_workflow.",
			},
		},
	}
	if workflowID != "" {
		selected["workflow_id"] = workflowID
	}
	if commandName != "" {
		selected["name"] = commandName
	}
	if scriptPath != "" {
		selected["script_path"] = scriptPath
	}
	return map[string]any{
		"workflow_recommendation": map[string]any{
			"trigger": "mcp_start_workflow",
			"scope": map[string]any{
				"room_id":         strings.TrimSpace(sctx.RoomID),
				"conversation_id": strings.TrimSpace(sctx.ConversationID),
				"session_key":     strings.TrimSpace(sctx.CurrentSessionKey),
				"goal_id":         goalID,
				"goal_scope":      goalScope,
			},
			"preflight": map[string]any{
				"checked":          preflightChecked,
				"allow_duplicate":  allowDuplicate,
				"recommended_tool": "recommend_workflows",
				"goal_scope":       goalScope,
				"reason":           workflowStartWorkflowDecisionPreflightReason(preflightChecked, allowDuplicate),
			},
			"selected": selected,
		},
	}
}

func workflowStartWorkflowDecisionPreflightReason(preflightChecked bool, allowDuplicate bool) string {
	if allowDuplicate {
		return "Direct start_workflow call explicitly allowed a duplicate after startup preflight was bypassed or handled by the caller."
	}
	if preflightChecked {
		return "Direct start_workflow checked the current launch scope before creating this run."
	}
	return "Direct start_workflow calls persist launch evidence but do not prove duplicate-run preflight."
}

func workflowStartWorkflowDecisionStartArgs(workflowID string, commandName string, scriptPath string) map[string]any {
	args := map[string]any{}
	if workflowID != "" {
		args["workflow_id"] = workflowID
	}
	if commandName != "" {
		args["name"] = commandName
	}
	if scriptPath != "" {
		args["script_path"] = scriptPath
	}
	return args
}

func workflowStartWorkflowOverrideArgs(workflowID string, commandName string, scriptPath string) map[string]any {
	args := workflowStartWorkflowDecisionStartArgs(workflowID, commandName, scriptPath)
	args["allow_duplicate"] = true
	return args
}

func workflowRunInputForWorkflowID(workflowID string, commandName string, args map[string]any, sctx contract.ServerContext) map[string]any {
	launchName := workflowID
	if commandName != "" {
		launchName = commandName
	}
	input := workflowRunInput(launchName, args, sctx)
	input["workflow_id"] = workflowID
	if commandName == "" {
		delete(input, "command_name")
	}
	return input
}

func workflowRawCall(commandName string, args any, scriptPath string) string {
	payload := map[string]any{"args": args}
	if commandName != "" {
		payload["name"] = commandName
	}
	if scriptPath != "" {
		payload["scriptPath"] = scriptPath
	}
	body, _ := json.Marshal(payload)
	return "Workflow(" + string(body) + ")"
}

func scopedWorkflowRun(ctx context.Context, svc contract.Service, sctx contract.ServerContext, runID string, args map[string]any) (*protocol.WorkflowRun, error) {
	if svc == nil {
		return nil, errWorkflowServiceMissing
	}
	ownerUserID, roomID, conversationID, err := requireWorkflowScope(sctx)
	if err != nil {
		return nil, err
	}
	run, err := svc.GetRun(scopedToolContext(ctx, sctx), ownerUserID, runID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(run.RoomID) != roomID || strings.TrimSpace(run.ConversationID) != conversationID {
		return nil, errors.New("workflow run is outside the current Room conversation")
	}
	if err := workflowRunGoalScopeError(*run, args, sctx); err != nil {
		return nil, err
	}
	return run, nil
}

func workflowRunGoalScopeError(run protocol.WorkflowRun, args map[string]any, sctx contract.ServerContext) error {
	goalID, goalScope := workflowRunGoalScope(args, sctx)
	switch goalScope {
	case protocol.WorkflowRunGoalScopeRoom:
		return nil
	case protocol.WorkflowRunGoalScopeUnbound:
		if strings.TrimSpace(run.GoalID) == "" {
			return nil
		}
		return errors.New("workflow run is bound to a Goal; pass goal_scope=room only when you intentionally need Room-wide Workflow recovery")
	case protocol.WorkflowRunGoalScopeCurrentGoal, protocol.WorkflowRunGoalScopeGoal:
		if goalID == "" || strings.TrimSpace(run.GoalID) == goalID {
			return nil
		}
		return errors.New("workflow run is outside the current Goal; pass goal_scope=room only when you intentionally need Room-wide Workflow recovery")
	default:
		return nil
	}
}

func workflowCommandOutputs(items []protocol.WorkflowCommand) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if item.Source != "workflow" || !item.Enabled {
			continue
		}
		result = append(result, workflowCommandOutput(item))
	}
	return result
}

func workflowCommandOutput(item protocol.WorkflowCommand) map[string]any {
	output := map[string]any{
		"name":        item.CommandName,
		"title":       item.Title,
		"description": item.Description,
		"workflow_id": item.WorkflowID,
	}
	if strings.TrimSpace(item.WhenToUse) != "" {
		output["when_to_use"] = item.WhenToUse
	}
	if strings.TrimSpace(item.ArgumentHint) != "" {
		output["argument_hint"] = item.ArgumentHint
	}
	if item.RequiresCommandOrchestration {
		output["requires_command_orchestration"] = true
	}
	if strings.TrimSpace(item.DefinitionSource) != "" {
		output["definition_source"] = item.DefinitionSource
	}
	if strings.TrimSpace(item.TemplateID) != "" {
		output["template_id"] = item.TemplateID
	}
	if strings.TrimSpace(item.TemplateTitle) != "" {
		output["template_title"] = item.TemplateTitle
	}
	if len(item.Capabilities) > 0 {
		output["capabilities"] = item.Capabilities
	}
	if strings.TrimSpace(item.FilePath) != "" {
		output["file_path"] = item.FilePath
	}
	if strings.TrimSpace(item.CommandFilePath) != "" {
		output["command_file_path"] = item.CommandFilePath
	}
	if len(item.ArgsTemplate) > 0 {
		output["args_template"] = item.ArgsTemplate
	}
	if len(item.Phases) > 0 {
		output["phases"] = item.Phases
	}
	if len(item.RuntimeHelpers) > 0 {
		output["runtime_helpers"] = item.RuntimeHelpers
	}
	if len(item.RecoveryRules) > 0 {
		output["recovery_rules"] = item.RecoveryRules
	}
	if item.ClaudeTrace != nil {
		output["claude_trace"] = item.ClaudeTrace
	}
	return output
}

func workflowTemplateOutputs(items []protocol.WorkflowTemplate) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		result = append(result, workflowTemplateOutput(item))
	}
	return result
}

func workflowTemplateOutput(item protocol.WorkflowTemplate) map[string]any {
	output := map[string]any{
		"template_id": item.TemplateID,
		"title":       item.Title,
		"description": item.Description,
	}
	if strings.TrimSpace(item.WhenToUse) != "" {
		output["when_to_use"] = item.WhenToUse
	}
	if strings.TrimSpace(item.CommandName) != "" {
		output["command_name"] = item.CommandName
	}
	if len(item.Capabilities) > 0 {
		output["capabilities"] = item.Capabilities
	}
	if len(item.Phases) > 0 {
		output["phases"] = item.Phases
	}
	if len(item.RuntimeHelpers) > 0 {
		output["runtime_helpers"] = item.RuntimeHelpers
	}
	if len(item.RecoveryRules) > 0 {
		output["recovery_rules"] = item.RecoveryRules
	}
	return output
}

func visibleWorkflowCommand(ctx context.Context, svc contract.Service, sctx contract.ServerContext, args map[string]any) (protocol.WorkflowCommand, error) {
	ownerUserID, roomID, _, err := requireWorkflowScope(sctx)
	if err != nil {
		return protocol.WorkflowCommand{}, err
	}
	workflowID := workflowIDArg(args)
	commandName := workflowNameArg(args)
	if workflowID == "" && commandName == "" {
		return protocol.WorkflowCommand{}, errors.New("missing workflow_id or name")
	}
	commands, err := svc.ListCommands(scopedToolContext(ctx, sctx), ownerUserID, roomID)
	if err != nil {
		return protocol.WorkflowCommand{}, err
	}
	for _, item := range commands.Items {
		if item.Source != "workflow" || !item.Enabled {
			continue
		}
		if workflowID != "" && strings.TrimSpace(item.WorkflowID) != workflowID {
			continue
		}
		if commandName != "" && !strings.EqualFold(workflowStringValue(item.CommandName), commandName) {
			continue
		}
		if strings.TrimSpace(item.WorkflowID) == "" {
			continue
		}
		return item, nil
	}
	return protocol.WorkflowCommand{}, errors.New("workflow definition is not available in the current Room; call list_workflows first")
}

func workflowDefinitionOutput(definition *protocol.WorkflowDefinition, includeScript bool, includeCommandBody bool) map[string]any {
	if definition == nil {
		return map[string]any{}
	}
	output := map[string]any{
		"workflow_id":     definition.WorkflowID,
		"scope":           definition.Scope,
		"room_id":         definition.RoomID,
		"name":            definition.Name,
		"title":           definition.Title,
		"description":     definition.Description,
		"command_name":    definition.CommandName,
		"command_enabled": definition.CommandEnabled,
		"status":          definition.Status,
		"nodes":           definition.Nodes,
		"created_at":      definition.CreatedAt,
		"updated_at":      definition.UpdatedAt,
	}
	if metadata := workflowDefinitionMetadataOutput(definition.Metadata, includeCommandBody); len(metadata) > 0 {
		output["metadata"] = metadata
	}
	workflowDefinitionContractOutput(output, definition.Metadata)
	if definition.ClaudeTrace != nil {
		output["claude_trace"] = definition.ClaudeTrace
	}
	if len(definition.Script) > 0 {
		output["script_available"] = true
		output["script_size_bytes"] = len([]byte(definition.Script))
		if includeScript {
			output["script"] = definition.Script
		}
	}
	return output
}

func workflowDefinitionContractOutput(output map[string]any, metadata map[string]any) {
	if len(metadata) == 0 {
		return
	}
	if whenToUse := strings.TrimSpace(workflowStringValue(metadata["when_to_use"])); whenToUse != "" {
		output["when_to_use"] = whenToUse
	}
	if capabilities := workflowStringSlice(metadata["capabilities"]); len(capabilities) > 0 {
		output["capabilities"] = capabilities
	}
	if phases, ok := workflowDefinitionListMetadataOutput(metadata["phases"]); ok {
		output["phases"] = phases
	}
	if helpers, ok := workflowDefinitionListMetadataOutput(metadata["runtime_helpers"]); ok {
		output["runtime_helpers"] = helpers
	}
	if rules, ok := workflowDefinitionListMetadataOutput(metadata["recovery_rules"]); ok {
		output["recovery_rules"] = rules
	}
}

func workflowDefinitionListMetadataOutput(value any) (any, bool) {
	switch typed := value.(type) {
	case nil:
		return nil, false
	case []any:
		return typed, len(typed) > 0
	case []map[string]any:
		items := make([]any, 0, len(typed))
		for _, item := range typed {
			if len(item) > 0 {
				items = append(items, item)
			}
		}
		return items, len(items) > 0
	case []protocol.WorkflowCommandPhase:
		return typed, len(typed) > 0
	case []protocol.WorkflowTemplateRuntimeHelper:
		return typed, len(typed) > 0
	case []protocol.WorkflowTemplateRecoveryRule:
		return typed, len(typed) > 0
	default:
		return nil, false
	}
}

func workflowDefinitionCommandOutput(definition *protocol.WorkflowDefinition) map[string]any {
	if definition == nil || !definition.CommandEnabled || strings.TrimSpace(definition.CommandName) == "" {
		return nil
	}
	return map[string]any{
		"name":        definition.CommandName,
		"title":       definition.Title,
		"description": definition.Description,
		"workflow_id": definition.WorkflowID,
	}
}

func workflowStartWorkflowSuggestion(definition *protocol.WorkflowDefinition) map[string]any {
	if definition == nil {
		return nil
	}
	args := map[string]any{
		"workflow_id": definition.WorkflowID,
	}
	if definition.CommandEnabled && strings.TrimSpace(definition.CommandName) != "" {
		args["name"] = definition.CommandName
	}
	return map[string]any{
		"name": "start_workflow",
		"args": args,
	}
}

func workflowDefinitionMetadataOutput(metadata map[string]any, includeCommandBody bool) map[string]any {
	if len(metadata) == 0 {
		return nil
	}
	output := make(map[string]any, len(metadata))
	for key, value := range metadata {
		if key == "command_aliases" {
			if aliases := workflowCommandAliasMetadataOutputs(value, includeCommandBody); len(aliases) > 0 {
				output[key] = aliases
			}
			continue
		}
		output[key] = value
	}
	return output
}

func workflowCommandAliasMetadataOutputs(value any, includeCommandBody bool) []map[string]any {
	switch typed := value.(type) {
	case []map[string]any:
		items := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			items = append(items, workflowCommandAliasMetadataOutput(item, includeCommandBody))
		}
		return items
	case []any:
		items := make([]map[string]any, 0, len(typed))
		for _, item := range typed {
			values, ok := item.(map[string]any)
			if !ok {
				continue
			}
			items = append(items, workflowCommandAliasMetadataOutput(values, includeCommandBody))
		}
		return items
	default:
		return nil
	}
}

func workflowCommandAliasMetadataOutput(item map[string]any, includeCommandBody bool) map[string]any {
	output := make(map[string]any, len(item))
	for key, value := range item {
		if key == "command_body" && !includeCommandBody {
			continue
		}
		output[key] = value
	}
	return output
}

func workflowRunSummaries(items []protocol.WorkflowRun) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		result = append(result, workflowRunSummary(item))
	}
	return result
}

func workflowRunSummary(run protocol.WorkflowRun) map[string]any {
	return map[string]any{
		"run_id":              run.RunID,
		"workflow_id":         run.WorkflowID,
		"status":              run.Status,
		"revision":            run.Revision,
		"last_event_sequence": run.LastEventSequence,
		"trigger":             workflowStringValue(run.Input["trigger"]),
		"command_name":        workflowStringValue(run.Input["command_name"]),
		"goal_id":             run.GoalID,
		"latest_phase":        latestRunPhaseValue(run),
		"progress":            workflowRunProgressOutput(run),
		"retryable_node_runs": retryableNodeRunOutputs(run),
		"active_node_run_ids": activeNodeRunIDs(run),
		"recovery":            workflowRecoveryOutput(run),
		"created_at":          run.CreatedAt,
		"updated_at":          run.UpdatedAt,
	}
}

func workflowRunDetail(run *protocol.WorkflowRun) map[string]any {
	if run == nil {
		return map[string]any{}
	}
	item := workflowRunSummary(*run)
	item["room_id"] = run.RoomID
	item["conversation_id"] = run.ConversationID
	item["session_key"] = run.SessionKey
	item["goal_task_id"] = run.GoalTaskID
	item["summary"] = run.Summary
	item["error"] = run.Error
	if run.Execution != nil {
		item["execution"] = run.Execution
	}
	if run.Provenance != nil {
		item["workflow_provenance"] = run.Provenance
	}
	if decision := workflowRunLaunchDecisionOutput(run.Decision); len(decision) > 0 {
		item["launch_decision"] = decision
	}
	item["node_runs"] = workflowNodeRunOutputs(run.NodeRuns)
	item["events"] = workflowEventOutputs(run.Events)
	item["artifacts"] = workflowArtifactOutputs(run.Artifacts)
	if completedResults := workflowCompletedResultOutputs(run.CompletedResults); len(completedResults) > 0 {
		item["completed_results"] = completedResults
	}
	if state, captured := workflowRunStateOutput(*run); captured {
		item["state"] = state
	}
	return item
}

func workflowRunLaunchDecisionOutput(decision map[string]any) map[string]any {
	if len(decision) == 0 {
		return nil
	}
	output := make(map[string]any, len(decision))
	for key, value := range decision {
		key = strings.TrimSpace(key)
		if key == "" || key == "workflow_definition" {
			continue
		}
		output[key] = value
	}
	if len(output) == 0 {
		return nil
	}
	return output
}

func workflowRunDetailWithRelatedChildRuns(
	ctx context.Context,
	svc contract.Service,
	sctx contract.ServerContext,
	run *protocol.WorkflowRun,
) map[string]any {
	item := workflowRunDetail(run)
	relatedRuns, missingRunIDs := workflowRelatedChildRuns(ctx, svc, sctx, run)
	if len(relatedRuns) > 0 {
		item["related_child_runs"] = workflowRunSummaries(relatedRuns)
	}
	if len(missingRunIDs) > 0 {
		item["missing_child_run_ids"] = missingRunIDs
	}
	return item
}

func workflowCompletedResultOutputs(items map[string]protocol.WorkflowRunCompletedResult) map[string]any {
	if len(items) == 0 {
		return nil
	}
	output := make(map[string]any, len(items))
	for callKey, item := range items {
		callKey = strings.TrimSpace(callKey)
		if callKey == "" {
			callKey = strings.TrimSpace(item.CallKey)
		}
		if callKey == "" {
			continue
		}
		result := map[string]any{
			"call_key":      callKey,
			"node_run_id":   item.NodeRunID,
			"node_key":      item.NodeKey,
			"status":        item.Status,
			"executor_type": item.ExecutorType,
			"attempt":       item.Attempt,
			"value":         item.Value,
		}
		if strings.TrimSpace(item.Error) != "" {
			result["error"] = strings.TrimSpace(item.Error)
		}
		output[callKey] = result
	}
	if len(output) == 0 {
		return nil
	}
	return output
}

func workflowRelatedChildRuns(
	ctx context.Context,
	svc contract.Service,
	sctx contract.ServerContext,
	run *protocol.WorkflowRun,
) ([]protocol.WorkflowRun, []string) {
	if svc == nil || run == nil {
		return nil, nil
	}
	ownerUserID, roomID, conversationID, err := requireWorkflowScope(sctx)
	if err != nil {
		return nil, nil
	}
	childRunIDs := workflowChildRunIDs(run)
	if len(childRunIDs) == 0 {
		return nil, nil
	}
	relatedRuns := make([]protocol.WorkflowRun, 0, len(childRunIDs))
	missingRunIDs := []string{}
	for _, childRunID := range childRunIDs {
		childRun, err := svc.GetRun(scopedToolContext(ctx, sctx), ownerUserID, childRunID)
		if err != nil || childRun == nil ||
			strings.TrimSpace(childRun.RoomID) != roomID ||
			strings.TrimSpace(childRun.ConversationID) != conversationID {
			missingRunIDs = append(missingRunIDs, childRunID)
			continue
		}
		relatedRuns = append(relatedRuns, *childRun)
	}
	return relatedRuns, missingRunIDs
}

func workflowChildRunIDs(run *protocol.WorkflowRun) []string {
	if run == nil {
		return nil
	}
	result := []string{}
	seen := map[string]struct{}{}
	for _, nodeRun := range latestWorkflowNodeRunAttempts(run.NodeRuns) {
		childRunID := firstWorkflowNodeString(nodeRun.Output, "child_run_id")
		if childRunID == "" {
			childRunID = firstWorkflowNodeString(nodeRun.Input, "child_run_id")
		}
		childRunID = strings.TrimSpace(childRunID)
		if childRunID == "" || childRunID == strings.TrimSpace(run.RunID) {
			continue
		}
		if _, exists := seen[childRunID]; exists {
			continue
		}
		seen[childRunID] = struct{}{}
		result = append(result, childRunID)
	}
	return result
}

type workflowRunProgress struct {
	NodeCount          int
	NodeRunCount       int
	PendingNodeCount   int
	RunningNodeCount   int
	ActiveNodeCount    int
	SucceededNodeCount int
	CompletedNodeCount int
	FailedNodeCount    int
	SkippedNodeCount   int
	CancelledNodeCount int
	RetryableNodeCount int
}

func workflowRunProgressOutput(run protocol.WorkflowRun) map[string]any {
	if run.Progress != nil {
		return map[string]any{
			"node_count":           run.Progress.NodeCount,
			"node_run_count":       run.Progress.NodeRunCount,
			"pending_node_count":   run.Progress.PendingNodeCount,
			"running_node_count":   run.Progress.RunningNodeCount,
			"active_node_count":    run.Progress.ActiveNodeCount,
			"succeeded_node_count": run.Progress.SucceededNodeCount,
			"completed_node_count": run.Progress.CompletedNodeCount,
			"failed_node_count":    run.Progress.FailedNodeCount,
			"skipped_node_count":   run.Progress.SkippedNodeCount,
			"cancelled_node_count": run.Progress.CancelledNodeCount,
			"retryable_node_count": run.Progress.RetryableNodeCount,
		}
	}
	progress := workflowRunProgressSnapshot(run)
	return map[string]any{
		"node_count":           progress.NodeCount,
		"node_run_count":       progress.NodeRunCount,
		"pending_node_count":   progress.PendingNodeCount,
		"running_node_count":   progress.RunningNodeCount,
		"active_node_count":    progress.ActiveNodeCount,
		"succeeded_node_count": progress.SucceededNodeCount,
		"completed_node_count": progress.CompletedNodeCount,
		"failed_node_count":    progress.FailedNodeCount,
		"skipped_node_count":   progress.SkippedNodeCount,
		"cancelled_node_count": progress.CancelledNodeCount,
		"retryable_node_count": progress.RetryableNodeCount,
	}
}

func workflowRunProgressSnapshot(run protocol.WorkflowRun) workflowRunProgress {
	progress := workflowRunProgress{
		NodeRunCount: len(run.NodeRuns),
	}
	for _, nodeRun := range latestWorkflowNodeRunAttempts(run.NodeRuns) {
		progress.NodeCount++
		switch nodeRun.Status {
		case protocol.WorkflowNodeRunStatusPending:
			progress.PendingNodeCount++
			progress.ActiveNodeCount++
		case protocol.WorkflowNodeRunStatusRunning:
			progress.RunningNodeCount++
			progress.ActiveNodeCount++
		case protocol.WorkflowNodeRunStatusSucceeded:
			progress.SucceededNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusFailed:
			progress.FailedNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusSkipped:
			progress.SkippedNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusCancelled:
			progress.CancelledNodeCount++
			progress.CompletedNodeCount++
		}
		if isRetryableNodeStatus(nodeRun.Status) {
			progress.RetryableNodeCount++
		}
	}
	return progress
}

func workflowNodeRunOutputs(items []protocol.WorkflowNodeRun) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		result = append(result, workflowNodeRunOutput(item))
	}
	return result
}

func workflowNodeRunOutput(item protocol.WorkflowNodeRun) map[string]any {
	output := map[string]any{
		"node_run_id":   item.NodeRunID,
		"node_id":       item.NodeID,
		"node_key":      item.NodeKey,
		"attempt":       item.Attempt,
		"status":        item.Status,
		"executor_type": item.ExecutorType,
		"executor_ref":  item.ExecutorRef,
		"task_id":       item.TaskID,
		"input":         item.Input,
		"output":        item.Output,
		"retryable":     isRetryableNodeStatus(item.Status),
		"error":         item.Error,
		"started_at":    item.StartedAt,
		"finished_at":   item.FinishedAt,
	}
	for outputKey, sourceKeys := range map[string][]string{
		"child_run_id":      {"child_run_id"},
		"child_workflow_id": {"child_workflow_id"},
		"child_run_reuse_reason": {
			"child_run_reuse_reason",
		},
		"workflow_call_key": {"workflow_call_key", "call_key"},
		"workflow_checkpoint": {
			"workflow_checkpoint",
			"checkpoint",
		},
		"workflow_phase": {"workflow_phase", "phase"},
		"workflow_agent_type": {
			"workflow_agent_type",
			"agent_type",
		},
	} {
		if value := firstWorkflowNodeString(item.Output, sourceKeys...); value != "" {
			output[outputKey] = value
			continue
		}
		if value := firstWorkflowNodeString(item.Input, sourceKeys...); value != "" {
			output[outputKey] = value
		}
	}
	if firstWorkflowNodeBool(item.Output, "child_run_reused") || firstWorkflowNodeBool(item.Input, "child_run_reused") {
		output["child_run_reused"] = true
	}
	return output
}

func workflowEventOutputs(items []protocol.WorkflowEvent) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		result = append(result, map[string]any{
			"event_id":       item.EventID,
			"event_sequence": item.EventSequence,
			"run_revision":   item.RunRevision,
			"event_type":     item.EventType,
			"node_id":        item.NodeID,
			"message":        item.Message,
			"payload":        item.Payload,
			"created_at":     item.CreatedAt,
		})
	}
	return result
}

func workflowRunStateOutput(run protocol.WorkflowRun) (map[string]any, bool) {
	if run.Execution != nil && run.Execution.Version > 0 && run.Execution.Script.StateCaptured {
		return cloneWorkflowStateMap(run.Execution.Script.State), true
	}
	if run.State != nil {
		return cloneWorkflowStateMap(run.State), true
	}
	var state map[string]any
	captured := false
	for _, event := range run.Events {
		rawState, exists := event.Payload["state"]
		if !exists {
			continue
		}
		payloadState, ok := workflowPayloadMap(rawState)
		if !ok {
			continue
		}
		state = cloneWorkflowStateMap(payloadState)
		captured = true
	}
	return state, captured
}

func cloneWorkflowStateMap(source map[string]any) map[string]any {
	if source == nil {
		return map[string]any{}
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		key = strings.TrimSpace(key)
		if key != "" {
			result[key] = value
		}
	}
	return result
}

func workflowPayloadMap(value any) (map[string]any, bool) {
	source, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	return source, true
}

func cloneWorkflowPayloadMap(source map[string]any) map[string]any {
	if len(source) == 0 {
		return nil
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		result[key] = value
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowArtifactOutputs(items []protocol.WorkflowArtifact) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		result = append(result, map[string]any{
			"artifact_id": item.ArtifactID,
			"node_id":     item.NodeID,
			"kind":        item.Kind,
			"title":       item.Title,
			"uri":         item.URI,
			"content":     item.Content,
			"created_at":  item.CreatedAt,
		})
	}
	return result
}

func retryableNodeRunOutputs(run protocol.WorkflowRun) []map[string]any {
	if run.Recovery != nil {
		return workflowNodeRunOutputsByIDs(run.NodeRuns, run.Recovery.RetryableNodeRunIDs)
	}
	result := []map[string]any{}
	for _, item := range latestWorkflowNodeRunAttempts(run.NodeRuns) {
		if isRetryableNodeStatus(item.Status) {
			result = append(result, workflowNodeRunOutput(item))
		}
	}
	return result
}

func workflowRecoveryOutput(run protocol.WorkflowRun) map[string]any {
	if run.Recovery == nil {
		return map[string]any{
			"state":                       string(run.Status),
			"next_action":                 "none",
			"can_resume":                  false,
			"can_retry":                   false,
			"can_redispatch_active":       false,
			"can_pause":                   false,
			"can_cancel":                  !isTerminalWorkflowRunStatus(run.Status),
			"active_node_runs":            []map[string]any{},
			"redispatch_active_node_runs": []map[string]any{},
			"retryable_node_runs":         []map[string]any{},
			"waiting_human_checkpoint":    map[string]any(nil),
			"suggested_actions":           []map[string]any{},
			"suggested_tools":             []map[string]any{},
		}
	}
	activeNodes := workflowNodeRunOutputsByIDs(run.NodeRuns, run.Recovery.ActiveNodeRunIDs)
	retryableNodes := workflowNodeRunOutputsByIDs(run.NodeRuns, run.Recovery.RetryableNodeRunIDs)
	redispatchActiveNodes := workflowNodeRunOutputsByIDs(run.NodeRuns, run.Recovery.RedispatchActiveNodeRunIDs)
	waitingHuman := cloneWorkflowPayloadMap(run.Recovery.WaitingHumanCheckpoint)
	suggestedActions := workflowRecoverySuggestedActionOutputs(run.Recovery.SuggestedActions)
	return map[string]any{
		"state":                       run.Recovery.State,
		"next_action":                 run.Recovery.NextAction,
		"can_resume":                  run.Recovery.CanResume,
		"can_retry":                   run.Recovery.CanRetry,
		"can_redispatch_active":       run.Recovery.CanRedispatchActive,
		"can_pause":                   run.Recovery.CanPause,
		"can_cancel":                  run.Recovery.CanCancel,
		"active_node_runs":            activeNodes,
		"redispatch_active_node_runs": redispatchActiveNodes,
		"retryable_node_runs":         retryableNodes,
		"waiting_human_checkpoint":    waitingHuman,
		"suggested_actions":           suggestedActions,
		"suggested_tools":             workflowRecoverySuggestedTools(run.Recovery.SuggestedActions),
	}
}

func workflowRecoverySuggestedTools(actions []protocol.WorkflowRunSuggestedAction) []map[string]any {
	result := []map[string]any{}
	for _, action := range actions {
		toolName := strings.TrimSpace(action.Tool)
		if toolName == "" {
			continue
		}
		item := map[string]any{"name": toolName}
		if len(action.Args) > 0 {
			item["args"] = action.Args
		}
		if len(action.ResponseSchema) > 0 {
			item["response_schema"] = cloneWorkflowPayloadMap(action.ResponseSchema)
		}
		if fields := workflowRecoverySuggestedResponseFieldOutputs(action.ResponseFields); len(fields) > 0 {
			item["response_fields"] = fields
		}
		if action.Action == "redispatch_active_nodes" {
			item["when"] = "Only use when the listed active node task or child workflow startup is known stale, disconnected, or lost."
		}
		result = append(result, item)
	}
	return result
}

func workflowRecoverySuggestedActionOutputs(actions []protocol.WorkflowRunSuggestedAction) []map[string]any {
	result := make([]map[string]any, 0, len(actions))
	for _, action := range actions {
		item := map[string]any{
			"action":   action.Action,
			"priority": action.Priority,
		}
		workflowRecoveryOutputSetString(item, "tool", action.Tool)
		workflowRecoveryOutputSetString(item, "kind", action.Kind)
		workflowRecoveryOutputSetString(item, "reason", action.Reason)
		if len(action.Args) > 0 {
			item["args"] = action.Args
		}
		workflowRecoveryOutputSetString(item, "node_run_id", action.NodeRunID)
		workflowRecoveryOutputSetString(item, "node_key", action.NodeKey)
		workflowRecoveryOutputSetString(item, "status", action.Status)
		workflowRecoveryOutputSetString(item, "checkpoint_key", action.CheckpointKey)
		workflowRecoveryOutputSetString(item, "checkpoint", action.Checkpoint)
		workflowRecoveryOutputSetString(item, "phase", action.Phase)
		if len(action.ResponseSchema) > 0 {
			item["response_schema"] = cloneWorkflowPayloadMap(action.ResponseSchema)
		}
		if fields := workflowRecoverySuggestedResponseFieldOutputs(action.ResponseFields); len(fields) > 0 {
			item["response_fields"] = fields
		}
		workflowRecoveryOutputSetString(item, "agent_type", action.AgentType)
		if len(action.ActiveNodeRunIDs) > 0 {
			item["active_node_run_ids"] = action.ActiveNodeRunIDs
		}
		if len(action.NodeRunIDs) > 0 {
			item["node_run_ids"] = action.NodeRunIDs
		}
		if contexts := workflowRecoverySuggestedNodeContextOutputs(action.NodeContexts); len(contexts) > 0 {
			item["node_contexts"] = contexts
		}
		result = append(result, item)
	}
	return result
}

func workflowRecoverySuggestedResponseFieldOutputs(fields []protocol.WorkflowRunSuggestedResponseField) []map[string]any {
	result := make([]map[string]any, 0, len(fields))
	for _, field := range fields {
		item := map[string]any{}
		workflowRecoveryOutputSetString(item, "key", field.Key)
		workflowRecoveryOutputSetString(item, "type", field.Type)
		if field.Required {
			item["required"] = true
		}
		workflowRecoveryOutputSetString(item, "title", field.Title)
		workflowRecoveryOutputSetString(item, "description", field.Description)
		if len(field.Enum) > 0 {
			item["enum"] = field.Enum
		}
		if len(item) > 0 {
			result = append(result, item)
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowRecoverySuggestedNodeContextOutputs(items []protocol.WorkflowRunSuggestedNodeContext) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, context := range items {
		item := map[string]any{}
		workflowRecoveryOutputSetString(item, "node_run_id", context.NodeRunID)
		workflowRecoveryOutputSetString(item, "node_key", context.NodeKey)
		workflowRecoveryOutputSetString(item, "status", context.Status)
		workflowRecoveryOutputSetString(item, "phase", context.Phase)
		workflowRecoveryOutputSetString(item, "agent_type", context.AgentType)
		if len(item) > 0 {
			result = append(result, item)
		}
	}
	return result
}

func workflowRecoveryOutputSetString(output map[string]any, key string, value string) {
	value = strings.TrimSpace(value)
	if value != "" {
		output[key] = value
	}
}

func workflowNodeRunOutputsByIDs(nodeRuns []protocol.WorkflowNodeRun, ids []string) []map[string]any {
	if len(ids) == 0 {
		return []map[string]any{}
	}
	byID := make(map[string]protocol.WorkflowNodeRun, len(nodeRuns))
	for _, nodeRun := range nodeRuns {
		nodeRunID := strings.TrimSpace(nodeRun.NodeRunID)
		if nodeRunID != "" {
			byID[nodeRunID] = nodeRun
		}
	}
	result := make([]map[string]any, 0, len(ids))
	for _, rawID := range ids {
		nodeRunID := strings.TrimSpace(rawID)
		if nodeRunID == "" {
			continue
		}
		if nodeRun, ok := byID[nodeRunID]; ok {
			result = append(result, workflowNodeRunOutput(nodeRun))
			continue
		}
		result = append(result, map[string]any{"node_run_id": nodeRunID})
	}
	return result
}

func activeNodeRunIDs(run protocol.WorkflowRun) []string {
	if run.Recovery != nil {
		return append([]string(nil), run.Recovery.ActiveNodeRunIDs...)
	}
	result := []map[string]any{}
	for _, item := range latestWorkflowNodeRunAttempts(run.NodeRuns) {
		if strings.TrimSpace(item.TaskID) == "" && !activeWorkflowChildNodeRun(item) {
			continue
		}
		switch item.Status {
		case protocol.WorkflowNodeRunStatusPending, protocol.WorkflowNodeRunStatusRunning:
			result = append(result, workflowNodeRunOutput(item))
		}
	}
	ids := make([]string, 0, len(result))
	for _, item := range result {
		if id := workflowStringValue(item["node_run_id"]); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

func activeWorkflowChildNodeRun(item protocol.WorkflowNodeRun) bool {
	return item.ExecutorType == protocol.WorkflowExecutorTypeWorkflow &&
		(firstWorkflowNodeString(item.Output, "child_run_id") != "" ||
			firstWorkflowNodeString(item.Input, "child_run_id") != "" ||
			firstWorkflowNodeString(item.Output, "child_workflow_id") != "" ||
			firstWorkflowNodeString(item.Input, "child_workflow_id") != "")
}

func firstWorkflowNodeString(source map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := workflowStringValue(source[key]); value != "" {
			return value
		}
	}
	return ""
}

func firstWorkflowNodeBool(source map[string]any, keys ...string) bool {
	for _, key := range keys {
		value, ok := source[key].(bool)
		if ok && value {
			return true
		}
	}
	return false
}

func latestWorkflowNodeRunAttempts(items []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	orderedKeys := make([]string, 0, len(items))
	latest := make(map[string]protocol.WorkflowNodeRun, len(items))
	for index, item := range items {
		key := workflowNodeRunAttemptKey(index, item)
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

func workflowNodeRunAttemptKey(index int, item protocol.WorkflowNodeRun) string {
	if key := strings.TrimSpace(item.NodeKey); key != "" {
		return "node_key:" + key
	}
	if key := strings.TrimSpace(item.NodeID); key != "" {
		return "node_id:" + key
	}
	if key := strings.TrimSpace(item.NodeRunID); key != "" {
		return "node_run_id:" + key
	}
	return fmt.Sprintf("index:%d", index)
}

func isRetryableNodeStatus(status protocol.WorkflowNodeRunStatus) bool {
	switch status {
	case protocol.WorkflowNodeRunStatusFailed,
		protocol.WorkflowNodeRunStatusCancelled,
		protocol.WorkflowNodeRunStatusSkipped:
		return true
	default:
		return false
	}
}

func isTerminalWorkflowRunStatus(status protocol.WorkflowRunStatus) bool {
	switch status {
	case protocol.WorkflowRunStatusSucceeded,
		protocol.WorkflowRunStatusFailed,
		protocol.WorkflowRunStatusCancelled:
		return true
	default:
		return false
	}
}

func latestRunPhaseValue(run protocol.WorkflowRun) string {
	if value := strings.TrimSpace(run.LatestPhase); value != "" {
		return value
	}
	for index := len(run.Events) - 1; index >= 0; index-- {
		payload := run.Events[index].Payload
		if value := workflowStringValue(payload["latest_phase"]); value != "" {
			return value
		}
		if value := workflowStringValue(payload["workflow_phase"]); value != "" {
			return value
		}
		if value := latestRunPhaseFromPhases(payload["phases"]); value != "" {
			return value
		}
		if value := latestRunPhaseFromCheckpoints(payload["checkpoints"]); value != "" {
			return value
		}
	}
	return ""
}

func latestRunPhaseFromPhases(value any) string {
	switch phases := value.(type) {
	case []any:
		for index := len(phases) - 1; index >= 0; index-- {
			if phase := strings.TrimSpace(stringValue(phases[index])); phase != "" {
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

func latestRunPhaseFromCheckpoints(value any) string {
	switch checkpoints := value.(type) {
	case []any:
		for index := len(checkpoints) - 1; index >= 0; index-- {
			checkpoint, ok := checkpoints[index].(map[string]any)
			if !ok {
				continue
			}
			if phase := checkpointPhaseName(checkpoint); phase != "" {
				return phase
			}
		}
	case []map[string]any:
		for index := len(checkpoints) - 1; index >= 0; index-- {
			if phase := checkpointPhaseName(checkpoints[index]); phase != "" {
				return phase
			}
		}
	}
	return ""
}

func checkpointPhaseName(checkpoint map[string]any) string {
	data, _ := checkpoint["data"].(map[string]any)
	if workflowStringValue(data["type"]) != "phase" {
		return ""
	}
	return strings.TrimSpace(stringValue(checkpoint["name"]))
}

func requireWorkflowScope(sctx contract.ServerContext) (string, string, string, error) {
	if strings.TrimSpace(sctx.SourceContextType) != "room" {
		return "", "", "", errors.New("nexus_workflow tools are only available inside Room runtime")
	}
	ownerUserID := strings.TrimSpace(sctx.OwnerUserID)
	if ownerUserID == "" {
		return "", "", "", errors.New("missing current Room owner")
	}
	roomID := strings.TrimSpace(sctx.RoomID)
	if roomID == "" {
		return "", "", "", errors.New("missing current Room id")
	}
	conversationID := strings.TrimSpace(sctx.ConversationID)
	if conversationID == "" {
		return "", "", "", errors.New("missing current Room conversation")
	}
	return ownerUserID, roomID, conversationID, nil
}

func scopedToolContext(ctx context.Context, sctx contract.ServerContext) context.Context {
	ownerUserID := strings.TrimSpace(sctx.OwnerUserID)
	if ownerUserID == "" {
		return ctx
	}
	return authctx.WithPrincipal(ctx, &authctx.Principal{
		UserID:     ownerUserID,
		Username:   ownerUserID,
		Role:       authctx.RoleOwner,
		AuthMethod: "workflow_mcp_runtime",
	})
}

func workflowNameArg(args map[string]any) string {
	name := strings.TrimSpace(firstStringArg(args, "name", "command_name", "workflow"))
	return strings.TrimLeft(name, "/")
}

func workflowIDArg(args map[string]any) string {
	return strings.TrimSpace(firstStringArg(args, "workflow_id"))
}

func firstStringArg(args map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(stringValue(args[key])); value != "" {
			return value
		}
	}
	return ""
}

func objectArg(args map[string]any, key string) map[string]any {
	if value, ok := args[key].(map[string]any); ok {
		return value
	}
	return nil
}

func workflowCreateScope(args map[string]any) string {
	switch strings.ToLower(strings.TrimSpace(stringValue(args["scope"]))) {
	case "user", "project", "room":
		return strings.ToLower(strings.TrimSpace(stringValue(args["scope"])))
	default:
		return "room"
	}
}

func workflowCreateMetadataArg(args map[string]any, sctx contract.ServerContext) map[string]any {
	metadata := cloneWorkflowPayloadMap(objectArg(args, "metadata"))
	if metadata == nil {
		metadata = map[string]any{}
	}
	metadata["created_from"] = "nexus_workflow.create_workflow"
	if label := strings.TrimSpace(sctx.SourceContextLabel); label != "" {
		metadata["source_context_label"] = label
	}
	if agentID := strings.TrimSpace(sctx.CurrentAgentID); agentID != "" {
		metadata["creator_agent_id"] = agentID
	}
	return metadata
}

func workflowCreateNodesArg(value any) []protocol.CreateWorkflowNodeRequest {
	values, ok := value.([]any)
	if !ok || len(values) == 0 {
		return nil
	}
	result := make([]protocol.CreateWorkflowNodeRequest, 0, len(values))
	for _, raw := range values {
		item, ok := workflowPayloadMap(raw)
		if !ok {
			continue
		}
		nodeKey := strings.TrimSpace(firstStringArg(item, "node_key", "key", "name"))
		title := strings.TrimSpace(firstStringArg(item, "title", "label", "node_key", "key", "name"))
		if nodeKey == "" || title == "" {
			continue
		}
		result = append(result, protocol.CreateWorkflowNodeRequest{
			NodeKey:      nodeKey,
			Title:        title,
			Description:  stringValue(item["description"]),
			ExecutorType: workflowCreateNodeExecutorType(item),
			ExecutorRef:  stringValue(item["executor_ref"]),
			DependsOn:    workflowStringSlice(item["depends_on"]),
			InputSchema:  objectArg(item, "input_schema"),
			OutputSchema: objectArg(item, "output_schema"),
			Position:     objectArg(item, "position"),
		})
	}
	return result
}

func workflowCreateNodeExecutorType(item map[string]any) protocol.WorkflowExecutorType {
	value := strings.ToLower(strings.TrimSpace(firstStringArg(item, "executor_type", "executor")))
	switch protocol.WorkflowExecutorType(value) {
	case protocol.WorkflowExecutorTypeAgent,
		protocol.WorkflowExecutorTypeWorkflow,
		protocol.WorkflowExecutorTypeHuman,
		protocol.WorkflowExecutorTypeTool,
		protocol.WorkflowExecutorTypeRoom:
		return protocol.WorkflowExecutorType(value)
	default:
		return protocol.WorkflowExecutorTypeAgent
	}
}

func workflowStringSlice(value any) []string {
	switch typed := value.(type) {
	case []any:
		result := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := strings.TrimSpace(stringValue(item)); text != "" {
				result = append(result, text)
			}
		}
		return result
	case []string:
		result := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := strings.TrimSpace(item); text != "" {
				result = append(result, text)
			}
		}
		return result
	case string:
		result := []string{}
		for _, part := range strings.FieldsFunc(typed, func(r rune) bool {
			return r == ',' || r == ';' || r == '\n' || r == '\r' || r == '\t'
		}) {
			if text := strings.TrimSpace(part); text != "" {
				result = append(result, text)
			}
		}
		return result
	default:
		return nil
	}
}

func workflowRunLimit(args map[string]any) int {
	limit := intArg(args, "limit")
	if limit <= 0 {
		return 10
	}
	if limit > 50 {
		return 50
	}
	return limit
}

func workflowRunGoalScope(args map[string]any, sctx contract.ServerContext) (string, protocol.WorkflowRunGoalScope) {
	if goalID := strings.TrimSpace(firstStringArg(args, "goal_id")); goalID != "" {
		return goalID, protocol.WorkflowRunGoalScopeGoal
	}
	currentGoalID := strings.TrimSpace(sctx.CurrentGoalID)
	goalScope := strings.ToLower(strings.TrimSpace(firstStringArg(args, "goal_scope", "scope")))
	switch goalScope {
	case "room", "conversation", "all":
		return "", protocol.WorkflowRunGoalScopeRoom
	case "unbound", "room_unbound":
		return "", protocol.WorkflowRunGoalScopeUnbound
	case "goal", "current_goal":
		if currentGoalID != "" {
			return currentGoalID, protocol.WorkflowRunGoalScopeCurrentGoal
		}
		return "", protocol.WorkflowRunGoalScopeRoom
	default:
		if currentGoalID != "" {
			return currentGoalID, protocol.WorkflowRunGoalScopeCurrentGoal
		}
		return "", protocol.WorkflowRunGoalScopeRoom
	}
}

func intArg(args map[string]any, key string) int {
	switch v := args[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	case string:
		var result int
		if _, err := fmt.Sscanf(strings.TrimSpace(v), "%d", &result); err == nil {
			return result
		}
	}
	return 0
}

func boolArg(args map[string]any, key string, fallback bool) bool {
	switch v := args[key].(type) {
	case nil:
		return fallback
	case bool:
		return v
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "1", "yes":
			return true
		case "false", "0", "no":
			return false
		default:
			return fallback
		}
	default:
		return fallback
	}
}

func stringValue(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case fmt.Stringer:
		return v.String()
	default:
		return fmt.Sprint(v)
	}
}

func workflowStringValue(value any) string {
	return strings.TrimLeft(stringValue(value), "/")
}

func jsonResult(payload any) sdktool.ToolResult {
	data, err := json.Marshal(payload)
	if err != nil {
		return errorResult(err)
	}
	content := map[string]any{}
	encoded, _ := json.Marshal(payload)
	_ = json.Unmarshal(encoded, &content)
	return sdktool.ToolResult{
		Content:           []map[string]any{{"type": "text", "text": string(data)}},
		StructuredContent: content,
	}
}

func errorResult(err error) sdktool.ToolResult {
	text := "workflow tool failed"
	if err != nil {
		text = err.Error()
	}
	return sdktool.ToolResult{
		Content: []map[string]any{{"type": "text", "text": text}},
		IsError: true,
	}
}

func objectSchema(properties map[string]any, required ...string) map[string]any {
	return map[string]any{
		"type":       "object",
		"properties": properties,
		"required":   required,
	}
}

func workflowRunControlSchema(properties map[string]any, required ...string) map[string]any {
	next := make(map[string]any, len(properties)+2)
	for key, value := range properties {
		next[key] = value
	}
	next["goal_scope"] = map[string]any{
		"type":        "string",
		"description": "Run scope. Defaults to current_goal when a Goal is active; use unbound for runs without a Goal and room only when intentionally inspecting or controlling runs across the whole Room conversation.",
		"enum":        []string{"current_goal", "goal", "unbound", "room"},
	}
	next["goal_id"] = map[string]any{
		"type":        "string",
		"description": "Optional explicit Goal id. Overrides goal_scope.",
	}
	return objectSchema(next, required...)
}

func startWorkflowSchema() map[string]any {
	return objectSchema(map[string]any{
		"workflow_id": map[string]any{
			"type":        "string",
			"description": "Workflow id returned by list_workflows. Prefer this when available.",
		},
		"name": map[string]any{
			"type":        "string",
			"description": "Workflow command name without the leading slash, for example deep-research. Required when workflow_id and script_path are not provided.",
		},
		"script_path": map[string]any{
			"type":        "string",
			"description": "Claude-compatible Workflow({scriptPath,args}) target. Must point to a synced Claude workflow file such as a .claude workflow or plugin workflow.",
		},
		"scriptPath": map[string]any{
			"type":        "string",
			"description": "Camel-case alias for script_path used by Claude workflow command docs.",
		},
		"args": map[string]any{
			"description": "Workflow arguments. Use a string for slash-command style input, or JSON object/array for structured scripts.",
			"anyOf": []map[string]any{
				{"type": "object"},
				{"type": "array"},
				{"type": "string"},
				{"type": "number"},
				{"type": "boolean"},
			},
		},
		"prompt": map[string]any{
			"type":        "string",
			"description": "Optional human-readable prompt mirrored into workflow input.",
		},
		"correlation_id": map[string]any{
			"type":        "string",
			"description": "Optional caller-provided id for UI/log correlation.",
		},
		"allow_duplicate": map[string]any{
			"type":        "boolean",
			"description": "Defaults to false. Set true only after inspecting matching active or recoverable runs returned by start_workflow_preflight_required and deciding a separate duplicate run is intentional.",
		},
		"resume_from_run_id": map[string]any{
			"type":        "string",
			"description": "Claude-compatible resumeFromRunId. When set, start_workflow resumes that existing run instead of creating a new run; if name or workflow_id is also set, the run must belong to that workflow.",
		},
		"resumeFromRunId": map[string]any{
			"type":        "string",
			"description": "Camel-case alias for resume_from_run_id used by Claude workflow command docs.",
		},
	})
}

func getWorkflowDefinitionSchema() map[string]any {
	return objectSchema(map[string]any{
		"workflow_id": map[string]any{
			"type":        "string",
			"description": "Workflow id returned by list_workflows.",
		},
		"name": map[string]any{
			"type":        "string",
			"description": "Workflow command name without the leading slash. Used when workflow_id is not provided.",
		},
		"include_script": map[string]any{
			"type":        "boolean",
			"description": "Include the workflow JS source. Defaults to true.",
		},
		"include_command_body": map[string]any{
			"type":        "boolean",
			"description": "Include raw Claude command markdown bodies for aliases. Defaults to false.",
		},
	})
}

func createWorkflowSchema() map[string]any {
	return objectSchema(map[string]any{
		"template_id": map[string]any{
			"type":        "string",
			"description": "Built-in template id from list_workflow_templates. When script is omitted, the service generates JS from this template.",
		},
		"name": map[string]any{
			"type":        "string",
			"description": "Stable workflow name. The service normalizes it into a slug.",
		},
		"title": map[string]any{
			"type":        "string",
			"description": "Human-readable title. Defaults from name when omitted.",
		},
		"description": map[string]any{
			"type":        "string",
			"description": "Short purpose statement for command discovery.",
		},
		"command_name": map[string]any{
			"type":        "string",
			"description": "Optional slash command name without leading slash. Defaults to the workflow name when command_enabled is true.",
		},
		"command_enabled": map[string]any{
			"type":        "boolean",
			"description": "Whether this definition should be exposed as a workflow slash command. Defaults to true.",
		},
		"scope": map[string]any{
			"type":        "string",
			"description": "Definition scope. Defaults to room for model-created workflows.",
			"enum":        []string{"room", "user", "project"},
		},
		"script": map[string]any{
			"type":        "string",
			"description": "Optional reusable JS workflow script. Omit to generate from template_id.",
		},
		"nodes": map[string]any{
			"type":        "array",
			"description": "Optional static DAG nodes shown in UI and used for stable node retry semantics.",
			"items": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"node_key":      stringSchema("Stable node key."),
					"title":         stringSchema("Node title."),
					"description":   stringSchema("Node description."),
					"executor_type": map[string]any{"type": "string", "enum": []string{"agent", "workflow", "human", "tool", "room"}},
					"executor_ref":  stringSchema("Optional executor reference, such as a target agent id/name or workflow id."),
					"depends_on":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"input_schema":  map[string]any{"type": "object"},
					"output_schema": map[string]any{"type": "object"},
					"position":      map[string]any{"type": "object"},
				},
			},
		},
		"metadata": map[string]any{
			"type":        "object",
			"description": "Optional JSON metadata stored with the workflow definition.",
		},
	}, "name")
}

func listWorkflowRunsSchema() map[string]any {
	return objectSchema(map[string]any{
		"goal_scope": map[string]any{
			"type":        "string",
			"description": "Run scope. Defaults to current_goal when a Goal is active; use unbound for runs without a Goal and room to list all runs in the current Room conversation.",
			"enum":        []string{"current_goal", "goal", "unbound", "room"},
		},
		"goal_id": map[string]any{
			"type":        "string",
			"description": "Optional explicit Goal id. Overrides goal_scope.",
		},
		"limit": map[string]any{
			"type":        "integer",
			"description": "Maximum runs to return. Defaults to 10, capped at 50.",
		},
	})
}

func stringSchema(description string) map[string]any {
	return map[string]any{
		"type":        "string",
		"description": description,
	}
}
