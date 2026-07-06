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

func startWorkflow(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name: "start_workflow",
		Description: "Start a reusable Nexus workflow from this Room. This is the model-visible equivalent of Claude Code " +
			"Workflow({name,args}); use it for reusable multi-step work, subagent dispatch, checkpointed long-running execution, or scripted Room/Goal orchestration.",
		SearchHint:  "Workflow({name,args}) start workflow dynamic workflows slash command subagent checkpoint room goal",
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
			commandName := workflowNameArg(args)
			if commandName == "" {
				return errorResult(errors.New("missing workflow name")), nil
			}
			run, err := svc.CreateRunFromCommand(scopedToolContext(ctx, sctx), commandName, protocol.CreateWorkflowRunRequest{
				OwnerUserID:    ownerUserID,
				RoomID:         roomID,
				ConversationID: conversationID,
				SessionKey:     strings.TrimSpace(sctx.CurrentSessionKey),
				GoalID:         strings.TrimSpace(sctx.CurrentGoalID),
				GoalTaskID:     strings.TrimSpace(sctx.CurrentGoalTaskID),
				Input:          workflowRunInput(commandName, args, sctx),
			})
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(map[string]any{
				"domain": "workflow",
				"action": "start_workflow",
				"run":    workflowRunOutput(run),
			}), nil
		},
	}
}

func workflowRunInput(commandName string, args map[string]any, sctx contract.ServerContext) map[string]any {
	input := map[string]any{
		"trigger":      "workflow_tool",
		"command_name": commandName,
		"raw":          workflowRawCall(commandName, args),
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
	if len(sctx.GoalBudget) > 0 {
		input["goal_budget"] = sctx.GoalBudget
	}
	return input
}

func workflowRawCall(commandName string, args map[string]any) string {
	payload, _ := json.Marshal(map[string]any{
		"name": commandName,
		"args": args["args"],
	})
	return "Workflow(" + string(payload) + ")"
}

func workflowCommandOutputs(items []protocol.WorkflowCommand) []map[string]any {
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if item.Source != "workflow" || !item.Enabled {
			continue
		}
		result = append(result, map[string]any{
			"name":        item.CommandName,
			"title":       item.Title,
			"description": item.Description,
			"workflow_id": item.WorkflowID,
		})
	}
	return result
}

func workflowRunOutput(run *protocol.WorkflowRun) map[string]any {
	if run == nil {
		return map[string]any{}
	}
	return map[string]any{
		"run_id":          run.RunID,
		"workflow_id":     run.WorkflowID,
		"status":          run.Status,
		"room_id":         run.RoomID,
		"conversation_id": run.ConversationID,
		"session_key":     run.SessionKey,
		"goal_id":         run.GoalID,
		"goal_task_id":    run.GoalTaskID,
		"created_at":      run.CreatedAt,
		"updated_at":      run.UpdatedAt,
	}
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

func firstStringArg(args map[string]any, keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(stringValue(args[key])); value != "" {
			return value
		}
	}
	return ""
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

func startWorkflowSchema() map[string]any {
	return objectSchema(map[string]any{
		"name": map[string]any{
			"type":        "string",
			"description": "Workflow command name without the leading slash, for example deep-research.",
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
	}, "name")
}
