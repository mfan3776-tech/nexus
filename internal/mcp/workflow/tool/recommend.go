package tool

import (
	"context"
	"errors"
	"strings"

	sdktool "github.com/nexus-research-lab/nexus/internal/mcp/sdktool"
	"github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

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
			payload, err := svc.RecommendWorkflows(scopedToolContext(ctx, sctx), protocol.RecommendWorkflowRequest{
				OwnerUserID:    ownerUserID,
				RoomID:         roomID,
				ConversationID: conversationID,
				SessionKey:     strings.TrimSpace(sctx.CurrentSessionKey),
				GoalID:         strings.TrimSpace(sctx.CurrentGoalID),
				Task:           task,
				Capabilities:   workflowStringSlice(args["capabilities"]),
				Limit:          intArg(args, "limit"),
			})
			if err != nil {
				return errorResult(err), nil
			}
			return jsonResult(payload), nil
		},
	}
}
