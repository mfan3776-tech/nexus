// INPUT: Room/Goal-scoped run id plus event_sequence cursor and page size.
// OUTPUT: Model-visible fixed-watermark audit page with ready recovery guidance on cursor gaps.
// POS: MCP projection of the canonical Workflow durable event cursor.
package tool

import (
	"context"
	"errors"
	"math"

	sdktool "github.com/nexus-research-lab/nexus/internal/mcp/sdktool"
	"github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func listWorkflowRunEvents(svc contract.Service, sctx contract.ServerContext) sdktool.Tool {
	return sdktool.Tool{
		Name: "list_workflow_run_events",
		Description: "Read a Workflow run's durable audit stream with a stable event_sequence cursor. " +
			"Use after_sequence from the previous page; cursor gaps explicitly require get_workflow_run so recovery follows the canonical execution snapshot instead of replaying incomplete events.",
		SearchHint: "workflow run events audit cursor event_sequence pagination durable recovery gap snapshot",
		AlwaysLoad: true,
		InputSchema: workflowRunControlSchema(map[string]any{
			"run_id": stringSchema("Workflow run id."),
			"after_sequence": map[string]any{
				"type":        "integer",
				"minimum":     0,
				"description": "Return events after this run-local event_sequence. Defaults to 0.",
			},
			"limit": map[string]any{
				"type":        "integer",
				"minimum":     1,
				"maximum":     500,
				"description": "Maximum events to return. Defaults to 100.",
			},
		}, "run_id"),
		Annotations: &sdktool.ToolAnnotations{
			ReadOnlyHint: true,
			ReadOnly:     true,
		},
		Handler: func(ctx context.Context, args map[string]any) (sdktool.ToolResult, error) {
			ownerUserID, _, _, err := requireWorkflowScope(sctx)
			if err != nil {
				return errorResult(err), nil
			}
			runID := stringValue(args["run_id"])
			if _, err := scopedWorkflowRun(ctx, svc, sctx, runID, args); err != nil {
				return errorResult(err), nil
			}
			afterSequence, err := workflowEventInt64Arg(args, "after_sequence")
			if err != nil {
				return errorResult(err), nil
			}
			limit, err := workflowEventLimitArg(args)
			if err != nil {
				return errorResult(err), nil
			}
			page, err := svc.ListRunEvents(
				scopedToolContext(ctx, sctx),
				ownerUserID,
				runID,
				afterSequence,
				limit,
			)
			if err != nil {
				return errorResult(err), nil
			}
			output := map[string]any{
				"domain": "workflow",
				"action": "list_workflow_run_events",
				"page":   page,
			}
			if suggestion := workflowEventPageSuggestedTool(page, args, sctx); suggestion != nil {
				output["suggested_next_tool"] = suggestion
			}
			return jsonResult(output), nil
		},
	}
}

func workflowEventInt64Arg(args map[string]any, key string) (int64, error) {
	value, exists := args[key]
	if !exists || value == nil {
		return 0, nil
	}
	var parsed int64
	switch typed := value.(type) {
	case int:
		parsed = int64(typed)
	case int64:
		parsed = typed
	case float64:
		if math.Trunc(typed) != typed || typed >= float64(uint64(1)<<63) {
			return 0, errors.New(key + " must be a non-negative integer")
		}
		parsed = int64(typed)
	default:
		return 0, errors.New(key + " must be a non-negative integer")
	}
	if parsed < 0 {
		return 0, errors.New(key + " must be a non-negative integer")
	}
	return parsed, nil
}

func workflowEventLimitArg(args map[string]any) (int, error) {
	if _, exists := args["limit"]; !exists {
		return 0, nil
	}
	value, err := workflowEventInt64Arg(args, "limit")
	if err != nil || value < 1 || value > maxWorkflowEventToolLimit {
		return 0, errors.New("limit must be an integer between 1 and 500")
	}
	return int(value), nil
}

const maxWorkflowEventToolLimit int64 = 500

func workflowEventPageSuggestedTool(
	page protocol.WorkflowEventPage,
	args map[string]any,
	sctx contract.ServerContext,
) map[string]any {
	scopeArgs := map[string]any{"run_id": page.RunID}
	goalID, goalScope := workflowRunGoalScope(args, sctx)
	switch goalScope {
	case protocol.WorkflowRunGoalScopeCurrentGoal, protocol.WorkflowRunGoalScopeGoal:
		if goalID != "" {
			scopeArgs["goal_id"] = goalID
		}
	case protocol.WorkflowRunGoalScopeUnbound:
		scopeArgs["goal_scope"] = string(protocol.WorkflowRunGoalScopeUnbound)
	default:
		scopeArgs["goal_scope"] = string(protocol.WorkflowRunGoalScopeRoom)
	}
	if page.CursorState != protocol.WorkflowEventCursorStateOK {
		return map[string]any{
			"name":   "get_workflow_run",
			"args":   scopeArgs,
			"reason": "Refresh the canonical run snapshot before resetting an invalid or incomplete audit cursor.",
		}
	}
	if !page.HasMore {
		return nil
	}
	scopeArgs["after_sequence"] = page.NextAfterSequence
	if limit, exists := args["limit"]; exists {
		scopeArgs["limit"] = limit
	}
	return map[string]any{
		"name":   "list_workflow_run_events",
		"args":   scopeArgs,
		"reason": "Continue from next_after_sequence within the durable run event stream.",
	}
}
