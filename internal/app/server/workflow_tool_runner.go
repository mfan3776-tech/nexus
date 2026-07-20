package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	sdkmcp "github.com/nexus-research-lab/nexus-agent-sdk-bridge/mcp"

	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
)

func newWorkflowToolRunner(
	builder func(string, string, string, string, string, string, *atomic.Int64) map[string]sdkmcp.ServerConfig,
) workflowsvc.ToolRunner {
	return func(ctx context.Context, request workflowsvc.ToolRequest) (workflowsvc.ToolResponse, error) {
		if builder == nil {
			return workflowsvc.ToolResponse{}, errors.New("workflow MCP server builder is not configured")
		}
		agentID := strings.TrimSpace(request.CurrentAgentID)
		if agentID == "" {
			return workflowsvc.ToolResponse{}, errors.New("workflow tool call requires agent_id in run input")
		}
		toolName := strings.TrimSpace(request.Name)
		if toolName == "" {
			return workflowsvc.ToolResponse{}, errors.New("workflow tool call requires tool name")
		}
		sourceContextType := workflowToolSourceContextType(request)
		sourceContextID := workflowToolSourceContextID(request, sourceContextType)
		servers := builder(
			agentID,
			strings.TrimSpace(request.SessionKey),
			strings.TrimSpace(request.NodeRunID),
			sourceContextType,
			sourceContextID,
			strings.TrimSpace(request.SourceContextLabel),
			nil,
		)
		serverName, config, err := workflowToolServerConfig(ctx, servers, strings.TrimSpace(request.Server), toolName)
		if err != nil {
			return workflowsvc.ToolResponse{}, err
		}
		sdkConfig, ok := config.(sdkmcp.SDKServerConfig)
		if !ok || sdkConfig.Instance == nil {
			return workflowsvc.ToolResponse{}, fmt.Errorf("workflow tool server %q is not an in-process SDK MCP server", serverName)
		}
		response, err := sdkConfig.Instance.HandleMessage(ctx, map[string]any{
			"jsonrpc": "2.0",
			"id":      "workflow-tool-" + strings.TrimSpace(request.NodeRunID),
			"method":  "tools/call",
			"params": map[string]any{
				"name":      toolName,
				"arguments": request.Arguments,
			},
		})
		if err != nil {
			return workflowsvc.ToolResponse{}, err
		}
		if rpcErr := workflowToolJSONRPCError(response); rpcErr != "" {
			return workflowsvc.ToolResponse{}, errors.New(rpcErr)
		}
		result, _ := workflowToolMap(response["result"])
		return workflowsvc.ToolResponse{
			Server:            serverName,
			Name:              toolName,
			Content:           workflowToolContentMaps(result["content"]),
			StructuredContent: workflowToolStructuredMap(result["structuredContent"]),
			Meta:              workflowToolStructuredMap(result["_meta"]),
			IsError:           workflowToolBool(result["isError"]),
		}, nil
	}
}

func workflowToolSourceContextType(request workflowsvc.ToolRequest) string {
	if value := strings.TrimSpace(request.SourceContextType); value != "" {
		return value
	}
	return "room"
}

func workflowToolSourceContextID(request workflowsvc.ToolRequest, sourceContextType string) string {
	if value := strings.TrimSpace(request.SourceContextID); value != "" {
		return value
	}
	if sourceContextType == "room" {
		return strings.TrimSpace(request.RoomID)
	}
	return strings.TrimSpace(request.ConversationID)
}

func workflowToolServerConfig(
	ctx context.Context,
	servers map[string]sdkmcp.ServerConfig,
	serverName string,
	toolName string,
) (string, sdkmcp.ServerConfig, error) {
	if len(servers) == 0 {
		return "", nil, errors.New("no MCP servers are available for workflow tool call")
	}
	if serverName != "" {
		config, ok := servers[serverName]
		if !ok {
			return "", nil, fmt.Errorf("workflow tool server %q is not available", serverName)
		}
		return serverName, config, nil
	}
	matchedName := ""
	var matchedConfig sdkmcp.ServerConfig
	for name, config := range servers {
		if !workflowSDKServerHasTool(ctx, config, toolName) {
			continue
		}
		if matchedName != "" {
			return "", nil, fmt.Errorf("workflow tool name %q is ambiguous; specify server", toolName)
		}
		matchedName = name
		matchedConfig = config
	}
	if matchedName == "" {
		return "", nil, fmt.Errorf("workflow tool %q is not available from an in-process SDK MCP server", toolName)
	}
	return matchedName, matchedConfig, nil
}

func workflowSDKServerHasTool(ctx context.Context, config sdkmcp.ServerConfig, toolName string) bool {
	sdkConfig, ok := config.(sdkmcp.SDKServerConfig)
	if !ok || sdkConfig.Instance == nil {
		return false
	}
	response, err := sdkConfig.Instance.HandleMessage(ctx, map[string]any{
		"jsonrpc": "2.0",
		"id":      "workflow-tool-list-" + toolName,
		"method":  "tools/list",
	})
	if err != nil || workflowToolJSONRPCError(response) != "" {
		return false
	}
	result, _ := workflowToolMap(response["result"])
	for _, item := range workflowToolAnySlice(result["tools"]) {
		tool, _ := workflowToolMap(item)
		if strings.TrimSpace(workflowToolString(tool["name"])) == toolName {
			return true
		}
	}
	return false
}

func workflowToolJSONRPCError(response map[string]any) string {
	if len(response) == 0 {
		return ""
	}
	rpcError, ok := workflowToolMap(response["error"])
	if !ok || len(rpcError) == 0 {
		return ""
	}
	if message := strings.TrimSpace(workflowToolString(rpcError["message"])); message != "" {
		return message
	}
	return "workflow MCP tool call failed"
}

func workflowToolMap(value any) (map[string]any, bool) {
	switch typed := value.(type) {
	case map[string]any:
		return typed, true
	case map[string]string:
		result := make(map[string]any, len(typed))
		for key, item := range typed {
			result[key] = item
		}
		return result, true
	default:
		return nil, false
	}
}

func workflowToolStructuredMap(value any) map[string]any {
	source, ok := workflowToolMap(value)
	if !ok || len(source) == 0 {
		return nil
	}
	result := make(map[string]any, len(source))
	for key, item := range source {
		key = strings.TrimSpace(key)
		if key != "" {
			result[key] = item
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowToolContentMaps(value any) []map[string]any {
	items := workflowToolAnySlice(value)
	if len(items) == 0 {
		return nil
	}
	result := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if mapped, ok := workflowToolMap(item); ok && len(mapped) > 0 {
			result = append(result, workflowToolStructuredMap(mapped))
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowToolAnySlice(value any) []any {
	switch typed := value.(type) {
	case []any:
		return typed
	case []map[string]any:
		result := make([]any, 0, len(typed))
		for _, item := range typed {
			result = append(result, item)
		}
		return result
	default:
		return nil
	}
}

func workflowToolString(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return typed
	default:
		return fmt.Sprint(value)
	}
}

func workflowToolBool(value any) bool {
	typed, ok := value.(bool)
	return ok && typed
}
