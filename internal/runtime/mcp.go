package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	agentclient "github.com/nexus-research-lab/nexus-agent-sdk-bridge/client"
	sdkmcp "github.com/nexus-research-lab/nexus-agent-sdk-bridge/mcp"
)

var managedRuntimeMCPServerNames = []string{
	"nexus_goal",
	"nexus_workflow",
}

var errManagedRuntimeMCPServerChanged = errors.New("runtime client restart required: managed mcp server changed")

var errManagedGoalMCPServerSetChanged = errManagedRuntimeMCPServerChanged

func shouldRestartForManagedGoalMCPServerSetChange(
	currentOptions agentclient.Options,
	nextOptions agentclient.Options,
) bool {
	return shouldRestartForManagedRuntimeMCPServerChange(context.Background(), currentOptions, nextOptions)
}

func resolvedMCPServersForManagedGoalCheck(options agentclient.Options) map[string]sdkmcp.ServerConfig {
	return resolvedMCPServersForManagedRuntimeCheck(options)
}

func shouldRestartForManagedRuntimeMCPServerChange(
	ctx context.Context,
	currentOptions agentclient.Options,
	nextOptions agentclient.Options,
) bool {
	currentServers := resolvedMCPServersForManagedRuntimeCheck(currentOptions)
	nextServers := resolvedMCPServersForManagedRuntimeCheck(nextOptions)
	for _, name := range managedRuntimeMCPServerNames {
		currentSignature := managedRuntimeMCPServerSignature(ctx, currentServers[name])
		nextSignature := managedRuntimeMCPServerSignature(ctx, nextServers[name])
		if currentSignature != nextSignature {
			return true
		}
	}
	return false
}

func managedRuntimeMCPServerSignature(ctx context.Context, config sdkmcp.ServerConfig) string {
	if config == nil {
		return "missing"
	}
	switch typed := config.(type) {
	case sdkmcp.SDKServerConfig:
		if typed.Instance == nil {
			return "sdk:nil"
		}
		if toolSignature, ok := managedRuntimeMCPToolSignature(ctx, typed.Instance); ok {
			return "sdk:tools:" + toolSignature
		}
		return fmt.Sprintf("sdk:%T", typed.Instance)
	default:
		return fmt.Sprintf("config:%T", config)
	}
}

func managedRuntimeMCPToolSignature(ctx context.Context, server sdkmcp.SDKMCPServer) (string, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	response, err := server.HandleMessage(ctx, map[string]any{
		"jsonrpc": "2.0",
		"id":      "nexus-runtime-mcp-signature",
		"method":  "tools/list",
	})
	if err != nil {
		return "", false
	}
	tools, ok := managedRuntimeMCPToolsFromListResponse(response)
	if !ok {
		return "", false
	}
	sort.SliceStable(tools, func(i, j int) bool {
		leftName := managedRuntimeMCPToolName(tools[i])
		rightName := managedRuntimeMCPToolName(tools[j])
		if leftName == rightName {
			return managedRuntimeMCPToolPayloadSignature(tools[i]) < managedRuntimeMCPToolPayloadSignature(tools[j])
		}
		return leftName < rightName
	})
	signatures := make([]string, 0, len(tools))
	for _, tool := range tools {
		signatures = append(signatures, managedRuntimeMCPToolPayloadSignature(tool))
	}
	return strings.Join(signatures, "\n"), true
}

func managedRuntimeMCPToolsFromListResponse(response map[string]any) ([]map[string]any, bool) {
	result, ok := response["result"].(map[string]any)
	if !ok {
		return nil, false
	}
	switch rawTools := result["tools"].(type) {
	case []map[string]any:
		tools := make([]map[string]any, 0, len(rawTools))
		for _, tool := range rawTools {
			if tool == nil {
				continue
			}
			tools = append(tools, tool)
		}
		return tools, true
	case []any:
		tools := make([]map[string]any, 0, len(rawTools))
		for _, rawTool := range rawTools {
			tool, ok := rawTool.(map[string]any)
			if !ok {
				return nil, false
			}
			if tool == nil {
				continue
			}
			tools = append(tools, tool)
		}
		return tools, true
	default:
		return nil, false
	}
}

func managedRuntimeMCPToolName(tool map[string]any) string {
	if tool == nil {
		return ""
	}
	name, _ := tool["name"].(string)
	if name != "" {
		return name
	}
	return fmt.Sprint(tool["name"])
}

func managedRuntimeMCPToolPayloadSignature(tool map[string]any) string {
	payload, err := json.Marshal(tool)
	if err != nil {
		return managedRuntimeMCPToolName(tool)
	}
	return string(payload)
}

func resolvedMCPServersForManagedRuntimeCheck(options agentclient.Options) map[string]sdkmcp.ServerConfig {
	if len(options.MCP.Servers) == 0 && len(options.MCP.SDKServers) == 0 {
		return nil
	}
	servers := make(map[string]sdkmcp.ServerConfig, len(options.MCP.Servers)+len(options.MCP.SDKServers))
	for name, config := range options.MCP.Servers {
		if strings.TrimSpace(name) == "" || config == nil {
			continue
		}
		servers[name] = config
	}
	for name, server := range options.MCP.SDKServers {
		if strings.TrimSpace(name) == "" || server == nil {
			continue
		}
		if _, exists := servers[name]; exists {
			continue
		}
		servers[name] = sdkmcp.SDKServerConfig{
			Name:     name,
			Instance: server,
		}
	}
	if len(servers) == 0 {
		return nil
	}
	return servers
}
