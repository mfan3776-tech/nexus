package runtime

import (
	"errors"
	"strings"

	agentclient "github.com/nexus-research-lab/nexus-agent-sdk-bridge/client"
	sdkmcp "github.com/nexus-research-lab/nexus-agent-sdk-bridge/mcp"
)

var managedRuntimeMCPServerNames = []string{
	"nexus_goal",
	"nexus_workflow",
}

var errManagedRuntimeMCPServerSetChanged = errors.New("runtime client restart required: managed mcp server set changed")

func shouldRestartForManagedRuntimeMCPServerSetChange(
	currentOptions agentclient.Options,
	nextOptions agentclient.Options,
) bool {
	for _, name := range managedRuntimeMCPServerNames {
		if hasMCPServer(currentOptions, name) != hasMCPServer(nextOptions, name) {
			return true
		}
	}
	return false
}

func hasMCPServer(options agentclient.Options, name string) bool {
	if strings.TrimSpace(name) == "" {
		return false
	}
	servers := resolvedMCPServersForManagedRuntimeCheck(options)
	_, ok := servers[name]
	return ok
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
