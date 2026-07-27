// Package tool 定义 nexus_workflow MCP 暴露的 Workflow 工具。
package tool

import (
	sdktool "github.com/nexus-research-lab/nexus/internal/mcp/sdktool"

	"github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
)

// BuildAll 汇集 Room runtime 可见的 Workflow 工具。
func BuildAll(svc contract.Service, sctx contract.ServerContext) []sdktool.Tool {
	return []sdktool.Tool{
		listWorkflowTemplates(svc, sctx),
		listWorkflows(svc, sctx),
		recommendWorkflows(svc, sctx),
		getWorkflowDefinition(svc, sctx),
		createWorkflow(svc, sctx),
		startWorkflow(svc, sctx),
		listWorkflowRuns(svc, sctx),
		getWorkflowRun(svc, sctx),
		listWorkflowRunEvents(svc, sctx),
		pauseWorkflow(svc, sctx),
		cancelWorkflow(svc, sctx),
		resumeWorkflow(svc, sctx),
		retryWorkflowNode(svc, sctx),
	}
}
