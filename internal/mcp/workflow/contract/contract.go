// Package contract 定义 nexus_workflow MCP 子包之间共享的契约。
package contract

import (
	"context"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// ServerName 是 Workflow 内建 MCP server 的注册名。
const ServerName = "nexus_workflow"

// ServerContext 承载当前 Room runtime 的 workflow 启动上下文。
type ServerContext struct {
	OwnerUserID        string
	CurrentAgentID     string
	CurrentSessionKey  string
	RoomID             string
	ConversationID     string
	SourceContextType  string
	SourceContextLabel string
	CurrentGoalID      string
	CurrentGoalTaskID  string
	GoalBudget         map[string]int64
}

// Service 是 nexus_workflow MCP server 依赖的 workflow 服务子集。
type Service interface {
	ListTemplates() protocol.WorkflowTemplateList
	ListCommands(ctx context.Context, ownerUserID string, roomID string) (protocol.WorkflowCommandList, error)
	RecommendWorkflows(ctx context.Context, request protocol.RecommendWorkflowRequest) (protocol.WorkflowRecommendationList, error)
	GetDefinition(ctx context.Context, ownerUserID string, workflowID string) (*protocol.WorkflowDefinition, error)
	ResolveDefinitionFromScriptPath(ctx context.Context, ownerUserID string, scriptPath string) (*protocol.WorkflowDefinition, error)
	CreateDefinition(ctx context.Context, request protocol.CreateWorkflowDefinitionRequest) (*protocol.WorkflowDefinition, error)
	ListRoomRuns(ctx context.Context, ownerUserID string, roomID string, conversationID string, goalID string, limit int) (protocol.WorkflowRunList, error)
	ListScopedRoomRuns(ctx context.Context, ownerUserID string, roomID string, conversationID string, goalID string, goalScope protocol.WorkflowRunGoalScope, limit int) (protocol.WorkflowRunList, error)
	GetRun(ctx context.Context, ownerUserID string, runID string) (*protocol.WorkflowRun, error)
	ListRunEvents(ctx context.Context, ownerUserID string, runID string, afterSequence int64, limit int) (protocol.WorkflowEventPage, error)
	CreateRun(ctx context.Context, workflowID string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error)
	CreateRunFromCommand(ctx context.Context, commandName string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error)
	PauseRun(ctx context.Context, runID string, request protocol.PauseWorkflowRunRequest) (*protocol.WorkflowRun, error)
	CancelRun(ctx context.Context, runID string, request protocol.CancelWorkflowRunRequest) (*protocol.WorkflowRun, error)
	ResumeRun(ctx context.Context, runID string, request protocol.ResumeWorkflowRunRequest) (*protocol.WorkflowRun, error)
	RetryNodeRun(ctx context.Context, runID string, nodeRunID string, request protocol.RetryWorkflowNodeRunRequest) (*protocol.WorkflowRun, error)
}
