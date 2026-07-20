package server

import (
	"context"
	"testing"

	sdkmcp "github.com/nexus-research-lab/nexus-agent-sdk-bridge/mcp"

	workflowmcpcontract "github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
)

type stubWorkflowMCPAppService struct{}

func (stubWorkflowMCPAppService) ListCommands(context.Context, string, string) (protocol.WorkflowCommandList, error) {
	return protocol.WorkflowCommandList{}, nil
}

func (stubWorkflowMCPAppService) GetDefinition(context.Context, string, string) (*protocol.WorkflowDefinition, error) {
	return &protocol.WorkflowDefinition{}, nil
}

func (stubWorkflowMCPAppService) ListRoomRuns(context.Context, string, string, string, string, int) (protocol.WorkflowRunList, error) {
	return protocol.WorkflowRunList{}, nil
}

func (stubWorkflowMCPAppService) GetRun(context.Context, string, string) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) CreateRun(context.Context, string, protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) CreateRunFromCommand(context.Context, string, protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) PauseRun(context.Context, string, protocol.PauseWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) CancelRun(context.Context, string, protocol.CancelWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) ResumeRun(context.Context, string, protocol.ResumeWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) RetryNodeRun(context.Context, string, string, protocol.RetryWorkflowNodeRunRequest) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

type stubWorkflowGoalProvider struct {
	goal *protocol.Goal
}

func (s stubWorkflowGoalProvider) CurrentOptional(context.Context, string) (*protocol.Goal, error) {
	return s.goal, nil
}

func TestWorkflowMCPBuilderOnlyAddsServerForRoomRuntime(t *testing.T) {
	builder := newWorkflowMCPBuilder(stubWorkflowMCPAppService{}, nil, nil)

	servers := builder("agent-1", protocol.BuildRoomSharedSessionKey("conversation-1"), "round-1", "room", "room-1", "Workflow Room")
	if _, ok := servers["nexus_workflow"].(sdkmcp.SDKServerConfig); !ok {
		t.Fatalf("Room runtime 应注入 nexus_workflow SDK server: %+v", servers)
	}

	if dmServers := builder("agent-1", "agent:agent-1:ws:dm:session-1", "round-1", "agent", "agent-1", "Agent"); len(dmServers) != 0 {
		t.Fatalf("非 Room runtime 不应注入 nexus_workflow: %+v", dmServers)
	}
}

func TestWorkflowMCPBuilderBindsActiveGoalBudget(t *testing.T) {
	total := int64(1000)
	sctx := &workflowmcpcontract.ServerContext{
		OwnerUserID:       "user-1",
		CurrentSessionKey: protocol.BuildRoomSharedSessionKey("conversation-1"),
	}
	bindCurrentGoal(sctx, stubWorkflowGoalProvider{goal: &protocol.Goal{
		ID:          "goal-1",
		Status:      protocol.GoalStatusActive,
		TokenBudget: &total,
		Usage: protocol.GoalUsage{
			InputTokens:          400,
			CacheReadInputTokens: 100,
			OutputTokens:         50,
		},
	}})

	if sctx.CurrentGoalID != "goal-1" {
		t.Fatalf("goal id 未绑定: %+v", sctx)
	}
	if sctx.GoalBudget["total"] != 1000 || sctx.GoalBudget["used"] != 350 || sctx.GoalBudget["remaining"] != 650 {
		t.Fatalf("goal budget 不正确: %+v", sctx.GoalBudget)
	}
}
