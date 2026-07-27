package server

import (
	"context"
	"sync/atomic"
	"testing"

	sdkmcp "github.com/nexus-research-lab/nexus-agent-sdk-bridge/mcp"

	sdktool "github.com/nexus-research-lab/nexus/internal/mcp/sdktool"
	workflowmcpcontract "github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
)

type stubWorkflowMCPAppService struct{}

func (stubWorkflowMCPAppService) ListTemplates() protocol.WorkflowTemplateList {
	return protocol.WorkflowTemplateList{}
}

func (stubWorkflowMCPAppService) ListCommands(context.Context, string, string) (protocol.WorkflowCommandList, error) {
	return protocol.WorkflowCommandList{}, nil
}

func (stubWorkflowMCPAppService) RecommendWorkflows(_ context.Context, request protocol.RecommendWorkflowRequest) (protocol.WorkflowRecommendationList, error) {
	return workflowsvc.RecommendWorkflowCommands(nil, nil, "", request), nil
}

func (stubWorkflowMCPAppService) GetDefinition(context.Context, string, string) (*protocol.WorkflowDefinition, error) {
	return &protocol.WorkflowDefinition{}, nil
}

func (stubWorkflowMCPAppService) ResolveDefinitionFromScriptPath(context.Context, string, string) (*protocol.WorkflowDefinition, error) {
	return &protocol.WorkflowDefinition{}, nil
}

func (stubWorkflowMCPAppService) CreateDefinition(context.Context, protocol.CreateWorkflowDefinitionRequest) (*protocol.WorkflowDefinition, error) {
	return &protocol.WorkflowDefinition{}, nil
}

func (stubWorkflowMCPAppService) ListRoomRuns(context.Context, string, string, string, string, int) (protocol.WorkflowRunList, error) {
	return protocol.WorkflowRunList{}, nil
}

func (stubWorkflowMCPAppService) ListScopedRoomRuns(context.Context, string, string, string, string, protocol.WorkflowRunGoalScope, int) (protocol.WorkflowRunList, error) {
	return protocol.WorkflowRunList{}, nil
}

func (stubWorkflowMCPAppService) GetRun(context.Context, string, string) (*protocol.WorkflowRun, error) {
	return &protocol.WorkflowRun{}, nil
}

func (stubWorkflowMCPAppService) ListRunEvents(context.Context, string, string, int64, int) (protocol.WorkflowEventPage, error) {
	return protocol.WorkflowEventPage{}, nil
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

func TestWorkflowToolRunnerCallsInProcessSDKServer(t *testing.T) {
	var captured struct {
		agentID            string
		sessionKey         string
		roundID            string
		sourceContextType  string
		sourceContextID    string
		sourceContextLabel string
		args               map[string]any
	}
	builder := func(
		agentID string,
		sessionKey string,
		roundID string,
		sourceContextType string,
		sourceContextID string,
		sourceContextLabel string,
		_ *atomic.Int64,
	) map[string]sdkmcp.ServerConfig {
		captured.agentID = agentID
		captured.sessionKey = sessionKey
		captured.roundID = roundID
		captured.sourceContextType = sourceContextType
		captured.sourceContextID = sourceContextID
		captured.sourceContextLabel = sourceContextLabel
		return map[string]sdkmcp.ServerConfig{
			"nexus_fake": sdkmcp.SDKServerConfig{
				Name: "nexus_fake",
				Instance: sdktool.NewSimpleSDKMCPServer("nexus_fake", "1.0.0", []sdktool.Tool{
					{
						Name:        "echo",
						Description: "Echo test input",
						InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
						Handler: func(_ context.Context, args map[string]any) (sdktool.ToolResult, error) {
							captured.args = args
							return sdktool.ToolResult{
								Content: []map[string]any{
									{"type": "text", "text": "echoed"},
								},
								StructuredContent: map[string]any{
									"message": "echo " + workflowToolString(args["text"]),
								},
							}, nil
						},
					},
				}),
			},
		}
	}
	runner := newWorkflowToolRunner(builder)
	response, err := runner(context.Background(), workflowsvc.ToolRequest{
		CurrentAgentID:     "agent-1",
		SessionKey:         protocol.BuildRoomSharedSessionKey("conversation-1"),
		RoomID:             "room-1",
		ConversationID:     "conversation-1",
		SourceContextType:  "room",
		SourceContextID:    "room-1",
		SourceContextLabel: "Workflow Room",
		NodeRunID:          "node-run-1",
		Name:               "echo",
		Arguments:          map[string]any{"text": "hello"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Server != "nexus_fake" ||
		response.Name != "echo" ||
		workflowToolString(response.StructuredContent["message"]) != "echo hello" ||
		len(response.Content) != 1 ||
		workflowToolString(response.Content[0]["text"]) != "echoed" {
		t.Fatalf("tool response = %+v", response)
	}
	if captured.agentID != "agent-1" ||
		captured.sessionKey != protocol.BuildRoomSharedSessionKey("conversation-1") ||
		captured.roundID != "node-run-1" ||
		captured.sourceContextType != "room" ||
		captured.sourceContextID != "room-1" ||
		captured.sourceContextLabel != "Workflow Room" ||
		workflowToolString(captured.args["text"]) != "hello" {
		t.Fatalf("captured builder/tool args = %+v", captured)
	}
}
