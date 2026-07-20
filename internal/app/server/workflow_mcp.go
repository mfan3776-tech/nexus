package server

import (
	"context"
	"strings"

	sdkmcp "github.com/nexus-research-lab/nexus-agent-sdk-bridge/mcp"

	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	workflowmcp "github.com/nexus-research-lab/nexus/internal/mcp/workflow"
	workflowmcpcontract "github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	"github.com/nexus-research-lab/nexus/internal/service/agent"
)

type workflowMCPGoalProvider interface {
	CurrentOptional(context.Context, string) (*protocol.Goal, error)
}

func newWorkflowMCPBuilder(
	svc workflowmcpcontract.Service,
	goals workflowMCPGoalProvider,
	agents *agent.Service,
) func(string, string, string, string, string, string) map[string]sdkmcp.ServerConfig {
	return func(
		agentID string,
		sessionKey string,
		_ string,
		sourceContextType string,
		sourceContextID string,
		sourceContextLabel string,
	) map[string]sdkmcp.ServerConfig {
		if svc == nil || strings.TrimSpace(sourceContextType) != "room" {
			return nil
		}
		sessionKey = resolveGoalMCPSessionKey(sessionKey, sourceContextType)
		parsed := protocol.ParseSessionKey(sessionKey)
		if parsed.Kind != protocol.SessionKeyKindRoom || strings.TrimSpace(parsed.ConversationID) == "" {
			return nil
		}
		sctx := workflowmcpcontract.ServerContext{
			CurrentAgentID:     strings.TrimSpace(agentID),
			CurrentSessionKey:  strings.TrimSpace(sessionKey),
			RoomID:             strings.TrimSpace(sourceContextID),
			ConversationID:     strings.TrimSpace(parsed.ConversationID),
			SourceContextType:  strings.TrimSpace(sourceContextType),
			SourceContextLabel: strings.TrimSpace(sourceContextLabel),
		}
		if agents != nil && strings.TrimSpace(agentID) != "" {
			if record, err := agents.GetAgent(context.Background(), agentID); err == nil && record != nil {
				sctx.OwnerUserID = strings.TrimSpace(record.OwnerUserID)
			}
		}
		bindCurrentGoal(&sctx, goals)
		return map[string]sdkmcp.ServerConfig{
			workflowmcpcontract.ServerName: sdkmcp.SDKServerConfig{
				Name:     workflowmcpcontract.ServerName,
				Instance: workflowmcp.NewServer(svc, sctx),
			},
		}
	}
}

func bindCurrentGoal(sctx *workflowmcpcontract.ServerContext, goals workflowMCPGoalProvider) {
	if sctx == nil || goals == nil || strings.TrimSpace(sctx.CurrentSessionKey) == "" {
		return
	}
	ctx := context.Background()
	if sctx.OwnerUserID != "" {
		ctx = authctx.WithPrincipal(ctx, &authctx.Principal{UserID: sctx.OwnerUserID})
	}
	item, err := goals.CurrentOptional(ctx, sctx.CurrentSessionKey)
	if err != nil || item == nil || protocol.NormalizeGoalStatus(item.Status) != protocol.GoalStatusActive {
		return
	}
	sctx.CurrentGoalID = strings.TrimSpace(item.ID)
	sctx.GoalBudget = workflowGoalBudgetSnapshot(item)
}

func workflowGoalBudgetSnapshot(goal *protocol.Goal) map[string]int64 {
	if goal == nil || goal.TokenBudget == nil || *goal.TokenBudget <= 0 {
		return nil
	}
	used := goal.Usage.BudgetTokens()
	if used < 0 {
		used = 0
	}
	remaining := *goal.TokenBudget - used
	if remaining < 0 {
		remaining = 0
	}
	return map[string]int64{
		"total":     *goal.TokenBudget,
		"used":      used,
		"remaining": remaining,
	}
}
