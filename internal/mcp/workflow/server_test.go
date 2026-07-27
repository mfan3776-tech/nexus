package workflowmcp

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	"github.com/nexus-research-lab/nexus/internal/mcp/workflow/contract"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	workflowsvc "github.com/nexus-research-lab/nexus/internal/service/workflow"
)

type stubWorkflowMCPService struct {
	templates  protocol.WorkflowTemplateList
	commands   protocol.WorkflowCommandList
	definition *protocol.WorkflowDefinition
	runs       protocol.WorkflowRunList
	run        *protocol.WorkflowRun
	runsByID   map[string]*protocol.WorkflowRun
	eventPage  protocol.WorkflowEventPage

	listOwnerUserID  string
	listRoomID       string
	listAuthUserID   string
	listRunRoomID    string
	listRunConvID    string
	listRunGoalID    string
	listRunGoalScope protocol.WorkflowRunGoalScope
	listRunLimit     int

	createCommandName string
	createWorkflowID  string
	createRequest     protocol.CreateWorkflowRunRequest
	createAuthUserID  string

	createDefinitionRequest    protocol.CreateWorkflowDefinitionRequest
	createDefinitionAuthUserID string

	getOwnerUserID string
	getRunID       string
	eventOwnerID   string
	eventRunID     string
	eventAfter     int64
	eventLimit     int

	getDefinitionOwnerUserID string
	getDefinitionWorkflowID  string
	resolveScriptPathOwner   string
	resolveScriptPath        string

	pauseRunID   string
	pauseRequest protocol.PauseWorkflowRunRequest

	cancelRunID   string
	cancelRequest protocol.CancelWorkflowRunRequest

	resumeRunID   string
	resumeRequest protocol.ResumeWorkflowRunRequest

	retryRunID     string
	retryNodeRunID string
	retryRequest   protocol.RetryWorkflowNodeRunRequest
}

func (s *stubWorkflowMCPService) ListTemplates() protocol.WorkflowTemplateList {
	return s.templates
}

func (s *stubWorkflowMCPService) ListCommands(ctx context.Context, ownerUserID string, roomID string) (protocol.WorkflowCommandList, error) {
	s.listOwnerUserID = ownerUserID
	s.listRoomID = roomID
	s.listAuthUserID, _ = authctx.CurrentUserID(ctx)
	return s.commands, nil
}

func (s *stubWorkflowMCPService) RecommendWorkflows(ctx context.Context, request protocol.RecommendWorkflowRequest) (protocol.WorkflowRecommendationList, error) {
	s.listOwnerUserID = request.OwnerUserID
	s.listRoomID = request.RoomID
	s.listAuthUserID, _ = authctx.CurrentUserID(ctx)
	scopedRuns := []protocol.WorkflowRun(nil)
	runScope := workflowTestRecommendationRunScope(request)
	if runScope != "" {
		s.getOwnerUserID = request.OwnerUserID
		s.listRunRoomID = request.RoomID
		s.listRunConvID = request.ConversationID
		s.listRunGoalID = request.GoalID
		s.listRunGoalScope = runScope
		s.listRunLimit = 10
		scopedRuns = workflowTestProjectedRunList(s.runs).Items
	}
	return workflowsvc.RecommendWorkflowCommands(s.commands.Items, scopedRuns, runScope, request), nil
}

func workflowTestRecommendationRunScope(request protocol.RecommendWorkflowRequest) protocol.WorkflowRunGoalScope {
	if strings.TrimSpace(request.GoalID) != "" {
		return protocol.WorkflowRunGoalScopeCurrentGoal
	}
	if strings.TrimSpace(request.RoomID) != "" && strings.TrimSpace(request.ConversationID) != "" {
		return protocol.WorkflowRunGoalScopeUnbound
	}
	return ""
}

func (s *stubWorkflowMCPService) GetDefinition(_ context.Context, ownerUserID string, workflowID string) (*protocol.WorkflowDefinition, error) {
	s.getDefinitionOwnerUserID = ownerUserID
	s.getDefinitionWorkflowID = workflowID
	if s.definition != nil {
		return s.definition, nil
	}
	return &protocol.WorkflowDefinition{
		WorkflowID:     workflowID,
		OwnerUserID:    ownerUserID,
		Scope:          "room",
		RoomID:         "room-1",
		Name:           "launch-flow",
		Title:          "Launch",
		Description:    "Launch workflow",
		CommandName:    "launch-flow",
		CommandEnabled: true,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         "return await agent(\"launch\")",
	}, nil
}

func (s *stubWorkflowMCPService) ResolveDefinitionFromScriptPath(_ context.Context, ownerUserID string, scriptPath string) (*protocol.WorkflowDefinition, error) {
	s.resolveScriptPathOwner = ownerUserID
	s.resolveScriptPath = scriptPath
	if s.definition != nil {
		return s.definition, nil
	}
	return &protocol.WorkflowDefinition{
		WorkflowID:     "wf-script",
		OwnerUserID:    ownerUserID,
		Scope:          "user",
		Name:           "script-flow",
		Title:          "Script flow",
		Description:    "Script workflow",
		CommandName:    "script-flow",
		CommandEnabled: true,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         "return await agent(\"script\")",
		Metadata:       map[string]any{"source": "file", "file_path": scriptPath},
	}, nil
}

func (s *stubWorkflowMCPService) CreateDefinition(ctx context.Context, request protocol.CreateWorkflowDefinitionRequest) (*protocol.WorkflowDefinition, error) {
	s.createDefinitionRequest = request
	s.createDefinitionAuthUserID, _ = authctx.CurrentUserID(ctx)
	return &protocol.WorkflowDefinition{
		WorkflowID:     "wf-created",
		OwnerUserID:    request.OwnerUserID,
		Scope:          request.Scope,
		RoomID:         request.RoomID,
		Name:           "generated-flow",
		Title:          request.Title,
		Description:    request.Description,
		CommandName:    "generated-flow",
		CommandEnabled: request.CommandEnabled == nil || *request.CommandEnabled,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         "return await agent('generated')",
		Nodes: []protocol.WorkflowNode{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
			{NodeKey: "synthesize", Title: "Synthesize", ExecutorType: protocol.WorkflowExecutorTypeRoom, DependsOn: []string{"discover"}},
		},
		Metadata: map[string]any{
			"template_id":    request.TemplateID,
			"template_title": "Room DAG orchestration",
			"created_from":   request.Metadata["created_from"],
		},
	}, nil
}

func (s *stubWorkflowMCPService) ListRoomRuns(_ context.Context, ownerUserID string, roomID string, conversationID string, goalID string, limit int) (protocol.WorkflowRunList, error) {
	return s.ListScopedRoomRuns(context.Background(), ownerUserID, roomID, conversationID, goalID, "", limit)
}

func (s *stubWorkflowMCPService) ListScopedRoomRuns(_ context.Context, ownerUserID string, roomID string, conversationID string, goalID string, goalScope protocol.WorkflowRunGoalScope, limit int) (protocol.WorkflowRunList, error) {
	s.getOwnerUserID = ownerUserID
	s.listRunRoomID = roomID
	s.listRunConvID = conversationID
	s.listRunGoalID = goalID
	s.listRunGoalScope = goalScope
	s.listRunLimit = limit
	return workflowTestProjectedRunList(s.runs), nil
}

func (s *stubWorkflowMCPService) GetRun(_ context.Context, ownerUserID string, runID string) (*protocol.WorkflowRun, error) {
	s.getOwnerUserID = ownerUserID
	s.getRunID = runID
	if run, ok := s.runsByID[runID]; ok {
		return workflowTestProjectedRunPtr(*run), nil
	}
	if s.run != nil {
		return workflowTestProjectedRunPtr(*s.run), nil
	}
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          runID,
		WorkflowID:     "wf-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
		Status:         protocol.WorkflowRunStatusPaused,
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-failed",
				NodeKey:      "verify",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Input: map[string]any{
					"agent_type":          "code-modernization:legacy-analyst",
					"phase":               "Verification",
					"prompt":              "verify claim",
					"schema":              map[string]any{"type": "object"},
					"workflow_call_key":   "call-verify",
					"workflow_checkpoint": "Verify",
				},
				Output: map[string]any{
					"patch": map[string]any{"status": "failed", "error": "boom"},
				},
				Error: "boom",
			},
			{NodeRunID: "node-stale-failed", NodeKey: "prepare", Attempt: 1, Status: protocol.WorkflowNodeRunStatusFailed, Error: "stale failure"},
			{NodeRunID: "node-succeeded", NodeKey: "prepare", Attempt: 2, Status: protocol.WorkflowNodeRunStatusSucceeded},
		},
		Events: []protocol.WorkflowEvent{
			{
				EventID:   "event-1",
				RunID:     runID,
				EventType: "script_waiting",
				Message:   "Workflow waiting for agent calls.",
				Payload: map[string]any{
					"checkpoints": []any{
						map[string]any{"name": "Discovery", "data": map[string]any{"type": "phase"}},
						map[string]any{"name": "Verify", "data": map[string]any{"type": "phase"}},
					},
					"state": map[string]any{
						"objective": "verify release claim",
						"cursor":    map[string]any{"phase": "Verify", "step": float64(2)},
					},
				},
			},
		},
		Artifacts: []protocol.WorkflowArtifact{
			{
				ArtifactID: "artifact-1",
				RunID:      runID,
				Kind:       "markdown",
				Title:      "Synthesis",
				Content:    "verified summary",
			},
		},
	}), nil
}

func (s *stubWorkflowMCPService) ListRunEvents(_ context.Context, ownerUserID string, runID string, afterSequence int64, limit int) (protocol.WorkflowEventPage, error) {
	s.eventOwnerID = ownerUserID
	s.eventRunID = runID
	s.eventAfter = afterSequence
	s.eventLimit = limit
	page := s.eventPage
	if page.RunID == "" {
		page = protocol.WorkflowEventPage{
			RunID:             runID,
			AfterSequence:     afterSequence,
			NextAfterSequence: afterSequence,
			CursorState:       protocol.WorkflowEventCursorStateOK,
			CaughtUp:          true,
			Events:            []protocol.WorkflowEvent{},
		}
	}
	return page, nil
}

func (s *stubWorkflowMCPService) CreateRunFromCommand(ctx context.Context, commandName string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	s.createCommandName = commandName
	s.createRequest = request
	s.createAuthUserID, _ = authctx.CurrentUserID(ctx)
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          "run-1",
		WorkflowID:     "wf-1",
		RoomID:         request.RoomID,
		ConversationID: request.ConversationID,
		SessionKey:     request.SessionKey,
		GoalID:         request.GoalID,
		Status:         protocol.WorkflowRunStatusRunning,
		Decision:       request.Decision,
		Events: []protocol.WorkflowEvent{
			{
				EventID:   "event-start-phase",
				RunID:     "run-1",
				EventType: "script_yielded",
				Payload:   map[string]any{"phases": []any{"Dispatch"}},
			},
		},
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-active",
				NodeKey:   "research",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusRunning,
				TaskID:    "task-active",
			},
		},
	}), nil
}

func (s *stubWorkflowMCPService) CreateRun(ctx context.Context, workflowID string, request protocol.CreateWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	s.createWorkflowID = workflowID
	s.createRequest = request
	s.createAuthUserID, _ = authctx.CurrentUserID(ctx)
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          "run-1",
		WorkflowID:     workflowID,
		RoomID:         request.RoomID,
		ConversationID: request.ConversationID,
		SessionKey:     request.SessionKey,
		GoalID:         request.GoalID,
		Status:         protocol.WorkflowRunStatusRunning,
		Decision:       request.Decision,
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-active",
				NodeKey:   "research",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusRunning,
				TaskID:    "task-active",
			},
		},
	}), nil
}

func (s *stubWorkflowMCPService) PauseRun(_ context.Context, runID string, request protocol.PauseWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	s.pauseRunID = runID
	s.pauseRequest = request
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          runID,
		WorkflowID:     "wf-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Status:         protocol.WorkflowRunStatusPaused,
	}), nil
}

func (s *stubWorkflowMCPService) CancelRun(_ context.Context, runID string, request protocol.CancelWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	s.cancelRunID = runID
	s.cancelRequest = request
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          runID,
		WorkflowID:     "wf-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Status:         protocol.WorkflowRunStatusCancelled,
	}), nil
}

func (s *stubWorkflowMCPService) ResumeRun(_ context.Context, runID string, request protocol.ResumeWorkflowRunRequest) (*protocol.WorkflowRun, error) {
	s.resumeRunID = runID
	s.resumeRequest = request
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          runID,
		WorkflowID:     "wf-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Status:         protocol.WorkflowRunStatusRunning,
	}), nil
}

func (s *stubWorkflowMCPService) RetryNodeRun(_ context.Context, runID string, nodeRunID string, request protocol.RetryWorkflowNodeRunRequest) (*protocol.WorkflowRun, error) {
	s.retryRunID = runID
	s.retryNodeRunID = nodeRunID
	s.retryRequest = request
	return workflowTestProjectedRunPtr(protocol.WorkflowRun{
		RunID:          runID,
		WorkflowID:     "wf-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Status:         protocol.WorkflowRunStatusRunning,
		NodeRuns: []protocol.WorkflowNodeRun{
			{NodeRunID: "node-failed", NodeKey: "verify", Attempt: 1, Status: protocol.WorkflowNodeRunStatusFailed},
			{NodeRunID: "node-retry", NodeKey: "verify", Attempt: 2, Status: protocol.WorkflowNodeRunStatusPending},
		},
	}), nil
}

func workflowTestProjectedRunList(list protocol.WorkflowRunList) protocol.WorkflowRunList {
	items := make([]protocol.WorkflowRun, 0, len(list.Items))
	for _, run := range list.Items {
		items = append(items, workflowTestProjectedRun(run))
	}
	return protocol.WorkflowRunList{Items: items}
}

func workflowTestProjectedRunPtr(run protocol.WorkflowRun) *protocol.WorkflowRun {
	projected := workflowTestProjectedRun(run)
	return &projected
}

func workflowTestProjectedRun(run protocol.WorkflowRun) protocol.WorkflowRun {
	if run.Progress == nil {
		run.Progress = workflowTestRunProgress(run)
	}
	if run.Recovery == nil {
		run.Recovery = workflowTestRunRecovery(run)
	}
	if len(run.CompletedResults) == 0 {
		run.CompletedResults = workflowTestCompletedResults(run)
	}
	return run
}

func workflowTestCompletedResults(run protocol.WorkflowRun) map[string]protocol.WorkflowRunCompletedResult {
	result := map[string]protocol.WorkflowRunCompletedResult{}
	for _, nodeRun := range workflowTestLatestNodeRuns(run.NodeRuns) {
		callKey := workflowTestNodeRunCallKey(nodeRun)
		if callKey == "" || !workflowTestNodeStatusCompleted(nodeRun.Status) {
			continue
		}
		result[callKey] = protocol.WorkflowRunCompletedResult{
			CallKey:      callKey,
			NodeRunID:    nodeRun.NodeRunID,
			NodeKey:      nodeRun.NodeKey,
			Status:       nodeRun.Status,
			ExecutorType: nodeRun.ExecutorType,
			Attempt:      nodeRun.Attempt,
			Value:        workflowTestNodeRunResultValue(nodeRun),
			Error:        nodeRun.Error,
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowTestNodeStatusCompleted(status protocol.WorkflowNodeRunStatus) bool {
	return status == protocol.WorkflowNodeRunStatusSucceeded ||
		status == protocol.WorkflowNodeRunStatusFailed ||
		status == protocol.WorkflowNodeRunStatusCancelled ||
		status == protocol.WorkflowNodeRunStatusSkipped
}

func workflowTestNodeRunCallKey(nodeRun protocol.WorkflowNodeRun) string {
	for _, source := range []map[string]any{nodeRun.Input, nodeRun.Output} {
		for _, key := range []string{"call_key", "workflow_call_key"} {
			if value := stringValueForTest(source[key]); value != "" {
				return value
			}
		}
	}
	return ""
}

func workflowTestNodeRunResultValue(nodeRun protocol.WorkflowNodeRun) any {
	if patch, ok := nodeRun.Output["patch"].(map[string]any); ok && len(patch) > 0 {
		result := workflowTestCloneMap(patch)
		if _, exists := result["status"]; !exists {
			result["status"] = string(nodeRun.Status)
		}
		if strings.TrimSpace(nodeRun.Error) != "" {
			if _, exists := result["error"]; !exists {
				result["error"] = strings.TrimSpace(nodeRun.Error)
			}
		}
		return result
	}
	if len(nodeRun.Output) > 0 {
		return workflowTestCloneMap(nodeRun.Output)
	}
	return map[string]any{"status": string(nodeRun.Status)}
}

func workflowTestCloneMap(source map[string]any) map[string]any {
	if len(source) == 0 {
		return nil
	}
	result := make(map[string]any, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func workflowTestRunProgress(run protocol.WorkflowRun) *protocol.WorkflowRunProgress {
	latestNodeRuns := workflowTestLatestNodeRuns(run.NodeRuns)
	progress := &protocol.WorkflowRunProgress{
		NodeCount:    len(latestNodeRuns),
		NodeRunCount: len(run.NodeRuns),
	}
	for _, nodeRun := range latestNodeRuns {
		switch nodeRun.Status {
		case protocol.WorkflowNodeRunStatusPending:
			progress.PendingNodeCount++
			progress.ActiveNodeCount++
		case protocol.WorkflowNodeRunStatusRunning:
			progress.RunningNodeCount++
			progress.ActiveNodeCount++
		case protocol.WorkflowNodeRunStatusSucceeded:
			progress.SucceededNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusFailed:
			progress.FailedNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusSkipped:
			progress.SkippedNodeCount++
			progress.CompletedNodeCount++
		case protocol.WorkflowNodeRunStatusCancelled:
			progress.CancelledNodeCount++
			progress.CompletedNodeCount++
		}
		if workflowTestNodeStatusRetryable(nodeRun.Status) {
			progress.RetryableNodeCount++
		}
	}
	return progress
}

func workflowTestRunRecovery(run protocol.WorkflowRun) *protocol.WorkflowRunRecovery {
	activeNodeRunIDs := []string{}
	redispatchActiveNodeRunIDs := []string{}
	retryableNodeRunIDs := []string{}
	for _, nodeRun := range workflowTestLatestNodeRuns(run.NodeRuns) {
		if workflowTestNodeStatusRetryable(nodeRun.Status) {
			retryableNodeRunIDs = append(retryableNodeRunIDs, nodeRun.NodeRunID)
		}
		if workflowTestNodeRunActive(nodeRun) {
			activeNodeRunIDs = append(activeNodeRunIDs, nodeRun.NodeRunID)
		}
		if workflowTestNodeRunRedispatchable(run.Status, nodeRun) {
			redispatchActiveNodeRunIDs = append(redispatchActiveNodeRunIDs, nodeRun.NodeRunID)
		}
	}
	waitingHuman := workflowTestWaitingHumanCheckpoint(run)
	canResume := workflowTestRunCanResume(run, activeNodeRunIDs, waitingHuman)
	canPause := run.Status == protocol.WorkflowRunStatusQueued || run.Status == protocol.WorkflowRunStatusRunning
	canCancel := !workflowTestRunStatusTerminal(run.Status)
	recovery := &protocol.WorkflowRunRecovery{
		State:                      workflowTestRecoveryState(run, activeNodeRunIDs, retryableNodeRunIDs, waitingHuman),
		NextAction:                 workflowTestRecoveryNextAction(run, activeNodeRunIDs, retryableNodeRunIDs, waitingHuman),
		CanResume:                  canResume,
		CanRetry:                   len(retryableNodeRunIDs) > 0,
		CanRedispatchActive:        len(redispatchActiveNodeRunIDs) > 0,
		CanPause:                   canPause,
		CanCancel:                  canCancel,
		ActiveNodeRunIDs:           activeNodeRunIDs,
		RedispatchActiveNodeRunIDs: redispatchActiveNodeRunIDs,
		RetryableNodeRunIDs:        retryableNodeRunIDs,
		WaitingHumanCheckpoint:     waitingHuman,
	}
	recovery.SuggestedActions = workflowTestRecoveryActions(run, recovery)
	return recovery
}

func workflowTestLatestNodeRuns(items []protocol.WorkflowNodeRun) []protocol.WorkflowNodeRun {
	orderedKeys := []string{}
	latest := map[string]protocol.WorkflowNodeRun{}
	for index, item := range items {
		key := workflowTestNodeRunAttemptKey(index, item)
		existing, exists := latest[key]
		if !exists {
			orderedKeys = append(orderedKeys, key)
			latest[key] = item
			continue
		}
		if item.Attempt >= existing.Attempt {
			latest[key] = item
		}
	}
	result := make([]protocol.WorkflowNodeRun, 0, len(orderedKeys))
	for _, key := range orderedKeys {
		result = append(result, latest[key])
	}
	return result
}

func workflowTestNodeRunAttemptKey(index int, item protocol.WorkflowNodeRun) string {
	if key := strings.TrimSpace(item.NodeKey); key != "" {
		return "node_key:" + key
	}
	if key := strings.TrimSpace(item.NodeID); key != "" {
		return "node_id:" + key
	}
	if key := strings.TrimSpace(item.NodeRunID); key != "" {
		return "node_run_id:" + key
	}
	return fmt.Sprintf("index:%d", index)
}

func workflowTestNodeStatusRetryable(status protocol.WorkflowNodeRunStatus) bool {
	return status == protocol.WorkflowNodeRunStatusFailed ||
		status == protocol.WorkflowNodeRunStatusCancelled ||
		status == protocol.WorkflowNodeRunStatusSkipped
}

func workflowTestNodeRunActive(nodeRun protocol.WorkflowNodeRun) bool {
	if nodeRun.Status != protocol.WorkflowNodeRunStatusPending && nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
		return false
	}
	return strings.TrimSpace(nodeRun.TaskID) != "" || workflowTestNodeRunChildWorkflowID(nodeRun) != "" || workflowTestNodeRunChildRunID(nodeRun) != ""
}

func workflowTestNodeRunRedispatchable(runStatus protocol.WorkflowRunStatus, nodeRun protocol.WorkflowNodeRun) bool {
	if runStatus != protocol.WorkflowRunStatusQueued && runStatus != protocol.WorkflowRunStatusRunning {
		return false
	}
	if nodeRun.Status != protocol.WorkflowNodeRunStatusPending && nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
		return false
	}
	if nodeRun.Status == protocol.WorkflowNodeRunStatusRunning && strings.TrimSpace(nodeRun.TaskID) != "" {
		return true
	}
	return nodeRun.ExecutorType == protocol.WorkflowExecutorTypeWorkflow &&
		workflowTestNodeRunChildWorkflowID(nodeRun) != "" &&
		workflowTestNodeRunChildRunID(nodeRun) == ""
}

func workflowTestNodeRunChildRunID(nodeRun protocol.WorkflowNodeRun) string {
	return workflowTestNodeRunString(nodeRun, "child_run_id")
}

func workflowTestNodeRunChildWorkflowID(nodeRun protocol.WorkflowNodeRun) string {
	return workflowTestNodeRunString(nodeRun, "child_workflow_id")
}

func workflowTestNodeRunString(nodeRun protocol.WorkflowNodeRun, key string) string {
	for _, source := range []map[string]any{nodeRun.Output, nodeRun.Input} {
		if source == nil {
			continue
		}
		if value := stringValueForTest(source[key]); value != "" {
			return value
		}
	}
	return ""
}

func workflowTestWaitingHumanCheckpoint(run protocol.WorkflowRun) map[string]any {
	state := map[string]any{}
	for _, event := range run.Events {
		if payloadState, ok := event.Payload["state"].(map[string]any); ok {
			state = payloadState
		}
	}
	checkpoints, _ := state["__human_checkpoints"].(map[string]any)
	for index := len(run.Events) - 1; index >= 0; index-- {
		event := run.Events[index]
		if event.EventType != "script_waiting_for_human" {
			continue
		}
		humanCalls, _ := event.Payload["human_calls"].([]any)
		for _, raw := range humanCalls {
			call, _ := raw.(map[string]any)
			key := stringValueForTest(call["key"])
			checkpoint, _ := checkpoints[key].(map[string]any)
			if key == "" || !strings.EqualFold(stringValueForTest(checkpoint["status"]), "waiting") {
				continue
			}
			result := map[string]any{}
			for k, value := range call {
				result[k] = value
			}
			result["key"] = key
			return result
		}
	}
	return nil
}

func workflowTestRunCanResume(run protocol.WorkflowRun, activeNodeRunIDs []string, waitingHuman map[string]any) bool {
	if run.Status == protocol.WorkflowRunStatusPaused {
		return true
	}
	if run.Status == protocol.WorkflowRunStatusQueued || run.Status == protocol.WorkflowRunStatusRunning {
		return len(waitingHuman) > 0 || len(activeNodeRunIDs) == 0
	}
	return false
}

func workflowTestRecoveryState(run protocol.WorkflowRun, activeNodeRunIDs []string, retryableNodeRunIDs []string, waitingHuman map[string]any) string {
	if len(retryableNodeRunIDs) > 0 {
		return "retryable_node"
	}
	if len(waitingHuman) > 0 {
		return "waiting_for_human"
	}
	if len(activeNodeRunIDs) > 0 {
		return "waiting_for_node"
	}
	switch run.Status {
	case protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning:
		return "resumable"
	case protocol.WorkflowRunStatusPaused:
		return "paused"
	case protocol.WorkflowRunStatusSucceeded:
		return "succeeded"
	case protocol.WorkflowRunStatusFailed:
		return "failed"
	case protocol.WorkflowRunStatusCancelled:
		return "cancelled"
	default:
		return string(run.Status)
	}
}

func workflowTestRecoveryNextAction(run protocol.WorkflowRun, activeNodeRunIDs []string, retryableNodeRunIDs []string, waitingHuman map[string]any) string {
	if len(retryableNodeRunIDs) > 0 {
		return "retry_workflow_node"
	}
	if len(waitingHuman) > 0 {
		return "resume_workflow"
	}
	if len(activeNodeRunIDs) > 0 {
		return "wait_for_active_nodes"
	}
	if run.Status == protocol.WorkflowRunStatusQueued || run.Status == protocol.WorkflowRunStatusRunning || run.Status == protocol.WorkflowRunStatusPaused {
		return "resume_workflow"
	}
	return "none"
}

func workflowTestRunStatusTerminal(status protocol.WorkflowRunStatus) bool {
	return status == protocol.WorkflowRunStatusSucceeded ||
		status == protocol.WorkflowRunStatusFailed ||
		status == protocol.WorkflowRunStatusCancelled
}

func workflowTestRecoveryActions(run protocol.WorkflowRun, recovery *protocol.WorkflowRunRecovery) []protocol.WorkflowRunSuggestedAction {
	actions := []protocol.WorkflowRunSuggestedAction{}
	latestByID := map[string]protocol.WorkflowNodeRun{}
	for _, nodeRun := range workflowTestLatestNodeRuns(run.NodeRuns) {
		latestByID[nodeRun.NodeRunID] = nodeRun
	}
	for _, nodeRunID := range recovery.RetryableNodeRunIDs {
		nodeRun := latestByID[nodeRunID]
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:    "retry_workflow_node",
			Tool:      "retry_workflow_node",
			Priority:  10,
			Kind:      "primary",
			Args:      map[string]any{"run_id": run.RunID, "node_run_id": nodeRunID},
			NodeRunID: nodeRunID,
			NodeKey:   nodeRun.NodeKey,
			Status:    string(nodeRun.Status),
			Phase:     workflowTestNodeRunField(nodeRun, "workflow_phase", "phase"),
			AgentType: workflowTestNodeRunField(nodeRun, "workflow_agent_type", "agent_type"),
		})
	}
	if len(recovery.WaitingHumanCheckpoint) > 0 && recovery.CanResume {
		checkpointKey := stringValueForTest(recovery.WaitingHumanCheckpoint["key"])
		args := map[string]any{"run_id": run.RunID}
		if checkpointKey != "" {
			args["checkpoint_key"] = checkpointKey
		}
		responseSchema, _ := recovery.WaitingHumanCheckpoint["schema"].(map[string]any)
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:         "resume_human_checkpoint",
			Tool:           "resume_workflow",
			Priority:       10,
			Kind:           "primary",
			Args:           args,
			CheckpointKey:  checkpointKey,
			Checkpoint:     stringValueForTest(recovery.WaitingHumanCheckpoint["checkpoint"]),
			Phase:          stringValueForTest(recovery.WaitingHumanCheckpoint["phase"]),
			ResponseSchema: responseSchema,
			ResponseFields: workflowTestResponseFields(responseSchema),
		})
	} else if recovery.CanResume {
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:   "resume_workflow",
			Tool:     "resume_workflow",
			Priority: 10,
			Kind:     "primary",
			Args:     map[string]any{"run_id": run.RunID},
		})
	}
	if len(recovery.ActiveNodeRunIDs) > 0 {
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:           "wait_for_active_nodes",
			Priority:         20,
			Kind:             "wait",
			ActiveNodeRunIDs: recovery.ActiveNodeRunIDs,
			NodeContexts:     workflowTestNodeContexts(recovery.ActiveNodeRunIDs, latestByID),
		})
	}
	if len(recovery.RedispatchActiveNodeRunIDs) > 0 {
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:       "redispatch_active_nodes",
			Tool:         "resume_workflow",
			Priority:     30,
			Kind:         "fallback",
			Args:         map[string]any{"run_id": run.RunID, "redispatch_active": true},
			NodeRunIDs:   recovery.RedispatchActiveNodeRunIDs,
			NodeContexts: workflowTestNodeContexts(recovery.RedispatchActiveNodeRunIDs, latestByID),
		})
	}
	if recovery.CanPause {
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:   "pause_workflow",
			Tool:     "pause_workflow",
			Priority: 80,
			Kind:     "control",
			Args:     map[string]any{"run_id": run.RunID},
		})
	}
	if recovery.CanCancel {
		actions = append(actions, protocol.WorkflowRunSuggestedAction{
			Action:   "cancel_workflow",
			Tool:     "cancel_workflow",
			Priority: 90,
			Kind:     "control",
			Args:     map[string]any{"run_id": run.RunID},
		})
	}
	return actions
}

func workflowTestResponseFields(schema map[string]any) []protocol.WorkflowRunSuggestedResponseField {
	properties, _ := schema["properties"].(map[string]any)
	if len(properties) == 0 {
		return nil
	}
	required := map[string]struct{}{}
	if requiredValues, ok := schema["required"].([]any); ok {
		for _, value := range requiredValues {
			if key := stringValueForTest(value); key != "" {
				required[key] = struct{}{}
			}
		}
	}
	result := make([]protocol.WorkflowRunSuggestedResponseField, 0, len(properties))
	for key, rawProperty := range properties {
		property, ok := rawProperty.(map[string]any)
		if !ok {
			continue
		}
		_, isRequired := required[key]
		result = append(result, protocol.WorkflowRunSuggestedResponseField{
			Key:      key,
			Type:     stringValueForTest(property["type"]),
			Required: isRequired,
			Title:    stringValueForTest(property["title"]),
		})
	}
	return result
}

func workflowTestNodeContexts(ids []string, latestByID map[string]protocol.WorkflowNodeRun) []protocol.WorkflowRunSuggestedNodeContext {
	result := make([]protocol.WorkflowRunSuggestedNodeContext, 0, len(ids))
	for _, id := range ids {
		nodeRun, ok := latestByID[id]
		if !ok {
			continue
		}
		result = append(result, protocol.WorkflowRunSuggestedNodeContext{
			NodeRunID: nodeRun.NodeRunID,
			NodeKey:   nodeRun.NodeKey,
			Status:    string(nodeRun.Status),
			Phase:     workflowTestNodeRunField(nodeRun, "workflow_phase", "phase"),
			AgentType: workflowTestNodeRunField(nodeRun, "workflow_agent_type", "agent_type"),
		})
	}
	return result
}

func workflowTestNodeRunField(nodeRun protocol.WorkflowNodeRun, keys ...string) string {
	for _, source := range []map[string]any{nodeRun.Output, nodeRun.Input} {
		for _, key := range keys {
			if value := stringValueForTest(source[key]); value != "" {
				return value
			}
		}
	}
	if metadata, ok := nodeRun.Input["metadata"].(map[string]any); ok {
		for _, key := range keys {
			if value := stringValueForTest(metadata[key]); value != "" {
				return value
			}
		}
	}
	return ""
}

func TestToolsListIncludesModelVisibleMetadata(t *testing.T) {
	tools := listWorkflowTools(t, &stubWorkflowMCPService{}, contract.ServerContext{})
	if len(tools) != 13 {
		t.Fatalf("tools count = %d, want 13", len(tools))
	}
	for _, tool := range tools {
		name, _ := tool["name"].(string)
		meta, ok := tool["_meta"].(map[string]any)
		if !ok {
			t.Fatalf("%s missing _meta", name)
		}
		if hint, _ := meta["anthropic/searchHint"].(string); strings.TrimSpace(hint) == "" {
			t.Fatalf("%s missing searchHint", name)
		}
		if alwaysLoad, _ := meta["anthropic/alwaysLoad"].(bool); !alwaysLoad {
			t.Fatalf("%s should always load", name)
		}
		if _, ok := tool["inputSchema"].(map[string]any); !ok {
			t.Fatalf("%s missing inputSchema", name)
		}
	}
}

func TestListWorkflowRunEventsUsesDurableCursorAndSuggestsNextPage(t *testing.T) {
	svc := &stubWorkflowMCPService{
		eventPage: protocol.WorkflowEventPage{
			RunID:                  "run-1",
			AfterSequence:          3,
			NextAfterSequence:      5,
			RunRevision:            9,
			LastEventSequence:      8,
			FirstAvailableSequence: 1,
			HasMore:                true,
			CursorState:            protocol.WorkflowEventCursorStateOK,
			Events: []protocol.WorkflowEvent{
				{EventID: "event-4", RunID: "run-1", EventSequence: 4, RunRevision: 8, EventType: "node_completed"},
				{EventID: "event-5", RunID: "run-1", EventSequence: 5, RunRevision: 9, EventType: "script_yielded"},
			},
		},
	}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "list_workflow_run_events", map[string]any{
		"run_id":         "run-1",
		"after_sequence": float64(3),
		"limit":          float64(2),
	})
	if isError {
		t.Fatalf("list_workflow_run_events should not fail: %s", extractWorkflowText(t, result))
	}
	if svc.eventOwnerID != "user-1" || svc.eventRunID != "run-1" || svc.eventAfter != 3 || svc.eventLimit != 2 {
		t.Fatalf("event cursor request = owner:%s run:%s after:%d limit:%d", svc.eventOwnerID, svc.eventRunID, svc.eventAfter, svc.eventLimit)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("event cursor output is not JSON: %v", err)
	}
	page := payload["page"].(map[string]any)
	if page["run_revision"] != float64(9) ||
		page["last_event_sequence"] != float64(8) ||
		page["next_after_sequence"] != float64(5) ||
		page["has_more"] != true ||
		len(page["events"].([]any)) != 2 {
		t.Fatalf("event cursor page = %+v", page)
	}
	suggestion := payload["suggested_next_tool"].(map[string]any)
	suggestionArgs := suggestion["args"].(map[string]any)
	if suggestion["name"] != "list_workflow_run_events" ||
		suggestionArgs["run_id"] != "run-1" ||
		suggestionArgs["after_sequence"] != float64(5) ||
		suggestionArgs["limit"] != float64(2) ||
		suggestionArgs["goal_id"] != "goal-1" {
		t.Fatalf("event cursor next tool = %+v", suggestion)
	}

	svc.eventPage = protocol.WorkflowEventPage{
		RunID:             "run-1",
		AfterSequence:     9,
		NextAfterSequence: 9,
		RunRevision:       8,
		LastEventSequence: 7,
		CursorState:       protocol.WorkflowEventCursorStateAhead,
		Gap: &protocol.WorkflowEventCursorGap{
			ExpectedSequence:        9,
			AvailableSequence:       7,
			RequiresSnapshotRefresh: true,
		},
		Events: []protocol.WorkflowEvent{},
	}
	result, isError = callWorkflowTool(t, svc, workflowScope(), "list_workflow_run_events", map[string]any{
		"run_id":         "run-1",
		"after_sequence": float64(9),
	})
	if isError {
		t.Fatalf("cursor ahead should be structured output: %s", extractWorkflowText(t, result))
	}
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("cursor ahead output is not JSON: %v", err)
	}
	suggestion = payload["suggested_next_tool"].(map[string]any)
	suggestionArgs = suggestion["args"].(map[string]any)
	if suggestion["name"] != "get_workflow_run" ||
		suggestionArgs["run_id"] != "run-1" ||
		suggestionArgs["goal_id"] != "goal-1" {
		t.Fatalf("cursor gap recovery tool = %+v", suggestion)
	}

	for _, args := range []map[string]any{
		{"run_id": "run-1", "after_sequence": float64(-1)},
		{"run_id": "run-1", "limit": float64(501)},
	} {
		result, isError = callWorkflowTool(t, svc, workflowScope(), "list_workflow_run_events", args)
		if !isError {
			t.Fatalf("invalid event cursor args should fail: args=%+v result=%+v", args, result)
		}
	}
}

func TestRecommendWorkflowsRanksTaskAgainstReusableCommands(t *testing.T) {
	svc := &stubWorkflowMCPService{commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
		{CommandName: "workflows", Title: "Workflows", Source: "system", Enabled: true},
		{CommandName: "draft-flow", Title: "Draft", Source: "workflow", WorkflowID: "wf-draft", Enabled: false},
		{
			CommandName:                  "release-orchestrator",
			Title:                        "Release Orchestrator",
			Description:                  "Coordinate release verification across Room agents.",
			WhenToUse:                    "Use for long-running release work that needs subagent fan-out, checkpoint resume, retry, and human approval.",
			ArgumentHint:                 "{ \"release\": \"<version>\", \"risk\": \"<focus>\" }",
			RequiresCommandOrchestration: true,
			Capabilities:                 []string{"agent", "parallel", "checkpoint", "retry", "human", "room"},
			ArgsTemplate:                 map[string]any{"release": "<version>", "risk": "<focus>"},
			Phases: []protocol.WorkflowCommandPhase{
				{Title: "Plan", Detail: "Shape release verification"},
				{Title: "Approval", Detail: "Human release gate"},
			},
			ClaudeTrace: &protocol.WorkflowClaudeTrace{
				Subagents: &protocol.WorkflowClaudeSubagentSummary{AgentCount: 3},
			},
			Source:     "workflow",
			WorkflowID: "wf-release",
			Enabled:    true,
		},
		{
			CommandName:  "daily-note",
			Title:        "Daily Note",
			Description:  "Write a short daily note.",
			WhenToUse:    "Use for a simple note.",
			Capabilities: []string{"tool"},
			Source:       "workflow",
			WorkflowID:   "wf-note",
			Enabled:      true,
		},
	}}, runs: protocol.WorkflowRunList{Items: []protocol.WorkflowRun{
		{
			RunID:          "run-release-existing",
			WorkflowID:     "wf-release",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input:          map[string]any{"command_name": "release-orchestrator"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{
					NodeRunID: "node-release-failed",
					NodeKey:   "verify",
					Attempt:   1,
					Status:    protocol.WorkflowNodeRunStatusFailed,
				},
			},
		},
		{
			RunID:          "run-note",
			WorkflowID:     "wf-note",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusSucceeded,
			Input:          map[string]any{"command_name": "daily-note"},
		},
	}}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "recommend_workflows", map[string]any{
		"task":         "Plan a long-running release verification with subagent fan-out, checkpoint resume, retry, and human approval.",
		"capabilities": []any{"agent", "retry"},
		"limit":        2,
	})
	if isError {
		t.Fatalf("recommend_workflows 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.listOwnerUserID != "user-1" || svc.listRoomID != "room-1" || svc.listAuthUserID != "user-1" {
		t.Fatalf("scope 未注入: owner=%s room=%s auth=%s", svc.listOwnerUserID, svc.listRoomID, svc.listAuthUserID)
	}
	if svc.getOwnerUserID != "user-1" ||
		svc.listRunRoomID != "room-1" ||
		svc.listRunConvID != "conversation-1" ||
		svc.listRunGoalID != "goal-1" ||
		svc.listRunGoalScope != protocol.WorkflowRunGoalScopeCurrentGoal ||
		svc.listRunLimit != 10 {
		t.Fatalf("recommend run preflight scope 不正确: owner=%s room=%s conv=%s goal=%s goalScope=%s limit=%d",
			svc.getOwnerUserID, svc.listRunRoomID, svc.listRunConvID, svc.listRunGoalID, svc.listRunGoalScope, svc.listRunLimit)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	if payload["action"] != "recommend_workflows" || payload["task"] == "" {
		t.Fatalf("recommend payload 基础字段不正确: %+v", payload)
	}
	scope := payload["scope"].(map[string]any)
	if scope["room_id"] != "room-1" || scope["conversation_id"] != "conversation-1" || scope["goal_id"] != "goal-1" {
		t.Fatalf("recommend scope 未输出当前 Room/Goal: %+v", scope)
	}
	inferred := payload["inferred_capabilities"].([]any)
	if !workflowTestAnySliceContains(inferred, "agent") ||
		!workflowTestAnySliceContains(inferred, "checkpoint") ||
		!workflowTestAnySliceContains(inferred, "retry") ||
		!workflowTestAnySliceContains(inferred, "human") {
		t.Fatalf("recommend inferred capabilities 不完整: %+v", inferred)
	}
	items := payload["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("recommend items = %+v", payload["items"])
	}
	first := items[0].(map[string]any)
	if first["name"] != "release-orchestrator" || first["workflow_id"] != "wf-release" {
		t.Fatalf("recommend 排序/过滤不正确: %+v", payload["items"])
	}
	currentGoalRuns := first["current_goal_runs"].([]any)
	if len(currentGoalRuns) != 1 ||
		currentGoalRuns[0].(map[string]any)["run_id"] != "run-release-existing" ||
		currentGoalRuns[0].(map[string]any)["workflow_id"] != "wf-release" {
		t.Fatalf("recommend 应内嵌匹配的 current Goal runs: %+v", currentGoalRuns)
	}
	existingRuns := first["existing_runs"].([]any)
	if len(existingRuns) != 1 ||
		existingRuns[0].(map[string]any)["run_id"] != "run-release-existing" ||
		first["existing_run_goal_scope"] != "current_goal" {
		t.Fatalf("recommend 应内嵌匹配的 scoped runs: first=%+v existing=%+v", first, existingRuns)
	}
	existingRunRecovery := currentGoalRuns[0].(map[string]any)["recovery"].(map[string]any)
	if existingRunRecovery["state"] != "retryable_node" || existingRunRecovery["next_action"] != "retry_workflow_node" {
		t.Fatalf("recommend current Goal run 应带 recovery 投影: %+v", existingRunRecovery)
	}
	match := first["match"].(map[string]any)
	if match["confidence"] != "high" {
		t.Fatalf("recommend confidence = %+v", match)
	}
	matchedCapabilities := match["matched_capabilities"].([]any)
	if !workflowTestAnySliceContains(matchedCapabilities, "agent") ||
		!workflowTestAnySliceContains(matchedCapabilities, "retry") ||
		!workflowTestAnySliceContains(matchedCapabilities, "checkpoint") {
		t.Fatalf("recommend matched capabilities 不完整: %+v", match)
	}
	reasons := match["reasons"].([]any)
	if len(reasons) == 0 {
		t.Fatalf("recommend reasons 应输出给模型判断: %+v", match)
	}
	nextTools := first["suggested_next_tools"].([]any)
	if len(nextTools) != 4 {
		t.Fatalf("recommend next tools = %+v", nextTools)
	}
	inspect := nextTools[0].(map[string]any)
	runPreflight := nextTools[1].(map[string]any)
	existingRunInspect := nextTools[2].(map[string]any)
	start := nextTools[3].(map[string]any)
	inspectArgs := inspect["args"].(map[string]any)
	runPreflightArgs := runPreflight["args"].(map[string]any)
	existingRunInspectArgs := existingRunInspect["args"].(map[string]any)
	startArgs := start["args"].(map[string]any)
	if inspect["name"] != "get_workflow_definition" ||
		inspectArgs["workflow_id"] != "wf-release" ||
		inspectArgs["include_script"] != false ||
		runPreflight["name"] != "list_workflow_runs" ||
		runPreflightArgs["goal_scope"] != "current_goal" ||
		runPreflightArgs["limit"] != float64(10) ||
		existingRunInspect["name"] != "get_workflow_run" ||
		existingRunInspectArgs["run_id"] != "run-release-existing" ||
		existingRunInspectArgs["goal_scope"] != "current_goal" ||
		start["name"] != "start_workflow" ||
		startArgs["workflow_id"] != "wf-release" ||
		startArgs["name"] != "release-orchestrator" ||
		start["argument_hint"] == "" ||
		start["requires_command_orchestration"] != true {
		t.Fatalf("recommend suggested tools 不正确: inspect=%+v runPreflight=%+v existingRun=%+v start=%+v", inspect, runPreflight, existingRunInspect, start)
	}
	guidance := payload["decision_guidance"].(map[string]any)
	if len(guidance["use_workflow_when"].([]any)) == 0 || len(guidance["avoid_workflow_when"].([]any)) == 0 {
		t.Fatalf("recommend decision guidance 缺失: %+v", guidance)
	}
	selectionFlow := guidance["selection_flow"].([]any)
	if !workflowTestAnySliceContains(selectionFlow, "Use list_workflow_runs with goal_scope=current_goal before starting a new run when a Goal is active, so existing runs can be recovered, waited on, or reused.") {
		t.Fatalf("recommend selection flow 缺少 active Goal run preflight: %+v", selectionFlow)
	}
	scopedPreflight := payload["run_preflight"].(map[string]any)
	if scopedPreflight["goal_scope"] != "current_goal" || scopedPreflight["count"] != float64(2) {
		t.Fatalf("recommend scoped run preflight 不正确: %+v", scopedPreflight)
	}
	preflight := payload["current_goal_run_preflight"].(map[string]any)
	if preflight["goal_scope"] != "current_goal" || preflight["count"] != float64(2) {
		t.Fatalf("recommend current Goal run preflight 不正确: %+v", preflight)
	}
}

func TestRecommendWorkflowsPreflightsUnboundRoomRunsWithoutGoal(t *testing.T) {
	svc := &stubWorkflowMCPService{commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
		{
			CommandName:  "release-orchestrator",
			Title:        "Release Orchestrator",
			Description:  "Coordinate release verification across Room agents.",
			WhenToUse:    "Use for long-running release work that needs subagent fan-out, checkpoint resume, retry, and human approval.",
			Capabilities: []string{"agent", "parallel", "checkpoint", "retry", "human", "room"},
			Source:       "workflow",
			WorkflowID:   "wf-release",
			Enabled:      true,
		},
	}}, runs: protocol.WorkflowRunList{Items: []protocol.WorkflowRun{
		{
			RunID:          "run-release-unbound",
			WorkflowID:     "wf-release",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			Status:         protocol.WorkflowRunStatusFailed,
			Input:          map[string]any{"command_name": "release-orchestrator"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{
					NodeRunID: "node-release-failed",
					NodeKey:   "verify",
					Attempt:   1,
					Status:    protocol.WorkflowNodeRunStatusFailed,
				},
			},
		},
	}}}
	scope := workflowScope()
	scope.CurrentGoalID = ""
	scope.GoalBudget = nil
	result, isError := callWorkflowTool(t, svc, scope, "recommend_workflows", map[string]any{
		"task":         "Resume the long-running release verification with subagent retry.",
		"capabilities": []any{"agent", "retry"},
		"limit":        2,
	})
	if isError {
		t.Fatalf("recommend_workflows 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.listRunRoomID != "room-1" ||
		svc.listRunConvID != "conversation-1" ||
		svc.listRunGoalID != "" ||
		svc.listRunGoalScope != protocol.WorkflowRunGoalScopeUnbound ||
		svc.listRunLimit != 10 {
		t.Fatalf("recommend unbound preflight scope 不正确: room=%s conv=%s goal=%s goalScope=%s limit=%d",
			svc.listRunRoomID, svc.listRunConvID, svc.listRunGoalID, svc.listRunGoalScope, svc.listRunLimit)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	if _, ok := payload["current_goal_run_preflight"]; ok {
		t.Fatalf("unbound recommend 不应输出 current_goal_run_preflight: %+v", payload["current_goal_run_preflight"])
	}
	preflight := payload["run_preflight"].(map[string]any)
	if preflight["goal_scope"] != "unbound" || preflight["count"] != float64(1) {
		t.Fatalf("recommend unbound preflight 不正确: %+v", preflight)
	}
	items := payload["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("recommend items = %+v", payload["items"])
	}
	first := items[0].(map[string]any)
	if _, ok := first["current_goal_runs"]; ok {
		t.Fatalf("unbound recommend 不应输出 current_goal_runs: %+v", first)
	}
	existingRuns := first["existing_runs"].([]any)
	if len(existingRuns) != 1 ||
		existingRuns[0].(map[string]any)["run_id"] != "run-release-unbound" ||
		first["existing_run_goal_scope"] != "unbound" {
		t.Fatalf("recommend unbound existing runs 不正确: first=%+v existing=%+v", first, existingRuns)
	}
	nextTools := first["suggested_next_tools"].([]any)
	if len(nextTools) != 4 {
		t.Fatalf("recommend unbound next tools = %+v", nextTools)
	}
	runPreflightArgs := nextTools[1].(map[string]any)["args"].(map[string]any)
	existingRunInspectArgs := nextTools[2].(map[string]any)["args"].(map[string]any)
	if runPreflightArgs["goal_scope"] != "unbound" ||
		existingRunInspectArgs["goal_scope"] != "unbound" ||
		existingRunInspectArgs["run_id"] != "run-release-unbound" {
		t.Fatalf("recommend unbound suggested tools 不正确: %+v", nextTools)
	}
	guidance := payload["decision_guidance"].(map[string]any)
	selectionFlow := guidance["selection_flow"].([]any)
	if !workflowTestAnySliceContains(selectionFlow, "Use list_workflow_runs with goal_scope=unbound before starting a new run when no Goal is active, so existing Room runs can be recovered, waited on, or reused.") {
		t.Fatalf("recommend unbound selection flow 缺少 run preflight: %+v", selectionFlow)
	}
}

func TestRecommendWorkflowsReturnsCreationFallbackWhenNoCommandMatches(t *testing.T) {
	svc := &stubWorkflowMCPService{commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
		{
			CommandName:  "daily-note",
			Title:        "Daily Note",
			Description:  "Write a short daily note.",
			WhenToUse:    "Use for a simple note.",
			Capabilities: []string{"tool"},
			Source:       "workflow",
			WorkflowID:   "wf-note",
			Enabled:      true,
		},
	}}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "recommend_workflows", map[string]any{
		"task": "Coordinate a regulated release approval workflow with multiple specialists.",
	})
	if isError {
		t.Fatalf("recommend_workflows 不应失败: %s", extractWorkflowText(t, result))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	items := payload["items"].([]any)
	if len(items) != 0 {
		t.Fatalf("no-match recommend 不应返回低相关 workflow: %+v", items)
	}
	fallback := payload["fallback"].(map[string]any)
	nextTools := fallback["suggested_next_tools"].([]any)
	if len(nextTools) != 2 ||
		nextTools[0].(map[string]any)["name"] != "list_workflow_templates" ||
		nextTools[1].(map[string]any)["name"] != "create_workflow" {
		t.Fatalf("recommend fallback 不正确: %+v", fallback)
	}
}

func TestListWorkflowTemplatesReturnsTemplateCatalog(t *testing.T) {
	svc := &stubWorkflowMCPService{templates: protocol.WorkflowTemplateList{Items: []protocol.WorkflowTemplate{
		{
			TemplateID:   "room-dag",
			Title:        "Room DAG orchestration",
			Description:  "Coordinate a Room DAG.",
			WhenToUse:    "Use for Room subagent fan-out.",
			CommandName:  "room-flow",
			Capabilities: []string{"agent", "parallel", "retry"},
			Phases: []protocol.WorkflowCommandPhase{
				{Title: "Discovery", Detail: "Clarify work"},
				{Title: "Synthesis"},
			},
			RuntimeHelpers: []protocol.WorkflowTemplateRuntimeHelper{
				{Name: "agent", Signature: "agent(prompt, options)", RecoveryBehavior: "Replay completed node result."},
				{Name: "pipeline", Signature: "pipeline(items, step, options)"},
			},
			RecoveryRules: []protocol.WorkflowTemplateRecoveryRule{
				{Title: "Stable keys define the DAG identity", Detail: "Keep helper keys stable."},
			},
		},
	}}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "list_workflow_templates", nil)
	if isError {
		t.Fatalf("list_workflow_templates 不应失败: %s", extractWorkflowText(t, result))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	items := payload["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("template items = %+v", payload["items"])
	}
	item := items[0].(map[string]any)
	if item["template_id"] != "room-dag" ||
		item["title"] != "Room DAG orchestration" ||
		item["when_to_use"] != "Use for Room subagent fan-out." ||
		item["command_name"] != "room-flow" {
		t.Fatalf("template 输出不正确: %+v", item)
	}
	capabilities := item["capabilities"].([]any)
	phases := item["phases"].([]any)
	if len(capabilities) != 3 || capabilities[0] != "agent" || capabilities[2] != "retry" ||
		len(phases) != 2 || phases[0].(map[string]any)["title"] != "Discovery" {
		t.Fatalf("template capabilities/phases 未输出: %+v", item)
	}
	helpers := item["runtime_helpers"].([]any)
	rules := item["recovery_rules"].([]any)
	if len(helpers) != 2 ||
		helpers[0].(map[string]any)["name"] != "agent" ||
		helpers[0].(map[string]any)["recovery_behavior"] != "Replay completed node result." ||
		len(rules) != 1 ||
		rules[0].(map[string]any)["title"] != "Stable keys define the DAG identity" {
		t.Fatalf("template runtime contract 未输出: %+v", item)
	}
}

func TestCreateWorkflowCreatesRoomDefinitionFromTemplate(t *testing.T) {
	svc := &stubWorkflowMCPService{}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "create_workflow", map[string]any{
		"template_id":     "room-dag",
		"name":            "Generated Flow",
		"title":           "Generated Flow",
		"description":     "Coordinate generated work.",
		"command_name":    "/generated-flow",
		"command_enabled": true,
		"metadata": map[string]any{
			"purpose": "test-model-created-workflow",
		},
		"nodes": []any{
			map[string]any{
				"node_key":      "discover",
				"title":         "Discover",
				"executor_type": "agent",
				"input_schema":  map[string]any{"type": "object"},
			},
			map[string]any{
				"node_key":      "synthesize",
				"title":         "Synthesize",
				"executor_type": "room",
				"depends_on":    []any{"discover"},
				"position":      map[string]any{"x": float64(320), "y": float64(160)},
			},
		},
	})
	if isError {
		t.Fatalf("create_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	request := svc.createDefinitionRequest
	if request.OwnerUserID != "user-1" ||
		request.Scope != "room" ||
		request.RoomID != "room-1" ||
		request.Name != "Generated Flow" ||
		request.Title != "Generated Flow" ||
		request.TemplateID != "room-dag" ||
		request.CommandName != "generated-flow" ||
		request.CommandEnabled == nil ||
		!*request.CommandEnabled {
		t.Fatalf("create definition request 基础字段不正确: %+v", request)
	}
	if svc.createDefinitionAuthUserID != "user-1" {
		t.Fatalf("create_workflow auth user 未注入: %s", svc.createDefinitionAuthUserID)
	}
	if request.Metadata["purpose"] != "test-model-created-workflow" ||
		request.Metadata["created_from"] != "nexus_workflow.create_workflow" {
		t.Fatalf("create metadata 未保留/补充: %+v", request.Metadata)
	}
	if len(request.Nodes) != 2 ||
		request.Nodes[0].NodeKey != "discover" ||
		request.Nodes[0].ExecutorType != protocol.WorkflowExecutorTypeAgent ||
		request.Nodes[0].InputSchema["type"] != "object" ||
		request.Nodes[1].ExecutorType != protocol.WorkflowExecutorTypeRoom ||
		len(request.Nodes[1].DependsOn) != 1 ||
		request.Nodes[1].DependsOn[0] != "discover" ||
		request.Nodes[1].Position["x"] != float64(320) {
		t.Fatalf("create nodes 未正确解析: %+v", request.Nodes)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	definition := payload["definition"].(map[string]any)
	command := payload["command"].(map[string]any)
	suggestion := payload["suggested_next_tool"].(map[string]any)
	if definition["workflow_id"] != "wf-created" ||
		definition["scope"] != "room" ||
		definition["script_available"] != true ||
		command["name"] != "generated-flow" ||
		command["workflow_id"] != "wf-created" {
		t.Fatalf("create_workflow 输出 definition/command 不正确: %+v", payload)
	}
	suggestedArgs := suggestion["args"].(map[string]any)
	if suggestion["name"] != "start_workflow" ||
		suggestedArgs["workflow_id"] != "wf-created" ||
		suggestedArgs["name"] != "generated-flow" {
		t.Fatalf("create_workflow suggested_next_tool 不正确: %+v", suggestion)
	}
}

func TestGetWorkflowDefinitionReturnsVisibleScriptAndAliases(t *testing.T) {
	svc := &stubWorkflowMCPService{
		commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
			{
				CommandName:      "launch-flow",
				Title:            "Launch",
				Description:      "Run launch",
				WhenToUse:        "Use when launching a coordinated Room workflow.",
				DefinitionSource: "file",
				Capabilities:     []string{"agent", "parallel", "retry"},
				FilePath:         "/workspace/.claude/workflows/launch-flow.js",
				Phases: []protocol.WorkflowCommandPhase{
					{Title: "Plan", Detail: "Shape the launch plan"},
				},
				RuntimeHelpers: []protocol.WorkflowTemplateRuntimeHelper{
					{Name: "parallel", Signature: "parallel(tasks, { concurrency?, failFast? })"},
				},
				RecoveryRules: []protocol.WorkflowTemplateRecoveryRule{
					{Title: "Parallel fan-in preserves failed node evidence"},
				},
				Source:     "workflow",
				WorkflowID: "wf-1",
				Enabled:    true,
			},
			{CommandName: "draft-flow", Source: "workflow", WorkflowID: "wf-draft", Enabled: false},
		}},
		definition: &protocol.WorkflowDefinition{
			WorkflowID:     "wf-1",
			OwnerUserID:    "user-1",
			Scope:          "room",
			RoomID:         "room-1",
			Name:           "launch-flow",
			Title:          "Launch",
			Description:    "Run launch",
			CommandName:    "launch-flow",
			CommandEnabled: true,
			Status:         protocol.WorkflowDefinitionStatusActive,
			Script:         "export const meta = { name: 'launch-flow' }\nreturn await agent('launch')",
			Nodes: []protocol.WorkflowNode{
				{NodeID: "node-1", NodeKey: "plan", Title: "Plan", ExecutorType: protocol.WorkflowExecutorTypeAgent},
			},
			Metadata: map[string]any{
				"source":      "file",
				"file_path":   "/workspace/.claude/workflows/launch-flow.js",
				"when_to_use": "Use when launching a coordinated Room workflow.",
				"capabilities": []any{
					"agent",
					"parallel",
					"retry",
				},
				"phases": []any{
					map[string]any{"title": "Plan", "detail": "Shape the launch plan"},
				},
				"runtime_helpers": []any{
					map[string]any{
						"name":              "parallel",
						"signature":         "parallel(tasks, { concurrency?, failFast? })",
						"recovery_behavior": "Replay completed node result.",
					},
				},
				"recovery_rules": []any{
					map[string]any{
						"title":  "Parallel fan-in preserves failed node evidence",
						"detail": "Keep failed nodes targetable.",
					},
				},
				"command_aliases": []any{
					map[string]any{
						"command_name":      "launch",
						"command_file_path": "/workspace/.claude/commands/launch.md",
						"argument_hint":     "<topic>",
						"command_body":      "Workflow({ scriptPath: 'launch-flow.js' })",
					},
				},
			},
			ClaudeTrace: &protocol.WorkflowClaudeTrace{
				RunID:          "wf_123",
				Status:         "killed",
				TotalTokens:    12345,
				TotalToolCalls: 7,
				Subagents: &protocol.WorkflowClaudeSubagentSummary{
					AgentCount:           3,
					TranscriptCount:      3,
					MessageCount:         31,
					ToolUseBlockCount:    5,
					ToolResultBlockCount: 5,
					AgentTypes:           map[string]int64{"workflow-subagent": 3},
				},
			},
		},
	}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "get_workflow_definition", map[string]any{
		"workflow_id": "wf-1",
	})
	if isError {
		t.Fatalf("get_workflow_definition 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.listOwnerUserID != "user-1" || svc.listRoomID != "room-1" ||
		svc.getDefinitionOwnerUserID != "user-1" || svc.getDefinitionWorkflowID != "wf-1" {
		t.Fatalf("scope 未注入: list=%s/%s get=%s/%s", svc.listOwnerUserID, svc.listRoomID, svc.getDefinitionOwnerUserID, svc.getDefinitionWorkflowID)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	definition := payload["definition"].(map[string]any)
	if definition["workflow_id"] != "wf-1" ||
		definition["script"] != "export const meta = { name: 'launch-flow' }\nreturn await agent('launch')" ||
		definition["script_available"] != true {
		t.Fatalf("definition output = %+v", definition)
	}
	capabilities := definition["capabilities"].([]any)
	phases := definition["phases"].([]any)
	runtimeHelpers := definition["runtime_helpers"].([]any)
	recoveryRules := definition["recovery_rules"].([]any)
	if definition["when_to_use"] != "Use when launching a coordinated Room workflow." ||
		len(capabilities) != 3 ||
		capabilities[1] != "parallel" ||
		len(phases) != 1 ||
		phases[0].(map[string]any)["title"] != "Plan" ||
		len(runtimeHelpers) != 1 ||
		runtimeHelpers[0].(map[string]any)["name"] != "parallel" ||
		len(recoveryRules) != 1 ||
		recoveryRules[0].(map[string]any)["title"] != "Parallel fan-in preserves failed node evidence" {
		t.Fatalf("definition runtime contract = %+v", definition)
	}
	claudeTrace := definition["claude_trace"].(map[string]any)
	subagents := claudeTrace["subagents"].(map[string]any)
	agentTypes := subagents["agent_types"].(map[string]any)
	if claudeTrace["run_id"] != "wf_123" ||
		claudeTrace["status"] != "killed" ||
		claudeTrace["total_tokens"] != float64(12345) ||
		subagents["agent_count"] != float64(3) ||
		subagents["message_count"] != float64(31) ||
		agentTypes["workflow-subagent"] != float64(3) {
		t.Fatalf("claude trace summary 未输出: %+v", claudeTrace)
	}
	nodes := definition["nodes"].([]any)
	if len(nodes) != 1 || nodes[0].(map[string]any)["node_key"] != "plan" {
		t.Fatalf("definition nodes = %+v", definition["nodes"])
	}
	metadata := definition["metadata"].(map[string]any)
	aliases := metadata["command_aliases"].([]any)
	firstAlias := aliases[0].(map[string]any)
	if firstAlias["command_file_path"] != "/workspace/.claude/commands/launch.md" {
		t.Fatalf("definition command aliases = %+v", aliases)
	}
	if _, exists := firstAlias["command_body"]; exists {
		t.Fatalf("command_body should be hidden by default: %+v", firstAlias)
	}
	matched := payload["matched_command"].(map[string]any)
	matchedHelpers := matched["runtime_helpers"].([]any)
	matchedRules := matched["recovery_rules"].([]any)
	if matched["name"] != "launch-flow" ||
		matched["workflow_id"] != "wf-1" ||
		len(matchedHelpers) != 1 ||
		matchedHelpers[0].(map[string]any)["name"] != "parallel" ||
		len(matchedRules) != 1 ||
		matchedRules[0].(map[string]any)["title"] != "Parallel fan-in preserves failed node evidence" {
		t.Fatalf("matched command = %+v", matched)
	}
}

func TestGetWorkflowDefinitionCanOmitScriptAndIncludeCommandBody(t *testing.T) {
	svc := &stubWorkflowMCPService{
		commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
			{CommandName: "launch-flow", Source: "workflow", WorkflowID: "wf-1", Enabled: true},
		}},
		definition: &protocol.WorkflowDefinition{
			WorkflowID: "wf-1",
			Name:       "launch-flow",
			Title:      "Launch",
			Status:     protocol.WorkflowDefinitionStatusActive,
			Script:     "return await agent('launch')",
			Metadata: map[string]any{
				"command_aliases": []map[string]any{
					{
						"command_name": "launch",
						"command_body": "Workflow({ name: 'launch-flow' })",
					},
				},
			},
		},
	}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "get_workflow_definition", map[string]any{
		"name":                 "/launch-flow",
		"include_script":       false,
		"include_command_body": true,
	})
	if isError {
		t.Fatalf("get_workflow_definition 不应失败: %s", extractWorkflowText(t, result))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	definition := payload["definition"].(map[string]any)
	if _, exists := definition["script"]; exists {
		t.Fatalf("script should be omitted: %+v", definition)
	}
	if definition["script_available"] != true || definition["script_size_bytes"] == nil {
		t.Fatalf("script availability lost: %+v", definition)
	}
	metadata := definition["metadata"].(map[string]any)
	aliases := metadata["command_aliases"].([]any)
	firstAlias := aliases[0].(map[string]any)
	if firstAlias["command_body"] != "Workflow({ name: 'launch-flow' })" {
		t.Fatalf("command_body should be included: %+v", firstAlias)
	}
}

func TestGetWorkflowDefinitionRequiresVisibleWorkflowCommand(t *testing.T) {
	svc := &stubWorkflowMCPService{
		commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
			{CommandName: "hidden-flow", Source: "workflow", WorkflowID: "wf-hidden", Enabled: false},
			{CommandName: "other-flow", Source: "workflow", WorkflowID: "wf-other", Enabled: true},
		}},
	}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "get_workflow_definition", map[string]any{
		"workflow_id": "wf-hidden",
	})
	if !isError {
		t.Fatalf("get_workflow_definition 应拒绝不可见 workflow: %s", extractWorkflowText(t, result))
	}
	if svc.getDefinitionWorkflowID != "" {
		t.Fatalf("不可见 workflow 不应读取 definition: %s", svc.getDefinitionWorkflowID)
	}
}

func TestListWorkflowsReturnsOnlyEnabledWorkflowCommands(t *testing.T) {
	svc := &stubWorkflowMCPService{commands: protocol.WorkflowCommandList{Items: []protocol.WorkflowCommand{
		{CommandName: "workflows", Title: "Workflows", Source: "system", Enabled: true},
		{CommandName: "draft-flow", Title: "Draft", Source: "workflow", WorkflowID: "wf-draft", Enabled: false},
		{
			CommandName:                  "launch-flow",
			Title:                        "Launch",
			Description:                  "Run launch",
			WhenToUse:                    "Use when launching a coordinated Room workflow.",
			ArgumentHint:                 "<topic>",
			RequiresCommandOrchestration: true,
			DefinitionSource:             "file",
			TemplateID:                   "room-dag",
			TemplateTitle:                "Room DAG orchestration",
			Capabilities:                 []string{"agent", "room", "retry"},
			FilePath:                     "/workspace/.claude/workflows/launch-flow.js",
			CommandFilePath:              "/workspace/.claude/commands/launch.md",
			ArgsTemplate:                 map[string]any{"topic": "<topic>"},
			Phases: []protocol.WorkflowCommandPhase{
				{Title: "Plan", Detail: "Shape the launch plan"},
				{Title: "Execute"},
			},
			RuntimeHelpers: []protocol.WorkflowTemplateRuntimeHelper{
				{Name: "parallel", Signature: "parallel(tasks, { concurrency?, failFast? })"},
			},
			RecoveryRules: []protocol.WorkflowTemplateRecoveryRule{
				{Title: "Parallel fan-in preserves failed node evidence"},
			},
			ClaudeTrace: &protocol.WorkflowClaudeTrace{
				RunID:          "wf_123",
				Status:         "completed",
				TotalTokens:    456,
				TotalToolCalls: 9,
				Subagents: &protocol.WorkflowClaudeSubagentSummary{
					AgentCount:        2,
					TranscriptCount:   2,
					ToolUseBlockCount: 4,
				},
			},
			Source:     "workflow",
			WorkflowID: "wf-1",
			Enabled:    true,
		},
	}}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "list_workflows", nil)
	if isError {
		t.Fatalf("list_workflows 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.listOwnerUserID != "user-1" || svc.listRoomID != "room-1" || svc.listAuthUserID != "user-1" {
		t.Fatalf("scope 未注入: owner=%s room=%s auth=%s", svc.listOwnerUserID, svc.listRoomID, svc.listAuthUserID)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	items := payload["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["name"] != "launch-flow" {
		t.Fatalf("workflow command 过滤不正确: %+v", payload["items"])
	}
	if items[0].(map[string]any)["when_to_use"] != "Use when launching a coordinated Room workflow." {
		t.Fatalf("workflow when_to_use 未输出: %+v", items[0])
	}
	if items[0].(map[string]any)["argument_hint"] != "<topic>" ||
		items[0].(map[string]any)["requires_command_orchestration"] != true {
		t.Fatalf("workflow launch hints 未输出: %+v", items[0])
	}
	if items[0].(map[string]any)["definition_source"] != "file" ||
		items[0].(map[string]any)["file_path"] != "/workspace/.claude/workflows/launch-flow.js" ||
		items[0].(map[string]any)["command_file_path"] != "/workspace/.claude/commands/launch.md" {
		t.Fatalf("workflow source metadata 未输出: %+v", items[0])
	}
	if items[0].(map[string]any)["template_id"] != "room-dag" ||
		items[0].(map[string]any)["template_title"] != "Room DAG orchestration" {
		t.Fatalf("workflow template metadata 未输出: %+v", items[0])
	}
	capabilities, _ := items[0].(map[string]any)["capabilities"].([]any)
	if len(capabilities) != 3 || capabilities[0] != "agent" || capabilities[2] != "retry" {
		t.Fatalf("workflow capabilities 未输出: %+v", items[0])
	}
	argsTemplate, _ := items[0].(map[string]any)["args_template"].(map[string]any)
	if argsTemplate["topic"] != "<topic>" {
		t.Fatalf("workflow args_template 未输出: %+v", items[0])
	}
	phases, _ := items[0].(map[string]any)["phases"].([]any)
	if len(phases) != 2 ||
		phases[0].(map[string]any)["title"] != "Plan" ||
		phases[0].(map[string]any)["detail"] != "Shape the launch plan" ||
		phases[1].(map[string]any)["title"] != "Execute" {
		t.Fatalf("workflow phases 未输出: %+v", items[0])
	}
	runtimeHelpers, _ := items[0].(map[string]any)["runtime_helpers"].([]any)
	recoveryRules, _ := items[0].(map[string]any)["recovery_rules"].([]any)
	if len(runtimeHelpers) != 1 ||
		runtimeHelpers[0].(map[string]any)["name"] != "parallel" ||
		runtimeHelpers[0].(map[string]any)["signature"] != "parallel(tasks, { concurrency?, failFast? })" ||
		len(recoveryRules) != 1 ||
		recoveryRules[0].(map[string]any)["title"] != "Parallel fan-in preserves failed node evidence" {
		t.Fatalf("workflow runtime contract 未输出: %+v", items[0])
	}
	claudeTrace := items[0].(map[string]any)["claude_trace"].(map[string]any)
	subagents := claudeTrace["subagents"].(map[string]any)
	if claudeTrace["run_id"] != "wf_123" ||
		claudeTrace["status"] != "completed" ||
		claudeTrace["total_tokens"] != float64(456) ||
		subagents["agent_count"] != float64(2) ||
		subagents["tool_use_block_count"] != float64(4) {
		t.Fatalf("workflow claude trace 未输出: %+v", items[0])
	}
}

func TestStartWorkflowBindsRoomGoalAndArgs(t *testing.T) {
	svc := &stubWorkflowMCPService{}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"name": "/launch-flow",
		"args": map[string]any{
			"topic": "workflow design",
		},
		"prompt":         "research workflow design",
		"correlation_id": "corr-1",
	})
	if isError {
		t.Fatalf("start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.createCommandName != "launch-flow" {
		t.Fatalf("command name = %q, want launch-flow", svc.createCommandName)
	}
	request := svc.createRequest
	if request.OwnerUserID != "user-1" ||
		request.RoomID != "room-1" ||
		request.ConversationID != "conversation-1" ||
		request.SessionKey != protocol.BuildRoomSharedSessionKey("conversation-1") ||
		request.GoalID != "goal-1" {
		t.Fatalf("workflow run scope 未绑定: %+v", request)
	}
	if svc.createAuthUserID != "user-1" {
		t.Fatalf("auth user 未注入: %s", svc.createAuthUserID)
	}
	if request.Input["trigger"] != "workflow_tool" ||
		request.Input["command_name"] != "launch-flow" ||
		request.Input["prompt"] != "research workflow design" ||
		request.Input["correlation_id"] != "corr-1" {
		t.Fatalf("workflow input 基础字段不正确: %+v", request.Input)
	}
	args := request.Input["args"].(map[string]any)
	if args["topic"] != "workflow design" {
		t.Fatalf("structured args 未保留: %+v", request.Input["args"])
	}
	if raw := request.Input["raw"].(string); !strings.Contains(raw, `"args":{"topic":"workflow design"}`) {
		t.Fatalf("workflow raw call 未记录结构化 args: %s", raw)
	}
	budget := request.Input["goal_budget"].(map[string]int64)
	if budget["total"] != 1000 || budget["used"] != 250 || budget["remaining"] != 750 {
		t.Fatalf("goal budget 未注入: %+v", budget)
	}
	decision := request.Decision["workflow_recommendation"].(map[string]any)
	decisionScope := decision["scope"].(map[string]any)
	decisionSelected := decision["selected"].(map[string]any)
	decisionPreflight := decision["preflight"].(map[string]any)
	if decision["trigger"] != "mcp_start_workflow" ||
		decisionScope["goal_scope"] != "current_goal" ||
		decisionScope["goal_id"] != "goal-1" ||
		decisionSelected["name"] != "launch-flow" ||
		decisionPreflight["checked"] != true ||
		decisionPreflight["recommended_tool"] != "recommend_workflows" {
		t.Fatalf("start_workflow launch decision 不正确: %+v", request.Decision)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	run := payload["run"].(map[string]any)
	if run["run_id"] != "run-1" || run["goal_id"] != "goal-1" {
		t.Fatalf("run 输出不正确: %+v", run)
	}
	launchDecision := run["launch_decision"].(map[string]any)
	launchRecommendation := launchDecision["workflow_recommendation"].(map[string]any)
	if launchRecommendation["trigger"] != "mcp_start_workflow" {
		t.Fatalf("start_workflow run detail 未输出 launch decision: %+v", launchDecision)
	}
	if run["latest_phase"] != "Dispatch" {
		t.Fatalf("start_workflow 应输出当前 phase: %+v", run)
	}
	progress := run["progress"].(map[string]any)
	recovery := run["recovery"].(map[string]any)
	nodeRuns := run["node_runs"].([]any)
	if progress["active_node_count"] != float64(1) ||
		recovery["state"] != "waiting_for_node" ||
		recovery["next_action"] != "wait_for_active_nodes" ||
		len(nodeRuns) != 1 ||
		nodeRuns[0].(map[string]any)["node_run_id"] != "node-active" {
		t.Fatalf("start_workflow 未输出可判断下一步的 run detail: %+v", run)
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"name":   "launch-flow",
		"prompt": "research workflow design",
	})
	if isError {
		t.Fatalf("prompt-only start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if request := svc.createRequest; request.Input["args"] != "research workflow design" ||
		!strings.Contains(request.Input["raw"].(string), `"args":"research workflow design"`) {
		t.Fatalf("prompt-only workflow input = %+v", request.Input)
	}
}

func TestStartWorkflowCanUseWorkflowIDFromListWorkflows(t *testing.T) {
	svc := &stubWorkflowMCPService{}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"workflow_id": "wf-listed",
		"args": map[string]any{
			"topic": "workflow recovery",
		},
		"correlation_id": "corr-id",
	})
	if isError {
		t.Fatalf("workflow_id start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.createWorkflowID != "wf-listed" {
		t.Fatalf("workflow id = %q, want wf-listed", svc.createWorkflowID)
	}
	if svc.createCommandName != "" {
		t.Fatalf("workflow_id launch should not use command resolver, got command %q", svc.createCommandName)
	}
	request := svc.createRequest
	if request.OwnerUserID != "user-1" ||
		request.RoomID != "room-1" ||
		request.ConversationID != "conversation-1" ||
		request.SessionKey != protocol.BuildRoomSharedSessionKey("conversation-1") ||
		request.GoalID != "goal-1" {
		t.Fatalf("workflow run scope 未绑定: %+v", request)
	}
	if request.Input["trigger"] != "workflow_tool" ||
		request.Input["workflow_id"] != "wf-listed" ||
		request.Input["command_name"] != nil ||
		request.Input["correlation_id"] != "corr-id" {
		t.Fatalf("workflow_id input 基础字段不正确: %+v", request.Input)
	}
	decision := request.Decision["workflow_recommendation"].(map[string]any)
	decisionScope := decision["scope"].(map[string]any)
	decisionSelected := decision["selected"].(map[string]any)
	if decision["trigger"] != "mcp_start_workflow" ||
		decisionScope["goal_scope"] != "current_goal" ||
		decisionSelected["workflow_id"] != "wf-listed" {
		t.Fatalf("workflow_id start_workflow launch decision 不正确: %+v", request.Decision)
	}
	args := request.Input["args"].(map[string]any)
	if args["topic"] != "workflow recovery" {
		t.Fatalf("structured args 未保留: %+v", request.Input["args"])
	}
	raw := request.Input["raw"].(string)
	if !strings.Contains(raw, `"name":"wf-listed"`) ||
		!strings.Contains(raw, `"args":{"topic":"workflow recovery"}`) {
		t.Fatalf("workflow_id raw call 未记录: %s", raw)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	run := payload["run"].(map[string]any)
	if run["workflow_id"] != "wf-listed" || run["goal_id"] != "goal-1" {
		t.Fatalf("run 输出不正确: %+v", run)
	}
}

func TestStartWorkflowResolvesClaudeScriptPath(t *testing.T) {
	svc := &stubWorkflowMCPService{}
	scriptPath := "/workspace/.claude/plugins/code-modernization/workflows/harden-scan.js"
	result, isError := callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"scriptPath": scriptPath,
		"args":       map[string]any{"system": "billing"},
	})
	if isError {
		t.Fatalf("scriptPath start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.resolveScriptPathOwner != "user-1" || svc.resolveScriptPath != scriptPath {
		t.Fatalf("scriptPath resolve scope = owner %s path %s", svc.resolveScriptPathOwner, svc.resolveScriptPath)
	}
	if svc.createWorkflowID != "wf-script" || svc.createRequest.ScriptPath != scriptPath {
		t.Fatalf("scriptPath should create resolved workflow run: workflow=%q request=%+v", svc.createWorkflowID, svc.createRequest)
	}
	if svc.listRunGoalScope != protocol.WorkflowRunGoalScopeCurrentGoal ||
		svc.listRunLimit != 10 {
		t.Fatalf("scriptPath should still run duplicate preflight: goalScope=%s limit=%d", svc.listRunGoalScope, svc.listRunLimit)
	}
	if svc.createRequest.Input["script_path"] != scriptPath ||
		svc.createRequest.Input["command_name"] != "script-flow" ||
		!strings.Contains(svc.createRequest.Input["raw"].(string), `"scriptPath":"`+scriptPath+`"`) {
		t.Fatalf("scriptPath input = %+v", svc.createRequest.Input)
	}
	decision := svc.createRequest.Decision["workflow_recommendation"].(map[string]any)
	selected := decision["selected"].(map[string]any)
	if selected["workflow_id"] != "wf-script" ||
		selected["name"] != "script-flow" ||
		selected["script_path"] != scriptPath {
		t.Fatalf("scriptPath decision = %+v", decision)
	}
}

func TestStartWorkflowRecordsUnboundLaunchDecisionWithoutGoal(t *testing.T) {
	svc := &stubWorkflowMCPService{}
	scope := workflowScope()
	scope.CurrentGoalID = ""
	scope.GoalBudget = nil
	result, isError := callWorkflowTool(t, svc, scope, "start_workflow", map[string]any{
		"name":   "launch-flow",
		"prompt": "research workflow recovery",
	})
	if isError {
		t.Fatalf("unbound start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	request := svc.createRequest
	if request.GoalID != "" {
		t.Fatalf("unbound start_workflow 不应绑定 Goal: %+v", request)
	}
	if svc.listRunGoalScope != protocol.WorkflowRunGoalScopeUnbound ||
		svc.listRunGoalID != "" {
		t.Fatalf("unbound start_workflow preflight scope 不正确: goal=%s scope=%s", svc.listRunGoalID, svc.listRunGoalScope)
	}
	decision := request.Decision["workflow_recommendation"].(map[string]any)
	decisionScope := decision["scope"].(map[string]any)
	decisionSelected := decision["selected"].(map[string]any)
	decisionPreflight := decision["preflight"].(map[string]any)
	if decision["trigger"] != "mcp_start_workflow" ||
		decisionScope["goal_scope"] != "unbound" ||
		decisionScope["goal_id"] != "" ||
		decisionSelected["name"] != "launch-flow" ||
		decisionPreflight["checked"] != true {
		t.Fatalf("unbound start_workflow launch decision 不正确: %+v", request.Decision)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	run := payload["run"].(map[string]any)
	launchDecision := run["launch_decision"].(map[string]any)
	recommendation := launchDecision["workflow_recommendation"].(map[string]any)
	outputScope := recommendation["scope"].(map[string]any)
	if outputScope["goal_scope"] != "unbound" {
		t.Fatalf("unbound start_workflow run detail 未输出作用域: %+v", launchDecision)
	}
}

func TestStartWorkflowResumeFromRunIDUsesExistingRun(t *testing.T) {
	svc := &stubWorkflowMCPService{
		run: &protocol.WorkflowRun{
			RunID:          "run-existing",
			WorkflowID:     "wf-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusPaused,
		},
	}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"resumeFromRunId": "run-existing",
	})
	if isError {
		t.Fatalf("resumeFromRunId start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.createCommandName != "" || svc.createWorkflowID != "" {
		t.Fatalf("resumeFromRunId should not create a run: command=%q workflow=%q", svc.createCommandName, svc.createWorkflowID)
	}
	if svc.resumeRunID != "run-existing" ||
		svc.resumeRequest.OwnerUserID != "user-1" ||
		svc.resumeRequest.Reason != "resumeFromRunId start_workflow request." {
		t.Fatalf("resumeFromRunId request = run %s %+v", svc.resumeRunID, svc.resumeRequest)
	}
	if svc.getRunID != "run-existing" ||
		svc.getOwnerUserID != "user-1" {
		t.Fatalf("resumeFromRunId scope check = owner %s run %s", svc.getOwnerUserID, svc.getRunID)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	if payload["action"] != "start_workflow_resumed" {
		t.Fatalf("resumeFromRunId payload = %+v", payload)
	}
}

func TestStartWorkflowRequiresPreflightResolutionForMatchingRuns(t *testing.T) {
	svc := &stubWorkflowMCPService{runs: protocol.WorkflowRunList{Items: []protocol.WorkflowRun{
		{
			RunID:          "run-existing",
			WorkflowID:     "wf-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "launch-flow"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{
					NodeRunID: "node-active",
					NodeKey:   "research",
					Attempt:   1,
					Status:    protocol.WorkflowNodeRunStatusRunning,
					TaskID:    "task-active",
				},
			},
		},
	}}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"name":   "launch-flow",
		"prompt": "research workflow recovery",
	})
	if isError {
		t.Fatalf("start_workflow preflight should return guidance, not an error: %s", extractWorkflowText(t, result))
	}
	if svc.createCommandName != "" || svc.createRequest.Input != nil {
		t.Fatalf("start_workflow should not create a duplicate before preflight resolution: command=%s request=%+v", svc.createCommandName, svc.createRequest)
	}
	if svc.listRunGoalScope != protocol.WorkflowRunGoalScopeCurrentGoal ||
		svc.listRunGoalID != "goal-1" ||
		svc.listRunLimit != 10 {
		t.Fatalf("start_workflow preflight scope 不正确: goal=%s scope=%s limit=%d", svc.listRunGoalID, svc.listRunGoalScope, svc.listRunLimit)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("工具输出不是 JSON: %v", err)
	}
	if payload["action"] != "start_workflow_preflight_required" {
		t.Fatalf("unexpected preflight payload: %+v", payload)
	}
	preflight := payload["preflight"].(map[string]any)
	if preflight["checked"] != true ||
		preflight["goal_scope"] != "current_goal" ||
		preflight["count"] != float64(1) {
		t.Fatalf("preflight output 不正确: %+v", preflight)
	}
	matchingRuns := payload["matching_runs"].([]any)
	if len(matchingRuns) != 1 ||
		matchingRuns[0].(map[string]any)["run_id"] != "run-existing" {
		t.Fatalf("matching runs 不正确: %+v", matchingRuns)
	}
	override := payload["override"].(map[string]any)
	overrideArgs := override["args"].(map[string]any)
	if override["tool"] != "start_workflow" ||
		overrideArgs["name"] != "launch-flow" ||
		overrideArgs["allow_duplicate"] != true {
		t.Fatalf("override guidance 不正确: %+v", override)
	}
	nextTools := payload["suggested_next_tools"].([]any)
	if len(nextTools) != 1 ||
		nextTools[0].(map[string]any)["name"] != "get_workflow_run" ||
		nextTools[0].(map[string]any)["args"].(map[string]any)["run_id"] != "run-existing" {
		t.Fatalf("preflight next tools 不正确: %+v", nextTools)
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "start_workflow", map[string]any{
		"name":            "launch-flow",
		"prompt":          "research workflow recovery",
		"allow_duplicate": true,
	})
	if isError {
		t.Fatalf("allow_duplicate start_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.createCommandName != "launch-flow" {
		t.Fatalf("allow_duplicate should create run, command=%q", svc.createCommandName)
	}
	decision := svc.createRequest.Decision["workflow_recommendation"].(map[string]any)
	decisionPreflight := decision["preflight"].(map[string]any)
	if decisionPreflight["checked"] != false ||
		decisionPreflight["allow_duplicate"] != true {
		t.Fatalf("allow_duplicate decision preflight 不正确: %+v", decisionPreflight)
	}

	resumeSvc := &stubWorkflowMCPService{runs: svc.runs}
	result, isError = callWorkflowTool(t, resumeSvc, workflowScope(), "start_workflow", map[string]any{
		"name":            "launch-flow",
		"prompt":          "research workflow recovery",
		"resumeFromRunId": "run-existing",
	})
	if isError {
		t.Fatalf("resumeFromRunId start_workflow with name 不应失败: %s", extractWorkflowText(t, result))
	}
	if resumeSvc.listRunLimit != 0 {
		t.Fatalf("resumeFromRunId should bypass duplicate preflight, limit=%d", resumeSvc.listRunLimit)
	}
	if resumeSvc.createCommandName != "launch-flow" ||
		resumeSvc.createRequest.ResumeFromRunID != "run-existing" {
		t.Fatalf("resumeFromRunId should pass through command create request: command=%q request=%+v", resumeSvc.createCommandName, resumeSvc.createRequest)
	}
}

func TestWorkflowRunManagementToolsUseCurrentRoomScope(t *testing.T) {
	svc := &stubWorkflowMCPService{runs: protocol.WorkflowRunList{Items: []protocol.WorkflowRun{
		{
			RunID:          "run-1",
			WorkflowID:     "wf-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusFailed,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "deep-research"},
			Events: []protocol.WorkflowEvent{
				{
					EventID:   "event-phases",
					RunID:     "run-1",
					EventType: "script_yielded",
					Payload:   map[string]any{"phases": []any{"Discovery", "Verify"}},
				},
			},
			NodeRuns: []protocol.WorkflowNodeRun{
				{NodeRunID: "node-stale-failed", NodeKey: "prepare", Attempt: 1, Status: protocol.WorkflowNodeRunStatusFailed, Error: "stale failure"},
				{NodeRunID: "node-succeeded", NodeKey: "prepare", Attempt: 2, Status: protocol.WorkflowNodeRunStatusSucceeded},
				{
					NodeRunID: "node-failed",
					NodeKey:   "verify",
					Attempt:   1,
					Status:    protocol.WorkflowNodeRunStatusFailed,
					Input: map[string]any{
						"agent_type": "code-modernization:legacy-analyst",
						"phase":      "Verification",
					},
					Error: "boom",
				},
			},
		},
		{
			RunID:          "run-active",
			WorkflowID:     "wf-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "deep-research"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{
					NodeRunID: "node-active",
					NodeKey:   "search",
					Attempt:   1,
					Status:    protocol.WorkflowNodeRunStatusRunning,
					TaskID:    "task-active",
					Input: map[string]any{
						"agent_type": "general-purpose",
						"phase":      "Search",
					},
				},
			},
		},
		{
			RunID:          "run-missing-task",
			WorkflowID:     "wf-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "deep-research"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{NodeRunID: "node-missing-task", NodeKey: "search", Attempt: 1, Status: protocol.WorkflowNodeRunStatusRunning},
			},
		},
		{
			RunID:          "run-child-active",
			WorkflowID:     "wf-parent",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "parent-flow"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{
					NodeRunID:    "node-child",
					NodeKey:      "child:research",
					Attempt:      1,
					Status:       protocol.WorkflowNodeRunStatusRunning,
					ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
					Input: map[string]any{
						"checkpoint": "child:research",
						"phase":      "Research",
					},
					Output: map[string]any{
						"child_run_id":      "run-child",
						"child_workflow_id": "wf-child",
						"workflow_call_key": "v1:child",
						"status":            "running",
					},
				},
			},
		},
		{
			RunID:          "run-human",
			WorkflowID:     "wf-human",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusPaused,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "human-flow"},
			Events: []protocol.WorkflowEvent{
				{
					EventID:   "event-human",
					RunID:     "run-human",
					EventType: "script_waiting_for_human",
					Payload: map[string]any{
						"human_calls": []any{map[string]any{
							"key":        "human:approval",
							"label":      "approval",
							"checkpoint": "approval",
							"phase":      "Review",
							"prompt":     "Approve continuation",
							"schema": map[string]any{
								"type":     "object",
								"required": []any{"approved"},
								"properties": map[string]any{
									"approved": map[string]any{"type": "boolean", "title": "Approved"},
								},
							},
						}},
						"state": map[string]any{
							"__human_checkpoints": map[string]any{
								"human:approval": map[string]any{
									"status": "waiting",
									"prompt": "Approve continuation",
									"schema": map[string]any{
										"type":     "object",
										"required": []any{"approved"},
										"properties": map[string]any{
											"approved": map[string]any{"type": "boolean", "title": "Approved"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			RunID:          "run-child-startup",
			WorkflowID:     "wf-parent",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input:          map[string]any{"trigger": "workflow_tool", "command_name": "parent-flow"},
			NodeRuns: []protocol.WorkflowNodeRun{
				{
					NodeRunID:    "node-child-startup",
					NodeKey:      "child:startup",
					Attempt:      1,
					Status:       protocol.WorkflowNodeRunStatusRunning,
					ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
					Output: map[string]any{
						"child_workflow_id": "wf-child",
						"workflow_call_key": "v1:child-startup",
					},
				},
			},
		},
	}}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "list_workflow_runs", map[string]any{"limit": 70})
	if isError {
		t.Fatalf("list_workflow_runs 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.getOwnerUserID != "user-1" ||
		svc.listRunRoomID != "room-1" ||
		svc.listRunConvID != "conversation-1" ||
		svc.listRunGoalID != "goal-1" ||
		svc.listRunGoalScope != protocol.WorkflowRunGoalScopeCurrentGoal ||
		svc.listRunLimit != 50 {
		t.Fatalf("run list scope/filter 不正确: owner=%s room=%s conversation=%s goal=%s scope=%s limit=%d", svc.getOwnerUserID, svc.listRunRoomID, svc.listRunConvID, svc.listRunGoalID, svc.listRunGoalScope, svc.listRunLimit)
	}
	var listPayload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &listPayload); err != nil {
		t.Fatalf("list output 不是 JSON: %v", err)
	}
	scope := listPayload["scope"].(map[string]any)
	if scope["goal_scope"] != "current_goal" || scope["goal_id"] != "goal-1" ||
		scope["room_id"] != "room-1" || scope["conversation_id"] != "conversation-1" {
		t.Fatalf("run list scope output 不正确: %+v", scope)
	}
	items := listPayload["items"].([]any)
	if items[0].(map[string]any)["latest_phase"] != "Verify" {
		t.Fatalf("run list latest_phase 未从 phases 输出: %+v", items[0])
	}
	progress := items[0].(map[string]any)["progress"].(map[string]any)
	if progress["node_count"] != float64(2) ||
		progress["node_run_count"] != float64(3) ||
		progress["completed_node_count"] != float64(2) ||
		progress["succeeded_node_count"] != float64(1) ||
		progress["failed_node_count"] != float64(1) ||
		progress["retryable_node_count"] != float64(1) {
		t.Fatalf("run progress 未按最新 attempt 输出: %+v", progress)
	}
	retryable := items[0].(map[string]any)["retryable_node_runs"].([]any)
	if len(retryable) != 1 ||
		retryable[0].(map[string]any)["node_run_id"] != "node-failed" ||
		retryable[0].(map[string]any)["workflow_phase"] != "Verification" ||
		retryable[0].(map[string]any)["workflow_agent_type"] != "code-modernization:legacy-analyst" {
		t.Fatalf("retryable nodes 未输出: %+v", listPayload)
	}
	recovery := items[0].(map[string]any)["recovery"].(map[string]any)
	if recovery["state"] != "retryable_node" ||
		recovery["next_action"] != "retry_workflow_node" ||
		recovery["can_retry"] != true ||
		recovery["can_resume"] != false ||
		recovery["can_cancel"] != false {
		t.Fatalf("run recovery 摘要不正确: %+v", recovery)
	}
	suggestedTools := recovery["suggested_tools"].([]any)
	if len(suggestedTools) != 1 ||
		suggestedTools[0].(map[string]any)["name"] != "retry_workflow_node" ||
		suggestedTools[0].(map[string]any)["args"].(map[string]any)["node_run_id"] != "node-failed" {
		t.Fatalf("run recovery suggested tools 不正确: %+v", suggestedTools)
	}
	retryAction := workflowSuggestedActionByName(t, recovery["suggested_actions"].([]any), "retry_workflow_node")
	if retryAction["tool"] != "retry_workflow_node" ||
		retryAction["priority"] != float64(10) ||
		retryAction["kind"] != "primary" ||
		retryAction["node_run_id"] != "node-failed" ||
		retryAction["node_key"] != "verify" ||
		retryAction["status"] != "failed" ||
		retryAction["phase"] != "Verification" ||
		retryAction["agent_type"] != "code-modernization:legacy-analyst" ||
		retryAction["args"].(map[string]any)["run_id"] != "run-1" {
		t.Fatalf("run recovery suggested action 不正确: %+v", retryAction)
	}
	result, isError = callWorkflowTool(t, svc, workflowScope(), "list_workflow_runs", map[string]any{"goal_scope": "room", "limit": 2})
	if isError {
		t.Fatalf("room-scoped list_workflow_runs 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.listRunGoalID != "" || svc.listRunGoalScope != protocol.WorkflowRunGoalScopeRoom || svc.listRunLimit != 2 {
		t.Fatalf("room scoped run list filter 不正确: goal=%s scope=%s limit=%d", svc.listRunGoalID, svc.listRunGoalScope, svc.listRunLimit)
	}
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &listPayload); err != nil {
		t.Fatalf("room scope list output 不是 JSON: %v", err)
	}
	scope = listPayload["scope"].(map[string]any)
	if scope["goal_scope"] != "room" || scope["goal_id"] != "" {
		t.Fatalf("room scope output 不正确: %+v", scope)
	}
	result, isError = callWorkflowTool(t, svc, workflowScope(), "list_workflow_runs", map[string]any{"goal_scope": "unbound", "limit": 3})
	if isError {
		t.Fatalf("unbound-scoped list_workflow_runs 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.listRunGoalID != "" || svc.listRunGoalScope != protocol.WorkflowRunGoalScopeUnbound || svc.listRunLimit != 3 {
		t.Fatalf("unbound scoped run list filter 不正确: goal=%s scope=%s limit=%d", svc.listRunGoalID, svc.listRunGoalScope, svc.listRunLimit)
	}
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &listPayload); err != nil {
		t.Fatalf("unbound scope list output 不是 JSON: %v", err)
	}
	scope = listPayload["scope"].(map[string]any)
	if scope["goal_scope"] != "unbound" || scope["goal_id"] != "" {
		t.Fatalf("unbound scope output 不正确: %+v", scope)
	}
	activeRecovery := workflowRunItemByID(t, items, "run-active")["recovery"].(map[string]any)
	activeNodeRuns := activeRecovery["active_node_runs"].([]any)
	activeRedispatchNodes := activeRecovery["redispatch_active_node_runs"].([]any)
	if activeRecovery["state"] != "waiting_for_node" ||
		activeRecovery["next_action"] != "wait_for_active_nodes" ||
		activeRecovery["can_resume"] != false ||
		activeRecovery["can_redispatch_active"] != true ||
		activeRecovery["can_pause"] != true ||
		activeRecovery["can_cancel"] != true ||
		len(activeNodeRuns) != 1 ||
		len(activeRedispatchNodes) != 1 ||
		activeNodeRuns[0].(map[string]any)["node_run_id"] != "node-active" {
		t.Fatalf("active run recovery 摘要不正确: %+v", activeRecovery)
	}
	activeSuggestedTools := activeRecovery["suggested_tools"].([]any)
	if !workflowSuggestedToolsHasRedispatchActive(activeSuggestedTools, "run-active") {
		t.Fatalf("active run recovery 未建议 redispatch_active: %+v", activeSuggestedTools)
	}
	activeActions := activeRecovery["suggested_actions"].([]any)
	waitAction := workflowSuggestedActionByName(t, activeActions, "wait_for_active_nodes")
	if waitAction["tool"] != nil ||
		waitAction["kind"] != "wait" ||
		!workflowStringListHas(waitAction["active_node_run_ids"].([]any), "node-active") {
		t.Fatalf("active run wait action 不正确: %+v", waitAction)
	}
	waitContexts := waitAction["node_contexts"].([]any)
	if len(waitContexts) != 1 ||
		waitContexts[0].(map[string]any)["node_run_id"] != "node-active" ||
		waitContexts[0].(map[string]any)["phase"] != "Search" ||
		waitContexts[0].(map[string]any)["agent_type"] != "general-purpose" {
		t.Fatalf("active run wait action context 不正确: %+v", waitAction)
	}
	redispatchAction := workflowSuggestedActionByName(t, activeActions, "redispatch_active_nodes")
	if redispatchAction["tool"] != "resume_workflow" ||
		redispatchAction["kind"] != "fallback" ||
		redispatchAction["args"].(map[string]any)["redispatch_active"] != true ||
		!workflowStringListHas(redispatchAction["node_run_ids"].([]any), "node-active") {
		t.Fatalf("active run redispatch action 不正确: %+v", redispatchAction)
	}
	redispatchContexts := redispatchAction["node_contexts"].([]any)
	if len(redispatchContexts) != 1 ||
		redispatchContexts[0].(map[string]any)["agent_type"] != "general-purpose" {
		t.Fatalf("active run redispatch action context 不正确: %+v", redispatchAction)
	}
	missingTaskRecovery := workflowRunItemByID(t, items, "run-missing-task")["recovery"].(map[string]any)
	missingTaskActiveRuns := missingTaskRecovery["active_node_runs"].([]any)
	if missingTaskRecovery["state"] != "resumable" ||
		missingTaskRecovery["next_action"] != "resume_workflow" ||
		missingTaskRecovery["can_redispatch_active"] != false ||
		len(missingTaskActiveRuns) != 0 {
		t.Fatalf("missing-task run recovery 摘要不正确: %+v", missingTaskRecovery)
	}
	missingTaskResumeAction := workflowSuggestedActionByName(t, missingTaskRecovery["suggested_actions"].([]any), "resume_workflow")
	if missingTaskResumeAction["tool"] != "resume_workflow" ||
		missingTaskResumeAction["args"].(map[string]any)["run_id"] != "run-missing-task" {
		t.Fatalf("missing-task run resume action 不正确: %+v", missingTaskResumeAction)
	}
	childRecovery := workflowRunItemByID(t, items, "run-child-active")["recovery"].(map[string]any)
	childActiveRuns := childRecovery["active_node_runs"].([]any)
	if childRecovery["state"] != "waiting_for_node" ||
		childRecovery["next_action"] != "wait_for_active_nodes" ||
		childRecovery["can_resume"] != false ||
		childRecovery["can_redispatch_active"] != false ||
		len(childActiveRuns) != 1 {
		t.Fatalf("child workflow recovery 摘要不正确: %+v", childRecovery)
	}
	childNode := childActiveRuns[0].(map[string]any)
	if childNode["node_run_id"] != "node-child" ||
		childNode["child_run_id"] != "run-child" ||
		childNode["child_workflow_id"] != "wf-child" ||
		childNode["workflow_call_key"] != "v1:child" ||
		childNode["workflow_checkpoint"] != "child:research" ||
		childNode["workflow_phase"] != "Research" {
		t.Fatalf("child workflow active node 输出不正确: %+v", childNode)
	}
	childStartupRecovery := workflowRunItemByID(t, items, "run-child-startup")["recovery"].(map[string]any)
	childStartupActiveRuns := childStartupRecovery["active_node_runs"].([]any)
	childStartupRedispatchNodes := childStartupRecovery["redispatch_active_node_runs"].([]any)
	if childStartupRecovery["state"] != "waiting_for_node" ||
		childStartupRecovery["next_action"] != "wait_for_active_nodes" ||
		childStartupRecovery["can_resume"] != false ||
		childStartupRecovery["can_redispatch_active"] != true ||
		len(childStartupActiveRuns) != 1 ||
		len(childStartupRedispatchNodes) != 1 {
		t.Fatalf("child workflow startup recovery 摘要不正确: %+v", childStartupRecovery)
	}
	if !workflowSuggestedToolsHasRedispatchActive(childStartupRecovery["suggested_tools"].([]any), "run-child-startup") {
		t.Fatalf("child workflow startup 未建议 redispatch_active: %+v", childStartupRecovery["suggested_tools"])
	}
	childStartupAction := workflowSuggestedActionByName(t, childStartupRecovery["suggested_actions"].([]any), "redispatch_active_nodes")
	if childStartupAction["tool"] != "resume_workflow" ||
		childStartupAction["args"].(map[string]any)["redispatch_active"] != true ||
		!workflowStringListHas(childStartupAction["node_run_ids"].([]any), "node-child-startup") {
		t.Fatalf("child workflow startup redispatch action 不正确: %+v", childStartupAction)
	}
	humanRecovery := workflowRunItemByID(t, items, "run-human")["recovery"].(map[string]any)
	waitingHuman := humanRecovery["waiting_human_checkpoint"].(map[string]any)
	waitingHumanSchema := waitingHuman["schema"].(map[string]any)
	humanSuggestedTools := humanRecovery["suggested_tools"].([]any)
	resumeTool := humanSuggestedTools[0].(map[string]any)
	resumeArgs := resumeTool["args"].(map[string]any)
	resumeToolSchema := resumeTool["response_schema"].(map[string]any)
	resumeToolFields := resumeTool["response_fields"].([]any)
	resumeToolField := resumeToolFields[0].(map[string]any)
	if humanRecovery["state"] != "waiting_for_human" ||
		humanRecovery["next_action"] != "resume_workflow" ||
		waitingHuman["key"] != "human:approval" ||
		waitingHuman["prompt"] != "Approve continuation" ||
		waitingHumanSchema["type"] != "object" ||
		resumeArgs["checkpoint_key"] != "human:approval" ||
		resumeToolSchema["type"] != "object" ||
		resumeToolField["key"] != "approved" ||
		resumeToolField["type"] != "boolean" ||
		resumeToolField["required"] != true ||
		resumeToolField["title"] != "Approved" {
		t.Fatalf("human checkpoint recovery 摘要不正确: recovery=%+v suggested=%+v", humanRecovery, humanSuggestedTools)
	}
	humanAction := workflowSuggestedActionByName(t, humanRecovery["suggested_actions"].([]any), "resume_human_checkpoint")
	humanActionSchema := humanAction["response_schema"].(map[string]any)
	humanActionFields := humanAction["response_fields"].([]any)
	humanActionField := humanActionFields[0].(map[string]any)
	if humanAction["tool"] != "resume_workflow" ||
		humanAction["checkpoint_key"] != "human:approval" ||
		humanAction["checkpoint"] != "approval" ||
		humanAction["phase"] != "Review" ||
		humanAction["args"].(map[string]any)["checkpoint_key"] != "human:approval" ||
		humanActionSchema["type"] != "object" ||
		humanActionField["key"] != "approved" ||
		humanActionField["type"] != "boolean" ||
		humanActionField["required"] != true ||
		humanActionField["title"] != "Approved" {
		t.Fatalf("human checkpoint action 不正确: %+v", humanAction)
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "get_workflow_run", map[string]any{"run_id": "run-1"})
	if isError {
		t.Fatalf("get_workflow_run 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.getRunID != "run-1" {
		t.Fatalf("get run id = %s", svc.getRunID)
	}
	var getPayload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &getPayload); err != nil {
		t.Fatalf("get output 不是 JSON: %v", err)
	}
	getRun := getPayload["run"].(map[string]any)
	if getRun["latest_phase"] != "Verify" {
		t.Fatalf("run detail latest_phase 未从 phase checkpoint 输出: %+v", getRun)
	}
	state := getRun["state"].(map[string]any)
	cursor := state["cursor"].(map[string]any)
	if state["objective"] != "verify release claim" ||
		cursor["phase"] != "Verify" ||
		cursor["step"] != float64(2) {
		t.Fatalf("run detail state 未输出: %+v", getRun["state"])
	}
	detailProgress := getRun["progress"].(map[string]any)
	if detailProgress["node_count"] != float64(2) ||
		detailProgress["node_run_count"] != float64(3) ||
		detailProgress["completed_node_count"] != float64(2) ||
		detailProgress["succeeded_node_count"] != float64(1) ||
		detailProgress["failed_node_count"] != float64(1) ||
		detailProgress["retryable_node_count"] != float64(1) {
		t.Fatalf("run detail progress 未按最新 attempt 输出: %+v", detailProgress)
	}
	events := getRun["events"].([]any)
	if len(events) != 1 || events[0].(map[string]any)["event_type"] != "script_waiting" {
		t.Fatalf("run events 未输出: %+v", getRun["events"])
	}
	detailRecovery := getRun["recovery"].(map[string]any)
	if detailRecovery["state"] != "retryable_node" ||
		detailRecovery["next_action"] != "retry_workflow_node" ||
		detailRecovery["can_retry"] != true ||
		detailRecovery["can_resume"] != true ||
		detailRecovery["can_cancel"] != true {
		t.Fatalf("run detail recovery 摘要不正确: %+v", detailRecovery)
	}
	detailRetryAction := workflowSuggestedActionByName(t, detailRecovery["suggested_actions"].([]any), "retry_workflow_node")
	if detailRetryAction["args"].(map[string]any)["node_run_id"] != "node-failed" ||
		detailRetryAction["phase"] != "Verification" ||
		detailRetryAction["agent_type"] != "code-modernization:legacy-analyst" {
		t.Fatalf("run detail recovery action 不正确: %+v", detailRetryAction)
	}
	completedResults := getRun["completed_results"].(map[string]any)
	completedVerify := completedResults["call-verify"].(map[string]any)
	completedValue := completedVerify["value"].(map[string]any)
	if completedVerify["call_key"] != "call-verify" ||
		completedVerify["node_run_id"] != "node-failed" ||
		completedVerify["node_key"] != "verify" ||
		completedVerify["status"] != "failed" ||
		completedVerify["executor_type"] != "agent" ||
		completedVerify["attempt"] != float64(1) ||
		completedVerify["error"] != "boom" ||
		completedValue["status"] != "failed" ||
		completedValue["error"] != "boom" {
		t.Fatalf("run detail completed_results 未输出 runner 恢复视图: %+v", completedResults)
	}
	nodeRuns := getRun["node_runs"].([]any)
	nodeRun := nodeRuns[0].(map[string]any)
	nodeInput := nodeRun["input"].(map[string]any)
	if nodeInput["workflow_call_key"] != "call-verify" || nodeInput["prompt"] != "verify claim" {
		t.Fatalf("node run input 未输出: %+v", nodeInput)
	}
	if nodeRun["workflow_phase"] != "Verification" ||
		nodeRun["workflow_agent_type"] != "code-modernization:legacy-analyst" {
		t.Fatalf("node run routing context 未输出: %+v", nodeRun)
	}
	nodeOutput := nodeRun["output"].(map[string]any)
	patch := nodeOutput["patch"].(map[string]any)
	if patch["status"] != "failed" || patch["error"] != "boom" {
		t.Fatalf("node run output 未输出: %+v", nodeOutput)
	}
	artifacts := getRun["artifacts"].([]any)
	if len(artifacts) != 1 || artifacts[0].(map[string]any)["content"] != "verified summary" {
		t.Fatalf("run artifacts 未输出: %+v", getRun["artifacts"])
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "pause_workflow", map[string]any{"run_id": "run-1", "reason": "review checkpoint"})
	if isError {
		t.Fatalf("pause_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.pauseRunID != "run-1" || svc.pauseRequest.OwnerUserID != "user-1" || svc.pauseRequest.Reason != "review checkpoint" {
		t.Fatalf("pause request 不正确: run=%s request=%+v", svc.pauseRunID, svc.pauseRequest)
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "cancel_workflow", map[string]any{"run_id": "run-1", "reason": "wrong branch"})
	if isError {
		t.Fatalf("cancel_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.cancelRunID != "run-1" || svc.cancelRequest.OwnerUserID != "user-1" || svc.cancelRequest.Reason != "wrong branch" {
		t.Fatalf("cancel request 不正确: run=%s request=%+v", svc.cancelRunID, svc.cancelRequest)
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "resume_workflow", map[string]any{
		"run_id":              "run-1",
		"reason":              "continue after checkpoint",
		"checkpoint_key":      "human:approval",
		"redispatch_active":   true,
		"retry_failed_script": true,
		"response":            map[string]any{"approved": true},
	})
	if isError {
		t.Fatalf("resume_workflow 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.resumeRunID != "run-1" ||
		svc.resumeRequest.OwnerUserID != "user-1" ||
		svc.resumeRequest.Reason != "continue after checkpoint" ||
		svc.resumeRequest.CheckpointKey != "human:approval" ||
		!svc.resumeRequest.RedispatchActive ||
		!svc.resumeRequest.RetryFailedScript {
		t.Fatalf("resume request 不正确: run=%s request=%+v", svc.resumeRunID, svc.resumeRequest)
	}
	response, _ := svc.resumeRequest.Response.(map[string]any)
	if response["approved"] != true {
		t.Fatalf("resume response 未透传: %+v", svc.resumeRequest.Response)
	}

	result, isError = callWorkflowTool(t, svc, workflowScope(), "retry_workflow_node", map[string]any{
		"run_id":      "run-1",
		"node_run_id": "node-failed",
		"reason":      "agent crashed",
		"input":       map[string]any{"fresh": true},
	})
	if isError {
		t.Fatalf("retry_workflow_node 不应失败: %s", extractWorkflowText(t, result))
	}
	if svc.retryRunID != "run-1" ||
		svc.retryNodeRunID != "node-failed" ||
		svc.retryRequest.OwnerUserID != "user-1" ||
		svc.retryRequest.Reason != "agent crashed" ||
		svc.retryRequest.Input["fresh"] != true {
		t.Fatalf("retry request 不正确: run=%s node=%s request=%+v", svc.retryRunID, svc.retryNodeRunID, svc.retryRequest)
	}
}

func TestGetWorkflowRunIncludesRelatedChildRunSummaries(t *testing.T) {
	parentRun := &protocol.WorkflowRun{
		RunID:          "run-parent",
		WorkflowID:     "wf-parent",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
		Status:         protocol.WorkflowRunStatusRunning,
		Provenance: &protocol.WorkflowRunProvenance{
			WorkflowID:       "wf-parent",
			Title:            "Release orchestrator",
			CommandName:      "release-orchestrator",
			DefinitionSource: "file",
			FilePath:         "/Users/test/.claude/workflows/release.js",
			TracePath:        "/Users/test/.claude/projects/nexus/workflows/run-claude.json",
			SubagentCount:    2,
			ClaudeTrace: &protocol.WorkflowClaudeTrace{
				RunID:      "claude-run-1",
				ScriptPath: "/Users/test/.claude/workflows/release.js",
				Subagents: &protocol.WorkflowClaudeSubagentSummary{
					AgentCount:      2,
					TranscriptCount: 2,
				},
			},
		},
		Decision: map[string]any{
			"workflow_definition": map[string]any{
				"script": "internal definition snapshot",
			},
			"workflow_recommendation": map[string]any{
				"selected": map[string]any{
					"name":        "release-orchestrator",
					"workflow_id": "wf-parent",
				},
				"trigger": "slash_command_preflight",
			},
		},
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-child-stale",
				NodeKey:      "child:research",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
				Output: map[string]any{
					"child_run_id":      "run-child-stale",
					"child_workflow_id": "wf-child",
					"status":            "failed",
				},
			},
			{
				NodeRunID:    "node-child",
				NodeKey:      "child:research",
				Attempt:      2,
				Status:       protocol.WorkflowNodeRunStatusRunning,
				ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
				Output: map[string]any{
					"child_run_id":           "run-child",
					"child_run_reuse_reason": "parent_node_run_identity",
					"child_run_reused":       true,
					"child_workflow_id":      "wf-child",
					"status":                 "running",
				},
			},
		},
	}
	childRun := &protocol.WorkflowRun{
		RunID:          "run-child",
		WorkflowID:     "wf-child",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
		Status:         protocol.WorkflowRunStatusRunning,
		Events: []protocol.WorkflowEvent{
			{
				EventID:   "event-child-phase",
				RunID:     "run-child",
				EventType: "script_yielded",
				Payload:   map[string]any{"phases": []any{"Research"}},
			},
		},
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "child-node-running",
				NodeKey:   "research",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusRunning,
				TaskID:    "task-child",
			},
		},
	}
	svc := &stubWorkflowMCPService{runsByID: map[string]*protocol.WorkflowRun{
		"run-parent": parentRun,
		"run-child":  childRun,
	}}

	result, isError := callWorkflowTool(t, svc, workflowScope(), "get_workflow_run", map[string]any{"run_id": "run-parent"})
	if isError {
		t.Fatalf("get_workflow_run 不应失败: %s", extractWorkflowText(t, result))
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
		t.Fatalf("get output 不是 JSON: %v", err)
	}
	run := payload["run"].(map[string]any)
	launchDecision := run["launch_decision"].(map[string]any)
	if _, exists := launchDecision["workflow_definition"]; exists {
		t.Fatalf("launch_decision 不应暴露内部 definition snapshot: %+v", launchDecision)
	}
	recommendation := launchDecision["workflow_recommendation"].(map[string]any)
	selected := recommendation["selected"].(map[string]any)
	if recommendation["trigger"] != "slash_command_preflight" ||
		selected["name"] != "release-orchestrator" ||
		selected["workflow_id"] != "wf-parent" {
		t.Fatalf("launch_decision 未输出推荐快照: %+v", launchDecision)
	}
	provenance := run["workflow_provenance"].(map[string]any)
	claudeTrace := provenance["claude_trace"].(map[string]any)
	if provenance["definition_source"] != "file" ||
		provenance["file_path"] != "/Users/test/.claude/workflows/release.js" ||
		provenance["trace_path"] != "/Users/test/.claude/projects/nexus/workflows/run-claude.json" ||
		provenance["subagent_count"].(float64) != 2 ||
		claudeTrace["run_id"] != "claude-run-1" {
		t.Fatalf("workflow_provenance missing from run detail: %+v", provenance)
	}
	nodeRuns := run["node_runs"].([]any)
	latestChildNode := nodeRuns[1].(map[string]any)
	if latestChildNode["child_run_id"] != "run-child" ||
		latestChildNode["child_run_reused"] != true ||
		latestChildNode["child_run_reuse_reason"] != "parent_node_run_identity" {
		t.Fatalf("child node reuse evidence missing: %+v", latestChildNode)
	}
	related := run["related_child_runs"].([]any)
	if len(related) != 1 {
		t.Fatalf("related child runs = %+v", run["related_child_runs"])
	}
	child := related[0].(map[string]any)
	progress := child["progress"].(map[string]any)
	recovery := child["recovery"].(map[string]any)
	if child["run_id"] != "run-child" ||
		child["workflow_id"] != "wf-child" ||
		child["latest_phase"] != "Research" ||
		progress["active_node_count"] != float64(1) ||
		recovery["state"] != "waiting_for_node" ||
		recovery["next_action"] != "wait_for_active_nodes" {
		t.Fatalf("child run summary = %+v", child)
	}
}

func TestWorkflowRunToolsRejectOtherRoomRuns(t *testing.T) {
	svc := &stubWorkflowMCPService{run: &protocol.WorkflowRun{
		RunID:          "run-outside",
		WorkflowID:     "wf-1",
		RoomID:         "room-other",
		ConversationID: "conversation-other",
		Status:         protocol.WorkflowRunStatusPaused,
	}}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "get_workflow_run", map[string]any{"run_id": "run-outside"})
	if !isError || !strings.Contains(extractWorkflowText(t, result), "outside the current Room conversation") {
		t.Fatalf("outside run 应拒绝: result=%+v isError=%v", result, isError)
	}
	result, isError = callWorkflowTool(t, svc, workflowScope(), "list_workflow_run_events", map[string]any{"run_id": "run-outside"})
	if !isError || !strings.Contains(extractWorkflowText(t, result), "outside the current Room conversation") || svc.eventRunID != "" {
		t.Fatalf("outside event cursor should reject before service read: result=%+v isError=%v run=%s", result, isError, svc.eventRunID)
	}
}

func TestWorkflowRunToolsDefaultToCurrentGoalScope(t *testing.T) {
	oldGoalRun := &protocol.WorkflowRun{
		RunID:          "run-old-goal",
		WorkflowID:     "wf-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-old",
		Status:         protocol.WorkflowRunStatusPaused,
		NodeRuns: []protocol.WorkflowNodeRun{
			{NodeRunID: "node-failed", NodeKey: "verify", Attempt: 1, Status: protocol.WorkflowNodeRunStatusFailed},
		},
	}
	cases := []struct {
		name string
		args map[string]any
	}{
		{name: "get_workflow_run", args: map[string]any{"run_id": "run-old-goal"}},
		{name: "list_workflow_run_events", args: map[string]any{"run_id": "run-old-goal"}},
		{name: "pause_workflow", args: map[string]any{"run_id": "run-old-goal"}},
		{name: "cancel_workflow", args: map[string]any{"run_id": "run-old-goal"}},
		{name: "resume_workflow", args: map[string]any{"run_id": "run-old-goal"}},
		{name: "retry_workflow_node", args: map[string]any{"run_id": "run-old-goal", "node_run_id": "node-failed"}},
	}
	for _, tt := range cases {
		svc := &stubWorkflowMCPService{run: oldGoalRun}
		result, isError := callWorkflowTool(t, svc, workflowScope(), tt.name, tt.args)
		if !isError || !strings.Contains(extractWorkflowText(t, result), "outside the current Goal") {
			t.Fatalf("%s should reject old Goal run: result=%+v isError=%v", tt.name, result, isError)
		}
		if svc.eventRunID != "" || svc.pauseRunID != "" || svc.cancelRunID != "" || svc.resumeRunID != "" || svc.retryRunID != "" {
			t.Fatalf("%s should reject before service call: events=%s pause=%s cancel=%s resume=%s retry=%s", tt.name, svc.eventRunID, svc.pauseRunID, svc.cancelRunID, svc.resumeRunID, svc.retryRunID)
		}
	}

	for _, tt := range cases {
		svc := &stubWorkflowMCPService{run: oldGoalRun}
		args := map[string]any{"run_id": "run-old-goal", "goal_scope": "room"}
		if nodeRunID := stringValueForTest(tt.args["node_run_id"]); nodeRunID != "" {
			args["node_run_id"] = nodeRunID
		}
		result, isError := callWorkflowTool(t, svc, workflowScope(), tt.name, args)
		if isError {
			t.Fatalf("%s should allow explicit room scope: %s", tt.name, extractWorkflowText(t, result))
		}
		switch tt.name {
		case "list_workflow_run_events":
			if svc.eventRunID != "run-old-goal" {
				t.Fatalf("list_workflow_run_events did not execute under room scope: %s", svc.eventRunID)
			}
		case "pause_workflow":
			if svc.pauseRunID != "run-old-goal" {
				t.Fatalf("pause_workflow did not execute under room scope: %s", svc.pauseRunID)
			}
		case "cancel_workflow":
			if svc.cancelRunID != "run-old-goal" {
				t.Fatalf("cancel_workflow did not execute under room scope: %s", svc.cancelRunID)
			}
		case "resume_workflow":
			if svc.resumeRunID != "run-old-goal" {
				t.Fatalf("resume_workflow did not execute under room scope: %s", svc.resumeRunID)
			}
		case "retry_workflow_node":
			if svc.retryRunID != "run-old-goal" || svc.retryNodeRunID != "node-failed" {
				t.Fatalf("retry_workflow_node did not execute under room scope: run=%s node=%s", svc.retryRunID, svc.retryNodeRunID)
			}
		case "get_workflow_run":
			var payload map[string]any
			if err := json.Unmarshal([]byte(extractWorkflowText(t, result)), &payload); err != nil {
				t.Fatalf("get output is not JSON: %v", err)
			}
			run := payload["run"].(map[string]any)
			if run["goal_id"] != "goal-old" {
				t.Fatalf("get room-scoped run = %+v", run)
			}
		}
	}

	svc := &stubWorkflowMCPService{run: oldGoalRun}
	result, isError := callWorkflowTool(t, svc, workflowScope(), "get_workflow_run", map[string]any{"run_id": "run-old-goal", "goal_scope": "unbound"})
	if !isError || !strings.Contains(extractWorkflowText(t, result), "bound to a Goal") {
		t.Fatalf("get_workflow_run should reject bound run under unbound scope: result=%+v isError=%v", result, isError)
	}

	unboundRun := *oldGoalRun
	unboundRun.RunID = "run-unbound"
	unboundRun.GoalID = ""
	svc = &stubWorkflowMCPService{run: &unboundRun}
	result, isError = callWorkflowTool(t, svc, workflowScope(), "get_workflow_run", map[string]any{"run_id": "run-unbound", "goal_scope": "unbound"})
	if isError {
		t.Fatalf("get_workflow_run should allow unbound run under unbound scope: %s", extractWorkflowText(t, result))
	}
}

func workflowSuggestedToolsHasRedispatchActive(items []any, runID string) bool {
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok || item["name"] != "resume_workflow" {
			continue
		}
		args, ok := item["args"].(map[string]any)
		if !ok {
			continue
		}
		if args["run_id"] == runID && args["redispatch_active"] == true {
			return true
		}
	}
	return false
}

func workflowSuggestedActionByName(t *testing.T, items []any, action string) map[string]any {
	t.Helper()
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if item["action"] == action {
			return item
		}
	}
	t.Fatalf("missing workflow suggested action %q in %+v", action, items)
	return nil
}

func workflowStringListHas(items []any, expected string) bool {
	for _, raw := range items {
		if raw == expected {
			return true
		}
	}
	return false
}

func workflowRunItemByID(t *testing.T, items []any, runID string) map[string]any {
	t.Helper()
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if item["run_id"] == runID {
			return item
		}
	}
	t.Fatalf("workflow run item %s not found in %+v", runID, items)
	return nil
}

func workflowScope() contract.ServerContext {
	return contract.ServerContext{
		OwnerUserID:       "user-1",
		CurrentSessionKey: protocol.BuildRoomSharedSessionKey("conversation-1"),
		RoomID:            "room-1",
		ConversationID:    "conversation-1",
		SourceContextType: "room",
		CurrentGoalID:     "goal-1",
		GoalBudget: map[string]int64{
			"total":     1000,
			"used":      250,
			"remaining": 750,
		},
	}
}

func stringValueForTest(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}

func workflowTestAnySliceContains(values []any, target string) bool {
	for _, value := range values {
		if stringValueForTest(value) == target {
			return true
		}
	}
	return false
}

func callWorkflowTool(
	t *testing.T,
	svc contract.Service,
	sctx contract.ServerContext,
	name string,
	args map[string]any,
) (map[string]any, bool) {
	t.Helper()
	server := NewServer(svc, sctx)
	resp, err := server.HandleMessage(context.Background(), map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": name, "arguments": args},
	})
	if err != nil {
		t.Fatalf("HandleMessage error: %v", err)
	}
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("missing result, got %+v", resp)
	}
	isError, _ := result["isError"].(bool)
	return result, isError
}

func listWorkflowTools(t *testing.T, svc contract.Service, sctx contract.ServerContext) []map[string]any {
	t.Helper()
	server := NewServer(svc, sctx)
	resp, err := server.HandleMessage(context.Background(), map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	if err != nil {
		t.Fatalf("HandleMessage error: %v", err)
	}
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("missing result, got %+v", resp)
	}
	tools, ok := result["tools"].([]map[string]any)
	if !ok {
		t.Fatalf("tools not []map, got %T", result["tools"])
	}
	return tools
}

func extractWorkflowText(t *testing.T, result map[string]any) string {
	t.Helper()
	content, ok := result["content"].([]map[string]any)
	if !ok || len(content) == 0 {
		t.Fatalf("content 格式不正确: %+v", result)
	}
	text, _ := content[0]["text"].(string)
	return text
}
