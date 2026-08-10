package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
)

type detachedReplacementWorkflowRoomRunner struct {
	contextValue            *protocol.ConversationContextAggregate
	requests                []roomrealtime.ChatRequest
	detachedClientRequestID string
	now                     time.Time
}

type failingAdmissionLookupWorkflowRoomRunner struct {
	contextValue *protocol.ConversationContextAggregate
	lookupErr    error
	lookupCalls  int
	handleCalls  int
}

type healthyAdmissionLookupWorkflowRoomRunner struct {
	contextValue *protocol.ConversationContextAggregate
	receipt      roomrealtime.ChatReceipt
	lookupCalls  int
	handleCalls  int
}

type existingAdmissionReplayWorkflowRoomRunner struct {
	contextValue   *protocol.ConversationContextAggregate
	receipt        roomrealtime.ChatReceipt
	reconcileCalls int
	handleCalls    int
}

func (f *failingAdmissionLookupWorkflowRoomRunner) HandleChat(
	context.Context,
	roomrealtime.ChatRequest,
) error {
	f.handleCalls++
	return nil
}

func (f *failingAdmissionLookupWorkflowRoomRunner) LookupChatAdmissionReceipt(
	context.Context,
	string,
	roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	f.lookupCalls++
	return roomrealtime.ChatReceipt{}, f.lookupErr
}

func (f *failingAdmissionLookupWorkflowRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func (f *healthyAdmissionLookupWorkflowRoomRunner) HandleChat(
	context.Context,
	roomrealtime.ChatRequest,
) error {
	f.handleCalls++
	return errors.New("healthy accepted admission verification must not relaunch Room chat")
}

func (f *healthyAdmissionLookupWorkflowRoomRunner) LookupChatAdmissionReceipt(
	context.Context,
	string,
	roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	f.lookupCalls++
	return f.receipt, nil
}

func (f *healthyAdmissionLookupWorkflowRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func (f *existingAdmissionReplayWorkflowRoomRunner) HandleChat(
	context.Context,
	roomrealtime.ChatRequest,
) error {
	f.handleCalls++
	return errors.New("mutable Room preflight changed after canonical admission")
}

func (f *existingAdmissionReplayWorkflowRoomRunner) HandleChatWithReceipt(
	context.Context,
	roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	f.handleCalls++
	return roomrealtime.ChatReceipt{}, errors.New("mutable Room preflight changed after canonical admission")
}

func (f *existingAdmissionReplayWorkflowRoomRunner) ReconcileChatAdmissionReceipt(
	context.Context,
	string,
	roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	f.reconcileCalls++
	return f.receipt, nil
}

func (f *existingAdmissionReplayWorkflowRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func (f *detachedReplacementWorkflowRoomRunner) HandleChat(
	context.Context,
	roomrealtime.ChatRequest,
) error {
	return errors.New("legacy Room delivery must not be used when durable receipts are available")
}

func (f *detachedReplacementWorkflowRoomRunner) HandleChatWithReceipt(
	_ context.Context,
	request roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	f.requests = append(f.requests, request)
	startedAt := f.now
	runtimeAttached := request.ClientRequestID != f.detachedClientRequestID
	return roomrealtime.ChatReceipt{
		AdmissionID:     "admission-" + request.ClientRequestID,
		ClientRequestID: request.ClientRequestID,
		RoundID:         request.RoundID,
		UserMessageID:   request.UserMessageID,
		Duplicate:       !runtimeAttached,
		Accepted:        true,
		Started:         true,
		RuntimeAttached: runtimeAttached,
		AcceptedAt:      f.now,
		StartedAt:       &startedAt,
	}, nil
}

func (f *detachedReplacementWorkflowRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func TestReconcileDueDispatchesReplaysCanonicalOutboxDespiteDefinitionDrift(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-due-recovery", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "due-recovery:dispatch",
			Prompt: "Recover the durable dispatch after its lease expires.",
			Label:  "recover",
			Metadata: map[string]string{
				"node_key":    "recover",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "recover"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-due-recovery",
		Scope:       "room",
		RoomID:      "room-due-recovery",
		Name:        "due-dispatch-recovery",
		Title:       "Due dispatch recovery",
		Script:      "return await agent('recover durable dispatch');",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "recover",
			Title:        "Recover",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-due-recovery",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 || run.NodeRuns[0].Dispatch == nil || len(room.requests) != 1 {
		t.Fatalf("initial dispatch run=%+v requests=%d", run, len(room.requests))
	}
	dispatch := *run.NodeRuns[0].Dispatch
	originalRequest := room.requests[0]

	leaseExpiresAt := now.Add(time.Minute)
	if _, err = db.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    status = ?,
    lease_owner = ?,
    lease_expires_at = ?,
    recovery_not_before = NULL,
    external_id = NULL,
    receipt_json = '{}',
    accepted_at = NULL,
    settled_at = NULL
WHERE dispatch_id = ?`,
		protocol.WorkflowDispatchStatusClaimed,
		"departed-process",
		leaseExpiresAt,
		dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(
		ctx,
		"DELETE FROM workflow_events WHERE run_id = ? AND event_type IN (?, ?)",
		run.RunID,
		"node_dispatch_accepted",
		"node_dispatch_started",
	); err != nil {
		t.Fatal(err)
	}
	room.requests = nil

	beforeDue, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if beforeDue.TargetCount != 0 || beforeDue.ResumedCount != 0 {
		t.Fatalf("unexpired dispatch reconcile result = %+v", beforeDue)
	}
	if len(room.requests) != 0 {
		t.Fatalf("due recovery sent through unexpired foreign lease: %d requests", len(room.requests))
	}
	driftedScript := "return await agent('this changed definition must not drive outbox recovery');"
	if _, err = service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: definition.OwnerUserID,
		Script:      &driftedScript,
	}); err != nil {
		t.Fatal(err)
	}
	scriptExecutions := 0
	service.scriptExecutor = func(
		context.Context,
		protocol.WorkflowDefinition,
		protocol.WorkflowRun,
	) (workflowScriptResult, error) {
		scriptExecutions++
		return workflowScriptResult{}, nil
	}

	expiredAt := now.Add(-time.Minute)
	if _, err = db.ExecContext(
		ctx,
		"UPDATE workflow_dispatches SET lease_expires_at = ? WHERE dispatch_id = ?",
		expiredAt,
		dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	service.SetRoomRunner(nil)
	result, err := service.ReconcileDueDispatches(ctx, 100)
	if err == nil {
		t.Fatal("missing Room delivery context should defer the exact due dispatch")
	}
	deferredUntil := now.Add(workflowDurableDispatchRecoveryBackoff)
	if result.TargetCount != 1 ||
		result.ResumedCount != 0 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(deferredUntil) {
		t.Fatalf("deferred dispatch reconcile result = %+v, want deadline %v", result, deferredUntil)
	}
	result, err = service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if result.TargetCount != 0 ||
		result.ResumedCount != 0 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(deferredUntil) {
		t.Fatalf("backed-off dispatch reconcile result = %+v, want deadline %v", result, deferredUntil)
	}
	service.SetRoomRunner(room)
	now = deferredUntil.Add(time.Millisecond)
	result, err = service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	heartbeatDue := now.Add(workflowAcceptedDispatchVerificationInterval)
	if result.TargetCount != 1 ||
		result.ResumedCount != 1 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(heartbeatDue) {
		t.Fatalf("due dispatch reconcile result = %+v", result)
	}
	if len(room.requests) != 1 {
		t.Fatalf("expired dispatch recovery requests = %d, want 1", len(room.requests))
	}
	if scriptExecutions != 0 {
		t.Fatalf("durable dispatch recovery re-executed drifted script %d times", scriptExecutions)
	}
	replayedRequest := room.requests[0]
	if replayedRequest.Content != originalRequest.Content ||
		replayedRequest.ClientRequestID != originalRequest.ClientRequestID ||
		replayedRequest.RoundID != originalRequest.RoundID ||
		replayedRequest.UserMessageID != originalRequest.UserMessageID {
		t.Fatalf("replayed request = %+v, want canonical request %+v", replayedRequest, originalRequest)
	}

	recovered, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered.NodeRuns) != 1 || recovered.NodeRuns[0].Dispatch == nil {
		t.Fatalf("recovered run dispatch = %+v", recovered.NodeRuns)
	}
	recoveredDispatch := recovered.NodeRuns[0].Dispatch
	if recoveredDispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		recoveredDispatch.LeaseOwner != service.dispatchOwner ||
		recoveredDispatch.FencingToken != dispatch.FencingToken+1 ||
		recoveredDispatch.Attempt != dispatch.Attempt+1 {
		t.Fatalf("recovered dispatch = %+v, before = %+v", recoveredDispatch, dispatch)
	}
	if workflowRunHasResumeSource(recovered.Events, workflowDurableDispatchRecoverySource) {
		t.Fatalf("durable outbox recovery unexpectedly resumed the workflow script: %+v", recovered.Events)
	}
	if !workflowRunHasDispatchClaimSource(recovered.Events, workflowDurableDispatchRecoverySource) {
		t.Fatalf("lease recovery claim event missing: %+v", recovered.Events)
	}

	if _, err = db.ExecContext(
		ctx,
		"UPDATE workflow_node_runs SET status = ? WHERE node_run_id = ?",
		protocol.WorkflowNodeRunStatusPending,
		recovered.NodeRuns[0].NodeRunID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(
		ctx,
		"DELETE FROM workflow_events WHERE run_id = ? AND event_type = ?",
		run.RunID,
		"node_dispatch_started",
	); err != nil {
		t.Fatal(err)
	}
	room.requests = nil
	now = heartbeatDue.Add(time.Millisecond)
	projectionResult, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	nextHeartbeatDue := now.Add(workflowAcceptedDispatchVerificationInterval)
	if projectionResult.TargetCount != 1 ||
		projectionResult.ResumedCount != 1 ||
		projectionResult.NextDueAt == nil ||
		!projectionResult.NextDueAt.Equal(nextHeartbeatDue) {
		t.Fatalf("accepted pending projection result = %+v", projectionResult)
	}
	if len(room.requests) != 0 {
		t.Fatalf("accepted dispatch projection repeated Room delivery: %d requests", len(room.requests))
	}
	if scriptExecutions != 0 {
		t.Fatalf("accepted dispatch projection re-executed drifted script %d times", scriptExecutions)
	}
	projected, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if projected.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning ||
		!workflowRunHasDispatchStartedEvent(*projected, dispatch.DispatchID) {
		t.Fatalf("accepted pending dispatch projection = %+v", projected.NodeRuns[0])
	}
}

func TestReconcileDueDispatchesReplacesDetachedAcceptedRuntimeWithFreshAttempt(t *testing.T) {
	ctx := context.Background()
	service, _ := newTestServiceWithDB(t)
	now := time.Date(2026, 7, 27, 18, 0, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	room := &detachedReplacementWorkflowRoomRunner{
		now: now,
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-detached-due",
				HostAgentID: "agent-detached-due",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-detached-due",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "detached-due:dispatch",
			Prompt: "Continue with a fresh attempt when the accepted runtime is detached.",
			Label:  "detached recovery",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-detached-due",
		Scope:       "room",
		RoomID:      "room-detached-due",
		Name:        "detached-due-recovery",
		Title:       "Detached due recovery",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-detached-due",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		len(room.requests) != 1 {
		t.Fatalf("initial run=%+v requests=%d", run, len(room.requests))
	}
	originalNodeRun := run.NodeRuns[0]
	originalDispatch := *originalNodeRun.Dispatch
	room.detachedClientRequestID = originalDispatch.IdempotencyKey
	room.requests = nil
	now = now.Add(workflowAcceptedDispatchVerificationInterval + time.Millisecond)
	room.now = now

	result, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	replacementHeartbeatDue := now.Add(workflowAcceptedDispatchVerificationInterval)
	if result.TargetCount != 1 ||
		result.ResumedCount != 1 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(replacementHeartbeatDue) {
		t.Fatalf("detached accepted recovery result = %+v", result)
	}
	if len(room.requests) != 2 {
		t.Fatalf("detached verification and replacement requests = %d, want 2", len(room.requests))
	}
	if room.requests[0].ClientRequestID != originalDispatch.IdempotencyKey ||
		room.requests[1].ClientRequestID == originalDispatch.IdempotencyKey ||
		room.requests[1].RoundID == originalDispatch.RoundID {
		t.Fatalf("detached and replacement requests = %+v", room.requests)
	}

	recovered, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered.NodeRuns) != 2 {
		t.Fatalf("recovered attempts = %+v", recovered.NodeRuns)
	}
	original, ok := findWorkflowNodeRunByID(recovered.NodeRuns, originalNodeRun.NodeRunID)
	if !ok ||
		original.Status != protocol.WorkflowNodeRunStatusCancelled ||
		original.Dispatch == nil ||
		original.Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("superseded detached attempt = %+v", original)
	}
	var replacement protocol.WorkflowNodeRun
	for _, candidate := range recovered.NodeRuns {
		if candidate.NodeRunID != original.NodeRunID {
			replacement = candidate
		}
	}
	if replacement.NodeRunID == "" ||
		replacement.Attempt != original.Attempt+1 ||
		replacement.Status != protocol.WorkflowNodeRunStatusRunning ||
		replacement.Dispatch == nil ||
		replacement.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		replacement.Dispatch.DispatchID == originalDispatch.DispatchID {
		t.Fatalf("fresh replacement attempt = %+v", replacement)
	}
	replacementRequest, ok := workflowMap(replacement.Input["replacement_request"])
	supersededReceipt, receiptOK := workflowMap(replacementRequest["superseded_receipt"])
	if !ok ||
		workflowString(replacementRequest["source"]) != "detached_runtime_recovery" ||
		workflowString(replacementRequest["superseded_external_id"]) == "" ||
		!receiptOK ||
		supersededReceipt["runtime_attached"] != false {
		t.Fatalf("detached replacement provenance = %+v", replacement.Input)
	}
	if workflowRunEventCount(recovered.Events, "node_replacement_queued") != 1 ||
		workflowRunEventCount(recovered.Events, "node_dispatch_settled") != 1 ||
		workflowRunEventCount(recovered.Events, "node_retry_dispatched") != 1 {
		t.Fatalf("detached replacement events = %+v", recovered.Events)
	}
}

func TestReconcileDueDispatchesDefersHealthyAcceptedRuntimeHeartbeat(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 27, 18, 15, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	contextValue := &protocol.ConversationContextAggregate{
		Room: protocol.RoomRecord{
			ID:          "room-accepted-heartbeat",
			HostAgentID: "agent-accepted-heartbeat",
		},
		Members: []protocol.MemberRecord{{
			MemberType:    protocol.MemberTypeAgent,
			MemberAgentID: "agent-accepted-heartbeat",
		}},
	}
	initialRoom := &fakeWorkflowRoomRunner{contextValue: contextValue}
	service.SetRoomRunner(initialRoom)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "accepted-heartbeat:dispatch",
			Prompt: "Keep running while durable recovery verifies accepted Room admission health.",
			Label:  "accepted heartbeat",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-accepted-heartbeat",
		Scope:       "room",
		RoomID:      contextValue.Room.ID,
		Name:        "accepted-heartbeat",
		Title:       "Accepted heartbeat",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-accepted-heartbeat",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("initial accepted running dispatch = %+v", run.NodeRuns)
	}
	dispatch := *run.NodeRuns[0].Dispatch
	now = now.Add(workflowAcceptedDispatchVerificationInterval + time.Millisecond)
	reader := &healthyAdmissionLookupWorkflowRoomRunner{
		contextValue: contextValue,
		receipt: roomrealtime.ChatReceipt{
			AdmissionID:     dispatch.ExternalID,
			ClientRequestID: dispatch.IdempotencyKey,
			RoundID:         dispatch.RoundID,
			UserMessageID:   dispatch.UserMessageID,
			Duplicate:       true,
			Accepted:        true,
			Started:         true,
			RuntimeAttached: true,
			AcceptedAt:      now.Add(-workflowAcceptedDispatchVerificationInterval),
			StartedAt:       &now,
		},
	}
	service.SetRoomRunner(reader)

	result, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	expectedNext := now.Add(workflowAcceptedDispatchVerificationInterval)
	if result.TargetCount != 1 ||
		result.ResumedCount != 1 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(expectedNext) ||
		reader.lookupCalls != 1 ||
		reader.handleCalls != 0 {
		t.Fatalf("healthy accepted heartbeat result=%+v room=%+v", result, reader)
	}
	current, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(current.NodeRuns) != 1 ||
		current.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning ||
		current.NodeRuns[0].Dispatch == nil ||
		current.NodeRuns[0].Dispatch.DispatchID != dispatch.DispatchID ||
		current.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		workflowRunEventCount(current.Events, "node_replacement_queued") != 0 {
		t.Fatalf("healthy accepted heartbeat changed canonical attempt = %+v", current)
	}
}

func TestReconcileDueDispatchesDefersAcceptedAdmissionLookupFailure(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	now := time.Date(2026, 7, 27, 18, 30, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	contextValue := &protocol.ConversationContextAggregate{
		Room: protocol.RoomRecord{
			ID:          "room-accepted-lookup",
			HostAgentID: "agent-accepted-lookup",
		},
		Members: []protocol.MemberRecord{{
			MemberType:    protocol.MemberTypeAgent,
			MemberAgentID: "agent-accepted-lookup",
		}},
	}
	initialRoom := &fakeWorkflowRoomRunner{contextValue: contextValue}
	service.SetRoomRunner(initialRoom)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "accepted-lookup:dispatch",
			Prompt: "Keep accepted truth when read-only admission verification is temporarily unavailable.",
			Label:  "accepted lookup",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-accepted-lookup",
		Scope:       "room",
		RoomID:      "room-accepted-lookup",
		Name:        "accepted-lookup",
		Title:       "Accepted lookup",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-accepted-lookup",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("initial accepted dispatch = %+v", run.NodeRuns[0].Dispatch)
	}
	if _, err = db.ExecContext(
		ctx,
		"UPDATE workflow_node_runs SET status = ? WHERE node_run_id = ?",
		protocol.WorkflowNodeRunStatusPending,
		run.NodeRuns[0].NodeRunID,
	); err != nil {
		t.Fatal(err)
	}
	lookupErr := errors.New("injected read-only admission lookup failure")
	failingRoom := &failingAdmissionLookupWorkflowRoomRunner{
		contextValue: contextValue,
		lookupErr:    lookupErr,
	}
	service.SetRoomRunner(failingRoom)
	now = now.Add(workflowAcceptedDispatchVerificationInterval + time.Millisecond)

	result, err := service.ReconcileDueDispatches(ctx, 100)
	if !errors.Is(err, lookupErr) {
		t.Fatalf("accepted lookup reconcile error = %v, want %v", err, lookupErr)
	}
	expectedRetry := now.Add(workflowDurableDispatchRecoveryBackoff)
	if result.TargetCount != 1 ||
		result.ResumedCount != 0 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(expectedRetry) ||
		failingRoom.lookupCalls != 1 ||
		failingRoom.handleCalls != 0 {
		t.Fatalf("accepted lookup defer result=%+v room=%+v", result, failingRoom)
	}
	current, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if current.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusPending ||
		current.NodeRuns[0].Dispatch == nil ||
		current.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		workflowRunEventCount(current.Events, "node_dispatch_failed") != 0 {
		t.Fatalf("accepted lookup failure changed canonical truth = %+v", current)
	}
}

func TestReconcileDueDispatchesUsesStartedAdmissionBeforeMutableRoomPreflight(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	now := time.Date(2026, 7, 27, 18, 45, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	contextValue := &protocol.ConversationContextAggregate{
		Room: protocol.RoomRecord{
			ID:          "room-existing-admission",
			HostAgentID: "agent-existing-admission",
		},
		Members: []protocol.MemberRecord{{
			MemberType:    protocol.MemberTypeAgent,
			MemberAgentID: "agent-existing-admission",
		}},
	}
	initialRoom := &fakeWorkflowRoomRunner{contextValue: contextValue}
	service.SetRoomRunner(initialRoom)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "existing-admission:dispatch",
			Prompt: "Reuse the canonical started admission before mutable Room preparation.",
			Label:  "existing admission",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-existing-admission",
		Scope:       "room",
		RoomID:      contextValue.Room.ID,
		Name:        "existing-admission",
		Title:       "Existing admission",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-existing-admission",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 || run.NodeRuns[0].Dispatch == nil {
		t.Fatalf("initial dispatch = %+v", run.NodeRuns)
	}
	dispatch := *run.NodeRuns[0].Dispatch
	if _, err = db.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    status = ?,
    lease_expires_at = NULL,
    recovery_not_before = NULL,
    accepted_at = NULL,
    last_error = ?,
    updated_at = ?
WHERE dispatch_id = ?`,
		protocol.WorkflowDispatchStatusAmbiguous,
		"Workflow acknowledgement was lost after Room admission started",
		now.Add(-time.Minute),
		dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	startedAt := now.Add(-2 * time.Minute)
	replayRoom := &existingAdmissionReplayWorkflowRoomRunner{
		contextValue: contextValue,
		receipt: roomrealtime.ChatReceipt{
			AdmissionID:     "admission-existing-started",
			ClientRequestID: dispatch.IdempotencyKey,
			RoundID:         dispatch.RoundID,
			UserMessageID:   dispatch.UserMessageID,
			Duplicate:       true,
			Accepted:        true,
			Started:         true,
			RuntimeAttached: true,
			AcceptedAt:      startedAt,
			StartedAt:       &startedAt,
		},
	}
	service.SetRoomRunner(replayRoom)

	result, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if result.TargetCount != 1 ||
		result.ResumedCount != 1 ||
		replayRoom.reconcileCalls != 1 ||
		replayRoom.handleCalls != 0 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(now.Add(workflowAcceptedDispatchVerificationInterval)) {
		t.Fatalf("canonical admission recovery result=%+v room=%+v", result, replayRoom)
	}
	recovered, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.NodeRuns[0].Dispatch == nil ||
		recovered.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		recovered.NodeRuns[0].Dispatch.ExternalID != replayRoom.receipt.AdmissionID ||
		recovered.NodeRuns[0].Dispatch.FencingToken != dispatch.FencingToken+1 {
		t.Fatalf("recovered canonical dispatch = %+v", recovered.NodeRuns[0].Dispatch)
	}
}

func TestReconcileDueDispatchesProjectsPersistedDefinitiveFailureAfterCrash(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	now := time.Date(2026, 7, 27, 18, 50, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-failed-dispatch-projection",
				HostAgentID: "agent-failed-dispatch-projection",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-failed-dispatch-projection",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "failed-dispatch-projection:dispatch",
			Prompt: "Project the durable definitive send failure without replaying this request.",
			Label:  "failed dispatch projection",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-failed-dispatch-projection",
		Scope:       "room",
		RoomID:      "room-failed-dispatch-projection",
		Name:        "failed-dispatch-projection",
		Title:       "Failed dispatch projection",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-failed-dispatch-projection",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 || run.NodeRuns[0].Dispatch == nil || len(room.requests) != 1 {
		t.Fatalf("initial run=%+v requests=%d", run, len(room.requests))
	}
	dispatch := *run.NodeRuns[0].Dispatch
	failedAt := now.Add(-time.Minute)
	failureMessage := "canonical Room send failed before acceptance"
	if _, err = db.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    status = ?,
    lease_expires_at = NULL,
    recovery_not_before = NULL,
    external_id = NULL,
    accepted_at = NULL,
    settled_at = ?,
    last_error = ?,
    updated_at = ?
WHERE dispatch_id = ?`,
		protocol.WorkflowDispatchStatusFailed,
		failedAt,
		failureMessage,
		failedAt,
		dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	scriptExecutions := 0
	service.scriptExecutor = func(
		context.Context,
		protocol.WorkflowDefinition,
		protocol.WorkflowRun,
	) (workflowScriptResult, error) {
		scriptExecutions++
		return workflowScriptResult{}, nil
	}

	result, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if result.TargetCount != 1 ||
		result.ResumedCount != 1 ||
		result.NextDueAt != nil ||
		len(room.requests) != 1 ||
		scriptExecutions != 0 {
		t.Fatalf(
			"failed dispatch projection result=%+v requests=%d scripts=%d",
			result,
			len(room.requests),
			scriptExecutions,
		)
	}
	recovered, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Status != protocol.WorkflowRunStatusFailed ||
		recovered.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		recovered.NodeRuns[0].Dispatch == nil ||
		recovered.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusFailed ||
		recovered.NodeRuns[0].Error != failureMessage {
		t.Fatalf("projected failed dispatch truth = %+v", recovered)
	}
}

func TestReconcileDueDispatchesSafelyReplaysAmbiguousRoomDispatchWithoutRestart(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-ambiguous-recovery", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{RoomCalls: []workflowScriptRoomCall{{
			Key:    "ambiguous-recovery:room",
			Prompt: "Replay the idempotent Room dispatch after acknowledgement loss.",
			Label:  "room-recover",
			Metadata: map[string]string{
				"node_key":    "room-recover",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "room-recover"),
			},
		}}}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-ambiguous-recovery",
		Scope:       "room",
		RoomID:      "room-ambiguous-recovery",
		Name:        "ambiguous-room-dispatch-recovery",
		Title:       "Ambiguous Room dispatch recovery",
		Script:      "return await room('replay idempotently');",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "room-recover",
			Title:        "Room recover",
			ExecutorType: protocol.WorkflowExecutorTypeRoom,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-ambiguous-recovery",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Kind != protocol.WorkflowDispatchKindRoom ||
		len(room.requests) != 1 {
		t.Fatalf("initial Room dispatch run=%+v requests=%d", run, len(room.requests))
	}
	dispatch := *run.NodeRuns[0].Dispatch
	if _, err = db.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    status = ?,
    lease_owner = ?,
    lease_expires_at = NULL,
    recovery_not_before = NULL,
    accepted_at = NULL,
    settled_at = NULL,
    last_error = ?,
    updated_at = ?
WHERE dispatch_id = ?`,
		protocol.WorkflowDispatchStatusAmbiguous,
		"departed-ack-reader",
		"Room admission acknowledgement was lost",
		now.Add(-time.Minute),
		dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(
		ctx,
		"DELETE FROM workflow_events WHERE run_id = ? AND event_type IN (?, ?)",
		run.RunID,
		"node_dispatch_accepted",
		"node_room_dispatch_started",
	); err != nil {
		t.Fatal(err)
	}
	room.requests = nil

	result, err := service.ReconcileDueDispatches(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	heartbeatDue := now.Add(workflowAcceptedDispatchVerificationInterval)
	if result.TargetCount != 1 ||
		result.ResumedCount != 1 ||
		result.NextDueAt == nil ||
		!result.NextDueAt.Equal(heartbeatDue) {
		t.Fatalf("ambiguous dispatch reconcile result = %+v", result)
	}
	if len(room.requests) != 1 {
		t.Fatalf("ambiguous Room replay requests = %d, want 1", len(room.requests))
	}
	recovered, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	recoveredDispatch := recovered.NodeRuns[0].Dispatch
	if recoveredDispatch == nil ||
		recoveredDispatch.Kind != protocol.WorkflowDispatchKindRoom ||
		recoveredDispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		recoveredDispatch.LeaseOwner != service.dispatchOwner ||
		recoveredDispatch.FencingToken != dispatch.FencingToken+1 {
		t.Fatalf("recovered ambiguous Room dispatch = %+v, before = %+v", recoveredDispatch, dispatch)
	}
	if workflowRunHasResumeSource(recovered.Events, workflowDurableDispatchRecoverySource) {
		t.Fatalf("ambiguous outbox recovery unexpectedly resumed the workflow script: %+v", recovered.Events)
	}
	if !workflowRunHasDispatchClaimSource(recovered.Events, workflowDurableDispatchRecoverySource) {
		t.Fatalf("ambiguous recovery claim source missing: %+v", recovered.Events)
	}
}

func workflowRunHasResumeSource(events []protocol.WorkflowEvent, source string) bool {
	for _, event := range events {
		if event.EventType == "run_resumed" && workflowString(event.Payload["source"]) == source {
			return true
		}
	}
	return false
}

func workflowRunHasDispatchClaimSource(events []protocol.WorkflowEvent, source string) bool {
	for _, event := range events {
		if event.EventType == "node_dispatch_claimed" && workflowString(event.Payload["redispatch_source"]) == source {
			return true
		}
	}
	return false
}
