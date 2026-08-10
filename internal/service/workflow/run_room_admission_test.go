// INPUT: Workflow Room dispatches whose first durable admission acknowledgement is lost.
// OUTPUT: Same-key reconciliation evidence with one external launch and a fenced accepted dispatch.
// POS: Service-level crash-window contract between the Workflow outbox and Room admission inbox.
package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
)

var errInjectedWorkflowRoomAckLoss = errors.New("injected acknowledgement loss after Room launch")

type crashReplayWorkflowRoomRunner struct {
	contextValue          *protocol.ConversationContextAggregate
	requests              []roomrealtime.ChatRequest
	launches              int
	replayRuntimeAttached bool
}

func (f *crashReplayWorkflowRoomRunner) HandleChat(context.Context, roomrealtime.ChatRequest) error {
	return errors.New("legacy Room delivery must not be used when durable receipts are available")
}

func (f *crashReplayWorkflowRoomRunner) HandleChatWithReceipt(
	_ context.Context,
	request roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	f.requests = append(f.requests, request)
	now := time.Date(2026, 7, 27, 16, 0, 0, 0, time.UTC)
	receipt := roomrealtime.ChatReceipt{
		AdmissionID:     "room-admission-crash-replay",
		ClientRequestID: request.ClientRequestID,
		RoundID:         request.RoundID,
		UserMessageID:   request.UserMessageID,
		Accepted:        true,
		RuntimeAttached: true,
		AcceptedAt:      now,
	}
	if len(f.requests) == 1 {
		f.launches++
		return receipt, errInjectedWorkflowRoomAckLoss
	}
	receipt.Duplicate = true
	receipt.Started = true
	receipt.RuntimeAttached = f.replayRuntimeAttached
	receipt.StartedAt = &now
	return receipt, nil
}

func (f *crashReplayWorkflowRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func TestWorkflowRoomDispatchReconcilesAmbiguousAdmissionWithoutDuplicateLaunch(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	room := &crashReplayWorkflowRoomRunner{
		replayRuntimeAttached: true,
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-crash-replay",
				HostAgentID: "agent-crash-replay",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-crash-replay",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "dispatch:crash-safe",
			Prompt: "Perform the crash-safe Workflow dispatch.",
			Label:  "crash-safe dispatch",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-crash-replay",
		Scope:       "room",
		RoomID:      "room-crash-replay",
		Name:        "crash-replay",
		Title:       "Crash replay",
		Script:      "return await agent('dispatch');",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-crash-replay",
	})
	if !errors.Is(createErr, ErrWorkflowDispatchAmbiguous) ||
		!errors.Is(createErr, errInjectedWorkflowRoomAckLoss) {
		t.Fatalf("create run error = %v", createErr)
	}
	if run == nil || len(run.NodeRuns) != 1 || run.NodeRuns[0].Dispatch == nil {
		t.Fatalf("run after acknowledgement loss = %+v", run)
	}
	firstDispatch := *run.NodeRuns[0].Dispatch
	if firstDispatch.Status != protocol.WorkflowDispatchStatusAmbiguous ||
		firstDispatch.Attempt != 1 ||
		firstDispatch.FencingToken != 1 ||
		room.launches != 1 {
		t.Fatalf("first dispatch = %+v, launches = %d", firstDispatch, room.launches)
	}

	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "dispatch:crash-safe",
			Prompt: "This renderer output changed after the durable dispatch was planned.",
			Label:  "changed renderer output",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	recovered, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: definition.OwnerUserID,
		Reason:      "Reconcile the durable Room admission receipt.",
	})
	if err != nil {
		t.Fatal(err)
	}
	if recovered == nil || len(recovered.NodeRuns) != 1 || recovered.NodeRuns[0].Dispatch == nil {
		t.Fatalf("recovered run = %+v", recovered)
	}
	dispatch := *recovered.NodeRuns[0].Dispatch
	if dispatch.DispatchID != firstDispatch.DispatchID ||
		dispatch.IdempotencyKey != firstDispatch.IdempotencyKey ||
		dispatch.RoundID != firstDispatch.RoundID ||
		dispatch.UserMessageID != firstDispatch.UserMessageID ||
		dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		dispatch.Attempt != 2 ||
		dispatch.FencingToken != 2 {
		t.Fatalf("reconciled dispatch = %+v, first = %+v", dispatch, firstDispatch)
	}
	if len(room.requests) != 2 ||
		room.requests[0].ClientRequestID != room.requests[1].ClientRequestID ||
		room.requests[0].RoundID != room.requests[1].RoundID ||
		room.requests[0].UserMessageID != room.requests[1].UserMessageID ||
		room.requests[0].Content != room.requests[1].Content ||
		room.launches != 1 {
		t.Fatalf("Room deliveries = %+v, launches = %d", room.requests, room.launches)
	}
	if workflowRunEventCount(recovered.Events, "node_dispatch_ambiguous") != 1 ||
		workflowRunEventCount(recovered.Events, "node_dispatch_claimed") != 2 ||
		workflowRunEventCount(recovered.Events, "node_dispatch_accepted") != 1 ||
		workflowRunEventCount(recovered.Events, "node_dispatch_started") != 1 {
		t.Fatalf("recovered events = %+v", recovered.Events)
	}
}

func TestWorkflowRoomDispatchRejectsDetachedStartedAdmission(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	room := &crashReplayWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-detached-replay",
				HostAgentID: "agent-detached-replay",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-detached-replay",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "dispatch:detached",
			Prompt: "Perform the Workflow dispatch before the process exits.",
			Label:  "detached dispatch",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-detached-replay",
		Scope:       "room",
		RoomID:      "room-detached-replay",
		Name:        "detached-replay",
		Title:       "Detached replay",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-detached-replay",
	})
	if !errors.Is(createErr, ErrWorkflowDispatchAmbiguous) ||
		run == nil ||
		len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous {
		t.Fatalf("run after lost first acknowledgement = run:%+v err:%v", run, createErr)
	}
	firstDispatch := *run.NodeRuns[0].Dispatch

	delivery, replayErr := service.deliverWorkflowRoomChat(
		ctx,
		*run,
		run.NodeRuns[0],
		protocol.WorkflowDispatchKindAgent,
		roomrealtime.ChatRequest{
			EventObserver: service.observeRoomWorkflowEvent(*run, run.NodeRuns[0].NodeRunID),
		},
		workflowDurableDispatchRecoverySource,
	)
	if !errors.Is(replayErr, ErrWorkflowDispatchRuntimeDetached) {
		t.Fatalf("detached replay error = %v", replayErr)
	}
	if delivery.Accepted ||
		delivery.Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous ||
		delivery.Dispatch.Attempt != firstDispatch.Attempt+1 ||
		delivery.Dispatch.FencingToken != firstDispatch.FencingToken+1 ||
		!delivery.Receipt.Started ||
		delivery.Receipt.RuntimeAttached {
		t.Fatalf("detached replay delivery = %+v, first = %+v", delivery, firstDispatch)
	}
	if len(room.requests) != 2 ||
		room.requests[0].ClientRequestID != room.requests[1].ClientRequestID ||
		room.requests[0].RoundID != room.requests[1].RoundID ||
		room.launches != 1 {
		t.Fatalf("detached Room replay requests = %+v launches=%d", room.requests, room.launches)
	}

	current, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(current.NodeRuns) != 1 ||
		current.NodeRuns[0].Dispatch == nil ||
		current.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous ||
		workflowRunEventCount(current.Events, "node_dispatch_accepted") != 0 ||
		workflowRunEventCount(current.Events, "node_dispatch_started") != 0 {
		t.Fatalf("detached replay was incorrectly accepted = %+v", current)
	}
}

func TestPendingDetachedReplacementPersistsAmbiguousSettlementAuthorityAcrossServiceRestart(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 27, 19, 0, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	room := &crashReplayWorkflowRoomRunner{
		replayRuntimeAttached: true,
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-ambiguous-replacement",
				HostAgentID: "agent-ambiguous-replacement",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-ambiguous-replacement",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "dispatch:ambiguous-replacement",
			Prompt: "Persist a detached replacement after acknowledgement loss.",
			Label:  "ambiguous replacement",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-ambiguous-replacement",
		Scope:       "room",
		RoomID:      "room-ambiguous-replacement",
		Name:        "ambiguous-replacement",
		Title:       "Ambiguous replacement",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-ambiguous-replacement",
	})
	if !errors.Is(createErr, ErrWorkflowDispatchAmbiguous) ||
		run == nil ||
		len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous {
		t.Fatalf("initial ambiguous run=%+v err=%v", run, createErr)
	}
	original := run.NodeRuns[0]
	planned, replacement, err := service.planActiveRoomNodeReplacement(
		ctx,
		*run,
		original,
		workflowActiveReplacementPolicy{
			Reason:         "The accepted admission is detached after acknowledgement loss.",
			Source:         "detached_runtime_recovery",
			AllowAmbiguous: true,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	replacementRequest, ok := workflowMap(replacement.Input["replacement_request"])
	if planned == nil ||
		!ok ||
		replacementRequest["allow_ambiguous"] != true ||
		workflowString(replacementRequest["source"]) != "detached_runtime_recovery" {
		t.Fatalf("persisted replacement authority run=%+v replacement=%+v", planned, replacement)
	}

	restarted := NewService(service.repo)
	restarted.nowFn = service.nowFn
	restarted.SetRoomRunner(room)
	result, err := restarted.ReconcilePendingNodeReplacements(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if result.TargetCount != 1 || result.ResumedCount != 1 || len(room.requests) != 2 {
		t.Fatalf("restarted replacement result=%+v requests=%d", result, len(room.requests))
	}
	recovered, err := restarted.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	superseded, ok := findWorkflowNodeRunByID(recovered.NodeRuns, original.NodeRunID)
	if !ok ||
		superseded.Dispatch == nil ||
		superseded.Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("superseded ambiguous dispatch = %+v", superseded)
	}
	fresh, ok := findWorkflowNodeRunByID(recovered.NodeRuns, replacement.NodeRunID)
	if !ok ||
		fresh.Status != protocol.WorkflowNodeRunStatusRunning ||
		fresh.Dispatch == nil ||
		fresh.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("fresh replacement dispatch = %+v", fresh)
	}
}
