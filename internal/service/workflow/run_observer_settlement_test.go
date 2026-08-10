package workflow

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"
)

type terminalBeforeAcceptanceRoomRunner struct {
	contextValue *protocol.ConversationContextAggregate
	requests     chan roomrealtime.ChatRequest
	release      chan struct{}
	now          time.Time
}

type terminalBeforeDeliveryErrorRoomRunner struct {
	contextValue *protocol.ConversationContextAggregate
	now          time.Time
}

func (f *terminalBeforeAcceptanceRoomRunner) HandleChat(
	context.Context,
	roomrealtime.ChatRequest,
) error {
	return errors.New("legacy Room delivery must not be used when durable receipts are available")
}

func (f *terminalBeforeAcceptanceRoomRunner) HandleChatWithReceipt(
	ctx context.Context,
	request roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	select {
	case f.requests <- request:
	case <-ctx.Done():
		return roomrealtime.ChatReceipt{}, ctx.Err()
	}
	select {
	case <-f.release:
	case <-ctx.Done():
		return roomrealtime.ChatReceipt{}, ctx.Err()
	}
	startedAt := f.now
	return roomrealtime.ChatReceipt{
		AdmissionID:     "admission-terminal-before-acceptance",
		ClientRequestID: request.ClientRequestID,
		RoundID:         request.RoundID,
		UserMessageID:   request.UserMessageID,
		Accepted:        true,
		Started:         true,
		RuntimeAttached: true,
		AcceptedAt:      f.now,
		StartedAt:       &startedAt,
	}, nil
}

func (f *terminalBeforeAcceptanceRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func (f *terminalBeforeDeliveryErrorRoomRunner) HandleChat(
	context.Context,
	roomrealtime.ChatRequest,
) error {
	return errors.New("legacy Room delivery must not be used when durable receipts are available")
}

func (f *terminalBeforeDeliveryErrorRoomRunner) HandleChatWithReceipt(
	ctx context.Context,
	request roomrealtime.ChatRequest,
) (roomrealtime.ChatReceipt, error) {
	request.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		MessageID:  "message-terminal-before-delivery-error",
		SessionKey: request.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype":     "task_updated",
				"task_id":     "task-terminal-before-delivery-error",
				"status":      "completed",
				"workflow_id": request.InputOptions.Metadata["workflow_id"],
				"run_id":      request.InputOptions.Metadata["run_id"],
				"node_run_id": request.InputOptions.Metadata["node_run_id"],
				"node_key":    request.InputOptions.Metadata["node_key"],
			},
		},
		Timestamp: f.now.Add(time.Minute).UnixMilli(),
	})
	startedAt := f.now
	return roomrealtime.ChatReceipt{
		AdmissionID:     "admission-terminal-before-delivery-error",
		ClientRequestID: request.ClientRequestID,
		RoundID:         request.RoundID,
		UserMessageID:   request.UserMessageID,
		Accepted:        true,
		Started:         true,
		RuntimeAttached: true,
		AcceptedAt:      f.now,
		StartedAt:       &startedAt,
	}, errors.New("injected post-launch Room receipt error")
}

func (f *terminalBeforeDeliveryErrorRoomRunner) GetConversationContext(
	context.Context,
	string,
) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

func TestRoomTaskTerminalAtomicallySettlesDispatchAndLateFailureCannotOverwrite(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-atomic-settlement", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "atomic-settlement:task",
			Prompt: "Complete the atomic settlement task.",
			Label:  "atomic-settlement",
			Metadata: map[string]string{
				"node_key":    "atomic-settlement",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "atomic-settlement"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-atomic-settlement",
		Scope:       "room",
		RoomID:      "room-atomic-settlement",
		Name:        "atomic-dispatch-settlement",
		Title:       "Atomic dispatch settlement",
		Script:      "return await agent('complete atomic settlement');",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "atomic-settlement",
			Title:        "Atomic settlement",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-atomic-settlement",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 || run.NodeRuns[0].Dispatch == nil {
		t.Fatalf("initial dispatch run=%+v requests=%d", run, len(room.requests))
	}
	beforeTerminalRevision := run.Revision
	taskID := "task-atomic-settlement"
	terminalAt := now.Add(time.Minute)
	room.requests[0].EventObserver(ctx, workflowTaskTerminalEvent(
		"message-atomic-settlement-success",
		run,
		run.NodeRuns[0],
		taskID,
		"completed",
		terminalAt,
	))

	settled, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if settled.Revision != beforeTerminalRevision+2 ||
		settled.LastEventSequence != run.LastEventSequence+2 ||
		settled.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		settled.NodeRuns[0].Dispatch == nil ||
		settled.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		settled.NodeRuns[0].Dispatch.ExternalID != taskID {
		t.Fatalf("atomic observer settlement = %+v", settled)
	}
	if len(settled.Events) < 2 ||
		settled.Events[len(settled.Events)-2].EventType != "node_task_succeeded" ||
		settled.Events[len(settled.Events)-1].EventType != "node_dispatch_settled" {
		t.Fatalf("observer settlement events = %+v", settled.Events)
	}

	room.requests[0].EventObserver(ctx, workflowTaskTerminalEvent(
		"message-atomic-settlement-late-failure",
		run,
		run.NodeRuns[0],
		taskID,
		"failed",
		terminalAt.Add(time.Minute),
	))
	afterLate, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterLate.Revision != settled.Revision ||
		afterLate.LastEventSequence != settled.LastEventSequence ||
		afterLate.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		afterLate.NodeRuns[0].Dispatch == nil ||
		afterLate.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("late failure overwrote first terminal truth = %+v", afterLate)
	}
	if counts := notifier.actionCounts(); counts["node_task_failed"] != 0 {
		t.Fatalf("late failure emitted a terminal notification: %+v", notifier.events)
	}
}

func TestRoomTaskTerminalBeforeAcceptanceReceiptConvergesToSettledTruth(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	service.nowFn = func() time.Time { return now }
	room := &terminalBeforeAcceptanceRoomRunner{
		now:      now,
		requests: make(chan roomrealtime.ChatRequest, 1),
		release:  make(chan struct{}),
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-terminal-before-acceptance",
				HostAgentID: "agent-terminal-before-acceptance",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-terminal-before-acceptance",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "terminal-before-acceptance:dispatch",
			Prompt: "Finish before the Workflow acceptance receipt is committed.",
			Label:  "terminal before acceptance",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-terminal-before-acceptance",
		Scope:       "room",
		RoomID:      "room-terminal-before-acceptance",
		Name:        "terminal-before-acceptance",
		Title:       "Terminal before acceptance",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	type createResult struct {
		run *protocol.WorkflowRun
		err error
	}
	created := make(chan createResult, 1)
	go func() {
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    definition.OwnerUserID,
			RoomID:         definition.RoomID,
			ConversationID: "conversation-terminal-before-acceptance",
		})
		created <- createResult{run: run, err: createErr}
	}()

	var request roomrealtime.ChatRequest
	select {
	case request = <-room.requests:
	case <-time.After(2 * time.Second):
		t.Fatal("Workflow Room dispatch did not reach the pre-acceptance barrier")
	}
	runID := request.InputOptions.Metadata["run_id"]
	nodeRunID := request.InputOptions.Metadata["node_run_id"]
	if runID == "" || nodeRunID == "" {
		t.Fatalf("Workflow Room dispatch metadata = %+v", request.InputOptions.Metadata)
	}
	taskID := "task-terminal-before-acceptance"
	observerDone := make(chan struct{})
	go func() {
		defer close(observerDone)
		request.EventObserver(ctx, protocol.EventMessage{
			EventType:  protocol.EventTypeMessage,
			MessageID:  "message-terminal-before-acceptance",
			SessionKey: request.SessionKey,
			Data: map[string]any{
				"metadata": map[string]any{
					"subtype":     "task_updated",
					"task_id":     taskID,
					"status":      "completed",
					"workflow_id": definition.WorkflowID,
					"run_id":      runID,
					"node_run_id": nodeRunID,
					"node_key":    "dispatch",
				},
			},
			Timestamp: now.Add(time.Minute).UnixMilli(),
		})
	}()

	deadline := time.After(2 * time.Second)
	for {
		current, getErr := service.GetRun(ctx, definition.OwnerUserID, runID)
		if getErr == nil &&
			current != nil &&
			len(current.NodeRuns) == 1 &&
			current.NodeRuns[0].Status == protocol.WorkflowNodeRunStatusSucceeded &&
			current.NodeRuns[0].Dispatch != nil &&
			current.NodeRuns[0].Dispatch.Status == protocol.WorkflowDispatchStatusSettled {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("terminal callback did not settle claimed dispatch: run=%+v err=%v", current, getErr)
		case <-time.After(5 * time.Millisecond):
		}
	}
	close(room.release)

	select {
	case result := <-created:
		if result.err != nil {
			t.Fatalf("CreateRun after terminal-before-acceptance = run:%+v err:%v", result.run, result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CreateRun remained blocked after acceptance receipt release")
	}
	select {
	case <-observerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("terminal observer did not complete")
	}

	finalRun, err := service.GetRun(ctx, definition.OwnerUserID, runID)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := finalRun.NodeRuns[0].Dispatch
	if finalRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		dispatch == nil ||
		dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		dispatch.ExternalID != taskID ||
		dispatch.AcceptedAt == nil ||
		dispatch.SettledAt == nil ||
		workflowRunEventCount(finalRun.Events, "node_dispatch_settled") != 1 {
		t.Fatalf("terminal-before-acceptance canonical truth = %+v", finalRun)
	}
}

func TestRoomTaskTerminalBeforeDeliveryErrorPreservesSettledTruth(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	service.nowFn = func() time.Time { return now }
	room := &terminalBeforeDeliveryErrorRoomRunner{
		now: now,
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-terminal-before-delivery-error",
				HostAgentID: "agent-terminal-before-delivery-error",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-terminal-before-delivery-error",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "terminal-before-delivery-error:dispatch",
			Prompt: "Finish before the Room delivery call returns its post-launch error.",
			Label:  "terminal before delivery error",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-terminal-before-delivery-error",
		Scope:       "room",
		RoomID:      room.contextValue.Room.ID,
		Name:        "terminal-before-delivery-error",
		Title:       "Terminal before delivery error",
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
		ConversationID: "conversation-terminal-before-delivery-error",
	})
	if err != nil {
		t.Fatalf("terminal truth must win over the later delivery error: run=%+v err=%v", run, err)
	}
	current, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(current.NodeRuns) != 1 ||
		current.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		current.NodeRuns[0].Dispatch == nil ||
		current.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		workflowRunEventCount(current.Events, "node_dispatch_failed") != 0 {
		t.Fatalf("post-launch error overwrote terminal truth = %+v", current)
	}
}

func TestCancelRunStopsRoundAgainWhenLaunchWinsAfterCancellationFence(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	service.nowFn = func() time.Time { return now }
	room := &terminalBeforeAcceptanceRoomRunner{
		now:      now,
		requests: make(chan roomrealtime.ChatRequest, 1),
		release:  make(chan struct{}),
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-launch-after-cancel",
				HostAgentID: "agent-launch-after-cancel",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-launch-after-cancel",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "launch-after-cancel:dispatch",
			Prompt: "Block launch until cancellation has committed its durable fence.",
			Label:  "launch after cancel",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	var stoppedRoundIDs []string
	service.SetRoundStopper(func(_ context.Context, _ string, roundID string) error {
		stoppedRoundIDs = append(stoppedRoundIDs, roundID)
		return nil
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-launch-after-cancel",
		Scope:       "room",
		RoomID:      room.contextValue.Room.ID,
		Name:        "launch-after-cancel",
		Title:       "Launch after cancel",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "dispatch",
			Title:        "Dispatch",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	type createResult struct {
		run *protocol.WorkflowRun
		err error
	}
	created := make(chan createResult, 1)
	go func() {
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    definition.OwnerUserID,
			RoomID:         definition.RoomID,
			ConversationID: "conversation-launch-after-cancel",
		})
		created <- createResult{run: run, err: createErr}
	}()

	var request roomrealtime.ChatRequest
	select {
	case request = <-room.requests:
	case <-time.After(2 * time.Second):
		t.Fatal("Workflow delivery did not reach the launch-after-cancel barrier")
	}
	cancelled, err := service.CancelRun(ctx, request.InputOptions.Metadata["run_id"], protocol.CancelWorkflowRunRequest{
		OwnerUserID: definition.OwnerUserID,
		Reason:      "cancel before Room launch returns",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled ||
		cancelled.NodeRuns[0].Dispatch == nil ||
		cancelled.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("durable cancellation fence = %+v", cancelled)
	}
	close(room.release)

	var result createResult
	select {
	case result = <-created:
	case <-time.After(2 * time.Second):
		t.Fatal("Workflow delivery remained blocked after launch release")
	}
	if !errors.Is(result.err, ErrRunConflict) ||
		!errors.Is(result.err, workflowstore.ErrRunTransitionConflict) ||
		result.run == nil ||
		result.run.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("late accepted launch result = run:%+v err:%v", result.run, result.err)
	}
	if len(stoppedRoundIDs) != 2 ||
		stoppedRoundIDs[0] != request.RoundID ||
		stoppedRoundIDs[1] != request.RoundID {
		t.Fatalf("round cleanup calls = %+v, want pre- and post-launch stop for %q", stoppedRoundIDs, request.RoundID)
	}
	stored, err := service.GetRun(ctx, definition.OwnerUserID, cancelled.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != protocol.WorkflowRunStatusCancelled ||
		stored.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		stored.NodeRuns[0].Dispatch == nil ||
		stored.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		workflowRunEventCount(stored.Events, "node_dispatch_accepted") != 0 {
		t.Fatalf("late launch overwrote cancellation fence = %+v", stored)
	}
}

func TestRoomTaskObserverLogsPersistenceFailure(t *testing.T) {
	db, err := sql.Open("sqlite", "file:workflow-observer-settlement-log?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	repo := workflowstore.NewRepository(config.Config{DatabaseDriver: "sqlite"}, db)
	service := NewService(repo)
	var logs bytes.Buffer
	service.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	run := protocol.WorkflowRun{
		WorkflowID: "workflow-observer-log",
		RunID:      "run-observer-log",
		SessionKey: "room:conversation-observer-log",
	}
	nodeRun := protocol.WorkflowNodeRun{
		NodeRunID: "node-run-observer-log",
		NodeKey:   "observer-log",
	}
	service.observeRoomWorkflowEvent(run, nodeRun.NodeRunID)(
		context.Background(),
		workflowTaskTerminalEvent(
			"message-observer-log",
			&run,
			nodeRun,
			"task-observer-log",
			"completed",
			time.Now().UTC(),
		),
	)

	output := logs.String()
	for _, expected := range []string{
		"持久化 Workflow Room task 与 dispatch settlement 失败",
		"workflow_id=workflow-observer-log",
		"run_id=run-observer-log",
		"node_run_id=node-run-observer-log",
		"task_id=task-observer-log",
	} {
		if !strings.Contains(output, expected) {
			t.Fatalf("observer persistence log missing %q: %s", expected, output)
		}
	}
}

func workflowTaskTerminalEvent(
	messageID string,
	run *protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	taskID string,
	status string,
	occurredAt time.Time,
) protocol.EventMessage {
	return protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		MessageID:  messageID,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"content": "Workflow task " + status,
			"metadata": map[string]any{
				"subtype":           "task_updated",
				"task_id":           taskID,
				"status":            status,
				"workflow_id":       run.WorkflowID,
				"run_id":            run.RunID,
				"node_run_id":       nodeRun.NodeRunID,
				"node_key":          nodeRun.NodeKey,
				"workflow_call_key": workflowNodeRunCallKey(nodeRun),
			},
		},
		Timestamp: occurredAt.UnixMilli(),
	}
}
