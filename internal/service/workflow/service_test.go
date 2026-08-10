package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomrealtime "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
	workflowstore "github.com/nexus-research-lab/nexus/internal/storage/workflow"

	_ "modernc.org/sqlite"
)

func TestUpdateDefinitionSavesReusableWorkflow(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 14, 0, 0, 0, time.UTC)
	}
	ids := []string{"wf-update", "node-a"}
	service.idFactory = func(string) string {
		if len(ids) == 0 {
			t.Fatal("unexpected id request")
		}
		value := ids[0]
		ids = ids[1:]
		return value
	}
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)

	created, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "editable-flow",
		Title:       "Editable flow",
		Script:      "return { status: 'succeeded' }",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "a", Title: "A", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	title := "Edited flow"
	description := "Runs an edited reusable JS workflow"
	commandName := "edited-flow"
	script := "return { status: 'succeeded', summary: 'edited' }"
	updated, err := service.UpdateDefinition(ctx, created.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Title:       &title,
		Description: &description,
		CommandName: &commandName,
		Script:      &script,
		Metadata:    map[string]any{"origin": "test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Title != title ||
		updated.Description != description ||
		updated.CommandName != commandName ||
		updated.Script != script ||
		workflowString(updated.Metadata["origin"]) != "test" ||
		len(updated.Nodes) != 1 {
		t.Fatalf("updated definition = %+v", updated)
	}
	if counts := notifier.actionCounts(); counts["definition_updated"] != 1 {
		t.Fatalf("workflow change notifications = %+v", notifier.events)
	}
}

func TestDefinitionRejectsDuplicateNameAndCommand(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	created, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "duplicate-flow",
		Title:       "Duplicate flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        created.Name,
		Title:       "Duplicate name",
		Script:      "return { status: 'succeeded' }",
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate name create error = %v", err)
	}

	_, err = service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "duplicate-command-flow",
		Title:       "Duplicate command",
		CommandName: created.CommandName,
		Script:      "return { status: 'succeeded' }",
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate command create error = %v", err)
	}
}

func TestCreateRunPersistsScriptArtifacts(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 9, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, _ protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{
			Value: map[string]any{"status": "succeeded", "summary": "done"},
			Artifacts: []workflowScriptArtifact{
				{Kind: "markdown", Title: "Summary", Content: "workflow facts", NodeKey: "discover"},
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "artifact-flow",
		Title:       "Artifact flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded || len(run.Artifacts) != 1 {
		t.Fatalf("run artifacts = %+v", run)
	}
	artifact := run.Artifacts[0]
	if artifact.Kind != "markdown" ||
		artifact.Title != "Summary" ||
		artifact.Content != "workflow facts" ||
		artifact.NodeID != run.NodeRuns[0].NodeID {
		t.Fatalf("artifact = %+v, node = %+v", artifact, run.NodeRuns[0])
	}

	if _, err := service.persistWorkflowScriptArtifacts(ctx, *run, workflowScriptResult{
		Artifacts: []workflowScriptArtifact{
			{Kind: "markdown", Title: "Summary", Content: "workflow facts", NodeKey: "discover"},
		},
	}, service.nowFn()); err != nil {
		t.Fatal(err)
	}
	loaded, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if loaded == nil || len(loaded.Artifacts) != 1 {
		t.Fatalf("loaded run artifacts = %+v", loaded)
	}
}

func TestCreateRunPersistsHumanCheckpointWithArtifact(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 9, 15, 0, 0, time.UTC)
	}
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-human-artifact", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, _ protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{
			Pending:       true,
			State:         map[string]any{"cursor": "awaiting-review"},
			StateCaptured: true,
			HumanCalls: []workflowScriptHumanCall{
				{
					Key:        "human:review",
					Prompt:     "Review the generated evidence",
					Label:      "review",
					Checkpoint: "review",
					Phase:      "Review",
				},
			},
			Artifacts: []workflowScriptArtifact{
				{
					Kind:    "markdown",
					Title:   "Evidence",
					Content: "durable evidence",
					NodeKey: "review",
				},
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-human-artifact",
		Scope:       "room",
		RoomID:      "room-human-artifact",
		Name:        "human-artifact-flow",
		Title:       "Human artifact flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "review", Title: "Review", ExecutorType: protocol.WorkflowExecutorTypeHuman},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-human-artifact",
		RoomID:         "room-human-artifact",
		ConversationID: "conversation-human-artifact",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusPaused ||
		run.Revision != 3 ||
		run.LastEventSequence != 2 ||
		len(run.Artifacts) != 1 ||
		workflowRunEventCount(run.Events, "script_waiting_for_human") != 1 {
		t.Fatalf("human checkpoint artifact run = %+v", run)
	}
	if run.Execution == nil ||
		run.Execution.Script.Status != protocol.WorkflowRunScriptStatusWaitingForHuman ||
		!run.Execution.Script.StateCaptured ||
		workflowString(run.Execution.Script.State["cursor"]) != "awaiting-review" ||
		len(run.Execution.WaitingHumanCheckpoints) != 1 ||
		run.Execution.WaitingHumanCheckpoints[0].Key != "human:review" ||
		run.Execution.Terminal != nil ||
		run.Execution.FinalResult != nil {
		t.Fatalf("human checkpoint execution snapshot = %+v", run.Execution)
	}
	if run.Artifacts[0].Title != "Evidence" ||
		run.Artifacts[0].NodeID != run.NodeRuns[0].NodeID {
		t.Fatalf("human checkpoint artifact = %+v node=%+v", run.Artifacts[0], run.NodeRuns[0])
	}
}

func TestCreateRunPersistsPartialScriptFailureEvidence(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 9, 30, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, _ protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{
			State: map[string]any{
				"cursor": map[string]any{"phase": "scan", "index": float64(2)},
			},
			Checkpoints: []workflowScriptCheckpoint{
				{Name: "Scan", Data: map[string]any{"type": "phase"}},
				{Name: "before-crash", Data: map[string]any{"count": float64(2)}},
			},
			Logs: []workflowScriptLog{
				{Level: "log", Message: "scan started"},
			},
			Artifacts: []workflowScriptArtifact{
				{Kind: "markdown", Title: "Crash notes", Content: "partial evidence", NodeKey: "scan"},
			},
		}, errors.New("scan crashed after partial evidence")
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "failure-evidence-flow",
		Title:       "Failure evidence flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "scan", Title: "Scan", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err == nil || !strings.Contains(err.Error(), "scan crashed after partial evidence") {
		t.Fatalf("CreateRun error = %v", err)
	}
	if run == nil || run.Status != protocol.WorkflowRunStatusFailed || len(run.Artifacts) != 1 {
		t.Fatalf("failed run = %+v", run)
	}
	event, ok := workflowRunEventByType(run.Events, "script_failed")
	if !ok {
		t.Fatalf("script_failed event missing: %+v", run.Events)
	}
	if workflowString(event.Payload["error"]) != "scan crashed after partial evidence" ||
		workflowString(event.Payload["log_count"]) != "1" ||
		workflowString(event.Payload["checkpoint_count"]) != "2" ||
		workflowString(event.Payload["phase_count"]) != "1" ||
		workflowString(event.Payload["artifact_count"]) != "1" {
		t.Fatalf("script_failed payload = %+v", event.Payload)
	}
	state, _ := workflowMap(event.Payload["state"])
	cursor, _ := workflowMap(state["cursor"])
	if workflowString(cursor["phase"]) != "scan" || workflowString(cursor["index"]) != "2" {
		t.Fatalf("script_failed state = %+v", event.Payload["state"])
	}
	logs, _ := event.Payload["logs"].([]any)
	if len(logs) != 1 {
		t.Fatalf("script_failed logs = %+v", event.Payload["logs"])
	}
	loaded, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Artifacts) != 1 ||
		loaded.Artifacts[0].Title != "Crash notes" ||
		loaded.Artifacts[0].NodeID != run.NodeRuns[0].NodeID {
		t.Fatalf("loaded failed run artifacts = %+v", loaded.Artifacts)
	}
}

func TestDisablingWorkflowCommandReleasesCommandName(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	first, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "first-flow",
		Title:       "First flow",
		CommandName: "shared-command",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "second-flow",
		Title:       "Second flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}

	sharedCommand := "shared-command"
	_, err = service.UpdateDefinition(ctx, second.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		CommandName: &sharedCommand,
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("duplicate command update error = %v", err)
	}

	commandEnabled := false
	updatedFirst, err := service.UpdateDefinition(ctx, first.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID:    "owner-1",
		CommandEnabled: &commandEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updatedFirst.CommandEnabled || updatedFirst.CommandName != "" {
		t.Fatalf("disabled workflow command still reserved: %+v", updatedFirst)
	}

	updatedSecond, err := service.UpdateDefinition(ctx, second.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		CommandName: &sharedCommand,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updatedSecond.CommandName != sharedCommand || !updatedSecond.CommandEnabled {
		t.Fatalf("updated second command = %+v", updatedSecond)
	}
}

func TestResumeRunRetryFailedScriptRestartsFailedScriptRun(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	attempts := 0
	var retryInputRun protocol.WorkflowRun
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		attempts++
		if attempts == 1 {
			return workflowScriptResult{
				State: map[string]any{"cursor": "failed attempt state"},
			}, errors.New("script crashed")
		}
		retryInputRun = run
		return workflowScriptResult{Value: "retry succeeded"}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "retry-failed-script-flow",
		Title:       "Retry failed script flow",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err == nil || !strings.Contains(err.Error(), "script crashed") {
		t.Fatalf("CreateRun error = %v", err)
	}
	if run == nil || run.Status != protocol.WorkflowRunStatusFailed || run.FinishedAt == nil {
		t.Fatalf("failed run = %+v", run)
	}
	if run.Execution == nil ||
		run.Execution.Script.Status != protocol.WorkflowRunScriptStatusFailed ||
		run.Execution.Script.StateCaptured ||
		run.Execution.Script.Failure == nil ||
		run.Execution.Terminal == nil ||
		run.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindScript ||
		run.Execution.Terminal.EventID != run.Execution.Script.Failure.EventID ||
		!run.Execution.Script.Failure.StateCaptured ||
		workflowString(run.Execution.Script.Failure.State["cursor"]) != "failed attempt state" {
		t.Fatalf("failed execution snapshot = %+v", run.Execution)
	}
	if run.Recovery == nil ||
		run.Recovery.State != "failed_script" ||
		run.Recovery.NextAction != "retry_failed_script" ||
		!run.Recovery.CanRetry ||
		run.Recovery.CanResume {
		t.Fatalf("failed script recovery = %+v", run.Recovery)
	}
	retryAction := workflowRunSuggestedActionByName(run.Recovery.SuggestedActions, "retry_failed_script")
	if retryAction == nil ||
		retryAction.Tool != "resume_workflow" ||
		retryAction.Args["retry_failed_script"] != true ||
		retryAction.Args["run_id"] != run.RunID {
		t.Fatalf("retry failed script action = %+v", retryAction)
	}

	unchanged, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "ordinary resume should not restart failed run",
	})
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Status != protocol.WorkflowRunStatusFailed || attempts != 1 {
		t.Fatalf("ordinary resume changed failed run: run=%+v attempts=%d", unchanged, attempts)
	}

	retried, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:       "owner-1",
		Reason:            "operator accepted script retry",
		RetryFailedScript: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 2 ||
		retryInputRun.Status != protocol.WorkflowRunStatusRunning ||
		retryInputRun.Error != "" ||
		retryInputRun.FinishedAt != nil ||
		workflowScriptState(retryInputRun) != nil {
		t.Fatalf("retry executor input = %+v attempts=%d", retryInputRun, attempts)
	}
	if retried.Status != protocol.WorkflowRunStatusSucceeded ||
		retried.Error != "" ||
		retried.Execution == nil ||
		retried.Execution.Terminal == nil ||
		retried.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindResult ||
		workflowRunEventCount(retried.Events, "script_retry_started") != 1 ||
		workflowRunEventCount(retried.Events, "script_failed") != 1 ||
		workflowRunEventCount(retried.Events, "script_completed") != 1 {
		t.Fatalf("retried run = %+v", retried)
	}
	completedEvent, ok := workflowRunEventByType(retried.Events, "script_completed")
	if !ok || completedEvent.Payload["value"] != "retry succeeded" {
		t.Fatalf("script completed event = %+v", completedEvent)
	}
	retryEvent, ok := workflowRunEventByType(retried.Events, "script_retry_started")
	if !ok ||
		retryEvent.Payload["source"] != "manual" ||
		retryEvent.Payload["reason"] != "operator accepted script retry" {
		t.Fatalf("script retry event = %+v", retryEvent)
	}
}

func TestRetryFailedScriptDefinitionLossRecordsCurrentDispatchFailure(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 4, 10, 30, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-missing-retry-definition", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	service.scriptExecutor = func(context.Context, protocol.WorkflowDefinition, protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{
			State:         map[string]any{"cursor": "failure evidence"},
			StateCaptured: true,
		}, errors.New("script crashed before definition disappeared")
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-missing-retry-definition",
		Scope:       "room",
		RoomID:      "room-missing-retry-definition",
		Name:        "missing-retry-definition",
		Title:       "Missing retry definition",
		Script:      `return "unused";`,
	})
	if err != nil {
		t.Fatal(err)
	}
	definition.Metadata = map[string]any{
		"source":    "file",
		"file_path": filepath.Join(t.TempDir(), "removed-workflow.js"),
	}
	definition, err = service.repo.UpdateDefinition(ctx, *definition)
	if err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{t.TempDir()})

	run, err := service.repo.CreateRun(ctx, protocol.WorkflowRun{
		RunID:          "run-missing-retry-definition",
		WorkflowID:     definition.WorkflowID,
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-missing-retry-definition",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-missing-retry-definition"),
		Status:         protocol.WorkflowRunStatusQueued,
		Execution:      newWorkflowRunExecutionSnapshot(now),
		CreatedAt:      now,
		UpdatedAt:      now,
	}, protocol.WorkflowEvent{
		EventID:   "event-missing-retry-definition-created",
		RunID:     "run-missing-retry-definition",
		EventType: "run_created",
		CreatedAt: now,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	failed, dispatchErr := service.dispatchCreatedRun(ctx, *definition, run)
	if dispatchErr == nil || !strings.Contains(dispatchErr.Error(), "script crashed") {
		t.Fatalf("initial dispatch error = %v", dispatchErr)
	}
	decoratedFailed := workflowRunWithRecovery(*failed)
	failed = &decoratedFailed
	if failed.Execution == nil ||
		failed.Execution.Terminal == nil ||
		failed.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindScript ||
		failed.Recovery == nil ||
		failed.Recovery.State != "failed_script" {
		t.Fatalf("initial failed script truth = %+v", failed)
	}

	retried, retryErr := service.ResumeRun(ctx, failed.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:       failed.OwnerUserID,
		RetryFailedScript: true,
		Reason:            "retry after source file removal",
	})
	if !errors.Is(retryErr, ErrDefinitionNotFound) {
		t.Fatalf("retry error = %v", retryErr)
	}
	if retried == nil ||
		retried.Execution == nil ||
		retried.Execution.Terminal == nil ||
		retried.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindDispatch ||
		retried.Execution.Script.Failure == nil ||
		retried.Execution.Terminal.EventID == retried.Execution.Script.Failure.EventID ||
		retried.Recovery == nil ||
		retried.Recovery.State == "failed_script" ||
		retried.Recovery.CanRetry ||
		workflowRunSuggestedActionByName(retried.Recovery.SuggestedActions, "retry_failed_script") != nil {
		t.Fatalf("dispatch failure recovery truth = %+v", retried)
	}
}

func TestWorkflowRunDurableSnapshotSurvivesBoundedEventWindows(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 4, 11, 0, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-snapshot", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	service.scriptExecutor = func(context.Context, protocol.WorkflowDefinition, protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{
			Pending:       true,
			State:         map[string]any{"cursor": "canonical"},
			StateCaptured: true,
			Checkpoints: []workflowScriptCheckpoint{
				{Name: "Canonical phase", Data: map[string]any{"type": "phase"}},
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-snapshot",
		Scope:       "room",
		RoomID:      "room-snapshot",
		Name:        "durable-snapshot-flow",
		Title:       "Durable snapshot flow",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-snapshot",
		RoomID:         "room-snapshot",
		ConversationID: "conversation-snapshot",
	})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 125; index++ {
		eventTime := now.Add(time.Duration(index+1) * time.Second)
		_, err = service.repo.UpdateRunStatus(
			ctx,
			run.OwnerUserID,
			run.RunID,
			protocol.WorkflowRunStatusRunning,
			"",
			"",
			nil,
			nil,
			protocol.WorkflowEvent{
				EventID:   fmt.Sprintf("audit-%03d", index),
				RunID:     run.RunID,
				EventType: "audit_observed",
				CreatedAt: eventTime,
			},
		)
		if err != nil {
			t.Fatal(err)
		}
	}

	detail, err := service.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(detail.Events) != 100 ||
		detail.Events[0].EventSequence != detail.LastEventSequence-99 ||
		detail.Events[len(detail.Events)-1].EventSequence != detail.LastEventSequence ||
		detail.Revision != detail.LastEventSequence {
		t.Fatalf("detail event window = revision:%d watermark:%d events:%+v", detail.Revision, detail.LastEventSequence, detail.Events)
	}
	if workflowString(detail.State["cursor"]) != "canonical" ||
		detail.LatestPhase != "Canonical phase" ||
		detail.Execution == nil ||
		detail.Execution.Script.Status != protocol.WorkflowRunScriptStatusYielded {
		t.Fatalf("detail durable snapshot = %+v", detail)
	}

	listed, err := service.ListRuns(ctx, run.OwnerUserID, workflowstore.RunFilter{WorkflowID: definition.WorkflowID, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Items) != 1 || len(listed.Items[0].Events) != 50 ||
		workflowString(listed.Items[0].State["cursor"]) != "canonical" ||
		listed.Items[0].LatestPhase != "Canonical phase" {
		t.Fatalf("list durable snapshot = %+v", listed.Items)
	}

	page, err := service.repo.ListEventsAfter(ctx, run.RunID, detail.LastEventSequence-3, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 2 ||
		page[0].EventSequence != detail.LastEventSequence-2 ||
		page[1].EventSequence != detail.LastEventSequence-1 {
		t.Fatalf("event cursor page = %+v", page)
	}
}

func TestWorkflowRunEventCursorPagesFixedWatermarkAndReportsRecoveryGaps(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	now := time.Date(2026, 7, 4, 11, 30, 0, 0, time.UTC)
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-event-cursor",
		Name:        "event-cursor-flow",
		Title:       "Event cursor flow",
		Script:      "return true",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.repo.CreateRun(ctx, protocol.WorkflowRun{
		RunID:       "run-event-cursor",
		WorkflowID:  definition.WorkflowID,
		OwnerUserID: definition.OwnerUserID,
		Status:      protocol.WorkflowRunStatusRunning,
		CreatedAt:   now,
		UpdatedAt:   now,
	}, protocol.WorkflowEvent{
		EventID:   "event-cursor-1",
		EventType: "run_created",
		CreatedAt: now,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for sequence := 2; sequence <= 5; sequence++ {
		_, err = service.repo.UpdateRunStatus(
			ctx,
			run.OwnerUserID,
			run.RunID,
			protocol.WorkflowRunStatusRunning,
			"",
			"",
			nil,
			nil,
			protocol.WorkflowEvent{
				EventID:   fmt.Sprintf("event-cursor-%d", sequence),
				EventType: "audit_observed",
				CreatedAt: now.Add(time.Duration(sequence) * time.Second),
			},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err = service.repo.CreateArtifacts(ctx, []protocol.WorkflowArtifact{{
		ArtifactID: "event-cursor-artifact",
		RunID:      run.RunID,
		Kind:       "json",
		Title:      "Eventless revision",
		Content:    `{}`,
		CreatedAt:  now.Add(time.Minute),
	}}); err != nil {
		t.Fatal(err)
	}

	first, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if first.RunRevision != 6 ||
		first.LastEventSequence != 5 ||
		first.FirstAvailableSequence != 1 ||
		first.NextAfterSequence != 2 ||
		!first.HasMore ||
		first.CaughtUp ||
		first.CursorState != protocol.WorkflowEventCursorStateOK ||
		len(first.Events) != 2 ||
		first.Events[0].EventSequence != 1 ||
		first.Events[1].EventSequence != 2 {
		t.Fatalf("first event page = %+v", first)
	}
	second, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, first.NextAfterSequence, 2)
	if err != nil {
		t.Fatal(err)
	}
	if second.NextAfterSequence != 4 || !second.HasMore || len(second.Events) != 2 {
		t.Fatalf("second event page = %+v", second)
	}
	last, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, second.NextAfterSequence, 2)
	if err != nil {
		t.Fatal(err)
	}
	if last.NextAfterSequence != 5 || last.HasMore || !last.CaughtUp || len(last.Events) != 1 {
		t.Fatalf("last event page = %+v", last)
	}
	caughtUp, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, last.NextAfterSequence, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !caughtUp.CaughtUp || caughtUp.NextAfterSequence != 5 || len(caughtUp.Events) != 0 {
		t.Fatalf("caught-up event page = %+v", caughtUp)
	}

	ahead, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, 6, 2)
	if err != nil {
		t.Fatal(err)
	}
	if ahead.CursorState != protocol.WorkflowEventCursorStateAhead ||
		ahead.Gap == nil ||
		ahead.Gap.ExpectedSequence != 6 ||
		ahead.Gap.AvailableSequence != 5 ||
		!ahead.Gap.RequiresSnapshotRefresh ||
		ahead.NextAfterSequence != 6 ||
		len(ahead.Events) != 0 {
		t.Fatalf("ahead event cursor = %+v", ahead)
	}
	if _, err = service.ListRunEvents(ctx, "owner-other", run.RunID, 0, 2); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("wrong-owner event cursor error = %v", err)
	}
	for _, invalid := range []struct {
		after int64
		limit int
	}{
		{after: -1, limit: 2},
		{after: 0, limit: -1},
		{after: 0, limit: 501},
	} {
		if _, err = service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, invalid.after, invalid.limit); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("invalid cursor %+v error = %v", invalid, err)
		}
	}

	if _, err = db.Exec(`DELETE FROM workflow_events WHERE run_id = ? AND event_sequence = ?`, run.RunID, 1); err != nil {
		t.Fatal(err)
	}
	truncated, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if truncated.CursorState != protocol.WorkflowEventCursorStateHistoryGap ||
		truncated.Gap == nil ||
		truncated.Gap.ExpectedSequence != 1 ||
		truncated.Gap.AvailableSequence != 2 ||
		truncated.NextAfterSequence != 0 ||
		len(truncated.Events) != 0 {
		t.Fatalf("truncated event cursor = %+v", truncated)
	}
	if _, err = db.Exec(`DELETE FROM workflow_events WHERE run_id = ? AND event_sequence = ?`, run.RunID, 3); err != nil {
		t.Fatal(err)
	}
	gapped, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if gapped.CursorState != protocol.WorkflowEventCursorStateHistoryGap ||
		gapped.Gap == nil ||
		gapped.Gap.ExpectedSequence != 3 ||
		gapped.Gap.AvailableSequence != 4 ||
		gapped.NextAfterSequence != 2 ||
		len(gapped.Events) != 0 {
		t.Fatalf("gapped event cursor = %+v", gapped)
	}
	missingAnchor, err := service.ListRunEvents(ctx, run.OwnerUserID, run.RunID, 3, 2)
	if err != nil {
		t.Fatal(err)
	}
	if missingAnchor.CursorState != protocol.WorkflowEventCursorStateHistoryGap ||
		missingAnchor.Gap == nil ||
		missingAnchor.Gap.ExpectedSequence != 3 ||
		missingAnchor.Gap.AvailableSequence != 4 ||
		missingAnchor.NextAfterSequence != 3 ||
		len(missingAnchor.Events) != 0 {
		t.Fatalf("missing-anchor event cursor = %+v", missingAnchor)
	}
}

func TestWorkflowRunExecutionSnapshotPreservesEmptyStateAndNullResult(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-null-result", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	service.scriptExecutor = func(context.Context, protocol.WorkflowDefinition, protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{State: map[string]any{}, StateCaptured: true, Value: nil}, nil
	}
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-null-result",
		Scope:       "room",
		RoomID:      "room-null-result",
		Name:        "null-result-flow",
		Title:       "Null result flow",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-null-result",
		RoomID:         "room-null-result",
		ConversationID: "conversation-null-result",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded ||
		run.Execution == nil ||
		!run.Execution.Script.StateCaptured ||
		run.Execution.Script.State == nil ||
		len(run.Execution.Script.State) != 0 ||
		run.State == nil ||
		len(run.State) != 0 ||
		run.Execution.FinalResult == nil ||
		run.Execution.FinalResult.Value != nil {
		t.Fatalf("empty state/null result snapshot = %+v", run)
	}
	completed, ok := workflowRunEventByType(run.Events, "script_completed")
	if !ok {
		t.Fatalf("missing completed event: %+v", run.Events)
	}
	state, stateCaptured := workflowMap(completed.Payload["state"])
	if !stateCaptured || state == nil || len(state) != 0 {
		t.Fatalf("completed empty state payload = %#v", completed.Payload["state"])
	}
}

func TestWorkflowLegacyExecutionProjectionUsesFullCompatibilityHistory(t *testing.T) {
	now := time.Date(2026, 7, 4, 13, 0, 0, 0, time.UTC)
	run := workflowRunWithRecovery(protocol.WorkflowRun{
		RunID:     "run-legacy-projection",
		Status:    protocol.WorkflowRunStatusFailed,
		UpdatedAt: now.Add(3 * time.Minute),
		Events: []protocol.WorkflowEvent{
			{EventID: "audit-tail", RunID: "run-legacy-projection", EventSequence: 130, EventType: "audit_observed", CreatedAt: now.Add(3 * time.Minute)},
		},
		ExecutionEvents: []protocol.WorkflowEvent{
			{EventID: "created", RunID: "run-legacy-projection", EventSequence: 1, EventType: "run_created", CreatedAt: now},
			{
				EventID:       "yielded",
				RunID:         "run-legacy-projection",
				EventSequence: 2,
				EventType:     "script_yielded",
				Payload: map[string]any{
					"state":  map[string]any{"cursor": "legacy-checkpoint"},
					"phases": []string{"Legacy phase"},
				},
				CreatedAt: now.Add(time.Minute),
			},
			{
				EventID:       "failed",
				RunID:         "run-legacy-projection",
				EventSequence: 3,
				EventType:     "script_failed",
				Payload:       map[string]any{"error": "legacy crash", "state": map[string]any{"cursor": "failure evidence"}},
				CreatedAt:     now.Add(2 * time.Minute),
			},
		},
	})
	if workflowString(run.State["cursor"]) != "legacy-checkpoint" ||
		run.LatestPhase != "Legacy phase" ||
		run.Recovery == nil ||
		run.Recovery.State != "failed_script" ||
		!run.Recovery.CanRetry {
		t.Fatalf("legacy full-history projection = %+v", run)
	}
}

func TestResumeAllActiveRunsDrainsEveryStableCursorPage(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-recovery-drain", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	service.scriptExecutor = func(context.Context, protocol.WorkflowDefinition, protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{Pending: true}, nil
	}
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-recovery-drain",
		Scope:       "room",
		RoomID:      "room-recovery-drain",
		Name:        "recovery-drain-flow",
		Title:       "Recovery drain flow",
	})
	if err != nil {
		t.Fatal(err)
	}
	baseTime := time.Now().UTC().Add(-time.Hour)
	for index := 0; index < 5; index++ {
		runTime := baseTime.Add(time.Duration(index) * time.Second)
		runID := fmt.Sprintf("run-recovery-drain-%02d", index)
		_, err = service.repo.CreateRun(ctx, protocol.WorkflowRun{
			RunID:          runID,
			WorkflowID:     definition.WorkflowID,
			OwnerUserID:    definition.OwnerUserID,
			RoomID:         "room-recovery-drain",
			ConversationID: "conversation-recovery-drain",
			SessionKey:     "room:group:conversation-recovery-drain",
			Status:         protocol.WorkflowRunStatusQueued,
			Execution:      newWorkflowRunExecutionSnapshot(runTime),
			CreatedAt:      runTime,
			UpdatedAt:      runTime,
		}, protocol.WorkflowEvent{
			EventID:   fmt.Sprintf("event-recovery-drain-%02d", index),
			RunID:     runID,
			EventType: "run_created",
			CreatedAt: runTime,
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	resumed, err := service.ResumeAllActiveRuns(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 5 {
		t.Fatalf("resumed runs = %d, want 5", resumed)
	}
	for index := 0; index < 5; index++ {
		run, getErr := service.GetRun(ctx, definition.OwnerUserID, fmt.Sprintf("run-recovery-drain-%02d", index))
		if getErr != nil {
			t.Fatal(getErr)
		}
		if workflowRunEventCount(run.Events, "script_yielded") != 1 ||
			run.Execution == nil ||
			run.Execution.Script.Status != protocol.WorkflowRunScriptStatusYielded {
			t.Fatalf("recovered run %d = %+v", index, run)
		}
	}
}

func TestCreateRunDispatchesToRoomHost(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 15, 0, 0, 0, time.UTC)
	}
	ids := []string{"wf-test", "node-test", "wfr-test", "wfe-created", "wfnr-test", "wfe-dispatch-claimed", "wfe-dispatch-accepted", "wfe-dispatched"}
	service.idFactory = func(string) string {
		if len(ids) == 0 {
			t.Fatal("unexpected id request")
		}
		value := ids[0]
		ids = ids[1:]
		return value
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-1",
				HostAgentID: "agent-host",
			},
			Members: []protocol.MemberRecord{
				{
					MemberType:    protocol.MemberTypeAgent,
					MemberAgentID: "agent-host",
				},
				{
					MemberType:    protocol.MemberTypeAgent,
					MemberAgentID: "agent-worker",
				},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Prompt: "audit\n" + workflowString(run.Input["prompt"]),
				Label:  "audit",
				Metadata: map[string]string{
					"node_key":    "audit",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "room-audit",
		Title:       "Room audit",
		Script:      "return await agent('audit');",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{
				NodeKey:      "audit",
				Title:        "Audit",
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
		GoalTaskID:     "goal-task-1",
		Input:          map[string]any{"prompt": "check release notes", "trigger": "slash_command"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusRunning {
		t.Fatalf("run status = %s, want running", run.Status)
	}
	if run.SessionKey != protocol.BuildRoomSharedSessionKey("conversation-1") {
		t.Fatalf("session key = %q", run.SessionKey)
	}
	if run.GoalID != "goal-1" || run.GoalTaskID != "goal-task-1" {
		t.Fatalf("run goal binding = %q / %q", run.GoalID, run.GoalTaskID)
	}
	if len(run.Events) != 4 ||
		run.Events[1].EventType != "node_dispatch_claimed" ||
		run.Events[2].EventType != "node_dispatch_accepted" ||
		run.Events[3].EventType != "node_dispatch_started" {
		t.Fatalf("run events = %+v", run.Events)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].NodeRunID != "wfnr-test" ||
		run.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning {
		t.Fatalf("node runs = %+v", run.NodeRuns)
	}
	if run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		run.NodeRuns[0].Dispatch.DispatchID == "" {
		t.Fatalf("initial durable dispatch = %+v", run.NodeRuns[0].Dispatch)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	request := room.requests[0]
	if request.ClientRequestID != run.NodeRuns[0].Dispatch.IdempotencyKey ||
		request.RoundID != run.NodeRuns[0].Dispatch.RoundID ||
		request.UserMessageID != run.NodeRuns[0].Dispatch.UserMessageID {
		t.Fatalf("room request identity = client:%q round:%q message:%q dispatch:%+v",
			request.ClientRequestID,
			request.RoundID,
			request.UserMessageID,
			run.NodeRuns[0].Dispatch,
		)
	}
	if len(request.TargetAgentIDs) != 1 || request.TargetAgentIDs[0] != "agent-host" {
		t.Fatalf("target agent ids = %+v", request.TargetAgentIDs)
	}
	if request.InputOptions.Purpose != "workflow_node" ||
		request.InputOptions.Metadata["node_run_id"] != "wfnr-test" ||
		request.InputOptions.Metadata["goal_id"] != "goal-1" ||
		request.InputOptions.Metadata["goal_task_id"] != "goal-task-1" ||
		!request.InputOptions.Synthetic {
		t.Fatalf("input options = %+v", request.InputOptions)
	}
	if !strings.Contains(request.Content, "Run ID: wfr-test") ||
		!strings.Contains(request.Content, "Goal ID: goal-1") ||
		!strings.Contains(request.Content, `"goal_id": "goal-1"`) ||
		!strings.Contains(request.Content, "check release notes") ||
		!strings.Contains(request.Content, "Workflow node prompt") ||
		!strings.Contains(request.Content, `"node_run_id": "wfnr-test"`) {
		t.Fatalf("content = %q", request.Content)
	}
	if request.EventObserver == nil {
		t.Fatal("workflow room request should install event observer")
	}

	taskStartedEvent := protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"message_id": "system_task_started_workflow-round-test_task-1",
			"metadata": map[string]any{
				"subtype":         "task_started",
				"task_id":         "task-1",
				"agent_id":        "agent-worker",
				"agent_type":      "general-purpose",
				"description":     "Audit release notes",
				"goal_id":         "goal-1",
				"goal_task_id":    "goal-task-1",
				"transcript_path": "/tmp/task-1.json",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 15, 1, 0, 0, time.UTC).UnixMilli(),
	}
	request.EventObserver(ctx, taskStartedEvent)
	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(updatedRun.NodeRuns) != 1 ||
		updatedRun.NodeRuns[0].TaskID != "task-1" ||
		updatedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning ||
		updatedRun.NodeRuns[0].Output["description"] != "Audit release notes" ||
		updatedRun.NodeRuns[0].Output["goal_id"] != "goal-1" {
		t.Fatalf("node run after task_started = %+v", updatedRun.NodeRuns)
	}
	startedRevision := updatedRun.Revision
	startedEventSequence := updatedRun.LastEventSequence
	startedEventCount := len(updatedRun.Events)
	startedNotificationCount := notifier.actionCounts()["node_task_running"]
	request.EventObserver(ctx, taskStartedEvent)
	afterDuplicateStart, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterDuplicateStart.Revision != startedRevision ||
		afterDuplicateStart.LastEventSequence != startedEventSequence ||
		len(afterDuplicateStart.Events) != startedEventCount ||
		notifier.actionCounts()["node_task_running"] != startedNotificationCount {
		t.Fatalf("duplicate task_started changed durable state: %+v", afterDuplicateStart)
	}

	request.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"message_id": "system_task_updated_workflow-round-test_task-1_completed",
			"content":    "任务已完成",
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-1",
				"status":  "completed",
				"patch":   map[string]any{"summary": "release notes checked"},
			},
		},
		Timestamp: time.Date(2026, 7, 3, 15, 2, 0, 0, time.UTC).UnixMilli(),
	})
	updatedRun, err = service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if updatedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded || updatedRun.NodeRuns[0].FinishedAt == nil {
		t.Fatalf("node run after task_updated = %+v", updatedRun.NodeRuns[0])
	}
	if updatedRun.NodeRuns[0].Dispatch == nil ||
		updatedRun.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		updatedRun.NodeRuns[0].Dispatch.ExternalID != "task-1" {
		t.Fatalf("settled durable dispatch = %+v", updatedRun.NodeRuns[0].Dispatch)
	}
	if len(updatedRun.Events) != 7 ||
		updatedRun.Events[5].EventType != "node_task_succeeded" ||
		updatedRun.Events[6].EventType != "node_dispatch_settled" {
		t.Fatalf("workflow events = %+v", updatedRun.Events)
	}
}

func TestWorkflowRoomTaskEventSchemaValidationFailsInvalidStructuredOutput(t *testing.T) {
	schema := map[string]any{
		"type":     "object",
		"required": []any{"findings"},
		"properties": map[string]any{
			"findings": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":     "object",
					"required": []any{"title", "severity"},
					"properties": map[string]any{
						"title":    map[string]any{"type": "string"},
						"severity": map[string]any{"enum": []any{"High", "Low"}},
					},
				},
			},
		},
	}
	run := protocol.WorkflowRun{
		RunID: "run-schema",
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-schema",
				NodeKey:   "find",
				Status:    protocol.WorkflowNodeRunStatusRunning,
				Input:     map[string]any{"schema": schema},
			},
		},
	}
	event := workflowRoomTaskEvent{
		TaskID:    "task-schema",
		NodeRunID: "node-schema",
		Status:    protocol.WorkflowNodeRunStatusSucceeded,
		StatusRaw: "completed",
		Output: map[string]any{
			"content": `{"findings":[{"title":12,"severity":"Medium"}]}`,
		},
	}

	validated := workflowRoomTaskEventWithSchemaValidation(run, event, "")
	if validated.Status != protocol.WorkflowNodeRunStatusFailed ||
		validated.StatusRaw != "schema_invalid" ||
		!strings.Contains(validated.Error, "output.findings[0].title string") ||
		!strings.Contains(validated.Error, "output.findings[0].severity enum") {
		t.Fatalf("validated event = %+v", validated)
	}
	validation, _ := workflowMap(validated.Output["schema_validation"])
	issues, _ := validation["issues"].([]string)
	if workflowString(validation["status"]) != "failed" ||
		!workflowStringSliceContains(issues, "output.findings[0].title string") ||
		!workflowStringSliceContains(issues, "output.findings[0].severity enum") {
		t.Fatalf("schema validation output = %+v", validated.Output)
	}
}

func TestWorkflowRoomTaskEventSchemaValidationAcceptsFencedStructuredOutput(t *testing.T) {
	schema := map[string]any{
		"type":     "object",
		"required": []any{"findings"},
		"properties": map[string]any{
			"findings": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":     "object",
					"required": []any{"title", "severity"},
					"properties": map[string]any{
						"title":    map[string]any{"type": "string"},
						"severity": map[string]any{"enum": []any{"High", "Low"}},
					},
				},
			},
		},
	}
	run := protocol.WorkflowRun{
		RunID: "run-schema",
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-schema",
				NodeKey:   "find",
				Status:    protocol.WorkflowNodeRunStatusRunning,
				Input:     map[string]any{"schema": schema},
			},
		},
	}
	event := workflowRoomTaskEvent{
		TaskID:    "task-schema",
		NodeRunID: "node-schema",
		Status:    protocol.WorkflowNodeRunStatusSucceeded,
		StatusRaw: "completed",
		Output: map[string]any{
			"content": "```json\n{\"findings\":[{\"title\":\"SQL injection\",\"severity\":\"High\"}]}\n```",
		},
	}

	validated := workflowRoomTaskEventWithSchemaValidation(run, event, "")
	if validated.Status != protocol.WorkflowNodeRunStatusSucceeded ||
		validated.Error != "" ||
		validated.Output["schema_validation"] != nil {
		t.Fatalf("validated event = %+v", validated)
	}
}

func TestWorkflowRoomTaskObserverPersistsSchemaInvalidOutputAsFailedNode(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 9, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-schema-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	schema := map[string]any{
		"type":     "object",
		"required": []any{"findings"},
		"properties": map[string]any{
			"findings": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":     "object",
					"required": []any{"title"},
					"properties": map[string]any{
						"title": map[string]any{"type": "string"},
					},
				},
			},
		},
	}
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		if len(run.NodeRuns) > 0 && workflowNodeRunStatusTerminal(run.NodeRuns[0].Status) {
			return workflowScriptResult{Value: map[string]any{"status": "failed"}}, nil
		}
		return workflowScriptResult{
			AgentCalls: []workflowScriptAgentCall{
				{
					Key:    "v2:find",
					Prompt: "find security issues",
					Label:  "find",
					Schema: schema,
					Metadata: map[string]string{
						"node_key":    "find",
						"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "find"),
					},
				},
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "schema-flow",
		Title:       "Schema flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "find", Title: "Find", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || room.requests[0].EventObserver == nil {
		t.Fatalf("room requests = %+v", room.requests)
	}
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"content": `{"findings":[{}]}`,
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-schema-invalid",
				"status":  "completed",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 9, 1, 0, 0, time.UTC).UnixMilli(),
	})

	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(updatedRun.NodeRuns) != 1 ||
		updatedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		!strings.Contains(updatedRun.NodeRuns[0].Error, "output.findings[0].title required") {
		t.Fatalf("node run after schema invalid completion = %+v", updatedRun.NodeRuns)
	}
	validation, _ := workflowMap(updatedRun.NodeRuns[0].Output["schema_validation"])
	issues, _ := validation["issues"].([]any)
	if workflowString(validation["status"]) != "failed" ||
		len(issues) != 1 ||
		workflowString(issues[0]) != "output.findings[0].title required" {
		t.Fatalf("schema validation output = %+v", updatedRun.NodeRuns[0].Output)
	}
	if updatedRun.Recovery == nil ||
		!updatedRun.Recovery.CanRetry ||
		len(updatedRun.Recovery.RetryableNodeRunIDs) != 1 ||
		updatedRun.Recovery.RetryableNodeRunIDs[0] != updatedRun.NodeRuns[0].NodeRunID {
		t.Fatalf("recovery = %+v", updatedRun.Recovery)
	}
}

func TestWorkflowAgentTypeTargetsRoomMemberAndRetryPreservesTarget(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-target-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-worker"},
			},
			MemberAgents: []protocol.Agent{
				{AgentID: "agent-host", Name: "host"},
				{AgentID: "agent-worker", Name: "Legacy Analyst", VibeTags: []string{"legacy-analyst"}},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Key:       "v2:legacy-audit",
				Prompt:    "audit legacy system",
				Label:     "audit",
				Phase:     "Discovery",
				AgentType: "code-modernization:legacy-analyst",
				Metadata: map[string]string{
					"node_key":    "audit",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "target-flow",
		Title:       "Target flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "audit", Title: "Audit", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	firstRequest := room.requests[0]
	if len(firstRequest.TargetAgentIDs) != 1 || firstRequest.TargetAgentIDs[0] != "agent-worker" {
		t.Fatalf("first target agent ids = %+v", firstRequest.TargetAgentIDs)
	}
	if firstRequest.InputOptions.Metadata["workflow_agent_type"] != "code-modernization:legacy-analyst" ||
		firstRequest.InputOptions.Metadata["workflow_phase"] != "Discovery" ||
		firstRequest.InputOptions.Metadata["target_agent_ids"] != "agent-worker" {
		t.Fatalf("first metadata = %+v", firstRequest.InputOptions.Metadata)
	}
	dispatchEvent, ok := workflowRunEventByType(run.Events, "node_dispatch_started")
	if !ok ||
		dispatchEvent.Payload["agent_type"] != "code-modernization:legacy-analyst" ||
		dispatchEvent.Payload["phase"] != "Discovery" ||
		!workflowPayloadStringListEqual(dispatchEvent.Payload["target_agent_ids"], []string{"agent-worker"}) {
		t.Fatalf("dispatch event = %+v", dispatchEvent)
	}
	firstRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-target-original",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 10, 1, 0, 0, time.UTC).UnixMilli(),
	})
	firstRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-target-original",
				"status":  "failed",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 10, 2, 0, 0, time.UTC).UnixMilli(),
	})
	failedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if failedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		workflowString(failedRun.NodeRuns[0].Input["agent_type"]) != "code-modernization:legacy-analyst" {
		t.Fatalf("failed node run = %+v", failedRun.NodeRuns[0])
	}

	retriedRun, err := service.RetryNodeRun(ctx, run.RunID, failedRun.NodeRuns[0].NodeRunID, protocol.RetryWorkflowNodeRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "retry same target",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after retry = %d, want 2", len(room.requests))
	}
	retryRequest := room.requests[1]
	if len(retryRequest.TargetAgentIDs) != 1 || retryRequest.TargetAgentIDs[0] != "agent-worker" {
		t.Fatalf("retry target agent ids = %+v", retryRequest.TargetAgentIDs)
	}
	if retryRequest.InputOptions.Metadata["workflow_agent_type"] != "code-modernization:legacy-analyst" ||
		retryRequest.InputOptions.Metadata["workflow_phase"] != "Discovery" ||
		retryRequest.InputOptions.Metadata["target_agent_ids"] != "agent-worker" {
		t.Fatalf("retry metadata = %+v", retryRequest.InputOptions.Metadata)
	}
	retryEvent, ok := workflowRunEventByType(retriedRun.Events, "node_retry_dispatched")
	if !ok ||
		retryEvent.Payload["agent_type"] != "code-modernization:legacy-analyst" ||
		retryEvent.Payload["phase"] != "Discovery" ||
		!workflowPayloadStringListEqual(retryEvent.Payload["target_agent_ids"], []string{"agent-worker"}) {
		t.Fatalf("retry event = %+v", retryEvent)
	}
}

func TestWorkflowScriptAgentTargetOptionsDispatchRoomMembers(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.scriptExecutor = executeWorkflowScriptWithNode
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 10, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-script-target-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-worker"},
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-reviewer"},
			},
			MemberAgents: []protocol.Agent{
				{AgentID: "agent-host", Name: "host"},
				{AgentID: "agent-worker", Name: "Legacy Analyst"},
				{AgentID: "agent-reviewer", Name: "Evidence Reviewer"},
			},
		},
	}
	service.SetRoomRunner(room)

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "script-target-flow",
		Title:       "Script target flow",
		Script: `return await agent("audit legacy subsystem", {
  label: "audit",
  phase: "Discovery",
  targetAgentIds: ["agent-worker", "agent-reviewer"],
  taskType: "workflow_node",
  name: "Legacy audit",
  description: "Audit the legacy subsystem",
  model: "sonnet",
  teamName: "modernization",
  outputFile: "audit.md",
})`,
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "audit", Title: "Audit", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	request := room.requests[0]
	if len(request.TargetAgentIDs) != 2 ||
		request.TargetAgentIDs[0] != "agent-worker" ||
		request.TargetAgentIDs[1] != "agent-reviewer" {
		t.Fatalf("target agent ids = %+v", request.TargetAgentIDs)
	}
	metadata := request.InputOptions.Metadata
	expectedMetadata := map[string]string{
		"workflow_call_label": "audit",
		"workflow_phase":      "Discovery",
		"target_agent_ids":    "agent-worker,agent-reviewer",
		"task_type":           "workflow_node",
		"name":                "Legacy audit",
		"description":         "Audit the legacy subsystem",
		"model":               "sonnet",
		"team_name":           "modernization",
		"output_file":         "audit.md",
	}
	for key, want := range expectedMetadata {
		if metadata[key] != want {
			t.Fatalf("metadata[%s] = %q, want %q; metadata=%+v", key, metadata[key], want, metadata)
		}
	}
	if !strings.Contains(request.Content, `"target_agent_ids": "agent-worker,agent-reviewer"`) ||
		!strings.Contains(request.Content, `"task_type": "workflow_node"`) {
		t.Fatalf("content = %q", request.Content)
	}
	nodeMetadata, ok := workflowMap(run.NodeRuns[0].Input["metadata"])
	targets, _ := nodeMetadata["target_agent_ids"].([]any)
	if !ok ||
		len(targets) != 2 ||
		workflowString(targets[0]) != "agent-worker" ||
		workflowString(targets[1]) != "agent-reviewer" ||
		workflowString(nodeMetadata["task_type"]) != "workflow_node" {
		t.Fatalf("node metadata = %+v", run.NodeRuns[0].Input)
	}
}

func TestWorkflowScriptStatePersistsInYieldEvents(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.scriptExecutor = executeWorkflowScriptWithNode
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 20, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "state-yield-flow",
		Title:       "State yield flow",
		Script: `state("objective", input.prompt);
state("cursor", { phase: "Discovery", step: 1 });
return await agent("inspect " + state("objective"), {
  key: "inspect",
  label: "inspect",
  metadata: { node_key: "inspect" },
});`,
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "inspect", Title: "Inspect", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Input: map[string]any{
			"prompt": "stateful recovery",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	event, ok := workflowRunEventByType(run.Events, "script_yielded")
	if !ok {
		t.Fatalf("script_yielded event missing: %+v", run.Events)
	}
	state, ok := workflowMap(event.Payload["state"])
	cursor, _ := workflowMap(state["cursor"])
	if !ok ||
		workflowString(state["objective"]) != "stateful recovery" ||
		workflowString(cursor["phase"]) != "Discovery" ||
		workflowScriptBudgetInt(cursor["step"]) != 1 {
		t.Fatalf("yielded state = %+v", event.Payload["state"])
	}
}

func TestWorkflowAgentTypeMissingRoomMemberFailsNodeDispatch(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 30, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-missing-target-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
			MemberAgents: []protocol.Agent{
				{AgentID: "agent-host", Name: "host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Key:       "v2:missing-agent",
				Prompt:    "audit legacy system",
				Label:     "audit",
				AgentType: "code-modernization:legacy-analyst",
				Metadata: map[string]string{
					"node_key":    "audit",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "missing-target-flow",
		Title:       "Missing target flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "audit", Title: "Audit", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err == nil || !strings.Contains(err.Error(), "workflow agent type has no matching room member") {
		t.Fatalf("CreateRun error = %v", err)
	}
	if run == nil {
		t.Fatal("CreateRun returned nil run")
	}
	if len(room.requests) != 0 {
		t.Fatalf("room requests = %d, want 0", len(room.requests))
	}
	storedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if storedRun.Status != protocol.WorkflowRunStatusFailed ||
		len(storedRun.NodeRuns) != 1 ||
		storedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		storedRun.Execution == nil ||
		storedRun.Execution.Terminal == nil ||
		storedRun.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindNode {
		t.Fatalf("stored run = %+v", storedRun)
	}
	if workflowNodeRunCallKey(storedRun.NodeRuns[0]) != "v2:missing-agent" ||
		workflowString(storedRun.NodeRuns[0].Input["agent_type"]) != "code-modernization:legacy-analyst" ||
		!strings.Contains(storedRun.NodeRuns[0].Error, "legacy-analyst") {
		t.Fatalf("failed node run = %+v", storedRun.NodeRuns[0])
	}
	if len(storedRun.Events) == 0 || storedRun.Events[len(storedRun.Events)-1].EventType != "node_dispatch_failed" {
		t.Fatalf("events = %+v", storedRun.Events)
	}
	terminalEvent := storedRun.Events[len(storedRun.Events)-1]
	if storedRun.Revision != terminalEvent.RunRevision ||
		storedRun.Execution.Terminal.EventID != terminalEvent.EventID {
		t.Fatalf("node terminal snapshot was not committed with its event: run=%+v event=%+v", storedRun.Execution, terminalEvent)
	}
}

func TestWorkflowAgentTypeMissingOnRetryFailsRetryNodeDispatch(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-retry-target-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-worker"},
			},
			MemberAgents: []protocol.Agent{
				{AgentID: "agent-host", Name: "host"},
				{AgentID: "agent-worker", Name: "Legacy Analyst", VibeTags: []string{"legacy-analyst"}},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Key:       "v2:legacy-retry",
				Prompt:    "audit legacy system",
				Label:     "audit",
				AgentType: "code-modernization:legacy-analyst",
				Metadata: map[string]string{
					"node_key":    "audit",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "retry-missing-target-flow",
		Title:       "Retry missing target flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "audit", Title: "Audit", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || room.requests[0].TargetAgentIDs[0] != "agent-worker" {
		t.Fatalf("initial room request = %+v", room.requests)
	}
	originalRequest := room.requests[0]
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-original",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 11, 1, 0, 0, time.UTC).UnixMilli(),
	})
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-original",
				"status":  "failed",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 11, 2, 0, 0, time.UTC).UnixMilli(),
	})
	failedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if failedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		workflowString(failedRun.NodeRuns[0].Input["agent_type"]) != "code-modernization:legacy-analyst" {
		t.Fatalf("failed node run = %+v", failedRun.NodeRuns[0])
	}

	room.contextValue = &protocol.ConversationContextAggregate{
		Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
		Members: []protocol.MemberRecord{
			{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
		},
		MemberAgents: []protocol.Agent{
			{AgentID: "agent-host", Name: "host"},
		},
	}
	retriedRun, err := service.RetryNodeRun(ctx, run.RunID, failedRun.NodeRuns[0].NodeRunID, protocol.RetryWorkflowNodeRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "worker removed",
	})
	if err == nil || !strings.Contains(err.Error(), "workflow agent type has no matching room member") {
		t.Fatalf("RetryNodeRun error = %v", err)
	}
	if retriedRun == nil {
		t.Fatal("RetryNodeRun returned nil run")
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after retry = %d, want 1", len(room.requests))
	}
	if len(retriedRun.NodeRuns) != 2 ||
		retriedRun.NodeRuns[1].Status != protocol.WorkflowNodeRunStatusFailed ||
		retriedRun.NodeRuns[1].Attempt != 2 ||
		workflowString(retriedRun.NodeRuns[1].Input["agent_type"]) != "code-modernization:legacy-analyst" ||
		!strings.Contains(retriedRun.NodeRuns[1].Error, "legacy-analyst") {
		t.Fatalf("retried run = %+v", retriedRun.NodeRuns)
	}
}

func TestRetryNodeRunDispatchesSingleNodeAttempt(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 16, 0, 0, 0, time.UTC)
	}
	ids := []string{
		"wf-retry",
		"node-retry",
		"wfr-retry",
		"wfe-created",
		"wfnr-original",
		"wfe-dispatch-original-claimed",
		"wfe-dispatch-original-accepted",
		"wfe-dispatched-original",
		"wfnr-retry",
		"wfe-retry-queued",
		"wfe-dispatch-retry-claimed",
		"wfe-dispatch-retry-accepted",
		"wfe-retry-dispatched",
	}
	service.idFactory = func(string) string {
		if len(ids) == 0 {
			t.Fatal("unexpected id request")
		}
		value := ids[0]
		ids = ids[1:]
		return value
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Key:        "v2:audit",
				Prompt:     "audit",
				Label:      "audit",
				Checkpoint: "node:audit",
				Phase:      "Audit",
				Schema:     map[string]any{"type": "object", "properties": map[string]any{"summary": map[string]any{"type": "string"}}},
				Metadata: map[string]string{
					"node_key":    "audit",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "retry-flow",
		Title:       "Retry flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{
				NodeKey:      "audit",
				Title:        "Audit",
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	originalRequest := room.requests[0]
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-original",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 1, 0, 0, time.UTC).UnixMilli(),
	})
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"content": "runtime interrupted",
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-original",
				"status":  "failed",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 2, 0, 0, time.UTC).UnixMilli(),
	})
	failedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if failedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed {
		t.Fatalf("node run before retry = %+v", failedRun.NodeRuns[0])
	}
	if workflowNodeRunCallKey(failedRun.NodeRuns[0]) != "v2:audit" ||
		workflowString(failedRun.NodeRuns[0].Input["checkpoint"]) != "node:audit" ||
		workflowString(failedRun.NodeRuns[0].Input["phase"]) != "Audit" {
		t.Fatalf("node run input before retry = %+v", failedRun.NodeRuns[0].Input)
	}

	retriedRun, err := service.RetryNodeRun(ctx, run.RunID, failedRun.NodeRuns[0].NodeRunID, protocol.RetryWorkflowNodeRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "retry from test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests = %d, want 2", len(room.requests))
	}
	retryRequest := room.requests[1]
	if retryRequest.InputOptions.Purpose != "workflow_node_retry" ||
		retryRequest.InputOptions.Metadata["node_run_id"] != "wfnr-retry" ||
		retryRequest.InputOptions.Metadata["workflow_call_key"] != "v2:audit" ||
		retryRequest.InputOptions.Metadata["workflow_checkpoint"] != "node:audit" ||
		retryRequest.InputOptions.Metadata["workflow_phase"] != "Audit" {
		t.Fatalf("retry input options = %+v", retryRequest.InputOptions)
	}
	if !strings.Contains(retryRequest.Content, "Retry this workflow node") ||
		!strings.Contains(retryRequest.Content, "Attempt: 2") ||
		!strings.Contains(retryRequest.Content, `"node_run_id": "wfnr-retry"`) ||
		!strings.Contains(retryRequest.Content, `"workflow_call_key": "v2:audit"`) ||
		!strings.Contains(retryRequest.Content, "Structured output schema:") ||
		!strings.Contains(retryRequest.Content, `"summary"`) ||
		!strings.Contains(retryRequest.Content, "Workflow node prompt:\naudit") {
		t.Fatalf("retry content = %q", retryRequest.Content)
	}
	if len(retriedRun.NodeRuns) != 2 || retriedRun.NodeRuns[1].NodeRunID != "wfnr-retry" ||
		retriedRun.NodeRuns[1].Status != protocol.WorkflowNodeRunStatusRunning {
		t.Fatalf("retried run node runs = %+v", retriedRun.NodeRuns)
	}

	retryRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-retry",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 3, 0, 0, time.UTC).UnixMilli(),
	})
	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(updatedRun.NodeRuns) != 2 ||
		updatedRun.NodeRuns[0].TaskID != "task-original" ||
		updatedRun.NodeRuns[1].TaskID != "task-retry" ||
		workflowNodeRunCallKey(updatedRun.NodeRuns[1]) != "v2:audit" {
		t.Fatalf("node task binding after retry = %+v", updatedRun.NodeRuns)
	}
}

func TestWorkflowRoomTaskCompletedWithFailedPatchMarksNodeFailed(t *testing.T) {
	taskEvent, ok := workflowRoomTaskEventFromRoomEvent(protocol.EventMessage{
		EventType: protocol.EventTypeMessage,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-1",
				"status":  "completed",
				"patch": map[string]any{
					"status":  "failed",
					"summary": "evidence missing",
				},
			},
		},
	}, time.Date(2026, 7, 3, 16, 20, 0, 0, time.UTC))
	if !ok {
		t.Fatal("task event was not parsed")
	}
	if taskEvent.Status != protocol.WorkflowNodeRunStatusFailed ||
		taskEvent.Error != "evidence missing" {
		t.Fatalf("task event = %+v", taskEvent)
	}
}

func TestWorkflowNodeFailureAutoRetriesFromRetryPolicy(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 16, 25, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-auto-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Key:    "v2:auto-retry",
				Prompt: "audit",
				Label:  "audit",
				Retry:  map[string]any{"maxAttempts": 3},
				Metadata: map[string]string{
					"node_key":    "audit",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "auto-retry-flow",
		Title:       "Auto retry flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "audit", Title: "Audit", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	originalRequest := room.requests[0]
	if retry, ok := workflowMap(run.NodeRuns[0].Input["retry"]); !ok || workflowRetryMaxAttempts(retry) != 3 {
		t.Fatalf("node retry policy = %+v", run.NodeRuns[0].Input)
	}
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-original",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 26, 0, 0, time.UTC).UnixMilli(),
	})
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-original",
				"status":  "failed",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 27, 0, 0, time.UTC).UnixMilli(),
	})
	if len(room.requests) != 2 {
		t.Fatalf("room requests after auto retry = %d, want 2", len(room.requests))
	}
	afterRetry, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterRetry.NodeRuns) != 2 ||
		afterRetry.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		afterRetry.NodeRuns[1].Status != protocol.WorkflowNodeRunStatusRunning ||
		afterRetry.NodeRuns[1].Attempt != 2 ||
		workflowNodeRunCallKey(afterRetry.NodeRuns[1]) != "v2:auto-retry" {
		t.Fatalf("run after auto retry = %+v", afterRetry.NodeRuns)
	}
	if retry, ok := workflowMap(afterRetry.NodeRuns[1].Input["retry"]); !ok || workflowRetryMaxAttempts(retry) != 3 {
		t.Fatalf("retry policy after auto retry = %+v", afterRetry.NodeRuns[1].Input)
	}
	if retryRequestInput, ok := workflowMap(afterRetry.NodeRuns[1].Input["retry_request"]); !ok ||
		workflowString(retryRequestInput["retry_of_node_run_id"]) != afterRetry.NodeRuns[0].NodeRunID {
		t.Fatalf("retry request after auto retry = %+v", afterRetry.NodeRuns[1].Input)
	}

	retryRequest := room.requests[1]
	retryRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-retry",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 28, 0, 0, time.UTC).UnixMilli(),
	})
	retryRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-retry",
				"status":  "failed",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 29, 0, 0, time.UTC).UnixMilli(),
	})
	if len(room.requests) != 3 {
		t.Fatalf("room requests after second auto retry = %d, want 3", len(room.requests))
	}
	afterSecondRetry, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterSecondRetry.NodeRuns) != 3 ||
		afterSecondRetry.NodeRuns[1].Status != protocol.WorkflowNodeRunStatusFailed ||
		afterSecondRetry.NodeRuns[2].Status != protocol.WorkflowNodeRunStatusRunning ||
		afterSecondRetry.NodeRuns[2].Attempt != 3 ||
		workflowNodeRunCallKey(afterSecondRetry.NodeRuns[2]) != "v2:auto-retry" {
		t.Fatalf("run after second auto retry = %+v", afterSecondRetry.NodeRuns)
	}
}

func TestWorkflowCompletedHelperResultsPreservesFailedPatchForRetryDecision(t *testing.T) {
	results := workflowCompletedHelperResults(protocol.WorkflowRun{
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-failed",
				NodeKey:   "audit",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusFailed,
				Input:     map[string]any{"call_key": "v2:audit"},
				Output: map[string]any{
					"patch": map[string]any{
						"summary": "evidence missing",
					},
				},
			},
		},
	})
	patch, ok := results["v2:audit"].(map[string]any)
	if !ok ||
		workflowString(patch["status"]) != "failed" ||
		workflowString(patch["summary"]) != "evidence missing" {
		t.Fatalf("completed helper results = %+v", results)
	}

	status, summary, errorMessage := workflowRunStatusFromScriptValue(map[string]any{
		"status":  "needs_retry",
		"summary": "Retry the failed node.",
	})
	if status != protocol.WorkflowRunStatusFailed ||
		summary != "Retry the failed node." ||
		errorMessage != "Retry the failed node." {
		t.Fatalf("workflow status = %s summary=%q error=%q", status, summary, errorMessage)
	}
	status, summary, errorMessage = workflowRunStatusFromScriptValue(map[string]any{
		"error": "No research question provided.",
	})
	if status != protocol.WorkflowRunStatusFailed ||
		summary != "" ||
		errorMessage != "No research question provided." {
		t.Fatalf("workflow implicit error status = %s summary=%q error=%q", status, summary, errorMessage)
	}
	status, _, errorMessage = workflowRunStatusFromScriptValue(map[string]any{
		"status": "succeeded",
		"error":  "A recovered non-fatal note.",
	})
	if status != protocol.WorkflowRunStatusSucceeded || errorMessage != "" {
		t.Fatalf("workflow explicit success status = %s error=%q", status, errorMessage)
	}
}

func TestWorkflowCompletedHelperResultsPreservesFailedNodeOutputEvidence(t *testing.T) {
	results := workflowCompletedHelperResults(protocol.WorkflowRun{
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-child",
				NodeKey:   "child",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusFailed,
				Input:     map[string]any{"workflow_call_key": "wf2:child"},
				Output: map[string]any{
					"child_run_id":      "run-child",
					"child_workflow_id": "wf-child",
					"summary":           "child failed summary",
					"status":            "failed",
				},
				Error: "child failed",
			},
		},
	})
	value, ok := results["wf2:child"].(map[string]any)
	if !ok ||
		workflowString(value["status"]) != "failed" ||
		workflowString(value["error"]) != "child failed" ||
		workflowString(value["summary"]) != "child failed summary" ||
		workflowString(value["child_run_id"]) != "run-child" ||
		workflowString(value["child_workflow_id"]) != "wf-child" {
		t.Fatalf("completed child failure results = %+v", results)
	}
}

func TestWorkflowCompletedHelperResultsParsesStructuredContent(t *testing.T) {
	results := workflowCompletedHelperResults(protocol.WorkflowRun{
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-content",
				NodeKey:   "discover",
				Attempt:   1,
				Status:    protocol.WorkflowNodeRunStatusSucceeded,
				Input:     map[string]any{"call_key": "v2:discover"},
				Output: map[string]any{
					"content": "```json\n{\"summary\":\"facts\",\"confidence\":\"high\"}\n```",
				},
			},
		},
	})
	value, ok := results["v2:discover"].(map[string]any)
	if !ok ||
		workflowString(value["summary"]) != "facts" ||
		workflowString(value["confidence"]) != "high" {
		t.Fatalf("completed helper results = %+v", results)
	}
}

func TestWorkflowRunResumesAfterRetriedNodeCompletionWithoutReturnedCallMetadata(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 16, 30, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		results := workflowCompletedHelperResults(run)
		audit, auditDone := results["v2:audit"]
		auditResult, _ := audit.(map[string]any)
		if !auditDone || auditResult == nil || workflowString(auditResult["summary"]) == "" {
			return workflowScriptResult{
				Pending: true,
				AgentCalls: []workflowScriptAgentCall{
					{
						Key:        "v2:audit",
						Prompt:     "audit",
						Label:      "audit",
						Checkpoint: "node:audit",
						Phase:      "Audit",
						Metadata: map[string]string{
							"node_key":    "audit",
							"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "audit"),
						},
					},
				},
			}, nil
		}
		return workflowScriptResult{
			Value: map[string]any{
				"status":  "succeeded",
				"summary": "audited " + workflowString(auditResult["summary"]),
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "retry-resume-flow",
		Title:       "Retry resume flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{
				NodeKey:      "audit",
				Title:        "Audit",
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	originalRequest := room.requests[0]
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-original",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 31, 0, 0, time.UTC).UnixMilli(),
	})
	originalRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"content": "runtime interrupted",
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-original",
				"status":  "failed",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 32, 0, 0, time.UTC).UnixMilli(),
	})
	if len(room.requests) != 1 {
		t.Fatalf("room requests after failed resume = %d, want 1", len(room.requests))
	}
	failedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if failedRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusFailed ||
		workflowNodeRunCallKey(failedRun.NodeRuns[0]) != "v2:audit" {
		t.Fatalf("failed node run = %+v", failedRun.NodeRuns[0])
	}

	if _, err := service.RetryNodeRun(ctx, run.RunID, failedRun.NodeRuns[0].NodeRunID, protocol.RetryWorkflowNodeRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "resume after retry",
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after retry = %d, want 2", len(room.requests))
	}
	retryRequest := room.requests[1]
	retryRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-retry",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 33, 0, 0, time.UTC).UnixMilli(),
	})
	retryRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-retry",
				"status":  "completed",
				"patch":   map[string]any{"summary": "fixed"},
			},
		},
		Timestamp: time.Date(2026, 7, 3, 16, 34, 0, 0, time.UTC).UnixMilli(),
	})

	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if updatedRun.Status != protocol.WorkflowRunStatusSucceeded ||
		updatedRun.Summary != "audited fixed" ||
		len(updatedRun.NodeRuns) != 2 ||
		updatedRun.NodeRuns[1].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		workflowNodeRunCallKey(updatedRun.NodeRuns[1]) != "v2:audit" {
		t.Fatalf("updated run after retry resume = %+v", updatedRun)
	}
	if workflowString(updatedRun.NodeRuns[1].Output["workflow_call_key"]) != "" {
		t.Fatalf("retry completion event unexpectedly supplied call metadata: %+v", updatedRun.NodeRuns[1].Output)
	}
	if counts := notifier.actionCounts(); counts["script_completed"] != 1 {
		t.Fatalf("workflow change notifications = %+v", notifier.events)
	}
}

func TestWorkflowRoomTaskEventIDIgnoresObserverFallbackTime(t *testing.T) {
	firstTime := time.Date(2026, 7, 4, 9, 0, 0, 0, time.UTC)
	secondTime := firstTime.Add(time.Minute)
	first := workflowRoomTaskEvent{
		Subtype:   "task_started",
		TaskID:    "task-stable-source",
		Status:    protocol.WorkflowNodeRunStatusRunning,
		EventTime: firstTime,
		Output: map[string]any{
			"message_id": "room-message-stable-source",
			"event_time": firstTime.Format(time.RFC3339Nano),
		},
	}
	second := first
	second.EventTime = secondTime
	second.Output = cloneMap(first.Output)
	second.Output["event_time"] = secondTime.Format(time.RFC3339Nano)
	firstSessionSeq := int64(10)
	secondSessionSeq := int64(11)
	firstDelivery := protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		EnvelopeID: "delivery-envelope-1",
		SessionSeq: &firstSessionSeq,
		Timestamp:  firstTime.UnixMilli(),
	}
	secondDelivery := protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		EnvelopeID: "delivery-envelope-2",
		SessionSeq: &secondSessionSeq,
		Timestamp:  secondTime.UnixMilli(),
	}
	if firstID, secondID := workflowRoomTaskEventID("run-stable-source", firstDelivery, first),
		workflowRoomTaskEventID("run-stable-source", secondDelivery, second); firstID != secondID {
		t.Fatalf("stable source IDs differ across fallback time: %q != %q", firstID, secondID)
	}
	changedSourcePayload := second
	changedSourcePayload.Output = cloneMap(second.Output)
	changedSourcePayload.Output["patch"] = map[string]any{"summary": "changed"}
	if firstID, secondID := workflowRoomTaskEventID("run-stable-source", firstDelivery, first),
		workflowRoomTaskEventID("run-stable-source", secondDelivery, changedSourcePayload); firstID == secondID {
		t.Fatalf("same source with different semantic payload shares event ID: %q", firstID)
	}

	delete(first.Output, "message_id")
	delete(second.Output, "message_id")
	if firstID, secondID := workflowRoomTaskEventID("run-stable-fallback", firstDelivery, first),
		workflowRoomTaskEventID("run-stable-fallback", secondDelivery, second); firstID != secondID {
		t.Fatalf("semantic fallback IDs differ across observer time: %q != %q", firstID, secondID)
	}

	second.Output["patch"] = map[string]any{"summary": "changed"}
	if firstID, secondID := workflowRoomTaskEventID("run-stable-fallback", firstDelivery, first),
		workflowRoomTaskEventID("run-stable-fallback", secondDelivery, second); firstID == secondID {
		t.Fatalf("different semantic task payloads share event ID: %q", firstID)
	}
}

func TestRoomTaskEventBindsWorkflowNodeByMetadata(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 17, 0, 0, 0, time.UTC)
	}
	ids := []string{
		"wf-precise",
		"node-first",
		"node-second",
		"wfr-precise",
		"wfe-created",
		"wfnr-first",
		"wfnr-second",
		"wfe-dispatch-first-claimed",
		"wfe-dispatch-first-accepted",
		"wfe-dispatch-first",
		"wfe-dispatch-second-claimed",
		"wfe-dispatch-second-accepted",
		"wfe-dispatch-second",
	}
	service.idFactory = func(string) string {
		if len(ids) == 0 {
			t.Fatal("unexpected id request")
		}
		value := ids[0]
		ids = ids[1:]
		return value
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Prompt: "first",
				Label:  "first",
				Metadata: map[string]string{
					"node_key":    "first",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "first"),
				},
			},
			{
				Prompt: "second",
				Label:  "second",
				Metadata: map[string]string{
					"node_key":    "second",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "second"),
				},
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "precise-flow",
		Title:       "Precise flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "first", Title: "First", ExecutorType: protocol.WorkflowExecutorTypeAgent},
			{NodeKey: "second", Title: "Second", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests = %d, want 2", len(room.requests))
	}
	observer := service.observeRoomWorkflowEvent(*run)
	observer(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype":  "task_started",
				"task_id":  "task-second",
				"node_key": "second",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 17, 1, 0, 0, time.UTC).UnixMilli(),
	})
	observer(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype":     "task_started",
				"task_id":     "task-first",
				"node_run_id": "wfnr-first",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 17, 2, 0, 0, time.UTC).UnixMilli(),
	})

	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	nodeRunsByKey := map[string]protocol.WorkflowNodeRun{}
	for _, nodeRun := range updatedRun.NodeRuns {
		nodeRunsByKey[nodeRun.NodeKey] = nodeRun
	}
	if nodeRunsByKey["first"].TaskID != "task-first" || nodeRunsByKey["second"].TaskID != "task-second" {
		t.Fatalf("node runs were not precisely bound: %+v", updatedRun.NodeRuns)
	}
	if nodeRunsByKey["second"].Output["node_key"] != "second" || nodeRunsByKey["first"].Output["node_run_id"] != "wfnr-first" {
		t.Fatalf("workflow metadata was not retained in node outputs: %+v", updatedRun.NodeRuns)
	}
}

func TestRoomTaskEventIgnoresUnscopedAndForeignTaskEvents(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 17, 30, 0, 0, time.UTC)
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "scoped-task-flow",
		Title:       "Scoped task flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "only", Title: "Only", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 {
		t.Fatalf("node runs = %+v", run.NodeRuns)
	}
	nodeRunID := run.NodeRuns[0].NodeRunID
	observer := service.observeRoomWorkflowEvent(*run)

	observer(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-unscoped",
			},
		},
		Timestamp: time.Date(2026, 7, 3, 17, 31, 0, 0, time.UTC).UnixMilli(),
	})
	observer(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype":     "task_started",
				"task_id":     "task-foreign",
				"workflow_id": definition.WorkflowID,
				"run_id":      "other-run",
				"node_run_id": nodeRunID,
			},
		},
		Timestamp: time.Date(2026, 7, 3, 17, 32, 0, 0, time.UTC).UnixMilli(),
	})
	observer(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype":     "task_started",
				"task_id":     "task-current",
				"workflow_id": definition.WorkflowID,
				"run_id":      run.RunID,
				"node_run_id": nodeRunID,
			},
		},
		Timestamp: time.Date(2026, 7, 3, 17, 33, 0, 0, time.UTC).UnixMilli(),
	})

	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if updatedRun.NodeRuns[0].TaskID != "task-current" {
		t.Fatalf("node run task binding = %+v", updatedRun.NodeRuns[0])
	}
	if updatedRun.NodeRuns[0].Output["run_id"] != run.RunID {
		t.Fatalf("node run output = %+v", updatedRun.NodeRuns[0].Output)
	}
}

func TestCreateRunCreatesDynamicNodeRunsForScriptFanout(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 18, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Prompt: "discover",
				Label:  "discovery",
				Metadata: map[string]string{
					"node_key":    "discovery",
					"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "discovery"),
				},
			},
			{Prompt: "research evidence", Label: "research"},
			{Prompt: "write summary", Label: "write"},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "fanout-flow",
		Title:       "Fanout flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discovery", Title: "Discovery", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 3 {
		t.Fatalf("room requests = %d, want 3", len(room.requests))
	}
	if len(run.NodeRuns) != 3 {
		t.Fatalf("node runs = %+v", run.NodeRuns)
	}
	nodeRunsByKey := map[string]protocol.WorkflowNodeRun{}
	for _, nodeRun := range run.NodeRuns {
		nodeRunsByKey[nodeRun.NodeKey] = nodeRun
		if nodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
			t.Fatalf("node run status = %+v", nodeRun)
		}
	}
	for _, nodeKey := range []string{"discovery", "research", "write"} {
		if nodeRunsByKey[nodeKey].NodeRunID == "" {
			t.Fatalf("missing node run for %s: %+v", nodeKey, run.NodeRuns)
		}
	}
	if room.requests[1].InputOptions.Metadata["node_key"] != "research" ||
		room.requests[2].InputOptions.Metadata["node_key"] != "write" {
		t.Fatalf("dynamic node metadata = %+v / %+v", room.requests[1].InputOptions.Metadata, room.requests[2].InputOptions.Metadata)
	}
}

func TestWorkflowRunResumesScriptAfterNodeResult(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 18, 30, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	seenScripts := []string{}
	service.scriptExecutor = func(_ context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		seenScripts = append(seenScripts, definition.Script)
		results := workflowCompletedHelperResults(run)
		first, firstDone := results["v2:first"]
		if !firstDone {
			return workflowScriptResult{
				Pending: true,
				AgentCalls: []workflowScriptAgentCall{
					{
						Key:    "v2:first",
						Prompt: "discover",
						Label:  "discover",
						Metadata: map[string]string{
							"node_key":    "discover",
							"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "discover"),
						},
					},
				},
			}, nil
		}
		firstResult, _ := first.(map[string]any)
		if _, secondDone := results["v2:second"]; !secondDone {
			return workflowScriptResult{
				Pending: true,
				AgentCalls: []workflowScriptAgentCall{
					{
						Key:    "v2:second",
						Prompt: "write " + workflowString(firstResult["summary"]),
						Label:  "write",
					},
				},
			}, nil
		}
		return workflowScriptResult{
			Value: map[string]any{
				"status":  "succeeded",
				"summary": "workflow done",
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "resume-flow",
		Title:       "Resume flow",
		Script:      "return 'original workflow script';",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-resume",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	firstRequest := room.requests[0]
	if firstRequest.InputOptions.Metadata["workflow_call_key"] != "v2:first" {
		t.Fatalf("first metadata = %+v", firstRequest.InputOptions.Metadata)
	}
	if _, ok := workflowMap(run.Decision[workflowRunDefinitionSnapshotKey]); !ok {
		t.Fatalf("run decision missing workflow definition snapshot: %+v", run.Decision)
	}
	changedScript := "return 'changed workflow script';"
	if _, err := service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Script:      &changedScript,
	}); err != nil {
		t.Fatal(err)
	}
	firstRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"content": "discovery done",
			"metadata": map[string]any{
				"subtype":           "task_updated",
				"task_id":           "task-discover",
				"status":            "completed",
				"workflow_call_key": "v2:first",
				"patch":             map[string]any{"summary": "facts"},
			},
		},
		Timestamp: time.Date(2026, 7, 3, 18, 31, 0, 0, time.UTC).UnixMilli(),
	})
	if len(room.requests) != 2 {
		t.Fatalf("room requests after first completion = %d, want 2", len(room.requests))
	}
	secondRequest := room.requests[1]
	if secondRequest.InputOptions.Metadata["workflow_call_key"] != "v2:second" ||
		!strings.Contains(secondRequest.Content, "write facts") {
		t.Fatalf("second request = %+v\n%s", secondRequest.InputOptions.Metadata, secondRequest.Content)
	}
	secondRequest.EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"content": "write done",
			"metadata": map[string]any{
				"subtype":           "task_updated",
				"task_id":           "task-write",
				"status":            "completed",
				"workflow_call_key": "v2:second",
				"patch":             map[string]any{"summary": "written"},
			},
		},
		Timestamp: time.Date(2026, 7, 3, 18, 32, 0, 0, time.UTC).UnixMilli(),
	})
	updatedRun, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if updatedRun.Status != protocol.WorkflowRunStatusSucceeded || updatedRun.Summary != "workflow done" {
		t.Fatalf("updated run = %+v", updatedRun)
	}
	if workflowRunEventCount(updatedRun.Events, "run_resumed") != 2 {
		t.Fatalf("room task resume events = %+v", updatedRun.Events)
	}
	roomTaskResumeEvent, ok := workflowRunEventByType(updatedRun.Events, "run_resumed")
	if !ok || roomTaskResumeEvent.Payload["source"] != "room_task_update" {
		t.Fatalf("room task resume event = %+v", roomTaskResumeEvent)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after completion = %d, want 2", len(room.requests))
	}
	for _, script := range seenScripts {
		if script != "return 'original workflow script';" {
			t.Fatalf("workflow resumed with edited script; scripts = %+v", seenScripts)
		}
	}
	actions := notifier.actionCounts()
	for _, action := range []string{
		"definition_created",
		"script_yielded",
		"node_dispatch_started",
		"node_task_succeeded",
		"script_completed",
	} {
		if actions[action] == 0 {
			t.Fatalf("missing workflow change action %q in %+v", action, notifier.events)
		}
	}
	if notifier.events[len(notifier.events)-1].Status != protocol.WorkflowRunStatusSucceeded {
		t.Fatalf("last workflow change = %+v", notifier.events[len(notifier.events)-1])
	}
	for _, event := range notifier.events {
		if event.RunID != "" && event.GoalID != "goal-resume" {
			t.Fatalf("workflow change lost goal binding = %+v", event)
		}
	}
}

func TestDefinitionForRunUsesSnapshotAfterDefinitionChanges(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "snapshot-flow",
		Title:       "Snapshot flow",
		Script:      "return 'original snapshot script';",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID: "owner-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	changedScript := "return 'changed snapshot script';"
	if _, err := service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Script:      &changedScript,
	}); err != nil {
		t.Fatal(err)
	}

	snapshot, err := service.definitionForRun(ctx, *run)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Script != "return 'original snapshot script';" {
		t.Fatalf("definition snapshot script = %q", snapshot.Script)
	}
}

func TestCreateRunFromCommandUsesVisibleWorkflowDefinition(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{
			{
				Key:    "slash:first",
				Prompt: "run " + workflowString(run.Input["args"]),
				Label:  "slash",
			},
		}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "launch-flow",
		Title:       "Launch flow",
		CommandName: "Launch-Flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "slash", Title: "Slash", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRunFromCommand(ctx, "launch-flow", protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
		Input: map[string]any{
			"trigger":      "slash_command",
			"command_name": "launch-flow",
			"args":         "ship parity",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.WorkflowID != definition.WorkflowID || len(room.requests) != 1 {
		t.Fatalf("run = %+v room requests = %d", run, len(room.requests))
	}
	if !strings.Contains(room.requests[0].Content, "run ship parity") {
		t.Fatalf("room request content = %s", room.requests[0].Content)
	}
	if len(notifier.events) == 0 ||
		notifier.events[len(notifier.events)-1].Trigger != "slash_command" ||
		notifier.events[len(notifier.events)-1].CommandName != "launch-flow" {
		t.Fatalf("workflow command change event lost command context: %+v", notifier.events)
	}
	structuredRun, err := service.CreateRunFromCommand(ctx, "launch-flow", protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
		Input: map[string]any{
			"trigger":      "slash_command",
			"command_name": "launch-flow",
			"args":         `{"system":"legacy","systems":["billing"]}`,
			"prompt":       `{"system":"legacy","systems":["billing"]}`,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	args, ok := structuredRun.Input["args"].(map[string]any)
	if !ok || args["system"] != "legacy" {
		t.Fatalf("structured command args = %+v", structuredRun.Input["args"])
	}
	systems, ok := args["systems"].([]any)
	if !ok || len(systems) != 1 || systems[0] != "billing" {
		t.Fatalf("structured command systems = %+v", args["systems"])
	}
	if structuredRun.Input["prompt"] != `{"system":"legacy","systems":["billing"]}` {
		t.Fatalf("structured command prompt = %+v", structuredRun.Input["prompt"])
	}
	if _, err := service.CreateRunFromCommand(ctx, "workflows", protocol.CreateWorkflowRunRequest{
		OwnerUserID: "owner-1",
		RoomID:      "room-1",
	}); !errors.Is(err, ErrDefinitionNotFound) {
		t.Fatalf("reserved command run error = %v", err)
	}
}

func TestResumeRunContinuesPersistedWorkflowCheckpoint(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 19, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("resume:first", "resume:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "manual-resume-flow",
		Title:       "Manual resume flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	if len(run.NodeRuns) != 1 {
		t.Fatalf("node runs = %+v", run.NodeRuns)
	}

	finishedAt := time.Date(2026, 7, 3, 19, 1, 0, 0, time.UTC)
	if _, err := service.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
		OwnerUserID: run.OwnerUserID,
		RunID:       run.RunID,
		TaskID:      "task-first",
		SessionKey:  run.SessionKey,
		Status:      protocol.WorkflowNodeRunStatusSucceeded,
		Output: map[string]any{
			"workflow_call_key": "resume:first",
			"patch":             map[string]any{"summary": "facts"},
		},
		StartedAt:          &finishedAt,
		FinishedAt:         &finishedAt,
		PreferredNodeRunID: run.NodeRuns[0].NodeRunID,
		Event: protocol.WorkflowEvent{
			EventID:   service.idFactory("wfe"),
			RunID:     run.RunID,
			NodeID:    run.NodeRuns[0].NodeID,
			EventType: "node_task_succeeded",
			Message:   "Workflow node task succeeded outside the live observer.",
			CreatedAt: finishedAt,
		},
		Guard: workflowRunTransitionGuard(*run),
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests before resume = %d, want 1", len(room.requests))
	}

	resumed, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "continue after checkpoint",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after resume = %d, want 2", len(room.requests))
	}
	secondRequest := room.requests[1]
	if secondRequest.InputOptions.Metadata["workflow_call_key"] != "resume:second" ||
		!strings.Contains(secondRequest.Content, "write facts") {
		t.Fatalf("second request = %+v\n%s", secondRequest.InputOptions.Metadata, secondRequest.Content)
	}
	if resumed == nil || len(resumed.NodeRuns) != 2 {
		t.Fatalf("resumed run = %+v", resumed)
	}
	resumeEvent, ok := workflowRunEventByType(resumed.Events, "run_resumed")
	if !ok ||
		resumeEvent.Payload["reason"] != "continue after checkpoint" ||
		resumeEvent.Payload["source"] != "manual" {
		t.Fatalf("resume event = %+v", resumeEvent)
	}

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{OwnerUserID: "owner-1"}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after idempotent resume = %d, want 2", len(room.requests))
	}
	afterIdempotentResume, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if workflowRunEventCount(afterIdempotentResume.Events, "run_resumed") != 1 {
		t.Fatalf("resume events after idempotent resume = %+v", afterIdempotentResume.Events)
	}

	batchRun, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 3 {
		t.Fatalf("room requests after batch run create = %d, want 3", len(room.requests))
	}
	if len(batchRun.NodeRuns) != 1 {
		t.Fatalf("batch node runs = %+v", batchRun.NodeRuns)
	}
	if _, err := service.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
		OwnerUserID: batchRun.OwnerUserID,
		RunID:       batchRun.RunID,
		TaskID:      "task-batch-first",
		SessionKey:  batchRun.SessionKey,
		Status:      protocol.WorkflowNodeRunStatusSucceeded,
		Output: map[string]any{
			"workflow_call_key": "resume:first",
			"patch":             map[string]any{"summary": "batch facts"},
		},
		StartedAt:          &finishedAt,
		FinishedAt:         &finishedAt,
		PreferredNodeRunID: batchRun.NodeRuns[0].NodeRunID,
		Event: protocol.WorkflowEvent{
			EventID:   service.idFactory("wfe"),
			RunID:     batchRun.RunID,
			NodeID:    batchRun.NodeRuns[0].NodeID,
			EventType: "node_task_succeeded",
			Message:   "Workflow node task succeeded outside the live observer.",
			CreatedAt: finishedAt,
		},
		Guard: workflowRunTransitionGuard(*batchRun),
	}); err != nil {
		t.Fatal(err)
	}
	activeRuns, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Limit:          30,
		Reason:         "Room workflow surface recovery scan.",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 4 {
		t.Fatalf("room requests after active resume = %d, want 4", len(room.requests))
	}
	batchRequest := room.requests[3]
	if batchRequest.InputOptions.Metadata["workflow_call_key"] != "resume:second" ||
		!strings.Contains(batchRequest.Content, "write batch facts") {
		t.Fatalf("batch resume request = %+v\n%s", batchRequest.InputOptions.Metadata, batchRequest.Content)
	}
	if !workflowRunListContainsNodeRunCount(activeRuns.Items, batchRun.RunID, 2) {
		t.Fatalf("active resumed runs = %+v", activeRuns.Items)
	}
	batchResumed, err := service.GetRun(ctx, "owner-1", batchRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	batchResumeEvent, ok := workflowRunEventByType(batchResumed.Events, "run_resumed")
	if !ok ||
		batchResumeEvent.Payload["reason"] != "Room workflow surface recovery scan." ||
		batchResumeEvent.Payload["source"] != "active_scan" {
		t.Fatalf("batch resume event = %+v", batchResumeEvent)
	}
	if _, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Limit:          30,
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 4 {
		t.Fatalf("room requests after idempotent active resume = %d, want 4", len(room.requests))
	}
	afterIdempotentActiveResume, err := service.GetRun(ctx, "owner-1", batchRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if workflowRunEventCount(afterIdempotentActiveResume.Events, "run_resumed") != 1 {
		t.Fatalf("batch resume events after idempotent active resume = %+v", afterIdempotentActiveResume.Events)
	}
}

func TestCreateRunWithResumeFromRunIDContinuesExistingRun(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-resume-from-%d", prefix, idCounter)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("resume-from:first", "resume-from:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "resume-from-flow",
		Title:       "Resume from flow",
		Script:      "return await agent('placeholder')",
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	firstNodeRun, ok := workflowNodeRunByCallKey(run.NodeRuns, "resume-from:first")
	if len(room.requests) != 1 || !ok {
		t.Fatalf("initial run = %+v requests=%d", run, len(room.requests))
	}
	finishedAt := service.nowFn().Add(time.Minute)
	if _, err := service.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
		OwnerUserID: run.OwnerUserID,
		RunID:       run.RunID,
		TaskID:      "task-resume-from-first",
		SessionKey:  run.SessionKey,
		Status:      protocol.WorkflowNodeRunStatusSucceeded,
		Output: map[string]any{
			"workflow_call_key": "resume-from:first",
			"patch":             map[string]any{"summary": "resume facts"},
		},
		StartedAt:          &finishedAt,
		FinishedAt:         &finishedAt,
		PreferredNodeRunID: firstNodeRun.NodeRunID,
		Event: protocol.WorkflowEvent{
			EventID:   service.idFactory("wfe"),
			RunID:     run.RunID,
			NodeID:    firstNodeRun.NodeID,
			EventType: "node_task_succeeded",
			Message:   "Workflow node task succeeded before resumeFromRunId.",
			CreatedAt: finishedAt,
		},
		Guard: workflowRunTransitionGuard(*run),
	}); err != nil {
		t.Fatal(err)
	}

	resumed, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:     "owner-1",
		RoomID:          "room-1",
		ConversationID:  "conversation-1",
		ResumeFromRunID: run.RunID,
	})
	if err != nil {
		t.Fatal(err)
	}
	secondNodeRun, ok := workflowNodeRunByCallKey(resumed.NodeRuns, "resume-from:second")
	if resumed == nil || resumed.RunID != run.RunID || !ok || secondNodeRun.Status != protocol.WorkflowNodeRunStatusRunning {
		t.Fatalf("resumeFromRunId run = %+v", resumed)
	}
	if len(room.requests) != 2 ||
		room.requests[1].InputOptions.Metadata["workflow_call_key"] != "resume-from:second" ||
		!strings.Contains(room.requests[1].Content, "write resume facts") {
		t.Fatalf("resumeFromRunId request = %+v\n%s", room.requests[1].InputOptions.Metadata, room.requests[1].Content)
	}
	resumeEvent, ok := workflowRunEventByType(resumed.Events, "run_resumed")
	if !ok || resumeEvent.Payload["source"] != "resume_from_run_id" {
		t.Fatalf("resumeFromRunId event = %+v", resumeEvent)
	}
	runs, err := service.ListRuns(ctx, "owner-1", workflowstore.RunFilter{
		WorkflowID:     definition.WorkflowID,
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Limit:          10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs.Items) != 1 || runs.Items[0].RunID != run.RunID {
		t.Fatalf("resumeFromRunId should not create a duplicate run: %+v", runs.Items)
	}

	other, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "other-resume-from-flow",
		Title:       "Other resume from flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.CreateRun(ctx, other.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:     "owner-1",
		RoomID:          "room-1",
		ConversationID:  "conversation-1",
		ResumeFromRunID: run.RunID,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("cross-workflow resumeFromRunId error = %v", err)
	}
}

func TestResumeRunResolvesHumanCheckpointResponse(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 19, 30, 0, 0, time.UTC)
	}
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	service.scriptExecutor = humanCheckpointResumeScript("human:approval")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "human-resume-flow",
		Title:       "Human resume flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "approval", Title: "Approval", ExecutorType: protocol.WorkflowExecutorTypeHuman},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusPaused ||
		workflowRunEventCount(run.Events, "script_waiting_for_human") != 1 {
		t.Fatalf("initial human checkpoint run = %+v", run)
	}
	if run.Execution == nil ||
		run.Execution.Script.Status != protocol.WorkflowRunScriptStatusWaitingForHuman ||
		len(run.Execution.WaitingHumanCheckpoints) != 1 ||
		run.Execution.WaitingHumanCheckpoints[0].Key != "human:approval" {
		t.Fatalf("initial human execution snapshot = %+v", run.Execution)
	}
	initialRevision := run.Revision

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:   "owner-1",
		Reason:        "wrong checkpoint",
		CheckpointKey: "human:missing",
		Response:      map[string]any{"note": "should not apply"},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid human checkpoint resume error = %v", err)
	}
	stillPaused, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stillPaused.Status != protocol.WorkflowRunStatusPaused ||
		workflowRunEventCount(stillPaused.Events, "run_resumed") != 0 ||
		stillPaused.Revision != initialRevision {
		t.Fatalf("invalid checkpoint should not mutate run = %+v", stillPaused)
	}

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:   "owner-1",
		Reason:        "malformed checkpoint response",
		CheckpointKey: "human:approval",
		Response:      map[string]any{"approved": true},
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("invalid human checkpoint response schema error = %v", err)
	}
	stillPaused, err = service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stillPaused.Status != protocol.WorkflowRunStatusPaused ||
		workflowRunEventCount(stillPaused.Events, "run_resumed") != 0 ||
		stillPaused.Revision != initialRevision {
		t.Fatalf("invalid checkpoint response should not mutate run = %+v", stillPaused)
	}

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "missing structured response",
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing human checkpoint response schema error = %v", err)
	}
	stillPaused, err = service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stillPaused.Status != protocol.WorkflowRunStatusPaused ||
		workflowRunEventCount(stillPaused.Events, "run_resumed") != 0 ||
		stillPaused.Revision != initialRevision {
		t.Fatalf("missing checkpoint response should not mutate run = %+v", stillPaused)
	}

	resumed, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:   "owner-1",
		Reason:        "approved by lead",
		CheckpointKey: "human:approval",
		Response:      map[string]any{"note": "continue"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != protocol.WorkflowRunStatusSucceeded ||
		resumed.Summary != "continue" {
		t.Fatalf("resumed human checkpoint run = %+v", resumed)
	}
	if resumed.Execution == nil ||
		resumed.Execution.Script.Status != protocol.WorkflowRunScriptStatusCompleted ||
		len(resumed.Execution.WaitingHumanCheckpoints) != 0 ||
		resumed.Execution.FinalResult == nil {
		t.Fatalf("resumed human execution snapshot = %+v", resumed.Execution)
	}
	resumeEvent, ok := workflowRunEventByType(resumed.Events, "run_resumed")
	if !ok ||
		resumeEvent.Payload["reason"] != "approved by lead" ||
		resumeEvent.Payload["source"] != "manual" ||
		resumeEvent.Payload["resolved_checkpoint_key"] != "human:approval" {
		t.Fatalf("resume event = %+v", resumeEvent)
	}
	state, _ := workflowMap(resumeEvent.Payload["state"])
	checkpoints, _ := workflowMap(state["__human_checkpoints"])
	approval, _ := workflowMap(checkpoints["human:approval"])
	response, _ := workflowMap(approval["response"])
	if workflowString(approval["status"]) != "resumed" ||
		workflowString(response["note"]) != "continue" {
		t.Fatalf("resume state = %+v", resumeEvent.Payload["state"])
	}
}

func TestRoomExecutorDispatchesRoomNode(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 19, 45, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-reviewer"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = roomDispatchScript("room:synthesis")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "room-dispatch-flow",
		Title:       "Room dispatch flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "synthesis", Title: "Synthesis", ExecutorType: protocol.WorkflowExecutorTypeRoom},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	request := room.requests[0]
	if request.InputOptions.Purpose != "workflow_room_node" ||
		request.InputOptions.Metadata["workflow_executor_type"] != "room" ||
		request.InputOptions.Metadata["workflow_room_call_key"] != "room:synthesis" ||
		len(request.TargetAgentIDs) != 0 ||
		!strings.Contains(request.Content, "Executor: room") ||
		!strings.Contains(request.Content, "Synthesize Room evidence") {
		t.Fatalf("room dispatch request metadata=%+v targets=%+v content=%s", request.InputOptions.Metadata, request.TargetAgentIDs, request.Content)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].ExecutorType != protocol.WorkflowExecutorTypeRoom ||
		run.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning ||
		workflowString(run.NodeRuns[0].Input["room_call_key"]) != "room:synthesis" {
		t.Fatalf("room node run = %+v", run.NodeRuns)
	}
	event, ok := workflowRunEventByType(run.Events, "node_room_dispatch_started")
	if !ok ||
		event.Payload["node_key"] != "synthesis" ||
		event.Payload["call_key"] != "room:synthesis" ||
		event.Payload["phase"] != "Synthesis" {
		t.Fatalf("room dispatch event = %+v", event)
	}
}

func TestResumeAllActiveRunsKeepsImmutableScanWindowWhileRunsChange(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-recovery-window", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-recovery-window",
		Scope:       "room",
		RoomID:      "room-recovery-window",
		Name:        "recovery-window-flow",
		Title:       "Recovery window flow",
	})
	if err != nil {
		t.Fatal(err)
	}
	createdAt := time.Now().UTC().Add(-time.Hour)
	createQueuedRun := func(runID string, runCreatedAt time.Time) {
		t.Helper()
		_, createErr := service.repo.CreateRun(ctx, protocol.WorkflowRun{
			RunID:          runID,
			WorkflowID:     definition.WorkflowID,
			OwnerUserID:    definition.OwnerUserID,
			RoomID:         "room-recovery-window",
			ConversationID: "conversation-recovery-window",
			SessionKey:     "room:group:conversation-recovery-window",
			Status:         protocol.WorkflowRunStatusQueued,
			Execution:      newWorkflowRunExecutionSnapshot(runCreatedAt),
			CreatedAt:      runCreatedAt,
			UpdatedAt:      runCreatedAt,
		}, protocol.WorkflowEvent{
			EventID:   runID + "-created",
			RunID:     runID,
			EventType: "run_created",
			CreatedAt: runCreatedAt,
		}, nil)
		if createErr != nil {
			t.Fatal(createErr)
		}
	}
	for index := 0; index < 4; index++ {
		createQueuedRun(fmt.Sprintf("run-recovery-window-%02d", index), createdAt)
	}

	mutated := false
	service.scriptExecutor = func(ctx context.Context, _ protocol.WorkflowDefinition, _ protocol.WorkflowRun) (workflowScriptResult, error) {
		if !mutated {
			mutated = true
			if _, updateErr := db.ExecContext(
				ctx,
				"UPDATE workflow_runs SET updated_at = ? WHERE run_id = ?",
				time.Now().UTC().Add(time.Hour),
				"run-recovery-window-02",
			); updateErr != nil {
				return workflowScriptResult{}, updateErr
			}
			cancelledAt := time.Now().UTC()
			if _, updateErr := service.repo.UpdateRunStatus(
				ctx,
				definition.OwnerUserID,
				"run-recovery-window-03",
				protocol.WorkflowRunStatusCancelled,
				"",
				"",
				nil,
				&cancelledAt,
				protocol.WorkflowEvent{
					EventID:   "run-recovery-window-03-cancelled",
					RunID:     "run-recovery-window-03",
					EventType: "run_cancelled",
					CreatedAt: cancelledAt,
				},
			); updateErr != nil {
				return workflowScriptResult{}, updateErr
			}
			createQueuedRun("run-recovery-window-new", time.Now().UTC().Add(time.Minute))
		}
		return workflowScriptResult{Pending: true}, nil
	}

	resumed, err := service.ResumeAllActiveRuns(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 3 {
		t.Fatalf("resumed runs = %d, want 3", resumed)
	}
	for _, runID := range []string{
		"run-recovery-window-00",
		"run-recovery-window-01",
		"run-recovery-window-02",
	} {
		run, getErr := service.GetRun(ctx, definition.OwnerUserID, runID)
		if getErr != nil {
			t.Fatal(getErr)
		}
		if workflowRunEventCount(run.Events, "script_yielded") != 1 {
			t.Fatalf("existing run %s was skipped: %+v", runID, run.Events)
		}
	}
	cancelled, err := service.GetRun(ctx, definition.OwnerUserID, "run-recovery-window-03")
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled ||
		workflowRunEventCount(cancelled.Events, "script_yielded") != 0 {
		t.Fatalf("terminal run changed during scan: %+v", cancelled)
	}
	newRun, err := service.GetRun(ctx, definition.OwnerUserID, "run-recovery-window-new")
	if err != nil {
		t.Fatal(err)
	}
	if newRun.Status != protocol.WorkflowRunStatusQueued ||
		workflowRunEventCount(newRun.Events, "script_yielded") != 0 {
		t.Fatalf("run created after scan boundary was included: %+v", newRun)
	}
}

func TestResumeAllActiveRunsContinuesPersistedWorkflowCheckpoint(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 20, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("startup:first", "startup:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-boot",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "startup-resume-flow",
		Title:       "Startup resume flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-boot",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	if len(run.NodeRuns) != 1 {
		t.Fatalf("node runs = %+v", run.NodeRuns)
	}

	finishedAt := time.Date(2026, 7, 3, 20, 1, 0, 0, time.UTC)
	if _, err := service.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
		OwnerUserID: run.OwnerUserID,
		RunID:       run.RunID,
		TaskID:      "task-startup-first",
		SessionKey:  run.SessionKey,
		Status:      protocol.WorkflowNodeRunStatusSucceeded,
		Output: map[string]any{
			"workflow_call_key": "startup:first",
			"patch":             map[string]any{"summary": "boot facts"},
		},
		StartedAt:          &finishedAt,
		FinishedAt:         &finishedAt,
		PreferredNodeRunID: run.NodeRuns[0].NodeRunID,
		Event: protocol.WorkflowEvent{
			EventID:   service.idFactory("wfe"),
			RunID:     run.RunID,
			NodeID:    run.NodeRuns[0].NodeID,
			EventType: "node_task_succeeded",
			Message:   "Workflow node task succeeded before startup recovery.",
			CreatedAt: finishedAt,
		},
		Guard: workflowRunTransitionGuard(*run),
	}); err != nil {
		t.Fatal(err)
	}

	resumed, err := service.ResumeAllActiveRuns(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 {
		t.Fatalf("resumed runs = %d, want 1", resumed)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after startup recovery = %d, want 2", len(room.requests))
	}
	secondRequest := room.requests[1]
	if secondRequest.InputOptions.Metadata["workflow_call_key"] != "startup:second" ||
		!strings.Contains(secondRequest.Content, "write boot facts") {
		t.Fatalf("startup resume request = %+v\n%s", secondRequest.InputOptions.Metadata, secondRequest.Content)
	}
	startupRun, err := service.GetRun(ctx, "owner-boot", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	startupResumeEvent, ok := workflowRunEventByType(startupRun.Events, "run_resumed")
	if !ok || startupResumeEvent.Payload["source"] != "startup_recovery" {
		t.Fatalf("startup resume event = %+v", startupResumeEvent)
	}

	if _, err := service.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests after idempotent startup recovery = %d, want 2", len(room.requests))
	}
	afterIdempotentStartup, err := service.GetRun(ctx, "owner-boot", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if workflowRunEventCount(afterIdempotentStartup.Events, "run_resumed") != 1 {
		t.Fatalf("startup resume events after idempotent recovery = %+v", afterIdempotentStartup.Events)
	}
}

func TestResumeActiveRunsRedispatchesRunningNodeWithoutTaskID(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 12, 30, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("missing-task:first", "missing-task:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-missing-task",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "missing-task-flow",
		Title:       "Missing task flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-missing-task",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 {
		t.Fatalf("initial run requests=%d nodeRuns=%+v", len(room.requests), run.NodeRuns)
	}
	if run.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning || run.NodeRuns[0].TaskID != "" {
		t.Fatalf("node before task_started = %+v", run.NodeRuns[0])
	}
	if run.NodeRuns[0].Dispatch == nil || run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("initial accepted dispatch = %+v", run.NodeRuns[0].Dispatch)
	}
	initialDispatchID := run.NodeRuns[0].Dispatch.DispatchID

	if _, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-missing-task",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Limit:          30,
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("accepted dispatch must not be admitted again during surface recovery: requests=%d", len(room.requests))
	}
	recoveredRun, err := service.GetRun(ctx, "owner-missing-task", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recoveredRun.NodeRuns) != 1 ||
		recoveredRun.NodeRuns[0].NodeRunID != run.NodeRuns[0].NodeRunID ||
		recoveredRun.NodeRuns[0].Dispatch == nil ||
		recoveredRun.NodeRuns[0].Dispatch.DispatchID != initialDispatchID ||
		recoveredRun.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("surface recovery changed accepted dispatch identity = %+v", recoveredRun.NodeRuns)
	}
	recoveredResumeEvent, ok := workflowRunEventByType(recoveredRun.Events, "run_resumed")
	if !ok || recoveredResumeEvent.Payload["source"] != "active_scan" {
		t.Fatalf("recovered resume event = %+v", recoveredResumeEvent)
	}
	if workflowRunEventCount(recoveredRun.Events, "node_dispatch_started") != 1 {
		t.Fatalf("surface recovery duplicated dispatch-start truth: %+v", recoveredRun.Events)
	}
	for _, event := range recoveredRun.Events {
		if event.EventType == "node_dispatch_started" && workflowString(event.Payload["redispatch_source"]) != "" {
			t.Fatalf("accepted dispatch gained a recovery redispatch event: %+v", event)
		}
	}
	if _, err := service.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after repeated missing-task recovery = %d, want 1", len(room.requests))
	}
	afterRepeatedRecovery, err := service.GetRun(ctx, "owner-missing-task", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterRepeatedRecovery.NodeRuns) != 1 ||
		afterRepeatedRecovery.NodeRuns[0].Dispatch == nil ||
		afterRepeatedRecovery.NodeRuns[0].Dispatch.DispatchID != initialDispatchID ||
		workflowRunEventCount(afterRepeatedRecovery.Events, "node_dispatch_started") != 1 {
		t.Fatalf("repeated missing-task recovery changed durable dispatch truth = %+v", afterRepeatedRecovery)
	}
}

func TestResumeAllActiveRunsPreservesAcceptedRunningNodeWithoutTaskID(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 12, 45, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("startup-missing:first", "startup-missing:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-startup-missing",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "startup-missing-task-flow",
		Title:       "Startup missing task flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-startup-missing",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 {
		t.Fatalf("initial run requests=%d nodeRuns=%+v", len(room.requests), run.NodeRuns)
	}
	if run.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning || run.NodeRuns[0].TaskID != "" {
		t.Fatalf("node before startup recovery = %+v", run.NodeRuns[0])
	}
	if run.NodeRuns[0].Dispatch == nil || run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("initial accepted dispatch = %+v", run.NodeRuns[0].Dispatch)
	}
	initialDispatchID := run.NodeRuns[0].Dispatch.DispatchID

	resumed, err := service.ResumeAllActiveRuns(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 {
		t.Fatalf("resumed runs = %d, want 1", resumed)
	}
	if len(room.requests) != 1 {
		t.Fatalf("accepted dispatch must not be admitted again during startup recovery: requests=%d", len(room.requests))
	}
	recoveredRun, err := service.GetRun(ctx, "owner-startup-missing", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recoveredRun.NodeRuns) != 1 ||
		recoveredRun.NodeRuns[0].NodeRunID != run.NodeRuns[0].NodeRunID ||
		recoveredRun.NodeRuns[0].Dispatch == nil ||
		recoveredRun.NodeRuns[0].Dispatch.DispatchID != initialDispatchID ||
		recoveredRun.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("startup recovery changed accepted dispatch identity = %+v", recoveredRun.NodeRuns)
	}
	if workflowRunEventCount(recoveredRun.Events, "run_resumed") != 0 {
		t.Fatalf("startup inspection without executable recovery must not record run_resumed: %+v", recoveredRun.Events)
	}
	if workflowRunEventCount(recoveredRun.Events, "node_dispatch_started") != 1 {
		t.Fatalf("startup recovery duplicated dispatch-start truth: %+v", recoveredRun.Events)
	}
	for _, event := range recoveredRun.Events {
		if event.EventType == "node_dispatch_started" && workflowString(event.Payload["redispatch_source"]) != "" {
			t.Fatalf("accepted dispatch gained a startup redispatch event: %+v", event)
		}
	}

	if _, err := service.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after repeated startup missing-task recovery = %d, want 1", len(room.requests))
	}
}

func TestResumeActiveRunsUsesGoalScope(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 13, 30, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("scope:first", "scope:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-scope",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "goal-scoped-resume-flow",
		Title:       "Goal scoped resume flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	createReadyRun := func(goalID string, summary string) *protocol.WorkflowRun {
		t.Helper()
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    "owner-scope",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         goalID,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		if len(run.NodeRuns) != 1 {
			t.Fatalf("initial node runs for %s = %+v", summary, run.NodeRuns)
		}
		finishedAt := service.nowFn()
		if _, updateErr := service.repo.ApplyNodeRunTaskUpdate(ctx, workflowstore.NodeRunTaskUpdate{
			OwnerUserID: run.OwnerUserID,
			RunID:       run.RunID,
			TaskID:      "task-" + summary,
			SessionKey:  run.SessionKey,
			Status:      protocol.WorkflowNodeRunStatusSucceeded,
			Output: map[string]any{
				"workflow_call_key": "scope:first",
				"patch":             map[string]any{"summary": summary},
			},
			StartedAt:          &finishedAt,
			FinishedAt:         &finishedAt,
			PreferredNodeRunID: run.NodeRuns[0].NodeRunID,
			Event: protocol.WorkflowEvent{
				EventID:   service.idFactory("wfe"),
				RunID:     run.RunID,
				NodeID:    run.NodeRuns[0].NodeID,
				EventType: "node_task_succeeded",
				Message:   "Workflow node task succeeded before scoped recovery.",
				CreatedAt: finishedAt,
			},
			Guard: workflowRunTransitionGuard(*run),
		}); updateErr != nil {
			t.Fatal(updateErr)
		}
		return run
	}
	goalRun := createReadyRun("goal-1", "goal-1 facts")
	otherGoalRun := createReadyRun("goal-2", "goal-2 facts")
	unboundRun := createReadyRun("", "room facts")
	if len(room.requests) != 3 {
		t.Fatalf("initial dispatch requests = %d, want 3", len(room.requests))
	}

	resumed, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-scope",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
		GoalScope:      protocol.WorkflowRunGoalScopeCurrentGoal,
		Limit:          30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 4 {
		t.Fatalf("current-goal resume requests = %d, want 4", len(room.requests))
	}
	if !strings.Contains(room.requests[3].Content, "write goal-1 facts") ||
		room.requests[3].InputOptions.Metadata["workflow_call_key"] != "scope:second" {
		t.Fatalf("current-goal resume request = %+v\n%s", room.requests[3].InputOptions.Metadata, room.requests[3].Content)
	}
	if !workflowRunListContainsNodeRunCount(resumed.Items, goalRun.RunID, 2) {
		t.Fatalf("current-goal resumed runs = %+v", resumed.Items)
	}
	otherAfterCurrentGoal, err := service.GetRun(ctx, "owner-scope", otherGoalRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	unboundAfterCurrentGoal, err := service.GetRun(ctx, "owner-scope", unboundRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(otherAfterCurrentGoal.NodeRuns) != 1 || len(unboundAfterCurrentGoal.NodeRuns) != 1 {
		t.Fatalf("non-current runs changed: other=%+v unbound=%+v", otherAfterCurrentGoal.NodeRuns, unboundAfterCurrentGoal.NodeRuns)
	}

	if _, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-scope",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalScope:      protocol.WorkflowRunGoalScopeUnbound,
		Limit:          30,
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 5 {
		t.Fatalf("unbound resume requests = %d, want 5", len(room.requests))
	}
	if !strings.Contains(room.requests[4].Content, "write room facts") {
		t.Fatalf("unbound resume request = %+v\n%s", room.requests[4].InputOptions.Metadata, room.requests[4].Content)
	}
	otherAfterUnbound, err := service.GetRun(ctx, "owner-scope", otherGoalRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(otherAfterUnbound.NodeRuns) != 1 {
		t.Fatalf("other goal run changed after unbound resume: %+v", otherAfterUnbound.NodeRuns)
	}
	if _, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-scope",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalScope:      protocol.WorkflowRunGoalScopeCurrentGoal,
		Limit:          30,
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing current-goal id error = %v", err)
	}
}

func TestListScopedRoomRunsUsesGoalScope(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 14, 30, 0, 0, time.UTC)
	}
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-list-scope",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "goal-scoped-list-flow",
		Title:       "Goal scoped list flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	createRun := func(goalID string) *protocol.WorkflowRun {
		t.Helper()
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    "owner-list-scope",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			GoalID:         goalID,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		return run
	}
	goalRun := createRun("goal-1")
	otherGoalRun := createRun("goal-2")
	unboundRun := createRun("")

	currentGoalRuns, err := service.ListScopedRoomRuns(ctx, "owner-list-scope", "room-1", "conversation-1", "goal-1", protocol.WorkflowRunGoalScopeCurrentGoal, 30)
	if err != nil {
		t.Fatal(err)
	}
	if !workflowRunListOnlyHasIDs(currentGoalRuns.Items, goalRun.RunID) {
		t.Fatalf("current-goal scoped runs = %+v", currentGoalRuns.Items)
	}
	unboundRuns, err := service.ListScopedRoomRuns(ctx, "owner-list-scope", "room-1", "conversation-1", "", protocol.WorkflowRunGoalScopeUnbound, 30)
	if err != nil {
		t.Fatal(err)
	}
	if !workflowRunListOnlyHasIDs(unboundRuns.Items, unboundRun.RunID) {
		t.Fatalf("unbound scoped runs = %+v", unboundRuns.Items)
	}
	roomRuns, err := service.ListScopedRoomRuns(ctx, "owner-list-scope", "room-1", "conversation-1", "", protocol.WorkflowRunGoalScopeRoom, 30)
	if err != nil {
		t.Fatal(err)
	}
	if !workflowRunListHasIDs(roomRuns.Items, goalRun.RunID, otherGoalRun.RunID, unboundRun.RunID) {
		t.Fatalf("room scoped runs = %+v", roomRuns.Items)
	}
	if _, err := service.ListScopedRoomRuns(ctx, "owner-list-scope", "room-1", "conversation-1", "", protocol.WorkflowRunGoalScopeCurrentGoal, 30); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("missing current-goal id error = %v", err)
	}
}

func TestResumeRunRedispatchesRunningNodeWithoutTaskID(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 12, 45, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("manual-missing:first", "manual-missing:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-manual-missing",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "manual-missing-task-flow",
		Title:       "Manual missing task flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-manual-missing",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 || run.NodeRuns[0].TaskID != "" {
		t.Fatalf("initial run requests=%d nodeRuns=%+v", len(room.requests), run.NodeRuns)
	}
	if run.NodeRuns[0].Dispatch == nil || run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("initial accepted dispatch = %+v", run.NodeRuns[0].Dispatch)
	}
	initialDispatchID := run.NodeRuns[0].Dispatch.DispatchID

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-manual-missing",
		Reason:      "recover missing task",
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("accepted dispatch must not be admitted again during manual recovery: requests=%d", len(room.requests))
	}
	recoveredRun, err := service.GetRun(ctx, "owner-manual-missing", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recoveredRun.NodeRuns) != 1 ||
		recoveredRun.NodeRuns[0].NodeRunID != run.NodeRuns[0].NodeRunID ||
		recoveredRun.NodeRuns[0].Dispatch == nil ||
		recoveredRun.NodeRuns[0].Dispatch.DispatchID != initialDispatchID ||
		recoveredRun.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("manual recovery changed accepted dispatch identity = %+v", recoveredRun.NodeRuns)
	}
	resumeEvent, ok := workflowRunEventByType(recoveredRun.Events, "run_resumed")
	if !ok || resumeEvent.Payload["source"] != "manual" || resumeEvent.Payload["reason"] != "recover missing task" {
		t.Fatalf("manual resume event = %+v", resumeEvent)
	}
	if workflowRunEventCount(recoveredRun.Events, "node_dispatch_started") != 1 {
		t.Fatalf("manual recovery duplicated dispatch-start truth: %+v", recoveredRun.Events)
	}
	for _, event := range recoveredRun.Events {
		if event.EventType == "node_dispatch_started" && workflowString(event.Payload["redispatch_source"]) != "" {
			t.Fatalf("accepted dispatch gained a manual redispatch event: %+v", event)
		}
	}

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-manual-missing",
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after repeated manual recovery = %d, want 1", len(room.requests))
	}
}

func TestResumeRunRedispatchesTrackedActiveNodeWhenRequested(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 12, 55, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("manual-stale:first", "manual-stale:second")
	var stoppedTaskID string
	service.SetTaskStopper(func(_ context.Context, _ string, taskID string) error {
		stoppedTaskID = taskID
		return nil
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-manual-stale",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "manual-stale-task-flow",
		Title:       "Manual stale task flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-manual-stale",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 {
		t.Fatalf("initial run requests=%d nodeRuns=%+v", len(room.requests), run.NodeRuns)
	}
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-manual-stale-first",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 12, 56, 0, 0, time.UTC).UnixMilli(),
	})
	activeRun, err := service.GetRun(ctx, "owner-manual-stale", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if activeRun.NodeRuns[0].TaskID != "task-manual-stale-first" ||
		activeRun.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusRunning {
		t.Fatalf("active node before stale redispatch = %+v", activeRun.NodeRuns[0])
	}
	if activeRun.NodeRuns[0].Dispatch == nil ||
		activeRun.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("active node dispatch before replacement = %+v", activeRun.NodeRuns[0].Dispatch)
	}
	originalNodeRun := activeRun.NodeRuns[0]
	originalDispatchID := originalNodeRun.Dispatch.DispatchID

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-manual-stale",
		Reason:      "ordinary resume should not duplicate active task",
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("ordinary resume should not redispatch task-backed active node: %d", len(room.requests))
	}

	resumed, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      "owner-manual-stale",
		Reason:           "task was disconnected",
		RedispatchActive: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != protocol.WorkflowRunStatusRunning || len(room.requests) != 2 {
		t.Fatalf("stale active resumed run = %+v requests=%d", resumed, len(room.requests))
	}
	if stoppedTaskID != originalNodeRun.TaskID {
		t.Fatalf("stopped task = %q, want %q", stoppedTaskID, originalNodeRun.TaskID)
	}
	recoveredRequest := room.requests[1]
	replacementNodeRunID := recoveredRequest.InputOptions.Metadata["node_run_id"]
	if recoveredRequest.InputOptions.Metadata["workflow_call_key"] != "manual-stale:first" ||
		replacementNodeRunID == "" ||
		replacementNodeRunID == originalNodeRun.NodeRunID ||
		recoveredRequest.InputOptions.Metadata["retry_of_node_run_id"] != originalNodeRun.NodeRunID {
		t.Fatalf("stale active recovery metadata = %+v", recoveredRequest.InputOptions.Metadata)
	}
	if len(resumed.NodeRuns) != 2 {
		t.Fatalf("explicit replacement node attempts = %+v", resumed.NodeRuns)
	}
	cancelledOriginal, ok := findWorkflowNodeRunByID(resumed.NodeRuns, originalNodeRun.NodeRunID)
	if !ok ||
		cancelledOriginal.Status != protocol.WorkflowNodeRunStatusCancelled ||
		cancelledOriginal.FinishedAt == nil ||
		cancelledOriginal.Dispatch == nil ||
		cancelledOriginal.Dispatch.DispatchID != originalDispatchID ||
		cancelledOriginal.Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("superseded original attempt = %+v", cancelledOriginal)
	}
	replacement, ok := findWorkflowNodeRunByID(resumed.NodeRuns, replacementNodeRunID)
	if !ok ||
		replacement.Attempt != originalNodeRun.Attempt+1 ||
		replacement.Status != protocol.WorkflowNodeRunStatusRunning ||
		replacement.TaskID != "" ||
		replacement.Dispatch == nil ||
		replacement.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		replacement.Dispatch.DispatchID == originalDispatchID ||
		replacement.Dispatch.IdempotencyKey == originalNodeRun.Dispatch.IdempotencyKey {
		t.Fatalf("fresh replacement attempt = %+v", replacement)
	}
	replacementRequest, ok := workflowMap(replacement.Input["replacement_request"])
	if !ok ||
		workflowString(replacementRequest["replaces_node_run_id"]) != originalNodeRun.NodeRunID ||
		workflowString(replacementRequest["replaces_dispatch_id"]) != originalDispatchID ||
		workflowString(replacementRequest["replaces_task_id"]) != originalNodeRun.TaskID ||
		workflowString(replacementRequest["reason"]) != "task was disconnected" {
		t.Fatalf("replacement request provenance = %+v", replacement.Input)
	}
	foundReplacementQueuedEvent := false
	foundReplacementDispatchEvent := false
	for _, event := range resumed.Events {
		if event.EventType == "node_replacement_queued" &&
			workflowString(event.Payload["node_run_id"]) == replacement.NodeRunID &&
			workflowString(event.Payload["replaces_node_run_id"]) == originalNodeRun.NodeRunID {
			foundReplacementQueuedEvent = true
		}
		if event.EventType == "node_retry_dispatched" &&
			workflowString(event.Payload["node_run_id"]) == replacement.NodeRunID &&
			workflowString(event.Payload["retry_of_node_run_id"]) == originalNodeRun.NodeRunID &&
			workflowString(event.Payload["dispatch_id"]) == replacement.Dispatch.DispatchID {
			foundReplacementDispatchEvent = true
		}
	}
	if !foundReplacementQueuedEvent || !foundReplacementDispatchEvent {
		t.Fatalf("explicit replacement audit events missing: %+v", resumed.Events)
	}

	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": originalNodeRun.TaskID,
				"status":  "completed",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 12, 57, 0, 0, time.UTC).UnixMilli(),
	})
	afterLateOriginalEvent, err := service.GetRun(ctx, "owner-manual-stale", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	cancelledOriginal, _ = findWorkflowNodeRunByID(afterLateOriginalEvent.NodeRuns, originalNodeRun.NodeRunID)
	replacement, _ = findWorkflowNodeRunByID(afterLateOriginalEvent.NodeRuns, replacementNodeRunID)
	if cancelledOriginal.Status != protocol.WorkflowNodeRunStatusCancelled ||
		replacement.Status != protocol.WorkflowNodeRunStatusRunning ||
		replacement.TaskID != "" {
		t.Fatalf("late original task event changed replacement truth: old=%+v new=%+v", cancelledOriginal, replacement)
	}

	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      "owner-manual-stale",
		RedispatchActive: true,
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("second stale active resume should be idempotent: %d", len(room.requests))
	}
	afterRepeatedReplacement, err := service.GetRun(ctx, "owner-manual-stale", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	repeatedReplacement, ok := findWorkflowNodeRunByID(afterRepeatedReplacement.NodeRuns, replacementNodeRunID)
	if len(afterRepeatedReplacement.NodeRuns) != 2 ||
		!ok ||
		repeatedReplacement.Dispatch == nil ||
		repeatedReplacement.Dispatch.DispatchID != replacement.Dispatch.DispatchID {
		t.Fatalf("repeated explicit replacement changed active attempt = %+v", afterRepeatedReplacement.NodeRuns)
	}
}

func TestResumeRunStopsAcceptedRoundBeforeReplacingNodeWithoutTaskID(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-round-replacement", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "round-replacement:dispatch",
			Prompt: "Replace this accepted round before its task ID is observed.",
			Label:  "round replacement",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-round-replacement",
		Scope:       "room",
		RoomID:      "room-round-replacement",
		Name:        "round-replacement",
		Title:       "Round replacement",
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
		ConversationID: "conversation-round-replacement",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].TaskID != "" ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("accepted attempt before round replacement = %+v", run.NodeRuns)
	}
	original := run.NodeRuns[0]
	var stoppedSessionKey string
	var stoppedRoundID string
	service.SetRoundStopper(func(_ context.Context, sessionKey string, roundID string) error {
		if len(room.requests) != 1 {
			t.Fatalf("fresh attempt dispatched before old round stop: requests=%d", len(room.requests))
		}
		stoppedSessionKey = sessionKey
		stoppedRoundID = roundID
		return nil
	})
	service.SetTaskStopper(func(context.Context, string, string) error {
		t.Fatal("task stopper must not be used before a task ID exists")
		return nil
	})

	replaced, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      definition.OwnerUserID,
		Reason:           "the accepted round is disconnected",
		RedispatchActive: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stoppedSessionKey != run.SessionKey ||
		stoppedRoundID != original.Dispatch.RoundID ||
		len(room.requests) != 2 {
		t.Fatalf(
			"round stop session=%q round=%q requests=%d, want session=%q round=%q requests=2",
			stoppedSessionKey,
			stoppedRoundID,
			len(room.requests),
			run.SessionKey,
			original.Dispatch.RoundID,
		)
	}
	superseded, ok := findWorkflowNodeRunByID(replaced.NodeRuns, original.NodeRunID)
	if !ok ||
		superseded.Status != protocol.WorkflowNodeRunStatusCancelled ||
		superseded.Dispatch == nil ||
		superseded.Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("superseded round attempt = %+v", superseded)
	}
}

func TestResumeRunPersistsReplacementIntentBeforeStoppingTask(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 27, 18, 0, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-replacement-intent", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "replacement:intent",
			Prompt: "Persist replacement intent before stopping this task.",
			Label:  "replacement intent",
			Metadata: map[string]string{
				"node_key":    "replace",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "replace"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-replacement-intent",
		Scope:       "room",
		RoomID:      "room-replacement-intent",
		Name:        "replacement-intent",
		Title:       "Replacement intent",
		Nodes: []protocol.CreateWorkflowNodeRequest{{
			NodeKey:      "replace",
			Title:        "Replace",
			ExecutorType: protocol.WorkflowExecutorTypeAgent,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-replacement-intent",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 {
		t.Fatalf("initial replacement run=%+v requests=%d", run, len(room.requests))
	}
	originalNodeRunID := run.NodeRuns[0].NodeRunID
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-replacement-intent",
			},
		},
		Timestamp: now.Add(time.Minute).UnixMilli(),
	})

	stopAttempts := 0
	service.SetTaskStopper(func(_ context.Context, _ string, taskID string) error {
		stopAttempts++
		if taskID != "task-replacement-intent" {
			t.Fatalf("stop task id = %q", taskID)
		}
		if stopAttempts == 1 {
			return errors.New("injected task stop failure")
		}
		return nil
	})
	first, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      definition.OwnerUserID,
		Reason:           "replace after transport loss",
		RedispatchActive: true,
	})
	if err == nil || !strings.Contains(err.Error(), "injected task stop failure") {
		t.Fatalf("first replacement error = %v", err)
	}
	if first == nil || len(first.NodeRuns) != 2 || len(room.requests) != 1 {
		t.Fatalf("replacement intent after stop failure = run:%+v requests:%d", first, len(room.requests))
	}
	original, ok := findWorkflowNodeRunByID(first.NodeRuns, originalNodeRunID)
	if !ok ||
		original.Status != protocol.WorkflowNodeRunStatusCancelled ||
		original.Dispatch == nil ||
		original.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("fenced original after stop failure = %+v", original)
	}
	var pending protocol.WorkflowNodeRun
	for _, nodeRun := range first.NodeRuns {
		if nodeRun.NodeRunID != originalNodeRunID {
			pending = nodeRun
		}
	}
	replacementRequest, ok := workflowMap(pending.Input["replacement_request"])
	if pending.NodeRunID == "" ||
		pending.Status != protocol.WorkflowNodeRunStatusPending ||
		pending.Dispatch != nil ||
		!ok ||
		workflowString(replacementRequest["replaces_node_run_id"]) != originalNodeRunID ||
		replacementRequest["stop_required"] != true {
		t.Fatalf("durable pending replacement = %+v", pending)
	}

	reconcileResult, err := service.ReconcilePendingNodeReplacements(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if reconcileResult.TargetCount != 1 || reconcileResult.ResumedCount != 1 {
		t.Fatalf("pending replacement reconcile result = %+v", reconcileResult)
	}
	recovered, err := service.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stopAttempts != 2 || len(room.requests) != 2 || len(recovered.NodeRuns) != 2 {
		t.Fatalf("continued replacement stopAttempts=%d requests=%d run=%+v", stopAttempts, len(room.requests), recovered)
	}
	original, _ = findWorkflowNodeRunByID(recovered.NodeRuns, originalNodeRunID)
	replacement, ok := findWorkflowNodeRunByID(recovered.NodeRuns, pending.NodeRunID)
	if original.Dispatch == nil ||
		original.Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		!ok ||
		replacement.Status != protocol.WorkflowNodeRunStatusRunning ||
		replacement.Dispatch == nil ||
		replacement.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("continued durable replacement old=%+v new=%+v", original, replacement)
	}

	if _, err = service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      definition.OwnerUserID,
		RedispatchActive: true,
	}); err != nil {
		t.Fatal(err)
	}
	if stopAttempts != 2 || len(room.requests) != 2 {
		t.Fatalf("completed replacement intent replayed side effects: stop=%d requests=%d", stopAttempts, len(room.requests))
	}
}

func TestResumeAllActiveRunsRedispatchesTrackedActiveNode(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("stale:first", "stale:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-stale",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "stale-active-flow",
		Title:       "Stale active flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-stale",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 || len(run.NodeRuns) != 1 {
		t.Fatalf("initial run requests=%d nodeRuns=%+v", len(room.requests), run.NodeRuns)
	}
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-stale-first",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 12, 1, 0, 0, time.UTC).UnixMilli(),
	})
	activeRun, err := service.GetRun(ctx, "owner-stale", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if workflowRunEventCount(activeRun.Events, "script_yielded") != 1 {
		t.Fatalf("script_yielded before surface recovery = %+v", activeRun.Events)
	}
	if activeRun.NodeRuns[0].Dispatch == nil ||
		activeRun.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("active dispatch before startup recovery = %+v", activeRun.NodeRuns[0].Dispatch)
	}
	initialDispatchID := activeRun.NodeRuns[0].Dispatch.DispatchID

	if _, err := service.ResumeActiveRuns(ctx, protocol.ResumeWorkflowRunsRequest{
		OwnerUserID:    "owner-stale",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Limit:          30,
	}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after surface recovery = %d, want 1", len(room.requests))
	}
	afterSurfaceRecovery, err := service.GetRun(ctx, "owner-stale", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if workflowRunEventCount(afterSurfaceRecovery.Events, "script_yielded") != 1 {
		t.Fatalf("script_yielded after surface recovery = %+v", afterSurfaceRecovery.Events)
	}

	restartedService := NewService(workflowstore.NewRepository(config.Config{DatabaseDriver: "sqlite"}, db))
	restartedService.nowFn = service.nowFn
	restartedService.scriptExecutor = service.scriptExecutor
	restartedService.SetRoomRunner(room)
	resumed, err := restartedService.ResumeAllActiveRuns(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 {
		t.Fatalf("resumed runs = %d, want 1", resumed)
	}
	if len(room.requests) != 2 {
		t.Fatalf("startup recovery replacement requests=%d, want 2", len(room.requests))
	}
	recoveredRun, err := restartedService.GetRun(ctx, "owner-stale", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(recoveredRun.NodeRuns) != 2 {
		t.Fatalf("startup recovery node attempts = %+v", recoveredRun.NodeRuns)
	}
	original, ok := findWorkflowNodeRunByID(recoveredRun.NodeRuns, activeRun.NodeRuns[0].NodeRunID)
	if !ok ||
		original.Status != protocol.WorkflowNodeRunStatusCancelled ||
		original.Dispatch == nil ||
		original.Dispatch.DispatchID != initialDispatchID ||
		original.Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("startup recovery original attempt = %+v", original)
	}
	replacementNodeRunID := room.requests[1].InputOptions.Metadata["node_run_id"]
	replacement, ok := findWorkflowNodeRunByID(recoveredRun.NodeRuns, replacementNodeRunID)
	if !ok ||
		replacement.Attempt != original.Attempt+1 ||
		replacement.Status != protocol.WorkflowNodeRunStatusRunning ||
		replacement.Dispatch == nil ||
		replacement.Dispatch.Status != protocol.WorkflowDispatchStatusAccepted ||
		replacement.Dispatch.DispatchID == initialDispatchID ||
		replacement.Dispatch.LeaseOwner != restartedService.dispatchOwner {
		t.Fatalf("startup recovery replacement attempt = %+v", replacement)
	}
	replacementRequest, ok := workflowMap(replacement.Input["replacement_request"])
	if !ok ||
		workflowString(replacementRequest["source"]) != "startup_recovery" ||
		replacementRequest["stop_required"] != false {
		t.Fatalf("startup recovery replacement request = %+v", replacement.Input)
	}
	if workflowRunEventCount(recoveredRun.Events, "node_replacement_queued") != 1 ||
		workflowRunEventCount(recoveredRun.Events, "node_retry_dispatched") != 1 {
		t.Fatalf("startup recovery audit events = %+v", recoveredRun.Events)
	}
	if workflowRunEventCount(recoveredRun.Events, "run_resumed") != 0 {
		t.Fatalf("startup dispatch replacement must not resume Workflow JavaScript: %+v", recoveredRun.Events)
	}
	if _, err := restartedService.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 2 {
		t.Fatalf("same-process repeated startup recovery replaced the current attempt: requests=%d", len(room.requests))
	}
}

func TestResumeAllActiveRunsLeavesAmbiguousOutboxForCanonicalRecovery(t *testing.T) {
	ctx := context.Background()
	service, db := newTestServiceWithDB(t)
	room := &crashReplayWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-startup-ambiguous",
				HostAgentID: "agent-startup-ambiguous",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-startup-ambiguous",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "startup-ambiguous:dispatch",
			Prompt: "Preserve this ambiguous outbox for canonical recovery.",
			Label:  "startup ambiguous",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-startup-ambiguous",
		Scope:       "room",
		RoomID:      "room-startup-ambiguous",
		Name:        "startup-ambiguous",
		Title:       "Startup ambiguous",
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
		ConversationID: "conversation-startup-ambiguous",
	})
	if !errors.Is(createErr, ErrWorkflowDispatchAmbiguous) ||
		run == nil ||
		len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous {
		t.Fatalf("initial ambiguous run=%+v err=%v", run, createErr)
	}

	restarted := NewService(workflowstore.NewRepository(config.Config{DatabaseDriver: "sqlite"}, db))
	restarted.SetRoomRunner(room)
	scriptExecutions := 0
	restarted.scriptExecutor = func(
		context.Context,
		protocol.WorkflowDefinition,
		protocol.WorkflowRun,
	) (workflowScriptResult, error) {
		scriptExecutions++
		return workflowScriptResult{}, nil
	}
	resumed, err := restarted.ResumeAllActiveRuns(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 || scriptExecutions != 0 || len(room.requests) != 1 {
		t.Fatalf(
			"startup ambiguous recovery resumed=%d script=%d requests=%d",
			resumed,
			scriptExecutions,
			len(room.requests),
		)
	}
	current, err := restarted.GetRun(ctx, definition.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if current.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusPending ||
		current.NodeRuns[0].Dispatch == nil ||
		current.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous ||
		workflowRunEventCount(current.Events, "node_dispatch_failed") != 0 {
		t.Fatalf("startup scan changed ambiguous outbox truth = %+v", current)
	}
}

func TestPauseRunStopsAutomaticResumeUntilManualResume(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)
	service.scriptExecutor = twoStepResumeScript("pause:first", "pause:second")

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "pause-resume-flow",
		Title:       "Pause resume flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	paused, err := service.PauseRun(ctx, run.RunID, protocol.PauseWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "wait for review",
	})
	if err != nil {
		t.Fatal(err)
	}
	if paused.Status != protocol.WorkflowRunStatusPaused {
		t.Fatalf("paused run = %+v", paused)
	}
	resumedActive, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "continue active task",
	})
	if err != nil {
		t.Fatal(err)
	}
	if resumedActive.Status != protocol.WorkflowRunStatusRunning || len(room.requests) != 1 {
		t.Fatalf("active resumed run = %+v requests=%d", resumedActive, len(room.requests))
	}
	activeResumeEvent, ok := workflowRunEventByType(resumedActive.Events, "run_resumed")
	if !ok ||
		activeResumeEvent.Payload["reason"] != "continue active task" ||
		activeResumeEvent.Payload["source"] != "manual" {
		t.Fatalf("active resume event = %+v", activeResumeEvent)
	}
	if workflowRunEventCount(resumedActive.Events, "script_yielded") != 1 {
		t.Fatalf("script_yielded after active resume = %+v", resumedActive.Events)
	}
	paused, err = service.PauseRun(ctx, run.RunID, protocol.PauseWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "wait for review",
	})
	if err != nil {
		t.Fatal(err)
	}
	if paused.Status != protocol.WorkflowRunStatusPaused {
		t.Fatalf("paused run after active resume = %+v", paused)
	}

	pausedTaskCompleted := protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"message_id": "task-pause-first-completed",
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-pause-first",
				"status":  "completed",
				"patch":   map[string]any{"summary": "paused facts"},
			},
		},
		Timestamp: time.Date(2026, 7, 4, 10, 1, 0, 0, time.UTC).UnixMilli(),
	}
	beforeTaskNotificationCount := notifier.actionCounts()["node_task_succeeded"]
	room.requests[0].EventObserver(ctx, pausedTaskCompleted)
	afterPausedTask, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterPausedTask.Status != protocol.WorkflowRunStatusPaused ||
		len(afterPausedTask.NodeRuns) != 1 ||
		afterPausedTask.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		notifier.actionCounts()["node_task_succeeded"] != beforeTaskNotificationCount+1 {
		t.Fatalf("paused task completion = run:%+v notifications:%+v", afterPausedTask, notifier.events)
	}
	pausedTaskRevision := afterPausedTask.Revision
	pausedTaskEventSequence := afterPausedTask.LastEventSequence
	room.requests[0].EventObserver(ctx, pausedTaskCompleted)
	afterPausedTaskReplay, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterPausedTaskReplay.Revision != pausedTaskRevision ||
		afterPausedTaskReplay.LastEventSequence != pausedTaskEventSequence ||
		notifier.actionCounts()["node_task_succeeded"] != beforeTaskNotificationCount+1 {
		t.Fatalf("paused task replay changed state: run:%+v notifications:%+v", afterPausedTaskReplay, notifier.events)
	}
	if _, err := service.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after automatic resume scan = %d, want 1", len(room.requests))
	}

	resumed, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{OwnerUserID: "owner-1"})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != protocol.WorkflowRunStatusRunning || len(room.requests) != 2 {
		t.Fatalf("manual resumed run = %+v requests=%d", resumed, len(room.requests))
	}
	if room.requests[1].InputOptions.Metadata["workflow_call_key"] != "pause:second" {
		t.Fatalf("manual resume request metadata = %+v", room.requests[1].InputOptions.Metadata)
	}
}

func TestPauseRunKeepsParentPausedWhenChildWorkflowCompletes(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 10, 30, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-child-pause",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "pause-child-flow",
		Title:       "Pause child flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "child-work", Title: "Child work", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	service.scriptExecutor = func(_ context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		results := workflowCompletedHelperResults(run)
		switch definition.WorkflowID {
		case child.WorkflowID:
			if _, done := results["child:first"]; !done {
				return workflowScriptResult{
					Pending: true,
					AgentCalls: []workflowScriptAgentCall{
						{
							Key:    "child:first",
							Prompt: "child work",
							Label:  "child work",
							Metadata: map[string]string{
								"node_key": "child-work",
							},
						},
					},
				}, nil
			}
			return workflowScriptResult{Value: map[string]any{
				"status":  "succeeded",
				"summary": "child done",
			}}, nil
		default:
			if _, done := results["child:flow"]; done {
				return workflowScriptResult{Value: map[string]any{
					"status":  "succeeded",
					"summary": "parent done",
				}}, nil
			}
			return workflowScriptResult{
				Pending: true,
				WorkflowCalls: []workflowScriptWorkflowCall{
					{
						Key:        "child:flow",
						WorkflowID: child.WorkflowID,
						Label:      "child flow",
						Metadata: map[string]string{
							"node_key": "child-flow",
						},
					},
				},
			}, nil
		}
	}
	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-child-pause",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-pauses-child-flow",
		Title:       "Parent pauses child flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "child-flow", Title: "Child flow", ExecutorType: protocol.WorkflowExecutorTypeWorkflow},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, parent.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-child-pause",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusRunning || len(room.requests) != 1 {
		t.Fatalf("parent run = %+v roomRequests=%d", run, len(room.requests))
	}
	var childNode protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow {
			childNode = candidate
			break
		}
	}
	childRunID := workflowNodeRunChildRunID(childNode)
	if childNode.NodeRunID == "" || childRunID == "" {
		t.Fatalf("child workflow node = %+v", childNode)
	}
	childRun, err := service.GetRun(ctx, "owner-child-pause", childRunID)
	if err != nil {
		t.Fatal(err)
	}
	paused, err := service.PauseRun(ctx, run.RunID, protocol.PauseWorkflowRunRequest{
		OwnerUserID: "owner-child-pause",
		Reason:      "review child output",
	})
	if err != nil {
		t.Fatal(err)
	}
	if paused.Status != protocol.WorkflowRunStatusPaused {
		t.Fatalf("paused parent = %+v", paused)
	}
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: childRun.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_updated",
				"status":  "succeeded",
				"task_id": "task-child-paused",
				"patch": map[string]any{
					"summary": "child result while parent paused",
				},
			},
		},
		Timestamp: time.Date(2026, 7, 4, 10, 31, 0, 0, time.UTC).UnixMilli(),
	})
	parentAfterChild, err := service.GetRun(ctx, "owner-child-pause", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if parentAfterChild.Status != protocol.WorkflowRunStatusPaused ||
		len(parentAfterChild.NodeRuns) != 1 ||
		parentAfterChild.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		workflowString(parentAfterChild.NodeRuns[0].Output["summary"]) != "child done" {
		t.Fatalf("parent after child completion = %+v", parentAfterChild)
	}
	if workflowRunEventCount(parentAfterChild.Events, "script_completed") != 0 ||
		workflowRunEventCount(parentAfterChild.Events, "run_resumed") != 0 {
		t.Fatalf("paused parent unexpectedly resumed/completed: %+v", parentAfterChild.Events)
	}
	if _, err := service.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after automatic scan = %d, want 1", len(room.requests))
	}
	resumed, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID: "owner-child-pause",
		Reason:      "finish parent",
	})
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Status != protocol.WorkflowRunStatusSucceeded || resumed.Summary != "parent done" {
		t.Fatalf("manual resumed parent = %+v", resumed)
	}
}

func TestCancelRunPreventsResumeAndCancelsActiveNodes(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 0, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.scriptExecutor = twoStepResumeScript("cancel:first", "cancel:second")
	var stoppedSessionKey string
	var stoppedTaskID string
	service.SetTaskStopper(func(_ context.Context, sessionKey string, taskID string) error {
		stoppedSessionKey = sessionKey
		stoppedTaskID = taskID
		return nil
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "cancel-flow",
		Title:       "Cancel flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-cancel-first",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 11, 1, 0, 0, time.UTC).UnixMilli(),
	})
	cancelled, err := service.CancelRun(ctx, run.RunID, protocol.CancelWorkflowRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "stop requested",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled ||
		cancelled.Error != "stop requested" ||
		len(cancelled.NodeRuns) != 1 ||
		cancelled.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled {
		t.Fatalf("cancelled run = %+v", cancelled)
	}
	if stoppedSessionKey != run.SessionKey || stoppedTaskID != "task-cancel-first" {
		t.Fatalf("stopped task = %q/%q, want %q/task-cancel-first", stoppedSessionKey, stoppedTaskID, run.SessionKey)
	}
	var cancelEvent protocol.WorkflowEvent
	for _, event := range cancelled.Events {
		if event.EventType == "run_cancelled" {
			cancelEvent = event
			break
		}
	}
	if cancelEvent.EventType == "" {
		t.Fatalf("cancel event = %+v", cancelEvent)
	}
	if cancelled.Execution == nil ||
		cancelled.Execution.Terminal == nil ||
		cancelled.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindControl ||
		cancelled.Execution.Terminal.EventID != cancelEvent.EventID {
		t.Fatalf("cancel terminal truth = %+v", cancelled.Execution)
	}
	stoppedTaskIDs, _ := cancelEvent.Payload["stopped_task_ids"].([]any)
	if len(stoppedTaskIDs) != 1 || stoppedTaskIDs[0] != "task-cancel-first" {
		t.Fatalf("cancel event payload = %+v", cancelEvent.Payload)
	}
	if _, err := service.ResumeRun(ctx, run.RunID, protocol.ResumeWorkflowRunRequest{OwnerUserID: "owner-1"}); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after cancelled resume = %d, want 1", len(room.requests))
	}

	cancelledRevision := cancelled.Revision
	cancelledEventSequence := cancelled.LastEventSequence
	cancelledEventCount := len(cancelled.Events)
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"message_id": "late-task-completed-after-workflow-cancel",
			"metadata": map[string]any{
				"subtype": "task_updated",
				"task_id": "task-cancel-first",
				"status":  "completed",
				"patch":   map[string]any{"summary": "late success"},
			},
		},
		Timestamp: time.Date(2026, 7, 4, 11, 2, 0, 0, time.UTC).UnixMilli(),
	})
	afterLateTask, err := service.GetRun(ctx, "owner-1", run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterLateTask.Status != protocol.WorkflowRunStatusCancelled ||
		len(afterLateTask.NodeRuns) != 1 ||
		afterLateTask.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		afterLateTask.Revision != cancelledRevision ||
		afterLateTask.LastEventSequence != cancelledEventSequence ||
		len(afterLateTask.Events) != cancelledEventCount ||
		workflowRunEventCount(afterLateTask.Events, "node_task_succeeded") != 0 ||
		afterLateTask.Execution == nil ||
		afterLateTask.Execution.Terminal == nil ||
		afterLateTask.Execution.Terminal.EventID != cancelEvent.EventID {
		t.Fatalf("late Room task overwrote cancel truth: %+v", afterLateTask)
	}
}

func TestCancelRunFencesBeforeTaskStopperCanObserveTerminalEvent(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 4, 11, 5, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-cancel-stopper-race", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "cancel-race:work",
			Prompt: "Remain active while cancellation stops the Room task.",
			Label:  "work",
			Metadata: map[string]string{
				"node_key":    "work",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "work"),
			},
		}}
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-cancel-stopper-race",
		Scope:       "room",
		RoomID:      "room-cancel-stopper-race",
		Name:        "cancel-stopper-race",
		Title:       "Cancel stopper race",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "work", Title: "Work", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    definition.OwnerUserID,
		RoomID:         definition.RoomID,
		ConversationID: "conversation-cancel-stopper-race",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %d, want 1", len(room.requests))
	}
	taskStartedAt := now.Add(time.Second)
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: run.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-cancel-stopper-race",
			},
		},
		Timestamp: taskStartedAt.UnixMilli(),
	})
	service.SetTaskStopper(func(_ context.Context, _ string, taskID string) error {
		if taskID != "task-cancel-stopper-race" {
			t.Fatalf("task stopper task ID = %q", taskID)
		}
		room.requests[0].EventObserver(ctx, protocol.EventMessage{
			EventType:  protocol.EventTypeMessage,
			SessionKey: run.SessionKey,
			Data: map[string]any{
				"message_id": "terminal-during-cancel-stop",
				"metadata": map[string]any{
					"subtype": "task_updated",
					"task_id": taskID,
					"status":  "completed",
					"patch":   map[string]any{"summary": "late terminal"},
				},
			},
			Timestamp: now.Add(2 * time.Second).UnixMilli(),
		})
		return nil
	})

	cancelled, err := service.CancelRun(ctx, run.RunID, protocol.CancelWorkflowRunRequest{
		OwnerUserID: definition.OwnerUserID,
		Reason:      "cancel while task stop races terminal event",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled ||
		len(cancelled.NodeRuns) != 1 ||
		cancelled.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		workflowRunEventCount(cancelled.Events, "run_cancelled") != 1 ||
		workflowRunEventCount(cancelled.Events, "node_task_succeeded") != 0 {
		t.Fatalf("cancelled run after stopper terminal race = %+v", cancelled)
	}
}

func TestCancelRunStopsAcceptedRoundWithoutTaskIDAndSettlesDispatch(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 10, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{
				ID:          "room-cancel-round",
				HostAgentID: "agent-cancel-round",
			},
			Members: []protocol.MemberRecord{{
				MemberType:    protocol.MemberTypeAgent,
				MemberAgentID: "agent-cancel-round",
			}},
		},
	}
	service.SetRoomRunner(room)
	setWorkflowScriptCalls(service, func(_ protocol.WorkflowDefinition, run protocol.WorkflowRun) []workflowScriptAgentCall {
		return []workflowScriptAgentCall{{
			Key:    "cancel-round:dispatch",
			Prompt: "Remain active until the Workflow run is cancelled.",
			Label:  "cancel round",
			Metadata: map[string]string{
				"node_key":    "dispatch",
				"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "dispatch"),
			},
		}}
	})
	var stoppedSessionKey string
	var stoppedRoundID string
	service.SetRoundStopper(func(_ context.Context, sessionKey string, roundID string) error {
		stoppedSessionKey = sessionKey
		stoppedRoundID = roundID
		return nil
	})
	service.SetTaskStopper(func(context.Context, string, string) error {
		t.Fatal("task stopper must not be used before a task ID exists")
		return nil
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-cancel-round",
		Scope:       "room",
		RoomID:      room.contextValue.Room.ID,
		Name:        "cancel-round",
		Title:       "Cancel round",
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
		ConversationID: "conversation-cancel-round",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(run.NodeRuns) != 1 ||
		run.NodeRuns[0].TaskID != "" ||
		run.NodeRuns[0].Dispatch == nil ||
		run.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("active accepted round = %+v", run.NodeRuns)
	}
	roundID := run.NodeRuns[0].Dispatch.RoundID
	cancelled, err := service.CancelRun(ctx, run.RunID, protocol.CancelWorkflowRunRequest{
		OwnerUserID: definition.OwnerUserID,
		Reason:      "cancel accepted round without task identity",
	})
	if err != nil {
		t.Fatal(err)
	}
	if stoppedSessionKey != run.SessionKey ||
		stoppedRoundID != roundID ||
		cancelled.Status != protocol.WorkflowRunStatusCancelled ||
		cancelled.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		cancelled.NodeRuns[0].Dispatch == nil ||
		cancelled.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf(
			"cancelled round session=%q round=%q run=%+v",
			stoppedSessionKey,
			stoppedRoundID,
			cancelled,
		)
	}
	cancelEvent, ok := workflowRunEventByType(cancelled.Events, "run_cancelled")
	stoppedRoundIDs, _ := cancelEvent.Payload["stopped_round_ids"].([]any)
	if !ok || len(stoppedRoundIDs) != 1 || stoppedRoundIDs[0] != roundID {
		t.Fatalf("cancelled round event = %+v", cancelEvent)
	}
}

func TestCancelRunWinsAgainstStaleScriptCompletion(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 15, 0, 0, time.UTC)
	}
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-cas", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	scriptStarted := make(chan protocol.WorkflowRun, 1)
	releaseScript := make(chan struct{})
	defer func() {
		select {
		case <-releaseScript:
		default:
			close(releaseScript)
		}
	}()
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		scriptStarted <- run
		<-releaseScript
		return workflowScriptResult{
			Value:         "late completion",
			State:         map[string]any{"cursor": "stale"},
			StateCaptured: true,
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-cas",
		Scope:       "room",
		RoomID:      "room-cas",
		Name:        "cancel-cas-flow",
		Title:       "Cancel CAS flow",
	})
	if err != nil {
		t.Fatal(err)
	}
	type createResult struct {
		run *protocol.WorkflowRun
		err error
	}
	createDone := make(chan createResult, 1)
	go func() {
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    "owner-cas",
			RoomID:         "room-cas",
			ConversationID: "conversation-cas",
		})
		createDone <- createResult{run: run, err: createErr}
	}()

	var startedRun protocol.WorkflowRun
	select {
	case startedRun = <-scriptStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("workflow script did not start")
	}
	cancelled, err := service.CancelRun(ctx, startedRun.RunID, protocol.CancelWorkflowRunRequest{
		OwnerUserID: "owner-cas",
		Reason:      "cancel while script is running",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("cancelled run = %+v", cancelled)
	}
	close(releaseScript)

	var created createResult
	select {
	case created = <-createDone:
	case <-time.After(5 * time.Second):
		t.Fatal("workflow create did not return after releasing script")
	}
	if !errors.Is(created.err, ErrRunConflict) ||
		!errors.Is(created.err, workflowstore.ErrRunTransitionConflict) ||
		created.run == nil ||
		created.run.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("stale completion result = run:%+v err:%v", created.run, created.err)
	}
	stored, err := service.GetRun(ctx, startedRun.OwnerUserID, startedRun.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != protocol.WorkflowRunStatusCancelled ||
		stored.Execution == nil ||
		stored.Execution.Script.Status != protocol.WorkflowRunScriptStatusCancelled ||
		stored.Execution.Terminal == nil ||
		stored.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindControl ||
		workflowRunEventCount(stored.Events, "run_cancelled") != 1 ||
		workflowRunEventCount(stored.Events, "script_completed") != 0 {
		t.Fatalf("stale script completion overwrote cancellation: %+v", stored)
	}
}

func TestCancelRunWinsAgainstLateToolResult(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 20, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-tool-cas", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	toolStarted := make(chan ToolRequest, 1)
	releaseTool := make(chan struct{})
	defer func() {
		select {
		case <-releaseTool:
		default:
			close(releaseTool)
		}
	}()
	service.SetToolRunner(func(_ context.Context, request ToolRequest) (ToolResponse, error) {
		toolStarted <- request
		<-releaseTool
		return ToolResponse{
			Server: request.Server,
			Name:   request.Name,
			StructuredContent: map[string]any{
				"message": "late tool result",
			},
		}, nil
	})

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-tool-cas",
		Scope:       "room",
		RoomID:      "room-tool-cas",
		Name:        "tool-cancel-cas-flow",
		Title:       "Tool cancel CAS flow",
		Script: `const result = await tool({
  server: "nexus_fake",
  name: "echo",
  arguments: { topic: input.topic },
  key: "echo",
  metadata: { node_key: "echo" },
});
return {
  status: "succeeded",
  summary: result.structured_content.message,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	type createResult struct {
		run *protocol.WorkflowRun
		err error
	}
	createDone := make(chan createResult, 1)
	go func() {
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    "owner-tool-cas",
			RoomID:         "room-tool-cas",
			ConversationID: "conversation-tool-cas",
			Input:          map[string]any{"topic": "workflow"},
		})
		createDone <- createResult{run: run, err: createErr}
	}()

	var request ToolRequest
	select {
	case request = <-toolStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("workflow tool did not start")
	}
	cancelled, err := service.CancelRun(ctx, request.RunID, protocol.CancelWorkflowRunRequest{
		OwnerUserID: "owner-tool-cas",
		Reason:      "cancel while tool is running",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("cancelled tool run = %+v", cancelled)
	}
	close(releaseTool)

	var created createResult
	select {
	case created = <-createDone:
	case <-time.After(5 * time.Second):
		t.Fatal("workflow create did not return after releasing tool")
	}
	if !errors.Is(created.err, ErrRunConflict) ||
		!errors.Is(created.err, workflowstore.ErrRunTransitionConflict) ||
		created.run == nil ||
		created.run.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("late tool result = run:%+v err:%v", created.run, created.err)
	}
	stored, err := service.GetRun(ctx, "owner-tool-cas", request.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var toolNode protocol.WorkflowNodeRun
	for _, nodeRun := range stored.NodeRuns {
		if nodeRun.ExecutorType == protocol.WorkflowExecutorTypeTool {
			toolNode = nodeRun
			break
		}
	}
	if stored.Status != protocol.WorkflowRunStatusCancelled ||
		stored.Execution == nil ||
		stored.Execution.Script.Status != protocol.WorkflowRunScriptStatusCancelled ||
		stored.Execution.Terminal == nil ||
		stored.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindControl ||
		toolNode.NodeRunID == "" ||
		toolNode.Status != protocol.WorkflowNodeRunStatusCancelled ||
		workflowRunEventCount(stored.Events, "workflow_tool_call_started") != 1 ||
		workflowRunEventCount(stored.Events, "workflow_tool_call_succeeded") != 0 {
		t.Fatalf("late tool result overwrote cancellation: run=%+v toolNode=%+v", stored, toolNode)
	}
}

func TestCancelRunWinsAgainstLateNodeDispatchFailure(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 25, 0, 0, time.UTC)
	}
	dispatchStarted := make(chan roomrealtime.ChatRequest, 1)
	releaseDispatch := make(chan struct{})
	defer func() {
		select {
		case <-releaseDispatch:
		default:
			close(releaseDispatch)
		}
	}()
	service.SetRoomRunner(&blockingWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-node-cas", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
		started: dispatchStarted,
		release: releaseDispatch,
		err:     errors.New("late Room dispatch failure"),
	})
	service.scriptExecutor = func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{
			Pending: true,
			AgentCalls: []workflowScriptAgentCall{
				{
					Key:    "agent:discover",
					Prompt: "discover evidence",
					Label:  "discover",
					Metadata: map[string]string{
						"node_key":    "discover",
						"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "discover"),
					},
				},
			},
		}, nil
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-node-cas",
		Scope:       "room",
		RoomID:      "room-node-cas",
		Name:        "node-cancel-cas-flow",
		Title:       "Node cancel CAS flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "discover", Title: "Discover", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	type createResult struct {
		run *protocol.WorkflowRun
		err error
	}
	createDone := make(chan createResult, 1)
	go func() {
		run, createErr := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
			OwnerUserID:    "owner-node-cas",
			RoomID:         "room-node-cas",
			ConversationID: "conversation-node-cas",
		})
		createDone <- createResult{run: run, err: createErr}
	}()

	var request roomrealtime.ChatRequest
	select {
	case request = <-dispatchStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("workflow node dispatch did not start")
	}
	cancelled, err := service.CancelRun(ctx, request.InputOptions.Metadata["run_id"], protocol.CancelWorkflowRunRequest{
		OwnerUserID: "owner-node-cas",
		Reason:      "cancel while node dispatch is pending",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("cancelled node run = %+v", cancelled)
	}
	close(releaseDispatch)

	var created createResult
	select {
	case created = <-createDone:
	case <-time.After(5 * time.Second):
		t.Fatal("workflow create did not return after releasing node dispatch")
	}
	if !errors.Is(created.err, ErrRunConflict) ||
		!errors.Is(created.err, workflowstore.ErrRunTransitionConflict) ||
		created.run == nil ||
		created.run.Status != protocol.WorkflowRunStatusCancelled {
		t.Fatalf("late node dispatch failure = run:%+v err:%v", created.run, created.err)
	}
	stored, err := service.GetRun(ctx, "owner-node-cas", created.run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != protocol.WorkflowRunStatusCancelled ||
		stored.Execution == nil ||
		stored.Execution.Terminal == nil ||
		stored.Execution.Terminal.Kind != protocol.WorkflowRunTerminalKindControl ||
		len(stored.NodeRuns) != 1 ||
		stored.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		workflowRunEventCount(stored.Events, "run_cancelled") != 1 ||
		workflowRunEventCount(stored.Events, "node_dispatch_failed") != 0 {
		t.Fatalf("late node dispatch failure overwrote cancellation: %+v", stored)
	}
}

func TestCancelRunCancelsActiveChildWorkflowRuns(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 4, 11, 30, 0, 0, time.UTC)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	var stopped []string
	service.SetTaskStopper(func(_ context.Context, sessionKey string, taskID string) error {
		stopped = append(stopped, sessionKey+"\x00"+taskID)
		return nil
	})

	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-child-cancel",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "child-cancel-flow",
		Title:       "Child cancel flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "child-work", Title: "Child work", ExecutorType: protocol.WorkflowExecutorTypeAgent},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	service.scriptExecutor = func(_ context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		switch definition.WorkflowID {
		case child.WorkflowID:
			return workflowScriptResult{
				Pending: true,
				AgentCalls: []workflowScriptAgentCall{
					{
						Key:    "child:first",
						Prompt: "child work",
						Label:  "child work",
						Metadata: map[string]string{
							"node_key": "child-work",
						},
					},
				},
			}, nil
		default:
			return workflowScriptResult{
				Pending: true,
				WorkflowCalls: []workflowScriptWorkflowCall{
					{
						Key:        "child:flow",
						WorkflowID: child.WorkflowID,
						Label:      "child flow",
						Metadata: map[string]string{
							"node_key": "child-flow",
						},
					},
				},
			}, nil
		}
	}
	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-child-cancel",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-cancels-child-flow",
		Title:       "Parent cancels child flow",
		Nodes: []protocol.CreateWorkflowNodeRequest{
			{NodeKey: "child-flow", Title: "Child flow", ExecutorType: protocol.WorkflowExecutorTypeWorkflow},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, parent.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-child-cancel",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		GoalID:         "goal-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusRunning || len(room.requests) != 1 {
		t.Fatalf("parent run = %+v roomRequests=%d", run, len(room.requests))
	}
	var childNode protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow {
			childNode = candidate
			break
		}
	}
	childRunID := workflowNodeRunChildRunID(childNode)
	if childNode.NodeRunID == "" || childNode.Status != protocol.WorkflowNodeRunStatusRunning || childRunID == "" {
		t.Fatalf("parent child node = %+v", childNode)
	}
	childRun, err := service.GetRun(ctx, "owner-child-cancel", childRunID)
	if err != nil {
		t.Fatal(err)
	}
	if childRun.Status != protocol.WorkflowRunStatusRunning ||
		childRun.GoalID != "goal-1" ||
		workflowString(childRun.Input["parent_run_id"]) != run.RunID ||
		len(childRun.NodeRuns) != 1 {
		t.Fatalf("child run before cancel = %+v", childRun)
	}
	room.requests[0].EventObserver(ctx, protocol.EventMessage{
		EventType:  protocol.EventTypeMessage,
		SessionKey: childRun.SessionKey,
		Data: map[string]any{
			"metadata": map[string]any{
				"subtype": "task_started",
				"task_id": "task-child-active",
			},
		},
		Timestamp: time.Date(2026, 7, 4, 11, 31, 0, 0, time.UTC).UnixMilli(),
	})

	cancelled, err := service.CancelRun(ctx, run.RunID, protocol.CancelWorkflowRunRequest{
		OwnerUserID: "owner-child-cancel",
		Reason:      "stop parent and child",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.Status != protocol.WorkflowRunStatusCancelled ||
		len(cancelled.NodeRuns) != 1 ||
		cancelled.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled {
		t.Fatalf("cancelled parent run = %+v", cancelled)
	}
	childAfterCancel, err := service.GetRun(ctx, "owner-child-cancel", childRunID)
	if err != nil {
		t.Fatal(err)
	}
	if childAfterCancel.Status != protocol.WorkflowRunStatusCancelled ||
		len(childAfterCancel.NodeRuns) != 1 ||
		childAfterCancel.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusCancelled ||
		childAfterCancel.NodeRuns[0].TaskID != "task-child-active" {
		t.Fatalf("child run after parent cancel = %+v", childAfterCancel)
	}
	if len(stopped) != 1 || stopped[0] != childRun.SessionKey+"\x00task-child-active" {
		t.Fatalf("stopped tasks = %+v", stopped)
	}
	cancelEvent, ok := workflowRunEventByType(cancelled.Events, "run_cancelled")
	if !ok {
		t.Fatalf("parent cancel event missing: %+v", cancelled.Events)
	}
	childRunIDs, _ := cancelEvent.Payload["child_run_ids"].([]any)
	cancelledChildRunIDs, _ := cancelEvent.Payload["cancelled_child_run_ids"].([]any)
	if len(childRunIDs) != 1 || childRunIDs[0] != childRunID ||
		len(cancelledChildRunIDs) != 1 || cancelledChildRunIDs[0] != childRunID {
		t.Fatalf("parent cancel child payload = %+v", cancelEvent.Payload)
	}
	if _, err := service.ResumeAllActiveRuns(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests after parent/child cancel recovery = %d, want 1", len(room.requests))
	}
}

func TestStopWorkflowRunTasksRecordsStopErrors(t *testing.T) {
	ctx := context.Background()
	service := NewService(nil)
	service.SetTaskStopper(func(_ context.Context, _ string, _ string) error {
		return errors.New("runtime offline")
	})

	result := service.stopWorkflowRunTasks(ctx, protocol.WorkflowRun{
		SessionKey: "room:group:conversation-1",
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "node-run-1",
				Status:    protocol.WorkflowNodeRunStatusRunning,
				TaskID:    "task-1",
			},
		},
	})
	if len(result.StoppedTaskIDs) != 0 ||
		len(result.Errors) != 1 ||
		result.Errors[0]["task_id"] != "task-1" ||
		result.Errors[0]["error"] != "runtime offline" {
		t.Fatalf("stop result = %+v", result)
	}
}

func twoStepResumeScript(firstKey string, secondKey string) workflowScriptExecutor {
	return func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		results := workflowCompletedHelperResults(run)
		first, firstDone := results[firstKey]
		if !firstDone {
			return workflowScriptResult{
				Pending: true,
				AgentCalls: []workflowScriptAgentCall{
					{
						Key:    firstKey,
						Prompt: "discover",
						Label:  "discover",
						Metadata: map[string]string{
							"node_key":    "discover",
							"node_run_id": nodeRunIDForNodeKey(run.NodeRuns, "discover"),
						},
					},
				},
			}, nil
		}
		firstResult, _ := first.(map[string]any)
		if _, secondDone := results[secondKey]; !secondDone {
			return workflowScriptResult{
				Pending: true,
				AgentCalls: []workflowScriptAgentCall{
					{
						Key:    secondKey,
						Prompt: "write " + workflowString(firstResult["summary"]),
						Label:  "write",
					},
				},
			}, nil
		}
		return workflowScriptResult{Value: map[string]any{"status": "succeeded"}}, nil
	}
}

func humanCheckpointResumeScript(checkpointKey string) workflowScriptExecutor {
	return func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		state := workflowScriptState(run)
		checkpoints, _ := workflowMap(state["__human_checkpoints"])
		checkpoint, _ := workflowMap(checkpoints[checkpointKey])
		if workflowString(checkpoint["status"]) == "resumed" {
			response, _ := workflowMap(checkpoint["response"])
			return workflowScriptResult{
				Value: map[string]any{
					"status":  "succeeded",
					"summary": workflowString(response["note"]),
				},
				State: state,
			}, nil
		}
		state = map[string]any{
			"__human_checkpoints": map[string]any{
				checkpointKey: map[string]any{
					"status":     "waiting",
					"prompt":     "Approve continuation",
					"label":      "approval",
					"checkpoint": "approval",
					"phase":      "Review",
					"schema": map[string]any{
						"type":       "object",
						"required":   []any{"note"},
						"properties": map[string]any{"note": map[string]any{"type": "string"}},
					},
				},
			},
		}
		return workflowScriptResult{
			Pending: true,
			State:   state,
			HumanCalls: []workflowScriptHumanCall{
				{
					Key:        checkpointKey,
					Prompt:     "Approve continuation",
					Label:      "approval",
					Checkpoint: "approval",
					Phase:      "Review",
					Schema: map[string]any{
						"type":       "object",
						"required":   []any{"note"},
						"properties": map[string]any{"note": map[string]any{"type": "string"}},
					},
				},
			},
		}, nil
	}
}

func roomDispatchScript(callKey string) workflowScriptExecutor {
	return func(_ context.Context, _ protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		if result, ok := workflowCompletedHelperResults(run)[callKey]; ok {
			value, _ := result.(map[string]any)
			return workflowScriptResult{
				Value: map[string]any{
					"status":  "succeeded",
					"summary": workflowString(value["summary"]),
				},
			}, nil
		}
		return workflowScriptResult{
			Pending: true,
			RoomCalls: []workflowScriptRoomCall{
				{
					Key:        callKey,
					Prompt:     "Synthesize Room evidence",
					Label:      "synthesis",
					Checkpoint: "synthesis",
					Phase:      "Synthesis",
					Metadata: map[string]string{
						"node_key": "synthesis",
					},
				},
			},
		}, nil
	}
}

func workflowRunListContainsNodeRunCount(runs []protocol.WorkflowRun, runID string, count int) bool {
	for _, run := range runs {
		if run.RunID == runID && len(run.NodeRuns) == count {
			return true
		}
	}
	return false
}

func workflowRunListOnlyHasIDs(runs []protocol.WorkflowRun, runIDs ...string) bool {
	return len(runs) == len(runIDs) && workflowRunListHasIDs(runs, runIDs...)
}

func workflowRunListHasIDs(runs []protocol.WorkflowRun, runIDs ...string) bool {
	seen := map[string]struct{}{}
	for _, run := range runs {
		seen[run.RunID] = struct{}{}
	}
	for _, runID := range runIDs {
		if _, exists := seen[runID]; !exists {
			return false
		}
	}
	return true
}

func workflowNodeRunByCallKey(nodeRuns []protocol.WorkflowNodeRun, callKey string) (protocol.WorkflowNodeRun, bool) {
	for _, nodeRun := range nodeRuns {
		if workflowString(nodeRun.Input["workflow_call_key"]) == callKey ||
			workflowString(nodeRun.Input["call_key"]) == callKey {
			return nodeRun, true
		}
	}
	return protocol.WorkflowNodeRun{}, false
}

func workflowRunEventByType(events []protocol.WorkflowEvent, eventType string) (protocol.WorkflowEvent, bool) {
	for _, event := range events {
		if event.EventType == eventType {
			return event, true
		}
	}
	return protocol.WorkflowEvent{}, false
}

func workflowRunEventCount(events []protocol.WorkflowEvent, eventType string) int {
	count := 0
	for _, event := range events {
		if event.EventType == eventType {
			count++
		}
	}
	return count
}

func TestLatestWorkflowRunPhaseUsesMostRecentScriptPhase(t *testing.T) {
	run := protocol.WorkflowRun{
		Events: []protocol.WorkflowEvent{
			{
				Payload: map[string]any{
					"phases": []any{"Scope"},
				},
			},
			{
				Payload: map[string]any{
					"checkpoints": []any{
						map[string]any{"name": "Ignored", "data": map[string]any{}},
						map[string]any{"name": "Verify", "data": map[string]any{"type": "phase"}},
					},
				},
			},
		},
	}
	if phase := latestWorkflowRunPhase(run); phase != "Verify" {
		t.Fatalf("latest phase = %q", phase)
	}
}

func TestWorkflowRunWithRecoverySummarizesLatestAttemptsAndActions(t *testing.T) {
	run := protocol.WorkflowRun{
		RunID:  "run-recovery",
		Status: protocol.WorkflowRunStatusRunning,
		Events: []protocol.WorkflowEvent{
			{Payload: map[string]any{"phases": []any{"Analyze"}}},
			{Payload: map[string]any{"phases": []any{"Verify"}}},
		},
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-verify-old",
				NodeKey:      "verify",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Input:        map[string]any{"call_key": "agent:verify"},
				Output:       map[string]any{"patch": map[string]any{"summary": "stale"}},
			},
			{
				NodeRunID:    "node-verify-latest",
				NodeKey:      "verify",
				Attempt:      2,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Input:        map[string]any{"call_key": "agent:verify", "phase": "Verify", "agent_type": "code-modernization:legacy-analyst"},
				Output:       map[string]any{"patch": map[string]any{"summary": "latest failure"}},
				Error:        "verify failed",
			},
			{
				NodeRunID:    "node-agent",
				NodeKey:      "agent",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusRunning,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				TaskID:       "task-1",
				Input:        map[string]any{"phase": "Dispatch", "agent_type": "general-purpose"},
			},
			{
				NodeRunID:    "node-child",
				NodeKey:      "child",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusPending,
				ExecutorType: protocol.WorkflowExecutorTypeWorkflow,
				Input:        map[string]any{"phase": "Child flow", "agent_type": "workflow-coordinator"},
				Output:       map[string]any{"child_workflow_id": "wf-child"},
			},
		},
	}

	decorated := workflowRunWithRecovery(run)
	if decorated.LatestPhase != "Verify" {
		t.Fatalf("latest phase = %q", decorated.LatestPhase)
	}
	if decorated.Progress == nil {
		t.Fatal("expected progress")
	}
	if decorated.Progress.NodeCount != 3 ||
		decorated.Progress.NodeRunCount != 4 ||
		decorated.Progress.ActiveNodeCount != 2 ||
		decorated.Progress.CompletedNodeCount != 1 ||
		decorated.Progress.FailedNodeCount != 1 ||
		decorated.Progress.RetryableNodeCount != 1 {
		t.Fatalf("progress = %+v", decorated.Progress)
	}
	if decorated.Recovery == nil {
		t.Fatal("expected recovery")
	}
	if decorated.Recovery.State != "retryable_node" || decorated.Recovery.NextAction != "retry_workflow_node" {
		t.Fatalf("recovery = %+v", decorated.Recovery)
	}
	completed := decorated.CompletedResults["agent:verify"]
	value, _ := completed.Value.(map[string]any)
	if completed.CallKey != "agent:verify" ||
		completed.NodeRunID != "node-verify-latest" ||
		completed.NodeKey != "verify" ||
		completed.Attempt != 2 ||
		completed.Status != protocol.WorkflowNodeRunStatusFailed ||
		completed.ExecutorType != protocol.WorkflowExecutorTypeAgent ||
		completed.Error != "verify failed" ||
		workflowString(value["summary"]) != "latest failure" ||
		workflowString(value["status"]) != "failed" {
		t.Fatalf("completed results = %+v value=%+v", decorated.CompletedResults, value)
	}
	if !decorated.Recovery.CanRetry || !decorated.Recovery.CanRedispatchActive || !decorated.Recovery.CanPause || !decorated.Recovery.CanCancel {
		t.Fatalf("recovery capabilities = %+v", decorated.Recovery)
	}
	if got := strings.Join(decorated.Recovery.RetryableNodeRunIDs, ","); got != "node-verify-latest" {
		t.Fatalf("retryable node ids = %q", got)
	}
	if got := strings.Join(decorated.Recovery.ActiveNodeRunIDs, ","); got != "node-agent,node-child" {
		t.Fatalf("active node ids = %q", got)
	}
	if got := strings.Join(decorated.Recovery.RedispatchActiveNodeRunIDs, ","); got != "node-agent" {
		t.Fatalf("redispatch node ids = %q", got)
	}
	if action := workflowRunSuggestedActionByName(decorated.Recovery.SuggestedActions, "retry_workflow_node"); action == nil ||
		action.NodeRunID != "node-verify-latest" ||
		workflowString(action.Args["node_run_id"]) != "node-verify-latest" ||
		action.Phase != "Verify" ||
		action.AgentType != "code-modernization:legacy-analyst" {
		t.Fatalf("retry action = %+v", action)
	}
	if action := workflowRunSuggestedActionByName(decorated.Recovery.SuggestedActions, "wait_for_active_nodes"); action == nil ||
		strings.Join(action.ActiveNodeRunIDs, ",") != "node-agent,node-child" ||
		len(action.NodeContexts) != 2 ||
		action.NodeContexts[0].AgentType != "general-purpose" ||
		action.NodeContexts[1].Phase != "Child flow" {
		t.Fatalf("wait action = %+v", action)
	}
	if action := workflowRunSuggestedActionByName(decorated.Recovery.SuggestedActions, "redispatch_active_nodes"); action == nil ||
		action.Args["redispatch_active"] != true ||
		strings.Join(action.NodeRunIDs, ",") != "node-agent" ||
		len(action.NodeContexts) != 1 ||
		action.NodeContexts[0].Phase != "Dispatch" {
		t.Fatalf("redispatch action = %+v", action)
	}
}

func TestWorkflowRunWithRecoveryProjectsDefinitionProvenance(t *testing.T) {
	definition := protocol.WorkflowDefinition{
		WorkflowID:     "wf-claude-trace",
		Name:           "release-orchestrator",
		Title:          "Release orchestrator",
		CommandName:    "release-orchestrator",
		CommandEnabled: true,
		Status:         protocol.WorkflowDefinitionStatusActive,
		Script:         "await agent({ prompt: 'ship it' })",
		Metadata: map[string]any{
			"source":             "file",
			"file_source_type":   "claude_project_run_trace",
			"file_path":          "/Users/test/.claude/workflows/release.js",
			"trace_path":         "/Users/test/.claude/projects/nexus/workflows/run-claude.json",
			"source_script_path": "/Users/test/.claude/workflows/release.js",
			"capabilities":       []any{"agent", "parallel", "resume"},
			"phases": []any{
				map[string]any{"title": "Research", "detail": "Inspect current release state"},
				map[string]any{"title": "Verify"},
			},
			"claude_run_trace": map[string]any{
				"run_id":           "claude-run-1",
				"workflow_name":    "Release orchestrator",
				"status":           "completed",
				"script_path":      "/Users/test/.claude/workflows/release.js",
				"agent_count":      2,
				"total_tool_calls": 7,
				"subagents": map[string]any{
					"directory":            "/Users/test/.claude/subagents/workflows/claude-run-1",
					"agent_count":          2,
					"transcript_count":     2,
					"tool_use_event_count": 5,
					"agent_types":          map[string]any{"general-purpose": 1, "verification": 1},
					"agents": []any{
						map[string]any{"agent_id": "agent-a", "agent_type": "general-purpose"},
					},
				},
			},
		},
	}
	run := protocol.WorkflowRun{
		RunID:      "run-release",
		WorkflowID: "wf-claude-trace",
		Input: map[string]any{
			"command_name": "release-orchestrator",
			"script_path":  "/Users/test/.claude/workflows/release.js",
		},
		Decision: workflowRunDecisionWithDefinitionSnapshot(map[string]any{"reason": "test"}, definition),
		Status:   protocol.WorkflowRunStatusRunning,
	}

	decorated := workflowRunWithRecovery(run)
	if decorated.Provenance == nil {
		t.Fatal("expected workflow provenance")
	}
	if decorated.Provenance.WorkflowID != "wf-claude-trace" ||
		decorated.Provenance.CommandName != "release-orchestrator" ||
		decorated.Provenance.DefinitionSource != "file" ||
		decorated.Provenance.FileSourceType != "claude_project_run_trace" ||
		decorated.Provenance.ScriptPath != "/Users/test/.claude/workflows/release.js" ||
		decorated.Provenance.TracePath != "/Users/test/.claude/projects/nexus/workflows/run-claude.json" {
		t.Fatalf("provenance = %+v", decorated.Provenance)
	}
	if strings.Join(decorated.Provenance.Capabilities, ",") != "agent,parallel,resume" ||
		len(decorated.Provenance.Phases) != 2 ||
		decorated.Provenance.Phases[0].Title != "Research" {
		t.Fatalf("provenance runtime contract = %+v", decorated.Provenance)
	}
	if decorated.Provenance.ClaudeTrace == nil ||
		decorated.Provenance.ClaudeTrace.RunID != "claude-run-1" ||
		decorated.Provenance.SubagentCount != 2 ||
		decorated.Provenance.TranscriptCount != 2 ||
		decorated.Provenance.ToolUseEventCount != 5 ||
		len(decorated.Provenance.ClaudeTrace.Subagents.Agents) != 1 {
		t.Fatalf("claude trace provenance = %+v", decorated.Provenance.ClaudeTrace)
	}
	eventProvenance := workflowRunEventProvenance(decorated.Provenance)
	if eventProvenance == nil ||
		eventProvenance.ClaudeTrace == nil ||
		eventProvenance.ClaudeTrace.Subagents == nil ||
		len(eventProvenance.ClaudeTrace.Subagents.Agents) != 0 ||
		eventProvenance.SubagentCount != 2 {
		t.Fatalf("event provenance should keep summary and omit agent list: %+v", eventProvenance)
	}
	if _, exposed := decorated.Provenance.ClaudeTrace.Subagents.AgentTypes["general-purpose"]; !exposed {
		t.Fatalf("agent types missing from provenance: %+v", decorated.Provenance.ClaudeTrace.Subagents.AgentTypes)
	}
}

func TestWorkflowRunWithRecoverySummarizesWaitingHumanCheckpoint(t *testing.T) {
	run := protocol.WorkflowRun{
		RunID:  "run-human",
		Status: protocol.WorkflowRunStatusPaused,
		Events: []protocol.WorkflowEvent{
			{
				EventType: "script_waiting_for_human",
				Payload: map[string]any{
					"human_calls": []any{
						map[string]any{
							"key":        "approve",
							"checkpoint": "Approval",
							"phase":      "Review",
							"schema": map[string]any{
								"type":     "object",
								"required": []any{"approved"},
								"properties": map[string]any{
									"approved": map[string]any{
										"type":        "boolean",
										"title":       "Approved",
										"description": "Approve continuation",
									},
									"mode": map[string]any{
										"enum": []any{"ship", "hold"},
									},
								},
							},
						},
					},
					"state": map[string]any{
						"__human_checkpoints": map[string]any{
							"approve": map[string]any{
								"status": "waiting",
								"schema": map[string]any{
									"type":     "object",
									"required": []any{"approved"},
									"properties": map[string]any{
										"approved": map[string]any{
											"type":        "boolean",
											"title":       "Approved",
											"description": "Approve continuation",
										},
										"mode": map[string]any{
											"enum": []any{"ship", "hold"},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	decorated := workflowRunWithRecovery(run)
	if decorated.Recovery == nil {
		t.Fatal("expected recovery")
	}
	if decorated.Recovery.State != "waiting_for_human" ||
		decorated.Recovery.NextAction != "resume_workflow" ||
		!decorated.Recovery.CanResume {
		t.Fatalf("recovery = %+v", decorated.Recovery)
	}
	schema, _ := workflowMap(decorated.Recovery.WaitingHumanCheckpoint["schema"])
	if workflowString(decorated.Recovery.WaitingHumanCheckpoint["key"]) != "approve" ||
		workflowString(schema["type"]) != "object" {
		t.Fatalf("waiting human checkpoint = %+v", decorated.Recovery.WaitingHumanCheckpoint)
	}
	action := workflowRunSuggestedActionByName(decorated.Recovery.SuggestedActions, "resume_human_checkpoint")
	if action == nil ||
		action.CheckpointKey != "approve" ||
		action.Checkpoint != "Approval" ||
		action.Phase != "Review" ||
		workflowString(action.Args["checkpoint_key"]) != "approve" {
		t.Fatalf("human action = %+v", action)
	}
	if workflowString(action.ResponseSchema["type"]) != "object" ||
		len(action.ResponseFields) != 2 ||
		action.ResponseFields[0].Key != "approved" ||
		action.ResponseFields[0].Type != "boolean" ||
		!action.ResponseFields[0].Required ||
		action.ResponseFields[0].Title != "Approved" ||
		action.ResponseFields[0].Description != "Approve continuation" ||
		action.ResponseFields[1].Key != "mode" ||
		action.ResponseFields[1].Type != "string" ||
		strings.Join(action.ResponseFields[1].Enum, ",") != "ship,hold" {
		t.Fatalf("human action response fields = schema=%+v fields=%+v", action.ResponseSchema, action.ResponseFields)
	}
}

func TestServiceDecoratesWorkflowRunsWithRecovery(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC)

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "recovery-flow",
		Title:       "Recovery flow",
		Script:      "return { status: 'pending' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.repo.CreateRun(ctx,
		protocol.WorkflowRun{
			RunID:       "run-service-recovery",
			WorkflowID:  definition.WorkflowID,
			OwnerUserID: "owner-1",
			Status:      protocol.WorkflowRunStatusRunning,
			CreatedAt:   now,
			UpdatedAt:   now,
		},
		protocol.WorkflowEvent{
			EventID:   "event-service-recovery",
			RunID:     "run-service-recovery",
			EventType: "script_yielded",
			Payload:   map[string]any{"phases": []any{"Inspect"}},
			CreatedAt: now,
		},
		[]protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-service-failed",
				RunID:        "run-service-recovery",
				NodeKey:      "inspect",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				CreatedAt:    now,
				UpdatedAt:    now,
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	item, err := service.GetRun(ctx, "owner-1", "run-service-recovery")
	if err != nil {
		t.Fatal(err)
	}
	if item.LatestPhase != "Inspect" || item.Progress == nil || item.Progress.RetryableNodeCount != 1 ||
		item.Recovery == nil || item.Recovery.NextAction != "retry_workflow_node" {
		t.Fatalf("decorated run = %+v", item)
	}
	list, err := service.ListRuns(ctx, "owner-1", workflowstore.RunFilter{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Items) == 0 || list.Items[0].Recovery == nil || list.Items[0].Progress == nil {
		t.Fatalf("decorated list = %+v", list.Items)
	}
}

func workflowRunSuggestedActionByName(items []protocol.WorkflowRunSuggestedAction, name string) *protocol.WorkflowRunSuggestedAction {
	for index := range items {
		if items[index].Action == name {
			return &items[index]
		}
	}
	return nil
}

func TestExecuteWorkflowScriptWithNodeYieldsAndResumesAgentCalls(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-js",
		Name:       "js-flow",
		Title:      "JS flow",
		Script: `export const meta = { name: "js-flow" };
phase("Scope");
log("starting");
const first = await agent("discover " + args, {
  label: "discovery",
  metadata: {
    node_key: "discovery",
    evidence: { paths: ["README.md"], required: true },
  },
});
const work = await parallel([
  () => agent("write " + first.summary, { label: "write", phase: "Work", schema: { type: "object" }, metadata: { node_key: "write" } }),
  () => agent("verify " + first.summary, { label: "verify", agentType: "worker", phase: "Work", metadata: { node_key: "verify" } }),
], { concurrency: 2 });
await checkpoint("done", { calls: work.length });
const summary = work.map(item => item.summary).join("|");
artifact("markdown", "Synthesis", summary, { nodeKey: "write" });
artifact({ kind: "uri", title: "Run log", uri: "file://workflow-log.md" });
return { status: "succeeded", summary };`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-js",
		Input: map[string]any{
			"args":   "release notes",
			"prompt": "release notes",
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 {
		t.Fatalf("agent calls = %+v", result.AgentCalls)
	}
	firstKey := result.AgentCalls[0].Key
	if firstKey == "" || result.AgentCalls[0].Prompt != "discover release notes" ||
		result.AgentCalls[0].Metadata["node_key"] != "discovery" {
		t.Fatalf("agent calls = %+v", result.AgentCalls)
	}
	evidence, _ := workflowMap(result.AgentCalls[0].StructuredMetadata["evidence"])
	paths, _ := evidence["paths"].([]any)
	if len(paths) != 1 || workflowString(paths[0]) != "README.md" || evidence["required"] != true {
		t.Fatalf("structured metadata = %+v", result.AgentCalls[0].StructuredMetadata)
	}
	if len(result.Checkpoints) != 1 || result.Checkpoints[0].Name != "Scope" {
		t.Fatalf("checkpoints = %+v", result.Checkpoints)
	}
	if phases := workflowScriptPhaseNames(result.Checkpoints); len(phases) != 1 || phases[0] != "Scope" {
		t.Fatalf("phases = %+v", phases)
	}
	if len(result.Logs) != 1 || result.Logs[0].Message != "starting" {
		t.Fatalf("logs = %+v", result.Logs)
	}

	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID: "nr-discovery",
			NodeKey:   "discovery",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": firstKey},
			Output:    map[string]any{"content": `{"summary":"facts"}`},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 2 {
		t.Fatalf("resumed agent calls = %+v", result.AgentCalls)
	}
	secondKeys := map[string]string{}
	for _, call := range result.AgentCalls {
		secondKeys[call.Label] = call.Key
	}
	if result.AgentCalls[0].Prompt != "write facts" ||
		result.AgentCalls[0].Phase != "Work" ||
		result.AgentCalls[0].Schema["type"] != "object" ||
		result.AgentCalls[1].Prompt != "verify facts" ||
		result.AgentCalls[1].AgentType != "worker" {
		t.Fatalf("resumed agent calls = %+v", result.AgentCalls)
	}

	run.NodeRuns = append(run.NodeRuns,
		protocol.WorkflowNodeRun{
			NodeRunID: "nr-write",
			NodeKey:   "write",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": secondKeys["write"]},
			Output:    map[string]any{"patch": map[string]any{"summary": "draft"}},
		},
		protocol.WorkflowNodeRun{
			NodeRunID: "nr-verify",
			NodeKey:   "verify",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": secondKeys["verify"]},
			Output:    map[string]any{"patch": map[string]any{"summary": "checked"}},
		},
	)
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending || len(result.AgentCalls) != 0 || !ok || value["summary"] != "draft|checked" {
		t.Fatalf("completed result = %+v", result)
	}
	if len(result.Checkpoints) != 2 || result.Checkpoints[1].Name != "done" {
		t.Fatalf("completed checkpoints = %+v", result.Checkpoints)
	}
	if len(result.Artifacts) != 2 ||
		result.Artifacts[0].Kind != "markdown" ||
		result.Artifacts[0].Title != "Synthesis" ||
		result.Artifacts[0].Content != "draft|checked" ||
		result.Artifacts[0].NodeKey != "write" ||
		result.Artifacts[1].URI != "file://workflow-log.md" {
		t.Fatalf("completed artifacts = %+v", result.Artifacts)
	}
}

func TestExecuteWorkflowScriptWithNodeReturnsPartialResultOnError(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-js-failure",
		Name:       "js-failure-flow",
		Title:      "JS failure flow",
		Script: `phase("Scan");
log("scan started");
state("cursor", { phase: "scan", index: 2 });
artifact("markdown", "Crash notes", "partial evidence");
await checkpoint("before-crash", { count: 2 });
throw new Error("scan crashed after partial evidence");`,
	}

	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-js-failure"})
	if err == nil || !strings.Contains(err.Error(), "scan crashed after partial evidence") {
		t.Fatalf("script error = %v", err)
	}
	if len(result.Logs) != 1 || result.Logs[0].Message != "scan started" {
		t.Fatalf("partial logs = %+v", result.Logs)
	}
	if !result.StateCaptured {
		t.Fatalf("partial state was not marked captured: %+v", result)
	}
	if len(result.Checkpoints) != 2 ||
		result.Checkpoints[0].Name != "Scan" ||
		result.Checkpoints[1].Name != "before-crash" {
		t.Fatalf("partial checkpoints = %+v", result.Checkpoints)
	}
	cursor, _ := workflowMap(result.State["cursor"])
	if workflowString(cursor["phase"]) != "scan" || workflowString(cursor["index"]) != "2" {
		t.Fatalf("partial state = %+v", result.State)
	}
	if len(result.Artifacts) != 1 ||
		result.Artifacts[0].Kind != "markdown" ||
		result.Artifacts[0].Title != "Crash notes" ||
		result.Artifacts[0].Content != "partial evidence" {
		t.Fatalf("partial artifacts = %+v", result.Artifacts)
	}
}

func TestExecuteWorkflowScriptWithNodePreservesCapturedEmptyState(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	result, err := executeWorkflowScriptWithNode(
		context.Background(),
		protocol.WorkflowDefinition{
			WorkflowID: "wf-js-empty-state",
			Name:       "js-empty-state-flow",
			Title:      "JS empty state flow",
			Script:     `state("cursor", undefined); return "cleared";`,
		},
		protocol.WorkflowRun{
			RunID: "run-js-empty-state",
			Execution: &protocol.WorkflowRunExecutionSnapshot{
				Version: workflowRunExecutionSnapshotVersion,
				Script: protocol.WorkflowRunScriptSnapshot{
					Status:        protocol.WorkflowRunScriptStatusYielded,
					Attempt:       1,
					State:         map[string]any{"cursor": "old"},
					StateCaptured: true,
				},
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if !result.StateCaptured || result.State == nil || len(result.State) != 0 {
		t.Fatalf("captured empty state = %#v", result)
	}
	legacyState := workflowScriptState(protocol.WorkflowRun{Events: []protocol.WorkflowEvent{
		{EventType: "script_yielded", Payload: map[string]any{"state": map[string]any{"cursor": "old"}}},
		{EventType: "script_yielded", Payload: map[string]any{"state": map[string]any{}}},
	}})
	if legacyState == nil || len(legacyState) != 0 {
		t.Fatalf("legacy explicit empty state = %#v", legacyState)
	}
}

func TestExecuteWorkflowScriptAgentOptionsPopulateTargetMetadata(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-js-target",
		Name:       "js-target-flow",
		Title:      "JS target flow",
		Script: `return await agent("audit target", {
  label: "audit",
  targetAgentId: "agent-worker",
  targetAgentName: "Legacy Analyst",
  agentType: "legacy-analyst",
  taskType: "workflow_node",
  description: "Audit target subsystem",
  name: "Target audit",
  model: "sonnet",
  teamName: "modernization",
  outputFile: "audit.md",
  metadata: { node_key: "audit" },
})`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-js-target"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 {
		t.Fatalf("agent calls = %+v", result.AgentCalls)
	}
	call := result.AgentCalls[0]
	expectedMetadata := map[string]string{
		"node_key":          "audit",
		"target_agent_id":   "agent-worker",
		"target_agent_name": "Legacy Analyst",
		"agent_type":        "legacy-analyst",
		"task_type":         "workflow_node",
		"description":       "Audit target subsystem",
		"name":              "Target audit",
		"model":             "sonnet",
		"team_name":         "modernization",
		"output_file":       "audit.md",
	}
	for key, want := range expectedMetadata {
		if call.Metadata[key] != want {
			t.Fatalf("metadata[%s] = %q, want %q; call=%+v", key, call.Metadata[key], want, call)
		}
	}
	if call.AgentType != "legacy-analyst" {
		t.Fatalf("agent type = %q", call.AgentType)
	}
}

func TestExecuteWorkflowScriptWithNodeKeepsDuplicateAgentCallsDistinct(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-duplicate-agent",
		Name:       "duplicate-agent-flow",
		Title:      "Duplicate agent flow",
		Script: `const work = await parallel([
  () => agent("review the same file", { label: "review" }),
  () => agent("review the same file", { label: "review" }),
]);
return { status: "succeeded", summary: work.map(item => item.summary).join("|") };`,
	}
	run := protocol.WorkflowRun{RunID: "run-duplicate-agent"}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 2 {
		t.Fatalf("duplicate agent calls = %+v", result.AgentCalls)
	}
	firstKey := result.AgentCalls[0].Key
	secondKey := result.AgentCalls[1].Key
	if firstKey == "" || secondKey == "" || firstKey == secondKey {
		t.Fatalf("duplicate agent call keys = %q %q", firstKey, secondKey)
	}
	if !strings.HasPrefix(firstKey, "v2:") || !strings.HasPrefix(secondKey, "v3:") {
		t.Fatalf("duplicate agent call key versions = %q %q", firstKey, secondKey)
	}

	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID: "nr-first",
			NodeKey:   "review",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": firstKey},
			Output:    map[string]any{"patch": map[string]any{"summary": "first"}},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 || result.AgentCalls[0].Key != secondKey {
		t.Fatalf("duplicate agent resume calls = %+v", result.AgentCalls)
	}

	run.NodeRuns = append(run.NodeRuns, protocol.WorkflowNodeRun{
		NodeRunID: "nr-second",
		NodeKey:   "review",
		Status:    protocol.WorkflowNodeRunStatusSucceeded,
		Input:     map[string]any{"call_key": secondKey},
		Output:    map[string]any{"patch": map[string]any{"summary": "second"}},
	})
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending || !ok || value["summary"] != "first|second" {
		t.Fatalf("duplicate agent completed result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeUsesExplicitAgentKeysForResume(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-explicit-agent-key",
		Name:       "explicit-agent-key-flow",
		Title:      "Explicit agent key flow",
		Script: `const review = await agent("review " + input.topic, {
  key: "review",
  label: "review",
  phase: "Review",
  metadata: { node_key: "review", topic: input.topic },
});
return { status: "succeeded", summary: review.summary };`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-explicit-agent-key",
		Input: map[string]any{
			"topic": "initial prompt",
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 || result.AgentCalls[0].Key != "agent:review" {
		t.Fatalf("explicit agent key call = %+v", result.AgentCalls)
	}

	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID: "nr-review",
			NodeKey:   "review",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": "agent:review"},
			Output:    map[string]any{"patch": map[string]any{"summary": "stable result"}},
		},
	}
	run.Input["topic"] = "changed prompt"
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending || len(result.AgentCalls) != 0 || !ok || value["summary"] != "stable result" {
		t.Fatalf("explicit agent key resumed result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeKeepsDuplicateExplicitAgentKeysDistinct(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-duplicate-explicit-agent-key",
		Name:       "duplicate-explicit-agent-key-flow",
		Title:      "Duplicate explicit agent key flow",
		Script: `const work = await parallel([
  () => agent("review first", { key: "review", label: "first-review" }),
  () => agent("review second", { key: "review", label: "second-review" }),
]);
return { status: "succeeded", summary: work.map(item => item.summary).join("|") };`,
	}
	run := protocol.WorkflowRun{RunID: "run-duplicate-explicit-agent-key"}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending ||
		len(result.AgentCalls) != 2 ||
		result.AgentCalls[0].Key != "agent:review" ||
		result.AgentCalls[1].Key != "agent:review#2" {
		t.Fatalf("duplicate explicit agent keys = %+v", result.AgentCalls)
	}
}

func TestExecuteWorkflowScriptWithNodeRestoresWorkflowState(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-state",
		Name:       "state-flow",
		Title:      "State flow",
		Script: `let discovery = state("discovery_summary");
if (!discovery) {
  const first = await agent("discover " + input.topic, { key: "discover", label: "discover" });
  discovery = first.summary;
  state({
    discovery_summary: discovery,
    original_topic: input.topic,
  });
}
const verify = await agent("verify " + discovery + " for " + input.topic, { key: "verify", label: "verify" });
return {
  status: "succeeded",
  summary: state("discovery_summary") + "|" + verify.summary,
  original_topic: state("original_topic"),
};`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-state",
		Input: map[string]any{
			"topic": "initial",
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 || result.AgentCalls[0].Key != "agent:discover" || len(result.State) != 0 {
		t.Fatalf("initial state result = %+v", result)
	}

	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID: "nr-discover",
			NodeKey:   "discover",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": "agent:discover"},
			Output:    map[string]any{"patch": map[string]any{"summary": "facts"}},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending ||
		len(result.AgentCalls) != 1 ||
		result.AgentCalls[0].Key != "agent:verify" ||
		workflowString(result.State["discovery_summary"]) != "facts" ||
		workflowString(result.State["original_topic"]) != "initial" {
		t.Fatalf("yielded state result = %+v", result)
	}

	run.Input["topic"] = "changed"
	run.Events = []protocol.WorkflowEvent{
		{
			EventType: "script_yielded",
			Payload: map[string]any{
				"state": result.State,
			},
		},
	}
	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID: "nr-verify",
			NodeKey:   "verify",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": "agent:verify"},
			Output:    map[string]any{"patch": map[string]any{"summary": "checked"}},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending ||
		len(result.AgentCalls) != 0 ||
		!ok ||
		value["summary"] != "facts|checked" ||
		value["original_topic"] != "initial" {
		t.Fatalf("restored state result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeWaitsForHumanCheckpoint(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-human-checkpoint",
		Name:       "human-checkpoint-flow",
		Title:      "Human checkpoint flow",
		Script: `phase("Review");
const approval = await human("Approve " + input.topic, {
  key: "approval",
  label: "approval",
  phase: "Review",
  schema: { type: "object", properties: { note: { type: "string" } } },
  metadata: { topic: input.topic },
});
state("approval_note", approval.note || String(approval));
return { status: "succeeded", summary: state("approval_note") };`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-human-checkpoint",
		Input: map[string]any{
			"topic": "release",
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending ||
		len(result.HumanCalls) != 1 ||
		result.HumanCalls[0].Key != "human:approval" ||
		result.HumanCalls[0].Prompt != "Approve release" ||
		workflowString(result.HumanCalls[0].Schema["type"]) != "object" {
		t.Fatalf("human checkpoint result = %+v", result)
	}
	checkpoints, _ := workflowMap(result.State["__human_checkpoints"])
	approval, _ := workflowMap(checkpoints["human:approval"])
	schema, _ := workflowMap(approval["schema"])
	if workflowString(approval["status"]) != "waiting" ||
		workflowString(approval["prompt"]) != "Approve release" ||
		workflowString(schema["type"]) != "object" {
		t.Fatalf("human checkpoint state = %+v", result.State)
	}

	approval["status"] = "resumed"
	approval["response"] = map[string]any{"note": "ship it"}
	run.Events = []protocol.WorkflowEvent{
		{
			EventType: "run_resumed",
			Payload: map[string]any{
				"state": result.State,
			},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending ||
		len(result.HumanCalls) != 0 ||
		!ok ||
		value["summary"] != "ship it" ||
		workflowString(result.State["approval_note"]) != "ship it" {
		t.Fatalf("resumed human checkpoint result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeCapturesRoomCalls(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-room-call",
		Name:       "room-call-flow",
		Title:      "Room call flow",
		Script: `const synthesis = await room("Synthesize " + input.topic, {
  key: "synthesis",
  label: "synthesis",
  checkpoint: "synthesis",
  phase: "Synthesis",
  metadata: { node_key: "synthesis" },
});
return { status: "succeeded", summary: synthesis.summary };`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-room-call",
		Input: map[string]any{
			"topic": "workflow evidence",
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending ||
		len(result.RoomCalls) != 1 ||
		len(result.AgentCalls) != 0 ||
		result.RoomCalls[0].Key != "room:synthesis" ||
		result.RoomCalls[0].Prompt != "Synthesize workflow evidence" ||
		result.RoomCalls[0].Metadata["node_key"] != "synthesis" {
		t.Fatalf("room call result = %+v", result)
	}

	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID:    "nr-synthesis",
			NodeKey:      "synthesis",
			Status:       protocol.WorkflowNodeRunStatusSucceeded,
			ExecutorType: protocol.WorkflowExecutorTypeRoom,
			Input:        map[string]any{"call_key": "room:synthesis"},
			Output:       map[string]any{"patch": map[string]any{"summary": "merged"}},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending ||
		len(result.RoomCalls) != 0 ||
		!ok ||
		value["summary"] != "merged" {
		t.Fatalf("resumed room call result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeCapturesToolCalls(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-tool-call",
		Name:       "tool-call-flow",
		Title:      "Tool call flow",
		Script: `const result = await tool("nexus_room.publish_public_message", {
  content: "Tool says " + input.topic,
}, {
  key: "publish",
  label: "publish",
  checkpoint: "tool:publish",
  phase: "Notify",
  retry: { maxAttempts: 2 },
  metadata: { node_key: "publish", audience: "room" },
});
const cached = completedResults["tool:publish"] || {};
const legacy = completed_agent_results["tool:publish"] || {};
return {
  status: "succeeded",
  summary: result.structured_content.message,
  executor_type: cached.executor_type,
  node_key: cached.node_key,
  generic_marker: cached.__nexus_workflow_result === true,
  legacy_marker: legacy.__nexus_workflow_agent_result === true,
};`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-tool-call",
		Input: map[string]any{
			"topic": "workflow",
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending ||
		len(result.ToolCalls) != 1 ||
		len(result.AgentCalls) != 0 ||
		len(result.RoomCalls) != 0 {
		t.Fatalf("tool call result = %+v", result)
	}
	call := result.ToolCalls[0]
	if call.Key != "tool:publish" ||
		call.Server != "nexus_room" ||
		call.Name != "publish_public_message" ||
		call.Label != "publish" ||
		call.Checkpoint != "tool:publish" ||
		call.Phase != "Notify" ||
		workflowString(call.Arguments["content"]) != "Tool says workflow" ||
		call.Metadata["node_key"] != "publish" ||
		call.Metadata["audience"] != "room" ||
		workflowScriptBudgetInt(call.Retry["maxAttempts"]) != 2 {
		t.Fatalf("tool call = %+v", call)
	}

	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID:    "nr-publish",
			NodeKey:      "publish",
			Attempt:      1,
			Status:       protocol.WorkflowNodeRunStatusSucceeded,
			ExecutorType: protocol.WorkflowExecutorTypeTool,
			Input:        map[string]any{"call_key": "tool:publish"},
			Output: map[string]any{
				"patch": map[string]any{
					"structured_content": map[string]any{"message": "published"},
				},
			},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending ||
		len(result.ToolCalls) != 0 ||
		!ok ||
		value["summary"] != "published" ||
		value["executor_type"] != string(protocol.WorkflowExecutorTypeTool) ||
		value["node_key"] != "publish" ||
		value["generic_marker"] != true ||
		value["legacy_marker"] != true {
		t.Fatalf("resumed tool call result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeExposesGoalBudget(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-budget",
		Name:       "budget-flow",
		Title:      "Budget flow",
		Script: `return {
  status: "succeeded",
  total: budget.total,
  used: budget.used,
  remaining: budget.remaining(),
};`,
	}
	run := protocol.WorkflowRun{
		RunID: "run-budget",
		Input: map[string]any{
			"goal_budget": map[string]any{
				"total": int64(100),
				"used":  int64(45),
			},
		},
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	if result.Pending || !ok ||
		workflowScriptBudgetInt(value["total"]) != 100 ||
		workflowScriptBudgetInt(value["used"]) != 45 ||
		workflowScriptBudgetInt(value["remaining"]) != 55 {
		t.Fatalf("budget result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodePipelinePreservesOriginalForExpandedItems(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-pipeline-original",
		Name:       "pipeline-original-flow",
		Title:      "Pipeline original flow",
		Script: `const result = await pipeline(
  [
    { id: "alpha", values: [1, 2] },
    { id: "beta", values: [3] },
  ],
  item => item.values.map(value => ({ value })),
  (child, original, index) => ({ ...child, source: original.id, index }),
);
return { status: "succeeded", result };`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-pipeline-original"})
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	items, _ := value["result"].([]any)
	if result.Pending || !ok || len(items) != 3 {
		t.Fatalf("pipeline result = %+v", result)
	}
	first, _ := items[0].(map[string]any)
	second, _ := items[1].(map[string]any)
	third, _ := items[2].(map[string]any)
	if workflowString(first["source"]) != "alpha" ||
		workflowString(second["source"]) != "alpha" ||
		workflowString(third["source"]) != "beta" ||
		workflowScriptBudgetInt(third["index"]) != 2 {
		t.Fatalf("pipeline items = %+v", items)
	}
}

func TestDefaultScriptBindsDiscoveryCallToDefaultNodeRun(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	script := DefaultScript("default-flow", "Default workflow")
	for _, snippet := range []string{
		`phase("Discovery");`,
		`phase("Parallel work");`,
		`phase("Synthesis");`,
		`const synthesis = await room`,
		`key: "discovery"`,
		`key: "node:" + (task.label ?? "workflow-node")`,
		`key: "synthesis"`,
		`phase: "Discovery"`,
		`phase: "Parallel work"`,
		`phase: "Synthesis"`,
	} {
		if !strings.Contains(script, snippet) {
			t.Fatalf("default script missing phase snippet %q:\n%s", snippet, script)
		}
	}
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-default",
		Name:       "default-flow",
		Title:      "Default flow",
		Script:     script,
	}
	run := protocol.WorkflowRun{
		RunID:      "run-default",
		WorkflowID: "wf-default",
		Input:      map[string]any{"prompt": "ship workflow parity"},
		NodeRuns: []protocol.WorkflowNodeRun{
			{
				NodeRunID: "nr-discovery",
				NodeKey:   "discovery",
				Status:    protocol.WorkflowNodeRunStatusPending,
			},
		},
	}

	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 {
		t.Fatalf("default script agent calls = %+v", result.AgentCalls)
	}
	if len(result.Checkpoints) != 1 || result.Checkpoints[0].Name != "Discovery" {
		t.Fatalf("default script phase checkpoints = %+v", result.Checkpoints)
	}
	phaseData, _ := workflowMap(result.Checkpoints[0].Data)
	if phaseData["type"] != "phase" {
		t.Fatalf("default script phase checkpoint data = %+v", result.Checkpoints[0])
	}
	call := result.AgentCalls[0]
	if call.Key != "agent:discovery" ||
		call.Label != "discovery" ||
		call.Phase != "Discovery" ||
		call.Checkpoint != "discovery" ||
		call.Metadata["node_key"] != "discovery" ||
		call.Metadata["node_run_id"] != "nr-discovery" {
		t.Fatalf("default discovery call = %+v", call)
	}
}

func TestExecuteWorkflowScriptWithNodeCapturesWorkflowCalls(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-parent",
		Name:       "parent-flow",
		Title:      "Parent flow",
		Script: `phase("Research");
return await Workflow({
  key: "research-child",
  name: "/deep-research",
  args: { question: "workflow parity" },
  label: "research-child",
  checkpoint: "child:research",
  phase: "Research",
  retry: { maxAttempts: 3 },
  metadata: { node_key: "research-child" },
});`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-parent"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.WorkflowCalls) != 1 || len(result.AgentCalls) != 0 {
		t.Fatalf("workflow call result = %+v", result)
	}
	call := result.WorkflowCalls[0]
	args, _ := workflowMap(call.Args)
	if call.Key != "workflow:research-child" ||
		call.Name != "deep-research" ||
		call.WorkflowID != "" ||
		call.Label != "research-child" ||
		call.Checkpoint != "child:research" ||
		call.Phase != "Research" ||
		workflowScriptBudgetInt(call.Retry["maxAttempts"]) != 3 ||
		workflowString(args["question"]) != "workflow parity" ||
		call.Metadata["node_key"] != "research-child" {
		t.Fatalf("workflow call = %+v", call)
	}
	if len(result.Checkpoints) != 1 || result.Checkpoints[0].Name != "Research" {
		t.Fatalf("workflow call checkpoints = %+v", result.Checkpoints)
	}
}

func TestExecuteWorkflowScriptWithNodeCapturesWorkflowResumeFromRunID(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-parent-resume-child",
		Name:       "parent-resume-child-flow",
		Title:      "Parent resume child flow",
		Script: `return await Workflow({
  resumeFromRunId: "run-child-existing",
  key: "resume-child",
  label: "resume-child",
  checkpoint: "child:resume",
  phase: "Recovery",
});`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-parent-resume-child"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.WorkflowCalls) != 1 {
		t.Fatalf("resumeFromRunId workflow call result = %+v", result)
	}
	call := result.WorkflowCalls[0]
	if call.Key != "workflow:resume-child" ||
		call.Name != "" ||
		call.WorkflowID != "" ||
		call.ResumeFromRunID != "run-child-existing" ||
		call.Label != "resume-child" ||
		call.Checkpoint != "child:resume" ||
		call.Phase != "Recovery" {
		t.Fatalf("resumeFromRunId workflow call = %+v", call)
	}
}

func TestExecuteWorkflowScriptWithNodeCapturesWorkflowScriptPath(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-parent-script-path",
		Name:       "parent-script-path-flow",
		Title:      "Parent script path flow",
		Script: `return await Workflow({
  scriptPath: "${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js",
  args: { system: "billing" },
  label: "harden",
  checkpoint: "child:harden",
  phase: "Security",
});`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-parent-script-path"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.WorkflowCalls) != 1 {
		t.Fatalf("scriptPath workflow call result = %+v", result)
	}
	call := result.WorkflowCalls[0]
	args, _ := workflowMap(call.Args)
	if call.Name != "" ||
		call.WorkflowID != "" ||
		call.ScriptPath != "${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js" ||
		call.Label != "harden" ||
		call.Checkpoint != "child:harden" ||
		call.Phase != "Security" ||
		workflowString(args["system"]) != "billing" ||
		call.Key == "" {
		t.Fatalf("scriptPath workflow call = %+v", call)
	}
}

func TestExecuteWorkflowScriptWithNodeCapturesSlashCommandCalls(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-command-parent",
		Name:       "command-parent-flow",
		Title:      "Command parent flow",
		Script: `phase("Command");
return await slash("/modernize-harden", { path: "web/src" }, {
  key: "modernize",
  label: "modernize",
  checkpoint: "command:modernize",
  phase: "Command",
  retry: { maxAttempts: 2 },
  metadata: {
    node_key: "modernize",
    target_agent_name: "Reviewer",
  },
});`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-command-parent"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.WorkflowCalls) != 1 || len(result.AgentCalls) != 0 {
		t.Fatalf("slash command call result = %+v", result)
	}
	call := result.WorkflowCalls[0]
	args, _ := workflowMap(call.Args)
	if call.Key != "workflow:modernize" ||
		call.Name != "modernize-harden" ||
		call.WorkflowID != "" ||
		call.Label != "modernize" ||
		call.Checkpoint != "command:modernize" ||
		call.Phase != "Command" ||
		workflowScriptBudgetInt(call.Retry["maxAttempts"]) != 2 ||
		workflowString(args["path"]) != "web/src" ||
		call.Metadata["node_key"] != "modernize" ||
		call.Metadata["target_agent_name"] != "Reviewer" ||
		call.Metadata["workflow_invocation"] != "slash_command" ||
		call.Metadata["workflow_command_name"] != "modernize-harden" ||
		call.Metadata["slash_command"] != "/modernize-harden" {
		t.Fatalf("slash command workflow call = %+v", call)
	}
	if len(result.Checkpoints) != 1 || result.Checkpoints[0].Name != "Command" {
		t.Fatalf("slash command checkpoints = %+v", result.Checkpoints)
	}
}

func TestCreateRunDispatchesWorkflowCallAndResumesParent(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 12, 0, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "child-flow",
		Title:       "Child flow",
		Script: `return {
  status: "succeeded",
  summary: "child " + args.topic,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-flow",
		Title:       "Parent flow",
		Script: `const child = await Workflow({
  name: "/child-flow",
  args: { topic: "recovery" },
  label: "child-flow",
  phase: "Delegate",
  metadata: { node_key: "child-flow" },
});
return {
  status: "succeeded",
  summary: "parent got " + child.summary,
  child_run_id: child.child_run_id,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded || run.Summary != "parent got child recovery" || len(room.requests) != 0 {
		t.Fatalf("workflow-call run = %+v", run)
	}
	event, ok := workflowRunEventByType(run.Events, "script_yielded")
	if !ok {
		t.Fatalf("script_yielded event missing: %+v", run.Events)
	}
	calls, _ := event.Payload["workflow_calls"].([]any)
	if len(calls) != 1 {
		t.Fatalf("workflow_calls payload = %+v", event.Payload["workflow_calls"])
	}
	call, _ := calls[0].(map[string]any)
	args, _ := workflowMap(call["args"])
	if workflowString(call["key"]) == "" ||
		workflowString(call["workflow_id"]) != "" ||
		workflowString(call["name"]) != "child-flow" ||
		workflowString(call["label"]) != "child-flow" ||
		workflowString(call["phase"]) != "Delegate" ||
		workflowString(args["topic"]) != "recovery" {
		t.Fatalf("workflow call event payload = %+v", call)
	}
	var nodeRun protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow && workflowString(candidate.Output["child_run_id"]) != "" {
			nodeRun = candidate
			break
		}
	}
	if nodeRun.NodeRunID == "" {
		t.Fatalf("workflow child node run missing: %+v", run.NodeRuns)
	}
	if nodeRun.ExecutorType != protocol.WorkflowExecutorTypeWorkflow ||
		nodeRun.Status != protocol.WorkflowNodeRunStatusSucceeded ||
		workflowNodeRunCallKey(nodeRun) == "" ||
		workflowString(nodeRun.Output["child_run_id"]) == "" ||
		workflowString(nodeRun.Output["child_workflow_id"]) != child.WorkflowID ||
		workflowString(nodeRun.Output["summary"]) != "child recovery" {
		t.Fatalf("workflow child node run = %+v", nodeRun)
	}
	childRun, err := service.GetRun(ctx, "owner-1", workflowString(nodeRun.Output["child_run_id"]))
	if err != nil {
		t.Fatal(err)
	}
	childArgs, _ := workflowMap(childRun.Input["args"])
	if childRun.Status != protocol.WorkflowRunStatusSucceeded ||
		childRun.WorkflowID != child.WorkflowID ||
		workflowString(childRun.Input["trigger"]) != "workflow_child" ||
		workflowString(childRun.Input["parent_run_id"]) != run.RunID ||
		workflowString(childRun.Input["parent_node_run_id"]) != nodeRun.NodeRunID ||
		workflowString(childArgs["topic"]) != "recovery" {
		t.Fatalf("child run = %+v", childRun)
	}
	if _, ok := workflowRunEventByType(run.Events, "workflow_child_run_completed"); !ok {
		t.Fatalf("workflow_child_run_completed event missing: %+v", run.Events)
	}
}

func TestCreateRunDispatchesWorkflowScriptPathChild(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 12, 30, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	workflowDir := filepath.Join(t.TempDir(), "workflows")
	if err := os.MkdirAll(workflowDir, 0o700); err != nil {
		t.Fatal(err)
	}
	childScriptPath := filepath.Join(workflowDir, "child-file.js")
	if err := os.WriteFile(childScriptPath, []byte(`export const meta = { name: "child-file-flow" }
return { status: "succeeded", summary: "file child " + args.topic };`), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{workflowDir})

	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-script-path-child",
		Title:       "Parent scriptPath child",
		Script: `const child = await Workflow({
  scriptPath: "${CLAUDE_PLUGIN_ROOT}/workflows/child-file.js",
  args: { topic: "handoff" },
  label: "file-child",
});
return {
  status: "succeeded",
  summary: child.summary,
  child_run_id: child.child_run_id,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, parent.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded || run.Summary != "file child handoff" {
		t.Fatalf("scriptPath child parent run = %+v", run)
	}
	var nodeRun protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow && workflowString(candidate.Output["child_run_id"]) != "" {
			nodeRun = candidate
			break
		}
	}
	if nodeRun.NodeRunID == "" ||
		workflowString(nodeRun.Input["script_path"]) != "${CLAUDE_PLUGIN_ROOT}/workflows/child-file.js" ||
		workflowString(nodeRun.Output["script_path"]) != "${CLAUDE_PLUGIN_ROOT}/workflows/child-file.js" {
		t.Fatalf("scriptPath child node run = %+v", nodeRun)
	}
	childRun, err := service.GetRun(ctx, "owner-1", workflowString(nodeRun.Output["child_run_id"]))
	if err != nil {
		t.Fatal(err)
	}
	childArgs, _ := workflowMap(childRun.Input["args"])
	if childRun.WorkflowID == "" ||
		childRun.Input["script_path"] != "${CLAUDE_PLUGIN_ROOT}/workflows/child-file.js" ||
		workflowString(childArgs["topic"]) != "handoff" {
		t.Fatalf("scriptPath child run = %+v", childRun)
	}
}

func TestResumeWorkflowChildCallReusesExistingChildRun(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 22, 10, 0, 0, 0, time.UTC)
	service.nowFn = func() time.Time { return now }
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "reuse-child-flow",
		Title:       "Reuse child flow",
		Script: `return {
  status: "succeeded",
  summary: "duplicate child should not run",
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-reuses-child-flow",
		Title:       "Parent reuses child flow",
		Script:      `return await Workflow({ name: "/reuse-child-flow" });`,
	})
	if err != nil {
		t.Fatal(err)
	}
	childCall := workflowScriptWorkflowCall{
		Key:        "workflow:reuse-child",
		Name:       "/reuse-child-flow",
		Label:      "reuse-child",
		Checkpoint: "child:reuse",
		Phase:      "Delegate",
	}
	parentRun := protocol.WorkflowRun{
		RunID:          "parent-run-reuse",
		WorkflowID:     parent.WorkflowID,
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
		Status:         protocol.WorkflowRunStatusRunning,
		Input:          map[string]any{"prompt": "recover existing child"},
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	parentNodeRun := workflowNodeRunWithWorkflowCallInput(protocol.WorkflowNodeRun{
		NodeRunID: "parent-node-run-reuse",
		RunID:     parentRun.RunID,
		NodeKey:   "reuse-child",
		Attempt:   1,
		Status:    protocol.WorkflowNodeRunStatusRunning,
		CreatedAt: now,
		UpdatedAt: now,
	}, childCall)
	if _, err := service.repo.CreateRun(ctx, parentRun, protocol.WorkflowEvent{
		EventID:   "event-parent-created",
		RunID:     parentRun.RunID,
		EventType: "run_created",
		Message:   "parent run created",
		CreatedAt: now,
	}, []protocol.WorkflowNodeRun{parentNodeRun}); err != nil {
		t.Fatal(err)
	}
	existingChildRun := protocol.WorkflowRun{
		RunID:          "existing-child-run",
		WorkflowID:     child.WorkflowID,
		OwnerUserID:    "owner-1",
		RoomID:         parentRun.RoomID,
		ConversationID: parentRun.ConversationID,
		SessionKey:     parentRun.SessionKey,
		Status:         protocol.WorkflowRunStatusRunning,
		Input:          workflowChildRunInput(parentRun, parentNodeRun, childCall),
		CreatedAt:      now.Add(time.Second),
		UpdatedAt:      now.Add(time.Second),
	}
	if _, err := service.repo.CreateRun(ctx, existingChildRun, protocol.WorkflowEvent{
		EventID:   "event-child-created",
		RunID:     existingChildRun.RunID,
		EventType: "run_created",
		Message:   "existing child run created",
		CreatedAt: existingChildRun.CreatedAt,
	}, nil); err != nil {
		t.Fatal(err)
	}
	service.scriptExecutor = func(_ context.Context, definition protocol.WorkflowDefinition, _ protocol.WorkflowRun) (workflowScriptResult, error) {
		if definition.WorkflowID != parent.WorkflowID {
			return workflowScriptResult{
				Value: map[string]any{"status": "succeeded", "summary": "duplicate child should not run"},
			}, nil
		}
		return workflowScriptResult{
			Pending:       true,
			WorkflowCalls: []workflowScriptWorkflowCall{childCall},
		}, nil
	}
	notifier := &fakeWorkflowChangeNotifier{}
	service.SetChangeNotifier(notifier)

	resumed, err := service.ResumeRun(ctx, parentRun.RunID, protocol.ResumeWorkflowRunRequest{
		OwnerUserID:      "owner-1",
		Reason:           "recover child startup after lost parent write",
		RedispatchActive: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resumed == nil {
		t.Fatal("resumed run is nil")
	}
	childRuns, err := service.ListRuns(ctx, "owner-1", workflowstore.RunFilter{
		WorkflowID:     child.WorkflowID,
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Limit:          10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(childRuns.Items) != 1 || childRuns.Items[0].RunID != existingChildRun.RunID {
		t.Fatalf("child runs after redispatch = %+v", childRuns.Items)
	}
	updatedNodeRun, ok := findWorkflowNodeRunByID(resumed.NodeRuns, parentNodeRun.NodeRunID)
	if !ok ||
		updatedNodeRun.Status != protocol.WorkflowNodeRunStatusRunning ||
		workflowString(updatedNodeRun.Output["child_run_id"]) != existingChildRun.RunID ||
		workflowString(updatedNodeRun.Output["child_workflow_id"]) != child.WorkflowID ||
		updatedNodeRun.Output["child_run_reused"] != true ||
		workflowString(updatedNodeRun.Output["child_run_reuse_reason"]) != "parent_node_run_identity" {
		t.Fatalf("updated parent node run = %+v", updatedNodeRun)
	}
	startedEvent, ok := workflowRunEventByType(resumed.Events, "workflow_child_run_started")
	if !ok ||
		workflowString(startedEvent.Payload["child_run_id"]) != existingChildRun.RunID ||
		startedEvent.Payload["child_run_reused"] != true ||
		workflowString(startedEvent.Payload["child_run_reuse_reason"]) != "parent_node_run_identity" {
		t.Fatalf("reused child start event = %+v ok=%v", startedEvent, ok)
	}
	var changedEvent protocol.WorkflowChangeEvent
	for _, event := range notifier.events {
		if event.Action == "workflow_child_run_started" {
			changedEvent = event
			break
		}
	}
	if changedEvent.Action == "" ||
		changedEvent.ChildRunID != existingChildRun.RunID ||
		changedEvent.ChildWorkflowID != child.WorkflowID ||
		changedEvent.ChildStatus != protocol.WorkflowRunStatusRunning ||
		!changedEvent.ChildRunReused ||
		changedEvent.ChildRunReuseReason != "parent_node_run_identity" {
		t.Fatalf("workflow change child reuse evidence missing: %+v events=%+v", changedEvent, notifier.events)
	}
}

func TestCreateRunExecutesToolCallAndResumesParent(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 13, 0, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	var toolRequests []ToolRequest
	service.SetToolRunner(func(_ context.Context, request ToolRequest) (ToolResponse, error) {
		toolRequests = append(toolRequests, request)
		return ToolResponse{
			Server: request.Server,
			Name:   request.Name,
			StructuredContent: map[string]any{
				"message": "tool processed " + workflowString(request.Arguments["topic"]),
			},
		}, nil
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "tool-parent-flow",
		Title:       "Tool parent flow",
		Script: `const result = await tool({
  server: "nexus_fake",
  name: "echo",
  arguments: { topic: input.topic },
  key: "echo",
  label: "echo",
  phase: "Tool",
  retry: { maxAttempts: 2 },
  metadata: { node_key: "echo" },
});
return {
  status: "succeeded",
  summary: result.structured_content.message,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	sessionKey := protocol.BuildRoomSharedSessionKey("conversation-1")
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     sessionKey,
		Input: map[string]any{
			"topic":                "workflow",
			"agent_id":             "agent-host",
			"source_context_label": "Workflow Room",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded ||
		run.Summary != "tool processed workflow" ||
		len(room.requests) != 0 ||
		len(toolRequests) != 1 {
		t.Fatalf("tool run = %+v roomRequests=%d toolRequests=%+v", run, len(room.requests), toolRequests)
	}
	request := toolRequests[0]
	if request.OwnerUserID != "owner-1" ||
		request.CurrentAgentID != "agent-host" ||
		request.SessionKey != sessionKey ||
		request.RoomID != "room-1" ||
		request.ConversationID != "conversation-1" ||
		request.SourceContextLabel != "Workflow Room" ||
		request.WorkflowID != definition.WorkflowID ||
		request.RunID != run.RunID ||
		request.NodeRunID == "" ||
		request.NodeKey != "echo" ||
		request.Server != "nexus_fake" ||
		request.Name != "echo" ||
		workflowString(request.Arguments["topic"]) != "workflow" {
		t.Fatalf("tool request = %+v", request)
	}
	event, ok := workflowRunEventByType(run.Events, "script_yielded")
	if !ok {
		t.Fatalf("script_yielded event missing: %+v", run.Events)
	}
	calls, _ := event.Payload["tool_calls"].([]any)
	if len(calls) != 1 {
		t.Fatalf("tool_calls payload = %+v", event.Payload["tool_calls"])
	}
	call, _ := workflowMap(calls[0])
	if workflowString(call["key"]) != "tool:echo" ||
		workflowString(call["server"]) != "nexus_fake" ||
		workflowString(call["name"]) != "echo" ||
		workflowString(call["label"]) != "echo" ||
		workflowString(call["phase"]) != "Tool" {
		t.Fatalf("tool call event payload = %+v", call)
	}
	var nodeRun protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeTool {
			nodeRun = candidate
			break
		}
	}
	patch, _ := workflowMap(nodeRun.Output["patch"])
	structured, _ := workflowMap(patch["structured_content"])
	if nodeRun.NodeRunID == "" ||
		nodeRun.Status != protocol.WorkflowNodeRunStatusSucceeded ||
		nodeRun.ExecutorRef != "nexus_fake.echo" ||
		workflowNodeRunCallKey(nodeRun) != "tool:echo" ||
		workflowString(nodeRun.Input["tool_server"]) != "nexus_fake" ||
		workflowString(nodeRun.Input["tool_name"]) != "echo" ||
		workflowString(structured["message"]) != "tool processed workflow" {
		t.Fatalf("tool node run = %+v", nodeRun)
	}
	if _, ok := workflowRunEventByType(run.Events, "workflow_tool_call_started"); !ok {
		t.Fatalf("workflow_tool_call_started event missing: %+v", run.Events)
	}
	if _, ok := workflowRunEventByType(run.Events, "workflow_tool_call_succeeded"); !ok {
		t.Fatalf("workflow_tool_call_succeeded event missing: %+v", run.Events)
	}
}

func TestWorkflowToolCallAutoRetryRunsToolAgain(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 13, 20, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	service.SetRoomRunner(&fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	})
	callCount := 0
	service.SetToolRunner(func(_ context.Context, request ToolRequest) (ToolResponse, error) {
		callCount++
		if callCount == 1 {
			return ToolResponse{Server: request.Server, Name: request.Name}, errors.New("temporary tool failure")
		}
		return ToolResponse{
			Server: request.Server,
			Name:   request.Name,
			StructuredContent: map[string]any{
				"message": "recovered",
			},
		}, nil
	})
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "tool-retry-flow",
		Title:       "Tool retry flow",
		Script: `const result = await tool({
  server: "nexus_fake",
  name: "unstable",
  arguments: { topic: input.topic },
  key: "unstable",
  label: "unstable",
  retry: { maxAttempts: 2 },
  metadata: { node_key: "unstable" },
});
return {
  status: "succeeded",
  summary: result.structured_content.message,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
		Input: map[string]any{
			"topic":    "retry",
			"agent_id": "agent-host",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if callCount != 2 ||
		run.Status != protocol.WorkflowRunStatusSucceeded ||
		run.Summary != "recovered" {
		t.Fatalf("retried tool run = %+v callCount=%d", run, callCount)
	}
	var failedAttempt protocol.WorkflowNodeRun
	var succeededAttempt protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType != protocol.WorkflowExecutorTypeTool {
			continue
		}
		switch candidate.Attempt {
		case 1:
			failedAttempt = candidate
		case 2:
			succeededAttempt = candidate
		}
	}
	if failedAttempt.NodeRunID == "" ||
		failedAttempt.Status != protocol.WorkflowNodeRunStatusFailed ||
		failedAttempt.Error != "temporary tool failure" ||
		succeededAttempt.NodeRunID == "" ||
		succeededAttempt.Status != protocol.WorkflowNodeRunStatusSucceeded ||
		workflowNodeRunCallKey(succeededAttempt) != workflowNodeRunCallKey(failedAttempt) {
		t.Fatalf("tool retry node runs = %+v", run.NodeRuns)
	}
	retryRequest, _ := workflowMap(succeededAttempt.Input["retry_request"])
	if workflowString(retryRequest["retry_of_node_run_id"]) != failedAttempt.NodeRunID {
		t.Fatalf("retry request = %+v", succeededAttempt.Input)
	}
	if _, ok := workflowRunEventByType(run.Events, "workflow_tool_call_failed"); !ok {
		t.Fatalf("workflow_tool_call_failed event missing: %+v", run.Events)
	}
	if _, ok := workflowRunEventByType(run.Events, "workflow_tool_call_succeeded"); !ok {
		t.Fatalf("workflow_tool_call_succeeded event missing: %+v", run.Events)
	}
}

func TestCreateRunLetsParentRecoverFailedWorkflowCall(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 12, 20, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "failing-child-flow",
		Title:       "Failing child flow",
		Script: `return {
  status: "failed",
  summary: "child failed " + args.topic,
  error: "missing evidence",
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-recovers-child-flow",
		Title:       "Parent recovers child flow",
		Script: `const child = await Workflow({
  name: "/failing-child-flow",
  args: { topic: "evidence" },
  label: "child-flow",
  metadata: { node_key: "child-flow" },
}).catch(error => error.workflowAgentValue);
return {
  status: "succeeded",
  summary: "parent recovered " + child.child_run_id + " " + child.summary,
  child_status: child.status,
  child_run_id: child.child_run_id,
  child_workflow_id: child.child_workflow_id,
  child_error: child.error,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, parent.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded ||
		!strings.Contains(run.Summary, "parent recovered") ||
		!strings.Contains(run.Summary, "child failed evidence") ||
		len(room.requests) != 0 {
		t.Fatalf("parent recovery run = %+v", run)
	}
	var childNode protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow {
			childNode = candidate
			break
		}
	}
	if childNode.NodeRunID == "" ||
		childNode.Status != protocol.WorkflowNodeRunStatusFailed ||
		childNode.Error != "missing evidence" ||
		workflowString(childNode.Output["child_run_id"]) == "" ||
		workflowString(childNode.Output["child_workflow_id"]) != child.WorkflowID ||
		workflowString(childNode.Output["summary"]) != "child failed evidence" {
		t.Fatalf("failed child node = %+v", childNode)
	}
	completedEvent, ok := workflowRunEventByType(run.Events, "script_completed")
	if !ok {
		t.Fatalf("script_completed event missing: %+v", run.Events)
	}
	value, _ := workflowMap(completedEvent.Payload["value"])
	if workflowString(value["child_status"]) != "failed" ||
		workflowString(value["child_run_id"]) != workflowString(childNode.Output["child_run_id"]) ||
		workflowString(value["child_workflow_id"]) != child.WorkflowID ||
		workflowString(value["child_error"]) != "missing evidence" {
		t.Fatalf("parent completion value missing child evidence: %+v", completedEvent.Payload["value"])
	}
	if _, ok := workflowRunEventByType(run.Events, "workflow_child_run_completed"); !ok {
		t.Fatalf("workflow_child_run_completed event missing: %+v", run.Events)
	}
}

func TestRetryWorkflowNodeRunRestartsChildWorkflow(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 12, 40, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "retry-child-flow",
		Title:       "Retry child flow",
		Script: `return {
  status: "failed",
  summary: "child failed " + args.topic,
  error: "missing evidence",
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-retries-child-flow",
		Title:       "Parent retries child flow",
		Script: `const child = await Workflow({
  name: "/retry-child-flow",
  args: { topic: "retry" },
  label: "child-flow",
  checkpoint: "child:retry",
  phase: "Delegate",
  metadata: { node_key: "child-flow" },
});
return {
  status: "succeeded",
  summary: "parent got " + child.summary,
  child_run_id: child.child_run_id,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, parent.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusFailed || len(room.requests) != 0 {
		t.Fatalf("initial parent run = %+v roomRequests=%d", run, len(room.requests))
	}
	var failedChildNode protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow {
			failedChildNode = candidate
			break
		}
	}
	firstChildRunID := workflowString(failedChildNode.Output["child_run_id"])
	if failedChildNode.NodeRunID == "" ||
		failedChildNode.Status != protocol.WorkflowNodeRunStatusFailed ||
		workflowString(failedChildNode.Input["workflow_name"]) != "retry-child-flow" ||
		workflowString(failedChildNode.Input["checkpoint"]) != "child:retry" ||
		workflowString(failedChildNode.Input["phase"]) != "Delegate" ||
		firstChildRunID == "" {
		t.Fatalf("failed child node = %+v", failedChildNode)
	}

	successScript := `return {
  status: "succeeded",
  summary: "child recovered " + args.topic,
};`
	if _, err := service.UpdateDefinition(ctx, child.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Script:      &successScript,
	}); err != nil {
		t.Fatal(err)
	}

	retriedRun, err := service.RetryNodeRun(ctx, run.RunID, failedChildNode.NodeRunID, protocol.RetryWorkflowNodeRunRequest{
		OwnerUserID: "owner-1",
		Reason:      "retry child workflow",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 0 {
		t.Fatalf("workflow child retry should not dispatch Room agent request: %d", len(room.requests))
	}
	if retriedRun.Status != protocol.WorkflowRunStatusSucceeded ||
		retriedRun.Summary != "parent got child recovered retry" {
		t.Fatalf("retried parent run = %+v", retriedRun)
	}
	var retryChildNode protocol.WorkflowNodeRun
	for _, candidate := range retriedRun.NodeRuns {
		if candidate.ExecutorType == protocol.WorkflowExecutorTypeWorkflow && candidate.Attempt == 2 {
			retryChildNode = candidate
			break
		}
	}
	secondChildRunID := workflowString(retryChildNode.Output["child_run_id"])
	if retryChildNode.NodeRunID == "" ||
		retryChildNode.Status != protocol.WorkflowNodeRunStatusSucceeded ||
		workflowNodeRunCallKey(retryChildNode) != workflowNodeRunCallKey(failedChildNode) ||
		secondChildRunID == "" ||
		secondChildRunID == firstChildRunID ||
		workflowString(retryChildNode.Output["summary"]) != "child recovered retry" {
		t.Fatalf("retry child node = %+v", retryChildNode)
	}
	childRun, err := service.GetRun(ctx, "owner-1", secondChildRunID)
	if err != nil {
		t.Fatal(err)
	}
	retryRequest, _ := workflowMap(childRun.Input["retry_request"])
	if childRun.Status != protocol.WorkflowRunStatusSucceeded ||
		workflowString(childRun.Input["parent_node_run_id"]) != retryChildNode.NodeRunID ||
		workflowString(childRun.Input["retry_of_node_run_id"]) != failedChildNode.NodeRunID ||
		workflowString(retryRequest["retry_of_node_run_id"]) != failedChildNode.NodeRunID ||
		workflowString(retryRequest["reason"]) != "retry child workflow" {
		t.Fatalf("retry child run input = %+v", childRun.Input)
	}
	foundRetryChildEvent := false
	for _, event := range retriedRun.Events {
		if event.EventType == "workflow_child_run_completed" &&
			workflowString(event.Payload["node_run_id"]) == retryChildNode.NodeRunID &&
			workflowString(event.Payload["retry_of_node_run_id"]) == failedChildNode.NodeRunID &&
			workflowString(event.Payload["redispatch_source"]) == "retry" {
			foundRetryChildEvent = true
			break
		}
	}
	if !foundRetryChildEvent {
		t.Fatalf("workflow child retry completion event missing: %+v", retriedRun.Events)
	}
}

func TestWorkflowCallAutoRetryRestartsChildWorkflow(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 13, 0, 0, 0, time.UTC)
	}
	service.scriptExecutor = executeWorkflowScriptWithNode
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	child, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "auto-retry-child-flow",
		Title:       "Auto retry child flow",
		Script: `if (input.retry_request) {
  return {
    status: "succeeded",
    summary: "child recovered " + args.topic,
  };
}
return {
  status: "failed",
  summary: "child failed " + args.topic,
  error: "try again",
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	parent, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "parent-auto-retries-child-flow",
		Title:       "Parent auto retries child flow",
		Script: `const child = await Workflow({
  key: "child-flow",
  name: "/auto-retry-child-flow",
  args: { topic: "auto" },
  label: "child-flow",
  checkpoint: "child:auto",
  phase: "Delegate",
  metadata: { node_key: "child-flow" },
  retry: { maxAttempts: 2 },
});
return {
  status: "succeeded",
  summary: "parent got " + child.summary,
  child_run_id: child.child_run_id,
};`,
	})
	if err != nil {
		t.Fatal(err)
	}
	run, err := service.CreateRun(ctx, parent.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(room.requests) != 0 {
		t.Fatalf("workflow child auto retry should not dispatch Room agent request: %d", len(room.requests))
	}
	if run.Status != protocol.WorkflowRunStatusSucceeded ||
		run.Summary != "parent got child recovered auto" {
		t.Fatalf("auto retried parent run = %+v", run)
	}
	var firstAttempt protocol.WorkflowNodeRun
	var secondAttempt protocol.WorkflowNodeRun
	for _, candidate := range run.NodeRuns {
		if candidate.ExecutorType != protocol.WorkflowExecutorTypeWorkflow ||
			workflowNodeRunCallKey(candidate) != "workflow:child-flow" {
			continue
		}
		switch candidate.Attempt {
		case 1:
			firstAttempt = candidate
		case 2:
			secondAttempt = candidate
		}
	}
	firstChildRunID := workflowString(firstAttempt.Output["child_run_id"])
	secondChildRunID := workflowString(secondAttempt.Output["child_run_id"])
	firstRetry, _ := workflowMap(firstAttempt.Input["retry"])
	if firstAttempt.NodeRunID == "" ||
		firstAttempt.Status != protocol.WorkflowNodeRunStatusFailed ||
		workflowString(firstAttempt.Output["child_workflow_id"]) != child.WorkflowID ||
		workflowScriptBudgetInt(firstRetry["maxAttempts"]) != 2 ||
		firstChildRunID == "" {
		t.Fatalf("first child attempt = %+v", firstAttempt)
	}
	if secondAttempt.NodeRunID == "" ||
		secondAttempt.Status != protocol.WorkflowNodeRunStatusSucceeded ||
		workflowString(secondAttempt.Output["child_workflow_id"]) != child.WorkflowID ||
		workflowString(secondAttempt.Output["summary"]) != "child recovered auto" ||
		secondChildRunID == "" ||
		secondChildRunID == firstChildRunID {
		t.Fatalf("second child attempt = %+v", secondAttempt)
	}
	secondChildRun, err := service.GetRun(ctx, "owner-1", secondChildRunID)
	if err != nil {
		t.Fatal(err)
	}
	retryRequest, _ := workflowMap(secondChildRun.Input["retry_request"])
	if workflowString(secondChildRun.Input["retry_of_node_run_id"]) != firstAttempt.NodeRunID ||
		workflowString(retryRequest["retry_of_node_run_id"]) != firstAttempt.NodeRunID ||
		workflowString(retryRequest["reason"]) != "Automatic retry from workflow retry policy." {
		t.Fatalf("auto retry child input = %+v", secondChildRun.Input)
	}
	if workflowRunEventCount(run.Events, "node_retry_queued") != 1 {
		t.Fatalf("auto retry queued event missing: %+v", run.Events)
	}
	foundRetryChildEvent := false
	for _, event := range run.Events {
		if event.EventType == "workflow_child_run_completed" &&
			workflowString(event.Payload["node_run_id"]) == secondAttempt.NodeRunID &&
			workflowString(event.Payload["retry_of_node_run_id"]) == firstAttempt.NodeRunID &&
			workflowString(event.Payload["redispatch_source"]) == "retry" {
			foundRetryChildEvent = true
			break
		}
	}
	if !foundRetryChildEvent {
		t.Fatalf("auto retry child completion event missing: %+v", run.Events)
	}
}

func TestExecuteWorkflowScriptWithNodeDoesNotLetUserCatchSwallowPending(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-catch",
		Name:       "catch-flow",
		Title:      "Catch flow",
		Script: `const result = await agent("fetch source", { label: "fetch" }).catch(() => null);
return { status: "succeeded", summary: result ? "done" : "swallowed" };`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-catch"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 || result.AgentCalls[0].Label != "fetch" {
		t.Fatalf("pending catch result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeDoesNotLetThenCatchSwallowPending(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-then-catch",
		Name:       "then-catch-flow",
		Title:      "Then catch flow",
		Script: `const result = await agent("fetch source", { label: "fetch" })
  .then(value => ({ status: "resolved", value }))
  .catch(() => ({ status: "swallowed" }));
return { status: "succeeded", summary: result.status };`,
	}
	result, err := executeWorkflowScriptWithNode(ctx, definition, protocol.WorkflowRun{RunID: "run-then-catch"})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 1 || result.AgentCalls[0].Label != "fetch" {
		t.Fatalf("pending then catch result = %+v", result)
	}
}

func TestExecuteWorkflowScriptWithNodeRejectsTerminalAgentForUserCatch(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-terminal-catch",
		Name:       "terminal-catch-flow",
		Title:      "Terminal catch flow",
		Script: `const result = await agent("fetch source", { label: "fetch" })
  .then(value => ({ status: "resolved", value }))
  .catch(error => ({
    status: "recovered",
    nodeStatus: error.workflowAgentStatus,
    summary: error.workflowAgentValue?.summary || error.message,
  }));
return result;`,
	}

	for _, item := range []struct {
		status  protocol.WorkflowNodeRunStatus
		summary string
	}{
		{status: protocol.WorkflowNodeRunStatusFailed, summary: "source unavailable"},
		{status: protocol.WorkflowNodeRunStatusCancelled, summary: "source cancelled"},
		{status: protocol.WorkflowNodeRunStatusSkipped, summary: "source skipped"},
	} {
		run := protocol.WorkflowRun{RunID: "run-terminal-catch"}
		result, err := executeWorkflowScriptWithNode(ctx, definition, run)
		if err != nil {
			t.Fatal(err)
		}
		if !result.Pending || len(result.AgentCalls) != 1 {
			t.Fatalf("pending terminal catch result = %+v", result)
		}
		run.NodeRuns = []protocol.WorkflowNodeRun{
			{
				NodeRunID: "nr-fetch",
				NodeKey:   "fetch",
				Status:    item.status,
				Error:     "fetch " + string(item.status),
				Input:     map[string]any{"call_key": result.AgentCalls[0].Key},
				Output: map[string]any{
					"patch": map[string]any{"summary": item.summary},
				},
			},
		}
		result, err = executeWorkflowScriptWithNode(ctx, definition, run)
		if err != nil {
			t.Fatal(err)
		}
		value, ok := result.Value.(map[string]any)
		if result.Pending || !ok ||
			value["status"] != "recovered" ||
			value["nodeStatus"] != string(item.status) ||
			value["summary"] != item.summary {
			t.Fatalf("recovered %s catch result = %+v", item.status, result)
		}
	}
}

func TestExecuteWorkflowScriptWithNodeParallelFailFastFalseCollectsFailedAgent(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	definition := protocol.WorkflowDefinition{
		WorkflowID: "wf-parallel-fail-fast",
		Name:       "parallel-fail-fast-flow",
		Title:      "Parallel fail fast flow",
		Script: `const work = await parallel([
  () => agent("write report", { label: "write" }),
  () => agent("verify report", { label: "verify" }),
], { failFast: false });
const failed = work.filter(item => item?.status === "failed");
return { status: failed.length ? "needs_retry" : "succeeded", failed, work };`,
	}
	run := protocol.WorkflowRun{RunID: "run-parallel-fail-fast"}
	result, err := executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Pending || len(result.AgentCalls) != 2 {
		t.Fatalf("pending parallel result = %+v", result)
	}
	callKeys := map[string]string{}
	for _, call := range result.AgentCalls {
		callKeys[call.Label] = call.Key
	}
	run.NodeRuns = []protocol.WorkflowNodeRun{
		{
			NodeRunID: "nr-write",
			NodeKey:   "write",
			Status:    protocol.WorkflowNodeRunStatusSucceeded,
			Input:     map[string]any{"call_key": callKeys["write"]},
			Output: map[string]any{
				"patch": map[string]any{"status": "succeeded", "summary": "draft"},
			},
		},
		{
			NodeRunID: "nr-verify",
			NodeKey:   "verify",
			Status:    protocol.WorkflowNodeRunStatusFailed,
			Error:     "verification failed",
			Input:     map[string]any{"call_key": callKeys["verify"]},
			Output: map[string]any{
				"patch": map[string]any{"summary": "missing evidence"},
			},
		},
	}
	result, err = executeWorkflowScriptWithNode(ctx, definition, run)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := result.Value.(map[string]any)
	failed, _ := value["failed"].([]any)
	if result.Pending || !ok ||
		value["status"] != "needs_retry" ||
		len(failed) != 1 {
		t.Fatalf("completed parallel result = %+v", result)
	}
	failedItem, _ := failed[0].(map[string]any)
	if failedItem["status"] != "failed" || failedItem["summary"] != "missing evidence" {
		t.Fatalf("failed parallel item = %+v", failedItem)
	}
}

func TestListCommandsSyncsClaudeWorkflowFiles(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 3, 19, 0, 0, 0, time.UTC)
	}
	dir := t.TempDir()
	script := `export const meta = {
  name: 'deep-research',
  description: 'Deep research harness',
  whenToUse: 'Use for deep research',
  phases: [
    { title: 'Scope', detail: 'Clarify question' },
    { title: 'Search', detail: 'Parallel search' },
  ],
}
const question = (typeof args === "string" && args.trim()) || ""
if (!question) throw new Error("question required")
return await agent("research " + question, { label: "research" })
`
	scriptPath := filepath.Join(dir, "deep-research.js")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	pluginDir := dir + "/plugins/code-modernization/workflows"
	if err := os.MkdirAll(pluginDir, 0o700); err != nil {
		t.Fatal(err)
	}
	pluginScript := `export const meta = {
  name: 'modernize-portfolio-assess',
  description:
    'Portfolio modernization assessment',
  whenToUse:
    'Invoked by /modernize-assess --portfolio when the Workflow tool is available.',
}
return await agent("assess " + args, { label: "survey" })
`
	if err := os.WriteFile(pluginDir+"/portfolio-assess.js", []byte(pluginScript), 0o600); err != nil {
		t.Fatal(err)
	}
	pluginCommandDir := dir + "/plugins/code-modernization/commands"
	if err := os.MkdirAll(pluginCommandDir, 0o700); err != nil {
		t.Fatal(err)
	}
	pluginCommandMarkdown := `---
description: Full discovery & portfolio analysis of a legacy system
argument-hint: <system-dir> [--show-secrets] | --portfolio <parent-dir>
---

Workflow({
  scriptPath: "${CLAUDE_PLUGIN_ROOT}/workflows/portfolio-assess.js",
  args: { parentDir: "<parent-dir>", systems: ["<sub1>", "<sub2>"] }
})
`
	if err := os.WriteFile(pluginCommandDir+"/modernize-assess.md", []byte(pluginCommandMarkdown), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{dir, dir + "/plugins/*/workflows"})

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	var command protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.CommandName == "deep-research" {
			command = item
			break
		}
	}
	if command.WorkflowID == "" || command.Source != "workflow" || !command.Enabled {
		t.Fatalf("workflow command = %+v", commands.Items)
	}
	if command.Description != "Use for deep research" {
		t.Fatalf("workflow command description = %q", command.Description)
	}
	if command.WhenToUse != "Use for deep research" {
		t.Fatalf("workflow command when_to_use = %q", command.WhenToUse)
	}
	if command.DefinitionSource != "file" || command.FilePath != scriptPath {
		t.Fatalf("workflow command source metadata = %+v", command)
	}
	if len(command.Phases) != 2 ||
		command.Phases[0].Title != "Scope" ||
		command.Phases[0].Detail != "Clarify question" ||
		command.Phases[1].Title != "Search" ||
		command.Phases[1].Detail != "Parallel search" {
		t.Fatalf("workflow command phases = %+v", command.Phases)
	}
	var pluginAliasCommand protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.CommandName == "modernize-assess" {
			pluginAliasCommand = item
			break
		}
	}
	if pluginAliasCommand.WorkflowID == "" || pluginAliasCommand.Source != "workflow" || !pluginAliasCommand.Enabled {
		t.Fatalf("plugin workflow command = %+v", commands.Items)
	}
	if pluginAliasCommand.Description != "Full discovery & portfolio analysis of a legacy system" {
		t.Fatalf("plugin workflow command description = %q", pluginAliasCommand.Description)
	}
	if pluginAliasCommand.WhenToUse != "Invoked by /modernize-assess --portfolio when the Workflow tool is available." {
		t.Fatalf("plugin workflow command when_to_use = %q", pluginAliasCommand.WhenToUse)
	}
	if pluginAliasCommand.ArgumentHint != "<system-dir> [--show-secrets] | --portfolio <parent-dir>" ||
		!pluginAliasCommand.RequiresCommandOrchestration {
		t.Fatalf("plugin workflow command launch hints = %+v", pluginAliasCommand)
	}
	if pluginAliasCommand.DefinitionSource != "file" ||
		pluginAliasCommand.CommandFilePath != filepath.Join(pluginCommandDir, "modernize-assess.md") {
		t.Fatalf("plugin workflow command selection metadata = %+v", pluginAliasCommand)
	}
	var primaryPluginCommand protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.CommandName == "modernize-portfolio-assess" {
			primaryPluginCommand = item
			break
		}
	}
	if primaryPluginCommand.WorkflowID != pluginAliasCommand.WorkflowID || primaryPluginCommand.Description != "Invoked by /modernize-assess --portfolio when the Workflow tool is available." {
		t.Fatalf("primary plugin workflow command = %+v", primaryPluginCommand)
	}
	if primaryPluginCommand.ArgumentHint != "" || primaryPluginCommand.RequiresCommandOrchestration {
		t.Fatalf("primary plugin workflow command launch hints = %+v", primaryPluginCommand)
	}
	pluginDefinition, err := service.GetDefinition(ctx, "owner-1", pluginAliasCommand.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	if pluginDefinition.Description != "Portfolio modernization assessment" ||
		workflowString(pluginDefinition.Metadata["when_to_use"]) != "Invoked by /modernize-assess --portfolio when the Workflow tool is available." ||
		len(workflowDefinitionCommandAliases(*pluginDefinition)) != 1 {
		t.Fatalf("plugin workflow definition metadata = %+v", pluginDefinition)
	}
	aliases := workflowDefinitionCommandAliases(*pluginDefinition)
	if aliases[0].CommandName != "modernize-assess" ||
		aliases[0].Description != "Full discovery & portfolio analysis of a legacy system" ||
		!strings.Contains(aliases[0].CommandBody, "Workflow({") {
		t.Fatalf("plugin workflow command aliases = %+v", aliases)
	}
	definition, err := service.GetDefinition(ctx, "owner-1", command.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	if definition.Name != "deep-research" ||
		definition.Description != "Deep research harness" ||
		workflowString(definition.Metadata["source"]) != "file" ||
		workflowString(definition.Metadata["when_to_use"]) != "Use for deep research" ||
		!strings.Contains(definition.Script, "typeof args") {
		t.Fatalf("file definition = %+v", definition)
	}
	if phases, ok := definition.Metadata["phases"].([]any); !ok || len(phases) != 2 {
		t.Fatalf("file definition phases = %+v", definition.Metadata["phases"])
	} else {
		first, _ := phases[0].(map[string]any)
		second, _ := phases[1].(map[string]any)
		if first["title"] != "Scope" || first["detail"] != "Clarify question" ||
			second["title"] != "Search" || second["detail"] != "Parallel search" {
			t.Fatalf("file definition phase metadata = %+v", phases)
		}
	}
	replacement := "Edited file workflow"
	_, err = service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Title:       &replacement,
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("file workflow update error = %v", err)
	}
}

func TestCreateRunFromClaudeCommandAliasAppliesArgsTemplate(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 7, 10, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-claude-command-%d", prefix, idCounter)
	}
	pluginRoot := t.TempDir()
	workflowDir := filepath.Join(pluginRoot, "workflows")
	commandDir := filepath.Join(pluginRoot, "commands")
	if err := os.MkdirAll(workflowDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(commandDir, 0o700); err != nil {
		t.Fatal(err)
	}
	script := `export const meta = {
  name: 'modernize-harden-scan',
  description: 'Security scan workflow',
  whenToUse: 'Invoked by /modernize-harden when the Workflow tool is available.',
}
const system = args && args.system
const checks = Array.isArray(args && args.checks) ? args.checks : []
const options = args && args.options ? args.options : {}
if (!system || checks[0] !== system || checks[1] !== "deep-auth" || options.mode !== "harden" || options.raw !== "--show-secrets billing auth") {
  throw new Error("structured args required")
}
return await agent("scan " + system + " " + checks.join("|") + " " + options.mode, { label: "scan" })
`
	if err := os.WriteFile(filepath.Join(workflowDir, "harden-scan.js"), []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	command := `---
description: Security vulnerability scan with a reviewable remediation patch
argument-hint: <system-dir> [--show-secrets]
---

Workflow({
  scriptPath: "${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js",
  args: {
    system: "$1",
    checks: ["$1", "deep-$2"],
    options: { mode: "harden", raw: "$ARGUMENTS" }
  }
})
`
	if err := os.WriteFile(filepath.Join(commandDir, "modernize-harden.md"), []byte(command), 0o600); err != nil {
		t.Fatal(err)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.SetWorkflowFileDirs([]string{workflowDir})
	service.scriptExecutor = executeWorkflowScriptWithNode

	commands, err := service.ListCommands(ctx, "owner-1", "room-1")
	if err != nil {
		t.Fatal(err)
	}
	var aliasCommand protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.CommandName == "modernize-harden" {
			aliasCommand = item
			break
		}
	}
	if aliasCommand.WorkflowID == "" ||
		aliasCommand.Description != "Security vulnerability scan with a reviewable remediation patch" ||
		aliasCommand.WhenToUse != "Invoked by /modernize-harden when the Workflow tool is available." {
		t.Fatalf("alias command = %+v in %+v", aliasCommand, commands.Items)
	}
	if aliasCommand.ArgumentHint != "<system-dir> [--show-secrets]" ||
		aliasCommand.RequiresCommandOrchestration {
		t.Fatalf("alias command launch hints = %+v", aliasCommand)
	}
	if aliasCommand.CommandFilePath != filepath.Join(commandDir, "modernize-harden.md") ||
		workflowString(aliasCommand.ArgsTemplate["system"]) != "$1" {
		t.Fatalf("alias command selection metadata = %+v", aliasCommand)
	}
	templateOptions, _ := workflowMap(aliasCommand.ArgsTemplate["options"])
	if workflowString(templateOptions["mode"]) != "harden" || workflowString(templateOptions["raw"]) != "$ARGUMENTS" {
		t.Fatalf("alias command args template = %+v", aliasCommand.ArgsTemplate)
	}

	run, err := service.CreateRunFromCommand(ctx, "modernize-harden", protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Input: map[string]any{
			"args": "--show-secrets billing auth",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	args, ok := workflowMap(run.Input["args"])
	checks, _ := args["checks"].([]any)
	options, _ := workflowMap(args["options"])
	if !ok ||
		workflowString(args["system"]) != "billing" ||
		len(checks) != 2 ||
		workflowString(checks[0]) != "billing" ||
		workflowString(checks[1]) != "deep-auth" ||
		workflowString(options["mode"]) != "harden" ||
		workflowString(options["raw"]) != "--show-secrets billing auth" ||
		workflowString(run.Input["command_args_raw"]) != "--show-secrets billing auth" {
		t.Fatalf("run input = %+v", run.Input)
	}
	commandContext, ok := workflowMap(run.Input["command_context"])
	if !ok ||
		workflowString(commandContext["command_name"]) != "modernize-harden" ||
		workflowString(commandContext["description"]) != "Security vulnerability scan with a reviewable remediation patch" ||
		!strings.Contains(workflowString(commandContext["command_body"]), "scriptPath: \"${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js\"") {
		t.Fatalf("run command context = %+v", run.Input["command_context"])
	}
	if len(room.requests) != 1 ||
		!strings.Contains(room.requests[0].Content, "Workflow node prompt:\nscan billing billing|deep-auth harden") ||
		!strings.Contains(room.requests[0].Content, "Claude slash command context:") ||
		!strings.Contains(room.requests[0].Content, "Command: /modernize-harden") ||
		!strings.Contains(room.requests[0].Content, "Command markdown:") ||
		!strings.Contains(room.requests[0].Content, "Security vulnerability scan with a reviewable remediation patch") {
		t.Fatalf("room requests = %+v run=%+v", room.requests, run)
	}
	if room.requests[0].InputOptions.Metadata["workflow_call_label"] != "scan" {
		t.Fatalf("room request metadata = %+v", room.requests[0].InputOptions.Metadata)
	}

	orchestrationRun, err := service.CreateRunFromCommand(ctx, "modernize-harden", protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Input: map[string]any{
			"args": "--show-secrets billing",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if workflowString(orchestrationRun.Input["args"]) != "--show-secrets billing" ||
		orchestrationRun.Input[workflowCommandAliasArgsRenderFailedKey] != true {
		t.Fatalf("orchestration run input = %+v", orchestrationRun.Input)
	}
	if len(room.requests) != 2 {
		t.Fatalf("room requests = %+v", room.requests)
	}
	orchestrationRequest := room.requests[1]
	if orchestrationRequest.InputOptions.Metadata["workflow_call_label"] != "command:modernize-harden" ||
		orchestrationRequest.InputOptions.Metadata["target_workflow_name"] != "modernize-harden-scan" {
		t.Fatalf("orchestration request metadata = %+v", orchestrationRequest.InputOptions.Metadata)
	}
	for _, expected := range []string{
		"Execute this Claude slash command in the current Room.",
		"Raw invocation args: --show-secrets billing",
		"Do not invoke this slash command alias again.",
	} {
		if !strings.Contains(orchestrationRequest.Content, expected) {
			t.Fatalf("orchestration request content missing %q:\n%s", expected, orchestrationRequest.Content)
		}
	}
}

func TestCreateRunFromClaudeScriptPathResolvesFileWorkflow(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 8, 9, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-script-path-%d", prefix, idCounter)
	}
	pluginRoot := t.TempDir()
	workflowDir := filepath.Join(pluginRoot, "workflows")
	if err := os.MkdirAll(workflowDir, 0o700); err != nil {
		t.Fatal(err)
	}
	scriptPath := filepath.Join(workflowDir, "harden-scan.js")
	script := `export const meta = {
  name: 'modernize-harden-scan',
  description: 'Security scan workflow',
  whenToUse: 'Invoked by /modernize-harden when the Workflow tool is available.',
}
if (!args || args.system !== "billing") {
  throw new Error("structured args required")
}
return await agent("scan " + args.system, { key: "scan", label: "scan", phase: "Scan" })
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.SetWorkflowFileDirs([]string{workflowDir})
	service.scriptExecutor = executeWorkflowScriptWithNode

	definition, err := service.ResolveDefinitionFromScriptPath(ctx, "owner-1", "${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js")
	if err != nil {
		t.Fatal(err)
	}
	if definition.Name != "modernize-harden-scan" ||
		workflowString(definition.Metadata["file_path"]) != scriptPath {
		t.Fatalf("scriptPath definition = %+v", definition)
	}

	run, err := service.CreateRunFromScriptPath(ctx, "${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js", protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Input:          map[string]any{"args": map[string]any{"system": "billing"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.WorkflowID != definition.WorkflowID ||
		run.Input["script_path"] != "${CLAUDE_PLUGIN_ROOT}/workflows/harden-scan.js" ||
		len(room.requests) != 1 ||
		!strings.Contains(room.requests[0].Content, "Workflow node prompt:\nscan billing") {
		t.Fatalf("scriptPath run = %+v requests=%+v", run, room.requests)
	}

	if _, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID: "owner-1",
		ScriptPath:  filepath.Join(pluginRoot, "workflows", "other.js"),
	}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("mismatched scriptPath error = %v", err)
	}
}

func TestCreateRunFromClaudeCommandAliasOrchestratesComplexArgs(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 7, 11, 0, 0, 0, time.UTC)
	}
	idCounter := 0
	service.idFactory = func(prefix string) string {
		idCounter++
		return fmt.Sprintf("%s-complex-command-%d", prefix, idCounter)
	}
	pluginRoot := t.TempDir()
	workflowDir := filepath.Join(pluginRoot, "workflows")
	commandDir := filepath.Join(pluginRoot, "commands")
	if err := os.MkdirAll(workflowDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(commandDir, 0o700); err != nil {
		t.Fatal(err)
	}
	script := `export const meta = {
  name: 'modernize-portfolio-assess',
  description: 'Portfolio modernization assessment',
  whenToUse: 'Invoked by /modernize-assess --portfolio when the Workflow tool is available.',
}
const systems = args && args.systems
if (!Array.isArray(systems) || systems.length === 0) throw new Error("systems required")
return await agent("survey " + systems.join(","), { label: "survey" })
`
	if err := os.WriteFile(filepath.Join(workflowDir, "portfolio-assess.js"), []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	command := `---
description: Full discovery & portfolio analysis of a legacy system
argument-hint: <system-dir> [--show-secrets] | --portfolio <parent-dir>
---

**Preferred — Workflow orchestration.** Enumerate the immediate subdirectories first.

Workflow({
  scriptPath: "${CLAUDE_PLUGIN_ROOT}/workflows/portfolio-assess.js",
  args: { parentDir: "<parent-dir>", systems: ["<sub1>", "<sub2>", ...] }
})
`
	if err := os.WriteFile(filepath.Join(commandDir, "modernize-assess.md"), []byte(command), 0o600); err != nil {
		t.Fatal(err)
	}
	room := &fakeWorkflowRoomRunner{
		contextValue: &protocol.ConversationContextAggregate{
			Room: protocol.RoomRecord{ID: "room-1", HostAgentID: "agent-host"},
			Members: []protocol.MemberRecord{
				{MemberType: protocol.MemberTypeAgent, MemberAgentID: "agent-host"},
			},
		},
	}
	service.SetRoomRunner(room)
	service.SetWorkflowFileDirs([]string{workflowDir})
	service.scriptExecutor = executeWorkflowScriptWithNode

	run, err := service.CreateRunFromCommand(ctx, "modernize-assess", protocol.CreateWorkflowRunRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		Input: map[string]any{
			"args": "--portfolio legacy",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != protocol.WorkflowRunStatusRunning ||
		workflowString(run.Input["args"]) != "--portfolio legacy" {
		t.Fatalf("run = %+v", run)
	}
	commandContext, ok := workflowMap(run.Input["command_context"])
	if !ok || workflowString(commandContext["command_name"]) != "modernize-assess" {
		t.Fatalf("run command context = %+v", run.Input["command_context"])
	}
	if len(room.requests) != 1 {
		t.Fatalf("room requests = %+v", room.requests)
	}
	request := room.requests[0]
	if request.InputOptions.Metadata["workflow_call_label"] != "command:modernize-assess" ||
		request.InputOptions.Metadata["target_workflow_name"] != "modernize-portfolio-assess" {
		t.Fatalf("room request metadata = %+v", request.InputOptions.Metadata)
	}
	for _, expected := range []string{
		"Claude slash command context:",
		"Command: /modernize-assess",
		"Workflow node prompt:\nExecute this Claude slash command in the current Room.",
		"Raw invocation args: --portfolio legacy",
		"Referenced JS workflow: modernize-portfolio-assess",
		"Enumerate the immediate subdirectories first",
		"Do not invoke this slash command alias again.",
	} {
		if !strings.Contains(request.Content, expected) {
			t.Fatalf("room request content missing %q:\n%s", expected, request.Content)
		}
	}
}

func TestDefaultWorkflowFileDirsIncludesClaudeProjectScripts(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 6, 16, 0, 0, 0, time.UTC)
	}
	home := t.TempDir()
	workspace := t.TempDir()
	t.Setenv("HOME", home)
	projectScriptDir := filepath.Join(home, ".claude", "projects", "-tmp-workspace", "session-1", "workflows", "scripts")
	if err := os.MkdirAll(projectScriptDir, 0o700); err != nil {
		t.Fatal(err)
	}
	script := `export const meta = {
  name: 'deep-research',
  description: 'Deep research from Claude project trace',
  whenToUse: 'Use when importing local Claude workflow traces',
}
return await agent("research " + args, { label: "research" })
`
	path := filepath.Join(projectScriptDir, "deep-research-wf_123.js")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs(DefaultWorkflowFileDirs(workspace, nil))

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	var command protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.CommandName == "deep-research" {
			command = item
			break
		}
	}
	if command.WorkflowID == "" || command.Source != "workflow" || !command.Enabled {
		t.Fatalf("project workflow command = %+v", commands.Items)
	}
	definition, err := service.GetDefinition(ctx, "owner-1", command.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	if definition.Name != "deep-research" ||
		definition.Description != "Deep research from Claude project trace" ||
		workflowString(definition.Metadata["source"]) != "file" ||
		workflowString(definition.Metadata["file_path"]) != path ||
		workflowString(definition.Metadata["when_to_use"]) != "Use when importing local Claude workflow traces" {
		t.Fatalf("project workflow definition = %+v", definition)
	}
}

func TestClaudeProjectWorkflowTraceMergesWithScriptDefinition(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.nowFn = func() time.Time {
		return time.Date(2026, 7, 6, 16, 30, 0, 0, time.UTC)
	}
	home := t.TempDir()
	workspace := t.TempDir()
	t.Setenv("HOME", home)
	projectWorkflowDir := filepath.Join(home, ".claude", "projects", "-tmp-workspace", "session-1", "workflows")
	projectScriptDir := filepath.Join(projectWorkflowDir, "scripts")
	if err := os.MkdirAll(projectScriptDir, 0o700); err != nil {
		t.Fatal(err)
	}
	scriptPath := filepath.Join(projectScriptDir, "deep-research-wf_123.js")
	currentScript := `export const meta = {
  name: 'deep-research',
  description: 'Current script from Claude project trace',
  whenToUse: 'Use the current JS script when a run trace points at it',
  phases: [{ title: 'Scope', detail: 'Decompose the topic' }],
}
return await agent("research " + args, { label: "research" })
`
	if err := os.WriteFile(scriptPath, []byte(currentScript), 0o600); err != nil {
		t.Fatal(err)
	}
	tracePath := filepath.Join(projectWorkflowDir, "wf_123.json")
	trace := fmt.Sprintf(`{
  "runId": "wf_123",
  "workflowName": "deep-research",
  "scriptPath": %q,
  "script": "export const meta = { name: 'deep-research', description: 'stale trace copy' }\nreturn 'stale'",
  "status": "killed",
  "summary": "Trace summary",
  "args": { "question": "workflow parity" },
  "defaultModel": "claude-opus-4-8",
  "durationMs": 2500,
  "agentCount": 3,
  "totalTokens": 12345,
  "totalToolCalls": 7,
  "workflowProgress": [{ "type": "workflow_phase", "index": 1, "title": "Scope" }],
  "logs": ["started", "stopped"]
}`, scriptPath)
	if err := os.WriteFile(tracePath, []byte(trace), 0o600); err != nil {
		t.Fatal(err)
	}
	subagentDir := filepath.Join(filepath.Dir(projectWorkflowDir), "subagents", "workflows", "wf_123")
	if err := os.MkdirAll(subagentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	subagentMetaPath := filepath.Join(subagentDir, "agent-a1.meta.json")
	if err := os.WriteFile(subagentMetaPath, []byte(`{"agentType":"workflow-subagent","spawnDepth":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	subagentTranscriptPath := filepath.Join(subagentDir, "agent-a1.jsonl")
	subagentTranscript := strings.Join([]string{
		`{"type":"user","timestamp":"2026-07-06T16:30:00.000Z","message":{"role":"user","content":"prompt"}}`,
		`{"type":"assistant","timestamp":"2026-07-06T16:30:01.000Z","message":{"role":"assistant","stop_reason":"tool_use","usage":{"input_tokens":10,"output_tokens":4,"cache_read_input_tokens":3,"cache_creation_input_tokens":2},"content":[{"type":"tool_use","id":"toolu_1","name":"WebSearch"}]}}`,
		`{"type":"user","timestamp":"2026-07-06T16:30:02.000Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1"}]}}`,
	}, "\n")
	if err := os.WriteFile(subagentTranscriptPath, []byte(subagentTranscript), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs(DefaultWorkflowFileDirs(workspace, nil))

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	var command protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.CommandName == "deep-research" {
			command = item
			break
		}
	}
	if command.WorkflowID == "" || command.Source != "workflow" || !command.Enabled {
		t.Fatalf("project workflow trace command = %+v", commands.Items)
	}
	if command.ClaudeTrace == nil ||
		command.ClaudeTrace.RunID != "wf_123" ||
		command.ClaudeTrace.Status != "killed" ||
		command.ClaudeTrace.TotalTokens != 12345 ||
		command.ClaudeTrace.Subagents == nil ||
		command.ClaudeTrace.Subagents.AgentCount != 1 ||
		command.ClaudeTrace.Subagents.ToolUseBlockCount != 1 {
		t.Fatalf("command claude trace = %+v", command.ClaudeTrace)
	}
	definition, err := service.GetDefinition(ctx, "owner-1", command.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	if definition.ClaudeTrace == nil ||
		definition.ClaudeTrace.RunID != "wf_123" ||
		definition.ClaudeTrace.Status != "killed" ||
		definition.ClaudeTrace.TotalTokens != 12345 ||
		definition.ClaudeTrace.Subagents == nil ||
		definition.ClaudeTrace.Subagents.AgentCount != 1 ||
		len(definition.ClaudeTrace.Subagents.Agents) != 1 ||
		definition.ClaudeTrace.Subagents.Agents[0].StopReasons["tool_use"] != 1 {
		t.Fatalf("definition claude trace = %+v", definition.ClaudeTrace)
	}
	traceMetadata, ok := workflowMap(definition.Metadata["claude_run_trace"])
	if !ok {
		t.Fatalf("missing claude trace metadata: %+v", definition.Metadata)
	}
	args, ok := workflowMap(traceMetadata["args"])
	if !ok {
		t.Fatalf("trace args = %+v", traceMetadata["args"])
	}
	progress, ok := traceMetadata["workflow_progress"].([]any)
	if !ok || len(progress) != 1 {
		t.Fatalf("trace progress = %+v", traceMetadata["workflow_progress"])
	}
	phases, ok := definition.Metadata["phases"].([]any)
	if !ok || len(phases) != 1 {
		t.Fatalf("definition phases = %+v", definition.Metadata["phases"])
	}
	subagents, ok := workflowMap(traceMetadata["subagents"])
	if !ok {
		t.Fatalf("trace subagents = %+v", traceMetadata["subagents"])
	}
	agentTypes, ok := workflowMap(subagents["agent_types"])
	if !ok {
		t.Fatalf("subagent types = %+v", subagents["agent_types"])
	}
	agents, ok := subagents["agents"].([]any)
	if !ok || len(agents) != 1 {
		t.Fatalf("subagent summaries = %+v", subagents["agents"])
	}
	agent, ok := workflowMap(agents[0])
	if !ok {
		t.Fatalf("subagent summary = %+v", agents[0])
	}
	stopReasons, ok := workflowMap(agent["stop_reasons"])
	if !ok {
		t.Fatalf("subagent stop reasons = %+v", agent["stop_reasons"])
	}
	if definition.Name != "deep-research" ||
		definition.Description != "Current script from Claude project trace" ||
		!strings.Contains(definition.Script, "Current script from Claude project trace") ||
		strings.Contains(definition.Script, "stale trace copy") ||
		workflowString(definition.Metadata["source"]) != "file" ||
		workflowString(definition.Metadata["file_source_type"]) != "claude_project_run_trace" ||
		workflowString(definition.Metadata["file_path"]) != scriptPath ||
		workflowString(definition.Metadata["trace_path"]) != tracePath ||
		workflowString(definition.Metadata["source_script_path"]) != scriptPath ||
		workflowString(definition.Metadata["when_to_use"]) != "Use the current JS script when a run trace points at it" ||
		workflowString(traceMetadata["run_id"]) != "wf_123" ||
		workflowString(traceMetadata["status"]) != "killed" ||
		workflowString(traceMetadata["default_model"]) != "claude-opus-4-8" ||
		workflowString(traceMetadata["total_tokens"]) != "12345" ||
		workflowString(traceMetadata["total_tool_calls"]) != "7" ||
		workflowString(traceMetadata["logs_count"]) != "2" ||
		workflowString(args["question"]) != "workflow parity" ||
		workflowString(subagents["agent_count"]) != "1" ||
		workflowString(subagents["meta_count"]) != "1" ||
		workflowString(subagents["transcript_count"]) != "1" ||
		workflowString(subagents["message_count"]) != "3" ||
		workflowString(subagents["tool_use_block_count"]) != "1" ||
		workflowString(subagents["tool_result_block_count"]) != "1" ||
		workflowString(subagents["input_tokens"]) != "10" ||
		workflowString(subagents["output_tokens"]) != "4" ||
		workflowString(subagents["cache_read_input_tokens"]) != "3" ||
		workflowString(subagents["cache_creation_input_tokens"]) != "2" ||
		workflowString(subagents["max_spawn_depth"]) != "2" ||
		workflowString(agentTypes["workflow-subagent"]) != "1" ||
		workflowString(agent["agent_id"]) != "agent-a1" ||
		workflowString(agent["agent_type"]) != "workflow-subagent" ||
		workflowString(agent["spawn_depth"]) != "2" ||
		workflowString(agent["meta_path"]) != subagentMetaPath ||
		workflowString(agent["transcript_path"]) != subagentTranscriptPath ||
		workflowString(agent["first_timestamp"]) != "2026-07-06T16:30:00.000Z" ||
		workflowString(agent["last_timestamp"]) != "2026-07-06T16:30:02.000Z" ||
		workflowString(stopReasons["tool_use"]) != "1" {
		t.Fatalf("project workflow trace definition = %+v", definition)
	}
}

func TestFileWorkflowDisappearsWhenSourceFileIsRemoved(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	dir := t.TempDir()
	path := dir + "/gone-flow.js"
	script := `export const meta = {
  name: 'gone-flow',
  description: 'Temporary workflow',
}
return { status: "succeeded" }
`
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{dir})

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	var workflowID string
	for _, item := range commands.Items {
		if item.CommandName == "gone-flow" {
			workflowID = item.WorkflowID
			break
		}
	}
	if workflowID == "" {
		t.Fatalf("expected file workflow command in %+v", commands.Items)
	}

	definitions, err := service.ListDefinitions(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	foundDefinition := false
	for _, item := range definitions.Items {
		if item.WorkflowID == workflowID {
			foundDefinition = true
			break
		}
	}
	if !foundDefinition {
		t.Fatalf("expected file workflow definition in %+v", definitions.Items)
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	commands, err = service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range commands.Items {
		if item.WorkflowID == workflowID || item.CommandName == "gone-flow" {
			t.Fatalf("removed file workflow command still visible: %+v", item)
		}
	}

	definitions, err = service.ListDefinitions(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range definitions.Items {
		if item.WorkflowID == workflowID {
			t.Fatalf("removed file workflow definition still visible: %+v", item)
		}
	}

	_, err = service.GetDefinition(ctx, "owner-1", workflowID)
	if !errors.Is(err, ErrDefinitionNotFound) {
		t.Fatalf("removed file workflow get error = %v", err)
	}
}

func TestListDefinitionsTreatsFileSyncTimeoutAsBestEffort(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	service.fileSyncTimeout = time.Nanosecond
	dir := t.TempDir()
	script := `export const meta = {
  name: 'slow-file-flow',
  description: 'This file sync should time out.',
}
return { status: "succeeded" }
`
	if err := os.WriteFile(dir+"/slow-file-flow.js", []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{dir})
	created, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "saved-flow",
		Title:       "Saved flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}

	definitions, err := service.ListDefinitions(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	foundSavedDefinition := false
	for _, item := range definitions.Items {
		if item.WorkflowID == created.WorkflowID {
			foundSavedDefinition = true
			break
		}
	}
	if !foundSavedDefinition {
		t.Fatalf("saved definition missing when file sync times out: %+v", definitions.Items)
	}
}

func TestListCommandsSkipsInactiveAndSystemCommandCollisions(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	draft, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "draft-flow",
		Title:       "Draft flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	draftStatus := protocol.WorkflowDefinitionStatusDraft
	if _, err := service.UpdateDefinition(ctx, draft.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Status:      &draftStatus,
	}); err != nil {
		t.Fatal(err)
	}

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	systemCount := 0
	for _, item := range commands.Items {
		if item.CommandName == "workflows" && item.Source == "system" {
			systemCount++
		}
		if item.WorkflowID == draft.WorkflowID {
			t.Fatalf("inactive command leaked: %+v in %+v", item, commands.Items)
		}
	}
	if systemCount != 1 {
		t.Fatalf("system workflow command count = %d in %+v", systemCount, commands.Items)
	}
}

func TestDefinitionRejectsReservedWorkflowCommand(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	_, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "workflows",
		Title:       "System collision",
		Script:      "return { status: 'succeeded' }",
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("reserved command create error = %v", err)
	}

	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "safe-flow",
		Title:       "Safe flow",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	reserved := "workflows"
	_, err = service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		CommandName: &reserved,
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("reserved command update error = %v", err)
	}
}

func TestFileWorkflowCommandConflictKeepsDefinitionButDisablesCommand(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	commandEnabled := true
	if _, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID:    "owner-1",
		Name:           "manual-research",
		Title:          "Manual research",
		CommandName:    "deep-research",
		CommandEnabled: &commandEnabled,
		Script:         "return { status: 'succeeded' }",
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	script := `export const meta = {
  name: 'deep-research',
  description: 'File research',
}
return { status: "succeeded" }
`
	if err := os.WriteFile(dir+"/deep-research.js", []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{dir})

	definitions, err := service.ListDefinitions(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	foundFileDefinition := false
	for _, item := range definitions.Items {
		if workflowString(item.Metadata["source"]) == "file" && item.Name == "deep-research" {
			foundFileDefinition = true
			if item.CommandEnabled || item.CommandName != "" {
				t.Fatalf("conflicting file workflow command = %+v", item)
			}
			if workflowString(item.Metadata["requested_command_name"]) != "deep-research" ||
				workflowString(item.Metadata["command_disabled_reason"]) != "command_name_conflict" {
				t.Fatalf("conflicting file workflow metadata = %+v", item.Metadata)
			}
		}
	}
	if !foundFileDefinition {
		t.Fatalf("file workflow definition missing after command conflict: %+v", definitions.Items)
	}

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	commandOwners := 0
	for _, item := range commands.Items {
		if item.CommandName == "deep-research" {
			commandOwners++
			if item.Source != "workflow" {
				t.Fatalf("deep-research command = %+v", item)
			}
		}
	}
	if commandOwners != 1 {
		t.Fatalf("deep-research command owners = %d in %+v", commandOwners, commands.Items)
	}
}

func TestFileWorkflowReservedCommandKeepsDefinitionButDisablesCommand(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	dir := t.TempDir()
	script := `export const meta = {
  name: 'workflows',
  description: 'Reserved command file workflow',
}
return { status: "succeeded" }
`
	if err := os.WriteFile(dir+"/workflows.js", []byte(script), 0o600); err != nil {
		t.Fatal(err)
	}
	service.SetWorkflowFileDirs([]string{dir})

	definitions, err := service.ListDefinitions(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	foundFileDefinition := false
	for _, item := range definitions.Items {
		if workflowString(item.Metadata["source"]) == "file" && item.Name == "workflows" {
			foundFileDefinition = true
			if item.CommandEnabled || item.CommandName != "" {
				t.Fatalf("reserved file workflow command = %+v", item)
			}
		}
	}
	if !foundFileDefinition {
		t.Fatalf("reserved file workflow definition missing: %+v", definitions.Items)
	}

	commands, err := service.ListCommands(ctx, "owner-1", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range commands.Items {
		if item.CommandName == "workflows" && item.Source != "system" {
			t.Fatalf("reserved workflow command leaked: %+v in %+v", item, commands.Items)
		}
	}
}

func TestCreateRunRejectsInactiveDefinition(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Name:        "draft-run",
		Title:       "Draft run",
		Script:      "return { status: 'succeeded' }",
	})
	if err != nil {
		t.Fatal(err)
	}
	draftStatus := protocol.WorkflowDefinitionStatusDraft
	if _, err := service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Status:      &draftStatus,
	}); err != nil {
		t.Fatal(err)
	}

	run, err := service.CreateRun(ctx, definition.WorkflowID, protocol.CreateWorkflowRunRequest{
		OwnerUserID: "owner-1",
	})
	if run != nil || !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("inactive workflow run = %+v err=%v", run, err)
	}
}

func TestWorkflowTemplatesListAndCreateDefinition(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)

	templates := service.ListTemplates()
	if len(templates.Items) < 4 {
		t.Fatalf("templates = %+v", templates.Items)
	}
	var roomTemplate protocol.WorkflowTemplate
	var toolTemplate protocol.WorkflowTemplate
	for _, item := range templates.Items {
		if item.TemplateID == "room-dag" {
			roomTemplate = item
		}
		if item.TemplateID == "tool-preflight" {
			toolTemplate = item
		}
	}
	if roomTemplate.TemplateID == "" ||
		roomTemplate.CommandName != "room-flow" ||
		!workflowStringSliceContains(roomTemplate.Capabilities, "parallel") ||
		!workflowTemplateHelperContains(roomTemplate.RuntimeHelpers, "parallel") ||
		!workflowTemplateHelperContains(roomTemplate.RuntimeHelpers, "completedResults") ||
		!workflowTemplateRuleContains(roomTemplate.RecoveryRules, "Parallel fan-in preserves failed node evidence") {
		t.Fatalf("room template runtime contract = %+v", roomTemplate)
	}
	if toolTemplate.TemplateID == "" ||
		toolTemplate.CommandName != "tool-flow" ||
		!workflowStringSliceContains(toolTemplate.Capabilities, "tool") ||
		len(toolTemplate.Phases) != 3 ||
		!workflowTemplateHelperContains(toolTemplate.RuntimeHelpers, "tool") ||
		!workflowTemplateRuleContains(toolTemplate.RecoveryRules, "Tool-only yields resume automatically") {
		t.Fatalf("tool template = %+v", toolTemplate)
	}

	created, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "tool-flow-demo",
		Title:       "Tool flow demo",
		Description: "Use a safe tool preflight.",
		TemplateID:  "tool-preflight",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(created.Script, `tool("nexus_workflow.list_workflows"`) {
		t.Fatalf("created script does not use workflow tool preflight:\n%s", created.Script)
	}
	if workflowString(created.Metadata["template_id"]) != "tool-preflight" ||
		workflowString(created.Metadata["template_title"]) != toolTemplate.Title ||
		workflowString(created.Metadata["when_to_use"]) == "" {
		t.Fatalf("template metadata = %+v", created.Metadata)
	}
	capabilities, _ := created.Metadata["capabilities"].([]any)
	if !workflowAnySliceContains(capabilities, "tool") || !workflowAnySliceContains(capabilities, "agent") {
		t.Fatalf("template capabilities = %+v", created.Metadata["capabilities"])
	}
	if phases := workflowCommandPhaseSummaries(created.Metadata["phases"]); len(phases) != 3 || phases[0].Title != "Tool preflight" {
		t.Fatalf("template phases = %+v", created.Metadata["phases"])
	}
	helpers, _ := created.Metadata["runtime_helpers"].([]any)
	if len(helpers) == 0 || !workflowRuntimeHelperMetadataContains(helpers, "tool") {
		t.Fatalf("template runtime helpers = %+v", created.Metadata["runtime_helpers"])
	}
	rules, _ := created.Metadata["recovery_rules"].([]any)
	if len(rules) == 0 || !workflowRecoveryRuleMetadataContains(rules, "Tool-only yields resume automatically") {
		t.Fatalf("template recovery rules = %+v", created.Metadata["recovery_rules"])
	}

	commands, err := service.ListCommands(ctx, "owner-1", "room-1")
	if err != nil {
		t.Fatal(err)
	}
	var command protocol.WorkflowCommand
	for _, item := range commands.Items {
		if item.WorkflowID == created.WorkflowID {
			command = item
			break
		}
	}
	if command.TemplateID != "tool-preflight" ||
		command.TemplateTitle != toolTemplate.Title ||
		!workflowStringSliceContains(command.Capabilities, "tool") ||
		len(command.Phases) != 3 ||
		!workflowCommandRuntimeHelperContains(command.RuntimeHelpers, "tool") ||
		!workflowCommandRecoveryRuleContains(command.RecoveryRules, "Tool-only yields resume automatically") {
		t.Fatalf("template command projection = %+v", command)
	}
}

func TestRecommendWorkflowsSharesCommandAndCurrentGoalRunProjection(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 21, 9, 0, 0, 0, time.UTC)

	releaseDefinition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "release-orchestrator",
		Title:       "Release Orchestrator",
		Description: "Coordinate release verification across Room agents.",
		Script:      "return await agent('verify release')",
		Metadata: map[string]any{
			"when_to_use": "Use for long-running release work that needs subagent fan-out, checkpoint resume, retry, and human approval.",
			"capabilities": []string{
				"agent",
				"parallel",
				"checkpoint",
				"retry",
				"human",
				"room",
			},
			"phases": []map[string]any{
				{"title": "Plan", "detail": "Shape release verification"},
				{"title": "Approval", "detail": "Human release gate"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.UpdateDefinition(ctx, releaseDefinition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Metadata: map[string]any{
			"when_to_use": "Use for long-running release work that needs subagent fan-out, checkpoint resume, retry, and human approval.",
			"capabilities": []string{
				"agent",
				"parallel",
				"checkpoint",
				"retry",
				"human",
				"room",
			},
			"phases": []map[string]any{
				{"title": "Plan", "detail": "Shape release verification"},
				{"title": "Approval", "detail": "Human release gate"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	noteDefinition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "daily-note",
		Title:       "Daily Note",
		Description: "Write a short daily note.",
		Script:      "return { status: 'succeeded' }",
		Metadata: map[string]any{
			"when_to_use":  "Use for a simple note.",
			"capabilities": []string{"tool"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.UpdateDefinition(ctx, noteDefinition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Metadata: map[string]any{
			"when_to_use":  "Use for a simple note.",
			"capabilities": []string{"tool"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.repo.CreateRun(ctx,
		protocol.WorkflowRun{
			RunID:          "run-release-existing",
			WorkflowID:     releaseDefinition.WorkflowID,
			OwnerUserID:    "owner-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
			GoalID:         "goal-1",
			Status:         protocol.WorkflowRunStatusRunning,
			Input: map[string]any{
				"command_name": "release-orchestrator",
				"trigger":      "slash_command",
			},
			CreatedAt: now,
			UpdatedAt: now,
		},
		protocol.WorkflowEvent{
			EventID:   "event-release-existing",
			RunID:     "run-release-existing",
			EventType: "script_yielded",
			Payload:   map[string]any{"phases": []any{"Plan", "Verify"}},
			CreatedAt: now,
		},
		[]protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-release-failed",
				RunID:        "run-release-existing",
				NodeKey:      "verify",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Input:        map[string]any{"phase": "Verify", "agent_type": "release-verifier"},
				Error:        "missing evidence",
				CreatedAt:    now,
				UpdatedAt:    now,
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	result, err := service.RecommendWorkflows(ctx, protocol.RecommendWorkflowRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
		GoalID:         "goal-1",
		Task:           "Plan a long-running release verification with subagent fan-out, checkpoint resume, retry, and human approval.",
		Capabilities:   []string{"agent", "retry"},
		Limit:          2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Domain != "workflow" || result.Action != "recommend_workflows" {
		t.Fatalf("recommend identity = %+v", result)
	}
	if result.Scope.RoomID != "room-1" ||
		result.Scope.ConversationID != "conversation-1" ||
		result.Scope.SessionKey != protocol.BuildRoomSharedSessionKey("conversation-1") ||
		result.Scope.GoalID != "goal-1" {
		t.Fatalf("recommend scope = %+v", result.Scope)
	}
	if !workflowStringSliceContains(result.InferredCapabilities, "agent") ||
		!workflowStringSliceContains(result.InferredCapabilities, "checkpoint") ||
		!workflowStringSliceContains(result.InferredCapabilities, "retry") ||
		!workflowStringSliceContains(result.InferredCapabilities, "human") {
		t.Fatalf("recommend inferred capabilities = %+v", result.InferredCapabilities)
	}
	if len(result.Items) != 1 {
		t.Fatalf("recommend items = %+v", result.Items)
	}
	first := result.Items[0]
	if first.Name != "release-orchestrator" ||
		first.WorkflowID != releaseDefinition.WorkflowID ||
		first.Match.Confidence != "high" ||
		!workflowStringSliceContains(first.Match.MatchedCapabilities, "agent") ||
		!workflowStringSliceContains(first.Match.MatchedCapabilities, "retry") ||
		!workflowStringSliceContains(first.Match.MatchedCapabilities, "checkpoint") {
		t.Fatalf("recommend first item = %+v", first)
	}
	if len(first.CurrentGoalRuns) != 1 ||
		first.CurrentGoalRuns[0].RunID != "run-release-existing" ||
		first.CurrentGoalRuns[0].LatestPhase != "Verify" ||
		first.CurrentGoalRuns[0].Recovery == nil ||
		first.CurrentGoalRuns[0].Recovery.State != "retryable_node" ||
		first.CurrentGoalRuns[0].Recovery.NextAction != "retry_workflow_node" {
		t.Fatalf("recommend current Goal runs = %+v", first.CurrentGoalRuns)
	}
	if len(first.ExistingRuns) != 1 ||
		first.ExistingRuns[0].RunID != "run-release-existing" ||
		first.ExistingRuns[0].LatestPhase != "Verify" ||
		first.ExistingRuns[0].Recovery == nil ||
		first.ExistingRunGoalScope != "current_goal" {
		t.Fatalf("recommend existing runs = %+v scope=%s", first.ExistingRuns, first.ExistingRunGoalScope)
	}
	if first.ExistingRunGuidance == "" {
		t.Fatalf("recommend existing run guidance missing: %+v", first)
	}
	if len(first.SuggestedNextTools) != 4 ||
		first.SuggestedNextTools[0].Name != "get_workflow_definition" ||
		first.SuggestedNextTools[1].Name != "list_workflow_runs" ||
		first.SuggestedNextTools[2].Name != "get_workflow_run" ||
		first.SuggestedNextTools[3].Name != "start_workflow" ||
		workflowString(first.SuggestedNextTools[1].Args["goal_scope"]) != "current_goal" ||
		workflowString(first.SuggestedNextTools[2].Args["run_id"]) != "run-release-existing" ||
		workflowString(first.SuggestedNextTools[2].Args["goal_scope"]) != "current_goal" ||
		workflowString(first.SuggestedNextTools[3].Args["name"]) != "release-orchestrator" {
		t.Fatalf("recommend next tools = %+v", first.SuggestedNextTools)
	}
	if result.RunPreflight == nil ||
		result.RunPreflight.GoalScope != "current_goal" ||
		result.RunPreflight.Count != 1 ||
		len(result.RunPreflight.Items) != 1 {
		t.Fatalf("recommend scoped preflight = %+v", result.RunPreflight)
	}
	if result.CurrentGoalRunPreflight == nil ||
		result.CurrentGoalRunPreflight.GoalScope != "current_goal" ||
		result.CurrentGoalRunPreflight.Count != 1 ||
		len(result.CurrentGoalRunPreflight.Items) != 1 {
		t.Fatalf("recommend preflight = %+v", result.CurrentGoalRunPreflight)
	}
	if result.Fallback != nil {
		t.Fatalf("recommend should not include fallback: %+v", result.Fallback)
	}
}

func TestRecommendWorkflowsPreflightsUnboundRoomRunsWithoutGoal(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	now := time.Date(2026, 7, 21, 10, 0, 0, 0, time.UTC)

	releaseDefinition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "release-orchestrator",
		Title:       "Release Orchestrator",
		Description: "Coordinate release verification across Room agents.",
		Script:      "return await agent('verify release')",
		Metadata: map[string]any{
			"when_to_use":  "Use for long-running release work that needs subagent fan-out, checkpoint resume, retry, and human approval.",
			"capabilities": []string{"agent", "parallel", "checkpoint", "retry", "human", "room"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.UpdateDefinition(ctx, releaseDefinition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Metadata: map[string]any{
			"when_to_use":  "Use for long-running release work that needs subagent fan-out, checkpoint resume, retry, and human approval.",
			"capabilities": []string{"agent", "parallel", "checkpoint", "retry", "human", "room"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.repo.CreateRun(ctx,
		protocol.WorkflowRun{
			RunID:          "run-release-unbound",
			WorkflowID:     releaseDefinition.WorkflowID,
			OwnerUserID:    "owner-1",
			RoomID:         "room-1",
			ConversationID: "conversation-1",
			SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
			Status:         protocol.WorkflowRunStatusFailed,
			Input: map[string]any{
				"command_name": "release-orchestrator",
				"trigger":      "slash_command",
			},
			CreatedAt: now,
			UpdatedAt: now,
		},
		protocol.WorkflowEvent{
			EventID:   "event-release-unbound",
			RunID:     "run-release-unbound",
			EventType: "script_yielded",
			Payload:   map[string]any{"latest_phase": "Verify"},
			CreatedAt: now,
		},
		[]protocol.WorkflowNodeRun{
			{
				NodeRunID:    "node-release-unbound-failed",
				RunID:        "run-release-unbound",
				NodeKey:      "verify",
				Attempt:      1,
				Status:       protocol.WorkflowNodeRunStatusFailed,
				ExecutorType: protocol.WorkflowExecutorTypeAgent,
				Input:        map[string]any{"phase": "Verify", "agent_type": "release-verifier"},
				Error:        "agent disconnected",
				CreatedAt:    now,
				UpdatedAt:    now,
			},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	result, err := service.RecommendWorkflows(ctx, protocol.RecommendWorkflowRequest{
		OwnerUserID:    "owner-1",
		RoomID:         "room-1",
		ConversationID: "conversation-1",
		SessionKey:     protocol.BuildRoomSharedSessionKey("conversation-1"),
		Task:           "Resume the long-running release verification with subagent retry.",
		Capabilities:   []string{"agent", "retry"},
		Limit:          2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.RunPreflight == nil ||
		result.RunPreflight.GoalScope != "unbound" ||
		result.RunPreflight.Count != 1 ||
		len(result.RunPreflight.Items) != 1 ||
		result.RunPreflight.Items[0].RunID != "run-release-unbound" {
		t.Fatalf("recommend unbound preflight = %+v", result.RunPreflight)
	}
	if result.CurrentGoalRunPreflight != nil {
		t.Fatalf("unbound recommend must not output current Goal preflight: %+v", result.CurrentGoalRunPreflight)
	}
	if len(result.Items) != 1 {
		t.Fatalf("recommend items = %+v", result.Items)
	}
	first := result.Items[0]
	if len(first.ExistingRuns) != 1 ||
		first.ExistingRuns[0].RunID != "run-release-unbound" ||
		first.ExistingRuns[0].LatestPhase != "Verify" ||
		first.ExistingRuns[0].Recovery == nil ||
		first.ExistingRuns[0].Recovery.NextAction != "retry_workflow_node" ||
		first.ExistingRunGoalScope != "unbound" {
		t.Fatalf("recommend unbound existing runs = %+v scope=%s", first.ExistingRuns, first.ExistingRunGoalScope)
	}
	if len(first.CurrentGoalRuns) != 0 {
		t.Fatalf("unbound recommend must not output current Goal runs: %+v", first.CurrentGoalRuns)
	}
	if len(first.SuggestedNextTools) != 4 ||
		first.SuggestedNextTools[1].Name != "list_workflow_runs" ||
		workflowString(first.SuggestedNextTools[1].Args["goal_scope"]) != "unbound" ||
		first.SuggestedNextTools[2].Name != "get_workflow_run" ||
		workflowString(first.SuggestedNextTools[2].Args["goal_scope"]) != "unbound" ||
		workflowString(first.SuggestedNextTools[2].Args["run_id"]) != "run-release-unbound" {
		t.Fatalf("recommend unbound next tools = %+v", first.SuggestedNextTools)
	}
	if !workflowStringSliceContains(result.DecisionGuidance.SelectionFlow, "Use list_workflow_runs with goal_scope=unbound before starting a new run when no Goal is active, so existing Room runs can be recovered, waited on, or reused.") {
		t.Fatalf("recommend unbound selection flow = %+v", result.DecisionGuidance.SelectionFlow)
	}
}

func TestRecommendWorkflowsReturnsCreationFallbackWhenNoCommandMatches(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)
	definition, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "daily-note",
		Title:       "Daily Note",
		Description: "Write a short daily note.",
		Script:      "return { status: 'succeeded' }",
		Metadata: map[string]any{
			"when_to_use":  "Use for a simple note.",
			"capabilities": []string{"tool"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.UpdateDefinition(ctx, definition.WorkflowID, protocol.UpdateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Metadata: map[string]any{
			"when_to_use":  "Use for a simple note.",
			"capabilities": []string{"tool"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.RecommendWorkflows(ctx, protocol.RecommendWorkflowRequest{
		OwnerUserID: "owner-1",
		RoomID:      "room-1",
		Task:        "Coordinate a regulated release approval workflow with multiple specialists.",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Items) != 0 {
		t.Fatalf("fallback recommend items = %+v", result.Items)
	}
	if result.Fallback == nil ||
		len(result.Fallback.SuggestedNextTools) != 2 ||
		result.Fallback.SuggestedNextTools[0].Name != "list_workflow_templates" ||
		result.Fallback.SuggestedNextTools[1].Name != "create_workflow" {
		t.Fatalf("fallback recommend = %+v", result.Fallback)
	}
}

func TestCreateDefinitionRejectsUnknownWorkflowTemplate(t *testing.T) {
	ctx := context.Background()
	service := newTestService(t)

	created, err := service.CreateDefinition(ctx, protocol.CreateWorkflowDefinitionRequest{
		OwnerUserID: "owner-1",
		Scope:       "room",
		RoomID:      "room-1",
		Name:        "unknown-template",
		Title:       "Unknown template",
		TemplateID:  "missing-template",
	})
	if created != nil || !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("unknown template create = %+v err=%v", created, err)
	}
}

func TestWorkflowTemplateScriptsYieldExpectedCalls(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node is not installed")
	}
	ctx := context.Background()
	for _, templateID := range []string{"room-dag", "tool-preflight", "human-gated", "workflow-composition"} {
		templateID := templateID
		t.Run(templateID, func(t *testing.T) {
			definition := protocol.WorkflowDefinition{
				WorkflowID: "wf-" + templateID,
				Name:       templateID,
				Title:      templateID,
				Script:     DefaultScriptForTemplate(templateID, templateID, "Template syntax test."),
			}
			run := protocol.WorkflowRun{
				RunID:      "run-" + templateID,
				WorkflowID: definition.WorkflowID,
				Input:      map[string]any{"args": "verify template"},
			}
			result, err := executeWorkflowScriptWithNode(ctx, definition, run)
			if err != nil {
				t.Fatalf("template script error: %v", err)
			}
			if !result.Pending {
				t.Fatalf("template script should yield pending work: %+v", result)
			}
			if workflowString(result.State["template_id"]) != templateID ||
				workflowString(result.State["objective"]) != "verify template" {
				t.Fatalf("template state identity = %+v", result.State)
			}
			cursor, _ := workflowMap(result.State["cursor"])
			switch templateID {
			case "tool-preflight":
				if workflowString(cursor["phase"]) != "Tool preflight" ||
					workflowNumber(cursor["step"]) != 1 {
					t.Fatalf("tool template cursor = %+v", cursor)
				}
				if len(result.ToolCalls) != 1 ||
					result.ToolCalls[0].Server != "nexus_workflow" ||
					result.ToolCalls[0].Name != "list_workflows" {
					t.Fatalf("tool template calls = %+v", result.ToolCalls)
				}
			case "human-gated":
				if workflowString(cursor["phase"]) != "Draft" ||
					workflowNumber(cursor["step"]) != 1 {
					t.Fatalf("human template cursor = %+v", cursor)
				}
				if len(result.AgentCalls) != 1 {
					t.Fatalf("template agent calls = %+v", result.AgentCalls)
				}
			case "workflow-composition":
				if workflowString(cursor["phase"]) != "Child workflow" ||
					workflowNumber(cursor["step"]) != 1 {
					t.Fatalf("composition template cursor = %+v", cursor)
				}
				if len(result.WorkflowCalls) != 1 ||
					result.WorkflowCalls[0].Name != "room-flow" ||
					workflowString(result.WorkflowCalls[0].StructuredMetadata["child_command"]) != "room-flow" {
					t.Fatalf("composition template workflow calls = %+v", result.WorkflowCalls)
				}
			default:
				if workflowString(cursor["phase"]) != "Discovery" ||
					workflowNumber(cursor["step"]) != 1 {
					t.Fatalf("room template cursor = %+v", cursor)
				}
				if len(result.AgentCalls) != 1 {
					t.Fatalf("template agent calls = %+v", result.AgentCalls)
				}
				fanOutRun := protocol.WorkflowRun{
					RunID:      "run-" + templateID + "-fanout",
					WorkflowID: definition.WorkflowID,
					Input:      map[string]any{"args": "verify template"},
					NodeRuns: []protocol.WorkflowNodeRun{
						{
							NodeRunID:    "node-discovery",
							RunID:        "run-" + templateID + "-fanout",
							NodeKey:      "discovery",
							Attempt:      1,
							Status:       protocol.WorkflowNodeRunStatusSucceeded,
							ExecutorType: protocol.WorkflowExecutorTypeAgent,
							Input:        map[string]any{"call_key": "agent:discovery"},
							Output: map[string]any{
								"tasks": []any{
									map[string]any{"label": "research", "prompt": "Research evidence"},
									map[string]any{"label": "verify", "prompt": "Verify evidence"},
								},
							},
						},
					},
				}
				fanOutResult, err := executeWorkflowScriptWithNode(ctx, definition, fanOutRun)
				if err != nil {
					t.Fatalf("room template fan-out error: %v", err)
				}
				fanOutCursor, _ := workflowMap(fanOutResult.State["cursor"])
				if !fanOutResult.Pending ||
					workflowString(fanOutCursor["phase"]) != "Parallel work" ||
					len(fanOutResult.AgentCalls) != 2 ||
					fanOutResult.AgentCalls[0].Key != "agent:node:research" ||
					fanOutResult.AgentCalls[1].Key != "agent:node:verify" {
					t.Fatalf("room template fan-out = result=%+v cursor=%+v", fanOutResult.AgentCalls, fanOutCursor)
				}
			}
		})
	}
}

func workflowNumber(value any) int {
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	case float32:
		return int(typed)
	default:
		return 0
	}
}

func workflowStringSliceContains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func workflowPayloadStringListEqual(value any, expected []string) bool {
	switch typed := value.(type) {
	case []string:
		return reflect.DeepEqual(typed, expected)
	case []any:
		actual := make([]string, 0, len(typed))
		for _, item := range typed {
			if text := workflowString(item); text != "" {
				actual = append(actual, text)
			}
		}
		return reflect.DeepEqual(actual, expected)
	default:
		return false
	}
}

func workflowAnySliceContains(values []any, target string) bool {
	for _, value := range values {
		if workflowString(value) == target {
			return true
		}
	}
	return false
}

func workflowTemplateHelperContains(values []protocol.WorkflowTemplateRuntimeHelper, target string) bool {
	return workflowCommandRuntimeHelperContains(values, target)
}

func workflowCommandRuntimeHelperContains(values []protocol.WorkflowTemplateRuntimeHelper, target string) bool {
	for _, value := range values {
		if value.Name == target {
			return true
		}
	}
	return false
}

func workflowTemplateRuleContains(values []protocol.WorkflowTemplateRecoveryRule, target string) bool {
	return workflowCommandRecoveryRuleContains(values, target)
}

func workflowCommandRecoveryRuleContains(values []protocol.WorkflowTemplateRecoveryRule, target string) bool {
	for _, value := range values {
		if value.Title == target {
			return true
		}
	}
	return false
}

func workflowRuntimeHelperMetadataContains(values []any, target string) bool {
	for _, value := range values {
		item, _ := workflowMap(value)
		if workflowString(item["name"]) == target {
			return true
		}
	}
	return false
}

func workflowRecoveryRuleMetadataContains(values []any, target string) bool {
	for _, value := range values {
		item, _ := workflowMap(value)
		if workflowString(item["title"]) == target {
			return true
		}
	}
	return false
}

type fakeWorkflowRoomRunner struct {
	contextValue *protocol.ConversationContextAggregate
	requests     []roomrealtime.ChatRequest
}

func (f *fakeWorkflowRoomRunner) HandleChat(_ context.Context, request roomrealtime.ChatRequest) error {
	f.requests = append(f.requests, request)
	return nil
}

func (f *fakeWorkflowRoomRunner) GetConversationContext(_ context.Context, _ string) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

type blockingWorkflowRoomRunner struct {
	contextValue *protocol.ConversationContextAggregate
	started      chan<- roomrealtime.ChatRequest
	release      <-chan struct{}
	err          error
}

func (f *blockingWorkflowRoomRunner) HandleChat(_ context.Context, request roomrealtime.ChatRequest) error {
	f.started <- request
	<-f.release
	return f.err
}

func (f *blockingWorkflowRoomRunner) GetConversationContext(_ context.Context, _ string) (*protocol.ConversationContextAggregate, error) {
	return f.contextValue, nil
}

type fakeWorkflowChangeNotifier struct {
	events []protocol.WorkflowChangeEvent
}

func (f *fakeWorkflowChangeNotifier) NotifyWorkflowChanged(_ context.Context, event protocol.WorkflowChangeEvent) {
	f.events = append(f.events, event)
}

func (f *fakeWorkflowChangeNotifier) actionCounts() map[string]int {
	counts := map[string]int{}
	for _, event := range f.events {
		counts[event.Action]++
	}
	return counts
}

func newTestService(t *testing.T) *Service {
	t.Helper()
	service, _ := newTestServiceWithDB(t)
	return service
}

func newTestServiceWithDB(t *testing.T) (*Service, *sql.DB) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:workflow-service-test?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	applyWorkflowServiceMigrationFile(t, db, "../../../db/migrations/sqlite/00051_workflows.sql")
	applyWorkflowServiceMigrationFile(t, db, "../../../db/migrations/sqlite/00052_workflow_node_runs.sql")
	applyWorkflowServiceMigrationFile(t, db, "../../../db/migrations/sqlite/00053_workflow_run_execution_snapshot.sql")
	applyWorkflowServiceMigrationFile(t, db, "../../../db/migrations/sqlite/00054_workflow_resumable_created_cursor.sql")
	applyWorkflowServiceMigrationFile(t, db, "../../../db/migrations/sqlite/00055_workflow_dispatches.sql")
	service := NewService(workflowstore.NewRepository(config.Config{DatabaseDriver: "sqlite"}, db))
	service.scriptExecutor = func(context.Context, protocol.WorkflowDefinition, protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{}, nil
	}
	return service, db
}

func setWorkflowScriptCalls(service *Service, builder func(protocol.WorkflowDefinition, protocol.WorkflowRun) []workflowScriptAgentCall) {
	service.scriptExecutor = func(_ context.Context, definition protocol.WorkflowDefinition, run protocol.WorkflowRun) (workflowScriptResult, error) {
		return workflowScriptResult{AgentCalls: builder(definition, run)}, nil
	}
}

func applyWorkflowServiceMigrationFile(t *testing.T, db *sql.DB, path string) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	upSQL := strings.Split(string(body), "-- +goose Down")[0]
	upSQL = strings.ReplaceAll(upSQL, "-- +goose Up", "")
	for _, statement := range strings.Split(upSQL, ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("exec migration %s statement %q: %v", path, statement, err)
		}
	}
}
