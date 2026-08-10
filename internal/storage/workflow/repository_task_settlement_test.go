package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestRepositoryTaskTerminalUpdateAtomicallySettlesAcceptedDispatch(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	run, nodeRun, dispatch := createAcceptedTaskDispatchFixture(
		t,
		repository,
		"task-settlement-atomic",
		now,
	)
	finishedAt := now.Add(time.Minute)
	update := terminalTaskUpdateWithSettlement(*run, nodeRun, dispatch, finishedAt)

	updatedNodeRun, err := repository.ApplyNodeRunTaskUpdate(ctx, update)
	if err != nil {
		t.Fatal(err)
	}
	if updatedNodeRun == nil || updatedNodeRun.Status != protocol.WorkflowNodeRunStatusSucceeded {
		t.Fatalf("terminal node update = %+v", updatedNodeRun)
	}
	after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision != run.Revision+2 ||
		after.LastEventSequence != run.LastEventSequence+2 ||
		len(after.NodeRuns) != 1 ||
		after.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		after.NodeRuns[0].Dispatch == nil ||
		after.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		after.NodeRuns[0].Dispatch.ExternalID != update.TaskID ||
		after.NodeRuns[0].Dispatch.SettledAt == nil ||
		!after.NodeRuns[0].Dispatch.SettledAt.Equal(finishedAt) {
		t.Fatalf("atomic terminal/settlement truth = %+v", after)
	}
	if len(after.Events) < 2 ||
		after.Events[len(after.Events)-2].EventID != update.Event.EventID ||
		after.Events[len(after.Events)-1].EventID != update.DispatchSettlement.Event.EventID {
		t.Fatalf("atomic terminal/settlement events = %+v", after.Events)
	}
}

func TestRepositoryTaskTerminalSettlesDispatchBeforeAcceptanceReceipt(t *testing.T) {
	for _, initialStatus := range []protocol.WorkflowDispatchStatus{
		protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
	} {
		t.Run(string(initialStatus), func(t *testing.T) {
			repository := newTestRepository(t)
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Millisecond)
			prefix := "task-settlement-pre-acceptance-" + string(initialStatus)
			run, nodeRun := createRepositoryRunFixture(t, repository, prefix, prefix+"-owner", now, true)
			claim := claimRepositoryDispatchForRecovery(
				t,
				repository,
				*run,
				nodeRun,
				prefix+"-dispatch",
				protocol.WorkflowDispatchKindAgent,
			)
			dispatch := claim.Dispatch
			if initialStatus == protocol.WorkflowDispatchStatusAmbiguous {
				ambiguous, err := repository.MarkNodeDispatchAmbiguous(ctx, NodeDispatchOutcome{
					OwnerUserID:  run.OwnerUserID,
					RunID:        run.RunID,
					NodeRunID:    nodeRun.NodeRunID,
					DispatchID:   dispatch.DispatchID,
					LeaseOwner:   dispatch.LeaseOwner,
					FencingToken: dispatch.FencingToken,
					Error:        "acceptance receipt was not observed",
					OccurredAt:   now.Add(time.Second),
					Event: protocol.WorkflowEvent{
						EventID:   prefix + "-ambiguous",
						EventType: "node_dispatch_ambiguous",
						CreatedAt: now.Add(time.Second),
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				dispatch = ambiguous.Dispatch
			}
			current, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
			if err != nil {
				t.Fatal(err)
			}
			finishedAt := now.Add(time.Minute)
			update := terminalTaskUpdateWithSettlement(*current, current.NodeRuns[0], dispatch, finishedAt)
			updatedNodeRun, err := repository.ApplyNodeRunTaskUpdate(ctx, update)
			if err != nil {
				t.Fatal(err)
			}
			if updatedNodeRun == nil || updatedNodeRun.Status != protocol.WorkflowNodeRunStatusSucceeded {
				t.Fatalf("terminal node update = %+v", updatedNodeRun)
			}
			after, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
			if err != nil {
				t.Fatal(err)
			}
			settled := after.NodeRuns[0].Dispatch
			if settled == nil ||
				settled.Status != protocol.WorkflowDispatchStatusSettled ||
				settled.ExternalID != update.TaskID ||
				settled.AcceptedAt == nil ||
				!settled.AcceptedAt.Equal(finishedAt) ||
				settled.SettledAt == nil ||
				!settled.SettledAt.Equal(finishedAt) {
				t.Fatalf("terminal evidence did not settle %s dispatch: %+v", initialStatus, settled)
			}
		})
	}
}

func TestRepositorySettlementFailureRollsBackTerminalTruthAndLateTerminalCannotOverwriteWinner(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	run, nodeRun, dispatch := createAcceptedTaskDispatchFixture(
		t,
		repository,
		"task-settlement-rollback",
		now,
	)
	finishedAt := now.Add(time.Minute)
	update := terminalTaskUpdateWithSettlement(*run, nodeRun, dispatch, finishedAt)
	update.DispatchSettlement.FencingToken++

	updatedNodeRun, err := repository.ApplyNodeRunTaskUpdate(ctx, update)
	if !errors.Is(err, ErrNodeDispatchFenceConflict) || updatedNodeRun != nil {
		t.Fatalf("settlement fence failure = node:%+v err:%v", updatedNodeRun, err)
	}
	afterFailure, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterFailure.Revision != run.Revision ||
		afterFailure.LastEventSequence != run.LastEventSequence ||
		afterFailure.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusPending ||
		afterFailure.NodeRuns[0].TaskID != "" ||
		afterFailure.NodeRuns[0].Dispatch == nil ||
		afterFailure.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusAccepted {
		t.Fatalf("failed settlement leaked terminal truth = %+v", afterFailure)
	}

	update.Guard.ExpectedRevision = afterFailure.Revision
	update.DispatchSettlement.FencingToken = dispatch.FencingToken
	winner, err := repository.ApplyNodeRunTaskUpdate(ctx, update)
	if err != nil || winner == nil || winner.Status != protocol.WorkflowNodeRunStatusSucceeded {
		t.Fatalf("terminal winner = node:%+v err:%v", winner, err)
	}
	afterWinner, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}

	late := update
	late.Status = protocol.WorkflowNodeRunStatusFailed
	late.Error = "late conflicting failure"
	late.Event = protocol.WorkflowEvent{
		EventID:   "task-settlement-rollback-late-failure",
		RunID:     run.RunID,
		EventType: "node_task_failed",
		CreatedAt: finishedAt.Add(time.Minute),
	}
	late.DispatchSettlement = nil
	late.Guard.ExpectedRevision = afterWinner.Revision
	lateNodeRun, err := repository.ApplyNodeRunTaskUpdate(ctx, late)
	if err != nil || lateNodeRun != nil {
		t.Fatalf("late terminal update = node:%+v err:%v", lateNodeRun, err)
	}
	afterLate, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if afterLate.Revision != afterWinner.Revision ||
		afterLate.LastEventSequence != afterWinner.LastEventSequence ||
		afterLate.NodeRuns[0].Status != protocol.WorkflowNodeRunStatusSucceeded ||
		afterLate.NodeRuns[0].Dispatch == nil ||
		afterLate.NodeRuns[0].Dispatch.Status != protocol.WorkflowDispatchStatusSettled {
		t.Fatalf("late terminal changed first-write truth = %+v", afterLate)
	}
}

func createAcceptedTaskDispatchFixture(
	t *testing.T,
	repository *Repository,
	prefix string,
	now time.Time,
) (*protocol.WorkflowRun, protocol.WorkflowNodeRun, protocol.WorkflowDispatch) {
	t.Helper()
	run, nodeRun := createRepositoryRunFixture(t, repository, prefix, prefix+"-owner", now, true)
	claim := claimRepositoryDispatchForRecovery(
		t,
		repository,
		*run,
		nodeRun,
		prefix+"-dispatch",
		protocol.WorkflowDispatchKindAgent,
	)
	acceptedAt := now.Add(time.Second)
	accepted, err := repository.MarkNodeDispatchAccepted(context.Background(), NodeDispatchAcceptance{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   claim.Dispatch.DispatchID,
		LeaseOwner:   claim.Dispatch.LeaseOwner,
		FencingToken: claim.Dispatch.FencingToken,
		ExternalID:   prefix + "-admission",
		AcceptedAt:   acceptedAt,
		Event: protocol.WorkflowEvent{
			EventID:   prefix + "-dispatch-accepted",
			RunID:     run.RunID,
			EventType: "node_dispatch_accepted",
			CreatedAt: acceptedAt,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	current, err := repository.GetRun(context.Background(), run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	return current, current.NodeRuns[0], accepted.Dispatch
}

func terminalTaskUpdateWithSettlement(
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	dispatch protocol.WorkflowDispatch,
	finishedAt time.Time,
) NodeRunTaskUpdate {
	taskID := run.RunID + "-task"
	return NodeRunTaskUpdate{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		PreferredNodeRunID: nodeRun.NodeRunID,
		TaskID:             taskID,
		Status:             protocol.WorkflowNodeRunStatusSucceeded,
		Output:             map[string]any{"result": "complete"},
		StartedAt:          &finishedAt,
		FinishedAt:         &finishedAt,
		Event: protocol.WorkflowEvent{
			EventID:   run.RunID + "-task-succeeded",
			RunID:     run.RunID,
			NodeID:    nodeRun.NodeID,
			EventType: "node_task_succeeded",
			CreatedAt: finishedAt,
		},
		DispatchSettlement: &NodeDispatchOutcome{
			OwnerUserID:  run.OwnerUserID,
			RunID:        run.RunID,
			NodeRunID:    nodeRun.NodeRunID,
			DispatchID:   dispatch.DispatchID,
			LeaseOwner:   dispatch.LeaseOwner,
			FencingToken: dispatch.FencingToken,
			ExternalID:   taskID,
			Receipt: map[string]any{
				"task_id": taskID,
				"status":  protocol.WorkflowNodeRunStatusSucceeded,
			},
			OccurredAt: finishedAt,
			Event: protocol.WorkflowEvent{
				EventID:   run.RunID + "-dispatch-settled",
				RunID:     run.RunID,
				NodeID:    nodeRun.NodeID,
				EventType: "node_dispatch_settled",
				CreatedAt: finishedAt,
			},
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	}
}
