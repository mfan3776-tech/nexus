package workflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func TestRepositoryNodeDispatchRequestCodecErrorsAreExplicit(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	run, nodeRun := createRepositoryRunFixture(t, repository, "dispatch-request-codec", "owner-codec", now, true)
	plan := NodeDispatchPlan{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		DispatchID:         "dispatch-request-codec",
		Kind:               protocol.WorkflowDispatchKindAgent,
		Epoch:              1,
		IdempotencyKey:     "dispatch-request-codec-idempotency",
		RequestFingerprint: "dispatch-request-codec-fingerprint",
		Request:            map[string]any{"unsupported": make(chan struct{})},
		LeaseOwner:         "dispatch-request-codec-worker",
		LeaseDuration:      time.Minute,
		Event:              protocol.WorkflowEvent{EventID: "dispatch-request-codec-claim"},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	}
	if _, err := repository.PlanAndClaimNodeDispatch(ctx, plan); !errors.Is(err, ErrNodeDispatchRequestInvalid) {
		t.Fatalf("request encoding error = %v, want %v", err, ErrNodeDispatchRequestInvalid)
	}
	unchanged, err := repository.GetRun(ctx, run.OwnerUserID, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Revision != run.Revision || unchanged.NodeRuns[0].Dispatch != nil {
		t.Fatalf("invalid request mutated canonical run = %+v", unchanged)
	}

	plan.Request = map[string]any{"content": "durable canonical request"}
	claim, err := repository.PlanAndClaimNodeDispatch(ctx, plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repository.db.ExecContext(
		ctx,
		"UPDATE workflow_dispatches SET request_json = ? WHERE dispatch_id = ?",
		"{",
		claim.Dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err = repository.GetNodeDispatchRequest(
		ctx,
		run.OwnerUserID,
		run.RunID,
		nodeRun.NodeRunID,
		claim.Dispatch.DispatchID,
	); !errors.Is(err, ErrNodeDispatchRequestInvalid) {
		t.Fatalf("corrupt request decoding error = %v, want %v", err, ErrNodeDispatchRequestInvalid)
	}
}

func TestRepositoryAbandonsAmbiguousDispatchOnlyAfterFencedReplacementDecision(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	run, nodeRun := createRepositoryRunFixture(t, repository, "dispatch-abandoned", "owner-abandoned", now, true)
	claim := claimRepositoryDispatchForRecovery(
		t,
		repository,
		*run,
		nodeRun,
		"dispatch-abandoned-claim",
		protocol.WorkflowDispatchKindRoom,
	)
	ambiguousAt := now.Add(time.Minute)
	ambiguous, err := repository.MarkNodeDispatchAmbiguous(ctx, NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   claim.Dispatch.DispatchID,
		LeaseOwner:   claim.Dispatch.LeaseOwner,
		FencingToken: claim.Dispatch.FencingToken,
		ExternalID:   "admission-ambiguous",
		Receipt:      map[string]any{"accepted": true, "runtime_attached": false},
		Error:        "Room acknowledgement was lost after admission",
		OccurredAt:   ambiguousAt,
		Event: protocol.WorkflowEvent{
			EventID:   "dispatch-abandoned-ambiguous",
			EventType: "node_dispatch_ambiguous",
			CreatedAt: ambiguousAt,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ambiguous.Dispatch.Status != protocol.WorkflowDispatchStatusAmbiguous {
		t.Fatalf("ambiguous dispatch = %+v", ambiguous.Dispatch)
	}

	settledAt := ambiguousAt.Add(time.Minute)
	outcome := NodeDispatchOutcome{
		OwnerUserID:  run.OwnerUserID,
		RunID:        run.RunID,
		NodeRunID:    nodeRun.NodeRunID,
		DispatchID:   claim.Dispatch.DispatchID,
		LeaseOwner:   claim.Dispatch.LeaseOwner,
		FencingToken: claim.Dispatch.FencingToken,
		ExternalID:   "admission-detached",
		Receipt:      map[string]any{"accepted": true, "runtime_attached": false},
		Error:        "durable replacement superseded detached admission",
		OccurredAt:   settledAt,
		Event: protocol.WorkflowEvent{
			EventID:   "dispatch-abandoned-settled",
			EventType: "node_dispatch_settled",
			CreatedAt: settledAt,
		},
	}
	settled, err := repository.MarkNodeDispatchAbandoned(ctx, outcome)
	if err != nil {
		t.Fatal(err)
	}
	if !settled.Applied ||
		settled.Dispatch.Status != protocol.WorkflowDispatchStatusSettled ||
		settled.Dispatch.ExternalID != outcome.ExternalID ||
		settled.Dispatch.SettledAt == nil ||
		!settled.Dispatch.SettledAt.Equal(settledAt) ||
		settled.Dispatch.Receipt["runtime_attached"] != false {
		t.Fatalf("abandoned dispatch settlement = %+v", settled)
	}
	replayed, err := repository.MarkNodeDispatchAbandoned(ctx, outcome)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Applied || replayed.RunRevision != settled.RunRevision {
		t.Fatalf("abandoned dispatch replay = %+v, first = %+v", replayed, settled)
	}
	nextDueAt, err := repository.NextNodeDispatchRecoveryAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nextDueAt != nil {
		t.Fatalf("settled abandoned dispatch remained recoverable at %v", nextDueAt)
	}
}

func TestRepositoryListsOwnerBoundExpiredDispatchRecoveryTargets(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)

	dueRun, dueNode := createRepositoryRunFixture(t, repository, "dispatch-due", "owner-due", now, true)
	futureRun, futureNode := createRepositoryRunFixture(t, repository, "dispatch-future", "owner-future", now, true)
	terminalRun, terminalNode := createRepositoryRunFixture(t, repository, "dispatch-terminal", "owner-terminal", now, true)
	ambiguousRun, ambiguousNode := createRepositoryRunFixture(t, repository, "dispatch-ambiguous", "owner-ambiguous", now, true)
	toolRun, toolNode := createRepositoryRunFixture(t, repository, "dispatch-tool", "owner-tool", now, true)

	dueClaim := claimRepositoryDispatchForRecovery(t, repository, *dueRun, dueNode, "dispatch-due-claim", protocol.WorkflowDispatchKindAgent)
	futureClaim := claimRepositoryDispatchForRecovery(t, repository, *futureRun, futureNode, "dispatch-future-claim", protocol.WorkflowDispatchKindAgent)
	terminalClaim := claimRepositoryDispatchForRecovery(t, repository, *terminalRun, terminalNode, "dispatch-terminal-claim", protocol.WorkflowDispatchKindAgent)
	ambiguousClaim := claimRepositoryDispatchForRecovery(t, repository, *ambiguousRun, ambiguousNode, "dispatch-ambiguous-claim", protocol.WorkflowDispatchKindRoom)
	toolClaim := claimRepositoryDispatchForRecovery(t, repository, *toolRun, toolNode, "dispatch-tool-claim", protocol.WorkflowDispatchKind("tool"))

	dueAt := now.Add(-time.Minute)
	futureAt := now.Add(2 * time.Minute)
	terminalAt := now.Add(-2 * time.Minute)
	ambiguousAt := now.Add(-3 * time.Minute)
	toolAmbiguousAt := now.Add(-4 * time.Minute)
	for dispatchID, leaseExpiresAt := range map[string]time.Time{
		dueClaim.Dispatch.DispatchID:      dueAt,
		futureClaim.Dispatch.DispatchID:   futureAt,
		terminalClaim.Dispatch.DispatchID: terminalAt,
	} {
		if _, err := repository.db.ExecContext(
			ctx,
			"UPDATE workflow_dispatches SET lease_expires_at = ? WHERE dispatch_id = ?",
			leaseExpiresAt,
			dispatchID,
		); err != nil {
			t.Fatal(err)
		}
	}
	for dispatchID, updatedAt := range map[string]time.Time{
		ambiguousClaim.Dispatch.DispatchID: ambiguousAt,
		toolClaim.Dispatch.DispatchID:      toolAmbiguousAt,
	} {
		if _, err := repository.db.ExecContext(
			ctx,
			"UPDATE workflow_dispatches SET status = ?, lease_expires_at = NULL, updated_at = ? WHERE dispatch_id = ?",
			protocol.WorkflowDispatchStatusAmbiguous,
			updatedAt,
			dispatchID,
		); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repository.db.ExecContext(
		ctx,
		"UPDATE workflow_runs SET status = ? WHERE run_id = ?",
		protocol.WorkflowRunStatusCancelled,
		terminalRun.RunID,
	); err != nil {
		t.Fatal(err)
	}

	targets, err := repository.ListDueNodeDispatchRecoveryTargets(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 ||
		!nodeDispatchRecoveryTargetsContain(
			targets,
			dueRun.OwnerUserID,
			dueRun.RunID,
			dueNode.NodeRunID,
			dueClaim.Dispatch.DispatchID,
		) ||
		!nodeDispatchRecoveryTargetsContain(
			targets,
			ambiguousRun.OwnerUserID,
			ambiguousRun.RunID,
			ambiguousNode.NodeRunID,
			ambiguousClaim.Dispatch.DispatchID,
		) ||
		nodeDispatchRecoveryTargetsContain(
			targets,
			toolRun.OwnerUserID,
			toolRun.RunID,
			toolNode.NodeRunID,
			toolClaim.Dispatch.DispatchID,
		) {
		t.Fatalf("due recovery targets = %+v", targets)
	}
	nextDueAt, err := repository.NextNodeDispatchRecoveryAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nextDueAt == nil || !nextDueAt.Equal(ambiguousAt) {
		t.Fatalf("next recovery at = %v, want %v", nextDueAt, ambiguousAt)
	}
	if _, err := repository.db.ExecContext(
		ctx,
		"UPDATE workflow_dispatches SET status = ?, updated_at = ? WHERE dispatch_id = ?",
		protocol.WorkflowDispatchStatusAccepted,
		now,
		ambiguousClaim.Dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	nextDueAt, err = repository.NextNodeDispatchRecoveryAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nextDueAt == nil || !nextDueAt.Equal(dueAt) {
		t.Fatalf("next claimed recovery at = %v, want %v", nextDueAt, dueAt)
	}
	targets, err = repository.ListDueNodeDispatchRecoveryTargets(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 ||
		!nodeDispatchRecoveryTargetsContain(
			targets,
			ambiguousRun.OwnerUserID,
			ambiguousRun.RunID,
			ambiguousNode.NodeRunID,
			ambiguousClaim.Dispatch.DispatchID,
		) {
		t.Fatalf("accepted pending projection targets = %+v", targets)
	}
	if _, err := repository.db.ExecContext(
		ctx,
		"UPDATE workflow_node_runs SET status = ? WHERE node_run_id = ?",
		protocol.WorkflowNodeRunStatusRunning,
		ambiguousNode.NodeRunID,
	); err != nil {
		t.Fatal(err)
	}

	dueLaterAt := now.Add(3 * time.Minute)
	if _, err := repository.db.ExecContext(
		ctx,
		"UPDATE workflow_dispatches SET lease_expires_at = ? WHERE dispatch_id = ?",
		dueLaterAt,
		dueClaim.Dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	nextDueAt, err = repository.NextNodeDispatchRecoveryAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nextDueAt == nil || !nextDueAt.Equal(now) {
		t.Fatalf("accepted running verification at = %v, want %v", nextDueAt, now)
	}
	targets, err = repository.ListDueNodeDispatchRecoveryTargets(ctx, now, 10)
	if err != nil {
		t.Fatal(err)
	}
	if !nodeDispatchRecoveryTargetsContain(
		targets,
		ambiguousRun.OwnerUserID,
		ambiguousRun.RunID,
		ambiguousNode.NodeRunID,
		ambiguousClaim.Dispatch.DispatchID,
	) {
		t.Fatalf("accepted running verification target missing: %+v", targets)
	}
	acceptedVerificationAt := now.Add(4 * time.Minute)
	if _, err := repository.db.ExecContext(
		ctx,
		"UPDATE workflow_dispatches SET recovery_not_before = ? WHERE dispatch_id = ?",
		acceptedVerificationAt,
		ambiguousClaim.Dispatch.DispatchID,
	); err != nil {
		t.Fatal(err)
	}
	nextDueAt, err = repository.NextNodeDispatchRecoveryAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nextDueAt == nil || !nextDueAt.Equal(futureAt) {
		t.Fatalf("next future recovery at = %v, want %v", nextDueAt, futureAt)
	}

	if _, err := repository.db.ExecContext(
		ctx,
		"UPDATE workflow_node_runs SET status = ? WHERE node_run_id = ?",
		protocol.WorkflowNodeRunStatusSucceeded,
		futureNode.NodeRunID,
	); err != nil {
		t.Fatal(err)
	}
	nextDueAt, err = repository.NextNodeDispatchRecoveryAt(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if nextDueAt == nil || !nextDueAt.Equal(dueLaterAt) {
		t.Fatalf("next active-node recovery at = %v, want %v", nextDueAt, dueLaterAt)
	}
}

func claimRepositoryDispatchForRecovery(
	t *testing.T,
	repository *Repository,
	run protocol.WorkflowRun,
	nodeRun protocol.WorkflowNodeRun,
	dispatchID string,
	kind protocol.WorkflowDispatchKind,
) NodeDispatchClaimResult {
	t.Helper()
	claim, err := repository.PlanAndClaimNodeDispatch(context.Background(), NodeDispatchPlan{
		OwnerUserID:        run.OwnerUserID,
		RunID:              run.RunID,
		NodeRunID:          nodeRun.NodeRunID,
		DispatchID:         dispatchID,
		Kind:               kind,
		Epoch:              1,
		IdempotencyKey:     dispatchID + "-idempotency",
		RequestFingerprint: dispatchID + "-fingerprint",
		LeaseOwner:         dispatchID + "-worker",
		LeaseDuration:      time.Minute,
		Event: protocol.WorkflowEvent{
			EventID: dispatchID + "-event",
		},
		Guard: RunTransitionGuard{
			ExpectedRevision: run.Revision,
			AllowedStatuses:  []protocol.WorkflowRunStatus{run.Status},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !claim.Acquired {
		t.Fatalf("dispatch claim was not acquired: %+v", claim)
	}
	return *claim
}

func nodeDispatchRecoveryTargetsContain(
	items []NodeDispatchRecoveryTarget,
	ownerUserID string,
	runID string,
	nodeRunID string,
	dispatchID string,
) bool {
	for _, item := range items {
		if item.OwnerUserID == ownerUserID &&
			item.RunID == runID &&
			item.NodeRunID == nodeRunID &&
			item.DispatchID == dispatchID {
			return true
		}
	}
	return false
}
