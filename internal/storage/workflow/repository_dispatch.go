// INPUT: Owner-scoped node dispatch plans, run CAS guards, lease holders, fencing tokens, external receipts, and process recovery windows.
// OUTPUT: Transactional dispatch identity/claim/acceptance/outcome truth, latest-dispatch hydration, and owner-bound safe-reclaim targets.
// POS: Workflow outbound side-effect linearization and reclaim boundary; external senders act only after acquiring its fenced lease.
package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// PlanAndClaimNodeDispatch creates one durable dispatch identity or reclaims its expired lease.
func (r *Repository) PlanAndClaimNodeDispatch(ctx context.Context, plan NodeDispatchPlan) (*NodeDispatchClaimResult, error) {
	if err := normalizeNodeDispatchPlan(&plan); err != nil {
		return nil, err
	}
	requestJSON, err := json.Marshal(plan.Request)
	if err != nil {
		return nil, fmt.Errorf("%w: encode canonical envelope: %v", ErrNodeDispatchRequestInvalid, err)
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	now := time.Now().UTC()
	current, err := r.findNodeDispatchForPlanTx(ctx, tx, plan)
	if err != nil {
		return nil, err
	}
	if current != nil {
		if err := validateNodeDispatchIdentity(*current, plan); err != nil {
			return nil, err
		}
		switch current.Status {
		case protocol.WorkflowDispatchStatusAccepted, protocol.WorkflowDispatchStatusSettled:
			revision, revisionErr := r.runRevisionTx(ctx, tx, plan.OwnerUserID, plan.RunID)
			if revisionErr != nil {
				return nil, revisionErr
			}
			return &NodeDispatchClaimResult{
				Dispatch:        *current,
				AlreadyAccepted: true,
				RunRevision:     revision,
			}, nil
		case protocol.WorkflowDispatchStatusClaimed:
			if current.LeaseExpiresAt != nil && current.LeaseExpiresAt.After(now) {
				revision, revisionErr := r.runRevisionTx(ctx, tx, plan.OwnerUserID, plan.RunID)
				if revisionErr != nil {
					return nil, revisionErr
				}
				return &NodeDispatchClaimResult{
					Dispatch:    *current,
					RunRevision: revision,
				}, nil
			}
		case protocol.WorkflowDispatchStatusAmbiguous:
			if !plan.ReclaimAmbiguous {
				revision, revisionErr := r.runRevisionTx(ctx, tx, plan.OwnerUserID, plan.RunID)
				if revisionErr != nil {
					return nil, revisionErr
				}
				return &NodeDispatchClaimResult{
					Dispatch:    *current,
					RunRevision: revision,
				}, nil
			}
		case protocol.WorkflowDispatchStatusFailed:
			revision, revisionErr := r.runRevisionTx(ctx, tx, plan.OwnerUserID, plan.RunID)
			if revisionErr != nil {
				return nil, revisionErr
			}
			return &NodeDispatchClaimResult{
				Dispatch:    *current,
				RunRevision: revision,
			}, nil
		}
	}

	if err := r.guardDispatchRunTx(ctx, tx, plan.OwnerUserID, plan.RunID, plan.Guard, now); err != nil {
		if errors.Is(err, ErrRunTransitionConflict) {
			if rollbackErr := tx.Rollback(); rollbackErr != nil && rollbackErr != sql.ErrTxDone {
				return nil, rollbackErr
			}
			committed = true
			resolved, ok, resolveErr := r.resolveNodeDispatchClaimConflict(ctx, plan, now)
			if resolveErr != nil {
				return nil, resolveErr
			}
			if ok {
				return resolved, nil
			}
		}
		return nil, err
	}
	nodeID, err := r.guardActiveDispatchNodeTx(ctx, tx, plan.OwnerUserID, plan.RunID, plan.NodeRunID, now)
	if err != nil {
		return nil, err
	}

	leaseExpiresAt := now.Add(plan.LeaseDuration)
	if current == nil {
		collision, collisionErr := r.nodeDispatchIdentityExistsTx(ctx, tx, plan.DispatchID, plan.IdempotencyKey)
		if collisionErr != nil {
			return nil, collisionErr
		}
		if collision {
			return nil, ErrNodeDispatchIdentityConflict
		}
		query := `INSERT INTO workflow_dispatches (
    dispatch_id,
    run_id,
    node_run_id,
    kind,
    epoch,
    idempotency_key,
    request_fingerprint,
    request_json,
    status,
    lease_owner,
    lease_expires_at,
    fencing_token,
    attempt,
    round_id,
    user_message_id,
    external_id,
    redispatch_source,
    receipt_json,
    last_error,
    accepted_at,
    settled_at,
    created_at,
    updated_at
) VALUES (` + r.bindList(23) + `)`
		if _, err = tx.ExecContext(
			ctx,
			query,
			plan.DispatchID,
			plan.RunID,
			plan.NodeRunID,
			plan.Kind,
			plan.Epoch,
			plan.IdempotencyKey,
			plan.RequestFingerprint,
			string(requestJSON),
			protocol.WorkflowDispatchStatusClaimed,
			plan.LeaseOwner,
			leaseExpiresAt,
			1,
			1,
			nullString(plan.RoundID),
			nullString(plan.UserMessageID),
			nil,
			nullString(plan.RedispatchSource),
			"{}",
			"",
			nil,
			nil,
			now,
			now,
		); err != nil {
			return nil, fmt.Errorf("insert Workflow node dispatch: %w", err)
		}
	} else {
		result, updateErr := tx.ExecContext(
			ctx,
			`UPDATE workflow_dispatches SET
    status = `+r.bind(1)+`,
    lease_owner = `+r.bind(2)+`,
    lease_expires_at = `+r.bind(3)+`,
    recovery_not_before = NULL,
    fencing_token = fencing_token + 1,
    attempt = attempt + 1,
    last_error = '',
    updated_at = `+r.bind(4)+`
WHERE dispatch_id = `+r.bind(5)+`
  AND fencing_token = `+r.bind(6)+`
  AND (
      status IN (`+r.bind(7)+`, `+r.bind(8)+`)
      OR (status = `+r.bind(9)+` AND `+r.bind(10)+`)
  )
  AND (lease_expires_at IS NULL OR lease_expires_at <= `+r.bind(11)+`)`,
			protocol.WorkflowDispatchStatusClaimed,
			plan.LeaseOwner,
			leaseExpiresAt,
			now,
			current.DispatchID,
			current.FencingToken,
			protocol.WorkflowDispatchStatusPlanned,
			protocol.WorkflowDispatchStatusClaimed,
			protocol.WorkflowDispatchStatusAmbiguous,
			plan.ReclaimAmbiguous,
			now,
		)
		if updateErr != nil {
			return nil, updateErr
		}
		if err = requireWorkflowTransitionRowsAffected(result, true); err != nil {
			return nil, err
		}
	}

	claimed, err := r.getNodeDispatchTx(ctx, tx, plan.OwnerUserID, plan.RunID, plan.NodeRunID, plan.DispatchID)
	if err != nil {
		return nil, err
	}
	event := dispatchTransitionEvent(plan.Event, plan.RunID, nodeID, claimed, "node_dispatch_claimed", "Workflow node dispatch claimed")
	insertedEvent, err := r.insertEvent(ctx, tx, plan.RunID, event)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return &NodeDispatchClaimResult{
		Dispatch:    claimed,
		Acquired:    true,
		RunRevision: insertedEvent.RunRevision,
		Event:       &insertedEvent,
	}, nil
}

// GetNodeDispatchRequest returns the immutable internal request envelope for one owner-scoped dispatch.
func (r *Repository) GetNodeDispatchRequest(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	dispatchID string,
) (map[string]any, error) {
	if r == nil || r.db == nil {
		return nil, ErrNodeDispatchNotFound
	}
	var requestJSON string
	err := r.db.QueryRowContext(
		ctx,
		`SELECT request_json
FROM workflow_dispatches
WHERE dispatch_id = `+r.bind(1)+`
  AND run_id = `+r.bind(2)+`
  AND node_run_id = `+r.bind(3)+`
  AND EXISTS (
      SELECT 1
      FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_dispatches.run_id
        AND workflow_runs.owner_user_id = `+r.bind(4)+`
  )`,
		strings.TrimSpace(dispatchID),
		strings.TrimSpace(runID),
		strings.TrimSpace(nodeRunID),
		strings.TrimSpace(ownerUserID),
	).Scan(&requestJSON)
	if err == sql.ErrNoRows {
		return nil, ErrNodeDispatchNotFound
	}
	if err != nil {
		return nil, err
	}
	var request map[string]any
	if err := json.Unmarshal([]byte(requestJSON), &request); err != nil || request == nil {
		if err == nil {
			err = errors.New("canonical envelope is null")
		}
		return nil, fmt.Errorf("%w: decode canonical envelope: %v", ErrNodeDispatchRequestInvalid, err)
	}
	return request, nil
}

// DeferNodeDispatchRecovery moves one exact active outbox entry's next recovery deadline forward.
// This scheduler metadata does not change dispatch delivery truth or the Workflow aggregate revision.
func (r *Repository) DeferNodeDispatchRecovery(
	ctx context.Context,
	target NodeDispatchRecoveryTarget,
	notBefore time.Time,
) error {
	if r == nil || r.db == nil {
		return ErrNodeDispatchNotFound
	}
	target.OwnerUserID = strings.TrimSpace(target.OwnerUserID)
	target.RunID = strings.TrimSpace(target.RunID)
	target.NodeRunID = strings.TrimSpace(target.NodeRunID)
	target.DispatchID = strings.TrimSpace(target.DispatchID)
	if target.OwnerUserID == "" ||
		target.RunID == "" ||
		target.NodeRunID == "" ||
		target.DispatchID == "" {
		return ErrNodeDispatchNotFound
	}
	if notBefore.IsZero() {
		notBefore = time.Now().UTC()
	} else {
		notBefore = notBefore.UTC()
	}
	_, err := r.db.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    recovery_not_before = CASE
        WHEN recovery_not_before IS NULL OR recovery_not_before < `+r.bind(1)+` THEN `+r.bind(2)+`
        ELSE recovery_not_before
    END
WHERE dispatch_id = `+r.bind(3)+`
  AND run_id = `+r.bind(4)+`
  AND node_run_id = `+r.bind(5)+`
  AND status IN (`+r.bind(6)+`, `+r.bind(7)+`, `+r.bind(8)+`, `+r.bind(9)+`)
  AND EXISTS (
      SELECT 1
      FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_dispatches.run_id
        AND workflow_runs.owner_user_id = `+r.bind(10)+`
  )`,
		notBefore,
		notBefore,
		target.DispatchID,
		target.RunID,
		target.NodeRunID,
		protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		protocol.WorkflowDispatchStatusFailed,
		target.OwnerUserID,
	)
	return err
}

// ListDueNodeDispatchRecoveryTargets returns exact latest Room-backed outbox entries that are reclaimable
// were accepted but still need their pending node projection committed, or
// failed before the matching node/run failure projection committed.
// The process-wide scan always returns the canonical run owner so every subsequent mutation remains owner-scoped.
func (r *Repository) ListDueNodeDispatchRecoveryTargets(
	ctx context.Context,
	through time.Time,
	limit int,
) ([]NodeDispatchRecoveryTarget, error) {
	if r == nil || r.db == nil {
		return nil, nil
	}
	if through.IsZero() {
		through = time.Now().UTC()
	} else {
		through = through.UTC()
	}
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT
    workflow_runs.owner_user_id,
    workflow_dispatches.run_id,
    workflow_dispatches.node_run_id,
    workflow_dispatches.dispatch_id
FROM workflow_dispatches
INNER JOIN workflow_runs
    ON workflow_runs.run_id = workflow_dispatches.run_id
INNER JOIN workflow_node_runs
    ON workflow_node_runs.node_run_id = workflow_dispatches.node_run_id
WHERE (
    (
        workflow_dispatches.status = `+r.bind(1)+`
        AND workflow_dispatches.lease_expires_at IS NOT NULL
        AND workflow_dispatches.lease_expires_at <= `+r.bind(2)+`
    )
    OR (
        workflow_dispatches.status = `+r.bind(3)+`
        AND workflow_dispatches.updated_at <= `+r.bind(4)+`
    )
    OR (
        workflow_dispatches.status = `+r.bind(5)+`
        AND workflow_dispatches.updated_at <= `+r.bind(6)+`
    )
    OR (
        workflow_dispatches.status = `+r.bind(7)+`
        AND workflow_dispatches.updated_at <= `+r.bind(8)+`
    )
)
  AND workflow_dispatches.kind IN (`+r.bind(9)+`, `+r.bind(10)+`)
  AND workflow_runs.status IN (`+r.bind(11)+`, `+r.bind(12)+`)
  AND workflow_node_runs.status IN (`+r.bind(13)+`, `+r.bind(14)+`)
  AND NOT EXISTS (
      SELECT 1
      FROM workflow_dispatches AS newer_dispatch
      WHERE newer_dispatch.node_run_id = workflow_dispatches.node_run_id
        AND newer_dispatch.epoch > workflow_dispatches.epoch
  )
  AND (
      workflow_dispatches.recovery_not_before IS NULL
      OR workflow_dispatches.recovery_not_before <= `+r.bind(15)+`
  )
ORDER BY
    COALESCE(
        workflow_dispatches.recovery_not_before,
        CASE
            WHEN workflow_dispatches.status IN (`+r.bind(16)+`, `+r.bind(17)+`, `+r.bind(18)+`) THEN workflow_dispatches.updated_at
            ELSE workflow_dispatches.lease_expires_at
        END
    ),
    workflow_runs.owner_user_id,
    workflow_dispatches.run_id,
    workflow_dispatches.node_run_id,
    workflow_dispatches.dispatch_id
LIMIT `+r.bind(19),
		protocol.WorkflowDispatchStatusClaimed,
		through,
		protocol.WorkflowDispatchStatusAmbiguous,
		through,
		protocol.WorkflowDispatchStatusAccepted,
		through,
		protocol.WorkflowDispatchStatusFailed,
		through,
		protocol.WorkflowDispatchKindAgent,
		protocol.WorkflowDispatchKindRoom,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning,
		through,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		protocol.WorkflowDispatchStatusFailed,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]NodeDispatchRecoveryTarget, 0)
	for rows.Next() {
		var item NodeDispatchRecoveryTarget
		if err := rows.Scan(&item.OwnerUserID, &item.RunID, &item.NodeRunID, &item.DispatchID); err != nil {
			return nil, err
		}
		item.OwnerUserID = strings.TrimSpace(item.OwnerUserID)
		item.RunID = strings.TrimSpace(item.RunID)
		item.NodeRunID = strings.TrimSpace(item.NodeRunID)
		item.DispatchID = strings.TrimSpace(item.DispatchID)
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// NextNodeDispatchRecoveryAt returns the nearest active latest reclaim or pending projection deadline.
func (r *Repository) NextNodeDispatchRecoveryAt(ctx context.Context) (*time.Time, error) {
	if r == nil || r.db == nil {
		return nil, nil
	}
	var status string
	var leaseExpiresAt sql.NullTime
	var updatedAt time.Time
	var recoveryNotBefore sql.NullTime
	err := r.db.QueryRowContext(
		ctx,
		`SELECT
    workflow_dispatches.status,
    workflow_dispatches.lease_expires_at,
    workflow_dispatches.updated_at,
    workflow_dispatches.recovery_not_before
FROM workflow_dispatches
INNER JOIN workflow_runs
    ON workflow_runs.run_id = workflow_dispatches.run_id
INNER JOIN workflow_node_runs
    ON workflow_node_runs.node_run_id = workflow_dispatches.node_run_id
WHERE (
    (
        workflow_dispatches.status = `+r.bind(1)+`
        AND workflow_dispatches.lease_expires_at IS NOT NULL
    )
    OR workflow_dispatches.status = `+r.bind(2)+`
    OR workflow_dispatches.status = `+r.bind(3)+`
    OR workflow_dispatches.status = `+r.bind(4)+`
)
  AND workflow_dispatches.kind IN (`+r.bind(5)+`, `+r.bind(6)+`)
  AND workflow_runs.status IN (`+r.bind(7)+`, `+r.bind(8)+`)
  AND workflow_node_runs.status IN (`+r.bind(9)+`, `+r.bind(10)+`)
  AND NOT EXISTS (
      SELECT 1
      FROM workflow_dispatches AS newer_dispatch
      WHERE newer_dispatch.node_run_id = workflow_dispatches.node_run_id
        AND newer_dispatch.epoch > workflow_dispatches.epoch
)
ORDER BY
    COALESCE(
        workflow_dispatches.recovery_not_before,
        CASE
            WHEN workflow_dispatches.status IN (`+r.bind(11)+`, `+r.bind(12)+`, `+r.bind(13)+`) THEN workflow_dispatches.updated_at
            ELSE workflow_dispatches.lease_expires_at
        END
    ),
    workflow_dispatches.dispatch_id
LIMIT 1`,
		protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		protocol.WorkflowDispatchStatusFailed,
		protocol.WorkflowDispatchKindAgent,
		protocol.WorkflowDispatchKindRoom,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		protocol.WorkflowDispatchStatusFailed,
	).Scan(&status, &leaseExpiresAt, &updatedAt, &recoveryNotBefore)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	next := updatedAt
	currentStatus := protocol.WorkflowDispatchStatus(strings.TrimSpace(status))
	if currentStatus != protocol.WorkflowDispatchStatusAmbiguous &&
		currentStatus != protocol.WorkflowDispatchStatusAccepted &&
		currentStatus != protocol.WorkflowDispatchStatusFailed {
		if !leaseExpiresAt.Valid {
			return nil, nil
		}
		next = leaseExpiresAt.Time
	}
	if recoveryNotBefore.Valid && recoveryNotBefore.Time.After(next) {
		next = recoveryNotBefore.Time
	}
	next = next.UTC()
	return &next, nil
}

// MarkNodeDispatchAccepted records that the external execution surface accepted this exact fenced send.
func (r *Repository) MarkNodeDispatchAccepted(ctx context.Context, acceptance NodeDispatchAcceptance) (*NodeDispatchUpdateResult, error) {
	if err := normalizeNodeDispatchAcceptance(&acceptance); err != nil {
		return nil, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	current, err := r.getNodeDispatchTx(ctx, tx, acceptance.OwnerUserID, acceptance.RunID, acceptance.NodeRunID, acceptance.DispatchID)
	if err != nil {
		return nil, err
	}
	if err := validateNodeDispatchFence(current, acceptance.LeaseOwner, acceptance.FencingToken); err != nil {
		return nil, err
	}
	if err := r.guardActiveDispatchMutationRunTx(ctx, tx, acceptance.OwnerUserID, acceptance.RunID); err != nil {
		return nil, err
	}
	if current.Status == protocol.WorkflowDispatchStatusAccepted || current.Status == protocol.WorkflowDispatchStatusSettled {
		revision, revisionErr := r.runRevisionTx(ctx, tx, acceptance.OwnerUserID, acceptance.RunID)
		if revisionErr != nil {
			return nil, revisionErr
		}
		return &NodeDispatchUpdateResult{Dispatch: current, RunRevision: revision}, nil
	}
	if current.Status != protocol.WorkflowDispatchStatusClaimed && current.Status != protocol.WorkflowDispatchStatusAmbiguous {
		return nil, fmt.Errorf("%w: cannot accept %s", ErrNodeDispatchStateConflict, current.Status)
	}

	now := acceptance.AcceptedAt
	hasReceipt := len(acceptance.Receipt) > 0
	result, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    status = `+r.bind(1)+`,
    lease_expires_at = NULL,
    recovery_not_before = `+r.bind(2)+`,
    external_id = COALESCE(NULLIF(`+r.bind(3)+`, ''), external_id),
    receipt_json = CASE WHEN `+r.bind(4)+` THEN `+r.bind(5)+` ELSE receipt_json END,
    last_error = '',
    accepted_at = COALESCE(accepted_at, `+r.bind(6)+`),
    updated_at = `+r.bind(7)+`
WHERE dispatch_id = `+r.bind(8)+`
  AND run_id = `+r.bind(9)+`
  AND node_run_id = `+r.bind(10)+`
  AND fencing_token = `+r.bind(11)+`
  AND status IN (`+r.bind(12)+`, `+r.bind(13)+`)
  AND EXISTS (
      SELECT 1 FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_dispatches.run_id
        AND workflow_runs.owner_user_id = `+r.bind(14)+`
        AND workflow_runs.status IN (`+r.bind(15)+`, `+r.bind(16)+`, `+r.bind(17)+`)
  )`,
		protocol.WorkflowDispatchStatusAccepted,
		acceptance.RecoveryNotBefore,
		acceptance.ExternalID,
		hasReceipt,
		marshalMap(acceptance.Receipt),
		now,
		now,
		acceptance.DispatchID,
		acceptance.RunID,
		acceptance.NodeRunID,
		acceptance.FencingToken,
		protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		acceptance.OwnerUserID,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowRunStatusPaused,
	)
	if err != nil {
		return nil, err
	}
	if err = requireDispatchMutationRowsAffected(result); err != nil {
		return nil, err
	}
	accepted, err := r.getNodeDispatchTx(ctx, tx, acceptance.OwnerUserID, acceptance.RunID, acceptance.NodeRunID, acceptance.DispatchID)
	if err != nil {
		return nil, err
	}
	event := dispatchTransitionEvent(acceptance.Event, acceptance.RunID, "", accepted, "node_dispatch_accepted", "Workflow node dispatch accepted")
	insertedEvent, err := r.insertEvent(ctx, tx, acceptance.RunID, event)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return &NodeDispatchUpdateResult{
		Dispatch:    accepted,
		Applied:     true,
		RunRevision: insertedEvent.RunRevision,
		Event:       &insertedEvent,
	}, nil
}

// MarkNodeDispatchFailed records a definitive pre-acceptance send failure.
func (r *Repository) MarkNodeDispatchFailed(ctx context.Context, outcome NodeDispatchOutcome) (*NodeDispatchUpdateResult, error) {
	return r.markNodeDispatchOutcome(
		ctx,
		outcome,
		protocol.WorkflowDispatchStatusFailed,
		protocol.WorkflowDispatchStatusClaimed,
	)
}

// MarkNodeDispatchAmbiguous records that the sender cannot prove whether the external side accepted the send.
func (r *Repository) MarkNodeDispatchAmbiguous(ctx context.Context, outcome NodeDispatchOutcome) (*NodeDispatchUpdateResult, error) {
	return r.markNodeDispatchOutcome(
		ctx,
		outcome,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusClaimed,
	)
}

// MarkNodeDispatchSettled records that an accepted dispatch reached its durable terminal outcome.
func (r *Repository) MarkNodeDispatchSettled(ctx context.Context, outcome NodeDispatchOutcome) (*NodeDispatchUpdateResult, error) {
	return r.markNodeDispatchOutcome(
		ctx,
		outcome,
		protocol.WorkflowDispatchStatusSettled,
		protocol.WorkflowDispatchStatusAccepted,
	)
}

// MarkNodeDispatchAbandoned terminally settles an ambiguous dispatch after a
// durable replacement intent proves the detached execution will not be reused.
func (r *Repository) MarkNodeDispatchAbandoned(ctx context.Context, outcome NodeDispatchOutcome) (*NodeDispatchUpdateResult, error) {
	return r.markNodeDispatchOutcome(
		ctx,
		outcome,
		protocol.WorkflowDispatchStatusSettled,
		protocol.WorkflowDispatchStatusAmbiguous,
	)
}

func (r *Repository) markNodeDispatchOutcome(
	ctx context.Context,
	outcome NodeDispatchOutcome,
	target protocol.WorkflowDispatchStatus,
	allowedStatus protocol.WorkflowDispatchStatus,
) (*NodeDispatchUpdateResult, error) {
	if err := normalizeNodeDispatchOutcome(&outcome); err != nil {
		return nil, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	current, err := r.getNodeDispatchTx(ctx, tx, outcome.OwnerUserID, outcome.RunID, outcome.NodeRunID, outcome.DispatchID)
	if err != nil {
		return nil, err
	}
	if err := validateNodeDispatchFence(current, outcome.LeaseOwner, outcome.FencingToken); err != nil {
		return nil, err
	}
	if err := r.guardActiveDispatchMutationRunTx(ctx, tx, outcome.OwnerUserID, outcome.RunID); err != nil {
		return nil, err
	}
	if current.Status == target {
		revision, revisionErr := r.runRevisionTx(ctx, tx, outcome.OwnerUserID, outcome.RunID)
		if revisionErr != nil {
			return nil, revisionErr
		}
		return &NodeDispatchUpdateResult{Dispatch: current, RunRevision: revision}, nil
	}
	if current.Status != allowedStatus {
		return nil, fmt.Errorf("%w: cannot move %s to %s", ErrNodeDispatchStateConflict, current.Status, target)
	}

	hasReceipt := len(outcome.Receipt) > 0
	settledAt := any(nil)
	if target == protocol.WorkflowDispatchStatusFailed || target == protocol.WorkflowDispatchStatusSettled {
		settledAt = outcome.OccurredAt
	}
	result, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
    status = `+r.bind(1)+`,
    lease_expires_at = NULL,
    recovery_not_before = NULL,
    external_id = COALESCE(NULLIF(`+r.bind(2)+`, ''), external_id),
    receipt_json = CASE WHEN `+r.bind(3)+` THEN `+r.bind(4)+` ELSE receipt_json END,
    last_error = `+r.bind(5)+`,
    settled_at = COALESCE(settled_at, `+r.bind(6)+`),
    updated_at = `+r.bind(7)+`
WHERE dispatch_id = `+r.bind(8)+`
  AND run_id = `+r.bind(9)+`
  AND node_run_id = `+r.bind(10)+`
  AND fencing_token = `+r.bind(11)+`
  AND status = `+r.bind(12)+`
  AND EXISTS (
      SELECT 1 FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_dispatches.run_id
        AND workflow_runs.owner_user_id = `+r.bind(13)+`
        AND workflow_runs.status IN (`+r.bind(14)+`, `+r.bind(15)+`, `+r.bind(16)+`)
  )`,
		target,
		outcome.ExternalID,
		hasReceipt,
		marshalMap(outcome.Receipt),
		outcome.Error,
		settledAt,
		outcome.OccurredAt,
		outcome.DispatchID,
		outcome.RunID,
		outcome.NodeRunID,
		outcome.FencingToken,
		allowedStatus,
		outcome.OwnerUserID,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowRunStatusPaused,
	)
	if err != nil {
		return nil, err
	}
	if err = requireDispatchMutationRowsAffected(result); err != nil {
		return nil, err
	}
	updated, err := r.getNodeDispatchTx(ctx, tx, outcome.OwnerUserID, outcome.RunID, outcome.NodeRunID, outcome.DispatchID)
	if err != nil {
		return nil, err
	}
	defaultEventType := "node_dispatch_" + string(target)
	event := dispatchTransitionEvent(outcome.Event, outcome.RunID, "", updated, defaultEventType, "Workflow node dispatch "+string(target))
	insertedEvent, err := r.insertEvent(ctx, tx, outcome.RunID, event)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return &NodeDispatchUpdateResult{
		Dispatch:    updated,
		Applied:     true,
		RunRevision: insertedEvent.RunRevision,
		Event:       &insertedEvent,
	}, nil
}

func (r *Repository) listLatestNodeDispatches(ctx context.Context, runID string) (map[string]protocol.WorkflowDispatch, error) {
	rows, err := r.db.QueryContext(
		ctx,
		dispatchSelectQuery("run_id = "+r.bind(1)+" ORDER BY node_run_id ASC, epoch DESC"),
		strings.TrimSpace(runID),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make(map[string]protocol.WorkflowDispatch)
	for rows.Next() {
		item, scanErr := scanDispatch(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if _, exists := items[item.NodeRunID]; !exists {
			items[item.NodeRunID] = item
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func (r *Repository) findNodeDispatchForPlanTx(
	ctx context.Context,
	tx *sql.Tx,
	plan NodeDispatchPlan,
) (*protocol.WorkflowDispatch, error) {
	row := tx.QueryRowContext(
		ctx,
		dispatchSelectQuery(
			"run_id = "+r.bind(1)+
				" AND node_run_id = "+r.bind(2)+
				" AND epoch = "+r.bind(3)+
				" AND EXISTS (SELECT 1 FROM workflow_runs WHERE workflow_runs.run_id = workflow_dispatches.run_id AND workflow_runs.owner_user_id = "+r.bind(4)+")",
		),
		plan.RunID,
		plan.NodeRunID,
		plan.Epoch,
		plan.OwnerUserID,
	)
	item, err := scanDispatch(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Repository) resolveNodeDispatchClaimConflict(
	ctx context.Context,
	plan NodeDispatchPlan,
	now time.Time,
) (*NodeDispatchClaimResult, bool, error) {
	row := r.db.QueryRowContext(
		ctx,
		dispatchSelectQuery(
			"run_id = "+r.bind(1)+
				" AND node_run_id = "+r.bind(2)+
				" AND epoch = "+r.bind(3)+
				" AND EXISTS (SELECT 1 FROM workflow_runs WHERE workflow_runs.run_id = workflow_dispatches.run_id AND workflow_runs.owner_user_id = "+r.bind(4)+")",
		),
		plan.RunID,
		plan.NodeRunID,
		plan.Epoch,
		plan.OwnerUserID,
	)
	current, err := scanDispatch(row)
	if err == sql.ErrNoRows {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if err := validateNodeDispatchIdentity(current, plan); err != nil {
		return nil, false, err
	}
	switch current.Status {
	case protocol.WorkflowDispatchStatusAccepted, protocol.WorkflowDispatchStatusSettled:
	case protocol.WorkflowDispatchStatusClaimed:
		if current.LeaseExpiresAt == nil || !current.LeaseExpiresAt.After(now) {
			return nil, false, nil
		}
	case protocol.WorkflowDispatchStatusAmbiguous:
		if plan.ReclaimAmbiguous {
			return nil, false, nil
		}
	case protocol.WorkflowDispatchStatusFailed:
	default:
		return nil, false, nil
	}
	revision, err := r.runRevision(ctx, plan.OwnerUserID, plan.RunID)
	if err != nil {
		return nil, false, err
	}
	return &NodeDispatchClaimResult{
		Dispatch:        current,
		AlreadyAccepted: current.Status == protocol.WorkflowDispatchStatusAccepted || current.Status == protocol.WorkflowDispatchStatusSettled,
		RunRevision:     revision,
	}, true, nil
}

func (r *Repository) getNodeDispatchTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerUserID string,
	runID string,
	nodeRunID string,
	dispatchID string,
) (protocol.WorkflowDispatch, error) {
	row := tx.QueryRowContext(
		ctx,
		dispatchSelectQuery(
			"dispatch_id = "+r.bind(1)+
				" AND run_id = "+r.bind(2)+
				" AND node_run_id = "+r.bind(3)+
				" AND EXISTS (SELECT 1 FROM workflow_runs WHERE workflow_runs.run_id = workflow_dispatches.run_id AND workflow_runs.owner_user_id = "+r.bind(4)+")",
		),
		strings.TrimSpace(dispatchID),
		strings.TrimSpace(runID),
		strings.TrimSpace(nodeRunID),
		strings.TrimSpace(ownerUserID),
	)
	item, err := scanDispatch(row)
	if err == sql.ErrNoRows {
		return protocol.WorkflowDispatch{}, ErrNodeDispatchNotFound
	}
	return item, err
}

func (r *Repository) nodeDispatchIdentityExistsTx(ctx context.Context, tx *sql.Tx, dispatchID string, idempotencyKey string) (bool, error) {
	var exists int
	err := tx.QueryRowContext(
		ctx,
		`SELECT 1 FROM workflow_dispatches
WHERE dispatch_id = `+r.bind(1)+` OR idempotency_key = `+r.bind(2)+`
LIMIT 1`,
		dispatchID,
		idempotencyKey,
	).Scan(&exists)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

func (r *Repository) guardDispatchRunTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerUserID string,
	runID string,
	guard RunTransitionGuard,
	updatedAt time.Time,
) error {
	query := `UPDATE workflow_runs SET updated_at = ` + r.bind(1) + `
WHERE owner_user_id = ` + r.bind(2) + `
  AND run_id = ` + r.bind(3) + `
  AND status IN (` + r.bind(4) + `, ` + r.bind(5) + `, ` + r.bind(6) + `)`
	guardClause, guardArgs := r.runTransitionGuardClause(7, &guard)
	query += guardClause
	args := []any{
		updatedAt,
		ownerUserID,
		runID,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowRunStatusPaused,
	}
	args = append(args, guardArgs...)
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	return requireWorkflowTransitionRowsAffected(result, true)
}

func (r *Repository) guardActiveDispatchNodeTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerUserID string,
	runID string,
	nodeRunID string,
	updatedAt time.Time,
) (string, error) {
	var nodeID sql.NullString
	err := tx.QueryRowContext(
		ctx,
		`UPDATE workflow_node_runs SET updated_at = `+r.bind(1)+`
WHERE run_id = `+r.bind(2)+`
  AND node_run_id = `+r.bind(3)+`
  AND status IN (`+r.bind(4)+`, `+r.bind(5)+`)
  AND EXISTS (
      SELECT 1 FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_node_runs.run_id
        AND workflow_runs.owner_user_id = `+r.bind(6)+`
  )
RETURNING node_id`,
		updatedAt,
		runID,
		nodeRunID,
		protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning,
		ownerUserID,
	).Scan(&nodeID)
	if err == sql.ErrNoRows {
		return "", ErrNodeDispatchStateConflict
	}
	if err != nil {
		return "", err
	}
	return nullStringValue(nodeID), nil
}

func (r *Repository) guardActiveDispatchMutationRunTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerUserID string,
	runID string,
) error {
	result, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_runs SET updated_at = updated_at
WHERE owner_user_id = `+r.bind(1)+`
  AND run_id = `+r.bind(2)+`
  AND status IN (`+r.bind(3)+`, `+r.bind(4)+`, `+r.bind(5)+`)`,
		ownerUserID,
		runID,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowRunStatusPaused,
	)
	if err != nil {
		return err
	}
	if err := requireWorkflowTransitionRowsAffected(result, true); err != nil {
		return ErrRunTransitionConflict
	}
	return nil
}

func (r *Repository) runRevisionTx(ctx context.Context, tx *sql.Tx, ownerUserID string, runID string) (int64, error) {
	var revision int64
	err := tx.QueryRowContext(
		ctx,
		`SELECT revision FROM workflow_runs WHERE owner_user_id = `+r.bind(1)+` AND run_id = `+r.bind(2),
		ownerUserID,
		runID,
	).Scan(&revision)
	if err == sql.ErrNoRows {
		return 0, ErrNodeDispatchNotFound
	}
	return revision, err
}

func (r *Repository) runRevision(ctx context.Context, ownerUserID string, runID string) (int64, error) {
	var revision int64
	err := r.db.QueryRowContext(
		ctx,
		`SELECT revision FROM workflow_runs WHERE owner_user_id = `+r.bind(1)+` AND run_id = `+r.bind(2),
		ownerUserID,
		runID,
	).Scan(&revision)
	if err == sql.ErrNoRows {
		return 0, ErrNodeDispatchNotFound
	}
	return revision, err
}

func validateNodeDispatchIdentity(current protocol.WorkflowDispatch, plan NodeDispatchPlan) error {
	if current.DispatchID != plan.DispatchID ||
		current.RunID != plan.RunID ||
		current.NodeRunID != plan.NodeRunID ||
		current.Kind != plan.Kind ||
		current.Epoch != plan.Epoch ||
		current.IdempotencyKey != plan.IdempotencyKey ||
		current.RequestFingerprint != plan.RequestFingerprint {
		return ErrNodeDispatchIdentityConflict
	}
	return nil
}

func validateNodeDispatchFence(current protocol.WorkflowDispatch, leaseOwner string, fencingToken int64) error {
	if current.FencingToken != fencingToken {
		return fmt.Errorf("%w: have %d, got %d", ErrNodeDispatchFenceConflict, current.FencingToken, fencingToken)
	}
	if leaseOwner = strings.TrimSpace(leaseOwner); leaseOwner != "" && current.LeaseOwner != leaseOwner {
		return fmt.Errorf("%w: lease is owned by %q", ErrNodeDispatchFenceConflict, current.LeaseOwner)
	}
	return nil
}

func dispatchTransitionEvent(
	event protocol.WorkflowEvent,
	runID string,
	nodeID string,
	dispatch protocol.WorkflowDispatch,
	defaultType string,
	defaultMessage string,
) protocol.WorkflowEvent {
	if strings.TrimSpace(event.RunID) == "" {
		event.RunID = strings.TrimSpace(runID)
	}
	if strings.TrimSpace(event.NodeID) == "" {
		event.NodeID = strings.TrimSpace(nodeID)
	}
	if strings.TrimSpace(event.EventType) == "" {
		event.EventType = defaultType
	}
	if strings.TrimSpace(event.Message) == "" {
		event.Message = defaultMessage
	}
	payload := make(map[string]any, len(event.Payload)+8)
	for key, value := range event.Payload {
		payload[key] = value
	}
	payload["dispatch_id"] = dispatch.DispatchID
	payload["node_run_id"] = dispatch.NodeRunID
	payload["dispatch_kind"] = dispatch.Kind
	payload["dispatch_epoch"] = dispatch.Epoch
	payload["idempotency_key"] = dispatch.IdempotencyKey
	payload["dispatch_status"] = dispatch.Status
	payload["fencing_token"] = dispatch.FencingToken
	payload["dispatch_attempt"] = dispatch.Attempt
	event.Payload = payload
	return event
}

func normalizeNodeDispatchPlan(plan *NodeDispatchPlan) error {
	if plan == nil {
		return fmt.Errorf("%w: plan is required", ErrNodeDispatchIdentityConflict)
	}
	plan.OwnerUserID = strings.TrimSpace(plan.OwnerUserID)
	plan.RunID = strings.TrimSpace(plan.RunID)
	plan.NodeRunID = strings.TrimSpace(plan.NodeRunID)
	plan.DispatchID = strings.TrimSpace(plan.DispatchID)
	plan.Kind = protocol.WorkflowDispatchKind(strings.TrimSpace(string(plan.Kind)))
	plan.IdempotencyKey = strings.TrimSpace(plan.IdempotencyKey)
	plan.RequestFingerprint = strings.TrimSpace(plan.RequestFingerprint)
	if plan.Request == nil {
		plan.Request = map[string]any{}
	}
	plan.LeaseOwner = strings.TrimSpace(plan.LeaseOwner)
	plan.RoundID = strings.TrimSpace(plan.RoundID)
	plan.UserMessageID = strings.TrimSpace(plan.UserMessageID)
	plan.RedispatchSource = strings.TrimSpace(plan.RedispatchSource)
	if plan.OwnerUserID == "" ||
		plan.RunID == "" ||
		plan.NodeRunID == "" ||
		plan.DispatchID == "" ||
		plan.Kind == "" ||
		plan.Epoch <= 0 ||
		plan.IdempotencyKey == "" ||
		plan.RequestFingerprint == "" ||
		plan.LeaseOwner == "" ||
		plan.LeaseDuration <= 0 {
		return fmt.Errorf("%w: complete identity and positive lease are required", ErrNodeDispatchIdentityConflict)
	}
	if plan.Guard.ExpectedRevision <= 0 || len(plan.Guard.AllowedStatuses) == 0 {
		return fmt.Errorf("%w: run revision and allowed statuses are required", ErrRunTransitionConflict)
	}
	return validateDispatchEvent(plan.Event)
}

func normalizeNodeDispatchAcceptance(acceptance *NodeDispatchAcceptance) error {
	if acceptance == nil {
		return ErrNodeDispatchNotFound
	}
	acceptance.OwnerUserID = strings.TrimSpace(acceptance.OwnerUserID)
	acceptance.RunID = strings.TrimSpace(acceptance.RunID)
	acceptance.NodeRunID = strings.TrimSpace(acceptance.NodeRunID)
	acceptance.DispatchID = strings.TrimSpace(acceptance.DispatchID)
	acceptance.LeaseOwner = strings.TrimSpace(acceptance.LeaseOwner)
	acceptance.ExternalID = strings.TrimSpace(acceptance.ExternalID)
	if acceptance.OwnerUserID == "" ||
		acceptance.RunID == "" ||
		acceptance.NodeRunID == "" ||
		acceptance.DispatchID == "" ||
		acceptance.FencingToken <= 0 {
		return ErrNodeDispatchNotFound
	}
	if acceptance.AcceptedAt.IsZero() {
		acceptance.AcceptedAt = time.Now().UTC()
	} else {
		acceptance.AcceptedAt = acceptance.AcceptedAt.UTC()
	}
	if acceptance.RecoveryNotBefore.IsZero() {
		acceptance.RecoveryNotBefore = acceptance.AcceptedAt
	} else {
		acceptance.RecoveryNotBefore = acceptance.RecoveryNotBefore.UTC()
		if acceptance.RecoveryNotBefore.Before(acceptance.AcceptedAt) {
			acceptance.RecoveryNotBefore = acceptance.AcceptedAt
		}
	}
	return validateDispatchEvent(acceptance.Event)
}

func normalizeNodeDispatchOutcome(outcome *NodeDispatchOutcome) error {
	if outcome == nil {
		return ErrNodeDispatchNotFound
	}
	outcome.OwnerUserID = strings.TrimSpace(outcome.OwnerUserID)
	outcome.RunID = strings.TrimSpace(outcome.RunID)
	outcome.NodeRunID = strings.TrimSpace(outcome.NodeRunID)
	outcome.DispatchID = strings.TrimSpace(outcome.DispatchID)
	outcome.LeaseOwner = strings.TrimSpace(outcome.LeaseOwner)
	outcome.ExternalID = strings.TrimSpace(outcome.ExternalID)
	outcome.Error = strings.TrimSpace(outcome.Error)
	if outcome.OwnerUserID == "" ||
		outcome.RunID == "" ||
		outcome.NodeRunID == "" ||
		outcome.DispatchID == "" ||
		outcome.FencingToken <= 0 {
		return ErrNodeDispatchNotFound
	}
	if outcome.OccurredAt.IsZero() {
		outcome.OccurredAt = time.Now().UTC()
	} else {
		outcome.OccurredAt = outcome.OccurredAt.UTC()
	}
	return validateDispatchEvent(outcome.Event)
}

func validateDispatchEvent(event protocol.WorkflowEvent) error {
	if strings.TrimSpace(event.EventID) == "" {
		return fmt.Errorf("workflow dispatch event_id is required")
	}
	return nil
}

func requireDispatchMutationRowsAffected(result sql.Result) error {
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return ErrNodeDispatchFenceConflict
	}
	return nil
}
