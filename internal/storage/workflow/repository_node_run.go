// INPUT: Owner-scoped Workflow node attempts, Room task lifecycle updates, accepted dispatch settlements, and expected run revisions.
// OUTPUT: Transactional node/run/dispatch/event mutations that preserve terminal truth and task-event idempotency.
// POS: Workflow node-attempt persistence and the linearization boundary for asynchronous task callbacks.
package workflow

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

// ApplyNodeRunTaskUpdate 将 Room subagent task 生命周期事件反写到 workflow 节点尝试。
func (r *Repository) ApplyNodeRunTaskUpdate(ctx context.Context, update NodeRunTaskUpdate) (*protocol.WorkflowNodeRun, error) {
	if r == nil || r.db == nil {
		return nil, nil
	}
	update.OwnerUserID = strings.TrimSpace(update.OwnerUserID)
	update.RunID = strings.TrimSpace(update.RunID)
	update.TaskID = strings.TrimSpace(update.TaskID)
	if update.OwnerUserID == "" || update.RunID == "" || update.TaskID == "" {
		return nil, nil
	}
	if update.Status == "" {
		update.Status = protocol.WorkflowNodeRunStatusRunning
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

	if eventID := strings.TrimSpace(update.Event.EventID); eventID != "" {
		exists, existsErr := r.workflowRunEventExistsTx(ctx, tx, update.OwnerUserID, update.RunID, eventID)
		if existsErr != nil {
			return nil, existsErr
		}
		if exists {
			return nil, nil
		}
	}

	nodeRunID, err := r.findNodeRunIDForTask(
		ctx,
		tx,
		update.OwnerUserID,
		update.RunID,
		update.TaskID,
		update.PreferredNodeRunID,
		update.PreferredNodeKey,
	)
	if err != nil {
		return nil, err
	}
	if nodeRunID == "" {
		return nil, nil
	}

	updatedAt := time.Now().UTC()
	runQuery := `UPDATE workflow_runs SET
    updated_at = ` + r.bind(1) + `
WHERE owner_user_id = ` + r.bind(2) + ` AND run_id = ` + r.bind(3)
	guardClause, guardArgs := r.runTransitionGuardClause(4, &update.Guard)
	runQuery += guardClause
	runArgs := []any{updatedAt, update.OwnerUserID, update.RunID}
	runArgs = append(runArgs, guardArgs...)
	runResult, err := tx.ExecContext(ctx, runQuery, runArgs...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(runResult, true); err != nil {
		return nil, err
	}

	hasOutput := len(update.Output) > 0
	hasError := strings.TrimSpace(update.Error) != ""
	query := `UPDATE workflow_node_runs SET
    task_id = COALESCE(task_id, ` + r.bind(1) + `),
    session_key = COALESCE(` + r.bind(2) + `, session_key),
    status = ` + r.bind(3) + `,
    output_json = CASE WHEN ` + r.bind(4) + ` THEN ` + r.bind(5) + ` ELSE output_json END,
    error = CASE WHEN ` + r.bind(6) + ` THEN ` + r.bind(7) + ` ELSE error END,
    started_at = COALESCE(started_at, ` + r.bind(8) + `),
    finished_at = COALESCE(` + r.bind(9) + `, finished_at),
    updated_at = ` + r.bind(10) + `
WHERE run_id = ` + r.bind(11) + `
  AND node_run_id = ` + r.bind(12) + `
  AND status IN (` + r.bind(13) + `, ` + r.bind(14) + `)
  AND (task_id IS NULL OR task_id = ` + r.bind(15) + `)
  AND EXISTS (
      SELECT 1
      FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_node_runs.run_id
        AND workflow_runs.owner_user_id = ` + r.bind(16) + `
  )`
	result, err := tx.ExecContext(
		ctx,
		query,
		update.TaskID,
		nullString(update.SessionKey),
		update.Status,
		hasOutput,
		marshalMap(update.Output),
		hasError,
		strings.TrimSpace(update.Error),
		nullableTime(update.StartedAt),
		nullableTime(update.FinishedAt),
		updatedAt,
		update.RunID,
		nodeRunID,
		protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning,
		update.TaskID,
		update.OwnerUserID,
	)
	if err != nil {
		return nil, err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if rowsAffected == 0 {
		return nil, nil
	}

	nodeRun, err := r.getNodeRunByIDTx(ctx, tx, nodeRunID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(update.Event.EventID) != "" {
		event := update.Event
		if strings.TrimSpace(event.RunID) == "" {
			event.RunID = update.RunID
		}
		if strings.TrimSpace(event.NodeID) == "" {
			event.NodeID = nodeRun.NodeID
		}
		if event.CreatedAt.IsZero() {
			event.CreatedAt = updatedAt
		}
		if _, err := r.insertEvent(ctx, tx, update.RunID, event); err != nil {
			return nil, err
		}
	} else if err = r.incrementRunRevision(ctx, tx, update.RunID); err != nil {
		return nil, err
	}
	if err = r.settleNodeDispatchForTaskTx(ctx, tx, update, nodeRun); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return &nodeRun, nil
}

func (r *Repository) settleNodeDispatchForTaskTx(
	ctx context.Context,
	tx *sql.Tx,
	update NodeRunTaskUpdate,
	nodeRun protocol.WorkflowNodeRun,
) error {
	if update.DispatchSettlement == nil {
		return nil
	}
	if !workflowNodeRunStatusTerminalForStorage(update.Status) {
		return ErrNodeDispatchStateConflict
	}
	outcome := *update.DispatchSettlement
	if err := normalizeNodeDispatchOutcome(&outcome); err != nil {
		return err
	}
	if outcome.OwnerUserID != update.OwnerUserID ||
		outcome.RunID != update.RunID ||
		outcome.NodeRunID != nodeRun.NodeRunID {
		return ErrNodeDispatchStateConflict
	}
	current, err := r.getNodeDispatchTx(
		ctx,
		tx,
		outcome.OwnerUserID,
		outcome.RunID,
		outcome.NodeRunID,
		outcome.DispatchID,
	)
	if err != nil {
		return err
	}
	if err = validateNodeDispatchFence(current, outcome.LeaseOwner, outcome.FencingToken); err != nil {
		return err
	}
	if current.Status == protocol.WorkflowDispatchStatusSettled {
		return nil
	}
	switch current.Status {
	case protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted:
	default:
		return ErrNodeDispatchStateConflict
	}

	hasReceipt := len(outcome.Receipt) > 0
	result, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_dispatches SET
	    status = `+r.bind(1)+`,
	    lease_expires_at = NULL,
	    recovery_not_before = NULL,
	    external_id = COALESCE(NULLIF(`+r.bind(2)+`, ''), external_id),
	    receipt_json = CASE WHEN `+r.bind(3)+` THEN `+r.bind(4)+` ELSE receipt_json END,
	    last_error = `+r.bind(5)+`,
	    accepted_at = COALESCE(accepted_at, `+r.bind(6)+`),
	    settled_at = COALESCE(settled_at, `+r.bind(7)+`),
	    updated_at = `+r.bind(8)+`
WHERE dispatch_id = `+r.bind(9)+`
  AND run_id = `+r.bind(10)+`
  AND node_run_id = `+r.bind(11)+`
  AND fencing_token = `+r.bind(12)+`
  AND status IN (`+r.bind(13)+`, `+r.bind(14)+`, `+r.bind(15)+`)
  AND EXISTS (
      SELECT 1 FROM workflow_runs
      WHERE workflow_runs.run_id = workflow_dispatches.run_id
        AND workflow_runs.owner_user_id = `+r.bind(16)+`
        AND workflow_runs.status IN (`+r.bind(17)+`, `+r.bind(18)+`, `+r.bind(19)+`)
  )`,
		protocol.WorkflowDispatchStatusSettled,
		outcome.ExternalID,
		hasReceipt,
		marshalMap(outcome.Receipt),
		outcome.Error,
		outcome.OccurredAt,
		outcome.OccurredAt,
		outcome.OccurredAt,
		outcome.DispatchID,
		outcome.RunID,
		outcome.NodeRunID,
		outcome.FencingToken,
		protocol.WorkflowDispatchStatusClaimed,
		protocol.WorkflowDispatchStatusAmbiguous,
		protocol.WorkflowDispatchStatusAccepted,
		outcome.OwnerUserID,
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		protocol.WorkflowRunStatusPaused,
	)
	if err != nil {
		return err
	}
	if err = requireDispatchMutationRowsAffected(result); err != nil {
		return err
	}
	settled, err := r.getNodeDispatchTx(
		ctx,
		tx,
		outcome.OwnerUserID,
		outcome.RunID,
		outcome.NodeRunID,
		outcome.DispatchID,
	)
	if err != nil {
		return err
	}
	event := dispatchTransitionEvent(
		outcome.Event,
		outcome.RunID,
		nodeRun.NodeID,
		settled,
		"node_dispatch_settled",
		"Workflow node dispatch settled",
	)
	_, err = r.insertEvent(ctx, tx, outcome.RunID, event)
	return err
}

func workflowNodeRunStatusTerminalForStorage(status protocol.WorkflowNodeRunStatus) bool {
	switch status {
	case protocol.WorkflowNodeRunStatusSucceeded,
		protocol.WorkflowNodeRunStatusFailed,
		protocol.WorkflowNodeRunStatusSkipped,
		protocol.WorkflowNodeRunStatusCancelled:
		return true
	default:
		return false
	}
}

func (r *Repository) workflowRunEventExistsTx(
	ctx context.Context,
	tx *sql.Tx,
	ownerUserID string,
	runID string,
	eventID string,
) (bool, error) {
	var exists int
	err := tx.QueryRowContext(
		ctx,
		`SELECT 1
FROM workflow_events AS event
JOIN workflow_runs AS run ON run.run_id = event.run_id
WHERE event.event_id = `+r.bind(1)+`
  AND event.run_id = `+r.bind(2)+`
  AND run.owner_user_id = `+r.bind(3)+`
LIMIT 1`,
		strings.TrimSpace(eventID),
		strings.TrimSpace(runID),
		strings.TrimSpace(ownerUserID),
	).Scan(&exists)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// CreateDynamicNodeRun 创建脚本运行期 fan-out 出来的节点尝试。
func (r *Repository) CreateDynamicNodeRun(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.createDynamicNodeRun(ctx, ownerUserID, nodeRun, event, nil)
}

// CreateDynamicNodeRunGuarded 只在 run revision 和前态仍匹配时创建动态节点。
func (r *Repository) CreateDynamicNodeRunGuarded(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.createDynamicNodeRun(ctx, ownerUserID, nodeRun, event, &guard)
}

func (r *Repository) createDynamicNodeRun(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	event protocol.WorkflowEvent,
	guard *RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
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
	if err := r.insertNodeRun(ctx, tx, nodeRun.RunID, nodeRun); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	runQuery := `UPDATE workflow_runs SET
    status = ` + r.bind(1) + `,
    error = '',
    started_at = COALESCE(started_at, ` + r.bind(2) + `),
    finished_at = NULL,
    updated_at = ` + r.bind(3) + `
WHERE owner_user_id = ` + r.bind(4) + ` AND run_id = ` + r.bind(5)
	guardClause, guardArgs := r.runTransitionGuardClause(6, guard)
	runQuery += guardClause
	args := []any{
		protocol.WorkflowRunStatusRunning,
		nodeRun.CreatedAt.UTC(),
		now,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(nodeRun.RunID),
	}
	args = append(args, guardArgs...)
	result, err := tx.ExecContext(ctx, runQuery, args...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(result, guard != nil); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
		if strings.TrimSpace(event.RunID) == "" {
			event.RunID = nodeRun.RunID
		}
		if strings.TrimSpace(event.NodeID) == "" {
			event.NodeID = nodeRun.NodeID
		}
		if event.CreatedAt.IsZero() {
			event.CreatedAt = nodeRun.CreatedAt
		}
		if _, err := r.insertEvent(ctx, tx, nodeRun.RunID, event); err != nil {
			return nil, err
		}
	} else if err = r.incrementRunRevision(ctx, tx, nodeRun.RunID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetRun(ctx, ownerUserID, nodeRun.RunID)
}

// CreateNodeRunRetry 创建下一次节点尝试，并把 workflow run 拉回 running。
func (r *Repository) CreateNodeRunRetry(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.createNodeRunRetry(ctx, ownerUserID, nodeRun, nil, event, nil)
}

// CreateNodeRunRetryWithExecution 原子创建节点重试、更新 run execution snapshot 并追加事件。
func (r *Repository) CreateNodeRunRetryWithExecution(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.createNodeRunRetry(ctx, ownerUserID, nodeRun, execution, event, nil)
}

// CreateNodeRunRetryWithExecutionGuarded 只在 run revision 和前态仍匹配时创建节点重试。
func (r *Repository) CreateNodeRunRetryWithExecutionGuarded(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.createNodeRunRetry(ctx, ownerUserID, nodeRun, execution, event, &guard)
}

func (r *Repository) createNodeRunRetry(
	ctx context.Context,
	ownerUserID string,
	nodeRun protocol.WorkflowNodeRun,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard *RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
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
	if err := r.insertNodeRun(ctx, tx, nodeRun.RunID, nodeRun); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	runQuery := `UPDATE workflow_runs SET
    status = ` + r.bind(1) + `,
    error = '',
    started_at = COALESCE(started_at, ` + r.bind(2) + `),
    finished_at = NULL,
    updated_at = ` + r.bind(3) + `
WHERE owner_user_id = ` + r.bind(4) + ` AND run_id = ` + r.bind(5)
	guardClause, guardArgs := r.runTransitionGuardClause(6, guard)
	runQuery += guardClause
	args := []any{
		protocol.WorkflowRunStatusRunning,
		nodeRun.CreatedAt.UTC(),
		now,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(nodeRun.RunID),
	}
	args = append(args, guardArgs...)
	result, err := tx.ExecContext(ctx, runQuery, args...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(result, guard != nil); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
		if strings.TrimSpace(event.RunID) == "" {
			event.RunID = nodeRun.RunID
		}
		if strings.TrimSpace(event.NodeID) == "" {
			event.NodeID = nodeRun.NodeID
		}
		if event.CreatedAt.IsZero() {
			event.CreatedAt = nodeRun.CreatedAt
		}
		event, err = r.insertEvent(ctx, tx, nodeRun.RunID, event)
		if err != nil {
			return nil, err
		}
	} else if err = r.incrementRunRevision(ctx, tx, nodeRun.RunID); err != nil {
		return nil, err
	}
	if execution != nil {
		if event.EventSequence > 0 {
			execution.LastEventID = event.EventID
			execution.LastEventSequence = event.EventSequence
		}
		if err = r.updateExecutionSnapshot(ctx, tx, nodeRun.RunID, execution); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetRun(ctx, ownerUserID, nodeRun.RunID)
}

// UpdateNodeRunInput 更新节点尝试输入，用于持久化 JS workflow 派发元数据。
func (r *Repository) UpdateNodeRunInput(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	input map[string]any,
) (*protocol.WorkflowRun, error) {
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
	updatedAt := time.Now().UTC()
	query := `UPDATE workflow_node_runs SET
    input_json = ` + r.bind(1) + `,
    updated_at = ` + r.bind(2) + `
WHERE run_id = ` + r.bind(3) + ` AND node_run_id = ` + r.bind(4) + ` AND EXISTS (
    SELECT 1 FROM workflow_runs
	    WHERE workflow_runs.run_id = workflow_node_runs.run_id
	      AND workflow_runs.owner_user_id = ` + r.bind(5) + `
)`
	result, err := tx.ExecContext(
		ctx,
		query,
		marshalMap(input),
		updatedAt,
		strings.TrimSpace(runID),
		strings.TrimSpace(nodeRunID),
		strings.TrimSpace(ownerUserID),
	)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowRowsAffected(result); err != nil {
		return nil, err
	}
	if err = r.incrementRunRevision(ctx, tx, runID); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetRun(ctx, ownerUserID, runID)
}

// ReplaceActiveNodeRun atomically fences an active attempt and creates its explicit replacement attempt.
func (r *Repository) ReplaceActiveNodeRun(
	ctx context.Context,
	ownerUserID string,
	runID string,
	previousNodeRunID string,
	replacement protocol.WorkflowNodeRun,
	reason string,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	if r == nil || r.db == nil {
		return nil, nil
	}
	ownerUserID = strings.TrimSpace(ownerUserID)
	runID = strings.TrimSpace(runID)
	previousNodeRunID = strings.TrimSpace(previousNodeRunID)
	replacement.RunID = strings.TrimSpace(replacement.RunID)
	if ownerUserID == "" || runID == "" || previousNodeRunID == "" ||
		replacement.NodeRunID == "" || replacement.RunID != runID {
		return nil, ErrNodeDispatchStateConflict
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

	updatedAt := time.Now().UTC()
	runQuery := `UPDATE workflow_runs SET updated_at = ` + r.bind(1) + `
WHERE owner_user_id = ` + r.bind(2) + ` AND run_id = ` + r.bind(3)
	guardClause, guardArgs := r.runTransitionGuardClause(4, &guard)
	runQuery += guardClause
	runArgs := []any{updatedAt, ownerUserID, runID}
	runArgs = append(runArgs, guardArgs...)
	runResult, err := tx.ExecContext(ctx, runQuery, runArgs...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(runResult, true); err != nil {
		return nil, err
	}

	var previous protocol.WorkflowNodeRun
	previous, err = r.getNodeRunByIDTx(ctx, tx, previousNodeRunID)
	if err != nil {
		return nil, err
	}
	if previous.RunID != runID ||
		!workflowNodeRunStatusAcceptsTaskUpdate(previous.Status) ||
		replacement.NodeKey != previous.NodeKey ||
		replacement.Attempt != previous.Attempt+1 {
		return nil, ErrNodeDispatchStateConflict
	}
	finishedAt := replacement.CreatedAt
	if finishedAt.IsZero() {
		finishedAt = updatedAt
	}
	nodeResult, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_node_runs SET
    status = `+r.bind(1)+`,
    error = `+r.bind(2)+`,
    finished_at = COALESCE(finished_at, `+r.bind(3)+`),
    updated_at = `+r.bind(4)+`
WHERE run_id = `+r.bind(5)+`
  AND node_run_id = `+r.bind(6)+`
  AND status IN (`+r.bind(7)+`, `+r.bind(8)+`)`,
		protocol.WorkflowNodeRunStatusCancelled,
		strings.TrimSpace(reason),
		finishedAt,
		updatedAt,
		runID,
		previousNodeRunID,
		protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning,
	)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowRowsAffected(nodeResult); err != nil {
		return nil, err
	}
	if replacement.CreatedAt.IsZero() {
		replacement.CreatedAt = updatedAt
	}
	if replacement.UpdatedAt.IsZero() {
		replacement.UpdatedAt = replacement.CreatedAt
	}
	if err = r.insertNodeRun(ctx, tx, runID, replacement); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.RunID) == "" {
		event.RunID = runID
	}
	if strings.TrimSpace(event.NodeID) == "" {
		event.NodeID = replacement.NodeID
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = updatedAt
	}
	if _, err = r.insertEvent(ctx, tx, runID, event); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetRun(ctx, ownerUserID, runID)
}

// UpdateNodeRunStatus 更新节点尝试状态，并同步 workflow run 状态。
func (r *Repository) UpdateNodeRunStatus(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateNodeRunStatus(ctx, ownerUserID, runID, nodeRunID, status, errorMessage, nil, false, startedAt, finishedAt, runStatus, runFinishedAt, nil, event, nil)
}

// UpdateNodeRunStatusGuarded 只在 run revision 和前态仍匹配时更新节点状态。
func (r *Repository) UpdateNodeRunStatusGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.updateNodeRunStatus(ctx, ownerUserID, runID, nodeRunID, status, errorMessage, nil, false, startedAt, finishedAt, runStatus, runFinishedAt, nil, event, &guard)
}

// UpdateNodeRunStatusWithExecution 原子更新节点、run lifecycle、execution snapshot 和事件。
func (r *Repository) UpdateNodeRunStatusWithExecution(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateNodeRunStatus(ctx, ownerUserID, runID, nodeRunID, status, errorMessage, nil, false, startedAt, finishedAt, runStatus, runFinishedAt, execution, event, nil)
}

// UpdateNodeRunStatusWithExecutionGuarded 以 CAS 原子更新 node、run、snapshot 和事件。
func (r *Repository) UpdateNodeRunStatusWithExecutionGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.updateNodeRunStatus(ctx, ownerUserID, runID, nodeRunID, status, errorMessage, nil, false, startedAt, finishedAt, runStatus, runFinishedAt, execution, event, &guard)
}

// UpdateNodeRunResult 更新节点尝试状态和结构化输出，并同步 workflow run 状态。
func (r *Repository) UpdateNodeRunResult(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	output map[string]any,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateNodeRunStatus(ctx, ownerUserID, runID, nodeRunID, status, errorMessage, output, true, startedAt, finishedAt, runStatus, runFinishedAt, nil, event, nil)
}

// UpdateNodeRunResultGuarded 只在 run revision 和前态仍匹配时提交节点结果。
func (r *Repository) UpdateNodeRunResultGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	output map[string]any,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.updateNodeRunStatus(ctx, ownerUserID, runID, nodeRunID, status, errorMessage, output, true, startedAt, finishedAt, runStatus, runFinishedAt, nil, event, &guard)
}

func (r *Repository) updateNodeRunStatus(
	ctx context.Context,
	ownerUserID string,
	runID string,
	nodeRunID string,
	status protocol.WorkflowNodeRunStatus,
	errorMessage string,
	output map[string]any,
	hasOutput bool,
	startedAt *time.Time,
	finishedAt *time.Time,
	runStatus protocol.WorkflowRunStatus,
	runFinishedAt *time.Time,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard *RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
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
	updatedAt := time.Now().UTC()
	nodeQuery := `UPDATE workflow_node_runs SET
    status = ` + r.bind(1) + `,
    error = ` + r.bind(2) + `,
    output_json = CASE WHEN ` + r.bind(3) + ` THEN ` + r.bind(4) + ` ELSE output_json END,
    started_at = COALESCE(started_at, ` + r.bind(5) + `),
    finished_at = COALESCE(` + r.bind(6) + `, finished_at),
    updated_at = ` + r.bind(7) + `
WHERE run_id = ` + r.bind(8) + ` AND node_run_id = ` + r.bind(9)
	nodeResult, err := tx.ExecContext(
		ctx,
		nodeQuery,
		status,
		strings.TrimSpace(errorMessage),
		hasOutput,
		marshalMap(output),
		nullableTime(startedAt),
		nullableTime(finishedAt),
		updatedAt,
		strings.TrimSpace(runID),
		strings.TrimSpace(nodeRunID),
	)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowRowsAffected(nodeResult); err != nil {
		return nil, err
	}
	runQuery := `UPDATE workflow_runs SET
    status = ` + r.bind(1) + `,
    error = ` + r.bind(2) + `,
    finished_at = ` + r.bind(3) + `,
    updated_at = ` + r.bind(4) + `
WHERE owner_user_id = ` + r.bind(5) + ` AND run_id = ` + r.bind(6)
	guardClause, guardArgs := r.runTransitionGuardClause(7, guard)
	runQuery += guardClause
	args := []any{
		runStatus,
		strings.TrimSpace(errorMessage),
		nullableTime(runFinishedAt),
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	}
	args = append(args, guardArgs...)
	runResult, err := tx.ExecContext(ctx, runQuery, args...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(runResult, guard != nil); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
		if strings.TrimSpace(event.RunID) == "" {
			event.RunID = runID
		}
		if event.CreatedAt.IsZero() {
			event.CreatedAt = updatedAt
		}
		event, err = r.insertEvent(ctx, tx, runID, event)
		if err != nil {
			return nil, err
		}
	} else if err = r.incrementRunRevision(ctx, tx, runID); err != nil {
		return nil, err
	}
	if execution != nil {
		if event.EventSequence > 0 {
			execution.LastEventID = event.EventID
			execution.LastEventSequence = event.EventSequence
		}
		if err = r.updateExecutionSnapshot(ctx, tx, runID, execution); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetRun(ctx, ownerUserID, runID)
}

type nodeRunTaskTarget struct {
	NodeRunID string
	NodeKey   string
	TaskID    string
	Status    protocol.WorkflowNodeRunStatus
}

func (target nodeRunTaskTarget) activeForTask(taskID string) bool {
	return workflowNodeRunStatusAcceptsTaskUpdate(target.Status) &&
		(target.TaskID == "" || target.TaskID == strings.TrimSpace(taskID))
}

func workflowNodeRunStatusAcceptsTaskUpdate(status protocol.WorkflowNodeRunStatus) bool {
	return status == protocol.WorkflowNodeRunStatusPending || status == protocol.WorkflowNodeRunStatusRunning
}

func (r *Repository) findNodeRunIDForTask(
	ctx context.Context,
	tx *sql.Tx,
	ownerUserID string,
	runID string,
	taskID string,
	preferredNodeRunID string,
	preferredNodeKey string,
) (string, error) {
	taskID = strings.TrimSpace(taskID)
	preferredNodeRunID = strings.TrimSpace(preferredNodeRunID)
	preferredNodeKey = strings.TrimSpace(preferredNodeKey)

	target, found, err := r.findNodeRunTaskTarget(
		ctx,
		tx,
		`node_run.task_id = `+r.bind(3)+`
ORDER BY node_run.created_at ASC, node_run.node_key ASC, node_run.attempt ASC`,
		ownerUserID,
		runID,
		taskID,
	)
	if err != nil {
		return "", err
	}
	if found {
		if !target.activeForTask(taskID) ||
			(preferredNodeRunID != "" && target.NodeRunID != preferredNodeRunID) ||
			(preferredNodeKey != "" && target.NodeKey != preferredNodeKey) {
			return "", nil
		}
		return target.NodeRunID, nil
	}

	if preferredNodeRunID != "" {
		target, found, err = r.findNodeRunTaskTarget(
			ctx,
			tx,
			`node_run.node_run_id = `+r.bind(3),
			ownerUserID,
			runID,
			preferredNodeRunID,
		)
		if err != nil || !found || !target.activeForTask(taskID) {
			return "", err
		}
		return target.NodeRunID, nil
	}

	if preferredNodeKey != "" {
		target, found, err = r.findNodeRunTaskTarget(
			ctx,
			tx,
			`node_run.node_key = `+r.bind(3)+`
  AND node_run.status IN (`+r.bind(4)+`, `+r.bind(5)+`)
  AND (node_run.task_id IS NULL OR node_run.task_id = `+r.bind(6)+`)
ORDER BY node_run.attempt DESC, node_run.created_at DESC, node_run.node_run_id ASC`,
			ownerUserID,
			runID,
			preferredNodeKey,
			protocol.WorkflowNodeRunStatusPending,
			protocol.WorkflowNodeRunStatusRunning,
			taskID,
		)
		if err != nil || !found {
			return "", err
		}
		return target.NodeRunID, nil
	}

	target, found, err = r.findNodeRunTaskTarget(
		ctx,
		tx,
		`node_run.status IN (`+r.bind(3)+`, `+r.bind(4)+`)
  AND node_run.task_id IS NULL
ORDER BY node_run.created_at ASC, node_run.node_key ASC, node_run.attempt ASC`,
		ownerUserID,
		runID,
		protocol.WorkflowNodeRunStatusPending,
		protocol.WorkflowNodeRunStatusRunning,
	)
	if err != nil || !found {
		return "", err
	}
	return target.NodeRunID, nil
}

func (r *Repository) findNodeRunTaskTarget(
	ctx context.Context,
	tx *sql.Tx,
	predicate string,
	args ...any,
) (nodeRunTaskTarget, bool, error) {
	query := `SELECT
    node_run.node_run_id,
    node_run.node_key,
    COALESCE(node_run.task_id, ''),
    node_run.status
FROM workflow_node_runs AS node_run
JOIN workflow_runs AS run ON run.run_id = node_run.run_id
WHERE run.owner_user_id = ` + r.bind(1) + `
  AND node_run.run_id = ` + r.bind(2) + `
  AND ` + predicate + `
LIMIT 1`
	var target nodeRunTaskTarget
	err := tx.QueryRowContext(ctx, query, args...).Scan(
		&target.NodeRunID,
		&target.NodeKey,
		&target.TaskID,
		&target.Status,
	)
	if err == sql.ErrNoRows {
		return nodeRunTaskTarget{}, false, nil
	}
	if err != nil {
		return nodeRunTaskTarget{}, false, err
	}
	return target, true, nil
}

func (r *Repository) getNodeRunByIDTx(ctx context.Context, tx *sql.Tx, nodeRunID string) (protocol.WorkflowNodeRun, error) {
	row := tx.QueryRowContext(
		ctx,
		nodeRunSelectQuery("node_run_id = "+r.bind(1)),
		strings.TrimSpace(nodeRunID),
	)
	return scanNodeRun(row)
}
