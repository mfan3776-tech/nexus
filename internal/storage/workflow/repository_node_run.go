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
	update.RunID = strings.TrimSpace(update.RunID)
	update.TaskID = strings.TrimSpace(update.TaskID)
	if update.RunID == "" || update.TaskID == "" {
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

	nodeRunID, err := r.findNodeRunIDForTask(ctx, tx, update.RunID, update.TaskID, update.PreferredNodeRunID, update.PreferredNodeKey)
	if err != nil {
		return nil, err
	}
	if nodeRunID == "" {
		return nil, nil
	}

	updatedAt := time.Now().UTC()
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
WHERE node_run_id = ` + r.bind(11)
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
		nodeRunID,
	)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowRowsAffected(result); err != nil {
		return nil, err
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
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return &nodeRun, nil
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

func (r *Repository) findNodeRunIDForTask(ctx context.Context, tx *sql.Tx, runID string, taskID string, preferredNodeRunID string, preferredNodeKey string) (string, error) {
	var nodeRunID string
	err := tx.QueryRowContext(
		ctx,
		`SELECT node_run_id
FROM workflow_node_runs
WHERE run_id = `+r.bind(1)+` AND task_id = `+r.bind(2)+`
ORDER BY created_at ASC, node_key ASC, attempt ASC
LIMIT 1`,
		runID,
		taskID,
	).Scan(&nodeRunID)
	if err == nil {
		return nodeRunID, nil
	}
	if err != sql.ErrNoRows {
		return "", err
	}

	preferredNodeRunID = strings.TrimSpace(preferredNodeRunID)
	if preferredNodeRunID != "" {
		err = tx.QueryRowContext(
			ctx,
			`SELECT node_run_id
FROM workflow_node_runs
WHERE run_id = `+r.bind(1)+` AND node_run_id = `+r.bind(2)+` AND task_id IS NULL AND status IN ('pending', 'running')
LIMIT 1`,
			runID,
			preferredNodeRunID,
		).Scan(&nodeRunID)
		if err == nil {
			return nodeRunID, nil
		}
		if err != sql.ErrNoRows {
			return "", err
		}
	}

	preferredNodeKey = strings.TrimSpace(preferredNodeKey)
	if preferredNodeKey != "" {
		err = tx.QueryRowContext(
			ctx,
			`SELECT node_run_id
FROM workflow_node_runs
WHERE run_id = `+r.bind(1)+` AND node_key = `+r.bind(2)+` AND task_id IS NULL AND status IN ('pending', 'running')
ORDER BY attempt DESC, created_at DESC, node_run_id ASC
LIMIT 1`,
			runID,
			preferredNodeKey,
		).Scan(&nodeRunID)
		if err == nil {
			return nodeRunID, nil
		}
		if err != sql.ErrNoRows {
			return "", err
		}
	}

	err = tx.QueryRowContext(
		ctx,
		`SELECT node_run_id
FROM workflow_node_runs
WHERE run_id = `+r.bind(1)+` AND task_id IS NULL AND status IN ('pending', 'running')
ORDER BY created_at ASC, node_key ASC, attempt ASC
LIMIT 1`,
		runID,
	).Scan(&nodeRunID)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return nodeRunID, err
}

func (r *Repository) getNodeRunByIDTx(ctx context.Context, tx *sql.Tx, nodeRunID string) (protocol.WorkflowNodeRun, error) {
	row := tx.QueryRowContext(
		ctx,
		nodeRunSelectQuery("node_run_id = "+r.bind(1)),
		strings.TrimSpace(nodeRunID),
	)
	return scanNodeRun(row)
}
