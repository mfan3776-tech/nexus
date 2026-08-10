// INPUT: Workflow run rows, node rows, execution snapshots, events, and CAS transition guards.
// OUTPUT: Owner-scoped run mutations, terminal control updates, event insertion, and canonical reloads.
// POS: Workflow storage transaction boundary for run lifecycle and terminal truth linearization.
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

// ErrRunTransitionConflict 表示 workflow run 已在调用方读取后发生变化。
var ErrRunTransitionConflict = errors.New("workflow run transition conflict")

// RunTransitionGuard 把一次 run transition 绑定到预期 revision 和允许前态。
type RunTransitionGuard struct {
	ExpectedRevision int64
	AllowedStatuses  []protocol.WorkflowRunStatus
}

// CreateRun 创建 workflow run、初始事件和节点执行尝试。
func (r *Repository) CreateRun(
	ctx context.Context,
	run protocol.WorkflowRun,
	event protocol.WorkflowEvent,
	nodeRuns []protocol.WorkflowNodeRun,
) (*protocol.WorkflowRun, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	query := fmt.Sprintf(`INSERT INTO workflow_runs (
    run_id,
    workflow_id,
    owner_user_id,
    room_id,
    conversation_id,
    session_key,
    goal_id,
    goal_task_id,
    status,
    input_json,
    decision_json,
    summary,
    error,
	execution_snapshot_json,
	revision,
	last_event_sequence,
    started_at,
    finished_at,
    created_at,
    updated_at
) VALUES (%s)`, r.bindList(20))
	result, err := tx.ExecContext(
		ctx,
		query,
		run.RunID,
		run.WorkflowID,
		run.OwnerUserID,
		nullString(run.RoomID),
		nullString(run.ConversationID),
		nullString(run.SessionKey),
		nullString(run.GoalID),
		nullString(run.GoalTaskID),
		run.Status,
		marshalMap(run.Input),
		marshalMap(run.Decision),
		run.Summary,
		run.Error,
		marshalExecutionSnapshot(run.Execution),
		0,
		0,
		nullableTime(run.StartedAt),
		nullableTime(run.FinishedAt),
		run.CreatedAt.UTC(),
		run.UpdatedAt.UTC(),
	)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowRowsAffected(result); err != nil {
		return nil, err
	}
	event, err = r.insertEvent(ctx, tx, run.RunID, event)
	if err != nil {
		return nil, err
	}
	if run.Execution != nil {
		run.Execution.LastEventID = event.EventID
		run.Execution.LastEventSequence = event.EventSequence
		if err = r.updateExecutionSnapshot(ctx, tx, run.RunID, run.Execution); err != nil {
			return nil, err
		}
	}
	for _, nodeRun := range nodeRuns {
		if err = r.insertNodeRun(ctx, tx, run.RunID, nodeRun); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return r.GetRun(ctx, run.OwnerUserID, run.RunID)
}

// UpdateRunStatus 更新 workflow run 状态，并可同时追加一条事件。
func (r *Repository) UpdateRunStatus(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	summary string,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateRunStatus(ctx, ownerUserID, runID, status, summary, errorMessage, startedAt, finishedAt, nil, event, nil)
}

// UpdateRunStatusGuarded 只在 run revision 和前态仍匹配时更新生命周期。
func (r *Repository) UpdateRunStatusGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	summary string,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.updateRunStatus(ctx, ownerUserID, runID, status, summary, errorMessage, startedAt, finishedAt, nil, event, &guard)
}

// UpdateRunStatusWithExecution 在同一事务内更新生命周期、durable execution snapshot 和审计事件。
func (r *Repository) UpdateRunStatusWithExecution(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	summary string,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateRunStatus(ctx, ownerUserID, runID, status, summary, errorMessage, startedAt, finishedAt, execution, event, nil)
}

// UpdateRunStatusWithExecutionGuarded 以 CAS 原子更新 lifecycle、snapshot 和事件。
func (r *Repository) UpdateRunStatusWithExecutionGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	summary string,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.updateRunStatus(ctx, ownerUserID, runID, status, summary, errorMessage, startedAt, finishedAt, execution, event, &guard)
}

func (r *Repository) updateRunStatus(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	summary string,
	errorMessage string,
	startedAt *time.Time,
	finishedAt *time.Time,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard *RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	updatedAt := time.Now().UTC()
	query := `UPDATE workflow_runs SET
    status = ` + r.bind(1) + `,
    summary = ` + r.bind(2) + `,
    error = ` + r.bind(3) + `,
    started_at = COALESCE(` + r.bind(4) + `, started_at),
    finished_at = COALESCE(` + r.bind(5) + `, finished_at),
    updated_at = ` + r.bind(6) + `
WHERE owner_user_id = ` + r.bind(7) + ` AND run_id = ` + r.bind(8)
	guardClause, guardArgs := r.runTransitionGuardClause(9, guard)
	query += guardClause
	args := []any{
		status,
		summary,
		errorMessage,
		nullableTime(startedAt),
		nullableTime(finishedAt),
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	}
	args = append(args, guardArgs...)
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(result, guard != nil); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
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
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return r.GetRun(ctx, ownerUserID, runID)
}

// RestartRunForScriptRetry 将失败的脚本 run 重新置为运行态，并清理上一次终止标记。
func (r *Repository) RestartRunForScriptRetry(ctx context.Context, ownerUserID string, runID string, event protocol.WorkflowEvent) (*protocol.WorkflowRun, error) {
	return r.restartRunForScriptRetry(ctx, ownerUserID, runID, nil, event, nil)
}

// RestartRunForScriptRetryWithExecution 以 durable snapshot 记录显式脚本重试开始。
func (r *Repository) RestartRunForScriptRetryWithExecution(ctx context.Context, ownerUserID string, runID string, execution *protocol.WorkflowRunExecutionSnapshot, event protocol.WorkflowEvent) (*protocol.WorkflowRun, error) {
	return r.restartRunForScriptRetry(ctx, ownerUserID, runID, execution, event, nil)
}

// RestartRunForScriptRetryWithExecutionGuarded 只从调用方读取的失败 revision 开始脚本重试。
func (r *Repository) RestartRunForScriptRetryWithExecutionGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.restartRunForScriptRetry(ctx, ownerUserID, runID, execution, event, &guard)
}

func (r *Repository) restartRunForScriptRetry(
	ctx context.Context,
	ownerUserID string,
	runID string,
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
	query := `UPDATE workflow_runs SET
    status = ` + r.bind(1) + `,
    summary = '',
    error = '',
    finished_at = NULL,
    updated_at = ` + r.bind(2) + `
WHERE owner_user_id = ` + r.bind(3) + ` AND run_id = ` + r.bind(4)
	guardClause, guardArgs := r.runTransitionGuardClause(5, guard)
	query += guardClause
	args := []any{
		protocol.WorkflowRunStatusRunning,
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	}
	args = append(args, guardArgs...)
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(result, guard != nil); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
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
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetRun(ctx, ownerUserID, runID)
}

// UpdateRunControlStatus 更新用户控制产生的 run 状态。
func (r *Repository) UpdateRunControlStatus(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	reason string,
	finishedAt *time.Time,
	cancelActiveNodes bool,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateRunControlStatus(ctx, ownerUserID, runID, status, reason, finishedAt, cancelActiveNodes, nil, event, nil)
}

// UpdateRunControlStatusWithExecution 原子更新用户控制状态、execution snapshot 与事件。
func (r *Repository) UpdateRunControlStatusWithExecution(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	reason string,
	finishedAt *time.Time,
	cancelActiveNodes bool,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
) (*protocol.WorkflowRun, error) {
	return r.updateRunControlStatus(ctx, ownerUserID, runID, status, reason, finishedAt, cancelActiveNodes, execution, event, nil)
}

// UpdateRunControlStatusWithExecutionGuarded 以 CAS 原子提交 pause/cancel/resume 控制。
func (r *Repository) UpdateRunControlStatusWithExecutionGuarded(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	reason string,
	finishedAt *time.Time,
	cancelActiveNodes bool,
	execution *protocol.WorkflowRunExecutionSnapshot,
	event protocol.WorkflowEvent,
	guard RunTransitionGuard,
) (*protocol.WorkflowRun, error) {
	return r.updateRunControlStatus(ctx, ownerUserID, runID, status, reason, finishedAt, cancelActiveNodes, execution, event, &guard)
}

func (r *Repository) updateRunControlStatus(
	ctx context.Context,
	ownerUserID string,
	runID string,
	status protocol.WorkflowRunStatus,
	reason string,
	finishedAt *time.Time,
	cancelActiveNodes bool,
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
	runQuery := `UPDATE workflow_runs SET
    status = ` + r.bind(1) + `,
    error = COALESCE(NULLIF(` + r.bind(2) + `, ''), error),
    finished_at = COALESCE(` + r.bind(3) + `, finished_at),
    updated_at = ` + r.bind(4) + `
WHERE owner_user_id = ` + r.bind(5) + ` AND run_id = ` + r.bind(6)
	guardClause, guardArgs := r.runTransitionGuardClause(7, guard)
	runQuery += guardClause
	args := []any{
		status,
		strings.TrimSpace(reason),
		nullableTime(finishedAt),
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	}
	args = append(args, guardArgs...)
	result, err := tx.ExecContext(ctx, runQuery, args...)
	if err != nil {
		return nil, err
	}
	if err = requireWorkflowTransitionRowsAffected(result, guard != nil); err != nil {
		return nil, err
	}
	if cancelActiveNodes {
		dispatchQuery := `UPDATE workflow_dispatches SET
    status = ` + r.bind(1) + `,
    lease_expires_at = NULL,
    recovery_not_before = NULL,
    last_error = COALESCE(NULLIF(` + r.bind(2) + `, ''), last_error),
    settled_at = COALESCE(settled_at, ` + r.bind(3) + `),
    updated_at = ` + r.bind(4) + `
WHERE run_id = ` + r.bind(5) + `
  AND status IN (` + r.bind(6) + `, ` + r.bind(7) + `, ` + r.bind(8) + `, ` + r.bind(9) + `)
  AND node_run_id IN (
      SELECT node_run_id
      FROM workflow_node_runs
      WHERE run_id = ` + r.bind(10) + `
        AND status IN (` + r.bind(11) + `, ` + r.bind(12) + `)
  )`
		if _, err := tx.ExecContext(
			ctx,
			dispatchQuery,
			protocol.WorkflowDispatchStatusSettled,
			strings.TrimSpace(reason),
			updatedAt,
			updatedAt,
			strings.TrimSpace(runID),
			protocol.WorkflowDispatchStatusPlanned,
			protocol.WorkflowDispatchStatusClaimed,
			protocol.WorkflowDispatchStatusAmbiguous,
			protocol.WorkflowDispatchStatusAccepted,
			strings.TrimSpace(runID),
			protocol.WorkflowNodeRunStatusPending,
			protocol.WorkflowNodeRunStatusRunning,
		); err != nil {
			return nil, err
		}
		nodeQuery := `UPDATE workflow_node_runs SET
    status = ` + r.bind(1) + `,
    error = COALESCE(NULLIF(` + r.bind(2) + `, ''), error),
    finished_at = COALESCE(finished_at, ` + r.bind(3) + `),
    updated_at = ` + r.bind(4) + `
WHERE run_id = ` + r.bind(5) + ` AND status IN (` + r.bind(6) + `, ` + r.bind(7) + `)`
		if _, err := tx.ExecContext(
			ctx,
			nodeQuery,
			protocol.WorkflowNodeRunStatusCancelled,
			strings.TrimSpace(reason),
			nullableTime(finishedAt),
			updatedAt,
			strings.TrimSpace(runID),
			protocol.WorkflowNodeRunStatusPending,
			protocol.WorkflowNodeRunStatusRunning,
		); err != nil {
			return nil, err
		}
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

// ListRuns 返回 workflow run 列表。
func (r *Repository) ListRuns(ctx context.Context, filter RunFilter) ([]protocol.WorkflowRun, error) {
	filter.OwnerUserID = strings.TrimSpace(filter.OwnerUserID)
	where := "owner_user_id = " + r.bind(1)
	args := []any{filter.OwnerUserID}
	nextBind := 2
	if workflowID := strings.TrimSpace(filter.WorkflowID); workflowID != "" {
		where += " AND workflow_id = " + r.bind(nextBind)
		args = append(args, workflowID)
		nextBind++
	}
	if roomID := strings.TrimSpace(filter.RoomID); roomID != "" {
		where += " AND room_id = " + r.bind(nextBind)
		args = append(args, roomID)
		nextBind++
	}
	if conversationID := strings.TrimSpace(filter.ConversationID); conversationID != "" {
		where += " AND conversation_id = " + r.bind(nextBind)
		args = append(args, conversationID)
		nextBind++
	}
	if goalID := strings.TrimSpace(filter.GoalID); goalID != "" {
		where += " AND goal_id = " + r.bind(nextBind)
		args = append(args, goalID)
		nextBind++
	} else if filter.GoalIDEmpty {
		where += " AND COALESCE(goal_id, '') = ''"
	}
	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	where += " ORDER BY created_at DESC, run_id ASC LIMIT " + r.bind(nextBind)
	args = append(args, limit)

	rows, err := r.db.QueryContext(ctx, runSelectQuery(where), args...)
	if err != nil {
		return nil, err
	}
	items := make([]protocol.WorkflowRun, 0)
	for rows.Next() {
		item, scanErr := scanRun(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return r.hydrateRunList(ctx, items, 50)
}

// FindChildRun returns the child workflow run already created for a parent node attempt.
func (r *Repository) FindChildRun(ctx context.Context, ownerUserID string, parentRunID string, parentNodeRunID string, workflowCallKey string) (*protocol.WorkflowRun, error) {
	ownerUserID = strings.TrimSpace(ownerUserID)
	parentRunID = strings.TrimSpace(parentRunID)
	parentNodeRunID = strings.TrimSpace(parentNodeRunID)
	workflowCallKey = strings.TrimSpace(workflowCallKey)
	if ownerUserID == "" || parentRunID == "" || parentNodeRunID == "" {
		return nil, nil
	}

	where := "owner_user_id = " + r.bind(1) +
		" AND input_json LIKE " + r.bind(2) +
		" AND input_json LIKE " + r.bind(3)
	args := []any{
		ownerUserID,
		workflowRunInputJSONPairPattern("parent_run_id", parentRunID),
		workflowRunInputJSONPairPattern("parent_node_run_id", parentNodeRunID),
	}
	nextBind := 4
	if workflowCallKey != "" {
		where += " AND input_json LIKE " + r.bind(nextBind)
		args = append(args, workflowRunInputJSONPairPattern("workflow_call_key", workflowCallKey))
		nextBind++
	}
	where += " ORDER BY created_at ASC, run_id ASC LIMIT " + r.bind(nextBind)
	args = append(args, 20)

	rows, err := r.db.QueryContext(ctx, runSelectQuery(where), args...)
	if err != nil {
		return nil, err
	}
	var selectedRunID string
	for rows.Next() {
		item, scanErr := scanRun(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		if workflowRunInputMatchesChildCall(item.Input, parentRunID, parentNodeRunID, workflowCallKey) {
			selectedRunID = item.RunID
			break
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if selectedRunID == "" {
		return nil, nil
	}
	return r.GetRun(ctx, ownerUserID, selectedRunID)
}

// ListResumableRuns 返回仍可能继续推进的 workflow runs。
func (r *Repository) ListResumableRuns(ctx context.Context, limit int) ([]protocol.WorkflowRun, error) {
	return r.ListResumableRunsPage(ctx, nil, "", time.Now().UTC(), limit)
}

// ListResumableRunsPage 按不可变的 created_at/run_id 游标读取固定启动恢复窗口。
func (r *Repository) ListResumableRunsPage(
	ctx context.Context,
	afterCreatedAt *time.Time,
	afterRunID string,
	throughCreatedAt time.Time,
	limit int,
) ([]protocol.WorkflowRun, error) {
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	where := "status IN (" + r.bind(1) + ", " + r.bind(2) + ") AND created_at <= " + r.bind(3)
	args := []any{protocol.WorkflowRunStatusQueued, protocol.WorkflowRunStatusRunning, throughCreatedAt.UTC()}
	if afterCreatedAt != nil {
		where += " AND (created_at > " + r.bind(4) + " OR (created_at = " + r.bind(5) + " AND run_id > " + r.bind(6) + "))"
		args = append(args, afterCreatedAt.UTC(), afterCreatedAt.UTC(), strings.TrimSpace(afterRunID))
		where += " ORDER BY created_at ASC, run_id ASC LIMIT " + r.bind(7)
	} else {
		where += " ORDER BY created_at ASC, run_id ASC LIMIT " + r.bind(4)
	}
	args = append(args, limit)
	rows, err := r.db.QueryContext(
		ctx,
		runSelectQuery(where),
		args...,
	)
	if err != nil {
		return nil, err
	}
	items := make([]protocol.WorkflowRun, 0)
	for rows.Next() {
		item, scanErr := scanRun(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return r.hydrateRunList(ctx, items, 50)
}

func workflowRunInputJSONPairPattern(key string, value string) string {
	encodedKey, _ := json.Marshal(strings.TrimSpace(key))
	encodedValue, _ := json.Marshal(strings.TrimSpace(value))
	return "%" + string(encodedKey) + ":" + string(encodedValue) + "%"
}

func workflowRunInputMatchesChildCall(input map[string]any, parentRunID string, parentNodeRunID string, workflowCallKey string) bool {
	if workflowStoreString(input["trigger"]) != "workflow_child" {
		return false
	}
	if workflowStoreString(input["parent_run_id"]) != strings.TrimSpace(parentRunID) {
		return false
	}
	if workflowStoreString(input["parent_node_run_id"]) != strings.TrimSpace(parentNodeRunID) {
		return false
	}
	workflowCallKey = strings.TrimSpace(workflowCallKey)
	return workflowCallKey == "" || workflowStoreString(input["workflow_call_key"]) == workflowCallKey
}

func (r *Repository) hydrateRunList(ctx context.Context, items []protocol.WorkflowRun, eventLimit int) ([]protocol.WorkflowRun, error) {
	for i := range items {
		events, eventErr := r.ListEvents(ctx, items[i].RunID, eventLimit)
		if eventErr != nil {
			return nil, eventErr
		}
		items[i].Events = events
		if items[i].Execution == nil {
			executionEvents, executionEventErr := r.ListExecutionEvents(ctx, items[i].RunID)
			if executionEventErr != nil {
				return nil, executionEventErr
			}
			items[i].ExecutionEvents = executionEvents
		}
		nodeRuns, nodeRunErr := r.ListNodeRuns(ctx, items[i].RunID)
		if nodeRunErr != nil {
			return nil, nodeRunErr
		}
		items[i].NodeRuns = nodeRuns
	}
	return items, nil
}

// GetRun 读取单个 workflow run。
func (r *Repository) GetRun(ctx context.Context, ownerUserID string, runID string) (*protocol.WorkflowRun, error) {
	row := r.db.QueryRowContext(
		ctx,
		runSelectQuery("owner_user_id = "+r.bind(1)+" AND run_id = "+r.bind(2)),
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	)
	item, err := scanRun(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	events, err := r.ListEvents(ctx, item.RunID, 100)
	if err != nil {
		return nil, err
	}
	item.Events = events
	if item.Execution == nil {
		executionEvents, executionEventErr := r.ListExecutionEvents(ctx, item.RunID)
		if executionEventErr != nil {
			return nil, executionEventErr
		}
		item.ExecutionEvents = executionEvents
	}
	nodeRuns, err := r.ListNodeRuns(ctx, item.RunID)
	if err != nil {
		return nil, err
	}
	item.NodeRuns = nodeRuns
	artifacts, err := r.ListArtifacts(ctx, item.RunID)
	if err != nil {
		return nil, err
	}
	item.Artifacts = artifacts
	return &item, nil
}

// ListNodeRuns 返回 workflow run 的节点执行尝试。
func (r *Repository) ListNodeRuns(ctx context.Context, runID string) ([]protocol.WorkflowNodeRun, error) {
	rows, err := r.db.QueryContext(
		ctx,
		nodeRunSelectQuery("run_id = "+r.bind(1)+" ORDER BY node_key ASC, attempt ASC"),
		strings.TrimSpace(runID),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowNodeRun, 0)
	for rows.Next() {
		item, scanErr := scanNodeRun(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	dispatches, err := r.listLatestNodeDispatches(ctx, runID)
	if err != nil {
		return nil, err
	}
	for index := range items {
		if dispatch, ok := dispatches[items[index].NodeRunID]; ok {
			item := dispatch
			items[index].Dispatch = &item
		}
	}
	return items, nil
}

// ListEvents 返回 workflow run 事件。
func (r *Repository) ListEvents(ctx context.Context, runID string, limit int) ([]protocol.WorkflowEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := r.db.QueryContext(
		ctx,
		eventSelectQuery("run_id = "+r.bind(1)+" ORDER BY event_sequence DESC LIMIT "+r.bind(2)),
		strings.TrimSpace(runID),
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowEvent, 0)
	for rows.Next() {
		item, scanErr := scanEvent(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for left, right := 0, len(items)-1; left < right; left, right = left+1, right-1 {
		items[left], items[right] = items[right], items[left]
	}
	return items, nil
}

// ListEventsAfter 返回 run 内 sequence 游标之后的审计事件，结果按提交顺序升序排列。
func (r *Repository) ListEventsAfter(ctx context.Context, runID string, afterSequence int64, limit int) ([]protocol.WorkflowEvent, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := r.db.QueryContext(
		ctx,
		eventSelectQuery("run_id = "+r.bind(1)+" AND event_sequence > "+r.bind(2)+" ORDER BY event_sequence ASC LIMIT "+r.bind(3)),
		strings.TrimSpace(runID),
		afterSequence,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowEvent, 0)
	for rows.Next() {
		item, scanErr := scanEvent(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// ReadEventWindow 先按 owner 捕获 run revision/event watermark，再读取该固定水位内的事件窗口。
// limit 由 service 传入 page size + 1，用于判断是否仍有下一页。
func (r *Repository) ReadEventWindow(
	ctx context.Context,
	ownerUserID string,
	runID string,
	afterSequence int64,
	limit int,
) (*RunEventWindow, error) {
	if limit <= 0 {
		return nil, errors.New("workflow event window limit must be positive")
	}
	runID = strings.TrimSpace(runID)
	window := RunEventWindow{RunID: runID}
	positionQuery := `WITH scoped_run AS (
    SELECT run_id, revision, last_event_sequence
    FROM workflow_runs
    WHERE owner_user_id = ` + r.bind(1) + ` AND run_id = ` + r.bind(2) + `
)
SELECT
    revision,
    last_event_sequence,
    COALESCE((
        SELECT MIN(event_sequence)
        FROM workflow_events
        WHERE workflow_events.run_id = scoped_run.run_id
    ), 0),
    CASE
        WHEN ` + r.bind(3) + ` = 0 THEN 1
        ELSE COALESCE((
            SELECT 1
            FROM workflow_events
            WHERE workflow_events.run_id = scoped_run.run_id
              AND workflow_events.event_sequence = ` + r.bind(4) + `
        ), 0)
    END
FROM scoped_run`
	var afterSequenceExists int
	err := r.db.QueryRowContext(
		ctx,
		positionQuery,
		strings.TrimSpace(ownerUserID),
		runID,
		afterSequence,
		afterSequence,
	).Scan(
		&window.RunRevision,
		&window.LastEventSequence,
		&window.FirstAvailableSequence,
		&afterSequenceExists,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	window.AfterSequenceExists = afterSequenceExists == 1

	rows, err := r.db.QueryContext(
		ctx,
		eventSelectQuery(
			"run_id = "+r.bind(1)+
				" AND event_sequence > "+r.bind(2)+
				" AND event_sequence <= "+r.bind(3)+
				" ORDER BY event_sequence ASC LIMIT "+r.bind(4),
		),
		runID,
		afterSequence,
		window.LastEventSequence,
		limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	window.Events = make([]protocol.WorkflowEvent, 0)
	for rows.Next() {
		item, scanErr := scanEvent(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		window.Events = append(window.Events, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &window, nil
}

// ListExecutionEvents 仅为没有 durable snapshot 的 legacy run 提供完整重建事件流。
func (r *Repository) ListExecutionEvents(ctx context.Context, runID string) ([]protocol.WorkflowEvent, error) {
	eventTypes := []string{
		"run_created",
		"run_resumed",
		"script_yielded",
		"script_waiting_for_human",
		"script_failed",
		"script_retry_started",
		"script_completed",
		"run_cancelled",
		"room_dispatch_failed",
	}
	binds := make([]string, 0, len(eventTypes))
	for index := range eventTypes {
		binds = append(binds, r.bind(index+2))
	}
	where := "run_id = " + r.bind(1) + " AND event_type IN (" + strings.Join(binds, ", ") + ") ORDER BY event_sequence ASC"
	args := make([]any, 0, len(eventTypes)+1)
	args = append(args, strings.TrimSpace(runID))
	for _, eventType := range eventTypes {
		args = append(args, eventType)
	}
	rows, err := r.db.QueryContext(ctx, eventSelectQuery(where), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowEvent, 0)
	for rows.Next() {
		item, scanErr := scanEvent(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// ListArtifacts 返回 workflow run artifact。
func (r *Repository) ListArtifacts(ctx context.Context, runID string) ([]protocol.WorkflowArtifact, error) {
	rows, err := r.db.QueryContext(
		ctx,
		artifactSelectQuery("run_id = "+r.bind(1)+" ORDER BY created_at ASC, artifact_id ASC"),
		strings.TrimSpace(runID),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowArtifact, 0)
	for rows.Next() {
		item, scanErr := scanArtifact(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// CreateArtifacts 保存 workflow run 产物；artifact_id 稳定时重复恢复不会重复插入。
func (r *Repository) CreateArtifacts(ctx context.Context, artifacts []protocol.WorkflowArtifact) error {
	if len(artifacts) == 0 {
		return nil
	}
	runID := strings.TrimSpace(artifacts[0].RunID)
	if runID == "" {
		return errors.New("workflow artifact run_id is required")
	}
	for _, artifact := range artifacts[1:] {
		if strings.TrimSpace(artifact.RunID) != runID {
			return errors.New("workflow artifacts must belong to one run")
		}
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	inserted := false
	for _, artifact := range artifacts {
		artifact.RunID = runID
		var artifactInserted bool
		artifactInserted, err = r.insertArtifact(ctx, tx, artifact)
		if err != nil {
			return err
		}
		inserted = inserted || artifactInserted
	}
	if inserted {
		if err = r.incrementRunRevision(ctx, tx, runID); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}

func (r *Repository) insertNodeRun(
	ctx context.Context,
	tx *sql.Tx,
	expectedRunID string,
	nodeRun protocol.WorkflowNodeRun,
) error {
	expectedRunID = strings.TrimSpace(expectedRunID)
	nodeRun.RunID = strings.TrimSpace(nodeRun.RunID)
	if expectedRunID == "" {
		return errors.New("workflow node run target run_id is required")
	}
	if nodeRun.RunID == "" {
		nodeRun.RunID = expectedRunID
	} else if nodeRun.RunID != expectedRunID {
		return fmt.Errorf(
			"workflow node run run_id %q does not match target run_id %q",
			nodeRun.RunID,
			expectedRunID,
		)
	}
	query := fmt.Sprintf(`INSERT INTO workflow_node_runs (
    node_run_id,
    run_id,
    node_id,
    node_key,
    attempt,
    status,
    executor_type,
    executor_ref,
    task_id,
    session_key,
    input_json,
    output_json,
    error,
    started_at,
    finished_at,
    created_at,
    updated_at
) VALUES (%s)`, r.bindList(17))
	_, err := tx.ExecContext(
		ctx,
		query,
		nodeRun.NodeRunID,
		nodeRun.RunID,
		nullString(nodeRun.NodeID),
		nodeRun.NodeKey,
		nodeRun.Attempt,
		nodeRun.Status,
		nodeRun.ExecutorType,
		nullString(nodeRun.ExecutorRef),
		nullString(nodeRun.TaskID),
		nullString(nodeRun.SessionKey),
		marshalMap(nodeRun.Input),
		marshalMap(nodeRun.Output),
		nodeRun.Error,
		nullableTime(nodeRun.StartedAt),
		nullableTime(nodeRun.FinishedAt),
		nodeRun.CreatedAt.UTC(),
		nodeRun.UpdatedAt.UTC(),
	)
	return err
}

func (r *Repository) insertArtifact(ctx context.Context, tx *sql.Tx, artifact protocol.WorkflowArtifact) (bool, error) {
	query := fmt.Sprintf(`%s (
    artifact_id,
    run_id,
    node_id,
    kind,
    title,
    uri,
    content,
    created_at
) VALUES (%s)%s`, r.dialect.InsertIgnoreInto("workflow_artifacts"), r.bindList(8), r.dialect.InsertIgnoreSuffix())
	result, err := tx.ExecContext(
		ctx,
		query,
		artifact.ArtifactID,
		artifact.RunID,
		nullString(artifact.NodeID),
		artifact.Kind,
		artifact.Title,
		nullString(artifact.URI),
		nullString(artifact.Content),
		artifact.CreatedAt.UTC(),
	)
	if err != nil {
		return false, err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return rowsAffected > 0, nil
}

func (r *Repository) insertEvent(ctx context.Context, tx *sql.Tx, expectedRunID string, event protocol.WorkflowEvent) (protocol.WorkflowEvent, error) {
	expectedRunID = strings.TrimSpace(expectedRunID)
	if expectedRunID == "" {
		return protocol.WorkflowEvent{}, errors.New("workflow event target run_id is required")
	}
	eventRunID := strings.TrimSpace(event.RunID)
	if eventRunID != "" && eventRunID != expectedRunID {
		return protocol.WorkflowEvent{}, fmt.Errorf("workflow event run_id %q does not match target run_id %q", eventRunID, expectedRunID)
	}
	event.RunID = expectedRunID
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now().UTC()
	}
	positionQuery := `UPDATE workflow_runs SET
    revision = revision + 1,
    last_event_sequence = last_event_sequence + 1
WHERE run_id = ` + r.bind(1) + `
RETURNING revision, last_event_sequence`
	if err := tx.QueryRowContext(ctx, positionQuery, expectedRunID).Scan(&event.RunRevision, &event.EventSequence); err != nil {
		return protocol.WorkflowEvent{}, err
	}
	query := fmt.Sprintf(`INSERT INTO workflow_events (
    event_id,
    run_id,
	event_sequence,
	run_revision,
    event_type,
    node_id,
    message,
    payload_json,
    created_at
) VALUES (%s)`, r.bindList(9))
	_, err := tx.ExecContext(
		ctx,
		query,
		event.EventID,
		event.RunID,
		event.EventSequence,
		event.RunRevision,
		event.EventType,
		nullString(event.NodeID),
		event.Message,
		marshalMap(event.Payload),
		event.CreatedAt.UTC(),
	)
	if err != nil {
		return protocol.WorkflowEvent{}, err
	}
	return event, nil
}

func (r *Repository) incrementRunRevision(ctx context.Context, tx *sql.Tx, runID string) error {
	result, err := tx.ExecContext(
		ctx,
		"UPDATE workflow_runs SET revision = revision + 1 WHERE run_id = "+r.bind(1),
		strings.TrimSpace(runID),
	)
	if err != nil {
		return err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) updateExecutionSnapshot(ctx context.Context, tx *sql.Tx, runID string, execution *protocol.WorkflowRunExecutionSnapshot) error {
	result, err := tx.ExecContext(
		ctx,
		"UPDATE workflow_runs SET execution_snapshot_json = "+r.bind(1)+" WHERE run_id = "+r.bind(2),
		marshalExecutionSnapshot(execution),
		strings.TrimSpace(runID),
	)
	if err != nil {
		return err
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func requireWorkflowRowsAffected(result sql.Result) error {
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		return sql.ErrNoRows
	}
	return nil
}

func requireWorkflowTransitionRowsAffected(result sql.Result, guarded bool) error {
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rowsAffected == 0 {
		if guarded {
			return ErrRunTransitionConflict
		}
		return sql.ErrNoRows
	}
	return nil
}

func (r *Repository) runTransitionGuardClause(nextBind int, guard *RunTransitionGuard) (string, []any) {
	if guard == nil {
		return "", nil
	}
	clause := " AND revision = " + r.bind(nextBind)
	args := []any{guard.ExpectedRevision}
	nextBind++
	if len(guard.AllowedStatuses) == 0 {
		return clause, args
	}
	statusBinds := make([]string, 0, len(guard.AllowedStatuses))
	for _, status := range guard.AllowedStatuses {
		statusBinds = append(statusBinds, r.bind(nextBind))
		args = append(args, status)
		nextBind++
	}
	return clause + " AND status IN (" + strings.Join(statusBinds, ", ") + ")", args
}
