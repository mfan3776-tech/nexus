package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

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
    started_at,
    finished_at,
    created_at,
    updated_at
) VALUES (%s)`, r.bindList(17))
	if _, err = tx.ExecContext(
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
		nullableTime(run.StartedAt),
		nullableTime(run.FinishedAt),
		run.CreatedAt.UTC(),
		run.UpdatedAt.UTC(),
	); err != nil {
		return nil, err
	}
	if err = r.insertEvent(ctx, tx, event); err != nil {
		return nil, err
	}
	for _, nodeRun := range nodeRuns {
		if err = r.insertNodeRun(ctx, tx, nodeRun); err != nil {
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
	if _, err = tx.ExecContext(
		ctx,
		query,
		status,
		summary,
		errorMessage,
		nullableTime(startedAt),
		nullableTime(finishedAt),
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
		if err = r.insertEvent(ctx, tx, event); err != nil {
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
	if _, err = tx.ExecContext(
		ctx,
		query,
		protocol.WorkflowRunStatusRunning,
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	); err != nil {
		return nil, err
	}
	if strings.TrimSpace(event.EventID) != "" {
		if err = r.insertEvent(ctx, tx, event); err != nil {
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
	if _, err := tx.ExecContext(
		ctx,
		runQuery,
		status,
		strings.TrimSpace(reason),
		nullableTime(finishedAt),
		updatedAt,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(runID),
	); err != nil {
		return nil, err
	}
	if cancelActiveNodes {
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
		if err := r.insertEvent(ctx, tx, event); err != nil {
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
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	where := "status IN (" + r.bind(1) + ", " + r.bind(2) + ") ORDER BY updated_at ASC, run_id ASC LIMIT " + r.bind(3)
	rows, err := r.db.QueryContext(
		ctx,
		runSelectQuery(where),
		protocol.WorkflowRunStatusQueued,
		protocol.WorkflowRunStatusRunning,
		limit,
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
	return items, nil
}

// ListEvents 返回 workflow run 事件。
func (r *Repository) ListEvents(ctx context.Context, runID string, limit int) ([]protocol.WorkflowEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := r.db.QueryContext(
		ctx,
		eventSelectQuery("run_id = "+r.bind(1)+" ORDER BY created_at ASC, event_id ASC LIMIT "+r.bind(2)),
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
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	for _, artifact := range artifacts {
		if err = r.insertArtifact(ctx, tx, artifact); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}

func (r *Repository) insertNodeRun(ctx context.Context, tx *sql.Tx, nodeRun protocol.WorkflowNodeRun) error {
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

func (r *Repository) insertArtifact(ctx context.Context, tx *sql.Tx, artifact protocol.WorkflowArtifact) error {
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
	_, err := tx.ExecContext(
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
	return err
}

func (r *Repository) insertEvent(ctx context.Context, tx *sql.Tx, event protocol.WorkflowEvent) error {
	query := fmt.Sprintf(`INSERT INTO workflow_events (
    event_id,
    run_id,
    event_type,
    node_id,
    message,
    payload_json,
    created_at
) VALUES (%s)`, r.bindList(7))
	_, err := tx.ExecContext(
		ctx,
		query,
		event.EventID,
		event.RunID,
		event.EventType,
		nullString(event.NodeID),
		event.Message,
		marshalMap(event.Payload),
		event.CreatedAt.UTC(),
	)
	return err
}
