package workflow

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	"github.com/nexus-research-lab/nexus/internal/storage"
)

// Repository 封装 workflow 定义、节点、运行和事件的 SQL 读写。
type Repository struct {
	db      *sql.DB
	dialect storage.SQLDialect
}

// NewRepository 创建 workflow SQL 仓储。
func NewRepository(cfg config.Config, db *sql.DB) *Repository {
	return &Repository{
		db:      db,
		dialect: storage.NewSQLDialect(cfg.DatabaseDriver),
	}
}

// CreateDefinition 创建 workflow 定义及其 DAG 节点。
func (r *Repository) CreateDefinition(ctx context.Context, item protocol.WorkflowDefinition) (*protocol.WorkflowDefinition, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	query := fmt.Sprintf(`INSERT INTO workflow_definitions (
    workflow_id,
    owner_user_id,
    scope,
    room_id,
    name,
    title,
    description,
    command_name,
    command_enabled,
    status,
    script,
    metadata_json,
    created_at,
    updated_at
) VALUES (%s)`, r.bindList(14))
	if _, err = tx.ExecContext(
		ctx,
		query,
		item.WorkflowID,
		item.OwnerUserID,
		item.Scope,
		nullString(item.RoomID),
		item.Name,
		item.Title,
		item.Description,
		nullString(item.CommandName),
		item.CommandEnabled,
		item.Status,
		item.Script,
		marshalMap(item.Metadata),
		item.CreatedAt.UTC(),
		item.UpdatedAt.UTC(),
	); err != nil {
		return nil, err
	}
	for _, node := range item.Nodes {
		if err = r.insertNode(ctx, tx, node); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return r.GetDefinition(ctx, item.OwnerUserID, item.WorkflowID)
}

// UpsertFileDefinition 同步 Claude-style workflow 文件到可执行定义。
func (r *Repository) UpsertFileDefinition(ctx context.Context, item protocol.WorkflowDefinition) (*protocol.WorkflowDefinition, error) {
	item.OwnerUserID = strings.TrimSpace(item.OwnerUserID)
	item.WorkflowID = strings.TrimSpace(item.WorkflowID)
	item.Name = strings.TrimSpace(item.Name)
	if r == nil || r.db == nil || item.OwnerUserID == "" || item.WorkflowID == "" || item.Name == "" {
		return nil, nil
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

	existingID, skip, err := r.fileDefinitionUpsertTarget(ctx, tx, item)
	if err != nil {
		return nil, err
	}
	if skip {
		committed = true
		_ = tx.Rollback()
		return nil, nil
	}
	if item.CommandEnabled && strings.TrimSpace(item.CommandName) != "" {
		available, err := r.fileCommandAvailable(ctx, tx, item, existingID)
		if err != nil {
			return nil, err
		}
		if !available {
			if item.Metadata == nil {
				item.Metadata = map[string]any{}
			}
			item.Metadata["requested_command_name"] = strings.TrimSpace(item.CommandName)
			item.Metadata["command_disabled_reason"] = "command_name_conflict"
			item.CommandName = ""
			item.CommandEnabled = false
		}
	}
	if existingID == "" {
		if err := r.insertDefinitionOnly(ctx, tx, item); err != nil {
			return nil, err
		}
		existingID = item.WorkflowID
	} else {
		query := `UPDATE workflow_definitions SET
    scope = ` + r.bind(1) + `,
    room_id = ` + r.bind(2) + `,
    name = ` + r.bind(3) + `,
    title = ` + r.bind(4) + `,
    description = ` + r.bind(5) + `,
    command_name = ` + r.bind(6) + `,
    command_enabled = ` + r.boolLiteral(item.CommandEnabled) + `,
    status = ` + r.bind(7) + `,
    script = ` + r.bind(8) + `,
    metadata_json = ` + r.bind(9) + `,
    updated_at = ` + r.bind(10) + `
WHERE workflow_id = ` + r.bind(11)
		if _, err := tx.ExecContext(
			ctx,
			query,
			item.Scope,
			nullString(item.RoomID),
			item.Name,
			item.Title,
			item.Description,
			nullString(item.CommandName),
			item.Status,
			item.Script,
			marshalMap(item.Metadata),
			item.UpdatedAt.UTC(),
			existingID,
		); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	return r.GetDefinition(ctx, item.OwnerUserID, existingID)
}

func (r *Repository) fileDefinitionUpsertTarget(ctx context.Context, tx *sql.Tx, item protocol.WorkflowDefinition) (string, bool, error) {
	var existingID string
	var metadataJSON string
	err := tx.QueryRowContext(
		ctx,
		`SELECT workflow_id, metadata_json FROM workflow_definitions WHERE workflow_id = `+r.bind(1),
		item.WorkflowID,
	).Scan(&existingID, &metadataJSON)
	if err == nil {
		metadata := parseMap(metadataJSON)
		if workflowStoreString(metadata["source"]) == "file" {
			return existingID, false, nil
		}
		return "", true, nil
	}
	if err != sql.ErrNoRows {
		return "", false, err
	}
	err = tx.QueryRowContext(
		ctx,
		`SELECT workflow_id, metadata_json FROM workflow_definitions WHERE owner_user_id = `+r.bind(1)+` AND name = `+r.bind(2),
		item.OwnerUserID,
		item.Name,
	).Scan(&existingID, &metadataJSON)
	if err == nil {
		metadata := parseMap(metadataJSON)
		if workflowStoreString(metadata["source"]) == "file" {
			return existingID, false, nil
		}
		return "", true, nil
	}
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	return "", false, err
}

func (r *Repository) fileCommandAvailable(ctx context.Context, tx *sql.Tx, item protocol.WorkflowDefinition, targetID string) (bool, error) {
	var existingID string
	err := tx.QueryRowContext(
		ctx,
		`SELECT workflow_id FROM workflow_definitions WHERE owner_user_id = `+r.bind(1)+` AND command_name = `+r.bind(2),
		item.OwnerUserID,
		item.CommandName,
	).Scan(&existingID)
	if err == sql.ErrNoRows {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return existingID == item.WorkflowID || existingID == targetID, nil
}

func (r *Repository) insertDefinitionOnly(ctx context.Context, tx *sql.Tx, item protocol.WorkflowDefinition) error {
	query := fmt.Sprintf(`INSERT INTO workflow_definitions (
    workflow_id,
    owner_user_id,
    scope,
    room_id,
    name,
    title,
    description,
    command_name,
    command_enabled,
    status,
    script,
    metadata_json,
    created_at,
    updated_at
) VALUES (%s)`, r.bindList(14))
	_, err := tx.ExecContext(
		ctx,
		query,
		item.WorkflowID,
		item.OwnerUserID,
		item.Scope,
		nullString(item.RoomID),
		item.Name,
		item.Title,
		item.Description,
		nullString(item.CommandName),
		item.CommandEnabled,
		item.Status,
		item.Script,
		marshalMap(item.Metadata),
		item.CreatedAt.UTC(),
		item.UpdatedAt.UTC(),
	)
	return err
}

// UpdateDefinition 更新数据库托管的 workflow 定义。
func (r *Repository) UpdateDefinition(ctx context.Context, item protocol.WorkflowDefinition) (*protocol.WorkflowDefinition, error) {
	query := `UPDATE workflow_definitions SET
    title = ` + r.bind(1) + `,
    description = ` + r.bind(2) + `,
    command_name = ` + r.bind(3) + `,
    command_enabled = ` + r.boolLiteral(item.CommandEnabled) + `,
    status = ` + r.bind(4) + `,
    script = ` + r.bind(5) + `,
    metadata_json = ` + r.bind(6) + `,
    updated_at = ` + r.bind(7) + `
WHERE owner_user_id = ` + r.bind(8) + ` AND workflow_id = ` + r.bind(9)
	result, err := r.db.ExecContext(
		ctx,
		query,
		item.Title,
		item.Description,
		nullString(item.CommandName),
		item.Status,
		item.Script,
		marshalMap(item.Metadata),
		item.UpdatedAt.UTC(),
		item.OwnerUserID,
		item.WorkflowID,
	)
	if err != nil {
		return nil, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, nil
	}
	return r.GetDefinition(ctx, item.OwnerUserID, item.WorkflowID)
}

func (r *Repository) DefinitionNameExists(ctx context.Context, ownerUserID string, name string, excludeWorkflowID string) (bool, error) {
	return r.definitionFieldExists(ctx, "name", ownerUserID, name, excludeWorkflowID)
}

func (r *Repository) DefinitionCommandExists(ctx context.Context, ownerUserID string, commandName string, excludeWorkflowID string) (bool, error) {
	return r.definitionFieldExists(ctx, "command_name", ownerUserID, commandName, excludeWorkflowID)
}

func (r *Repository) definitionFieldExists(ctx context.Context, field string, ownerUserID string, value string, excludeWorkflowID string) (bool, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return false, nil
	}
	switch field {
	case "name", "command_name":
	default:
		return false, nil
	}
	var existingID string
	err := r.db.QueryRowContext(
		ctx,
		`SELECT workflow_id FROM workflow_definitions WHERE owner_user_id = `+r.bind(1)+` AND `+field+` = `+r.bind(2)+` AND workflow_id <> `+r.bind(3)+` LIMIT 1`,
		strings.TrimSpace(ownerUserID),
		value,
		strings.TrimSpace(excludeWorkflowID),
	).Scan(&existingID)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return err == nil, err
}

// ListDefinitions 返回 owner 下的 workflow 定义。
func (r *Repository) ListDefinitions(ctx context.Context, ownerUserID string, roomID string) ([]protocol.WorkflowDefinition, error) {
	ownerUserID = strings.TrimSpace(ownerUserID)
	roomID = strings.TrimSpace(roomID)
	where := "owner_user_id = " + r.bind(1) + " AND status <> 'archived'"
	args := []any{ownerUserID}
	if roomID != "" {
		where += " AND (room_id = " + r.bind(2) + " OR scope IN ('user', 'project'))"
		args = append(args, roomID)
	}
	rows, err := r.db.QueryContext(ctx, definitionSelectQuery(where+" ORDER BY updated_at DESC, workflow_id ASC"), args...)
	if err != nil {
		return nil, err
	}

	items := make([]protocol.WorkflowDefinition, 0)
	for rows.Next() {
		item, scanErr := scanDefinition(rows)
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
	for i := range items {
		nodes, nodeErr := r.ListNodes(ctx, items[i].WorkflowID)
		if nodeErr != nil {
			return nil, nodeErr
		}
		items[i].Nodes = nodes
	}
	return items, nil
}

// ListCommandDefinitions 返回启用 slash command 的 workflow 定义。
func (r *Repository) ListCommandDefinitions(ctx context.Context, ownerUserID string, roomID string) ([]protocol.WorkflowDefinition, error) {
	ownerUserID = strings.TrimSpace(ownerUserID)
	roomID = strings.TrimSpace(roomID)
	where := "owner_user_id = " + r.bind(1) + " AND command_enabled = " + r.boolLiteral(true) + " AND command_name IS NOT NULL AND status = 'active'"
	args := []any{ownerUserID}
	if roomID != "" {
		where += " AND (room_id = " + r.bind(2) + " OR scope IN ('user', 'project'))"
		args = append(args, roomID)
	}
	rows, err := r.db.QueryContext(ctx, definitionSelectQuery(where+" ORDER BY command_name ASC, updated_at DESC, workflow_id ASC"), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowDefinition, 0)
	for rows.Next() {
		item, scanErr := scanDefinition(rows)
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

// GetDefinition 读取单个 workflow 定义。
func (r *Repository) GetDefinition(ctx context.Context, ownerUserID string, workflowID string) (*protocol.WorkflowDefinition, error) {
	row := r.db.QueryRowContext(
		ctx,
		definitionSelectQuery("owner_user_id = "+r.bind(1)+" AND workflow_id = "+r.bind(2)),
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(workflowID),
	)
	item, err := scanDefinition(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	nodes, err := r.ListNodes(ctx, item.WorkflowID)
	if err != nil {
		return nil, err
	}
	item.Nodes = nodes
	return &item, nil
}

// ListNodes 返回 workflow DAG 节点。
func (r *Repository) ListNodes(ctx context.Context, workflowID string) ([]protocol.WorkflowNode, error) {
	rows, err := r.db.QueryContext(
		ctx,
		nodeSelectQuery("workflow_id = "+r.bind(1)+" ORDER BY created_at ASC, node_key ASC"),
		strings.TrimSpace(workflowID),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]protocol.WorkflowNode, 0)
	for rows.Next() {
		item, scanErr := scanNode(rows)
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

func (r *Repository) insertNode(ctx context.Context, tx *sql.Tx, node protocol.WorkflowNode) error {
	query := fmt.Sprintf(`INSERT INTO workflow_nodes (
    node_id,
    workflow_id,
    node_key,
    title,
    description,
    executor_type,
    executor_ref,
    depends_on_json,
    input_schema_json,
    output_schema_json,
    position_json,
    created_at,
    updated_at
) VALUES (%s)`, r.bindList(13))
	_, err := tx.ExecContext(
		ctx,
		query,
		node.NodeID,
		node.WorkflowID,
		node.NodeKey,
		node.Title,
		node.Description,
		node.ExecutorType,
		nullString(node.ExecutorRef),
		marshalStringSlice(node.DependsOn),
		marshalMap(node.InputSchema),
		marshalMap(node.OutputSchema),
		marshalMap(node.Position),
		node.CreatedAt.UTC(),
		node.UpdatedAt.UTC(),
	)
	return err
}

func (r *Repository) bind(index int) string {
	return r.dialect.Bind(index)
}

func (r *Repository) bindList(count int) string {
	return r.dialect.BindList(count)
}

func (r *Repository) boolLiteral(value bool) string {
	if value {
		return r.dialect.TrueValue()
	}
	return r.dialect.FalseValue()
}
