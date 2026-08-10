// INPUT: SQL query fragments and row sets for workflow definitions, runs, nodes, events, and snapshots.
// OUTPUT: Stable model scanners and select statements used by repository read paths.
// POS: Workflow storage read projection layer shared by list, reload, recovery, and protocol hydration paths.
package workflow

import (
	"database/sql"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func definitionSelectQuery(where string) string {
	return `SELECT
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
FROM workflow_definitions
WHERE ` + where
}

func nodeSelectQuery(where string) string {
	return `SELECT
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
FROM workflow_nodes
WHERE ` + where
}

func runSelectQuery(where string) string {
	return `SELECT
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
	revision,
	last_event_sequence,
	execution_snapshot_json,
    started_at,
    finished_at,
    created_at,
    updated_at
FROM workflow_runs
WHERE ` + where
}

func eventSelectQuery(where string) string {
	return `SELECT
    event_id,
    run_id,
	event_sequence,
	run_revision,
    event_type,
    node_id,
    message,
    payload_json,
    created_at
FROM workflow_events
WHERE ` + where
}

func nodeRunSelectQuery(where string) string {
	return `SELECT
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
FROM workflow_node_runs
WHERE ` + where
}

func dispatchSelectQuery(where string) string {
	return `SELECT
    dispatch_id,
    run_id,
    node_run_id,
    kind,
    epoch,
    idempotency_key,
    request_fingerprint,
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
FROM workflow_dispatches
WHERE ` + where
}

func artifactSelectQuery(where string) string {
	return `SELECT
    artifact_id,
    run_id,
    node_id,
    kind,
    title,
    uri,
    content,
    created_at
FROM workflow_artifacts
WHERE ` + where
}

func scanDefinition(scanner interface{ Scan(...any) error }) (protocol.WorkflowDefinition, error) {
	var item protocol.WorkflowDefinition
	var roomID sql.NullString
	var commandName sql.NullString
	var status string
	var metadataJSON string
	err := scanner.Scan(
		&item.WorkflowID,
		&item.OwnerUserID,
		&item.Scope,
		&roomID,
		&item.Name,
		&item.Title,
		&item.Description,
		&commandName,
		&item.CommandEnabled,
		&status,
		&item.Script,
		&metadataJSON,
		&item.CreatedAt,
		&item.UpdatedAt,
	)
	if err != nil {
		return protocol.WorkflowDefinition{}, err
	}
	item.RoomID = nullStringValue(roomID)
	item.CommandName = nullStringValue(commandName)
	item.Status = protocol.WorkflowDefinitionStatus(strings.TrimSpace(status))
	item.Metadata = parseMap(metadataJSON)
	item.CreatedAt = item.CreatedAt.UTC()
	item.UpdatedAt = item.UpdatedAt.UTC()
	return item, nil
}

func scanNode(scanner interface{ Scan(...any) error }) (protocol.WorkflowNode, error) {
	var item protocol.WorkflowNode
	var executorType string
	var executorRef sql.NullString
	var dependsOnJSON string
	var inputSchemaJSON string
	var outputSchemaJSON string
	var positionJSON string
	err := scanner.Scan(
		&item.NodeID,
		&item.WorkflowID,
		&item.NodeKey,
		&item.Title,
		&item.Description,
		&executorType,
		&executorRef,
		&dependsOnJSON,
		&inputSchemaJSON,
		&outputSchemaJSON,
		&positionJSON,
		&item.CreatedAt,
		&item.UpdatedAt,
	)
	if err != nil {
		return protocol.WorkflowNode{}, err
	}
	item.ExecutorType = protocol.WorkflowExecutorType(strings.TrimSpace(executorType))
	item.ExecutorRef = nullStringValue(executorRef)
	item.DependsOn = parseStringSlice(dependsOnJSON)
	item.InputSchema = parseMap(inputSchemaJSON)
	item.OutputSchema = parseMap(outputSchemaJSON)
	item.Position = parseMap(positionJSON)
	item.CreatedAt = item.CreatedAt.UTC()
	item.UpdatedAt = item.UpdatedAt.UTC()
	return item, nil
}

func scanRun(scanner interface{ Scan(...any) error }) (protocol.WorkflowRun, error) {
	var item protocol.WorkflowRun
	var roomID sql.NullString
	var conversationID sql.NullString
	var sessionKey sql.NullString
	var goalID sql.NullString
	var goalTaskID sql.NullString
	var status string
	var inputJSON string
	var decisionJSON string
	var executionSnapshotJSON string
	var startedAt sql.NullTime
	var finishedAt sql.NullTime
	err := scanner.Scan(
		&item.RunID,
		&item.WorkflowID,
		&item.OwnerUserID,
		&roomID,
		&conversationID,
		&sessionKey,
		&goalID,
		&goalTaskID,
		&status,
		&inputJSON,
		&decisionJSON,
		&item.Summary,
		&item.Error,
		&item.Revision,
		&item.LastEventSequence,
		&executionSnapshotJSON,
		&startedAt,
		&finishedAt,
		&item.CreatedAt,
		&item.UpdatedAt,
	)
	if err != nil {
		return protocol.WorkflowRun{}, err
	}
	item.RoomID = nullStringValue(roomID)
	item.ConversationID = nullStringValue(conversationID)
	item.SessionKey = nullStringValue(sessionKey)
	item.GoalID = nullStringValue(goalID)
	item.GoalTaskID = nullStringValue(goalTaskID)
	item.Status = protocol.WorkflowRunStatus(strings.TrimSpace(status))
	item.Input = parseMap(inputJSON)
	item.Decision = parseMap(decisionJSON)
	item.Execution = parseExecutionSnapshot(executionSnapshotJSON)
	item.StartedAt = nullTimePointer(startedAt)
	item.FinishedAt = nullTimePointer(finishedAt)
	item.CreatedAt = item.CreatedAt.UTC()
	item.UpdatedAt = item.UpdatedAt.UTC()
	return item, nil
}

func scanNodeRun(scanner interface{ Scan(...any) error }) (protocol.WorkflowNodeRun, error) {
	var item protocol.WorkflowNodeRun
	var nodeID sql.NullString
	var executorType string
	var executorRef sql.NullString
	var taskID sql.NullString
	var sessionKey sql.NullString
	var status string
	var inputJSON string
	var outputJSON string
	var startedAt sql.NullTime
	var finishedAt sql.NullTime
	err := scanner.Scan(
		&item.NodeRunID,
		&item.RunID,
		&nodeID,
		&item.NodeKey,
		&item.Attempt,
		&status,
		&executorType,
		&executorRef,
		&taskID,
		&sessionKey,
		&inputJSON,
		&outputJSON,
		&item.Error,
		&startedAt,
		&finishedAt,
		&item.CreatedAt,
		&item.UpdatedAt,
	)
	if err != nil {
		return protocol.WorkflowNodeRun{}, err
	}
	item.NodeID = nullStringValue(nodeID)
	item.Status = protocol.WorkflowNodeRunStatus(strings.TrimSpace(status))
	item.ExecutorType = protocol.WorkflowExecutorType(strings.TrimSpace(executorType))
	item.ExecutorRef = nullStringValue(executorRef)
	item.TaskID = nullStringValue(taskID)
	item.SessionKey = nullStringValue(sessionKey)
	item.Input = parseMap(inputJSON)
	item.Output = parseMap(outputJSON)
	item.StartedAt = nullTimePointer(startedAt)
	item.FinishedAt = nullTimePointer(finishedAt)
	item.CreatedAt = item.CreatedAt.UTC()
	item.UpdatedAt = item.UpdatedAt.UTC()
	return item, nil
}

func scanDispatch(scanner interface{ Scan(...any) error }) (protocol.WorkflowDispatch, error) {
	var item protocol.WorkflowDispatch
	var kind string
	var status string
	var leaseOwner sql.NullString
	var leaseExpiresAt sql.NullTime
	var roundID sql.NullString
	var userMessageID sql.NullString
	var externalID sql.NullString
	var redispatchSource sql.NullString
	var receiptJSON string
	var acceptedAt sql.NullTime
	var settledAt sql.NullTime
	err := scanner.Scan(
		&item.DispatchID,
		&item.RunID,
		&item.NodeRunID,
		&kind,
		&item.Epoch,
		&item.IdempotencyKey,
		&item.RequestFingerprint,
		&status,
		&leaseOwner,
		&leaseExpiresAt,
		&item.FencingToken,
		&item.Attempt,
		&roundID,
		&userMessageID,
		&externalID,
		&redispatchSource,
		&receiptJSON,
		&item.LastError,
		&acceptedAt,
		&settledAt,
		&item.CreatedAt,
		&item.UpdatedAt,
	)
	if err != nil {
		return protocol.WorkflowDispatch{}, err
	}
	item.Kind = protocol.WorkflowDispatchKind(strings.TrimSpace(kind))
	item.Status = protocol.WorkflowDispatchStatus(strings.TrimSpace(status))
	item.LeaseOwner = nullStringValue(leaseOwner)
	item.LeaseExpiresAt = nullTimePointer(leaseExpiresAt)
	item.RoundID = nullStringValue(roundID)
	item.UserMessageID = nullStringValue(userMessageID)
	item.ExternalID = nullStringValue(externalID)
	item.RedispatchSource = nullStringValue(redispatchSource)
	item.Receipt = parseMap(receiptJSON)
	item.AcceptedAt = nullTimePointer(acceptedAt)
	item.SettledAt = nullTimePointer(settledAt)
	item.CreatedAt = item.CreatedAt.UTC()
	item.UpdatedAt = item.UpdatedAt.UTC()
	return item, nil
}

func scanEvent(scanner interface{ Scan(...any) error }) (protocol.WorkflowEvent, error) {
	var item protocol.WorkflowEvent
	var nodeID sql.NullString
	var payloadJSON string
	err := scanner.Scan(
		&item.EventID,
		&item.RunID,
		&item.EventSequence,
		&item.RunRevision,
		&item.EventType,
		&nodeID,
		&item.Message,
		&payloadJSON,
		&item.CreatedAt,
	)
	if err != nil {
		return protocol.WorkflowEvent{}, err
	}
	item.NodeID = nullStringValue(nodeID)
	item.Payload = parseMap(payloadJSON)
	item.CreatedAt = item.CreatedAt.UTC()
	return item, nil
}

func scanArtifact(scanner interface{ Scan(...any) error }) (protocol.WorkflowArtifact, error) {
	var item protocol.WorkflowArtifact
	var nodeID sql.NullString
	var uri sql.NullString
	var content sql.NullString
	err := scanner.Scan(
		&item.ArtifactID,
		&item.RunID,
		&nodeID,
		&item.Kind,
		&item.Title,
		&uri,
		&content,
		&item.CreatedAt,
	)
	if err != nil {
		return protocol.WorkflowArtifact{}, err
	}
	item.NodeID = nullStringValue(nodeID)
	item.URI = nullStringValue(uri)
	item.Content = nullStringValue(content)
	item.CreatedAt = item.CreatedAt.UTC()
	return item, nil
}
