/**
 * INPUT: Workflow event protocol payloads.
 * OUTPUT: Human-readable event detail rows for the Room Workflow surface.
 * POS: Pure projection model for Workflow event timeline details.
 */

import type { WorkflowEvent } from "@/types/conversation/workflow";

export function workflowEventDetails(event: WorkflowEvent): string[] {
  const payload = event.payload;
  if (!payload) {
    return [];
  }
  const details: string[] = [];
  const source = stringRecordValue(payload, "source");
  if (source) {
    details.push(`Source ${source}`);
  }
  const reason = stringRecordValue(payload, "reason");
  if (reason) {
    details.push(`Reason ${reason}`);
  }
  const nodeKey = stringRecordValue(payload, "node_key");
  if (nodeKey) {
    details.push(`Node ${nodeKey}`);
  }
  const attempt = workflowEventNumberValue(payload.attempt);
  if (attempt) {
    details.push(`Attempt ${attempt}`);
  }
  const phase = stringRecordValue(payload, "phase");
  if (phase) {
    details.push(`Phase ${phase}`);
  }
  const agentType = stringRecordValue(payload, "agent_type");
  if (agentType) {
    details.push(`Agent type ${agentType}`);
  }
  const targetAgentIds = workflowEventStrings(payload.target_agent_ids);
  if (targetAgentIds.length > 0) {
    details.push(workflowEventListDetail("Targets", targetAgentIds, targetAgentIds.length));
  }
  const childRunId = stringRecordValue(payload, "child_run_id");
  if (childRunId) {
    details.push(`Child run ${childRunId}`);
  }
  const childWorkflowId = stringRecordValue(payload, "child_workflow_id");
  if (childWorkflowId) {
    details.push(`Child workflow ${childWorkflowId}`);
  }
  const childStatus = stringRecordValue(payload, "child_status");
  if (childStatus) {
    details.push(`Child status ${childStatus}`);
  }
  if (booleanRecordValue(payload, "child_run_reused")) {
    details.push("Reused child run");
  }
  const agentCalls = workflowEventRecords(payload.agent_calls);
  if (agentCalls.length > 0) {
    details.push(workflowEventListDetail(
      "Calls",
      agentCalls.map(workflowEventAgentCallLabel).filter(Boolean),
      agentCalls.length,
    ));
  }
  const workflowCalls = workflowEventRecords(payload.workflow_calls);
  if (workflowCalls.length > 0) {
    details.push(workflowEventListDetail(
      "Workflow",
      workflowCalls.map(workflowEventWorkflowCallLabel).filter(Boolean),
      workflowCalls.length,
    ));
  }
  const roomCalls = workflowEventRecords(payload.room_calls);
  if (roomCalls.length > 0) {
    details.push(workflowEventListDetail(
      "Room",
      roomCalls.map(workflowEventAgentCallLabel).filter(Boolean),
      roomCalls.length,
    ));
  }
  const toolCalls = workflowEventRecords(payload.tool_calls);
  if (toolCalls.length > 0) {
    details.push(workflowEventListDetail(
      "Tool",
      toolCalls.map(workflowEventToolCallLabel).filter(Boolean),
      toolCalls.length,
    ));
  }
  const humanCalls = workflowEventRecords(payload.human_calls);
  if (humanCalls.length > 0) {
    details.push(workflowEventListDetail(
      "Human",
      humanCalls.map(workflowEventAgentCallLabel).filter(Boolean),
      humanCalls.length,
    ));
  }
  const checkpoints = workflowEventRecords(payload.checkpoints);
  const phases = workflowEventPhaseLabels(payload.phases, checkpoints);
  if (phases.length > 0) {
    details.push(workflowEventListDetail("Phases", phases, phases.length));
  }
  if (checkpoints.length > 0) {
    details.push(workflowEventListDetail(
      "Checkpoints",
      checkpoints.map((item) => stringRecordValue(item, "name")).filter(Boolean),
      checkpoints.length,
    ));
  }
  const logs = workflowEventRecords(payload.logs);
  if (logs.length > 0) {
    details.push(workflowEventListDetail(
      "Logs",
      logs.map(workflowEventLogLabel).filter(Boolean),
      logs.length,
    ));
  }
  const stateKeys = workflowEventStateKeys(payload.state);
  if (stateKeys.length > 0) {
    details.push(workflowEventListDetail("State", stateKeys, stateKeys.length));
  }
  const value = workflowEventValueLabel(payload.value);
  if (value) {
    details.push(`Value ${value}`);
  }
  return details.filter(Boolean);
}

function workflowEventRecords(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value)
    ? value.filter((item): item is Record<string, unknown> =>
      Boolean(item && typeof item === "object" && !Array.isArray(item)),
    )
    : [];
}

function workflowEventRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function workflowEventStateKeys(value: unknown): string[] {
  const record = workflowEventRecord(value);
  return record
    ? Object.keys(record).map((key) => key.trim()).filter(Boolean)
    : [];
}

function workflowEventStrings(value: unknown): string[] {
  return Array.isArray(value)
    ? value
      .map((item) => typeof item === "string" ? item.trim() : "")
      .filter(Boolean)
    : [];
}

function workflowEventNumberValue(value: unknown): string {
  return typeof value === "number" && Number.isFinite(value) ? String(value) : "";
}

function workflowEventPhaseLabels(value: unknown, checkpoints: Record<string, unknown>[]): string[] {
  const phases = workflowEventStrings(value);
  if (phases.length > 0) {
    return phases;
  }
  return checkpoints
    .filter((item) => {
      const data = item.data;
      return Boolean(data && typeof data === "object" && !Array.isArray(data) &&
        stringRecordValue(data as Record<string, unknown>, "type") === "phase");
    })
    .map((item) => stringRecordValue(item, "name"))
    .filter(Boolean);
}

function workflowEventListDetail(label: string, values: string[], total: number): string {
  const visible = values.slice(0, 3);
  if (visible.length === 0) {
    return `${label} ${total}`;
  }
  const suffix = total > visible.length ? ` +${total - visible.length}` : "";
  return `${label} ${visible.join(", ")}${suffix}`;
}

function workflowEventAgentCallLabel(item: Record<string, unknown>): string {
  const label = stringRecordValue(item, "label") || stringRecordValue(item, "checkpoint") || stringRecordValue(item, "key");
  const phase = stringRecordValue(item, "phase");
  return phase && label ? `${label} (${phase})` : label;
}

function workflowEventWorkflowCallLabel(item: Record<string, unknown>): string {
  const label = stringRecordValue(item, "label") ||
    stringRecordValue(item, "name") ||
    stringRecordValue(item, "workflow_id") ||
    stringRecordValue(item, "checkpoint") ||
    stringRecordValue(item, "key");
  const phase = stringRecordValue(item, "phase");
  return phase && label ? `${label} (${phase})` : label;
}

function workflowEventToolCallLabel(item: Record<string, unknown>): string {
  const name = stringRecordValue(item, "name") || stringRecordValue(item, "key");
  const server = stringRecordValue(item, "server");
  const label = stringRecordValue(item, "label") ||
    (server && name ? `${server}.${name}` : name) ||
    stringRecordValue(item, "checkpoint");
  const phase = stringRecordValue(item, "phase");
  return phase && label ? `${label} (${phase})` : label;
}

function workflowEventLogLabel(item: Record<string, unknown>): string {
  const message = stringRecordValue(item, "message");
  if (!message) {
    return "";
  }
  const level = stringRecordValue(item, "level");
  return level ? `${level}: ${message}` : message;
}

function workflowEventValueLabel(value: unknown): string {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return typeof value === "string" ? value.trim() : "";
  }
  const record = value as Record<string, unknown>;
  const status = stringRecordValue(record, "status");
  const summary = stringRecordValue(record, "summary");
  if (status && summary) {
    return `${status}: ${summary}`;
  }
  return summary || status;
}

function stringRecordValue(record: Record<string, unknown> | undefined, key: string): string {
  const value = record?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function booleanRecordValue(record: Record<string, unknown> | undefined, key: string): boolean {
  return record?.[key] === true;
}
