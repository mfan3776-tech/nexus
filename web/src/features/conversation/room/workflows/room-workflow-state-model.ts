/**
 * INPUT: Workflow run events with persisted script state payloads.
 * OUTPUT: Latest Room Workflow state snapshot rows for run detail rendering.
 * POS: Pure UI model for durable Workflow script state visibility.
 */

import type { WorkflowRun } from "@/types/conversation/workflow";

const HUMAN_CHECKPOINTS_KEY = "__human_checkpoints";

export interface WorkflowRunStateRow {
  key: string;
  label: string;
  title: string;
  value: string;
}

export function workflowRunStateSnapshot(run: WorkflowRun): Record<string, unknown> | null {
  let current: Record<string, unknown> | null = null;
  for (const event of run.events ?? []) {
    const next = workflowRecord(event.payload?.state);
    if (!next || Object.keys(next).length === 0) {
      continue;
    }
    current = workflowStateWithResumeOverrides(current, cloneWorkflowRecord(next));
  }
  return current;
}

export function workflowRunStateRows(run: WorkflowRun, limit = 8): WorkflowRunStateRow[] {
  const state = workflowRunStateSnapshot(run);
  if (!state) {
    return [];
  }
  const keys = Object.keys(state).filter((key) => key.trim());
  const orderedKeys = [
    ...keys.filter((key) => key !== HUMAN_CHECKPOINTS_KEY),
    ...keys.filter((key) => key === HUMAN_CHECKPOINTS_KEY),
  ];
  return orderedKeys.slice(0, Math.max(0, limit)).map((key) => {
    const value = key === HUMAN_CHECKPOINTS_KEY
      ? workflowHumanCheckpointSummary(state[key])
      : workflowStateValueSummary(state[key]);
    return {
      key,
      label: workflowStateKeyLabel(key),
      title: workflowStateValueTitle(state[key]),
      value,
    };
  }).filter((row) => row.value);
}

function workflowStateWithResumeOverrides(
  current: Record<string, unknown> | null,
  next: Record<string, unknown>,
): Record<string, unknown> {
  if (!current || Object.keys(current).length === 0 || Object.keys(next).length === 0) {
    return next;
  }
  const currentCheckpoints = workflowRecord(current[HUMAN_CHECKPOINTS_KEY]);
  const nextCheckpoints = workflowRecord(next[HUMAN_CHECKPOINTS_KEY]);
  if (!currentCheckpoints || !nextCheckpoints) {
    return next;
  }
  for (const [key, currentValue] of Object.entries(currentCheckpoints)) {
    const currentItem = workflowRecord(currentValue);
    const nextItem = workflowRecord(nextCheckpoints[key]);
    if (
      workflowRecordString(currentItem, "status").toLowerCase() === "resumed" &&
      workflowRecordString(nextItem, "status").toLowerCase() === "waiting"
    ) {
      nextCheckpoints[key] = currentItem;
    }
  }
  next[HUMAN_CHECKPOINTS_KEY] = nextCheckpoints;
  return next;
}

function workflowHumanCheckpointSummary(value: unknown): string {
  const checkpoints = workflowRecord(value);
  if (!checkpoints) {
    return workflowStateValueSummary(value);
  }
  const counts = new Map<string, number>();
  for (const item of Object.values(checkpoints)) {
    const status = workflowRecordString(workflowRecord(item), "status") || "unknown";
    counts.set(status, (counts.get(status) ?? 0) + 1);
  }
  if (counts.size === 0) {
    return "0 checkpoints";
  }
  return [...counts.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([status, count]) => `${status} ${count}`)
    .join(", ");
}

function workflowStateValueSummary(value: unknown): string {
  if (typeof value === "string") {
    return value.trim() || "\"\"";
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  if (value === null) {
    return "null";
  }
  if (Array.isArray(value)) {
    return `${value.length} items`;
  }
  const record = workflowRecord(value);
  if (record) {
    const keys = Object.keys(record).filter((key) => key.trim());
    return keys.length > 0 ? keys.slice(0, 4).join(", ") : "{}";
  }
  return "";
}

function workflowStateValueTitle(value: unknown): string {
  if (typeof value === "string") {
    return value.trim();
  }
  try {
    const encoded = JSON.stringify(value);
    return typeof encoded === "string" ? encoded : workflowStateValueSummary(value);
  } catch {
    return workflowStateValueSummary(value);
  }
}

function workflowStateKeyLabel(key: string): string {
  if (key === HUMAN_CHECKPOINTS_KEY) {
    return "human checkpoints";
  }
  return key.replace(/^_+/, "").replace(/_/g, " ");
}

function cloneWorkflowRecord(source: Record<string, unknown>): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(source)) {
    if (!key.trim()) {
      continue;
    }
    result[key] = cloneWorkflowValue(value);
  }
  return result;
}

function cloneWorkflowValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(cloneWorkflowValue);
  }
  const record = workflowRecord(value);
  if (record) {
    return cloneWorkflowRecord(record);
  }
  return value;
}

function workflowRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function workflowRecordString(record: Record<string, unknown> | null, key: string): string {
  const value = record?.[key];
  return typeof value === "string" ? value.trim() : "";
}
