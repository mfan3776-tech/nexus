/**
 * INPUT: Workflow run completed result snapshots returned by the backend.
 * OUTPUT: Stable Room Workflow rows for helper call-key result visibility.
 * POS: Pure UI model for durable JS Workflow completed-results inspection.
 */

import type { WorkflowRun, WorkflowRunCompletedResult } from "@/types/conversation/workflow";

export type WorkflowCompletedResultTone = "danger" | "muted" | "success";

export interface WorkflowCompletedResultRow {
  key: string;
  callKey: string;
  label: string;
  detail: string;
  status: string;
  summary: string;
  title: string;
  tone: WorkflowCompletedResultTone;
}

export function workflowCompletedResultRows(
  run: Pick<WorkflowRun, "completed_results">,
  limit = 8,
): WorkflowCompletedResultRow[] {
  const entries = Object.entries(run.completed_results ?? {});
  return entries
    .map(([key, result]) => workflowCompletedResultRow(key, result))
    .filter((row): row is WorkflowCompletedResultRow => Boolean(row))
    .sort((left, right) => {
      const labelCompare = left.label.localeCompare(right.label);
      return labelCompare !== 0 ? labelCompare : left.callKey.localeCompare(right.callKey);
    })
    .slice(0, Math.max(0, limit));
}

function workflowCompletedResultRow(
  key: string,
  result: WorkflowRunCompletedResult | undefined,
): WorkflowCompletedResultRow | null {
  const fallbackCallKey = key.trim();
  const callKey = workflowCompletedResultString(result?.call_key) || fallbackCallKey;
  if (!callKey) {
    return null;
  }
  const nodeKey = workflowCompletedResultString(result?.node_key);
  const status = workflowCompletedResultString(result?.status) || "unknown";
  const summary = workflowCompletedResultSummary(result, status);
  return {
    key: callKey,
    callKey,
    label: nodeKey || callKey,
    detail: workflowCompletedResultDetail(result, status),
    status,
    summary,
    title: workflowCompletedResultTitle(result),
    tone: workflowCompletedResultTone(status),
  };
}

function workflowCompletedResultDetail(
  result: WorkflowRunCompletedResult | undefined,
  status: string,
): string {
  const parts = [
    workflowCompletedResultString(result?.executor_type),
    status,
    workflowCompletedResultAttemptLabel(result?.attempt),
    workflowCompletedResultShortIdentifier(workflowCompletedResultString(result?.node_run_id)),
  ].filter(Boolean);
  return parts.join(" / ");
}

function workflowCompletedResultSummary(
  result: WorkflowRunCompletedResult | undefined,
  fallback: string,
): string {
  const error = workflowCompletedResultString(result?.error);
  if (error) {
    return workflowCompletedResultTruncate(error);
  }
  const summary = workflowCompletedResultValueSummary(result?.value);
  return workflowCompletedResultTruncate(summary || fallback);
}

function workflowCompletedResultValueSummary(value: unknown): string {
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
  const record = workflowCompletedResultRecord(value);
  if (record) {
    const direct = workflowCompletedResultFirstString(record, [
      "summary",
      "message",
      "text",
      "output",
      "result",
      "status",
      "error",
    ]);
    if (direct) {
      return direct;
    }
    const contentText = workflowCompletedResultContentText(record.content);
    if (contentText) {
      return contentText;
    }
    const structuredContent = workflowCompletedResultRecord(record.structured_content);
    if (structuredContent) {
      const nested = workflowCompletedResultFirstString(structuredContent, ["summary", "message", "text", "status"]);
      if (nested) {
        return nested;
      }
    }
    const keys = Object.keys(record).filter((item) => item.trim());
    return keys.length > 0 ? keys.slice(0, 4).join(", ") : "{}";
  }
  return "";
}

function workflowCompletedResultTitle(result: WorkflowRunCompletedResult | undefined): string {
  const error = workflowCompletedResultString(result?.error);
  if (error) {
    return error;
  }
  try {
    const encoded = JSON.stringify(result?.value);
    return typeof encoded === "string" ? encoded : workflowCompletedResultSummary(result, "");
  } catch {
    return workflowCompletedResultSummary(result, "");
  }
}

function workflowCompletedResultContentText(value: unknown): string {
  if (typeof value === "string") {
    return value.trim();
  }
  if (!Array.isArray(value)) {
    return "";
  }
  for (const item of value) {
    const record = workflowCompletedResultRecord(item);
    const text = workflowCompletedResultString(record?.text);
    if (text) {
      return text;
    }
  }
  return "";
}

function workflowCompletedResultFirstString(record: Record<string, unknown>, keys: string[]): string {
  for (const key of keys) {
    const value = workflowCompletedResultString(record[key]);
    if (value) {
      return value;
    }
  }
  return "";
}

function workflowCompletedResultAttemptLabel(value: unknown): string {
  return typeof value === "number" && Number.isFinite(value) ? `attempt ${value}` : "";
}

function workflowCompletedResultTone(status: string): WorkflowCompletedResultTone {
  switch (status) {
    case "succeeded":
      return "success";
    case "failed":
    case "cancelled":
      return "danger";
    default:
      return "muted";
  }
}

function workflowCompletedResultShortIdentifier(value: string): string {
  return value.length > 8 ? value.slice(0, 8) : value;
}

function workflowCompletedResultTruncate(value: string, maxLength = 160): string {
  const trimmed = value.trim();
  return trimmed.length > maxLength ? `${trimmed.slice(0, maxLength - 1)}...` : trimmed;
}

function workflowCompletedResultString(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function workflowCompletedResultRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}
