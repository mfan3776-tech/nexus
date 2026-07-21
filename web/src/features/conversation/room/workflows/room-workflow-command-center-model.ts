/**
 * INPUT: Workflow definitions, runs, and persisted template runtime contract metadata.
 * OUTPUT: Stable command-center metrics and runtime-contract rows for the Room Workflow surface.
 * POS: Pure UI model for Claude-style Workflow command and recovery visibility.
 */

import type { WorkflowDefinition, WorkflowRun, WorkflowRunStatus } from "@/types/conversation/workflow";

export interface WorkflowCommandCenterLabels {
  active: string;
  command: string;
  noCommand: string;
  next: string;
  recovery: string;
  runs: string;
}

export interface WorkflowCommandCenterMetric {
  key: "active" | "command" | "next" | "recovery" | "runs";
  label: string;
  tone: "active" | "attention" | "default" | "muted";
  value: string;
  title?: string;
}

export interface WorkflowRuntimeHelperRow {
  key: string;
  name: string;
  signature: string;
  description: string;
  recoveryBehavior: string;
}

export interface WorkflowRecoveryRuleRow {
  key: string;
  title: string;
  detail: string;
}

export interface WorkflowRuntimeContract {
  helpers: WorkflowRuntimeHelperRow[];
  recoveryRules: WorkflowRecoveryRuleRow[];
}

const activeRunStatuses = new Set<WorkflowRunStatus>(["queued", "running"]);

export function workflowCommandCenterMetrics(
  definition: Pick<WorkflowDefinition, "command_enabled" | "command_name">,
  runs: WorkflowRun[],
  labels: WorkflowCommandCenterLabels,
): WorkflowCommandCenterMetric[] {
  const latestRun = workflowLatestRun(runs);
  const activeCount = runs.filter((run) => activeRunStatuses.has(run.status)).length;
  const recoveryCount = workflowRecoveryAttentionCount(runs);
  return [
    {
      key: "command",
      label: labels.command,
      tone: definition.command_enabled && definition.command_name ? "active" : "muted",
      value: definition.command_enabled && definition.command_name ? `/${definition.command_name}` : labels.noCommand,
    },
    {
      key: "runs",
      label: labels.runs,
      tone: runs.length > 0 ? "default" : "muted",
      value: String(runs.length),
    },
    {
      key: "active",
      label: labels.active,
      tone: activeCount > 0 ? "active" : "muted",
      value: String(activeCount),
    },
    {
      key: "recovery",
      label: labels.recovery,
      tone: recoveryCount > 0 ? "attention" : "muted",
      value: String(recoveryCount),
    },
    {
      key: "next",
      label: labels.next,
      tone: workflowRunNeedsAttention(latestRun) ? "attention" : latestRun ? "default" : "muted",
      value: workflowRunNextAction(latestRun),
      title: latestRun?.run_id,
    },
  ];
}

export function workflowRuntimeContractFromDefinition(
  definition: Pick<WorkflowDefinition, "metadata">,
): WorkflowRuntimeContract {
  return {
    helpers: workflowRuntimeHelperRows(definition.metadata?.runtime_helpers),
    recoveryRules: workflowRecoveryRuleRows(definition.metadata?.recovery_rules),
  };
}

function workflowLatestRun(runs: WorkflowRun[]): WorkflowRun | null {
  let selected: WorkflowRun | null = null;
  let selectedTimestamp = Number.NEGATIVE_INFINITY;
  for (const run of runs) {
    const timestamp = workflowRunTimestamp(run);
    if (!selected || timestamp > selectedTimestamp) {
      selected = run;
      selectedTimestamp = timestamp;
    }
  }
  return selected;
}

function workflowRunTimestamp(run: WorkflowRun): number {
  const updatedAt = Date.parse(run.updated_at);
  const createdAt = Date.parse(run.created_at);
  return Math.max(workflowFiniteTimestamp(updatedAt), workflowFiniteTimestamp(createdAt));
}

function workflowFiniteTimestamp(value: number): number {
  return Number.isFinite(value) ? value : Number.NEGATIVE_INFINITY;
}

function workflowRecoveryAttentionCount(runs: WorkflowRun[]): number {
  return runs.reduce((total, run) => {
    if (!workflowRunNeedsAttention(run)) {
      return total;
    }
    return total + 1;
  }, 0);
}

function workflowRunNeedsAttention(run: WorkflowRun | null): boolean {
  if (!run?.recovery) {
    return false;
  }
  return Boolean(
    run.recovery.can_retry ||
    run.recovery.can_resume ||
    run.recovery.can_redispatch_active ||
    (run.recovery.retryable_node_run_ids?.length ?? 0) > 0 ||
    run.recovery.waiting_human_checkpoint,
  );
}

function workflowRunNextAction(run: WorkflowRun | null): string {
  if (!run) {
    return "-";
  }
  const action = workflowString(run.recovery?.next_action);
  if (!action || action === "none") {
    return workflowReadableIdentifier(run.status);
  }
  return workflowReadableIdentifier(action);
}

function workflowRuntimeHelperRows(value: unknown): WorkflowRuntimeHelperRow[] {
  return workflowRecordList(value).flatMap((item, index) => {
    const name = workflowString(item.name);
    if (!name) {
      return [];
    }
    return [{
      key: `${name}:${index}`,
      name,
      signature: workflowString(item.signature),
      description: workflowString(item.description),
      recoveryBehavior: workflowString(item.recovery_behavior),
    }];
  });
}

function workflowRecoveryRuleRows(value: unknown): WorkflowRecoveryRuleRow[] {
  return workflowRecordList(value).flatMap((item, index) => {
    const title = workflowString(item.title);
    if (!title) {
      return [];
    }
    return [{
      key: `${title}:${index}`,
      title,
      detail: workflowString(item.detail),
    }];
  });
}

function workflowRecordList(value: unknown): Array<Record<string, unknown>> {
  if (!Array.isArray(value)) {
    return [];
  }
  return value.flatMap((item) => {
    if (!item || typeof item !== "object" || Array.isArray(item)) {
      return [];
    }
    return [item as Record<string, unknown>];
  });
}

function workflowString(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function workflowReadableIdentifier(value: string): string {
  return value
    .split(/[_-]+/g)
    .filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join(" ");
}
