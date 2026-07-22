/**
 * INPUT: Persisted Workflow run decision snapshots.
 * OUTPUT: Stable launch-decision rows for Room Workflow run details.
 * POS: Pure UI model for Workflow launch decision evidence.
 */

import type { WorkflowRun } from "@/types/conversation/workflow";

export interface WorkflowLaunchDecisionLabels {
  checked: string;
  currentGoalRuns: string;
  match: string;
  nextTools: string;
  notChecked?: string;
  preflight?: string;
  score: string;
  trigger: string;
  workflow: string;
  workflowRuns?: string;
}

export interface WorkflowLaunchDecisionRow {
  key: string;
  label: string;
  value: string;
  title?: string;
}

interface WorkflowLaunchDecisionSnapshot {
  preflight?: {
    checked?: unknown;
    goal_scope?: unknown;
    reason?: unknown;
    recommended_tool?: unknown;
  };
  run_preflight?: {
    count?: unknown;
    goal_scope?: unknown;
    run_ids?: unknown;
  };
  current_goal_run_preflight?: {
    count?: unknown;
    goal_scope?: unknown;
    run_ids?: unknown;
  };
  selected?: {
    current_goal_run_ids?: unknown;
    existing_run_goal_scope?: unknown;
    existing_run_ids?: unknown;
    match?: {
      confidence?: unknown;
      score?: unknown;
    };
    name?: unknown;
    suggested_next_tools?: unknown;
    workflow_id?: unknown;
  };
  trigger?: unknown;
}

export function workflowRunLaunchDecisionRows(
  run: Pick<WorkflowRun, "decision">,
  labels: WorkflowLaunchDecisionLabels,
): WorkflowLaunchDecisionRow[] {
  const snapshot = workflowRunLaunchDecisionSnapshot(run);
  if (!snapshot) {
    return [];
  }
  const rows: WorkflowLaunchDecisionRow[] = [];
  const trigger = workflowDecisionString(snapshot.trigger);
  if (trigger) {
    rows.push({
      key: "trigger",
      label: labels.trigger,
      value: workflowDecisionReadableIdentifier(trigger),
    });
  }
  const workflowName = workflowDecisionString(snapshot.selected?.name);
  const workflowId = workflowDecisionString(snapshot.selected?.workflow_id);
  if (workflowName || workflowId) {
    rows.push({
      key: "workflow",
      label: labels.workflow,
      title: workflowId,
      value: workflowName || workflowDecisionShortIdentifier(workflowId),
    });
  }
  const confidence = workflowDecisionString(snapshot.selected?.match?.confidence);
  const score = workflowDecisionNumber(snapshot.selected?.match?.score);
  if (confidence || score !== null) {
    rows.push({
      key: "match",
      label: labels.match,
      value: [confidence, score !== null ? `${labels.score} ${score}` : ""].filter(Boolean).join(", "),
    });
  }
  const directPreflight = snapshot.preflight;
  if (directPreflight) {
    const checked = workflowDecisionBoolean(directPreflight.checked);
    const goalScope = workflowDecisionString(directPreflight.goal_scope);
    const recommendedTool = workflowDecisionString(directPreflight.recommended_tool);
    const reason = workflowDecisionString(directPreflight.reason);
    rows.push({
      key: "preflight",
      label: labels.preflight ?? labels.workflowRuns ?? labels.currentGoalRuns,
      title: reason,
      value: [
        checked === true ? labels.checked : checked === false ? labels.notChecked ?? "not checked" : "",
        workflowDecisionReadableIdentifier(goalScope),
        recommendedTool,
      ].filter(Boolean).join(", "),
    });
  }
  const preflight = snapshot.run_preflight ?? snapshot.current_goal_run_preflight;
  const runIds = workflowDecisionStringList(preflight?.run_ids);
  const checkedCount = workflowDecisionNumber(preflight?.count);
  if (preflight && (checkedCount !== null || runIds.length > 0)) {
    const goalScope = workflowDecisionString(preflight.goal_scope);
    const isCurrentGoal = goalScope === "current_goal";
    rows.push({
      key: isCurrentGoal ? "current_goal_runs" : "workflow_runs",
      label: isCurrentGoal ? labels.currentGoalRuns : labels.workflowRuns ?? labels.currentGoalRuns,
      title: runIds.join(", "),
      value: `${checkedCount ?? runIds.length} ${labels.checked}${runIds.length > 0 ? `, ${runIds.map(workflowDecisionShortIdentifier).join(", ")}` : ""}`,
    });
  }
  const suggestedTools = workflowDecisionSuggestedToolNames(snapshot.selected?.suggested_next_tools);
  if (suggestedTools.length > 0) {
    rows.push({
      key: "next_tools",
      label: labels.nextTools,
      title: suggestedTools.join(" -> "),
      value: suggestedTools.join(" -> "),
    });
  }
  return rows;
}

function workflowRunLaunchDecisionSnapshot(run: Pick<WorkflowRun, "decision">): WorkflowLaunchDecisionSnapshot | null {
  const decision = workflowDecisionRecord(run.decision);
  const snapshot = workflowDecisionRecord(decision?.workflow_recommendation) as WorkflowLaunchDecisionSnapshot | null;
  return snapshot;
}

function workflowDecisionSuggestedToolNames(value: unknown): string[] {
  if (!Array.isArray(value)) {
    return [];
  }
  return value
    .map((item) => workflowDecisionString(workflowDecisionRecord(item)?.name))
    .filter(Boolean);
}

function workflowDecisionStringList(value: unknown): string[] {
  if (!Array.isArray(value)) {
    return [];
  }
  return value.map(workflowDecisionString).filter(Boolean);
}

function workflowDecisionRecord(value: unknown): Record<string, unknown> | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return null;
  }
  return value as Record<string, unknown>;
}

function workflowDecisionString(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function workflowDecisionNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function workflowDecisionBoolean(value: unknown): boolean | null {
  return typeof value === "boolean" ? value : null;
}

function workflowDecisionReadableIdentifier(value: string): string {
  return value
    .split(/[_-]+/g)
    .filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join(" ");
}

function workflowDecisionShortIdentifier(value: string): string {
  return value.length > 12 ? `${value.slice(0, 6)}...${value.slice(-4)}` : value;
}
