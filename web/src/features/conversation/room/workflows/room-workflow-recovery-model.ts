/**
 * INPUT: Workflow run and node-run protocol payloads.
 * OUTPUT: Room Workflow recovery affordance decisions.
 * POS: Pure UI model for Workflow run recovery controls.
 */

import type { WorkflowNodeRun, WorkflowRun, WorkflowRunSuggestedAction } from "@/types/conversation/workflow";

export interface WorkflowRunProgress {
  activeNodeCount: number;
  completedNodeCount: number;
  failedNodeCount: number;
  nodeCount: number;
  nodeRunCount: number;
  retryableNodeRuns: WorkflowNodeRun[];
  runningNodeCount: number;
}

export type WorkflowRunSurfaceRecoveryAction = "cancel" | "pause" | "redispatch_active" | "resume" | "retry";

export type WorkflowRunSurfaceRecoveryRequest =
  | {
      action: "retry";
      input?: Record<string, unknown>;
      nodeRunId: string;
      reason: string;
      runId: string;
    }
  | {
      action: "redispatch_active";
      reason: string;
      redispatchActive: boolean;
      runId: string;
    }
  | {
      action: "resume";
      checkpointKey?: string;
      reason: string;
      response?: unknown;
      runId: string;
      retryFailedScript?: boolean;
    }
  | {
      action: "pause";
      reason: string;
      runId: string;
    }
  | {
      action: "cancel";
      reason: string;
      runId: string;
    };

export function isWorkflowRunActive(run: WorkflowRun): boolean {
  return run.status === "queued" || run.status === "running" || run.status === "paused";
}

export function workflowRunCanResumeFromSurface(run: WorkflowRun): boolean {
  if (workflowRunSuggestedAction(run, "resume")) {
    return true;
  }
  if (run.recovery) {
    return run.recovery.can_resume;
  }
  return run.status === "paused" || workflowRunNeedsManualResume(run);
}

export function workflowRunCanRedispatchActiveFromSurface(run: WorkflowRun): boolean {
  if (workflowRunSuggestedAction(run, "redispatch_active")) {
    return true;
  }
  if (run.recovery) {
    return run.recovery.can_redispatch_active;
  }
  if (run.status !== "queued" && run.status !== "running") {
    return false;
  }
  return latestWorkflowNodeRunAttempts(run.node_runs ?? []).some(workflowNodeRunCanRedispatchActive);
}

export function workflowRunCanPauseFromSurface(run: WorkflowRun): boolean {
  if (workflowRunSuggestedAction(run, "pause")) {
    return true;
  }
  return run.recovery?.can_pause ?? (run.status === "queued" || run.status === "running");
}

export function workflowRunCanCancelFromSurface(run: WorkflowRun): boolean {
  if (workflowRunSuggestedAction(run, "cancel")) {
    return true;
  }
  return run.recovery?.can_cancel ?? isWorkflowRunActive(run);
}

export function workflowRunNeedsManualResume(run: WorkflowRun): boolean {
  if (run.recovery) {
    return run.recovery.next_action === "resume_workflow" && run.recovery.can_resume;
  }
  if (run.status !== "queued" && run.status !== "running") {
    return false;
  }
  return !workflowRunHasActiveNode(run);
}

export function workflowRunHasActiveNode(run: WorkflowRun): boolean {
  if (run.recovery) {
    return Boolean(run.recovery.active_node_run_ids?.length);
  }
  return latestWorkflowNodeRunAttempts(run.node_runs ?? []).some(workflowNodeRunIsActive);
}

export function workflowRunProgressFromSurface(run: WorkflowRun): WorkflowRunProgress {
  const latestNodeRuns = latestWorkflowNodeRunAttempts(run.node_runs ?? []);
  const retryableNodeRuns = retryableWorkflowNodeRuns(run, latestNodeRuns);
  if (run.progress) {
    return {
      activeNodeCount: run.progress.active_node_count,
      completedNodeCount: run.progress.completed_node_count,
      failedNodeCount: run.progress.failed_node_count,
      nodeCount: run.progress.node_count,
      nodeRunCount: run.progress.node_run_count,
      retryableNodeRuns,
      runningNodeCount: run.progress.running_node_count,
    };
  }
  return {
    activeNodeCount: latestNodeRuns.filter(workflowNodeRunIsActiveStatus).length,
    completedNodeCount: latestNodeRuns.filter(workflowNodeRunIsTerminal).length,
    failedNodeCount: latestNodeRuns.filter((nodeRun) => nodeRun.status === "failed").length,
    nodeCount: latestNodeRuns.length,
    nodeRunCount: run.node_runs?.length ?? 0,
    retryableNodeRuns,
    runningNodeCount: latestNodeRuns.filter((nodeRun) => nodeRun.status === "running").length,
  };
}

export function workflowRunHasRecoveryActionsFromSurface(run: WorkflowRun): boolean {
  const progress = workflowRunProgressFromSurface(run);
  return workflowRunCanResumeFromSurface(run)
    || workflowRunCanRedispatchActiveFromSurface(run)
    || workflowRunCanPauseFromSurface(run)
    || workflowRunCanCancelFromSurface(run)
    || progress.retryableNodeRuns.length > 0;
}

export function workflowRunRecoveryRequestFromSurface(
  run: WorkflowRun,
  action: "retry",
  nodeRun?: WorkflowNodeRun,
): Extract<WorkflowRunSurfaceRecoveryRequest, { action: "retry" }> | null;
export function workflowRunRecoveryRequestFromSurface(
  run: WorkflowRun,
  action: "redispatch_active",
): Extract<WorkflowRunSurfaceRecoveryRequest, { action: "redispatch_active" }> | null;
export function workflowRunRecoveryRequestFromSurface(
  run: WorkflowRun,
  action: "resume",
): Extract<WorkflowRunSurfaceRecoveryRequest, { action: "resume" }> | null;
export function workflowRunRecoveryRequestFromSurface(
  run: WorkflowRun,
  action: "pause",
): Extract<WorkflowRunSurfaceRecoveryRequest, { action: "pause" }> | null;
export function workflowRunRecoveryRequestFromSurface(
  run: WorkflowRun,
  action: "cancel",
): Extract<WorkflowRunSurfaceRecoveryRequest, { action: "cancel" }> | null;
export function workflowRunRecoveryRequestFromSurface(
  run: WorkflowRun,
  action: WorkflowRunSurfaceRecoveryAction,
  nodeRun?: WorkflowNodeRun,
): WorkflowRunSurfaceRecoveryRequest | null {
  const suggestedAction = workflowRunSuggestedAction(run, action, nodeRun?.node_run_id);
  const args = suggestedAction?.args ?? {};
  const runId = workflowRecordString(args, "run_id") || run.run_id;
  if (!runId) {
    return null;
  }
  if (action === "retry") {
    const nodeRunId = suggestedAction?.node_run_id || workflowRecordString(args, "node_run_id") || nodeRun?.node_run_id || "";
    if (!nodeRunId) {
      return null;
    }
    const input = workflowRecordValue(args, "input");
    return {
      action,
      ...(workflowRecordIsPlain(input) ? { input } : {}),
      nodeRunId,
      reason: workflowRecoveryReason(args, suggestedAction, "Retry requested from Room workflow surface."),
      runId,
    };
  }
  if (action === "redispatch_active") {
    return {
      action,
      reason: workflowRecoveryReason(args, suggestedAction, "Stale active workflow node recovery requested from Room workflow surface."),
      redispatchActive: workflowRecordBoolean(args, "redispatch_active") ?? true,
      runId,
    };
  }
  if (action === "pause") {
    return {
      action,
      reason: workflowRecoveryReason(args, suggestedAction, "Pause requested from Room workflow surface."),
      runId,
    };
  }
  if (action === "cancel") {
    return {
      action,
      reason: workflowRecoveryReason(args, suggestedAction, "Cancel requested from Room workflow surface."),
      runId,
    };
  }
  const response = workflowRecordValue(args, "response");
  const retryFailedScript = workflowRecordBoolean(args, "retry_failed_script") ?? false;
  return {
    action,
    checkpointKey: suggestedAction?.checkpoint_key || workflowRecordString(args, "checkpoint_key") || undefined,
    reason: workflowRecoveryReason(args, suggestedAction, "Resume requested from Room workflow surface."),
    ...(response === undefined ? {} : { response }),
    runId,
    ...(retryFailedScript ? { retryFailedScript } : {}),
  };
}

function retryableWorkflowNodeRuns(run: WorkflowRun, latestNodeRuns: WorkflowNodeRun[]): WorkflowNodeRun[] {
  const retryableIds = new Set([
    ...(run.recovery?.retryable_node_run_ids ?? []),
    ...workflowRunSuggestedRetryNodeRunIDs(run),
  ]);
  if (retryableIds.size === 0) {
    return latestNodeRuns.filter(workflowNodeRunIsRetryable);
  }
  return latestNodeRuns.filter((nodeRun) => retryableIds.has(nodeRun.node_run_id));
}

export function latestWorkflowNodeRunAttempts(nodeRuns: WorkflowNodeRun[]): WorkflowNodeRun[] {
  const orderedKeys: string[] = [];
  const latestByKey = new Map<string, WorkflowNodeRun>();
  nodeRuns.forEach((nodeRun, index) => {
    const key = workflowNodeRunAttemptKey(nodeRun, index);
    const current = latestByKey.get(key);
    if (!current) {
      orderedKeys.push(key);
      latestByKey.set(key, nodeRun);
      return;
    }
    if (nodeRun.attempt >= current.attempt) {
      latestByKey.set(key, nodeRun);
    }
  });
  return orderedKeys.map((key) => latestByKey.get(key)).filter((nodeRun): nodeRun is WorkflowNodeRun => Boolean(nodeRun));
}

function workflowNodeRunIsActive(node_run: WorkflowNodeRun): boolean {
  if (node_run.status !== "pending" && node_run.status !== "running") {
    return false;
  }
  return Boolean(node_run.task_id || workflowNodeRunHasActiveChild(node_run));
}

function workflowNodeRunCanRedispatchActive(node_run: WorkflowNodeRun): boolean {
  if (node_run.status !== "pending" && node_run.status !== "running") {
    return false;
  }
  if (node_run.status === "running" && node_run.task_id?.trim()) {
    return true;
  }
  return workflowNodeRunHasRecoverableChildStartup(node_run);
}

function workflowNodeRunIsActiveStatus(nodeRun: WorkflowNodeRun): boolean {
  return nodeRun.status === "pending" || nodeRun.status === "running";
}

function workflowNodeRunIsTerminal(nodeRun: WorkflowNodeRun): boolean {
  return ["succeeded", "failed", "skipped", "cancelled"].includes(nodeRun.status);
}

function workflowNodeRunIsRetryable(nodeRun: WorkflowNodeRun): boolean {
  return ["failed", "cancelled", "skipped"].includes(nodeRun.status);
}

function workflowNodeRunHasActiveChild(node_run: WorkflowNodeRun): boolean {
  if (node_run.executor_type !== "workflow") {
    return false;
  }
  return Boolean(
    workflowNodeRunField(node_run, "child_run_id") ||
      workflowNodeRunField(node_run, "child_workflow_id"),
  );
}

function workflowNodeRunHasRecoverableChildStartup(node_run: WorkflowNodeRun): boolean {
  if (node_run.executor_type !== "workflow") {
    return false;
  }
  return Boolean(
    workflowNodeRunField(node_run, "child_workflow_id") &&
      !workflowNodeRunField(node_run, "child_run_id"),
  );
}

function workflowNodeRunField(node_run: WorkflowNodeRun, key: string): string {
  return workflowMapString(node_run.output, key) || workflowMapString(node_run.input, key);
}

function workflowNodeRunAttemptKey(nodeRun: WorkflowNodeRun, index: number): string {
  if (nodeRun.node_key.trim()) {
    return `node_key:${nodeRun.node_key.trim()}`;
  }
  if (nodeRun.node_id?.trim()) {
    return `node_id:${nodeRun.node_id.trim()}`;
  }
  if (nodeRun.node_run_id.trim()) {
    return `node_run_id:${nodeRun.node_run_id.trim()}`;
  }
  return `index:${index}`;
}

function workflowMapString(source: Record<string, unknown> | undefined, key: string): string {
  const value = source?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function workflowRunSuggestedAction(
  run: WorkflowRun,
  action: WorkflowRunSurfaceRecoveryAction,
  nodeRunId = "",
): WorkflowRunSuggestedAction | null {
  const actions = run.recovery?.suggested_actions ?? [];
  return actions
    .filter((item) => workflowSurfaceRecoveryAction(item) === action)
    .filter((item) => {
      if (action !== "retry" || !nodeRunId) {
        return true;
      }
      return item.node_run_id === nodeRunId || workflowRecordString(item.args, "node_run_id") === nodeRunId;
    })
    .sort((left, right) => {
      const priority = left.priority - right.priority;
      if (priority !== 0) {
        return priority;
      }
      return left.action.localeCompare(right.action);
    })[0] ?? null;
}

function workflowRunSuggestedRetryNodeRunIDs(run: WorkflowRun): string[] {
  return (run.recovery?.suggested_actions ?? [])
    .filter((item) => workflowSurfaceRecoveryAction(item) === "retry")
    .map((item) => item.node_run_id || workflowRecordString(item.args, "node_run_id"))
    .filter(Boolean);
}

function workflowSurfaceRecoveryAction(action: WorkflowRunSuggestedAction): WorkflowRunSurfaceRecoveryAction | null {
  switch (action.action || action.tool) {
    case "retry_workflow_node":
      return "retry";
    case "retry_failed_script":
    case "resume_human_checkpoint":
    case "resume_workflow":
      return "resume";
    case "redispatch_active_nodes":
      return "redispatch_active";
    case "pause_workflow":
      return "pause";
    case "cancel_workflow":
      return "cancel";
    default:
      return action.tool === "retry_workflow_node" ? "retry" : null;
  }
}

function workflowRecoveryReason(
  args: Record<string, unknown>,
  suggestedAction: WorkflowRunSuggestedAction | null | undefined,
  fallback: string,
): string {
  return workflowRecordString(args, "reason") || suggestedAction?.reason?.trim() || fallback;
}

function workflowRecordString(input: Record<string, unknown> | null | undefined, key: string): string {
  const value = input?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function workflowRecordBoolean(input: Record<string, unknown> | null | undefined, key: string): boolean | null {
  const value = input?.[key];
  return typeof value === "boolean" ? value : null;
}

function workflowRecordValue(input: Record<string, unknown> | null | undefined, key: string): unknown {
  return input?.[key];
}

function workflowRecordIsPlain(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
