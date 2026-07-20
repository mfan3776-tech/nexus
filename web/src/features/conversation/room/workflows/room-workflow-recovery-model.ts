/**
 * INPUT: Workflow run and node-run protocol payloads.
 * OUTPUT: Room Workflow recovery affordance decisions.
 * POS: Pure UI model for Workflow run recovery controls.
 */

import type { WorkflowNodeRun, WorkflowRun } from "@/types/conversation/workflow";

export interface WorkflowRunProgress {
  activeNodeCount: number;
  completedNodeCount: number;
  failedNodeCount: number;
  nodeCount: number;
  nodeRunCount: number;
  retryableNodeRuns: WorkflowNodeRun[];
  runningNodeCount: number;
}

export function isWorkflowRunActive(run: WorkflowRun): boolean {
  return run.status === "queued" || run.status === "running" || run.status === "paused";
}

export function workflowRunCanResumeFromSurface(run: WorkflowRun): boolean {
  if (run.recovery) {
    return run.recovery.can_resume;
  }
  return run.status === "paused" || workflowRunNeedsManualResume(run);
}

export function workflowRunCanRedispatchActiveFromSurface(run: WorkflowRun): boolean {
  if (run.recovery) {
    return run.recovery.can_redispatch_active;
  }
  if (run.status !== "queued" && run.status !== "running") {
    return false;
  }
  return latestWorkflowNodeRunAttempts(run.node_runs ?? []).some(workflowNodeRunCanRedispatchActive);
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

function retryableWorkflowNodeRuns(run: WorkflowRun, latestNodeRuns: WorkflowNodeRun[]): WorkflowNodeRun[] {
  const retryableIds = new Set(run.recovery?.retryable_node_run_ids ?? []);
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
