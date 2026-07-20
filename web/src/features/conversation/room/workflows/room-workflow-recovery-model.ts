/**
 * INPUT: Workflow run and node-run protocol payloads.
 * OUTPUT: Room Workflow recovery affordance decisions.
 * POS: Pure UI model for Workflow run recovery controls.
 */

import type { WorkflowNodeRun, WorkflowRun } from "@/types/conversation/workflow";

export function isWorkflowRunActive(run: WorkflowRun): boolean {
  return run.status === "queued" || run.status === "running" || run.status === "paused";
}

export function workflowRunCanResumeFromSurface(run: WorkflowRun): boolean {
  return run.status === "paused" || workflowRunNeedsManualResume(run);
}

export function workflowRunNeedsManualResume(run: WorkflowRun): boolean {
  if (run.status !== "queued" && run.status !== "running") {
    return false;
  }
  return !workflowRunHasActiveNode(run);
}

export function workflowRunHasActiveNode(run: WorkflowRun): boolean {
  return (run.node_runs ?? []).some(workflowNodeRunIsActive);
}

function workflowNodeRunIsActive(node_run: WorkflowNodeRun): boolean {
  if (node_run.status !== "pending" && node_run.status !== "running") {
    return false;
  }
  return Boolean(node_run.task_id || workflowNodeRunHasActiveChild(node_run));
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

function workflowNodeRunField(node_run: WorkflowNodeRun, key: string): string {
  return workflowMapString(node_run.output, key) || workflowMapString(node_run.input, key);
}

function workflowMapString(source: Record<string, unknown> | undefined, key: string): string {
  const value = source?.[key];
  return typeof value === "string" ? value.trim() : "";
}
