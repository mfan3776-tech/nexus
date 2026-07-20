/**
 * INPUT: Raw Goal workflow_changed events.
 * OUTPUT: Per-run Workflow activity summaries for the Goal panel.
 * POS: Pure projection model for Goal Workflow visibility.
 */

import type { GoalEvent } from "@/types/conversation/goal";
import type { WorkflowNodeRunStatus, WorkflowRunStatus } from "@/types/conversation/workflow";

export interface GoalWorkflowActivity {
  id: string;
  workflowId: string;
  runId: string;
  action: string;
  status: WorkflowRunStatus | "";
  commandName: string;
  latestPhase: string;
  latestNodeKey: string;
  latestAttempt: number | null;
  nodeCount: number;
  activeNodeCount: number;
  completedNodeCount: number;
  failedNodeCount: number;
  redispatchActiveNodeCount: number;
  retryableNodeCount: number;
  eventCount: number;
  needsAttention: boolean;
  updatedAt: string;
}

interface MutableWorkflowActivity {
  action: string;
  commandName: string;
  events: GoalEvent[];
  latestAttempt: number | null;
  latestNodeKey: string;
  latestPhase: string;
  runId: string;
  status: WorkflowRunStatus | "";
  updatedAt: string;
  workflowId: string;
  nodeCount: number | null;
  activeNodeCount: number | null;
  completedNodeCount: number | null;
  failedNodeCount: number | null;
  redispatchActiveNodeCount: number | null;
  retryableNodeCount: number | null;
  nodes: Map<string, WorkflowActivityNodeState>;
}

interface WorkflowActivityNodeState {
  action: string;
  attempt: number | null;
  status: WorkflowNodeRunStatus | "";
  updatedAt: string;
}

export function projectGoalWorkflowActivities(
  events: GoalEvent[],
  limit = 3,
): GoalWorkflowActivity[] {
  const groups = new Map<string, MutableWorkflowActivity>();
  for (const event of [...events]
    .filter((item) => item.event_type === "workflow_changed")
    .sort((left, right) => eventTimestamp(left) - eventTimestamp(right))) {
    const workflowId = payloadString(event, "workflow_id");
    const runId = payloadString(event, "run_id");
    const groupKey = runId || workflowId || event.id;
    const current = groups.get(groupKey) ?? createActivityGroup(workflowId, runId, event);
    applyWorkflowEvent(current, event);
    groups.set(groupKey, current);
  }
  return [...groups.values()]
    .map(finalizeWorkflowActivity)
    .sort((left, right) => Date.parse(right.updatedAt) - Date.parse(left.updatedAt))
    .slice(0, Math.max(0, limit));
}

function createActivityGroup(
  workflowId: string,
  runId: string,
  event: GoalEvent,
): MutableWorkflowActivity {
  return {
    action: "",
    commandName: "",
    events: [],
    latestAttempt: null,
    latestNodeKey: "",
    latestPhase: "",
    activeNodeCount: null,
    completedNodeCount: null,
    failedNodeCount: null,
    nodeCount: null,
    nodes: new Map(),
    redispatchActiveNodeCount: null,
    retryableNodeCount: null,
    runId,
    status: "",
    updatedAt: event.created_at,
    workflowId,
  };
}

function applyWorkflowEvent(activity: MutableWorkflowActivity, event: GoalEvent): void {
  activity.events.push(event);
  activity.updatedAt = event.created_at;
  activity.workflowId = payloadString(event, "workflow_id") || activity.workflowId;
  activity.runId = payloadString(event, "run_id") || activity.runId;
  activity.action = payloadString(event, "action") || activity.action;
  activity.commandName = payloadString(event, "command_name") || activity.commandName;
  activity.latestPhase = payloadString(event, "latest_phase") || activity.latestPhase;
  activity.status = payloadWorkflowRunStatus(event) || activity.status;
  activity.nodeCount = payloadNumber(event, "node_count") ?? activity.nodeCount;
  activity.activeNodeCount = payloadNumber(event, "active_node_count") ?? activity.activeNodeCount;
  activity.completedNodeCount = payloadNumber(event, "completed_node_count") ?? activity.completedNodeCount;
  activity.failedNodeCount = payloadNumber(event, "failed_node_count") ?? activity.failedNodeCount;
  activity.redispatchActiveNodeCount = payloadNumber(event, "redispatch_active_node_count") ?? activity.redispatchActiveNodeCount;
  activity.retryableNodeCount = payloadNumber(event, "retryable_node_count") ?? activity.retryableNodeCount;
  const nodeKey = payloadString(event, "node_key") || payloadString(event, "node_run_id");
  if (nodeKey) {
    activity.latestNodeKey = nodeKey;
    const attempt = payloadNumber(event, "attempt");
    activity.latestAttempt = attempt ?? activity.latestAttempt;
    activity.nodes.set(nodeKey, {
      action: activity.action,
      attempt,
      status: payloadWorkflowNodeStatus(event) || nodeStatusFromAction(activity.action),
      updatedAt: event.created_at,
    });
  }
}

function finalizeWorkflowActivity(activity: MutableWorkflowActivity): GoalWorkflowActivity {
  const nodes = [...activity.nodes.values()];
  const inferredFailedNodeCount = nodes.filter((node) => isFailedNodeStatus(node.status)).length;
  const inferredActiveNodeCount = nodes.filter((node) => isActiveNodeStatus(node.status)).length;
  const inferredCompletedNodeCount = nodes.filter((node) => isTerminalNodeStatus(node.status)).length;
  const activeNodeCount = activity.activeNodeCount ?? inferredActiveNodeCount;
  const completedNodeCount = activity.completedNodeCount ?? inferredCompletedNodeCount;
  const failedNodeCount = activity.failedNodeCount ?? inferredFailedNodeCount;
  const nodeCount = activity.nodeCount ?? nodes.length;
  const redispatchActiveNodeCount = activity.redispatchActiveNodeCount ?? 0;
  const retryableNodeCount = activity.retryableNodeCount ?? inferredFailedNodeCount;
  return {
    action: activity.action,
    activeNodeCount,
    commandName: activity.commandName,
    completedNodeCount,
    eventCount: activity.events.length,
    failedNodeCount,
    id: activity.runId || activity.workflowId || activity.events[activity.events.length - 1]?.id || "workflow",
    latestAttempt: activity.latestAttempt,
    latestNodeKey: activity.latestNodeKey,
    latestPhase: activity.latestPhase,
    needsAttention: workflowActivityNeedsAttention(activity, retryableNodeCount, failedNodeCount, redispatchActiveNodeCount),
    nodeCount,
    redispatchActiveNodeCount,
    retryableNodeCount,
    runId: activity.runId,
    status: activity.status,
    updatedAt: activity.updatedAt,
    workflowId: activity.workflowId,
  };
}

function payloadWorkflowRunStatus(event: GoalEvent): WorkflowRunStatus | "" {
  const value = payloadString(event, "status");
  return isWorkflowRunStatus(value) ? value : "";
}

function payloadWorkflowNodeStatus(event: GoalEvent): WorkflowNodeRunStatus | "" {
  const value = payloadString(event, "node_status");
  return isWorkflowNodeRunStatus(value) ? value : "";
}

function nodeStatusFromAction(action: string): WorkflowNodeRunStatus | "" {
  switch (action) {
    case "node_task_failed":
    case "node_dispatch_failed":
    case "node_retry_dispatch_failed":
      return "failed";
    case "node_task_running":
    case "node_dispatch_started":
    case "node_room_dispatch_started":
    case "node_retry_dispatched":
    case "node_retry_queued":
    case "workflow_child_run_started":
    case "workflow_tool_call_started":
      return "running";
    case "node_task_succeeded":
    case "workflow_child_run_completed":
    case "workflow_tool_call_succeeded":
      return "succeeded";
    default:
      return "";
  }
}

function workflowActivityNeedsAttention(
  activity: MutableWorkflowActivity,
  retryableNodeCount: number,
  failedNodeCount: number,
  redispatchActiveNodeCount: number,
): boolean {
  return retryableNodeCount > 0 ||
    failedNodeCount > 0 ||
    redispatchActiveNodeCount > 0 ||
    activity.status === "failed" ||
    activity.status === "paused" ||
    activity.action === "script_waiting_for_human" ||
    activity.action.includes("failed");
}

function isWorkflowRunStatus(value: string): value is WorkflowRunStatus {
  return ["queued", "running", "paused", "succeeded", "failed", "cancelled"].includes(value);
}

function isWorkflowNodeRunStatus(value: string): value is WorkflowNodeRunStatus {
  return ["pending", "running", "succeeded", "failed", "skipped", "cancelled"].includes(value);
}

function isActiveNodeStatus(status: WorkflowNodeRunStatus | ""): boolean {
  return status === "pending" || status === "running";
}

function isTerminalNodeStatus(status: WorkflowNodeRunStatus | ""): boolean {
  return status === "succeeded" || isFailedNodeStatus(status);
}

function isFailedNodeStatus(status: WorkflowNodeRunStatus | ""): boolean {
  return status === "failed" || status === "skipped" || status === "cancelled";
}

function payloadString(event: GoalEvent, key: string): string {
  const value = event.payload?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function payloadNumber(event: GoalEvent, key: string): number | null {
  const value = event.payload?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function eventTimestamp(event: GoalEvent): number {
  const timestamp = Date.parse(event.created_at);
  return Number.isFinite(timestamp) ? timestamp : 0;
}
