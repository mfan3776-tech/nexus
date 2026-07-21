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
  activeNodeRunIds: string[];
  commandName: string;
  latestPhase: string;
  latestNodeKey: string;
  latestNodeRunId: string;
  latestAttempt: number | null;
  latestAgentType: string;
  nodeCount: number;
  activeNodeCount: number;
  completedNodeCount: number;
  failedNodeCount: number;
  redispatchActiveNodeCount: number;
  redispatchActiveNodeRunIds: string[];
  retryableNodeCount: number;
  retryableNodeRunIds: string[];
  retryableNodeRunId: string;
  recoveryState: string;
  recoveryNextAction: string;
  recoveryCanResume: boolean;
  recoveryCanRetry: boolean;
  recoveryCanRedispatchActive: boolean;
  recoveryCanPause: boolean;
  recoveryCanCancel: boolean;
  eventCount: number;
  needsAttention: boolean;
  updatedAt: string;
}

export type GoalWorkflowRecoveryAction = "redispatch_active" | "resume" | "retry";

interface MutableWorkflowActivity {
  action: string;
  commandName: string;
  events: GoalEvent[];
  latestAttempt: number | null;
  latestAgentType: string;
  latestNodeKey: string;
  latestNodeRunId: string;
  latestPhase: string;
  runId: string;
  status: WorkflowRunStatus | "";
  updatedAt: string;
  workflowId: string;
  activeNodeRunIds: string[];
  nodeCount: number | null;
  activeNodeCount: number | null;
  completedNodeCount: number | null;
  failedNodeCount: number | null;
  redispatchActiveNodeCount: number | null;
  redispatchActiveNodeRunIds: string[];
  retryableNodeCount: number | null;
  retryableNodeRunIds: string[];
  recoveryState: string;
  recoveryNextAction: string;
  recoveryCanResume: boolean | null;
  recoveryCanRetry: boolean | null;
  recoveryCanRedispatchActive: boolean | null;
  recoveryCanPause: boolean | null;
  recoveryCanCancel: boolean | null;
  nodes: Map<string, WorkflowActivityNodeState>;
}

interface WorkflowActivityNodeState {
  action: string;
  attempt: number | null;
  nodeRunId: string;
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
    latestAgentType: "",
    latestNodeKey: "",
    latestNodeRunId: "",
    latestPhase: "",
    activeNodeRunIds: [],
    activeNodeCount: null,
    completedNodeCount: null,
    failedNodeCount: null,
    nodeCount: null,
    nodes: new Map(),
    redispatchActiveNodeCount: null,
    redispatchActiveNodeRunIds: [],
    recoveryCanCancel: null,
    recoveryCanPause: null,
    recoveryCanRedispatchActive: null,
    recoveryCanResume: null,
    recoveryCanRetry: null,
    recoveryNextAction: "",
    recoveryState: "",
    retryableNodeCount: null,
    retryableNodeRunIds: [],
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
  activity.latestPhase = payloadString(event, "latest_phase") || payloadString(event, "phase") || activity.latestPhase;
  activity.latestAgentType = payloadString(event, "agent_type") || activity.latestAgentType;
  activity.status = payloadWorkflowRunStatus(event) || activity.status;
  activity.nodeCount = payloadNumber(event, "node_count") ?? activity.nodeCount;
  const activeNodeCount = payloadNumber(event, "active_node_count");
  activity.activeNodeCount = activeNodeCount ?? activity.activeNodeCount;
  activity.completedNodeCount = payloadNumber(event, "completed_node_count") ?? activity.completedNodeCount;
  activity.failedNodeCount = payloadNumber(event, "failed_node_count") ?? activity.failedNodeCount;
  const redispatchActiveNodeCount = payloadNumber(event, "redispatch_active_node_count");
  activity.redispatchActiveNodeCount = redispatchActiveNodeCount ?? activity.redispatchActiveNodeCount;
  const retryableNodeCount = payloadNumber(event, "retryable_node_count");
  activity.retryableNodeCount = retryableNodeCount ?? activity.retryableNodeCount;
  activity.activeNodeRunIds = nextPayloadStringList(
    event,
    "active_node_run_ids",
    activity.activeNodeRunIds,
    activeNodeCount,
  );
  activity.redispatchActiveNodeRunIds = nextPayloadStringList(
    event,
    "redispatch_active_node_run_ids",
    activity.redispatchActiveNodeRunIds,
    redispatchActiveNodeCount,
  );
  activity.retryableNodeRunIds = nextPayloadStringList(
    event,
    "retryable_node_run_ids",
    activity.retryableNodeRunIds,
    retryableNodeCount,
  );
  activity.recoveryState = payloadString(event, "recovery_state") || activity.recoveryState;
  activity.recoveryNextAction = payloadString(event, "recovery_next_action") || activity.recoveryNextAction;
  activity.recoveryCanResume = payloadBoolean(event, "recovery_can_resume") ?? activity.recoveryCanResume;
  activity.recoveryCanRetry = payloadBoolean(event, "recovery_can_retry") ?? activity.recoveryCanRetry;
  const canRedispatchActive = payloadBoolean(event, "recovery_can_redispatch_active");
  activity.recoveryCanRedispatchActive = canRedispatchActive ?? activity.recoveryCanRedispatchActive;
  activity.recoveryCanPause = payloadBoolean(event, "recovery_can_pause") ?? activity.recoveryCanPause;
  activity.recoveryCanCancel = payloadBoolean(event, "recovery_can_cancel") ?? activity.recoveryCanCancel;
  const nodeRunId = payloadString(event, "node_run_id");
  const nodeKey = payloadString(event, "node_key") || nodeRunId;
  if (nodeKey) {
    activity.latestNodeKey = nodeKey;
    activity.latestNodeRunId = nodeRunId || activity.latestNodeRunId;
    const attempt = payloadNumber(event, "attempt");
    activity.latestAttempt = attempt ?? activity.latestAttempt;
    activity.nodes.set(nodeKey, {
      action: activity.action,
      attempt,
      nodeRunId,
      status: payloadWorkflowNodeStatus(event) || nodeStatusFromAction(activity.action),
      updatedAt: event.created_at,
    });
  }
}

function finalizeWorkflowActivity(activity: MutableWorkflowActivity): GoalWorkflowActivity {
  const nodeEntries = [...activity.nodes.entries()];
  const nodes = nodeEntries.map(([, node]) => node);
  const inferredFailedNodeCount = nodes.filter((node) => isFailedNodeStatus(node.status)).length;
  const inferredActiveNodeCount = nodes.filter((node) => isActiveNodeStatus(node.status)).length;
  const inferredCompletedNodeCount = nodes.filter((node) => isTerminalNodeStatus(node.status)).length;
  const retryableNodeRunId = activity.retryableNodeRunIds[0] ?? (
    activity.retryableNodeCount === 0 ? "" : latestWorkflowRetryableNodeRunId(nodeEntries)
  );
  const activeNodeCount = activity.activeNodeCount ?? Math.max(inferredActiveNodeCount, activity.activeNodeRunIds.length);
  const completedNodeCount = activity.completedNodeCount ?? inferredCompletedNodeCount;
  const failedNodeCount = activity.failedNodeCount ?? inferredFailedNodeCount;
  const nodeCount = activity.nodeCount ?? nodes.length;
  const redispatchActiveNodeCount = activity.redispatchActiveNodeCount ?? activity.redispatchActiveNodeRunIds.length;
  const retryableNodeCount = activity.retryableNodeCount ?? Math.max(inferredFailedNodeCount, activity.retryableNodeRunIds.length);
  const recoveryCanResume = activity.recoveryCanResume ?? false;
  const recoveryCanRetry = activity.recoveryCanRetry ?? false;
  const recoveryCanRedispatchActive = activity.recoveryCanRedispatchActive ?? false;
  return {
    action: activity.action,
    activeNodeCount,
    activeNodeRunIds: [...activity.activeNodeRunIds],
    commandName: activity.commandName,
    completedNodeCount,
    eventCount: activity.events.length,
    failedNodeCount,
    id: activity.runId || activity.workflowId || activity.events[activity.events.length - 1]?.id || "workflow",
    latestAttempt: activity.latestAttempt,
    latestAgentType: activity.latestAgentType,
    latestNodeKey: activity.latestNodeKey,
    latestNodeRunId: activity.latestNodeRunId,
    latestPhase: activity.latestPhase,
    needsAttention: workflowActivityNeedsAttention({
      action: activity.action,
      failedNodeCount,
      recoveryCanRedispatchActive,
      recoveryCanResume,
      recoveryCanRetry,
      recoveryNextAction: activity.recoveryNextAction,
      recoveryState: activity.recoveryState,
      redispatchActiveNodeCount,
      retryableNodeCount,
      status: activity.status,
    }),
    nodeCount,
    redispatchActiveNodeCount,
    redispatchActiveNodeRunIds: [...activity.redispatchActiveNodeRunIds],
    recoveryCanCancel: activity.recoveryCanCancel ?? false,
    recoveryCanPause: activity.recoveryCanPause ?? false,
    recoveryCanRedispatchActive,
    recoveryCanResume,
    recoveryCanRetry,
    recoveryNextAction: activity.recoveryNextAction,
    recoveryState: activity.recoveryState,
    retryableNodeCount,
    retryableNodeRunIds: [...activity.retryableNodeRunIds],
    retryableNodeRunId,
    runId: activity.runId,
    status: activity.status,
    updatedAt: activity.updatedAt,
    workflowId: activity.workflowId,
  };
}

export function goalWorkflowRecoveryAction(activity: GoalWorkflowActivity): GoalWorkflowRecoveryAction | null {
  if (!activity.runId) {
    return null;
  }
  if (
    activity.retryableNodeRunId &&
    (
      activity.recoveryCanRetry ||
      activity.retryableNodeCount > 0 ||
      activity.recoveryNextAction === "retry_workflow_node"
    )
  ) {
    return "retry";
  }
  if (
    activity.recoveryCanRedispatchActive ||
    activity.redispatchActiveNodeCount > 0 ||
    activity.recoveryNextAction === "redispatch_active_nodes"
  ) {
    return "redispatch_active";
  }
  if (
    activity.recoveryCanResume ||
    activity.recoveryState === "resumable" ||
    activity.recoveryState === "waiting_for_human" ||
    activity.recoveryNextAction === "resume_workflow"
  ) {
    return "resume";
  }
  return null;
}

export function goalWorkflowRecoveryActionKey(
  action: GoalWorkflowRecoveryAction,
  activity: GoalWorkflowActivity,
): string {
  const targetId = action === "retry" ? activity.retryableNodeRunId : activity.runId;
  return `${action}:${activity.runId || activity.id}:${targetId || "run"}`;
}

function latestWorkflowRetryableNodeRunId(
  nodeEntries: Array<[string, WorkflowActivityNodeState]>,
): string {
  const retryableNode = nodeEntries
    .filter(([, node]) => isFailedNodeStatus(node.status) && node.nodeRunId)
    .sort((left, right) => {
      const time = Date.parse(right[1].updatedAt) - Date.parse(left[1].updatedAt);
      return time !== 0 ? time : left[0].localeCompare(right[0]);
    })[0];
  return retryableNode?.[1].nodeRunId ?? "";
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

interface WorkflowActivityAttentionInput {
  action: string;
  failedNodeCount: number;
  recoveryCanRedispatchActive: boolean;
  recoveryCanResume: boolean;
  recoveryCanRetry: boolean;
  recoveryNextAction: string;
  recoveryState: string;
  redispatchActiveNodeCount: number;
  retryableNodeCount: number;
  status: WorkflowRunStatus | "";
}

function workflowActivityNeedsAttention(input: WorkflowActivityAttentionInput): boolean {
  return input.retryableNodeCount > 0 ||
    input.failedNodeCount > 0 ||
    input.redispatchActiveNodeCount > 0 ||
    input.recoveryCanRetry ||
    input.recoveryCanRedispatchActive ||
    input.recoveryCanResume ||
    input.recoveryState === "retryable_node" ||
    input.recoveryState === "waiting_for_human" ||
    input.recoveryState === "resumable" ||
    input.recoveryNextAction === "retry_workflow_node" ||
    input.status === "failed" ||
    input.status === "paused" ||
    input.action === "script_waiting_for_human" ||
    input.action.includes("failed");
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

function payloadStringList(event: GoalEvent, key: string): string[] | null {
  const value = event.payload?.[key];
  if (!Array.isArray(value)) {
    return null;
  }
  const items = value
    .filter((item): item is string => typeof item === "string")
    .map((item) => item.trim())
    .filter(Boolean);
  return items.length > 0 ? items : null;
}

function nextPayloadStringList(
  event: GoalEvent,
  key: string,
  current: string[],
  count: number | null,
): string[] {
  const next = payloadStringList(event, key);
  if (next) {
    return next;
  }
  return count === 0 ? [] : current;
}

function payloadNumber(event: GoalEvent, key: string): number | null {
  const value = event.payload?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function payloadBoolean(event: GoalEvent, key: string): boolean | null {
  const value = event.payload?.[key];
  return typeof value === "boolean" ? value : null;
}

function eventTimestamp(event: GoalEvent): number {
  const timestamp = Date.parse(event.created_at);
  return Number.isFinite(timestamp) ? timestamp : 0;
}
