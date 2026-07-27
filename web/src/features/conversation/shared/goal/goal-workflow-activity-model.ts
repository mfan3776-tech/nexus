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
  runRevision: number;
  lastEventSequence: number;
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
  recoverySuggestedActions: GoalWorkflowRecoverySuggestion[];
  recoverySuggestion: GoalWorkflowRecoverySuggestion | null;
  eventCount: number;
  needsAttention: boolean;
  updatedAt: string;
  workflowClaudeRunId: string;
  workflowFilePath: string;
  workflowScriptPath: string;
  workflowSource: string;
  workflowSubagentCount: number;
  workflowTracePath: string;
  workflowTranscriptCount: number;
}

export type GoalWorkflowRecoveryAction = "cancel" | "pause" | "redispatch_active" | "resume" | "retry";

export interface GoalWorkflowRecoverySuggestion {
  recoveryAction: GoalWorkflowRecoveryAction | null;
  sourceAction: string;
  tool: string;
  priority: number;
  kind: string;
  reason: string;
  args: Record<string, unknown>;
  nodeRunId: string;
  nodeKey: string;
  status: string;
  checkpointKey: string;
  checkpoint: string;
  phase: string;
  responseSchema: unknown;
  responseFields: GoalWorkflowRecoveryResponseField[];
  agentType: string;
  activeNodeRunIds: string[];
  nodeRunIds: string[];
  nodeContexts: GoalWorkflowRecoveryNodeContext[];
}

export interface GoalWorkflowRecoveryResponseField {
  key: string;
  type: string;
  required: boolean;
  title: string;
  description: string;
  enum: string[];
}

export interface GoalWorkflowRecoveryNodeContext {
  nodeRunId: string;
  nodeKey: string;
  status: string;
  phase: string;
  agentType: string;
}

export type GoalWorkflowRecoveryRequest =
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
      redispatchActive?: boolean;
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

interface MutableWorkflowActivity {
  action: string;
  commandName: string;
  events: GoalEvent[];
  latestAttempt: number | null;
  latestAgentType: string;
  latestNodeKey: string;
  latestNodeRunId: string;
  latestPhase: string;
  runRevision: number;
  lastEventSequence: number;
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
  recoverySuggestedActions: GoalWorkflowRecoverySuggestion[];
  nodes: Map<string, WorkflowActivityNodeState>;
  workflowClaudeRunId: string;
  workflowFilePath: string;
  workflowScriptPath: string;
  workflowSource: string;
  workflowSubagentCount: number | null;
  workflowTracePath: string;
  workflowTranscriptCount: number | null;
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
  const eventGroups = new Map<string, {
    events: GoalEvent[];
    runId: string;
    workflowId: string;
  }>();
  for (const event of events.filter((item) => item.event_type === "workflow_changed")) {
    const workflowId = payloadString(event, "workflow_id");
    const runId = payloadString(event, "run_id");
    const groupKey = runId || workflowId || event.id;
    const group = eventGroups.get(groupKey) ?? { events: [], runId, workflowId };
    group.events.push(event);
    eventGroups.set(groupKey, group);
  }
  const activities: MutableWorkflowActivity[] = [];
  for (const group of eventGroups.values()) {
    const orderedEvents = [...group.events].sort(compareWorkflowProjectionEvents);
    const firstEvent = orderedEvents[0];
    if (!firstEvent) {
      continue;
    }
    const activity = createActivityGroup(group.workflowId, group.runId, firstEvent);
    for (const event of orderedEvents) {
      if (workflowProjectionEventIsStale(activity, event)) {
        continue;
      }
      applyWorkflowEvent(activity, event);
    }
    activities.push(activity);
  }
  return activities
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
    lastEventSequence: 0,
    runRevision: 0,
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
    recoverySuggestedActions: [],
    recoveryState: "",
    retryableNodeCount: null,
    retryableNodeRunIds: [],
    runId,
    status: "",
    updatedAt: event.created_at,
    workflowClaudeRunId: "",
    workflowFilePath: "",
    workflowId,
    workflowScriptPath: "",
    workflowSource: "",
    workflowSubagentCount: null,
    workflowTracePath: "",
    workflowTranscriptCount: null,
  };
}

function applyWorkflowEvent(activity: MutableWorkflowActivity, event: GoalEvent): void {
  activity.runRevision = Math.max(activity.runRevision, workflowProjectionRunRevision(event));
  activity.lastEventSequence = Math.max(
    activity.lastEventSequence,
    workflowProjectionLastEventSequence(event),
  );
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
  const suggestedActions = payloadRecoverySuggestedActions(event);
  if (suggestedActions) {
    activity.recoverySuggestedActions = suggestedActions;
  } else if (workflowEventClearsRecoverySuggestedActions(event)) {
    activity.recoverySuggestedActions = [];
  }
  applyWorkflowProvenanceEvent(activity, event);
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

function applyWorkflowProvenanceEvent(activity: MutableWorkflowActivity, event: GoalEvent): void {
  const provenance = recordFromValue(event.payload?.workflow_provenance);
  if (!provenance) {
    return;
  }
  activity.workflowSource = recordString(provenance, "definition_source") || activity.workflowSource;
  activity.workflowFilePath = recordString(provenance, "file_path") || activity.workflowFilePath;
  activity.workflowScriptPath = (
    recordString(provenance, "source_script_path") ||
    recordString(provenance, "script_path") ||
    activity.workflowScriptPath
  );
  activity.workflowTracePath = recordString(provenance, "trace_path") || activity.workflowTracePath;
  activity.workflowSubagentCount = recordNumber(provenance, "subagent_count") ?? activity.workflowSubagentCount;
  activity.workflowTranscriptCount = recordNumber(provenance, "transcript_count") ?? activity.workflowTranscriptCount;
  const trace = recordFromValue(recordValue(provenance, "claude_trace"));
  if (!trace) {
    return;
  }
  activity.workflowClaudeRunId = recordString(trace, "run_id") || activity.workflowClaudeRunId;
  activity.workflowSubagentCount = (
    activity.workflowSubagentCount ??
    recordNumber(recordFromValue(recordValue(trace, "subagents")), "agent_count") ??
    recordNumber(trace, "agent_count") ??
    null
  );
  activity.workflowTranscriptCount = (
    activity.workflowTranscriptCount ??
    recordNumber(recordFromValue(recordValue(trace, "subagents")), "transcript_count") ??
    null
  );
}

function finalizeWorkflowActivity(activity: MutableWorkflowActivity): GoalWorkflowActivity {
  const nodeEntries = [...activity.nodes.entries()];
  const nodes = nodeEntries.map(([, node]) => node);
  const inferredFailedNodeCount = nodes.filter((node) => isFailedNodeStatus(node.status)).length;
  const inferredActiveNodeCount = nodes.filter((node) => isActiveNodeStatus(node.status)).length;
  const inferredCompletedNodeCount = nodes.filter((node) => isTerminalNodeStatus(node.status)).length;
  const recoverySuggestedActions = [...activity.recoverySuggestedActions];
  const recoverySuggestion = preferredGoalWorkflowRecoverySuggestion(recoverySuggestedActions);
  const suggestedRetryNodeRunId = retryNodeRunIdFromSuggestions(recoverySuggestedActions);
  const retryableNodeRunId = activity.retryableNodeRunIds[0] ?? (
    activity.retryableNodeCount === 0 ? "" : suggestedRetryNodeRunId || latestWorkflowRetryableNodeRunId(nodeEntries)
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
    lastEventSequence: activity.lastEventSequence,
    latestNodeKey: activity.latestNodeKey,
    latestNodeRunId: activity.latestNodeRunId,
    latestPhase: activity.latestPhase,
    needsAttention: workflowActivityNeedsAttention({
      action: activity.action,
      failedNodeCount,
      hasSuggestedRecoveryAction: Boolean(recoverySuggestion),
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
    recoverySuggestedActions,
    recoverySuggestion,
    recoveryState: activity.recoveryState,
    retryableNodeCount,
    retryableNodeRunIds: [...activity.retryableNodeRunIds],
    retryableNodeRunId,
    runRevision: activity.runRevision,
    runId: activity.runId,
    status: activity.status,
    updatedAt: activity.updatedAt,
    workflowClaudeRunId: activity.workflowClaudeRunId,
    workflowFilePath: activity.workflowFilePath,
    workflowId: activity.workflowId,
    workflowScriptPath: activity.workflowScriptPath,
    workflowSource: activity.workflowSource,
    workflowSubagentCount: activity.workflowSubagentCount ?? 0,
    workflowTracePath: activity.workflowTracePath,
    workflowTranscriptCount: activity.workflowTranscriptCount ?? 0,
  };
}

export function goalWorkflowRecoveryAction(activity: GoalWorkflowActivity): GoalWorkflowRecoveryAction | null {
  if (!activity.runId) {
    return null;
  }
  if (
    activity.recoverySuggestion?.recoveryAction &&
    !workflowRecoverySuggestionRequiresHumanResponse(activity.recoverySuggestion)
  ) {
    return activity.recoverySuggestion.recoveryAction;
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
  if (workflowActivityHasHumanResponseRequirement(activity)) {
    return null;
  }
  if (
    activity.recoveryCanResume ||
    activity.recoveryState === "resumable" ||
    activity.recoveryState === "waiting_for_human" ||
    activity.recoveryNextAction === "resume_workflow" ||
    activity.recoveryNextAction === "retry_failed_script"
  ) {
    return "resume";
  }
  return null;
}

export function goalWorkflowControlActions(activity: GoalWorkflowActivity): GoalWorkflowRecoveryAction[] {
  const actions = activity.recoverySuggestedActions
    .map((item) => item.recoveryAction)
    .filter((action): action is GoalWorkflowRecoveryAction => action === "pause" || action === "cancel");
  return [...new Set(actions)];
}

export function goalWorkflowRecoveryActionKey(
  action: GoalWorkflowRecoveryAction,
  activity: GoalWorkflowActivity,
): string {
  const suggestion = recoverySuggestionForAction(activity, action);
  const targetId = recoverySuggestionTargetId(suggestion, action) || (action === "retry" ? activity.retryableNodeRunId : activity.runId);
  return `${action}:${activity.runId || activity.id}:${targetId || "run"}`;
}

export function goalWorkflowRecoveryRequest(
  action: GoalWorkflowRecoveryAction,
  activity: GoalWorkflowActivity,
): GoalWorkflowRecoveryRequest | null {
  const suggestion = recoverySuggestionForAction(activity, action);
  const args = suggestion?.args ?? {};
  const runId = recordString(args, "run_id") || activity.runId;
  if (!runId) {
    return null;
  }
  if (action === "retry") {
    const nodeRunId = suggestion?.nodeRunId || recordString(args, "node_run_id") || activity.retryableNodeRunId;
    if (!nodeRunId) {
      return null;
    }
    const input = recordValue(args, "input");
    return {
      action,
      ...(recordIsPlain(input) ? { input } : {}),
      nodeRunId,
      reason: recordString(args, "reason") || "Retry requested from Goal workflow rail.",
      runId,
    };
  }
  if (action === "redispatch_active") {
    return {
      action,
      reason: recordString(args, "reason") || "Stale active workflow node recovery requested from Goal workflow rail.",
      redispatchActive: recordBoolean(args, "redispatch_active") ?? true,
      runId,
    };
  }
  if (action === "pause") {
    return {
      action,
      reason: recordString(args, "reason") || "Pause requested from Goal workflow rail.",
      runId,
    };
  }
  if (action === "cancel") {
    return {
      action,
      reason: recordString(args, "reason") || "Cancel requested from Goal workflow rail.",
      runId,
    };
  }
  const response = recordValue(args, "response");
  const retryFailedScript = recordBoolean(args, "retry_failed_script") ?? false;
  if (
    action === "resume" &&
    suggestion &&
    workflowRecoverySuggestionRequiresHumanResponse(suggestion) &&
    response === undefined
  ) {
    return null;
  }
  return {
    action,
    checkpointKey: suggestion?.checkpointKey || recordString(args, "checkpoint_key") || undefined,
    reason: recordString(args, "reason") || "Resume requested from Goal workflow rail.",
    ...(response === undefined ? {} : { response }),
    runId,
    ...(retryFailedScript ? { retryFailedScript } : {}),
  };
}

function recoverySuggestionForAction(
  activity: GoalWorkflowActivity,
  action: GoalWorkflowRecoveryAction,
): GoalWorkflowRecoverySuggestion | null {
  return activity.recoverySuggestedActions.find((item) => item.recoveryAction === action) ?? null;
}

function recoverySuggestionTargetId(
  suggestion: GoalWorkflowRecoverySuggestion | null,
  action: GoalWorkflowRecoveryAction,
): string {
  if (!suggestion) {
    return "";
  }
  if (action === "retry") {
    return suggestion.nodeRunId || recordString(suggestion.args, "node_run_id");
  }
  if (action === "redispatch_active") {
    return suggestion.nodeRunIds[0] || suggestion.activeNodeRunIds[0] || recordString(suggestion.args, "node_run_id");
  }
  return suggestion.checkpointKey || recordString(suggestion.args, "checkpoint_key") || recordString(suggestion.args, "run_id");
}

function workflowActivityHasHumanResponseRequirement(activity: GoalWorkflowActivity): boolean {
  return activity.recoverySuggestedActions.some(workflowRecoverySuggestionRequiresHumanResponse);
}

function workflowRecoverySuggestionRequiresHumanResponse(suggestion: GoalWorkflowRecoverySuggestion): boolean {
  return suggestion.sourceAction === "resume_human_checkpoint" &&
    (suggestion.responseFields.length > 0 || recordIsPlain(suggestion.responseSchema));
}

function preferredGoalWorkflowRecoverySuggestion(
  suggestions: GoalWorkflowRecoverySuggestion[],
): GoalWorkflowRecoverySuggestion | null {
  return suggestions
    .filter((item) => isPrimaryWorkflowRecoveryAction(item.recoveryAction))
    .sort((left, right) => {
      const priority = left.priority - right.priority;
      if (priority !== 0) {
        return priority;
      }
      return left.sourceAction.localeCompare(right.sourceAction);
    })[0] ?? null;
}

function isPrimaryWorkflowRecoveryAction(
  action: GoalWorkflowRecoveryAction | null,
): action is GoalWorkflowRecoveryAction {
  return action === "retry" || action === "redispatch_active" || action === "resume";
}

function retryNodeRunIdFromSuggestions(suggestions: GoalWorkflowRecoverySuggestion[]): string {
  const suggestion = suggestions.find((item) => item.recoveryAction === "retry");
  return suggestion?.nodeRunId || recordString(suggestion?.args, "node_run_id");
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
  hasSuggestedRecoveryAction: boolean;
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
    input.hasSuggestedRecoveryAction ||
    input.recoveryCanRetry ||
    input.recoveryCanRedispatchActive ||
    input.recoveryCanResume ||
    input.recoveryState === "retryable_node" ||
    input.recoveryState === "waiting_for_human" ||
    input.recoveryState === "resumable" ||
    input.recoveryState === "failed_script" ||
    input.recoveryNextAction === "retry_workflow_node" ||
    input.recoveryNextAction === "retry_failed_script" ||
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

function payloadRecoverySuggestedActions(event: GoalEvent): GoalWorkflowRecoverySuggestion[] | null {
  const payload = event.payload;
  if (!payload || !Object.prototype.hasOwnProperty.call(payload, "recovery_suggested_actions")) {
    return null;
  }
  const value = payload["recovery_suggested_actions"];
  if (!Array.isArray(value)) {
    return [];
  }
  return value
    .map((item) => recoverySuggestionFromPayload(recordFromValue(item)))
    .filter((item): item is GoalWorkflowRecoverySuggestion => Boolean(item))
    .sort((left, right) => {
      const priority = left.priority - right.priority;
      if (priority !== 0) {
        return priority;
      }
      return left.sourceAction.localeCompare(right.sourceAction);
    });
}

function recoverySuggestionFromPayload(
  item: Record<string, unknown> | null,
): GoalWorkflowRecoverySuggestion | null {
  if (!item) {
    return null;
  }
  const sourceAction = recordString(item, "action");
  const tool = recordString(item, "tool");
  if (!sourceAction && !tool) {
    return null;
  }
  return {
    activeNodeRunIds: recordStringList(item, "active_node_run_ids"),
    agentType: recordString(item, "agent_type"),
    args: recordFromValue(recordValue(item, "args")) ?? {},
    checkpoint: recordString(item, "checkpoint"),
    checkpointKey: recordString(item, "checkpoint_key"),
    kind: recordString(item, "kind"),
    nodeContexts: recordNodeContexts(item, "node_contexts"),
    nodeKey: recordString(item, "node_key"),
    nodeRunId: recordString(item, "node_run_id"),
    nodeRunIds: recordStringList(item, "node_run_ids"),
    phase: recordString(item, "phase"),
    priority: recordNumber(item, "priority") ?? 0,
    reason: recordString(item, "reason"),
    recoveryAction: recoveryActionFromSuggestion(sourceAction, tool),
    responseFields: recordResponseFields(item, "response_fields"),
    responseSchema: recordValue(item, "response_schema"),
    sourceAction,
    status: recordString(item, "status"),
    tool,
  };
}

function recoveryActionFromSuggestion(sourceAction: string, tool: string): GoalWorkflowRecoveryAction | null {
  switch (sourceAction || tool) {
    case "retry_workflow_node":
      return "retry";
    case "redispatch_active_nodes":
      return "redispatch_active";
    case "retry_failed_script":
    case "resume_human_checkpoint":
    case "resume_workflow":
      return "resume";
    case "pause_workflow":
      return "pause";
    case "cancel_workflow":
      return "cancel";
    default:
      return tool === "retry_workflow_node" ? "retry" : null;
  }
}

function workflowEventClearsRecoverySuggestedActions(event: GoalEvent): boolean {
  const payload = event.payload;
  if (!payload || !workflowPayloadHasRecoverySnapshot(payload)) {
    return false;
  }
  if (payloadBoolean(event, "recovery_can_retry") ||
    payloadBoolean(event, "recovery_can_resume") ||
    payloadBoolean(event, "recovery_can_redispatch_active") ||
    (payloadNumber(event, "retryable_node_count") ?? 0) > 0 ||
    (payloadNumber(event, "redispatch_active_node_count") ?? 0) > 0) {
    return false;
  }
  const state = payloadString(event, "recovery_state");
  const nextAction = payloadString(event, "recovery_next_action");
  return state !== "retryable_node" &&
    state !== "waiting_for_human" &&
    state !== "resumable" &&
    state !== "failed_script" &&
    nextAction !== "retry_workflow_node" &&
    nextAction !== "resume_workflow" &&
    nextAction !== "retry_failed_script" &&
    nextAction !== "redispatch_active_nodes";
}

function workflowPayloadHasRecoverySnapshot(payload: Record<string, unknown>): boolean {
  return [
    "recovery_state",
    "recovery_next_action",
    "recovery_can_retry",
    "recovery_can_resume",
    "recovery_can_redispatch_active",
    "retryable_node_count",
    "redispatch_active_node_count",
  ].some((key) => Object.prototype.hasOwnProperty.call(payload, key));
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

function compareWorkflowProjectionEvents(left: GoalEvent, right: GoalEvent): number {
  const leftRevision = workflowProjectionRunRevision(left);
  const rightRevision = workflowProjectionRunRevision(right);
  if (leftRevision !== rightRevision) {
    if (leftRevision === 0) {
      return -1;
    }
    if (rightRevision === 0) {
      return 1;
    }
    return leftRevision - rightRevision;
  }
  const leftSequence = workflowProjectionLastEventSequence(left);
  const rightSequence = workflowProjectionLastEventSequence(right);
  if (leftSequence !== rightSequence) {
    if (leftSequence === 0) {
      return -1;
    }
    if (rightSequence === 0) {
      return 1;
    }
    return leftSequence - rightSequence;
  }
  const timestampOrder = eventTimestamp(left) - eventTimestamp(right);
  if (timestampOrder !== 0) {
    return timestampOrder;
  }
  return left.id.localeCompare(right.id);
}

function workflowProjectionEventIsStale(
  activity: MutableWorkflowActivity,
  event: GoalEvent,
): boolean {
  const revision = workflowProjectionRunRevision(event);
  if (revision === 0) {
    return activity.runRevision > 0;
  }
  if (revision < activity.runRevision) {
    return true;
  }
  if (revision > activity.runRevision || activity.events.length === 0) {
    return false;
  }
  const lastEventSequence = workflowProjectionLastEventSequence(event);
  return lastEventSequence === 0 || lastEventSequence <= activity.lastEventSequence;
}

function workflowProjectionRunRevision(event: GoalEvent): number {
  return workflowProjectionPositiveInteger(event, "run_revision");
}

function workflowProjectionLastEventSequence(event: GoalEvent): number {
  return workflowProjectionPositiveInteger(event, "last_event_sequence");
}

function workflowProjectionPositiveInteger(event: GoalEvent, key: string): number {
  const value = payloadNumber(event, key);
  return value !== null && Number.isInteger(value) && value > 0 ? value : 0;
}

function payloadNumber(event: GoalEvent, key: string): number | null {
  const value = event.payload?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function payloadBoolean(event: GoalEvent, key: string): boolean | null {
  const value = event.payload?.[key];
  return typeof value === "boolean" ? value : null;
}

function recordString(input: Record<string, unknown> | null | undefined, key: string): string {
  const value = input?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function recordNumber(input: Record<string, unknown> | null | undefined, key: string): number | null {
  const value = input?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function recordBoolean(input: Record<string, unknown> | null | undefined, key: string): boolean | null {
  const value = input?.[key];
  return typeof value === "boolean" ? value : null;
}

function recordStringList(input: Record<string, unknown> | null | undefined, key: string): string[] {
  const value = input?.[key];
  if (!Array.isArray(value)) {
    return [];
  }
  return value
    .filter((item): item is string => typeof item === "string")
    .map((item) => item.trim())
    .filter(Boolean);
}

function recordNodeContexts(
  input: Record<string, unknown> | null | undefined,
  key: string,
): GoalWorkflowRecoveryNodeContext[] {
  const value = input?.[key];
  if (!Array.isArray(value)) {
    return [];
  }
  return value
    .map((item) => recordFromValue(item))
    .filter((item): item is Record<string, unknown> => Boolean(item))
    .map((item) => ({
      agentType: recordString(item, "agent_type"),
      nodeKey: recordString(item, "node_key"),
      nodeRunId: recordString(item, "node_run_id"),
      phase: recordString(item, "phase"),
      status: recordString(item, "status"),
    }))
    .filter((item) => item.nodeRunId || item.nodeKey || item.status || item.phase || item.agentType);
}

function recordResponseFields(
  input: Record<string, unknown> | null | undefined,
  key: string,
): GoalWorkflowRecoveryResponseField[] {
  const value = input?.[key];
  if (!Array.isArray(value)) {
    return [];
  }
  return value
    .map((item) => recordFromValue(item))
    .filter((item): item is Record<string, unknown> => Boolean(item))
    .map((item) => ({
      description: recordString(item, "description"),
      enum: recordStringList(item, "enum"),
      key: recordString(item, "key"),
      required: recordBoolean(item, "required") ?? false,
      title: recordString(item, "title"),
      type: recordString(item, "type"),
    }))
    .filter((item) => item.key || item.type || item.title || item.description || item.enum.length > 0);
}

function recordValue(input: Record<string, unknown> | null | undefined, key: string): unknown {
  return input?.[key];
}

function recordFromValue(value: unknown): Record<string, unknown> | null {
  return recordIsPlain(value) ? value : null;
}

function recordIsPlain(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function eventTimestamp(event: GoalEvent): number {
  const timestamp = Date.parse(event.created_at);
  return Number.isFinite(timestamp) ? timestamp : 0;
}
