/**
 * INPUT: Latest Workflow-related Goal events and compact layout state.
 * OUTPUT: A concise horizontal activity rail below the Goal status strip.
 * POS: Pure Goal view for Workflow progress visibility.
 */

import {
  Bot,
  FileText,
  LoaderCircle,
  Pause,
  Play,
  RefreshCw,
  RotateCcw,
  X,
} from "lucide-react";

import { formatRelativeTime } from "@/lib/format/relative-time";

import {
  GOAL_PANEL_COMPACT_CLASS_NAME,
  GOAL_PANEL_STRIP_CLASS_NAME,
} from "./goal-model";
import {
  goalWorkflowControlActions,
  goalWorkflowRecoveryAction,
  goalWorkflowRecoveryActionKey,
  type GoalWorkflowActivity,
  type GoalWorkflowRecoveryAction,
} from "./goal-workflow-activity-model";

export function GoalWorkflowEventRail({
  compact,
  disabled = false,
  events,
  pendingRecoveryId = null,
  onRecoveryAction,
}: {
  compact: boolean;
  disabled?: boolean;
  events: GoalWorkflowActivity[];
  pendingRecoveryId?: string | null;
  onRecoveryAction?: (action: GoalWorkflowRecoveryAction, activity: GoalWorkflowActivity) => void;
}) {
  if (events.length === 0) {
    return null;
  }
  return (
    <div className={`${GOAL_PANEL_STRIP_CLASS_NAME} ${compact ? GOAL_PANEL_COMPACT_CLASS_NAME : ""}`}>
      <div className="border-b border-(--surface-canvas-border) pb-1">
        <div className="flex min-w-0 gap-1.5 overflow-x-auto pb-1">
          {events.map((activity) => {
            const timestamp = Date.parse(activity.updatedAt);
            const recoveryAction = goalWorkflowRecoveryAction(activity);
            const actionButtons = [
              ...(recoveryAction ? [recoveryAction] : []),
              ...goalWorkflowControlActions(activity).filter((action) => action !== recoveryAction),
            ];
            const provenanceLabel = activityProvenanceLabel(activity);
            return (
              <div
                className={`flex min-w-[178px] max-w-[248px] shrink-0 flex-col rounded-[7px] border px-2 py-1 ${activityToneClass(activity)}`}
                key={activity.id}
                title={activityTitle(activity)}
              >
                <div className="flex min-w-0 items-center justify-between gap-2">
                  <span className="truncate text-[10.5px] font-semibold text-(--text-strong)">
                    {activityLabel(activity)}
                  </span>
                  {activity.nodeCount > 0 ? (
                    <span className="shrink-0 text-[10px] font-semibold text-(--text-soft)">
                      {activity.completedNodeCount}/{activity.nodeCount}
                    </span>
                  ) : null}
                </div>
                <div className="mt-0.5 flex min-w-0 items-center justify-between gap-2 text-[10px] text-(--text-soft)">
                  <span className="truncate">{activityContext(activity)}</span>
                  <span className="shrink-0">
                    {Number.isFinite(timestamp) ? formatRelativeTime(timestamp) : ""}
                  </span>
                </div>
                {provenanceLabel ? (
                  <div className="mt-0.5 flex min-w-0 items-center gap-1 text-[10px] text-(--text-soft)">
                    {activity.workflowSubagentCount > 0 ? (
                      <Bot className="h-2.5 w-2.5 shrink-0 text-(--icon-muted)" />
                    ) : (
                      <FileText className="h-2.5 w-2.5 shrink-0 text-(--icon-muted)" />
                    )}
                    <span className="truncate">{provenanceLabel}</span>
                  </div>
                ) : null}
                {actionButtons.length > 0 ? (
                  <div className="mt-1 flex min-w-0 flex-wrap items-center justify-end gap-1">
                    {actionButtons.map((action) => (
                      <GoalWorkflowActionButton
                        action={action}
                        activity={activity}
                        disabled={disabled}
                        key={action}
                        onRecoveryAction={onRecoveryAction}
                        pendingRecoveryId={pendingRecoveryId}
                      />
                    ))}
                  </div>
                ) : null}
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

function GoalWorkflowActionButton({
  action,
  activity,
  disabled,
  pendingRecoveryId,
  onRecoveryAction,
}: {
  action: GoalWorkflowRecoveryAction;
  activity: GoalWorkflowActivity;
  disabled: boolean;
  pendingRecoveryId: string | null | undefined;
  onRecoveryAction?: (action: GoalWorkflowRecoveryAction, activity: GoalWorkflowActivity) => void;
}) {
  const config = RECOVERY_ACTIONS[action];
  const recoveryActionId = goalWorkflowRecoveryActionKey(action, activity);
  const isPending = pendingRecoveryId === recoveryActionId;
  const ActionIcon = config.Icon;
  const label = recoveryButtonLabel(config.label, activity, action);
  return (
    <button
      className={`inline-flex h-6 max-w-full items-center gap-1 rounded-[6px] border px-2 text-[10px] font-semibold transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60 ${action === "cancel" ? "border-[color:color-mix(in_srgb,#b85f5f_48%,var(--divider-subtle-color)_52%)] text-[color:color-mix(in_srgb,#9d4747_88%,var(--text-strong)_12%)]" : "border-(--divider-subtle-color) text-(--text-strong)"}`}
      disabled={disabled || isPending}
      onClick={(event) => {
        event.stopPropagation();
        onRecoveryAction?.(config.action, activity);
      }}
      title={recoveryButtonTitle(config.title, activity, action)}
      type="button"
    >
      {isPending ? (
        <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
      ) : (
        <ActionIcon className="h-3 w-3 shrink-0" />
      )}
      <span className="truncate">{label}</span>
    </button>
  );
}

const RECOVERY_ACTIONS: Record<GoalWorkflowRecoveryAction, {
  Icon: typeof RotateCcw;
  action: GoalWorkflowRecoveryAction;
  label: string;
  title: string;
}> = {
  cancel: {
    Icon: X,
    action: "cancel",
    label: "取消",
    title: "取消当前 Workflow run",
  },
  pause: {
    Icon: Pause,
    action: "pause",
    label: "暂停",
    title: "暂停当前 Workflow run",
  },
  redispatch_active: {
    Icon: RefreshCw,
    action: "redispatch_active",
    label: "恢复节点",
    title: "重新派发断线的 active Workflow 节点",
  },
  resume: {
    Icon: Play,
    action: "resume",
    label: "继续",
    title: "继续当前 Workflow run",
  },
  retry: {
    Icon: RotateCcw,
    action: "retry",
    label: "重试节点",
    title: "重试最近失败的 Workflow 节点",
  },
};

const EVENT_LABELS: Readonly<Record<string, string>> = {
  node_dispatch_started: "节点已派发",
  node_room_dispatch_started: "Room 节点已派发",
  node_retry_dispatch_failed: "节点重试失败",
  node_retry_dispatched: "节点重试已派发",
  node_retry_queued: "节点重试已排队",
  node_task_failed: "节点失败",
  node_task_running: "节点运行中",
  node_task_succeeded: "节点完成",
  room_dispatch_failed: "Workflow 失败",
  run_cancelled: "Workflow 已取消",
  run_created: "Workflow 已启动",
  run_paused: "Workflow 已暂停",
  run_resumed: "Workflow 已恢复",
  script_completed: "Workflow 已完成",
  script_failed: "Workflow 失败",
  script_retry_started: "Workflow 重试脚本",
  script_yielded: "Workflow 等待节点",
};

function activityLabel(activity: GoalWorkflowActivity): string {
  if (activity.needsAttention) {
    if (
      activity.recoverySuggestion?.recoveryAction === "retry" ||
      activity.recoveryCanRetry ||
      activity.retryableNodeCount > 0 ||
      activity.failedNodeCount > 0
    ) {
      return "Workflow 需要重试";
    }
    if (
      activity.recoverySuggestion?.recoveryAction === "redispatch_active" ||
      activity.recoveryCanRedispatchActive ||
      activity.redispatchActiveNodeCount > 0
    ) {
      return "Workflow 可恢复";
    }
    if (activity.recoveryState === "waiting_for_human") {
      return "Workflow 等待确认";
    }
    if (
      activity.recoverySuggestion?.recoveryAction === "resume" ||
      activity.recoveryCanResume ||
      activity.recoveryState === "resumable"
    ) {
      return "Workflow 可继续";
    }
    return "Workflow 需要处理";
  }
  return EVENT_LABELS[activity.action] ?? "Workflow 更新";
}

function activityContext(activity: GoalWorkflowActivity): string {
  const suggestion = activity.recoverySuggestion;
  const recoveryLabel = recoveryActionLabel(suggestion?.sourceAction || activity.recoveryNextAction);
  const phase = suggestion?.phase || activity.latestPhase;
  const agentType = suggestion?.agentType || activity.latestAgentType;
  const routeLabel = agentType ? `agent ${agentType}` : "";
  if (phase && routeLabel && recoveryLabel) {
    return `${phase} · ${routeLabel} · ${recoveryLabel}`;
  }
  if (phase && routeLabel) {
    return `${phase} · ${routeLabel}`;
  }
  if (phase && recoveryLabel) {
    return `${phase} · ${recoveryLabel}`;
  }
  if (routeLabel && recoveryLabel) {
    return `${routeLabel} · ${recoveryLabel}`;
  }
  if (routeLabel) {
    return routeLabel;
  }
  if (recoveryLabel) {
    return recoveryLabel;
  }
  if (phase) {
    return `phase ${phase}`;
  }
  if (activity.latestNodeKey) {
    return activity.latestAttempt && activity.latestAttempt > 1
      ? `${activity.latestNodeKey} #${activity.latestAttempt}`
      : activity.latestNodeKey;
  }
  if (activity.commandName) {
    return `/${activity.commandName}`;
  }
  return activity.runId ? `run ${activity.runId.slice(0, 8)}` : "workflow";
}

function activityProvenanceLabel(activity: GoalWorkflowActivity): string {
  const parts = [];
  if (activity.workflowSource) {
    parts.push(activity.workflowSource === "file" ? "文件 Workflow" : activity.workflowSource);
  }
  if (activity.workflowClaudeRunId) {
    parts.push(`Claude ${activity.workflowClaudeRunId.slice(0, 8)}`);
  }
  if (activity.workflowSubagentCount > 0) {
    parts.push(`${activity.workflowSubagentCount} 子智能体`);
  } else if (activity.workflowTranscriptCount > 0) {
    parts.push(`${activity.workflowTranscriptCount} 执行记录`);
  }
  return parts.join(" · ");
}

function activityToneClass(activity: GoalWorkflowActivity): string {
  if (activity.needsAttention) {
    return "border-[color:color-mix(in_srgb,#d97757_42%,var(--divider-subtle-color)_58%)] bg-[color:color-mix(in_srgb,#d97757_9%,transparent)]";
  }
  if (activity.status === "succeeded" || activity.action === "script_completed") {
    return "border-[color:color-mix(in_srgb,#788c5d_34%,var(--divider-subtle-color)_66%)] bg-[color:color-mix(in_srgb,#788c5d_8%,transparent)]";
  }
  if (activity.status === "paused" || activity.action === "run_paused") {
    return "border-[color:color-mix(in_srgb,#b4935f_34%,var(--divider-subtle-color)_66%)] bg-[color:color-mix(in_srgb,#b4935f_8%,transparent)]";
  }
  return "border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,var(--primary)_4%,transparent)]";
}

function activityTitle(activity: GoalWorkflowActivity): string {
  const suggestion = activity.recoverySuggestion;
  const parts = [
    activity.runId ? `Workflow run ${activity.runId}` : "",
    (suggestion?.phase || activity.latestPhase) ? `phase ${suggestion?.phase || activity.latestPhase}` : "",
    (suggestion?.agentType || activity.latestAgentType) ? `agent ${suggestion?.agentType || activity.latestAgentType}` : "",
    activity.latestNodeKey ? `node ${activity.latestNodeKey}` : "",
    activity.recoveryState ? `recovery ${activity.recoveryState}` : "",
    activity.recoveryNextAction ? `next ${activity.recoveryNextAction}` : "",
    suggestion?.sourceAction ? `suggested ${suggestion.sourceAction}` : "",
    suggestion?.reason ? suggestion.reason : "",
    activity.workflowSource ? `source ${activity.workflowSource}` : "",
    activity.workflowScriptPath ? `script ${activity.workflowScriptPath}` : "",
    activity.workflowTracePath ? `trace ${activity.workflowTracePath}` : "",
    activity.workflowClaudeRunId ? `Claude run ${activity.workflowClaudeRunId}` : "",
    activity.workflowSubagentCount > 0 ? `subagents ${activity.workflowSubagentCount}` : "",
    activity.workflowTranscriptCount > 0 ? `transcripts ${activity.workflowTranscriptCount}` : "",
    activity.redispatchActiveNodeCount > 0 ? `recoverable active nodes ${activity.redispatchActiveNodeCount}` : "",
  ].filter(Boolean);
  return parts.length > 0 ? parts.join(" · ") : "Workflow";
}

function recoveryButtonTitle(baseTitle: string, activity: GoalWorkflowActivity, action: GoalWorkflowRecoveryAction): string {
  const suggestion = activity.recoverySuggestedActions.find((item) => item.recoveryAction === action);
  if (action === "resume" && suggestion?.sourceAction === "retry_failed_script") {
    return suggestion.reason
      ? `重试失败的 Workflow 脚本 · ${suggestion.reason}`
      : "重试失败的 Workflow 脚本";
  }
  return suggestion?.reason
    ? `${baseTitle} · ${suggestion.reason}`
    : baseTitle;
}

function recoveryButtonLabel(baseLabel: string, activity: GoalWorkflowActivity, action: GoalWorkflowRecoveryAction): string {
  const suggestion = activity.recoverySuggestedActions.find((item) => item.recoveryAction === action);
  if (action === "resume" && suggestion?.sourceAction === "retry_failed_script") {
    return "重试脚本";
  }
  return baseLabel;
}

function recoveryActionLabel(action: string): string {
  switch (action) {
    case "retry_workflow_node":
      return "重试节点";
    case "retry_failed_script":
      return "重试脚本";
    case "resume_workflow":
      return "继续 workflow";
    case "resume_human_checkpoint":
      return "继续确认点";
    case "redispatch_active_nodes":
      return "恢复节点";
    case "wait_for_active_nodes":
      return "等待节点";
    case "pause_workflow":
      return "可暂停";
    case "cancel_workflow":
      return "可取消";
    case "none":
      return "";
    default:
      return action;
  }
}
