/**
 * INPUT: Latest Workflow-related Goal events and compact layout state.
 * OUTPUT: A concise horizontal activity rail below the Goal status strip.
 * POS: Pure Goal view for Workflow progress visibility.
 */

import { formatRelativeTime } from "@/lib/format/relative-time";
import type { GoalEvent } from "@/types/conversation/goal";

import {
  GOAL_PANEL_COMPACT_CLASS_NAME,
  GOAL_PANEL_STRIP_CLASS_NAME,
} from "./goal-model";

export function GoalWorkflowEventRail({
  compact,
  events,
}: {
  compact: boolean;
  events: GoalEvent[];
}) {
  if (events.length === 0) {
    return null;
  }
  return (
    <div className={`${GOAL_PANEL_STRIP_CLASS_NAME} ${compact ? GOAL_PANEL_COMPACT_CLASS_NAME : ""}`}>
      <div className="border-b border-(--surface-canvas-border) pb-1">
        <div className="flex min-w-0 gap-1.5 overflow-x-auto pb-1">
          {events.map((event) => {
            const runId = payloadString(event, "run_id");
            const nodeKey = payloadString(event, "node_key");
            const timestamp = Date.parse(event.created_at);
            return (
              <div
                className="flex min-w-[158px] max-w-[220px] shrink-0 flex-col rounded-[7px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,var(--primary)_4%,transparent)] px-2 py-1"
                key={event.id}
                title={nodeKey ? `Workflow node ${nodeKey}` : runId ? `Workflow run ${runId}` : "Workflow"}
              >
                <div className="truncate text-[10.5px] font-semibold text-(--text-strong)">
                  {eventLabel(event)}
                </div>
                <div className="mt-0.5 flex min-w-0 items-center justify-between gap-2 text-[10px] text-(--text-soft)">
                  <span className="truncate">{eventContext(event)}</span>
                  <span className="shrink-0">
                    {Number.isFinite(timestamp) ? formatRelativeTime(timestamp) : ""}
                  </span>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

const EVENT_LABELS: Readonly<Record<string, string>> = {
  node_dispatch_started: "节点已派发",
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
  script_yielded: "Workflow 等待节点",
};

function eventLabel(event: GoalEvent): string {
  return EVENT_LABELS[payloadString(event, "action")] ?? "Workflow 更新";
}

function eventContext(event: GoalEvent): string {
  const nodeKey = payloadString(event, "node_key");
  const attempt = payloadNumber(event, "attempt");
  if (nodeKey) {
    return attempt && attempt > 1 ? `${nodeKey} #${attempt}` : nodeKey;
  }
  const latestPhase = payloadString(event, "latest_phase");
  if (latestPhase) {
    return `phase ${latestPhase}`;
  }
  const commandName = payloadString(event, "command_name");
  if (commandName) {
    return `/${commandName}`;
  }
  const runId = payloadString(event, "run_id");
  return runId ? `run ${runId.slice(0, 8)}` : "workflow";
}

function payloadString(event: GoalEvent, key: string): string {
  const value = event.payload?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function payloadNumber(event: GoalEvent, key: string): number | null {
  const value = event.payload?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}
