"use client";

import {
  FormEvent,
  ReactNode,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";

import {
  clearGoalApi,
  getCurrentGoalApi,
  listGoalEventsApi,
  pauseGoalApi,
  resumeGoalApi,
  updateGoalApi,
} from "@/lib/api/goal-api";
import { ApiRequestError } from "@/lib/api/http";
import { formatRelativeTime } from "@/lib/utils";
import { ConfirmDialog } from "@/shared/ui/dialog/confirm-dialog";
import type { Goal, GoalEvent, GoalStatus } from "@/types/conversation/goal";
import type { GoalContinuationHold } from "./goal-continuation-hold";
import { GoalDraftForm } from "./goal-panel-draft-form";
import { GoalStatusStrip } from "./goal-panel-status-strip";
import {
  GOAL_PANEL_COMPACT_CLASS_NAME,
  GOAL_PANEL_STRIP_CLASS_NAME,
} from "./goal-panel-styles";

type GoalDraftSavePhase = "idle" | "updating";

interface GoalPanelProps {
  sessionKey: string | null;
  compact?: boolean;
  disabled?: boolean;
  activityKey?: string | number | null;
  continuationHold?: GoalContinuationHold | null;
  isGenerating?: boolean;
  scopeLabel?: string;
  statusExtra?: ReactNode;
  onGoalChange?: (goal: Goal | null) => void;
}

function isGoalUnavailable(error: unknown) {
  return error instanceof ApiRequestError && error.status === 403;
}

function isGoalMissing(error: unknown) {
  return error instanceof ApiRequestError && error.status === 404;
}

function normalizeBudget(value: string): number | null {
  const parsed = Number.parseInt(value.trim(), 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null;
}

function nextBudgetInput(goal: Goal | null, value: string): number | null | undefined {
  if (value.trim() !== "") {
    return normalizeBudget(value);
  }
  return goal?.token_budget ? null : undefined;
}

function shouldPromptResumeGoal(status: GoalStatus): boolean {
  return status === "blocked" || status === "usage_limited";
}

function canResumeStatus(status: GoalStatus): boolean {
  return status === "paused" || status === "blocked" || status === "usage_limited";
}

function canResumeGoal(goal: Goal): boolean {
  return (
    canResumeStatus(goal.status) ||
    (goal.status === "active" && (goal.empty_progress_count ?? 0) > 0)
  );
}

function draftSaveLoadingLabel(phase: GoalDraftSavePhase): string | null {
  switch (phase) {
    case "updating":
      return "正在更新目标";
    default:
      return null;
  }
}

function resumePromptKey(goal: Goal): string {
  return `${goal.id}:${goal.status}:${goal.updated_at}`;
}

function workflowGoalEvents(events: GoalEvent[]): GoalEvent[] {
  return [...events]
    .filter((event) => event.event_type === "workflow_changed")
    .sort((left, right) => goalEventTimestamp(right) - goalEventTimestamp(left))
    .slice(0, 3);
}

function goalEventTimestamp(event: GoalEvent): number {
  const timestamp = Date.parse(event.created_at);
  return Number.isFinite(timestamp) ? timestamp : 0;
}

function goalEventPayloadString(event: GoalEvent, key: string): string {
  const value = event.payload?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function goalEventPayloadNumber(event: GoalEvent, key: string): number | null {
  const value = event.payload?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function shortGoalEventID(value: string): string {
  return value.length > 8 ? value.slice(0, 8) : value;
}

function workflowGoalEventLabel(event: GoalEvent): string {
  switch (goalEventPayloadString(event, "action")) {
    case "run_created":
      return "Workflow 已启动";
    case "script_yielded":
      return "Workflow 等待节点";
    case "script_completed":
      return "Workflow 已完成";
    case "script_failed":
    case "room_dispatch_failed":
      return "Workflow 失败";
    case "run_resumed":
      return "Workflow 已恢复";
    case "run_paused":
      return "Workflow 已暂停";
    case "run_cancelled":
      return "Workflow 已取消";
    case "node_dispatch_started":
      return "节点已派发";
    case "node_retry_queued":
      return "节点重试已排队";
    case "node_retry_dispatched":
      return "节点重试已派发";
    case "node_retry_dispatch_failed":
      return "节点重试失败";
    case "node_task_succeeded":
      return "节点完成";
    case "node_task_failed":
      return "节点失败";
    case "node_task_running":
      return "节点运行中";
    default:
      return "Workflow 更新";
  }
}

function workflowGoalEventContext(event: GoalEvent): string {
  const nodeKey = goalEventPayloadString(event, "node_key");
  const attempt = goalEventPayloadNumber(event, "attempt");
  if (nodeKey) {
    return attempt && attempt > 1 ? `${nodeKey} #${attempt}` : nodeKey;
  }
  const latestPhase = goalEventPayloadString(event, "latest_phase");
  if (latestPhase) {
    return `phase ${latestPhase}`;
  }
  const commandName = goalEventPayloadString(event, "command_name");
  if (commandName) {
    return `/${commandName}`;
  }
  const runID = goalEventPayloadString(event, "run_id");
  return runID ? `run ${shortGoalEventID(runID)}` : "workflow";
}

function WorkflowGoalEventRail({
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
            const runID = goalEventPayloadString(event, "run_id");
            const nodeKey = goalEventPayloadString(event, "node_key");
            const timestamp = Date.parse(event.created_at);
            return (
              <div
                className="flex min-w-[158px] max-w-[220px] shrink-0 flex-col rounded-[7px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,var(--primary)_4%,transparent)] px-2 py-1"
                key={event.id}
                title={nodeKey ? `Workflow node ${nodeKey}` : runID ? `Workflow run ${runID}` : "Workflow"}
              >
                <div className="truncate text-[10.5px] font-semibold text-(--text-strong)">
                  {workflowGoalEventLabel(event)}
                </div>
                <div className="mt-0.5 flex min-w-0 items-center justify-between gap-2 text-[10px] text-(--text-soft)">
                  <span className="truncate">{workflowGoalEventContext(event)}</span>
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

export function GoalPanel({
  sessionKey: sessionKey,
  compact = false,
  continuationHold: continuationHold = null,
  disabled = false,
  activityKey: activityKey = null,
  isGenerating: isGenerating = false,
  scopeLabel: scopeLabel = "会话 Goal",
  statusExtra: statusExtra = null,
  onGoalChange: onGoalChange,
}: GoalPanelProps) {
  const [goal, setGoal] = useState<Goal | null>(null);
  const [isAvailable, setIsAvailable] = useState(true);
  const [isLoading, setIsLoading] = useState(false);
  const [isEditing, setIsEditing] = useState(false);
  const [draftSavePhase, setDraftSavePhase] =
    useState<GoalDraftSavePhase>("idle");
  const [goalEvents, setGoalEvents] = useState<GoalEvent[]>([]);
  const [objective, setObjective] = useState("");
  const [budget, setBudget] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [resumePromptGoal, setResumePromptGoal] = useState<Goal | null>(null);
  const [isClearConfirmOpen, setIsClearConfirmOpen] = useState(false);
  const resumePromptKeyRef = useRef<string | null>(null);

  useEffect(() => {
    onGoalChange?.(goal);
  }, [goal, onGoalChange]);

  const maybePromptResumeGoal = useCallback(
    (current: Goal) => {
      if (disabled || !shouldPromptResumeGoal(current.status)) {
        setResumePromptGoal(null);
        return;
      }
      const key = resumePromptKey(current);
      if (resumePromptKeyRef.current === key) {
        return;
      }
      resumePromptKeyRef.current = key;
      setResumePromptGoal(current);
    },
    [disabled],
  );

  const refreshGoal = useCallback(async () => {
    if (!sessionKey) {
      setGoal(null);
      setGoalEvents([]);
      setIsEditing(false);
      return;
    }
    setIsLoading(true);
    try {
      const current = await getCurrentGoalApi(sessionKey);
      if (!current) {
        setGoal(null);
        setGoalEvents([]);
        setResumePromptGoal(null);
        setIsAvailable(true);
        setError(null);
        return;
      }
      const events = await listGoalEventsApi(current.id, 50).catch(() => []);
      setGoal(current);
      setGoalEvents(events);
      maybePromptResumeGoal(current);
      setIsAvailable(true);
      setError(null);
    } catch (err) {
      if (isGoalUnavailable(err)) {
        setIsAvailable(false);
        setGoal(null);
        setGoalEvents([]);
        setIsEditing(false);
        setResumePromptGoal(null);
        return;
      }
      if (isGoalMissing(err)) {
        setGoal(null);
        setGoalEvents([]);
        setResumePromptGoal(null);
        setError(null);
        return;
      }
      setError(err instanceof Error ? err.message : "Goal 状态读取失败");
    } finally {
      setIsLoading(false);
    }
  }, [maybePromptResumeGoal, sessionKey]);

  useEffect(() => {
    void refreshGoal();
  }, [refreshGoal, activityKey]);

  const beginEditingGoal = useCallback((current: Goal) => {
    setObjective(current.objective);
    setBudget(current.token_budget ? String(current.token_budget) : "");
    setIsEditing(true);
  }, []);

  const submitGoal = async (event: FormEvent) => {
    event.preventDefault();
    if (!sessionKey || !goal || !objective.trim()) return;
    setError(null);
    setDraftSavePhase("updating");
    setIsLoading(true);
    try {
      const tokenBudget = nextBudgetInput(goal, budget);
      const updated = await updateGoalApi(goal.id, {
        objective: objective.trim(),
        token_budget: tokenBudget,
      });
      setGoal(updated);
      setGoalEvents(await listGoalEventsApi(updated.id, 50).catch(() => []));
      setObjective("");
      setBudget("");
      setIsEditing(false);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Goal 保存失败");
    } finally {
      setDraftSavePhase("idle");
      setIsLoading(false);
    }
  };

  const mutateGoal = async (action: (goalId: string) => Promise<Goal>) => {
    if (!goal || disabled) return;
    setIsLoading(true);
    try {
      const updated = await action(goal.id);
      setGoal(updated);
      setGoalEvents(await listGoalEventsApi(updated.id, 50).catch(() => []));
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Goal 操作失败");
    } finally {
      setIsLoading(false);
    }
  };

  const clearCurrentGoal = async () => {
    if (!goal || disabled) return;
    setIsLoading(true);
    try {
      const result = await clearGoalApi(goal.id);
      if (result.cleared) {
        setGoal(null);
        setGoalEvents([]);
        setIsEditing(false);
      }
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Goal 操作失败");
    } finally {
      setIsLoading(false);
    }
  };

  const confirmResumePrompt = () => {
    setResumePromptGoal(null);
    void mutateGoal(resumeGoalApi);
  };

  const cancelResumePrompt = () => {
    setResumePromptGoal(null);
  };

  const confirmClearGoal = () => {
    setIsClearConfirmOpen(false);
    void clearCurrentGoal();
  };

  const startEditingGoal = () => {
    if (!goal) return;
    beginEditingGoal(goal);
  };

  const cancelEditingGoal = () => {
    setObjective("");
    setBudget("");
    setDraftSavePhase("idle");
    setIsEditing(false);
  };

  const canResumeCurrentGoal = useMemo(
    () => (goal ? canResumeGoal(goal) : false),
    [goal],
  );
  const workflowEvents = useMemo(
    () => workflowGoalEvents(goalEvents),
    [goalEvents],
  );

  if (!isAvailable || !sessionKey) {
    return null;
  }

  if (!goal) {
    return null;
  }

  return (
    <>
      <GoalStatusStrip
        canResume={canResumeCurrentGoal}
        compact={compact}
        continuationHold={continuationHold}
        disabled={disabled}
        error={error}
        goal={goal}
        isGenerating={isGenerating}
        isLoading={isLoading}
        scopeLabel={scopeLabel}
        statusExtra={statusExtra}
        onClearRequest={() => setIsClearConfirmOpen(true)}
        onEdit={startEditingGoal}
        onPause={() => void mutateGoal(pauseGoalApi)}
        onRefresh={() => void refreshGoal()}
        onResume={() => void mutateGoal(resumeGoalApi)}
      />
      <WorkflowGoalEventRail compact={compact} events={workflowEvents} />
      {isEditing ? (
        <GoalDraftForm
          budget={budget}
          disabled={disabled}
          error={error}
          isLoading={isLoading}
          loadingLabel={draftSaveLoadingLabel(draftSavePhase)}
          objective={objective}
          onBudgetChange={setBudget}
          onCancel={cancelEditingGoal}
          onObjectiveChange={setObjective}
          onSubmit={submitGoal}
        />
      ) : null}
      <ConfirmDialog
        cancelText="取消"
        confirmText="清除"
        isOpen={isClearConfirmOpen}
        message={`Goal：${goal.objective}`}
        title="清除当前 Goal?"
        variant="danger"
        onCancel={() => setIsClearConfirmOpen(false)}
        onConfirm={confirmClearGoal}
      />
      <ConfirmDialog
        cancelText="暂不继续"
        confirmText="继续"
        isOpen={resumePromptGoal !== null}
        message={`Goal：${resumePromptGoal?.objective ?? ""}`}
        title="继续当前 Goal?"
        onCancel={cancelResumePrompt}
        onConfirm={confirmResumePrompt}
      />
    </>
  );
}
