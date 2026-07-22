"use client";

import {
  type FormEvent,
  useCallback,
  useEffect,
  useState,
} from "react";

import {
  clearGoalApi,
  pauseGoalApi,
  resumeGoalApi,
  updateGoalApi,
} from "@/lib/api/conversation/goal-api";
import {
  cancelWorkflowRunApi,
  pauseWorkflowRunApi,
  resumeWorkflowRunApi,
  retryWorkflowNodeRunApi,
} from "@/lib/api/conversation/workflow-api";
import { getErrorMessage } from "@/lib/error-message";
import type { Goal } from "@/types/conversation/goal";

import {
  buildGoalControllerProjection,
  createGoalDraft,
  EMPTY_GOAL_DIALOG,
  nextGoalBudgetInput,
  type GoalDialog,
  type GoalDraft,
} from "./goal-model";
import {
  goalWorkflowRecoveryActionKey,
  goalWorkflowRecoveryRequest,
  type GoalWorkflowActivity,
  type GoalWorkflowRecoveryAction,
} from "./goal-workflow-activity-model";
import { useGoalResource } from "./use-goal-resource";
import { useGoalWorkflowEvents } from "./use-goal-workflow-events";

interface GoalControllerOptions {
  activityKey?: number | string | null;
  disabled: boolean;
  onGoalChange?: (goal: Goal | null) => void;
  sessionKey: string | null;
}

function updateGoalDraft(
  current: GoalDraft | null,
  values: Partial<Pick<GoalDraft, "budget" | "objective">>,
): GoalDraft | null {
  return current ? { ...current, ...values } : null;
}

export function useGoalController({
  activityKey = null,
  disabled,
  onGoalChange,
  sessionKey,
}: GoalControllerOptions) {
  const [draft, setDraft] = useState<GoalDraft | null>(null);
  const [dialog, setDialog] = useState<GoalDialog>(EMPTY_GOAL_DIALOG);
  const [workflowRecoveryError, setWorkflowRecoveryError] = useState<string | null>(null);
  const [workflowRecoveryPendingId, setWorkflowRecoveryPendingId] = useState<string | null>(null);

  const resource = useGoalResource({
    sessionKey,
  });
  const {
    available,
    error,
    goal,
    isLoading,
    phase,
    refresh,
    runCommand,
  } = resource;
  const projection = buildGoalControllerProjection({
    dialog,
    draft,
    goal,
    phase,
  });
  const workflowEvents = useGoalWorkflowEvents(goal, activityKey);

  const recoverWorkflow = useCallback(async (
    action: GoalWorkflowRecoveryAction,
    activity: GoalWorkflowActivity,
  ) => {
    if (disabled || !activity.runId) {
      return;
    }
    const recoveryRequest = goalWorkflowRecoveryRequest(action, activity);
    if (!recoveryRequest) {
      setWorkflowRecoveryError("Workflow 恢复建议缺少必要参数");
      return;
    }
    const pendingId = goalWorkflowRecoveryActionKey(action, activity);
    setWorkflowRecoveryPendingId(pendingId);
    setWorkflowRecoveryError(null);
    try {
      if (recoveryRequest.action === "retry") {
        await retryWorkflowNodeRunApi(recoveryRequest.runId, recoveryRequest.nodeRunId, {
          input: recoveryRequest.input,
          reason: recoveryRequest.reason,
        });
      } else if (recoveryRequest.action === "redispatch_active") {
        await resumeWorkflowRunApi(recoveryRequest.runId, {
          reason: recoveryRequest.reason,
          redispatch_active: recoveryRequest.redispatchActive,
        });
      } else if (recoveryRequest.action === "pause") {
        await pauseWorkflowRunApi(recoveryRequest.runId, {
          reason: recoveryRequest.reason,
        });
      } else if (recoveryRequest.action === "cancel") {
        await cancelWorkflowRunApi(recoveryRequest.runId, {
          reason: recoveryRequest.reason,
        });
      } else {
        await resumeWorkflowRunApi(recoveryRequest.runId, {
          checkpoint_key: recoveryRequest.checkpointKey,
          reason: recoveryRequest.reason,
          response: recoveryRequest.response,
          retry_failed_script: recoveryRequest.retryFailedScript,
        });
      }
      await refresh();
    } catch (error) {
      setWorkflowRecoveryError(getErrorMessage(error, "Workflow 恢复失败"));
      await refresh();
    } finally {
      setWorkflowRecoveryPendingId((current) => current === pendingId ? null : current);
    }
  }, [disabled, refresh]);

  const clearGoal = useCallback(async () => {
    if (!goal || disabled) {
      return;
    }
    const outcome = await runCommand(
      "clearing",
      async (goalId) => {
        const result = await clearGoalApi(goalId);
        return result.cleared ? null : goal;
      },
      "Goal 操作失败",
    );
    if (outcome.ok && !outcome.goal) {
      setDraft(null);
    }
  }, [disabled, goal, runCommand]);

  const submit = useCallback(async (event: FormEvent) => {
    event.preventDefault();
    const currentDraft = projection.draft;
    if (!goal || !currentDraft?.objective.trim() || disabled) {
      return;
    }
    const outcome = await runCommand(
      "updating",
      (goalId) => updateGoalApi(goalId, {
        objective: currentDraft.objective.trim(),
        token_budget: nextGoalBudgetInput(goal, currentDraft.budget),
      }),
      "Goal 保存失败",
    );
    if (outcome.ok) {
      setDraft(null);
    }
  }, [disabled, goal, projection.draft, runCommand]);

  const confirmDialog = useCallback(() => {
    const currentDialog = projection.dialog;
    setDialog(EMPTY_GOAL_DIALOG);
    if (currentDialog.kind === "clear") {
      void clearGoal();
    }
  }, [clearGoal, projection.dialog]);

  useEffect(() => {
    void refresh();
  }, [activityKey, refresh]);

  useEffect(() => {
    onGoalChange?.(goal);
  }, [goal, onGoalChange]);

  return {
    actions: {
      cancelDialog: () => setDialog(EMPTY_GOAL_DIALOG),
      cancelEditing: () => setDraft(null),
      confirmDialog,
      pause: () => {
        if (!disabled) {
          void runCommand("pausing", pauseGoalApi, "Goal 操作失败");
        }
      },
      refresh: () => void refresh(),
      resume: () => {
        if (!disabled) {
          void runCommand("resuming", resumeGoalApi, "Goal 操作失败");
        }
      },
      recoverWorkflow: (action: GoalWorkflowRecoveryAction, activity: GoalWorkflowActivity) => {
        void recoverWorkflow(action, activity);
      },
      setBudget: (budget: string) => setDraft((current) => (
        updateGoalDraft(current, { budget })
      )),
      setObjective: (objective: string) => setDraft((current) => (
        updateGoalDraft(current, { objective })
      )),
      startClearing: () => goal && setDialog({ goal, kind: "clear" }),
      startEditing: () => goal && setDraft(createGoalDraft(goal)),
      submit,
    },
    canResume: projection.canResume,
    dialog: projection.dialog,
    draft: projection.draft,
    error: workflowRecoveryError ?? error,
    goal,
    isAvailable: available,
    isLoading: isLoading || workflowRecoveryPendingId !== null,
    loadingLabel: projection.loadingLabel ?? (workflowRecoveryPendingId ? "正在恢复 Workflow" : null),
    workflowRecoveryPendingId,
    workflowEvents,
  };
}
