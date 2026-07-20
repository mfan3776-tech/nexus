/**
 * INPUT: Visible Goal identity and the parent activity version.
 * OUTPUT: The latest Workflow-related Goal events without leaking stale requests.
 * POS: Goal resource hook dedicated to Workflow activity projection.
 */

"use client";

import { useCallback, useEffect, useRef, useState } from "react";

import { listGoalEventsApi } from "@/lib/api/conversation/goal-api";
import {
  projectGoalWorkflowActivities,
  type GoalWorkflowActivity,
} from "./goal-workflow-activity-model";
import type { Goal } from "@/types/conversation/goal";

export function useGoalWorkflowEvents(
  goal: Goal | null,
  activityKey: number | string | null,
): GoalWorkflowActivity[] {
  const [snapshot, setSnapshot] = useState<{
    events: GoalWorkflowActivity[];
    goalId: string | null;
  }>({ events: [], goalId: null });
  const requestVersionRef = useRef(0);
  const refresh = useCallback(async () => {
    const requestVersion = requestVersionRef.current + 1;
    requestVersionRef.current = requestVersion;
    if (!goal) {
      setSnapshot({ events: [], goalId: null });
      return;
    }
    const events = await listGoalEventsApi(goal.id, 50).catch(() => []);
    if (requestVersionRef.current !== requestVersion) {
      return;
    }
    setSnapshot({
      events: projectGoalWorkflowActivities(events),
      goalId: goal.id,
    });
  }, [goal]);

  useEffect(() => {
    void refresh();
  }, [activityKey, goal?.updated_at, goal?.version, refresh]);

  return snapshot.goalId === goal?.id ? snapshot.events : [];
}
