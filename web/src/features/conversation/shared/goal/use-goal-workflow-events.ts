/**
 * INPUT: Visible Goal identity and the parent activity version.
 * OUTPUT: The latest Workflow-related Goal events without leaking stale requests.
 * POS: Goal resource hook dedicated to Workflow activity projection.
 */

"use client";

import { useCallback, useEffect, useRef, useState } from "react";

import { listGoalEventsApi } from "@/lib/api/conversation/goal-api";
import type { Goal, GoalEvent } from "@/types/conversation/goal";

export function useGoalWorkflowEvents(
  goal: Goal | null,
  activityKey: number | string | null,
): GoalEvent[] {
  const [snapshot, setSnapshot] = useState<{
    events: GoalEvent[];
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
      events: projectWorkflowEvents(events),
      goalId: goal.id,
    });
  }, [goal]);

  useEffect(() => {
    void refresh();
  }, [activityKey, goal?.updated_at, goal?.version, refresh]);

  return snapshot.goalId === goal?.id ? snapshot.events : [];
}

function projectWorkflowEvents(events: GoalEvent[]): GoalEvent[] {
  return [...events]
    .filter((event) => event.event_type === "workflow_changed")
    .sort((left, right) => eventTimestamp(right) - eventTimestamp(left))
    .slice(0, 3);
}

function eventTimestamp(event: GoalEvent): number {
  const timestamp = Date.parse(event.created_at);
  return Number.isFinite(timestamp) ? timestamp : 0;
}
