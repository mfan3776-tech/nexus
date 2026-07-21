/**
 * INPUT: Workflow run focus requests and current Room Workflow run lists.
 * OUTPUT: Context matching and focused-run ordering helpers.
 * POS: Pure UI model for Workflow run focus behavior.
 */

export interface WorkflowRunFocusDetail {
  run_id?: string | null;
  workflow_id?: string | null;
  room_id?: string | null;
  conversation_id?: string | null;
  goal_id?: string | null;
  source?: string | null;
}

export function workflowRunFocusMatchesContext(
  detail: WorkflowRunFocusDetail | null | undefined,
  context: { room_id?: string | null; conversation_id?: string | null },
): boolean {
  if (!detail?.run_id?.trim()) {
    return false;
  }
  if (!workflowFocusFieldMatches(detail.room_id, context.room_id)) {
    return false;
  }
  if (!workflowFocusFieldMatches(detail.conversation_id, context.conversation_id)) {
    return false;
  }
  return true;
}

export function workflowRunsWithFocusedFirst<T extends { run_id: string }>(
  runs: T[],
  focusedRunId?: string | null,
): T[] {
  const normalizedFocusedRunId = focusedRunId?.trim();
  if (!normalizedFocusedRunId) {
    return runs;
  }
  const focusedIndex = runs.findIndex((run) => run.run_id === normalizedFocusedRunId);
  if (focusedIndex <= 0) {
    return runs;
  }
  const next = runs.slice();
  const [focused] = next.splice(focusedIndex, 1);
  if (!focused) {
    return runs;
  }
  return [focused, ...next];
}

function workflowFocusFieldMatches(detailValue?: string | null, contextValue?: string | null): boolean {
  const detailText = detailValue?.trim();
  if (!detailText) {
    return true;
  }
  const contextText = contextValue?.trim();
  return Boolean(contextText && detailText === contextText);
}
