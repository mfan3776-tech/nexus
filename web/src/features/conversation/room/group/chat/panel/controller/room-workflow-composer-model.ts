/**
 * INPUT: Workflow slash-command text and shared Workflow recommendation payloads.
 * OUTPUT: Pure composer decisions for duplicate-safe launch and run decision snapshots.
 * POS: Room Workflow composer preflight model.
 */

import type {
  WorkflowRecommendation,
  WorkflowRecommendationList,
  WorkflowRecommendationRunSummary,
} from "@/types/conversation/workflow";

const WORKFLOW_SLASH_COMMAND_PATTERN =
  /^\/([A-Za-z0-9][A-Za-z0-9_-]*)(?:\s+([\s\S]*))?$/;

const WORKFLOW_RUN_ATTENTION_STATUSES = new Set(["queued", "running", "paused"]);

export interface ParsedWorkflowSlashCommand {
  commandName: string;
  prompt: string;
}

export function parseWorkflowSlashCommand(content: string): ParsedWorkflowSlashCommand | null {
  const match = WORKFLOW_SLASH_COMMAND_PATTERN.exec(content.trim());
  if (!match?.[1]) {
    return null;
  }
  return {
    commandName: match[1].toLowerCase(),
    prompt: match[2]?.trim() ?? "",
  };
}

export function workflowRecommendationTask(command: ParsedWorkflowSlashCommand, raw: string): string {
  const prompt = command.prompt.trim();
  if (prompt) {
    return `/${command.commandName} ${prompt}`;
  }
  return raw.trim() || `/${command.commandName}`;
}

export function workflowRecommendationForSlashCommand(
  recommendation: WorkflowRecommendationList | null,
  commandName: string,
): WorkflowRecommendation | null {
  const normalizedCommand = normalizeWorkflowSlashCommandName(commandName);
  if (!recommendation || !normalizedCommand) {
    return null;
  }
  return recommendation.items.find((item) => normalizeWorkflowSlashCommandName(item.name) === normalizedCommand) ?? null;
}

export function workflowRecommendationAttentionRun(
  item: WorkflowRecommendation | null,
): WorkflowRecommendationRunSummary | null {
  const runs = workflowRecommendationExistingRuns(item);
  if (!runs.length) {
    return null;
  }
  return runs.find(workflowRecommendationRunNeedsAttention) ?? null;
}

export function workflowRecommendationRunNeedsAttention(run: WorkflowRecommendationRunSummary): boolean {
  if (WORKFLOW_RUN_ATTENTION_STATUSES.has(run.status)) {
    return true;
  }
  const recovery = run.recovery;
  return recovery?.can_resume === true ||
    recovery?.can_retry === true ||
    recovery?.can_redispatch_active === true;
}

export function workflowSlashCommandDecisionSnapshot(
  recommendation: WorkflowRecommendationList | null,
  selected: WorkflowRecommendation | null,
): Record<string, unknown> | undefined {
  if (!recommendation && !selected) {
    return undefined;
  }
  const runPreflight = recommendation?.run_preflight ?? recommendation?.current_goal_run_preflight;
  const currentGoalRunPreflight = recommendation?.current_goal_run_preflight ??
    (runPreflight?.goal_scope === "current_goal" ? runPreflight : undefined);
  const selectedExistingRuns = workflowRecommendationExistingRuns(selected);
  const selectedCurrentGoalRuns = selected?.current_goal_runs ??
    (selected?.existing_run_goal_scope === "current_goal" ? selectedExistingRuns : []);
  return {
    run_preflight: runPreflight
      ? {
          count: runPreflight.count,
          goal_scope: runPreflight.goal_scope,
          run_ids: runPreflight.items.map((run) => run.run_id),
        }
      : undefined,
    current_goal_run_preflight: currentGoalRunPreflight
      ? {
          count: currentGoalRunPreflight.count,
          goal_scope: currentGoalRunPreflight.goal_scope,
          run_ids: currentGoalRunPreflight.items.map((run) => run.run_id),
        }
      : undefined,
    selected: selected
      ? {
          current_goal_run_ids: selectedCurrentGoalRuns.map((run) => run.run_id),
          existing_run_goal_scope: selected.existing_run_goal_scope,
          existing_run_ids: selectedExistingRuns.map((run) => run.run_id),
          match: selected.match,
          name: selected.name,
          suggested_next_tools: selected.suggested_next_tools.map((tool) => ({
            args: tool.args,
            name: tool.name,
            reason: tool.reason,
          })),
          workflow_id: selected.workflow_id,
        }
      : undefined,
    trigger: "slash_command_preflight",
  };
}

function workflowRecommendationExistingRuns(
  item: WorkflowRecommendation | null,
): WorkflowRecommendationRunSummary[] {
  return item?.existing_runs?.length ? item.existing_runs : item?.current_goal_runs ?? [];
}

function normalizeWorkflowSlashCommandName(value: string): string {
  return value.trim().replace(/^\/+/, "").toLowerCase();
}
