/**
 * INPUT: Workflow definition/run commands and the current Goal session binding.
 * OUTPUT: Typed Workflow HTTP operations plus local mutation notifications.
 * POS: Conversation API boundary for reusable Room workflow orchestration.
 */

import { getAgentApiBaseUrl } from "@/config/runtime-endpoints";
import { getCurrentGoalApi } from "@/lib/api/conversation/goal-api";
import { requestApi } from "@/lib/api/core/http";
import type { Goal, GoalUsage } from "@/types/conversation/goal";
import type {
  CreateWorkflowDefinitionInput,
  CreateWorkflowRunInput,
  RecommendWorkflowInput,
  CancelWorkflowRunInput,
  PauseWorkflowRunInput,
  ResumeWorkflowRunInput,
  ResumeWorkflowRunsInput,
  RetryWorkflowNodeRunInput,
  UpdateWorkflowDefinitionInput,
  WorkflowCommandList,
  WorkflowDefinition,
  WorkflowDefinitionList,
  WorkflowRecommendationList,
  WorkflowRunGoalScope,
  WorkflowRun,
  WorkflowRunList,
  WorkflowTemplateList,
} from "@/types/conversation/workflow";

const AGENT_API_BASE_URL = getAgentApiBaseUrl();
export const WORKFLOW_MUTATED_EVENT = "nexus:workflow:mutated";
export const WORKFLOW_FOCUS_RUN_EVENT = "nexus:workflow:focus-run";
const WORKFLOW_FOCUS_RUN_PENDING_KEY = "nexus:workflow:focus-run:pending";
const WORKFLOW_FOCUS_RUN_PENDING_TTL_MS = 60_000;

export interface WorkflowRunFocusRequest {
  run_id: string;
  workflow_id?: string | null;
  room_id?: string | null;
  conversation_id?: string | null;
  goal_id?: string | null;
  source?: string | null;
}

interface PendingWorkflowRunFocusRequest extends WorkflowRunFocusRequest {
  created_at: number;
}

function notifyWorkflowMutated(detail?: Record<string, unknown>): void {
  if (typeof window === "undefined") {
    return;
  }
  window.dispatchEvent(new CustomEvent(WORKFLOW_MUTATED_EVENT, { detail }));
}

export function requestWorkflowRunFocus(detail: WorkflowRunFocusRequest): void {
  if (typeof window === "undefined" || !detail.run_id.trim()) {
    return;
  }
  const pending: PendingWorkflowRunFocusRequest = {
    ...detail,
    created_at: Date.now(),
  };
  try {
    window.sessionStorage.setItem(WORKFLOW_FOCUS_RUN_PENDING_KEY, JSON.stringify(pending));
  } catch {
    // Session storage is best-effort; the live event still carries the request.
  }
  window.dispatchEvent(new CustomEvent(WORKFLOW_FOCUS_RUN_EVENT, { detail: pending }));
}

export function consumePendingWorkflowRunFocus(context?: {
  room_id?: string | null;
  conversation_id?: string | null;
}): WorkflowRunFocusRequest | null {
  if (typeof window === "undefined") {
    return null;
  }
  let parsed: PendingWorkflowRunFocusRequest | null = null;
  try {
    const raw = window.sessionStorage.getItem(WORKFLOW_FOCUS_RUN_PENDING_KEY);
    if (!raw) {
      return null;
    }
    parsed = JSON.parse(raw) as PendingWorkflowRunFocusRequest;
  } catch {
    try {
      window.sessionStorage.removeItem(WORKFLOW_FOCUS_RUN_PENDING_KEY);
    } catch {
      // Ignore cleanup errors from locked-down storage.
    }
    return null;
  }
  if (!parsed?.run_id?.trim() || Date.now() - parsed.created_at > WORKFLOW_FOCUS_RUN_PENDING_TTL_MS) {
    try {
      window.sessionStorage.removeItem(WORKFLOW_FOCUS_RUN_PENDING_KEY);
    } catch {
      // Ignore cleanup errors from locked-down storage.
    }
    return null;
  }
  if (!workflowFocusRequestMatchesContext(parsed, context)) {
    return null;
  }
  try {
    window.sessionStorage.removeItem(WORKFLOW_FOCUS_RUN_PENDING_KEY);
  } catch {
    // Ignore cleanup errors from locked-down storage.
  }
  return parsed;
}

function workflowFocusRequestMatchesContext(
  detail: WorkflowRunFocusRequest,
  context?: { room_id?: string | null; conversation_id?: string | null },
): boolean {
  if (!context) {
    return true;
  }
  return workflowFocusFieldMatches(detail.room_id, context.room_id) &&
    workflowFocusFieldMatches(detail.conversation_id, context.conversation_id);
}

function workflowFocusFieldMatches(detailValue?: string | null, contextValue?: string | null): boolean {
  const detailText = detailValue?.trim();
  if (!detailText) {
    return true;
  }
  const contextText = contextValue?.trim();
  return Boolean(contextText && detailText === contextText);
}

export async function listWorkflowsApi(input: {
  room_id?: string | null;
} = {}): Promise<WorkflowDefinitionList> {
  const query = new URLSearchParams();
  if (input.room_id) {
    query.set("room_id", input.room_id);
  }
  const query_text = query.toString();
  const suffix = query_text ? `?${query_text}` : "";
  return requestApi<WorkflowDefinitionList>(`${AGENT_API_BASE_URL}/workflows${suffix}`, {
    method: "GET",
  });
}

export async function listWorkflowTemplatesApi(): Promise<WorkflowTemplateList> {
  return requestApi<WorkflowTemplateList>(`${AGENT_API_BASE_URL}/workflow-templates`, {
    method: "GET",
  });
}

export async function recommendWorkflowsApi(
  input: RecommendWorkflowInput,
): Promise<WorkflowRecommendationList> {
  return requestApi<WorkflowRecommendationList>(`${AGENT_API_BASE_URL}/workflow-recommendations`, {
    method: "POST",
    body: {
      room_id: input.room_id ?? null,
      conversation_id: input.conversation_id ?? null,
      session_key: input.session_key ?? null,
      goal_id: input.goal_id ?? null,
      task: input.task,
      capabilities: input.capabilities,
      limit: input.limit,
    },
  });
}

export async function recommendWorkflowsWithCurrentGoalApi(
  input: RecommendWorkflowInput,
): Promise<WorkflowRecommendationList> {
  return recommendWorkflowsApi(await withCurrentGoalRecommendation(input));
}

export async function createWorkflowApi(
  input: CreateWorkflowDefinitionInput,
): Promise<WorkflowDefinition> {
  const result = await requestApi<WorkflowDefinition>(`${AGENT_API_BASE_URL}/workflows`, {
    method: "POST",
    body: {
      scope: input.scope,
      room_id: input.room_id ?? null,
      name: input.name,
      title: input.title,
      description: input.description,
      template_id: input.template_id,
      command_name: input.command_name,
      command_enabled: input.command_enabled,
      script: input.script,
      nodes: input.nodes,
      metadata: input.metadata,
    },
  });
  notifyWorkflowMutated({ workflow_id: result.workflow_id, room_id: result.room_id ?? input.room_id ?? null });
  return result;
}

export async function updateWorkflowApi(
  workflow_id: string,
  input: UpdateWorkflowDefinitionInput,
): Promise<WorkflowDefinition> {
  const result = await requestApi<WorkflowDefinition>(
    `${AGENT_API_BASE_URL}/workflows/${encodeURIComponent(workflow_id)}`,
    {
      method: "PATCH",
      body: {
        title: input.title,
        description: input.description,
        command_name: input.command_name,
        command_enabled: input.command_enabled,
        status: input.status,
        script: input.script,
        metadata: input.metadata,
      },
    },
  );
  notifyWorkflowMutated({ workflow_id: result.workflow_id, room_id: result.room_id ?? null });
  return result;
}

export async function listWorkflowRunsApi(input: {
  workflow_id?: string | null;
  room_id?: string | null;
  conversation_id?: string | null;
  goal_id?: string | null;
  goal_scope?: WorkflowRunGoalScope;
  limit?: number;
} = {}): Promise<WorkflowRunList> {
  const query = new URLSearchParams();
  if (input.workflow_id) {
    query.set("workflow_id", input.workflow_id);
  }
  if (input.room_id) {
    query.set("room_id", input.room_id);
  }
  if (input.conversation_id) {
    query.set("conversation_id", input.conversation_id);
  }
  if (input.goal_id) {
    query.set("goal_id", input.goal_id);
  }
  if (input.goal_scope) {
    query.set("goal_scope", input.goal_scope);
  }
  if (input.limit) {
    query.set("limit", String(input.limit));
  }
  const query_text = query.toString();
  const suffix = query_text ? `?${query_text}` : "";
  return requestApi<WorkflowRunList>(`${AGENT_API_BASE_URL}/workflow-runs${suffix}`, {
    method: "GET",
  });
}

export async function createWorkflowRunApi(
  workflow_id: string,
  input: CreateWorkflowRunInput = {},
): Promise<WorkflowRun> {
  const result = await requestApi<WorkflowRun>(
    `${AGENT_API_BASE_URL}/workflows/${encodeURIComponent(workflow_id)}/runs`,
    {
      method: "POST",
      body: {
        room_id: input.room_id ?? null,
        conversation_id: input.conversation_id ?? null,
        session_key: input.session_key ?? null,
        goal_id: input.goal_id ?? null,
        goal_task_id: input.goal_task_id ?? null,
        script_path: input.script_path ?? null,
        resume_from_run_id: input.resume_from_run_id ?? null,
        input: input.input,
        decision: input.decision,
      },
    },
  );
  notifyWorkflowMutated({
    workflow_id: result.workflow_id,
    run_id: result.run_id,
    room_id: result.room_id ?? input.room_id ?? null,
    conversation_id: result.conversation_id ?? input.conversation_id ?? null,
    goal_id: result.goal_id ?? input.goal_id ?? null,
    goal_task_id: result.goal_task_id ?? input.goal_task_id ?? null,
  });
  return result;
}

export async function createWorkflowRunWithCurrentGoalApi(
  workflow_id: string,
  input: CreateWorkflowRunInput = {},
): Promise<WorkflowRun> {
  return createWorkflowRunApi(workflow_id, await withCurrentGoalBinding(input));
}

export async function createWorkflowCommandRunApi(
  command_name: string,
  input: CreateWorkflowRunInput = {},
): Promise<WorkflowRun> {
  const result = await requestApi<WorkflowRun>(
    `${AGENT_API_BASE_URL}/workflow-commands/${encodeURIComponent(command_name)}/runs`,
    {
      method: "POST",
      body: {
        room_id: input.room_id ?? null,
        conversation_id: input.conversation_id ?? null,
        session_key: input.session_key ?? null,
        goal_id: input.goal_id ?? null,
        goal_task_id: input.goal_task_id ?? null,
        script_path: input.script_path ?? null,
        resume_from_run_id: input.resume_from_run_id ?? null,
        input: input.input,
        decision: input.decision,
      },
    },
  );
  notifyWorkflowMutated({
    workflow_id: result.workflow_id,
    run_id: result.run_id,
    room_id: result.room_id ?? input.room_id ?? null,
    conversation_id: result.conversation_id ?? input.conversation_id ?? null,
    goal_id: result.goal_id ?? input.goal_id ?? null,
    goal_task_id: result.goal_task_id ?? input.goal_task_id ?? null,
  });
  return result;
}

export async function createWorkflowCommandRunWithCurrentGoalApi(
  command_name: string,
  input: CreateWorkflowRunInput = {},
): Promise<WorkflowRun> {
  return createWorkflowCommandRunApi(command_name, await withCurrentGoalBinding(input));
}

async function withCurrentGoalRecommendation(input: RecommendWorkflowInput): Promise<RecommendWorkflowInput> {
  const goal = await currentGoalForSession(input.session_key);
  return {
    ...input,
    goal_id: input.goal_id ?? goal?.id ?? null,
  };
}

async function withCurrentGoalBinding(input: CreateWorkflowRunInput): Promise<CreateWorkflowRunInput> {
  const goal = await currentGoalForSession(input.session_key);
  const goal_id = input.goal_id ?? goal?.id ?? null;
  const goal_budget = goal?.id === goal_id ? workflowGoalBudgetSnapshot(goal) : null;
  if (!goal_budget) {
    return {
      ...input,
      goal_id,
    };
  }
  return {
    ...input,
    goal_id,
    input: {
      ...(input.input ?? {}),
      goal_budget,
    },
  };
}

async function currentGoalForSession(session_key?: string | null): Promise<Goal | null> {
  if (!session_key) {
    return null;
  }
  try {
    return await getCurrentGoalApi(session_key);
  } catch {
    return null;
  }
}

function workflowGoalBudgetSnapshot(goal: Goal | null): Record<string, number> | null {
  const total = positiveGoalNumber(goal?.token_budget);
  if (total <= 0) {
    return null;
  }
  const used = goalUsageBudgetTokens(goal?.usage);
  return {
    total,
    used,
    remaining: Math.max(0, total - used),
  };
}

function goalUsageBudgetTokens(usage?: GoalUsage): number {
  if (!usage) {
    return 0;
  }
  const hasTokenBreakdown =
    positiveGoalNumber(usage.input_tokens) > 0 ||
    positiveGoalNumber(usage.output_tokens) > 0 ||
    positiveGoalNumber(usage.cache_creation_input_tokens) > 0 ||
    positiveGoalNumber(usage.cache_read_input_tokens) > 0 ||
    positiveGoalNumber(usage.reasoning_tokens) > 0;
  if (!hasTokenBreakdown) {
    return positiveGoalNumber(usage.total_tokens);
  }
  const input = positiveGoalNumber(usage.input_tokens);
  const cachedInput = positiveGoalNumber(usage.cache_read_input_tokens);
  const output = positiveGoalNumber(usage.output_tokens);
  return Math.max(0, input - cachedInput) + output;
}

function positiveGoalNumber(value: unknown): number {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    return 0;
  }
  return Math.floor(value);
}

export async function resumeWorkflowRunApi(
  run_id: string,
  input: ResumeWorkflowRunInput = {},
): Promise<WorkflowRun> {
  const result = await requestApi<WorkflowRun>(
    `${AGENT_API_BASE_URL}/workflow-runs/${encodeURIComponent(run_id)}/resume`,
    {
      method: "POST",
      body: {
        reason: input.reason,
        checkpoint_key: input.checkpoint_key,
        response: input.response,
        redispatch_active: input.redispatch_active,
        retry_failed_script: input.retry_failed_script,
      },
    },
  );
  notifyWorkflowMutated({ workflow_id: result.workflow_id, run_id: result.run_id, room_id: result.room_id ?? null });
  return result;
}

export async function resumeActiveWorkflowRunsApi(
  input: ResumeWorkflowRunsInput = {},
): Promise<WorkflowRunList> {
  return requestApi<WorkflowRunList>(`${AGENT_API_BASE_URL}/workflow-runs/resume-active`, {
    method: "POST",
    body: {
      workflow_id: input.workflow_id ?? null,
      room_id: input.room_id ?? null,
      conversation_id: input.conversation_id ?? null,
      goal_id: input.goal_id ?? null,
      goal_scope: input.goal_scope ?? null,
      limit: input.limit,
      reason: input.reason,
      redispatch_active: input.redispatch_active,
    },
  });
}

export async function pauseWorkflowRunApi(
  run_id: string,
  input: PauseWorkflowRunInput = {},
): Promise<WorkflowRun> {
  const result = await requestApi<WorkflowRun>(
    `${AGENT_API_BASE_URL}/workflow-runs/${encodeURIComponent(run_id)}/pause`,
    {
      method: "POST",
      body: {
        reason: input.reason,
      },
    },
  );
  notifyWorkflowMutated({ workflow_id: result.workflow_id, run_id: result.run_id, room_id: result.room_id ?? null });
  return result;
}

export async function cancelWorkflowRunApi(
  run_id: string,
  input: CancelWorkflowRunInput = {},
): Promise<WorkflowRun> {
  const result = await requestApi<WorkflowRun>(
    `${AGENT_API_BASE_URL}/workflow-runs/${encodeURIComponent(run_id)}/cancel`,
    {
      method: "POST",
      body: {
        reason: input.reason,
      },
    },
  );
  notifyWorkflowMutated({ workflow_id: result.workflow_id, run_id: result.run_id, room_id: result.room_id ?? null });
  return result;
}

export async function retryWorkflowNodeRunApi(
  run_id: string,
  node_run_id: string,
  input: RetryWorkflowNodeRunInput = {},
): Promise<WorkflowRun> {
  const result = await requestApi<WorkflowRun>(
    `${AGENT_API_BASE_URL}/workflow-runs/${encodeURIComponent(run_id)}/node-runs/${encodeURIComponent(node_run_id)}/retry`,
    {
      method: "POST",
      body: {
        reason: input.reason,
        input: input.input,
      },
    },
  );
  notifyWorkflowMutated({ workflow_id: result.workflow_id, run_id: result.run_id, room_id: result.room_id ?? null });
  return result;
}

export async function listWorkflowCommandsApi(input: {
  room_id?: string | null;
} = {}): Promise<WorkflowCommandList> {
  const query = new URLSearchParams();
  if (input.room_id) {
    query.set("room_id", input.room_id);
  }
  const query_text = query.toString();
  const suffix = query_text ? `?${query_text}` : "";
  return requestApi<WorkflowCommandList>(`${AGENT_API_BASE_URL}/workflow-commands${suffix}`, {
    method: "GET",
  });
}
