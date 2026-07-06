import { getAgentApiBaseUrl } from "@/config/options";
import { getCurrentGoalApi } from "@/lib/api/goal-api";
import { requestApi } from "@/lib/api/http";
import type {
  CreateWorkflowDefinitionInput,
  CreateWorkflowRunInput,
  CancelWorkflowRunInput,
  PauseWorkflowRunInput,
  ResumeWorkflowRunInput,
  ResumeWorkflowRunsInput,
  RetryWorkflowNodeRunInput,
  UpdateWorkflowDefinitionInput,
  WorkflowCommandList,
  WorkflowDefinition,
  WorkflowDefinitionList,
  WorkflowRun,
  WorkflowRunList,
} from "@/types/conversation/workflow";

const AGENT_API_BASE_URL = getAgentApiBaseUrl();
export const WORKFLOW_MUTATED_EVENT = "nexus:workflow:mutated";

function notifyWorkflowMutated(detail?: Record<string, unknown>): void {
  if (typeof window === "undefined") {
    return;
  }
  window.dispatchEvent(new CustomEvent(WORKFLOW_MUTATED_EVENT, { detail }));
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
  const goal_id = input.goal_id ?? (await currentGoalIdForSession(input.session_key));
  return createWorkflowRunApi(workflow_id, {
    ...input,
    goal_id,
  });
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
  const goal_id = input.goal_id ?? (await currentGoalIdForSession(input.session_key));
  return createWorkflowCommandRunApi(command_name, {
    ...input,
    goal_id,
  });
}

async function currentGoalIdForSession(session_key?: string | null): Promise<string | null> {
  if (!session_key) {
    return null;
  }
  try {
    const goal = await getCurrentGoalApi(session_key);
    return goal?.id ?? null;
  } catch {
    return null;
  }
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
      limit: input.limit,
      reason: input.reason,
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
