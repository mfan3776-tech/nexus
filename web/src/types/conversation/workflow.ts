/**
 * INPUT: Workflow protocol payloads returned by the backend API and realtime events.
 * OUTPUT: Shared Workflow definition, run, node, command, and mutation contracts.
 * POS: Frontend Workflow protocol type truth source.
 */

export type WorkflowDefinitionStatus = "draft" | "active" | "archived";
export type WorkflowRunStatus =
  | "queued"
  | "running"
  | "paused"
  | "succeeded"
  | "failed"
  | "cancelled";
export type WorkflowNodeRunStatus =
  | "pending"
  | "running"
  | "succeeded"
  | "failed"
  | "skipped"
  | "cancelled";
export type WorkflowExecutorType = "agent" | "workflow" | "human" | "tool" | "room";
export type WorkflowRunGoalScope = "current_goal" | "goal" | "room" | "unbound";

export interface WorkflowNode {
  node_id: string;
  workflow_id?: string;
  node_key: string;
  title: string;
  description?: string;
  executor_type: WorkflowExecutorType;
  executor_ref?: string;
  depends_on?: string[];
  input_schema?: Record<string, unknown>;
  output_schema?: Record<string, unknown>;
  position?: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface WorkflowDefinition {
  workflow_id: string;
  owner_user_id?: string;
  scope: string;
  room_id?: string;
  name: string;
  title: string;
  description?: string;
  command_name?: string;
  command_enabled: boolean;
  status: WorkflowDefinitionStatus;
  script: string;
  nodes?: WorkflowNode[];
  metadata?: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface WorkflowEvent {
  event_id: string;
  run_id: string;
  event_type: string;
  node_id?: string;
  message?: string;
  payload?: Record<string, unknown>;
  created_at: string;
}

export interface WorkflowArtifact {
  artifact_id: string;
  run_id: string;
  node_id?: string;
  kind: string;
  title: string;
  uri?: string;
  content?: string;
  created_at: string;
}

export interface WorkflowNodeRun {
  node_run_id: string;
  run_id: string;
  node_id?: string;
  node_key: string;
  attempt: number;
  status: WorkflowNodeRunStatus;
  executor_type: WorkflowExecutorType;
  executor_ref?: string;
  task_id?: string;
  session_key?: string;
  input?: Record<string, unknown>;
  output?: Record<string, unknown>;
  error?: string;
  started_at?: string | null;
  finished_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface WorkflowRun {
  run_id: string;
  workflow_id: string;
  owner_user_id?: string;
  room_id?: string;
  conversation_id?: string;
  session_key?: string;
  goal_id?: string;
  goal_task_id?: string;
  status: WorkflowRunStatus;
  input?: Record<string, unknown>;
  decision?: Record<string, unknown>;
  summary?: string;
  error?: string;
  node_runs?: WorkflowNodeRun[];
  events?: WorkflowEvent[];
  artifacts?: WorkflowArtifact[];
  started_at?: string | null;
  finished_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface WorkflowCommandPhase {
  title: string;
  detail?: string;
}

export interface WorkflowCommand {
  command_name: string;
  title: string;
  description?: string;
  when_to_use?: string;
  argument_hint?: string;
  requires_command_orchestration?: boolean;
  definition_source?: string;
  template_id?: string;
  template_title?: string;
  capabilities?: string[];
  file_path?: string;
  command_file_path?: string;
  args_template?: Record<string, unknown>;
  phases?: WorkflowCommandPhase[];
  source: string;
  workflow_id?: string;
  enabled: boolean;
}

export interface WorkflowTemplate {
  template_id: string;
  title: string;
  description?: string;
  when_to_use?: string;
  command_name?: string;
  capabilities?: string[];
  phases?: WorkflowCommandPhase[];
}

export interface WorkflowDefinitionList {
  items: WorkflowDefinition[];
}

export interface WorkflowRunList {
  items: WorkflowRun[];
}

export interface WorkflowCommandList {
  items: WorkflowCommand[];
}

export interface WorkflowTemplateList {
  items: WorkflowTemplate[];
}

export interface CreateWorkflowDefinitionInput {
  scope?: string;
  room_id?: string | null;
  name: string;
  title: string;
  description?: string;
  template_id?: string;
  command_name?: string;
  command_enabled?: boolean;
  script?: string;
  nodes?: Array<{
    node_key: string;
    title: string;
    description?: string;
    executor_type?: WorkflowExecutorType;
    executor_ref?: string;
    depends_on?: string[];
    input_schema?: Record<string, unknown>;
    output_schema?: Record<string, unknown>;
    position?: Record<string, unknown>;
  }>;
  metadata?: Record<string, unknown>;
}

export interface UpdateWorkflowDefinitionInput {
  title?: string;
  description?: string;
  command_name?: string;
  command_enabled?: boolean;
  status?: WorkflowDefinitionStatus;
  script?: string;
  metadata?: Record<string, unknown>;
}

export interface CreateWorkflowRunInput {
  room_id?: string | null;
  conversation_id?: string | null;
  session_key?: string | null;
  goal_id?: string | null;
  goal_task_id?: string | null;
  input?: Record<string, unknown>;
  decision?: Record<string, unknown>;
}

export interface ResumeWorkflowRunInput {
  reason?: string;
  checkpoint_key?: string;
  response?: unknown;
  redispatch_active?: boolean;
}

export interface ResumeWorkflowRunsInput {
  workflow_id?: string | null;
  room_id?: string | null;
  conversation_id?: string | null;
  goal_id?: string | null;
  goal_scope?: WorkflowRunGoalScope;
  limit?: number;
  reason?: string;
  redispatch_active?: boolean;
}

export interface PauseWorkflowRunInput {
  reason?: string;
}

export interface CancelWorkflowRunInput {
  reason?: string;
}

export interface RetryWorkflowNodeRunInput {
  reason?: string;
  input?: Record<string, unknown>;
}
