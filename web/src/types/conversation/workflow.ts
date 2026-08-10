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
export type WorkflowRunScriptStatus =
  | "not_started"
  | "running"
  | "yielded"
  | "waiting_for_human"
  | "failed"
  | "retrying"
  | "completed"
  | "cancelled";
export type WorkflowRunTerminalKind =
  | "script"
  | "result"
  | "dispatch"
  | "node"
  | "control";
export type WorkflowNodeRunStatus =
  | "pending"
  | "running"
  | "succeeded"
  | "failed"
  | "skipped"
  | "cancelled";
export type WorkflowExecutorType = "agent" | "workflow" | "human" | "tool" | "room";
export type WorkflowDispatchKind = "agent" | "room";
export type WorkflowDispatchStatus =
  | "planned"
  | "claimed"
  | "accepted"
  | "settled"
  | "ambiguous"
  | "failed";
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

export interface WorkflowClaudeSubagentAgentSummary {
  agent_id?: string;
  agent_type?: string;
  spawn_depth?: number;
  meta_path?: string;
  transcript_path?: string;
  transcript_size_bytes?: number;
  transcript_mod_time?: string;
  message_count?: number;
  assistant_message_count?: number;
  user_message_count?: number;
  attachment_message_count?: number;
  tool_use_event_count?: number;
  tool_use_block_count?: number;
  tool_result_block_count?: number;
  input_tokens?: number;
  output_tokens?: number;
  cache_read_input_tokens?: number;
  cache_creation_input_tokens?: number;
  first_timestamp?: string;
  last_timestamp?: string;
  stop_reasons?: Record<string, number>;
  transcript_error?: string;
}

export interface WorkflowClaudeSubagentSummary {
  directory?: string;
  agent_count?: number;
  meta_count?: number;
  transcript_count?: number;
  message_count?: number;
  assistant_message_count?: number;
  user_message_count?: number;
  attachment_message_count?: number;
  tool_use_event_count?: number;
  tool_use_block_count?: number;
  tool_result_block_count?: number;
  input_tokens?: number;
  output_tokens?: number;
  cache_read_input_tokens?: number;
  cache_creation_input_tokens?: number;
  max_spawn_depth?: number;
  first_timestamp?: string;
  last_timestamp?: string;
  agent_types?: Record<string, number>;
  agents?: WorkflowClaudeSubagentAgentSummary[];
  summarized_agent_count?: number;
  agents_truncated?: boolean;
}

export interface WorkflowClaudeTrace {
  run_id?: string;
  workflow_name?: string;
  status?: string;
  summary?: string;
  timestamp?: string;
  default_model?: string;
  script_path?: string;
  agent_count?: number;
  duration_ms?: number;
  total_tokens?: number;
  total_tool_calls?: number;
  logs_count?: number;
  subagents?: WorkflowClaudeSubagentSummary;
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
  claude_trace?: WorkflowClaudeTrace;
  created_at: string;
  updated_at: string;
}

export interface WorkflowEvent {
  event_id: string;
  run_id: string;
  event_sequence?: number;
  run_revision?: number;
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

export interface WorkflowDispatch {
  dispatch_id: string;
  run_id: string;
  node_run_id: string;
  kind: WorkflowDispatchKind;
  epoch: number;
  idempotency_key: string;
  request_fingerprint: string;
  status: WorkflowDispatchStatus;
  lease_owner?: string;
  lease_expires_at?: string | null;
  fencing_token: number;
  attempt: number;
  round_id?: string;
  user_message_id?: string;
  external_id?: string;
  redispatch_source?: string;
  receipt?: Record<string, unknown>;
  last_error?: string;
  accepted_at?: string | null;
  settled_at?: string | null;
  created_at: string;
  updated_at: string;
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
  dispatch?: WorkflowDispatch;
  started_at?: string | null;
  finished_at?: string | null;
  created_at: string;
  updated_at: string;
}

export interface WorkflowRunProgress {
  node_count: number;
  node_run_count: number;
  pending_node_count: number;
  running_node_count: number;
  active_node_count: number;
  succeeded_node_count: number;
  completed_node_count: number;
  failed_node_count: number;
  skipped_node_count: number;
  cancelled_node_count: number;
  retryable_node_count: number;
}

export interface WorkflowRunSuggestedAction {
  action: string;
  tool?: string;
  priority: number;
  kind?: string;
  reason?: string;
  args?: Record<string, unknown>;
  node_run_id?: string;
  node_key?: string;
  status?: string;
  checkpoint_key?: string;
  checkpoint?: string;
  phase?: string;
  response_schema?: Record<string, unknown>;
  response_fields?: WorkflowRunSuggestedResponseField[];
  agent_type?: string;
  active_node_run_ids?: string[];
  node_run_ids?: string[];
  node_contexts?: WorkflowRunSuggestedNodeContext[];
}

export interface WorkflowRunSuggestedResponseField {
  key?: string;
  type?: string;
  required?: boolean;
  title?: string;
  description?: string;
  enum?: string[];
}

export interface WorkflowRunSuggestedNodeContext {
  node_run_id?: string;
  node_key?: string;
  status?: string;
  phase?: string;
  agent_type?: string;
}

export interface WorkflowRunRecovery {
  state?: string;
  next_action?: string;
  can_resume: boolean;
  can_retry: boolean;
  can_redispatch_active: boolean;
  can_pause: boolean;
  can_cancel: boolean;
  active_node_run_ids?: string[];
  redispatch_active_node_run_ids?: string[];
  retryable_node_run_ids?: string[];
  waiting_human_checkpoint?: Record<string, unknown>;
  suggested_actions?: WorkflowRunSuggestedAction[];
}

export interface WorkflowRunCompletedResult {
  call_key: string;
  node_run_id?: string;
  node_key?: string;
  status: WorkflowNodeRunStatus;
  executor_type?: WorkflowExecutorType;
  attempt?: number;
  value?: unknown;
  error?: string;
}

export interface WorkflowRunProvenance {
  workflow_id?: string;
  name?: string;
  title?: string;
  command_name?: string;
  definition_source?: string;
  file_source_type?: string;
  file_path?: string;
  trace_path?: string;
  source_script_path?: string;
  script_path?: string;
  template_id?: string;
  template_title?: string;
  capabilities?: string[];
  phases?: WorkflowCommandPhase[];
  claude_trace?: WorkflowClaudeTrace;
  subagent_count?: number;
  transcript_count?: number;
  tool_use_event_count?: number;
}

export interface WorkflowRunScriptFailure {
  error: string;
  state?: Record<string, unknown>;
  state_captured: boolean;
  event_id: string;
  attempt: number;
  failed_at: string;
}

export interface WorkflowRunScriptSnapshot {
  status: WorkflowRunScriptStatus;
  attempt: number;
  state?: Record<string, unknown>;
  state_captured: boolean;
  failure?: WorkflowRunScriptFailure;
}

export interface WorkflowRunHumanCheckpointSnapshot {
  key: string;
  details?: Record<string, unknown>;
}

export interface WorkflowRunFinalResultSnapshot {
  value: unknown;
  event_id: string;
  completed_at: string;
}

export interface WorkflowRunTerminalSnapshot {
  status: WorkflowRunStatus;
  kind: WorkflowRunTerminalKind;
  event_id?: string;
  message?: string;
  occurred_at: string;
}

export interface WorkflowRunExecutionSnapshot {
  version: number;
  script: WorkflowRunScriptSnapshot;
  latest_phase?: string;
  waiting_human_checkpoints?: WorkflowRunHumanCheckpointSnapshot[];
  final_result?: WorkflowRunFinalResultSnapshot;
  terminal?: WorkflowRunTerminalSnapshot;
  last_event_id?: string;
  last_event_sequence: number;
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
  revision?: number;
  last_event_sequence?: number;
  execution?: WorkflowRunExecutionSnapshot;
  state?: Record<string, unknown> | null;
  latest_phase?: string;
  progress?: WorkflowRunProgress;
  recovery?: WorkflowRunRecovery;
  workflow_provenance?: WorkflowRunProvenance;
  completed_results?: Record<string, WorkflowRunCompletedResult>;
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

export interface WorkflowTemplateRuntimeHelper {
  name: string;
  signature?: string;
  description?: string;
  recovery_behavior?: string;
}

export interface WorkflowTemplateRecoveryRule {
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
  runtime_helpers?: WorkflowTemplateRuntimeHelper[];
  recovery_rules?: WorkflowTemplateRecoveryRule[];
  claude_trace?: WorkflowClaudeTrace;
  source: string;
  workflow_id?: string;
  enabled: boolean;
}

export interface RecommendWorkflowInput {
  room_id?: string | null;
  conversation_id?: string | null;
  session_key?: string | null;
  goal_id?: string | null;
  task: string;
  capabilities?: string[];
  limit?: number;
}

export interface WorkflowRecommendationList {
  domain: string;
  action: string;
  task: string;
  scope: WorkflowRecommendationScope;
  decision_guidance: WorkflowRecommendationDecisionGuidance;
  requested_capabilities: string[];
  inferred_capabilities: string[];
  items: WorkflowRecommendation[];
  run_preflight?: WorkflowRecommendationRunPreflight;
  current_goal_run_preflight?: WorkflowRecommendationRunPreflight;
  fallback?: WorkflowRecommendationFallback;
}

export interface WorkflowRecommendationScope {
  room_id?: string;
  conversation_id?: string;
  session_key?: string;
  goal_id?: string;
}

export interface WorkflowRecommendationDecisionGuidance {
  use_workflow_when: string[];
  avoid_workflow_when: string[];
  selection_flow: string[];
}

export interface WorkflowRecommendation {
  name: string;
  title: string;
  description?: string;
  workflow_id: string;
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
  claude_trace?: WorkflowClaudeTrace;
  match: WorkflowRecommendationMatch;
  suggested_next_tools: WorkflowRecommendationNextTool[];
  existing_runs?: WorkflowRecommendationRunSummary[];
  existing_run_goal_scope?: WorkflowRunGoalScope;
  current_goal_runs?: WorkflowRecommendationRunSummary[];
  existing_run_guidance?: string;
}

export interface WorkflowRecommendationMatch {
  score: number;
  confidence: string;
  reasons: string[];
  matched_capabilities: string[];
  matched_terms: string[];
}

export interface WorkflowRecommendationNextTool {
  name: string;
  args?: Record<string, unknown>;
  reason?: string;
  argument_hint?: string;
  args_template?: Record<string, unknown>;
  requires_command_orchestration?: boolean;
}

export interface WorkflowRecommendationRunPreflight {
  goal_scope: WorkflowRunGoalScope;
  count: number;
  items: WorkflowRecommendationRunSummary[];
  guidance: string;
}

export interface WorkflowRecommendationRunSummary {
  run_id: string;
  workflow_id: string;
  status: WorkflowRunStatus;
  trigger?: string;
  command_name?: string;
  goal_id?: string;
  latest_phase?: string;
  progress?: WorkflowRunProgress;
  retryable_node_runs?: WorkflowNodeRun[];
  active_node_run_ids?: string[];
  recovery?: WorkflowRunRecovery;
  created_at: string;
  updated_at: string;
}

export interface WorkflowRecommendationFallback {
  reason: string;
  suggested_next_tools: WorkflowRecommendationNextTool[];
}

export interface WorkflowTemplate {
  template_id: string;
  title: string;
  description?: string;
  when_to_use?: string;
  command_name?: string;
  capabilities?: string[];
  phases?: WorkflowCommandPhase[];
  runtime_helpers?: WorkflowTemplateRuntimeHelper[];
  recovery_rules?: WorkflowTemplateRecoveryRule[];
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
  script_path?: string | null;
  resume_from_run_id?: string | null;
  input?: Record<string, unknown>;
  decision?: Record<string, unknown>;
}

export interface ResumeWorkflowRunInput {
  reason?: string;
  checkpoint_key?: string;
  response?: unknown;
  redispatch_active?: boolean;
  retry_failed_script?: boolean;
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
