/**
 * INPUT: Current Room/conversation identity and Workflow HTTP/realtime resources.
 * OUTPUT: Definition editor, run controls, node attempts, artifacts, and event timeline.
 * POS: Room auxiliary Workflow orchestration surface.
 */

"use client";

import { ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  AlertCircle,
  ArrowRight,
  Ban,
  Bot,
  CheckCircle2,
  CircleDot,
  Code2,
  Command,
  FileText,
  GitBranch,
  LayoutTemplate,
  LoaderCircle,
  PauseCircle,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  Save,
  UserCheck,
  Workflow,
  Wrench,
  X,
} from "lucide-react";
import type { LucideIcon } from "lucide-react";

import { getCurrentGoalApi } from "@/lib/api/conversation/goal-api";
import {
  WORKFLOW_FOCUS_RUN_EVENT,
  WORKFLOW_MUTATED_EVENT,
  cancelWorkflowRunApi,
  consumePendingWorkflowRunFocus,
  createWorkflowApi,
  createWorkflowRunWithCurrentGoalApi,
  listWorkflowCommandsApi,
  listWorkflowRunsApi,
  listWorkflowTemplatesApi,
  pauseWorkflowRunApi,
  listWorkflowsApi,
  resumeActiveWorkflowRunsApi,
  resumeWorkflowRunApi,
  retryWorkflowNodeRunApi,
  updateWorkflowApi,
  type WorkflowRunFocusRequest,
} from "@/lib/api/conversation/workflow-api";
import { buildRoomSharedSessionKey } from "@/lib/conversation/session-key";
import { formatTokens } from "@/lib/format/token-count";
import { formatRelativeTime } from "@/lib/format/relative-time";
import { getDesktopWebsocketProtocols } from "@/config/desktop-runtime";
import { getAgentWsUrl } from "@/config/runtime-endpoints";
import { useAppEventSubscription, useWebSocket } from "@/lib/websocket";
import { useI18n } from "@/shared/i18n/i18n-context";
import { cn } from "@/shared/ui/class-name";
import { WorkspaceSurfaceToolbarAction } from "@/shared/ui/workspace/surface/workspace-surface-toolbar-action";
import { WorkspaceSurfaceView } from "@/shared/ui/workspace/surface/workspace-surface-view";
import {
  isWorkflowRunActive,
  workflowRunCanCancelFromSurface,
  workflowRunCanPauseFromSurface,
  workflowRunCanRedispatchActiveFromSurface,
  workflowRunCanResumeFromSurface,
  workflowRunHasRecoveryActionsFromSurface,
  workflowRunProgressFromSurface,
  workflowRunRecoveryRequestFromSurface,
} from "./room-workflow-recovery-model";
import { workflowEventDetails } from "./room-workflow-event-model";
import {
  workflowRunFocusMatchesContext,
  workflowRunsWithFocusedFirst,
} from "./room-workflow-focus-model";
import {
  workflowRunLaunchDecisionRows,
  type WorkflowLaunchDecisionRow,
} from "./room-workflow-decision-model";
import {
  updateWorkflowHumanCheckpointResponseDraft,
  validateWorkflowHumanCheckpointResponseDraft,
  workflowHumanCheckpointFromRun,
  workflowHumanCheckpointResponseInputFromDraft,
  workflowHumanCheckpointResponseFields,
  workflowHumanCheckpointResponseFieldValue,
  type WorkflowHumanCheckpointResponseIssue,
  type WorkflowHumanCheckpointResponseField,
  type WorkflowHumanCheckpointResponseInput,
  type WorkflowHumanCheckpointSurface,
} from "./room-workflow-human-checkpoint-model";
import {
  workflowCommandCenterMetrics,
  workflowRuntimeContractFromDefinition,
  type WorkflowCommandCenterMetric,
  type WorkflowRuntimeContract,
} from "./room-workflow-command-center-model";
import {
  workflowCompletedResultRows,
  type WorkflowCompletedResultRow,
} from "./room-workflow-completed-result-model";
import {
  workflowNodeRunField as workflow_node_run_field,
  workflowNodeRunFlag as workflow_node_run_flag,
} from "./room-workflow-node-run-model";
import { workflowRunStateRows, type WorkflowRunStateRow } from "./room-workflow-state-model";
import type {
  UpdateWorkflowDefinitionInput,
  WorkflowEvent,
  WorkflowCommand,
  WorkflowClaudeTrace,
  WorkflowDefinition,
  WorkflowArtifact,
  WorkflowNode,
  WorkflowNodeRun,
  WorkflowRunGoalScope,
  WorkflowRunProvenance,
  WorkflowRun,
  WorkflowRunStatus,
  WorkflowTemplate,
} from "@/types/conversation/workflow";
import type { EventMessage } from "@/types/generated/protocol";

const WORKFLOW_ACTIVE_REFRESH_INTERVAL_MS = 3000;
const WORKFLOW_GOAL_EVENT_TYPES = new Set<string>([
  "goal_created",
  "goal_updated",
  "goal_status_changed",
  "goal_progress",
  "goal_continuation",
  "goal_cleared",
]);

interface RoomWorkflowSurfaceProps {
  roomId: string | null;
  conversationId: string | null;
  headerAction?: ReactNode;
}

export function RoomWorkflowSurface({
  roomId,
  conversationId,
  headerAction,
}: RoomWorkflowSurfaceProps) {
  const { t } = useI18n();
  const [definitions, set_definitions] = useState<WorkflowDefinition[]>([]);
  const [runs, set_runs] = useState<WorkflowRun[]>([]);
  const [commands, set_commands] = useState<WorkflowCommand[]>([]);
  const [templates, set_templates] = useState<WorkflowTemplate[]>([]);
  const [selected_template_id, set_selected_template_id] = useState<string>("room-dag");
  const [selected_workflow_id, set_selected_workflow_id] = useState<string | null>(null);
  const [focused_run_id, set_focused_run_id] = useState<string | null>(null);
  const [is_loading, set_is_loading] = useState(false);
  const [is_creating, set_is_creating] = useState(false);
  const [running_workflow_id, set_running_workflow_id] = useState<string | null>(null);
  const [updating_workflow_id, set_updating_workflow_id] = useState<string | null>(null);
  const [resuming_run_id, set_resuming_run_id] = useState<string | null>(null);
  const [redispatching_active_run_id, set_redispatching_active_run_id] = useState<string | null>(null);
  const [pausing_run_id, set_pausing_run_id] = useState<string | null>(null);
  const [cancelling_run_id, set_cancelling_run_id] = useState<string | null>(null);
  const [retrying_node_run_id, set_retrying_node_run_id] = useState<string | null>(null);
  const [human_checkpoint_response_drafts, set_human_checkpoint_response_drafts] = useState<Record<string, string>>({});
  const [error_message, set_error_message] = useState<string | null>(null);
  const resume_scan_key_ref = useRef<string | null>(null);
  const ws_url = getAgentWsUrl();
  const room_session_key = useMemo(
    () => (conversationId ? buildRoomSharedSessionKey(conversationId) : null),
    [conversationId],
  );

  const selected_definition = useMemo(() => {
    if (selected_workflow_id) {
      const selected = definitions.find((item) => item.workflow_id === selected_workflow_id);
      if (selected) {
        return selected;
      }
    }
    return definitions[0] ?? null;
  }, [definitions, selected_workflow_id]);

  const selected_runs = useMemo(() => {
    if (!selected_definition) {
      return [];
    }
    return runs.filter((run) => run.workflow_id === selected_definition.workflow_id);
  }, [runs, selected_definition]);

  const has_active_runs = useMemo(() => runs.some(isWorkflowRunActive), [runs]);
  const selected_template = useMemo(() => (
    templates.find((template) => template.template_id === selected_template_id) ?? templates[0] ?? null
  ), [selected_template_id, templates]);

  const reload = useCallback(async (options?: { silent?: boolean; resumeActive?: boolean }) => {
    if (!options?.silent) {
      set_is_loading(true);
      set_error_message(null);
    }
    let resume_error: unknown = null;
    try {
      const goal_scope = await workflow_run_goal_scope(room_session_key);
      const resume_scan_key = workflow_resume_scan_key(roomId, conversationId, goal_scope);
      if (
        options?.resumeActive &&
        roomId &&
        conversationId &&
        resume_scan_key_ref.current !== resume_scan_key
      ) {
        resume_scan_key_ref.current = resume_scan_key;
        try {
          await resumeActiveWorkflowRunsApi({
            room_id: roomId,
            conversation_id: conversationId,
            goal_id: goal_scope.goal_id,
            goal_scope: goal_scope.goal_scope,
            limit: 30,
            reason: "Room workflow surface recovery scan.",
          });
        } catch (error) {
          resume_error = error;
        }
      }
      const [definition_list, run_list, command_list, template_list] = await Promise.all([
        listWorkflowsApi({ room_id: roomId }),
        listWorkflowRunsApi({
          room_id: roomId,
          conversation_id: conversationId,
          goal_id: goal_scope.goal_id,
          goal_scope: goal_scope.goal_scope,
          limit: 30,
        }),
        listWorkflowCommandsApi({ room_id: roomId }),
        listWorkflowTemplatesApi(),
      ]);
      set_definitions(definition_list.items);
      set_runs(run_list.items);
      set_commands(command_list.items);
      set_templates(template_list.items);
      set_selected_template_id((current) => {
        if (current && template_list.items.some((item) => item.template_id === current)) {
          return current;
        }
        return template_list.items[0]?.template_id ?? "room-dag";
      });
      set_selected_workflow_id((current) => {
        if (current && definition_list.items.some((item) => item.workflow_id === current)) {
          return current;
        }
        return definition_list.items[0]?.workflow_id ?? null;
      });
      if (resume_error && !options?.silent) {
        set_error_message(resume_error instanceof Error ? resume_error.message : t("common.request_failed"));
      }
    } catch (error) {
      if (!options?.silent) {
        set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      }
    } finally {
      if (!options?.silent) {
        set_is_loading(false);
      }
    }
  }, [conversationId, roomId, room_session_key, t]);

  const apply_workflow_run_focus = useCallback((detail: WorkflowRunFocusRequest | null) => {
    if (!detail) {
      return;
    }
    if (!workflowRunFocusMatchesContext(detail, {
      conversation_id: conversationId,
      room_id: roomId,
    })) {
      return;
    }
    const run_id = detail.run_id.trim();
    if (!run_id) {
      return;
    }
    set_focused_run_id(run_id);
    const workflow_id = detail.workflow_id?.trim();
    if (workflow_id) {
      set_selected_workflow_id(workflow_id);
    }
    void reload({ silent: true });
  }, [conversationId, reload, roomId]);

  const handle_realtime_message = useCallback((raw_message: unknown) => {
    const event = raw_message as EventMessage;
    if (event.event_type === "workflow_changed") {
      if (!workflow_event_matches_room(event, roomId, conversationId)) {
        return;
      }
      if (typeof document !== "undefined" && document.visibilityState !== "visible") {
        return;
      }
      void reload({ silent: true });
      return;
    }
    if (!workflow_goal_event_matches_session(event, room_session_key)) {
      return;
    }
    if (typeof document !== "undefined" && document.visibilityState !== "visible") {
      return;
    }
    void reload({ silent: true, resumeActive: true });
  }, [conversationId, reload, roomId, room_session_key]);

  const { send: ws_send, state: ws_state } = useWebSocket({
    url: ws_url,
    protocols: getDesktopWebsocketProtocols(),
    autoConnect: true,
    reconnect: true,
    heartbeatInterval: 30000,
    onMessage: handle_realtime_message,
  });

  useAppEventSubscription(ws_send, ws_state);

  useEffect(() => {
    void reload({ resumeActive: Boolean(roomId && conversationId) });
  }, [conversationId, reload, roomId]);

  useEffect(() => {
    apply_workflow_run_focus(consumePendingWorkflowRunFocus({
      conversation_id: conversationId,
      room_id: roomId,
    }));
  }, [apply_workflow_run_focus, conversationId, roomId]);

  useEffect(() => {
    if (typeof window === "undefined") {
      return;
    }
    const handle_workflow_focus_run = (event: Event) => {
      apply_workflow_run_focus((event as CustomEvent<WorkflowRunFocusRequest>).detail ?? null);
    };
    window.addEventListener(WORKFLOW_FOCUS_RUN_EVENT, handle_workflow_focus_run);
    return () => window.removeEventListener(WORKFLOW_FOCUS_RUN_EVENT, handle_workflow_focus_run);
  }, [apply_workflow_run_focus]);

  useEffect(() => {
    if (typeof window === "undefined") {
      return;
    }
    const handle_workflow_mutated = (event: Event) => {
      const detail = (event as CustomEvent<Record<string, unknown>>).detail ?? {};
      const event_room_id = typeof detail.room_id === "string" ? detail.room_id : null;
      const event_conversation_id = typeof detail.conversation_id === "string" ? detail.conversation_id : null;
      if (event_room_id && roomId && event_room_id !== roomId) {
        return;
      }
      if (event_conversation_id && conversationId && event_conversation_id !== conversationId) {
        return;
      }
      void reload({ silent: true });
    };
    window.addEventListener(WORKFLOW_MUTATED_EVENT, handle_workflow_mutated);
    return () => window.removeEventListener(WORKFLOW_MUTATED_EVENT, handle_workflow_mutated);
  }, [conversationId, reload, roomId]);

  useEffect(() => {
    if (!focused_run_id) {
      return;
    }
    const focused_run = runs.find((run) => run.run_id === focused_run_id);
    if (!focused_run || focused_run.workflow_id === selected_workflow_id) {
      return;
    }
    set_selected_workflow_id(focused_run.workflow_id);
  }, [focused_run_id, runs, selected_workflow_id]);

  useEffect(() => {
    if (!has_active_runs || typeof window === "undefined" || ws_state === "connected") {
      return;
    }
    const interval_id = window.setInterval(() => {
      if (document.visibilityState !== "visible") {
        return;
      }
      void reload({ silent: true });
    }, WORKFLOW_ACTIVE_REFRESH_INTERVAL_MS);
    return () => window.clearInterval(interval_id);
  }, [has_active_runs, reload, ws_state]);

  const handle_create_workflow = async () => {
    if (!roomId) {
      set_error_message(t("room.workflow_room_required"));
      return;
    }
    set_is_creating(true);
    set_error_message(null);
    try {
      const suffix = Date.now().toString(36).slice(-5);
      const template = selected_template;
      const command_prefix = workflow_template_command_prefix(template);
      const created = await createWorkflowApi({
        scope: "room",
        room_id: roomId,
        name: `${command_prefix}-${suffix}`,
        title: template?.title ?? t("room.workflow_default_title"),
        description: template?.description ?? t("room.workflow_default_description"),
        template_id: template?.template_id,
        command_name: `${command_prefix}-${suffix}`,
        command_enabled: true,
      });
      await reload();
      set_selected_workflow_id(created.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
    } finally {
      set_is_creating(false);
    }
  };

  const handle_run_workflow = async (workflow: WorkflowDefinition) => {
    set_running_workflow_id(workflow.workflow_id);
    set_error_message(null);
    try {
      await createWorkflowRunWithCurrentGoalApi(workflow.workflow_id, {
        room_id: roomId,
        conversation_id: conversationId,
        session_key: room_session_key,
        input: {
          trigger: "room_workflow_surface",
        },
      });
      await reload();
      set_selected_workflow_id(workflow.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
    } finally {
      set_running_workflow_id(null);
    }
  };

  const handle_update_workflow = async (
    workflow: WorkflowDefinition,
    input: UpdateWorkflowDefinitionInput,
  ) => {
    set_updating_workflow_id(workflow.workflow_id);
    set_error_message(null);
    try {
      const updated = await updateWorkflowApi(workflow.workflow_id, input);
      await reload();
      set_selected_workflow_id(updated.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
      throw error;
    } finally {
      set_updating_workflow_id(null);
    }
  };

  const handle_retry_node_run = async (run: WorkflowRun, node_run: WorkflowNodeRun) => {
    const recovery_request = workflowRunRecoveryRequestFromSurface(run, "retry", node_run);
    if (!recovery_request) {
      set_error_message(t("common.request_failed"));
      return;
    }
    set_retrying_node_run_id(recovery_request.nodeRunId);
    set_error_message(null);
    try {
      await retryWorkflowNodeRunApi(recovery_request.runId, recovery_request.nodeRunId, {
        input: recovery_request.input,
        reason: recovery_request.reason,
      });
      await reload();
      set_selected_workflow_id(run.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
    } finally {
      set_retrying_node_run_id(null);
    }
  };

  const handle_human_checkpoint_response_change = (run_id: string, value: string) => {
    set_human_checkpoint_response_drafts((current) => {
      if (current[run_id] === value) {
        return current;
      }
      return { ...current, [run_id]: value };
    });
  };

  const handle_human_checkpoint_response_invalid = (issues: WorkflowHumanCheckpointResponseIssue[]) => {
    const fields = issues.map((issue) => issue.title).filter((title) => title.trim()).join(", ");
    set_error_message(t("room.workflow_human_response_invalid", { fields }));
  };

  const handle_resume_run = async (
    run: WorkflowRun,
    response_input?: WorkflowHumanCheckpointResponseInput,
  ) => {
    const recovery_request = workflowRunRecoveryRequestFromSurface(run, "resume");
    if (!recovery_request) {
      set_error_message(t("common.request_failed"));
      return;
    }
    set_resuming_run_id(recovery_request.runId);
    set_error_message(null);
    try {
      const response = response_input?.hasResponse ? response_input.response : recovery_request.response;
      await resumeWorkflowRunApi(recovery_request.runId, {
        checkpoint_key: recovery_request.checkpointKey,
        reason: recovery_request.reason,
        retry_failed_script: recovery_request.retryFailedScript,
        ...(response === undefined ? {} : { response }),
      });
      set_human_checkpoint_response_drafts((current) => {
        if (!Object.prototype.hasOwnProperty.call(current, run.run_id)) {
          return current;
        }
        const next = { ...current };
        delete next[run.run_id];
        return next;
      });
      await reload();
      set_selected_workflow_id(run.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
    } finally {
      set_resuming_run_id(null);
    }
  };

  const handle_redispatch_active_run = async (run: WorkflowRun) => {
    const recovery_request = workflowRunRecoveryRequestFromSurface(run, "redispatch_active");
    if (!recovery_request) {
      set_error_message(t("common.request_failed"));
      return;
    }
    set_redispatching_active_run_id(recovery_request.runId);
    set_error_message(null);
    try {
      await resumeWorkflowRunApi(recovery_request.runId, {
        reason: recovery_request.reason,
        redispatch_active: recovery_request.redispatchActive,
      });
      await reload();
      set_selected_workflow_id(run.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
    } finally {
      set_redispatching_active_run_id(null);
    }
  };

  const handle_pause_run = async (run: WorkflowRun) => {
    const recovery_request = workflowRunRecoveryRequestFromSurface(run, "pause");
    if (!recovery_request) {
      set_error_message(t("common.request_failed"));
      return;
    }
    set_pausing_run_id(recovery_request.runId);
    set_error_message(null);
    try {
      await pauseWorkflowRunApi(recovery_request.runId, {
        reason: recovery_request.reason,
      });
      await reload();
      set_selected_workflow_id(run.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
    } finally {
      set_pausing_run_id(null);
    }
  };

  const handle_cancel_run = async (run: WorkflowRun) => {
    const recovery_request = workflowRunRecoveryRequestFromSurface(run, "cancel");
    if (!recovery_request) {
      set_error_message(t("common.request_failed"));
      return;
    }
    set_cancelling_run_id(recovery_request.runId);
    set_error_message(null);
    try {
      await cancelWorkflowRunApi(recovery_request.runId, {
        reason: recovery_request.reason,
      });
      await reload();
      set_selected_workflow_id(run.workflow_id);
    } catch (error) {
      set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      await reload();
    } finally {
      set_cancelling_run_id(null);
    }
  };

  const action = (
    <div className="flex items-center gap-3">
      {headerAction}
      <WorkspaceSurfaceToolbarAction
        ariaLabel={t("room.workflow_refresh")}
        disabled={is_loading}
        onClick={() => void reload({ resumeActive: true })}
        title={t("room.workflow_refresh")}
      >
        <RefreshCw className={cn("h-3.5 w-3.5", is_loading && "animate-spin")} />
        <span className="hidden xl:inline">{t("room.workflow_refresh")}</span>
      </WorkspaceSurfaceToolbarAction>
      <WorkspaceSurfaceToolbarAction
        ariaLabel={t("room.workflow_new")}
        disabled={is_creating}
        onClick={() => void handle_create_workflow()}
        title={t("room.workflow_new")}
        tone="primary"
      >
        {is_creating ? (
          <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
        ) : (
          <Plus className="h-3.5 w-3.5" />
        )}
        {t("room.workflow_new")}
      </WorkspaceSurfaceToolbarAction>
    </div>
  );

  return (
    <WorkspaceSurfaceView
      bodyClassName="px-3 py-3 sm:px-4 xl:px-5"
      bodyScrollable={false}
      contentClassName="flex h-full min-h-0 min-w-0 gap-4"
      header={{ action, kind: "page" }}
      maxWidthClassName="max-w-none"
      title={t("room.workflows_title")}
    >
      <aside className="flex w-[290px] min-w-[250px] shrink-0 flex-col border-r border-(--divider-subtle-color) pr-4">
        <div className="flex min-h-0 flex-1 flex-col">
          <div className="mb-2 flex items-center justify-between gap-2">
            <div className="inline-flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
              <Workflow className="h-3.5 w-3.5 text-[var(--accent)]" />
              {t("room.workflow_definitions")}
            </div>
            <span className="text-[11px] text-(--text-soft)">{definitions.length}</span>
          </div>
          <div className="soft-scrollbar min-h-0 flex-1 space-y-2 overflow-y-auto pr-1">
            {definitions.length > 0 ? (
              definitions.map((definition) => (
                <WorkflowDefinitionItem
                  definition={definition}
                  isActive={selected_definition?.workflow_id === definition.workflow_id}
                  key={definition.workflow_id}
                  onSelect={() => set_selected_workflow_id(definition.workflow_id)}
                />
              ))
            ) : (
              <EmptyWorkflowList isLoading={is_loading} />
            )}
          </div>
        </div>

        <div className="mt-4 border-t border-(--divider-subtle-color) pt-3">
          <div className="mb-2 inline-flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
            <LayoutTemplate className="h-3.5 w-3.5 text-(--icon-muted)" />
            {t("room.workflow_templates")}
          </div>
          <WorkflowTemplatePicker
            onSelect={set_selected_template_id}
            selectedTemplateId={selected_template?.template_id ?? selected_template_id}
            templates={templates}
          />
        </div>

        <div className="mt-4 border-t border-(--divider-subtle-color) pt-3">
          <div className="mb-2 inline-flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
            <Command className="h-3.5 w-3.5 text-(--icon-muted)" />
            {t("room.workflow_commands")}
          </div>
          <div className="space-y-1.5">
            {commands.slice(0, 6).map((command) => (
              <WorkflowCommandItem
                command={command}
                key={`${command.source}:${command.command_name}`}
              />
            ))}
          </div>
        </div>
      </aside>

      <section className="soft-scrollbar min-h-0 min-w-0 flex-1 overflow-y-auto pr-1">
        {error_message ? (
          <div className="mb-3 flex items-center gap-2 rounded-[8px] border border-[color:color-mix(in_srgb,#d97757_42%,var(--divider-subtle-color)_58%)] bg-[color:color-mix(in_srgb,#d97757_9%,var(--surface-panel-background)_91%)] px-3 py-2 text-[12px] text-(--text-strong)">
            <AlertCircle className="h-3.5 w-3.5 shrink-0 text-[#d97757]" />
            <span className="min-w-0 truncate">{error_message}</span>
          </div>
        ) : null}

        {selected_definition ? (
          <WorkflowDetail
            definition={selected_definition}
            isRunning={running_workflow_id === selected_definition.workflow_id}
            isUpdating={updating_workflow_id === selected_definition.workflow_id}
            relatedRuns={runs}
            onRun={() => void handle_run_workflow(selected_definition)}
            onUpdate={(input) => handle_update_workflow(selected_definition, input)}
            onResumeRun={(run, response_input) => void handle_resume_run(run, response_input)}
            humanCheckpointResponseDrafts={human_checkpoint_response_drafts}
            onHumanCheckpointResponseChange={handle_human_checkpoint_response_change}
            onHumanCheckpointResponseInvalid={handle_human_checkpoint_response_invalid}
            onPauseRun={(run) => void handle_pause_run(run)}
            onCancelRun={(run) => void handle_cancel_run(run)}
            onRedispatchActiveRun={(run) => void handle_redispatch_active_run(run)}
            onRetryNodeRun={(run, node_run) => void handle_retry_node_run(run, node_run)}
            resumingRunId={resuming_run_id}
            redispatchingActiveRunId={redispatching_active_run_id}
            pausingRunId={pausing_run_id}
            cancellingRunId={cancelling_run_id}
            retryingNodeRunId={retrying_node_run_id}
            focusedRunId={focused_run_id}
            runs={selected_runs}
          />
        ) : (
          <WorkflowEmptyState
            isCreating={is_creating}
            onCreate={() => void handle_create_workflow()}
          />
        )}
      </section>
    </WorkspaceSurfaceView>
  );
}

function WorkflowTemplatePicker({
  templates,
  selectedTemplateId,
  onSelect,
}: {
  templates: WorkflowTemplate[];
  selectedTemplateId: string;
  onSelect: (templateId: string) => void;
}) {
  const { t } = useI18n();
  if (templates.length === 0) {
    return (
      <div className="rounded-[8px] border border-dashed border-(--divider-subtle-color) px-3 py-4 text-center text-[11px] text-(--text-soft)">
        {t("common.loading")}
      </div>
    );
  }
  return (
    <div className="space-y-1.5">
      {templates.map((template) => {
        const isActive = template.template_id === selectedTemplateId;
        const capabilities = template.capabilities ?? [];
        const helper_names = workflow_template_helper_names(template);
        const recovery_rule_count = template.recovery_rules?.length ?? 0;
        return (
          <button
            className={cn(
              "w-full rounded-[8px] border px-2.5 py-2 text-left transition duration-(--motion-duration-fast) ease-out",
              isActive
                ? "border-[color:color-mix(in_srgb,#6a9bcc_46%,var(--divider-subtle-color)_54%)] bg-[color:color-mix(in_srgb,#6a9bcc_9%,transparent)]"
                : "border-(--divider-subtle-color) bg-transparent hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background)",
            )}
            key={template.template_id}
            onClick={() => onSelect(template.template_id)}
            title={workflow_template_title(template)}
            type="button"
          >
            <div className="flex min-w-0 items-center justify-between gap-2">
              <span className="truncate text-[12px] font-semibold text-(--text-strong)">
                {template.title}
              </span>
              {isActive ? (
                <span className="shrink-0 rounded-[5px] bg-[color:color-mix(in_srgb,#6a9bcc_16%,transparent)] px-1.5 py-0.5 text-[9.5px] font-semibold uppercase text-(--text-default)">
                  {t("room.workflow_template_selected")}
                </span>
              ) : null}
            </div>
            {template.description ? (
              <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-(--text-soft)">
                {template.description}
              </p>
            ) : null}
            {capabilities.length > 0 ? (
              <WorkflowCapabilityStrip capabilities={capabilities.slice(0, 5)} />
            ) : null}
            {helper_names.length > 0 ? (
              <div className="mt-1 min-w-0 truncate text-[10px] leading-4 text-(--text-soft)">
                <span className="font-semibold text-(--text-default)">{t("room.workflow_runtime_helpers")}: </span>
                {helper_names.slice(0, 5).join(" · ")}
              </div>
            ) : null}
            {recovery_rule_count > 0 ? (
              <div className="mt-0.5 text-[10px] leading-4 text-(--text-soft)">
                <span className="font-semibold text-(--text-default)">{t("room.workflow_recovery_rules")}: </span>
                {recovery_rule_count}
              </div>
            ) : null}
          </button>
        );
      })}
    </div>
  );
}

function WorkflowCommandItem({ command }: { command: WorkflowCommand }) {
  const { t } = useI18n();
  const description = workflow_command_description(command);
  const argument_hint = command.argument_hint?.trim() ?? "";
  return (
    <div
      className="min-w-0 rounded-[7px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2.5 py-1.5"
      title={workflow_command_title(command, description, argument_hint)}
    >
      <div className="flex min-w-0 items-center justify-between gap-2">
        <code className="truncate text-[11px] font-semibold text-(--text-strong)">/{command.command_name}</code>
        <span className="flex shrink-0 items-center gap-1">
          {command.requires_command_orchestration ? (
            <span className="rounded-[5px] bg-[color:color-mix(in_srgb,#d97757_10%,transparent)] px-1.5 py-0.5 text-[10px] font-semibold text-[#b65f3b]">
              {t("room.workflow_command_orchestrated")}
            </span>
          ) : null}
          <span className="text-[10px] text-(--text-soft)">{command.source}</span>
        </span>
      </div>
      {argument_hint ? (
        <code className="mt-1 block truncate text-[10.5px] text-(--text-soft)">
          {argument_hint}
        </code>
      ) : null}
      {description ? (
        <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-(--text-soft)">
          {description}
        </p>
      ) : null}
      {command.capabilities?.length ? (
        <WorkflowCapabilityStrip capabilities={command.capabilities.slice(0, 5)} />
      ) : null}
    </div>
  );
}

function WorkflowDefinitionItem({
  definition,
  isActive,
  onSelect,
}: {
  definition: WorkflowDefinition;
  isActive: boolean;
  onSelect: () => void;
}) {
  const { t } = useI18n();
  const source = workflow_definition_source(definition, {
    file: t("room.workflow_source_file"),
    saved: t("room.workflow_source_saved"),
  });
  const template_label = workflow_metadata_string(definition, "template_title");
  const capabilities = workflow_definition_capabilities(definition);
  const command_warning = workflow_definition_command_warning(definition, (command) =>
    t("room.workflow_command_conflict", { command }),
  );
  return (
    <button
      className={cn(
        "w-full rounded-[8px] border px-3 py-2.5 text-left transition duration-(--motion-duration-fast) ease-out",
        isActive
          ? "border-[color:color-mix(in_srgb,#d97757_48%,var(--divider-subtle-color)_52%)] bg-[color:color-mix(in_srgb,#faf9f5_74%,var(--surface-panel-background)_26%)]"
          : "border-(--divider-subtle-color) bg-transparent hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background)",
      )}
      onClick={onSelect}
      type="button"
    >
      <div className="flex min-w-0 items-center justify-between gap-2">
        <span className="truncate text-[13px] font-semibold text-(--text-strong)">{definition.title}</span>
        <span className="flex shrink-0 items-center gap-1">
          <WorkflowSourcePill label={source.label} />
          <WorkflowStatusPill status={definition.status} />
        </span>
      </div>
      <p className="mt-1 line-clamp-2 text-[11.5px] leading-5 text-(--text-soft)">
        {definition.description || definition.name}
      </p>
      {(definition.command_enabled && definition.command_name) || template_label || command_warning ? (
        <div className="mt-2 flex min-w-0 flex-wrap gap-1">
          {definition.command_enabled && definition.command_name ? (
            <code className="inline-flex max-w-full items-center rounded-[5px] bg-[color:color-mix(in_srgb,#141413_6%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-(--text-default)">
              /{definition.command_name}
            </code>
          ) : null}
          {template_label ? (
            <span
              className="inline-flex max-w-full items-center gap-1 rounded-[5px] border border-(--divider-subtle-color) px-1.5 py-0.5 text-[10.5px] font-semibold text-(--text-default)"
              title={template_label}
            >
              <LayoutTemplate className="h-2.5 w-2.5 shrink-0 text-(--icon-muted)" />
              <span className="truncate">{template_label}</span>
            </span>
          ) : null}
          {command_warning ? (
            <span
              className="inline-flex max-w-full truncate rounded-[5px] bg-[color:color-mix(in_srgb,#d97757_10%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-[#b65f3b]"
              title={command_warning}
            >
              {command_warning}
            </span>
          ) : null}
        </div>
      ) : null}
      {capabilities.length > 0 ? (
        <WorkflowCapabilityStrip capabilities={capabilities.slice(0, 4)} />
      ) : null}
    </button>
  );
}

interface WorkflowDefinitionDraft {
  title: string;
  description: string;
  command_name: string;
  command_enabled: boolean;
  script: string;
}

function workflow_definition_draft(definition: WorkflowDefinition): WorkflowDefinitionDraft {
  return {
    title: definition.title,
    description: definition.description ?? "",
    command_name: definition.command_name ?? "",
    command_enabled: definition.command_enabled,
    script: definition.script,
  };
}

function WorkflowDetail({
  definition,
  isRunning,
  isUpdating,
  relatedRuns,
  runs,
  onRun,
  onUpdate,
  onResumeRun,
  humanCheckpointResponseDrafts,
  onHumanCheckpointResponseChange,
  onHumanCheckpointResponseInvalid,
  onPauseRun,
  onCancelRun,
  onRedispatchActiveRun,
  onRetryNodeRun,
  resumingRunId,
  redispatchingActiveRunId,
  pausingRunId,
  cancellingRunId,
  retryingNodeRunId,
  focusedRunId,
}: {
  definition: WorkflowDefinition;
  isRunning: boolean;
  isUpdating: boolean;
  relatedRuns: WorkflowRun[];
  runs: WorkflowRun[];
  onRun: () => void;
  onUpdate: (input: UpdateWorkflowDefinitionInput) => Promise<void>;
  onResumeRun: (run: WorkflowRun, response_input?: WorkflowHumanCheckpointResponseInput) => void;
  humanCheckpointResponseDrafts: Record<string, string>;
  onHumanCheckpointResponseChange: (run_id: string, value: string) => void;
  onHumanCheckpointResponseInvalid: (issues: WorkflowHumanCheckpointResponseIssue[]) => void;
  onPauseRun: (run: WorkflowRun) => void;
  onCancelRun: (run: WorkflowRun) => void;
  onRedispatchActiveRun: (run: WorkflowRun) => void;
  onRetryNodeRun: (run: WorkflowRun, node_run: WorkflowNodeRun) => void;
  resumingRunId: string | null;
  redispatchingActiveRunId: string | null;
  pausingRunId: string | null;
  cancellingRunId: string | null;
  retryingNodeRunId: string | null;
  focusedRunId: string | null;
}) {
  const { t } = useI18n();
  const nodes = definition.nodes ?? [];
  const phases = workflow_definition_phases(definition);
  const source = workflow_definition_source(definition, {
    file: t("room.workflow_source_file"),
    saved: t("room.workflow_source_saved"),
  });
  const template_label = workflow_metadata_string(definition, "template_title");
  const capabilities = workflow_definition_capabilities(definition);
  const claude_trace = definition.claude_trace;
  const command_warning = workflow_definition_command_warning(definition, (command) =>
    t("room.workflow_command_conflict", { command }),
  );
  const command_center_metrics = workflowCommandCenterMetrics(definition, runs, {
    active: t("room.workflow_command_center_active"),
    command: t("room.workflow_command_center_command"),
    next: t("room.workflow_command_center_next"),
    noCommand: t("room.workflow_command_center_no_command"),
    recovery: t("room.workflow_command_center_recovery"),
    runs: t("room.workflow_command_center_runs"),
  });
  const runtime_contract = workflowRuntimeContractFromDefinition(definition);
  const is_file_workflow = definition.metadata?.source === "file";
  const can_run = definition.status === "active";
  const [is_editing, set_is_editing] = useState(false);
  const [draft, set_draft] = useState(() => workflow_definition_draft(definition));
  const visible_runs = useMemo(
    () => workflowRunsWithFocusedFirst(runs, focusedRunId).slice(0, 6),
    [focusedRunId, runs],
  );
  useEffect(() => {
    set_is_editing(false);
    set_draft(workflow_definition_draft(definition));
  }, [definition]);
  const save_definition = async () => {
    try {
      await onUpdate({
        title: draft.title.trim() || definition.name,
        description: draft.description.trim(),
        command_name: draft.command_name.trim(),
        command_enabled: draft.command_enabled,
        script: draft.script.trim(),
        metadata: definition.metadata,
      });
      set_is_editing(false);
    } catch {
      // Error is shown by the parent surface.
    }
  };
  return (
    <div className="space-y-4">
      <div className="flex min-w-0 items-start justify-between gap-4">
        <div className="min-w-0">
          <div className="flex min-w-0 flex-wrap items-center gap-2">
            <h3 className="truncate text-[18px] font-black text-(--text-strong)">{definition.title}</h3>
            <WorkflowStatusPill status={definition.status} />
          </div>
          <p className="mt-1 max-w-[820px] text-[12.5px] leading-6 text-(--text-soft)">
            {definition.description || t("room.workflow_no_description")}
          </p>
          <div className="mt-2 flex min-w-0 flex-wrap items-center gap-1.5">
            <WorkflowSourcePill label={source.label} title={source.detail} />
            {source.detail ? (
              <span
                className="max-w-[520px] truncate rounded-[5px] border border-(--divider-subtle-color) px-1.5 py-0.5 text-[10.5px] text-(--text-soft)"
                title={source.detail}
              >
                {source.detail}
              </span>
            ) : null}
            {definition.command_enabled && definition.command_name ? (
              <code className="rounded-[5px] bg-[color:color-mix(in_srgb,#141413_6%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-(--text-default)">
                /{definition.command_name}
              </code>
            ) : null}
            {template_label ? (
              <span
                className="inline-flex max-w-[260px] items-center gap-1 rounded-[5px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#6a9bcc_8%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-(--text-default)"
                title={template_label}
              >
                <LayoutTemplate className="h-2.5 w-2.5 shrink-0 text-[#6a9bcc]" />
                <span className="truncate">{template_label}</span>
              </span>
            ) : null}
            {command_warning ? (
              <span
                className="rounded-[5px] bg-[color:color-mix(in_srgb,#d97757_10%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-[#b65f3b]"
                title={command_warning}
              >
                {command_warning}
              </span>
            ) : null}
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-2">
          {is_editing ? (
            <>
              <WorkspaceSurfaceToolbarAction
                ariaLabel={t("room.workflow_cancel_edit")}
                disabled={isUpdating}
                onClick={() => {
                  set_draft(workflow_definition_draft(definition));
                  set_is_editing(false);
                }}
                title={t("room.workflow_cancel_edit")}
              >
                <X className="h-3.5 w-3.5" />
                {t("room.workflow_cancel_edit")}
              </WorkspaceSurfaceToolbarAction>
              <WorkspaceSurfaceToolbarAction
                ariaLabel={t("room.workflow_save")}
                disabled={isUpdating || !draft.script.trim()}
                onClick={() => void save_definition()}
                title={t("room.workflow_save")}
                tone="primary"
              >
                {isUpdating ? (
                  <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Save className="h-3.5 w-3.5" />
                )}
                {t("room.workflow_save")}
              </WorkspaceSurfaceToolbarAction>
            </>
          ) : (
            <>
              {!is_file_workflow ? (
                <WorkspaceSurfaceToolbarAction
                  ariaLabel={t("room.workflow_edit")}
                  onClick={() => set_is_editing(true)}
                  title={t("room.workflow_edit")}
                >
                  <Pencil className="h-3.5 w-3.5" />
                  {t("room.workflow_edit")}
                </WorkspaceSurfaceToolbarAction>
              ) : null}
              <WorkspaceSurfaceToolbarAction
                ariaLabel={t("room.workflow_run")}
                disabled={isRunning || !can_run}
                onClick={onRun}
                title={can_run ? t("room.workflow_run") : definition.status}
                tone="primary"
              >
                {isRunning ? (
                  <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Play className="h-3.5 w-3.5" />
                )}
                {isRunning ? t("room.workflow_running") : t("room.workflow_run")}
              </WorkspaceSurfaceToolbarAction>
            </>
          )}
        </div>
      </div>

      <WorkflowCommandCenter metrics={command_center_metrics} />

      {capabilities.length > 0 ? (
        <section className="space-y-2">
          <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
            <Wrench className="h-3.5 w-3.5 text-(--icon-muted)" />
            {t("room.workflow_capabilities")}
          </div>
          <WorkflowCapabilityStrip capabilities={capabilities} />
        </section>
      ) : null}

      <WorkflowRuntimeContractPanel contract={runtime_contract} />

      {claude_trace ? (
        <WorkflowClaudeTracePanel trace={claude_trace} />
      ) : null}

      {is_editing ? (
        <section className="grid min-w-0 grid-cols-2 gap-3 max-lg:grid-cols-1">
          <label className="min-w-0 text-[11px] font-semibold uppercase text-(--text-soft)">
            {t("room.workflow_field_title")}
            <input
              className="mt-1 h-8 w-full rounded-[7px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 text-[12px] normal-case text-(--text-strong) outline-none focus:border-[var(--accent)]"
              onChange={(event) => set_draft((current) => ({ ...current, title: event.target.value }))}
              value={draft.title}
            />
          </label>
          <label className="min-w-0 text-[11px] font-semibold uppercase text-(--text-soft)">
            {t("room.workflow_field_command")}
            <input
              className="mt-1 h-8 w-full rounded-[7px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 text-[12px] normal-case text-(--text-strong) outline-none focus:border-[var(--accent)]"
              onChange={(event) => set_draft((current) => ({ ...current, command_name: event.target.value }))}
              value={draft.command_name}
            />
          </label>
          <label className="col-span-2 min-w-0 text-[11px] font-semibold uppercase text-(--text-soft) max-lg:col-span-1">
            {t("room.workflow_field_description")}
            <textarea
              className="mt-1 min-h-16 w-full resize-y rounded-[7px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5 text-[12px] normal-case leading-5 text-(--text-strong) outline-none focus:border-[var(--accent)]"
              onChange={(event) => set_draft((current) => ({ ...current, description: event.target.value }))}
              value={draft.description}
            />
          </label>
          <label className="inline-flex min-w-0 items-center gap-2 text-[12px] font-semibold text-(--text-default)">
            <input
              checked={draft.command_enabled}
              className="h-3.5 w-3.5 accent-[var(--accent)]"
              onChange={(event) => set_draft((current) => ({ ...current, command_enabled: event.target.checked }))}
              type="checkbox"
            />
            {t("room.workflow_field_command_enabled")}
          </label>
        </section>
      ) : null}

      <section className="space-y-2">
        <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
          <GitBranch className="h-3.5 w-3.5 text-[var(--accent)]" />
          {t("room.workflow_nodes")}
        </div>
        <WorkflowNodeRail nodes={nodes} />
      </section>

      {phases.length > 0 ? (
        <section className="space-y-2">
          <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
            <CircleDot className="h-3.5 w-3.5 text-(--icon-muted)" />
            {t("room.workflow_phases")}
          </div>
          <WorkflowPhaseRail phases={phases} />
        </section>
      ) : null}

      <section className="grid min-w-0 grid-cols-[minmax(0,1fr)_320px] gap-4 max-2xl:grid-cols-1">
        <div className="min-w-0">
          <div className="mb-2 flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
            <Code2 className="h-3.5 w-3.5 text-(--icon-muted)" />
            {t("room.workflow_script")}
          </div>
          {is_editing ? (
            <textarea
              className="soft-scrollbar min-h-[280px] w-full resize-y rounded-[8px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#141413_4%,var(--surface-panel-background)_96%)] p-3 font-mono text-[11px] leading-5 text-(--text-default) outline-none focus:border-[var(--accent)]"
              onChange={(event) => set_draft((current) => ({ ...current, script: event.target.value }))}
              spellCheck={false}
              value={draft.script}
            />
          ) : (
            <pre className="soft-scrollbar max-h-[280px] overflow-auto rounded-[8px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#141413_4%,var(--surface-panel-background)_96%)] p-3 text-[11px] leading-5 text-(--text-default)">
              <code>{definition.script}</code>
            </pre>
          )}
        </div>

        <div className="min-w-0">
          <div className="mb-2 flex items-center justify-between gap-2">
            <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
              <CircleDot className="h-3.5 w-3.5 text-(--icon-muted)" />
              {t("room.workflow_runs")}
            </div>
            <span className="text-[11px] text-(--text-soft)">{runs.length}</span>
          </div>
          {runs.length > 0 ? (
            <div className="space-y-2">
              {visible_runs.map((run) => (
                <WorkflowRunItem
                  key={run.run_id}
                  cancellingRunId={cancellingRunId}
                  humanCheckpointResponseDraft={humanCheckpointResponseDrafts[run.run_id] ?? ""}
                  isFocused={run.run_id === focusedRunId}
                  onCancelRun={onCancelRun}
                  onHumanCheckpointResponseChange={onHumanCheckpointResponseChange}
                  onHumanCheckpointResponseInvalid={onHumanCheckpointResponseInvalid}
                  onPauseRun={onPauseRun}
                  onRedispatchActiveRun={onRedispatchActiveRun}
                  onResumeRun={onResumeRun}
                  onRetryNodeRun={onRetryNodeRun}
                  pausingRunId={pausingRunId}
                  redispatchingActiveRunId={redispatchingActiveRunId}
                  resumingRunId={resumingRunId}
                  retryingNodeRunId={retryingNodeRunId}
                  relatedRuns={relatedRuns}
                  run={run}
                />
              ))}
            </div>
          ) : (
            <div className="rounded-[8px] border border-dashed border-(--divider-subtle-color) px-4 py-6 text-center text-[12px] text-(--text-soft)">
              {t("room.workflow_no_runs")}
            </div>
          )}
        </div>
      </section>
    </div>
  );
}

function WorkflowCommandCenter({ metrics }: { metrics: WorkflowCommandCenterMetric[] }) {
  const { t } = useI18n();
  return (
    <section className="rounded-[8px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#141413_3%,var(--surface-panel-background)_97%)] px-3 py-2.5">
      <div className="mb-2 flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
        <Command className="h-3.5 w-3.5 text-[var(--accent)]" />
        {t("room.workflow_command_center")}
      </div>
      <div className="grid min-w-0 grid-cols-5 gap-2 max-xl:grid-cols-3 max-sm:grid-cols-2">
        {metrics.map((metric) => {
          const Icon = workflow_command_center_icon(metric);
          return (
            <div
              className={cn(
                "min-w-0 rounded-[7px] border px-2.5 py-2",
                workflow_command_center_tone_class(metric.tone),
              )}
              key={metric.key}
              title={metric.title ?? metric.value}
            >
              <div className="flex min-w-0 items-center gap-1.5 text-[10px] font-semibold uppercase text-(--text-soft)">
                <Icon className="h-3 w-3 shrink-0 text-(--icon-muted)" />
                <span className="truncate">{metric.label}</span>
              </div>
              <div className="mt-1 truncate text-[13px] font-black tabular-nums text-(--text-strong)">
                {metric.value}
              </div>
            </div>
          );
        })}
      </div>
    </section>
  );
}

function WorkflowRuntimeContractPanel({ contract }: { contract: WorkflowRuntimeContract }) {
  const { t } = useI18n();
  if (contract.helpers.length === 0 && contract.recoveryRules.length === 0) {
    return null;
  }
  return (
    <section className="space-y-2">
      <div className="flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
        <Command className="h-3.5 w-3.5 text-(--icon-muted)" />
        {t("room.workflow_runtime_contract")}
      </div>
      <div className="grid min-w-0 grid-cols-2 gap-3 max-xl:grid-cols-1">
        {contract.helpers.length > 0 ? (
          <div className="min-w-0 rounded-[8px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-3 py-2.5">
            <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
              {t("room.workflow_runtime_helpers")}
            </div>
            <div className="space-y-1.5">
              {contract.helpers.slice(0, 8).map((helper) => (
                <div className="min-w-0" key={helper.key} title={helper.description || helper.recoveryBehavior}>
                  <div className="flex min-w-0 items-center gap-1.5">
                    <Wrench className="h-3 w-3 shrink-0 text-(--icon-muted)" />
                    <code className="truncate text-[11.5px] font-semibold text-(--text-strong)">
                      {helper.signature || helper.name}
                    </code>
                  </div>
                  {helper.recoveryBehavior || helper.description ? (
                    <p className="mt-0.5 line-clamp-2 text-[10.5px] leading-4 text-(--text-soft)">
                      {helper.recoveryBehavior || helper.description}
                    </p>
                  ) : null}
                </div>
              ))}
            </div>
          </div>
        ) : null}
        {contract.recoveryRules.length > 0 ? (
          <div className="min-w-0 rounded-[8px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-3 py-2.5">
            <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
              {t("room.workflow_recovery_rules")}
            </div>
            <div className="space-y-1.5">
              {contract.recoveryRules.slice(0, 6).map((rule) => (
                <div className="min-w-0" key={rule.key} title={rule.detail}>
                  <div className="flex min-w-0 items-center gap-1.5">
                    <CheckCircle2 className="h-3 w-3 shrink-0 text-[#788c5d]" />
                    <span className="truncate text-[11.5px] font-semibold text-(--text-strong)">
                      {rule.title}
                    </span>
                  </div>
                  {rule.detail ? (
                    <p className="mt-0.5 line-clamp-2 text-[10.5px] leading-4 text-(--text-soft)">
                      {rule.detail}
                    </p>
                  ) : null}
                </div>
              ))}
            </div>
          </div>
        ) : null}
      </div>
    </section>
  );
}

function workflow_command_center_icon(metric: WorkflowCommandCenterMetric): LucideIcon {
  switch (metric.key) {
    case "active":
      return LoaderCircle;
    case "command":
      return Command;
    case "next":
      return ArrowRight;
    case "recovery":
      return RefreshCw;
    case "runs":
    default:
      return CircleDot;
  }
}

function workflow_command_center_tone_class(tone: WorkflowCommandCenterMetric["tone"]): string {
  switch (tone) {
    case "active":
      return "border-[color:color-mix(in_srgb,#788c5d_40%,var(--divider-subtle-color)_60%)] bg-[color:color-mix(in_srgb,#788c5d_8%,transparent)]";
    case "attention":
      return "border-[color:color-mix(in_srgb,#d97757_42%,var(--divider-subtle-color)_58%)] bg-[color:color-mix(in_srgb,#d97757_8%,transparent)]";
    case "muted":
      return "border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#141413_2%,transparent)]";
    case "default":
    default:
      return "border-(--divider-subtle-color) bg-(--surface-panel-background)";
  }
}

interface WorkflowPhase {
  title: string;
  detail?: string;
}

function WorkflowPhaseRail({ phases }: { phases: WorkflowPhase[] }) {
  return (
    <div className="soft-scrollbar flex min-w-0 items-stretch gap-2 overflow-x-auto pb-1">
      {phases.map((phase, index) => (
        <div className="flex min-w-[178px] items-stretch gap-2" key={`${phase.title}:${index}`}>
          <div className="flex min-w-0 flex-1 flex-col rounded-[8px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-3 py-2.5">
            <span className="truncate text-[12.5px] font-semibold text-(--text-strong)">{phase.title}</span>
            {phase.detail ? (
              <p className="mt-1 line-clamp-2 text-[11px] leading-5 text-(--text-soft)">
                {phase.detail}
              </p>
            ) : null}
          </div>
          {index < phases.length - 1 ? (
            <div className="flex w-5 shrink-0 items-center justify-center text-(--icon-muted)">
              <ArrowRight className="h-3.5 w-3.5" />
            </div>
          ) : null}
        </div>
      ))}
    </div>
  );
}

function WorkflowClaudeTracePanel({ trace }: { trace: WorkflowClaudeTrace }) {
  const { t } = useI18n();
  const subagents = trace.subagents;
  const subagent_count = workflow_number_value(subagents?.agent_count ?? trace.agent_count);
  const transcript_count = workflow_number_value(subagents?.transcript_count);
  const message_count = workflow_number_value(subagents?.message_count);
  const total_tool_blocks = workflow_number_value(
    (workflow_number_value(subagents?.tool_use_block_count) ?? 0) +
    (workflow_number_value(subagents?.tool_result_block_count) ?? 0),
  );
  const tool_count = workflow_number_value(trace.total_tool_calls) ?? total_tool_blocks;
  const token_count = workflow_number_value(trace.total_tokens) ??
    ((workflow_number_value(subagents?.input_tokens) ?? 0) + (workflow_number_value(subagents?.output_tokens) ?? 0));
  const duration = workflow_trace_duration_label(trace.duration_ms);
  const max_depth = workflow_number_value(subagents?.max_spawn_depth);
  const timestamp = workflow_trace_timestamp_label(trace.timestamp || subagents?.last_timestamp);
  const agent_types = workflow_agent_type_entries(subagents?.agent_types);
  const metrics = [
    subagent_count !== null
      ? { icon: Bot, label: t("room.workflow_claude_trace_subagents"), value: format_workflow_count(subagent_count) }
      : null,
    transcript_count !== null
      ? { icon: FileText, label: t("room.workflow_claude_trace_transcripts"), value: format_workflow_count(transcript_count) }
      : null,
    message_count !== null
      ? { icon: CircleDot, label: t("room.workflow_claude_trace_messages"), value: format_workflow_count(message_count) }
      : null,
    tool_count !== null
      ? { icon: Wrench, label: t("room.workflow_claude_trace_tools"), value: format_workflow_count(tool_count) }
      : null,
    token_count > 0
      ? { icon: Code2, label: t("room.workflow_claude_trace_tokens"), value: formatTokens(token_count) }
      : null,
    duration
      ? { icon: LoaderCircle, label: t("room.workflow_claude_trace_duration"), value: duration }
      : null,
    max_depth !== null
      ? { icon: GitBranch, label: t("room.workflow_claude_trace_depth"), value: format_workflow_count(max_depth) }
      : null,
  ].filter((item): item is { icon: LucideIcon; label: string; value: string } => item !== null);
  return (
    <section className="space-y-2">
      <div className="flex min-w-0 items-center justify-between gap-2">
        <div className="flex min-w-0 items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
          <FileText className="h-3.5 w-3.5 text-[#6a9bcc]" />
          {t("room.workflow_claude_trace")}
        </div>
        <div className="flex min-w-0 shrink-0 items-center gap-1.5">
          {trace.status ? (
            <span className="rounded-[5px] bg-[color:color-mix(in_srgb,#788c5d_12%,transparent)] px-1.5 py-0.5 text-[10px] font-semibold uppercase text-(--text-soft)">
              {trace.status}
            </span>
          ) : null}
          {trace.run_id ? (
            <code className="max-w-[140px] truncate rounded-[5px] border border-(--divider-subtle-color) px-1.5 py-0.5 text-[10px] text-(--text-soft)">
              {trace.run_id}
            </code>
          ) : null}
        </div>
      </div>
      {metrics.length > 0 ? (
        <div className="grid min-w-0 grid-cols-4 gap-2 max-xl:grid-cols-2 max-sm:grid-cols-1">
          {metrics.map((metric) => {
            const Icon = metric.icon;
            return (
              <div
                className="min-w-0 rounded-[8px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-3 py-2"
                key={metric.label}
              >
                <div className="flex items-center gap-1.5 text-[10px] font-semibold uppercase text-(--text-soft)">
                  <Icon className="h-3 w-3 shrink-0 text-(--icon-muted)" />
                  <span className="truncate">{metric.label}</span>
                </div>
                <div className="mt-1 truncate text-[15px] font-black tabular-nums text-(--text-strong)">
                  {metric.value}
                </div>
              </div>
            );
          })}
        </div>
      ) : null}
      {(trace.default_model || timestamp || agent_types.length > 0 || subagents?.directory || trace.script_path) ? (
        <div className="flex min-w-0 flex-wrap gap-1.5">
          {trace.default_model ? (
            <WorkflowTraceChip label={t("room.workflow_claude_trace_model")} value={trace.default_model} />
          ) : null}
          {timestamp ? (
            <WorkflowTraceChip label={t("room.workflow_claude_trace_updated")} value={timestamp} />
          ) : null}
          {agent_types.map(([agent_type, count]) => (
            <WorkflowTraceChip
              key={agent_type}
              label={agent_type}
              value={format_workflow_count(count)}
            />
          ))}
          {subagents?.directory ? (
            <WorkflowTraceChip label={t("room.workflow_claude_trace_index")} value={subagents.directory} wide />
          ) : trace.script_path ? (
            <WorkflowTraceChip label={t("room.workflow_claude_trace_index")} value={trace.script_path} wide />
          ) : null}
        </div>
      ) : null}
    </section>
  );
}

function WorkflowTraceChip({
  label,
  value,
  wide = false,
}: {
  label: string;
  value: string;
  wide?: boolean;
}) {
  return (
    <span
      className={cn(
        "inline-flex min-w-0 items-center gap-1 rounded-[5px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-1.5 py-0.5 text-[10.5px] text-(--text-soft)",
        wide ? "max-w-[560px]" : "max-w-[240px]",
      )}
      title={`${label}: ${value}`}
    >
      <span className="shrink-0 font-semibold uppercase">{label}</span>
      <span className="truncate text-(--text-default)">{value}</span>
    </span>
  );
}

function WorkflowRunProvenanceStrip({ provenance }: { provenance: WorkflowRunProvenance }) {
  const { t } = useI18n();
  const chips = workflow_run_provenance_chips(provenance, {
    claudeRun: t("room.workflow_run_claude_run"),
    file: t("room.workflow_source_file"),
    saved: t("room.workflow_source_saved"),
    script: t("room.workflow_run_script"),
    subagents: t("room.workflow_claude_trace_subagents"),
    trace: t("room.workflow_run_trace"),
    transcripts: t("room.workflow_claude_trace_transcripts"),
  });
  if (chips.length === 0) {
    return null;
  }
  return (
    <div className="mt-2 flex min-w-0 flex-wrap gap-1.5">
      {chips.map((chip) => (
        <WorkflowTraceChip
          key={chip.key}
          label={chip.label}
          value={chip.value}
          wide={chip.wide}
        />
      ))}
    </div>
  );
}

function workflow_run_provenance_chips(
  provenance: WorkflowRunProvenance,
  labels: {
    claudeRun: string;
    file: string;
    saved: string;
    script: string;
    subagents: string;
    trace: string;
    transcripts: string;
  },
): Array<{ key: string; label: string; value: string; wide?: boolean }> {
  const chips: Array<{ key: string; label: string; value: string; wide?: boolean }> = [];
  const source_label = provenance.definition_source === "file"
    ? labels.file
    : provenance.definition_source
      ? provenance.definition_source
      : labels.saved;
  chips.push({
    key: "source",
    label: source_label,
    value: provenance.title || provenance.name || provenance.workflow_id || provenance.command_name || "workflow",
  });
  const script_path = provenance.source_script_path || provenance.script_path;
  if (script_path) {
    chips.push({ key: "script", label: labels.script, value: script_path, wide: true });
  } else if (provenance.file_path) {
    chips.push({ key: "file", label: labels.file, value: provenance.file_path, wide: true });
  }
  if (provenance.trace_path) {
    chips.push({ key: "trace", label: labels.trace, value: provenance.trace_path, wide: true });
  }
  const claude_run_id = provenance.claude_trace?.run_id;
  if (claude_run_id) {
    chips.push({ key: "claude_run", label: labels.claudeRun, value: claude_run_id });
  }
  const subagent_count = workflow_number_value(
    provenance.subagent_count ?? provenance.claude_trace?.subagents?.agent_count ?? provenance.claude_trace?.agent_count,
  );
  if (subagent_count !== null && subagent_count > 0) {
    chips.push({ key: "subagents", label: labels.subagents, value: format_workflow_count(subagent_count) });
  }
  const transcript_count = workflow_number_value(
    provenance.transcript_count ?? provenance.claude_trace?.subagents?.transcript_count,
  );
  if (transcript_count !== null && transcript_count > 0) {
    chips.push({ key: "transcripts", label: labels.transcripts, value: format_workflow_count(transcript_count) });
  }
  return chips;
}

function WorkflowNodeRail({ nodes }: { nodes: WorkflowNode[] }) {
  const { t } = useI18n();
  if (nodes.length === 0) {
    return (
      <div className="rounded-[8px] border border-dashed border-(--divider-subtle-color) px-4 py-6 text-center text-[12px] text-(--text-soft)">
        {t("room.workflow_no_nodes")}
      </div>
    );
  }
  return (
    <div className="soft-scrollbar flex min-w-0 items-stretch gap-2 overflow-x-auto pb-1">
      {nodes.map((node, index) => (
        <div className="flex min-w-[178px] items-stretch gap-2" key={node.node_id}>
          <div className="flex min-w-0 flex-1 flex-col rounded-[8px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-3 py-2.5">
            <div className="flex items-center justify-between gap-2">
              <span className="truncate text-[12.5px] font-semibold text-(--text-strong)">{node.title}</span>
              <span className="shrink-0 rounded-[5px] bg-[color:color-mix(in_srgb,#6a9bcc_12%,transparent)] px-1.5 py-0.5 text-[10px] font-semibold text-(--text-default)">
                {node.executor_type}
              </span>
            </div>
            <p className="mt-1 line-clamp-2 text-[11px] leading-5 text-(--text-soft)">
              {node.description || node.node_key}
            </p>
          </div>
          {index < nodes.length - 1 ? (
            <div className="flex w-5 shrink-0 items-center justify-center text-(--icon-muted)">
              <ArrowRight className="h-3.5 w-3.5" />
            </div>
          ) : null}
        </div>
      ))}
    </div>
  );
}

function workflow_definition_phases(definition: WorkflowDefinition): WorkflowPhase[] {
  const raw = definition.metadata?.phases;
  if (Array.isArray(raw)) {
    return raw.flatMap((item) => {
      if (!item || typeof item !== "object") {
        return [];
      }
      const phase = item as Record<string, unknown>;
      const title = typeof phase.title === "string" ? phase.title.trim() : "";
      if (!title) {
        return [];
      }
      const detail = typeof phase.detail === "string" ? phase.detail.trim() : "";
      return [{ title, detail }];
    });
  }
  if (typeof raw === "string" && raw.trim()) {
    return [{ title: "Phases", detail: raw.trim() }];
  }
  return [];
}

function workflow_definition_source(
  definition: WorkflowDefinition,
  labels: { file: string; saved: string },
): { label: string; detail: string } {
  const source = workflow_metadata_string(definition, "source");
  const file_path = workflow_metadata_string(definition, "file_path");
  if (source === "file") {
    return {
      label: labels.file,
      detail: file_path,
    };
  }
  return {
    label: labels.saved,
    detail: "",
  };
}

function workflow_metadata_string(definition: WorkflowDefinition, key: string): string {
  const value = definition.metadata?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function workflow_definition_command_warning(
  definition: WorkflowDefinition,
  formatConflict: (command: string) => string,
): string {
  if (workflow_metadata_string(definition, "command_disabled_reason") !== "command_name_conflict") {
    return "";
  }
  const command = workflow_metadata_string(definition, "requested_command_name") || definition.name;
  return formatConflict(`/${command}`);
}

function workflow_command_description(command: WorkflowCommand): string {
  return (command.when_to_use?.trim() || command.description?.trim() || "");
}

function workflow_command_title(command: WorkflowCommand, description: string, argument_hint: string): string {
  return [
    `/${command.command_name}`,
    argument_hint,
    description,
    command.template_title,
    (command.capabilities ?? []).join(", "),
  ].filter(Boolean).join("\n");
}

function workflow_template_title(template: WorkflowTemplate): string {
  return [
    template.title,
    template.when_to_use,
    (template.capabilities ?? []).join(", "),
    workflow_template_helper_names(template).join(", "),
    workflow_template_recovery_rule_details(template).join("\n"),
  ].filter(Boolean).join("\n");
}

function workflow_template_helper_names(template: WorkflowTemplate): string[] {
  return (template.runtime_helpers ?? [])
    .map((helper) => helper.name?.trim() ?? "")
    .filter(Boolean);
}

function workflow_template_recovery_rule_details(template: WorkflowTemplate): string[] {
  return (template.recovery_rules ?? [])
    .map((rule) => [rule.title?.trim(), rule.detail?.trim()].filter(Boolean).join(": "))
    .filter(Boolean);
}

function workflow_template_command_prefix(template: WorkflowTemplate | null): string {
  return normalize_workflow_command_prefix(template?.command_name || template?.template_id || "room-flow") || "room-flow";
}

function normalize_workflow_command_prefix(value: string): string {
  return value
    .trim()
    .toLowerCase()
    .replace(/^\/+/, "")
    .replace(/[^a-z0-9-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .replace(/-{2,}/g, "-");
}

function workflow_definition_capabilities(definition: WorkflowDefinition): string[] {
  const metadata = definition.metadata ?? {};
  const raw = metadata.capabilities;
  if (Array.isArray(raw)) {
    return compact_workflow_capabilities(raw.flatMap((item) => (typeof item === "string" ? [item] : [])));
  }
  if (typeof raw === "string") {
    return compact_workflow_capabilities(raw.split(","));
  }
  return [];
}

function compact_workflow_capabilities(capabilities: string[]): string[] {
  const seen = new Set<string>();
  const result: string[] = [];
  for (const raw of capabilities) {
    const capability = raw.trim();
    if (!capability || seen.has(capability)) {
      continue;
    }
    seen.add(capability);
    result.push(capability);
  }
  return result;
}

function workflow_number_value(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function format_workflow_count(value: number): string {
  return new Intl.NumberFormat().format(value);
}

function workflow_trace_duration_label(duration_ms: unknown): string {
  const value = workflow_number_value(duration_ms);
  if (value === null || value <= 0) {
    return "";
  }
  if (value < 1000) {
    return `${Math.round(value)}ms`;
  }
  const seconds = value / 1000;
  if (seconds < 60) {
    return `${seconds.toFixed(seconds < 10 ? 1 : 0)}s`;
  }
  const minutes = seconds / 60;
  if (minutes < 60) {
    return `${minutes.toFixed(minutes < 10 ? 1 : 0)}m`;
  }
  const hours = minutes / 60;
  return `${hours.toFixed(hours < 10 ? 1 : 0)}h`;
}

function workflow_trace_timestamp_label(value: string | undefined): string {
  if (!value) {
    return "";
  }
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? formatRelativeTime(timestamp) : value;
}

function workflow_agent_type_entries(value: Record<string, number> | undefined): Array<[string, number]> {
  if (!value) {
    return [];
  }
  return Object.entries(value)
    .filter(([agent_type, count]) => agent_type.trim() && Number.isFinite(count) && count > 0)
    .sort((a, b) => b[1] - a[1])
    .slice(0, 5);
}

function workflow_capability_icon(capability: string): LucideIcon {
  switch (capability) {
    case "agent":
    case "parallel":
    case "pipeline":
      return Bot;
    case "tool":
    case "retry":
    case "state":
      return Wrench;
    case "human":
    case "resume":
      return UserCheck;
    case "room":
    default:
      return Workflow;
  }
}

function WorkflowSourcePill({ label, title }: { label: string; title?: string }) {
  return (
    <span
      className="shrink-0 rounded-[5px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#6a9bcc_8%,transparent)] px-1.5 py-0.5 text-[10px] font-semibold uppercase text-(--text-soft)"
      title={title || label}
    >
      {label}
    </span>
  );
}

function WorkflowCapabilityStrip({ capabilities }: { capabilities: string[] }) {
  const items = compact_workflow_capabilities(capabilities);
  if (items.length === 0) {
    return null;
  }
  return (
    <div className="mt-2 flex min-w-0 flex-wrap gap-1">
      {items.map((capability) => {
        const Icon = workflow_capability_icon(capability);
        return (
          <span
            className="inline-flex max-w-full items-center gap-1 rounded-[5px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-1.5 py-0.5 text-[10px] font-semibold text-(--text-default)"
            key={capability}
            title={capability}
          >
            <Icon className="h-2.5 w-2.5 shrink-0 text-(--icon-muted)" />
            <span className="truncate">{capability}</span>
          </span>
        );
      })}
    </div>
  );
}

function WorkflowRunItem({
  run,
  isFocused,
  onResumeRun,
  humanCheckpointResponseDraft,
  onHumanCheckpointResponseChange,
  onHumanCheckpointResponseInvalid,
  onPauseRun,
  onCancelRun,
  onRedispatchActiveRun,
  onRetryNodeRun,
  resumingRunId,
  redispatchingActiveRunId,
  pausingRunId,
  cancellingRunId,
  retryingNodeRunId,
  relatedRuns,
}: {
  run: WorkflowRun;
  isFocused: boolean;
  onResumeRun: (run: WorkflowRun, response_input?: WorkflowHumanCheckpointResponseInput) => void;
  humanCheckpointResponseDraft: string;
  onHumanCheckpointResponseChange: (run_id: string, value: string) => void;
  onHumanCheckpointResponseInvalid: (issues: WorkflowHumanCheckpointResponseIssue[]) => void;
  onPauseRun: (run: WorkflowRun) => void;
  onCancelRun: (run: WorkflowRun) => void;
  onRedispatchActiveRun: (run: WorkflowRun) => void;
  onRetryNodeRun: (run: WorkflowRun, node_run: WorkflowNodeRun) => void;
  resumingRunId: string | null;
  redispatchingActiveRunId: string | null;
  pausingRunId: string | null;
  cancellingRunId: string | null;
  retryingNodeRunId: string | null;
  relatedRuns: WorkflowRun[];
}) {
  const { t } = useI18n();
  const item_ref = useRef<HTMLDivElement | null>(null);
  const label = workflow_run_status_label(run.status);
  const timestamp = Date.parse(run.created_at);
  const node_runs = run.node_runs ?? [];
  const artifacts = run.artifacts ?? [];
  const recent_events = (run.events ?? []).slice(-3).reverse();
  const progress = workflowRunProgressFromSurface(run);
  const state_rows = workflowRunStateRows(run);
  const completed_result_rows = workflowCompletedResultRows(run);
  const launch_decision_rows = workflowRunLaunchDecisionRows(run, {
    checked: t("room.workflow_launch_decision_checked"),
    currentGoalRuns: t("room.workflow_launch_decision_current_goal_runs"),
    match: t("room.workflow_launch_decision_match"),
    nextTools: t("room.workflow_launch_decision_next_tools"),
    notChecked: t("room.workflow_launch_decision_not_checked"),
    preflight: t("room.workflow_launch_decision_preflight"),
    score: t("room.workflow_launch_decision_score"),
    trigger: t("room.workflow_launch_decision_trigger"),
    workflow: t("room.workflow_launch_decision_workflow"),
    workflowRuns: t("room.workflow_launch_decision_workflow_runs"),
  });
  const can_resume = workflowRunCanResumeFromSurface(run);
  const can_redispatch_active = workflowRunCanRedispatchActiveFromSurface(run);
  const resume_label = run.recovery?.next_action === "retry_failed_script"
    ? t("room.workflow_retry_script")
    : run.status === "paused" ? t("room.workflow_resume") : t("room.workflow_resume_checkpoint");
  const can_pause = workflowRunCanPauseFromSurface(run);
  const can_cancel = workflowRunCanCancelFromSurface(run);
  const has_recovery_actions = workflowRunHasRecoveryActionsFromSurface(run);
  const human_checkpoint = workflowHumanCheckpointFromRun(run);
  const human_checkpoint_response_input = human_checkpoint
    ? workflowHumanCheckpointResponseInputFromDraft(human_checkpoint, humanCheckpointResponseDraft)
    : undefined;
  const human_checkpoint_response_validation = human_checkpoint
    ? validateWorkflowHumanCheckpointResponseDraft(human_checkpoint, humanCheckpointResponseDraft)
    : { issues: [], valid: true };
  const resume_human_checkpoint = () => {
    if (human_checkpoint && !human_checkpoint_response_validation.valid) {
      onHumanCheckpointResponseInvalid(human_checkpoint_response_validation.issues);
      return;
    }
    onResumeRun(run, human_checkpoint_response_input);
  };
  useEffect(() => {
    if (!isFocused) {
      return;
    }
    item_ref.current?.scrollIntoView({ block: "nearest", behavior: "smooth" });
  }, [isFocused]);
  return (
    <div
      className={cn(
        "rounded-[8px] border px-3 py-2.5 transition-colors",
        isFocused
          ? "border-[color:color-mix(in_srgb,var(--accent)_62%,var(--divider-subtle-color)_38%)] bg-[color:color-mix(in_srgb,var(--accent)_7%,var(--surface-panel-background)_93%)]"
          : "border-(--divider-subtle-color)",
      )}
      data-workflow-focused-run={isFocused ? "true" : undefined}
      ref={item_ref}
    >
      <div className="flex min-w-0 items-center justify-between gap-2">
        <div className="flex min-w-0 items-center gap-2">
          <WorkflowRunStatusIcon status={run.status} />
          <span className="truncate text-[12.5px] font-semibold text-(--text-strong)">{label}</span>
        </div>
        <span className="shrink-0 text-[10.5px] text-(--text-soft)">
          {Number.isFinite(timestamp) ? formatRelativeTime(timestamp) : ""}
        </span>
      </div>
      <WorkflowRunEventList events={recent_events} />
      {run.goal_id ? (
        <div className="mt-2 inline-flex max-w-full items-center gap-1 rounded-[5px] bg-[color:color-mix(in_srgb,#788c5d_12%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-(--text-default)">
          <CircleDot className="h-2.5 w-2.5 shrink-0 text-[#788c5d]" />
          <span className="truncate">
            {t("room.workflow_goal_linked", { goal: short_identifier(run.goal_id) })}
          </span>
        </div>
      ) : null}
      {run.workflow_provenance ? (
        <WorkflowRunProvenanceStrip provenance={run.workflow_provenance} />
      ) : null}
      {node_runs.length > 0 || has_recovery_actions ? (
        <>
          <div className="mt-2 flex items-center justify-between gap-2">
            {node_runs.length > 0 ? (
              <div className="flex min-w-0 items-center gap-1.5 text-[10.5px] text-(--text-soft)">
                <GitBranch className="h-3 w-3 shrink-0 text-(--icon-muted)" />
                <span className="truncate">
                  {t("room.workflow_node_attempts", {
                    completed: progress.completedNodeCount,
                    total: progress.nodeCount,
                    failed: progress.failedNodeCount,
                    running: progress.runningNodeCount,
                  })}
                </span>
              </div>
            ) : null}
            {has_recovery_actions ? (
              <div className="flex shrink-0 flex-wrap justify-end gap-1">
                {can_pause ? (
                  <button
                    className="inline-flex h-6 max-w-[124px] items-center gap-1 rounded-[6px] border border-(--divider-subtle-color) px-2 text-[10.5px] font-semibold text-(--text-strong) transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60"
                    disabled={pausingRunId === run.run_id}
                    onClick={() => onPauseRun(run)}
                    title={t("room.workflow_pause")}
                    type="button"
                  >
                    {pausingRunId === run.run_id ? (
                      <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
                    ) : (
                      <PauseCircle className="h-3 w-3 shrink-0" />
                    )}
                    <span className="truncate">{t("room.workflow_pause")}</span>
                  </button>
                ) : null}
                {can_resume ? (
                  <button
                    className="inline-flex h-6 max-w-[124px] items-center gap-1 rounded-[6px] border border-(--divider-subtle-color) px-2 text-[10.5px] font-semibold text-(--text-strong) transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60"
                    disabled={resumingRunId === run.run_id}
                    onClick={resume_human_checkpoint}
                    title={resume_label}
                    type="button"
                  >
                    {resumingRunId === run.run_id ? (
                      <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
                    ) : (
                      <RefreshCw className="h-3 w-3 shrink-0" />
                    )}
                    <span className="truncate">{resume_label}</span>
                  </button>
                ) : null}
                {can_redispatch_active ? (
                  <button
                    className="inline-flex h-6 max-w-[132px] items-center gap-1 rounded-[6px] border border-(--divider-subtle-color) px-2 text-[10.5px] font-semibold text-(--text-strong) transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60"
                    disabled={redispatchingActiveRunId === run.run_id}
                    onClick={() => onRedispatchActiveRun(run)}
                    title={t("room.workflow_recover_stale_node")}
                    type="button"
                  >
                    {redispatchingActiveRunId === run.run_id ? (
                      <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
                    ) : (
                      <RefreshCw className="h-3 w-3 shrink-0" />
                    )}
                    <span className="truncate">{t("room.workflow_recover_stale_node")}</span>
                  </button>
                ) : null}
                {can_cancel ? (
                  <button
                    className="inline-flex h-6 max-w-[124px] items-center gap-1 rounded-[6px] border border-[color:color-mix(in_srgb,#d97757_36%,var(--divider-subtle-color)_64%)] px-2 text-[10.5px] font-semibold text-[#b45f48] transition hover:bg-[color:color-mix(in_srgb,#d97757_8%,transparent)] disabled:cursor-not-allowed disabled:opacity-60"
                    disabled={cancellingRunId === run.run_id}
                    onClick={() => onCancelRun(run)}
                    title={t("room.workflow_cancel_run")}
                    type="button"
                  >
                    {cancellingRunId === run.run_id ? (
                      <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
                    ) : (
                      <Ban className="h-3 w-3 shrink-0" />
                    )}
                    <span className="truncate">{t("room.workflow_cancel_run")}</span>
                  </button>
                ) : null}
                {progress.retryableNodeRuns.map((node_run) => (
                  <button
                    className="inline-flex h-6 max-w-[124px] items-center gap-1 rounded-[6px] border border-(--divider-subtle-color) px-2 text-[10.5px] font-semibold text-(--text-strong) transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60"
                    disabled={retryingNodeRunId === node_run.node_run_id}
                    key={node_run.node_run_id}
                    onClick={() => onRetryNodeRun(run, node_run)}
                    title={`${t("room.workflow_retry_node")}: ${node_run.node_key}`}
                    type="button"
                  >
                    {retryingNodeRunId === node_run.node_run_id ? (
                      <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
                    ) : (
                      <RefreshCw className="h-3 w-3 shrink-0" />
                    )}
                    <span className="truncate">{node_run.node_key}</span>
                  </button>
                ))}
              </div>
            ) : null}
          </div>
          <details className="mt-2 rounded-[7px] border border-(--divider-subtle-color) bg-[color:color-mix(in_srgb,#141413_3%,transparent)] px-2 py-1.5">
            <summary className="cursor-pointer select-none text-[10.5px] font-semibold uppercase text-(--text-soft)">
              {t("room.workflow_run_detail")}
            </summary>
            {run.workflow_provenance?.claude_trace ? (
              <div className="mt-2 border-t border-(--divider-subtle-color) pt-2">
                <WorkflowClaudeTracePanel trace={run.workflow_provenance.claude_trace} />
              </div>
            ) : null}
            <WorkflowNodeRunDetailList nodeRuns={node_runs} relatedRuns={relatedRuns} />
            <WorkflowCompletedResultList rows={completed_result_rows} />
            <WorkflowRunStateList rows={state_rows} />
            <WorkflowLaunchDecisionList rows={launch_decision_rows} />
            {artifacts.length > 0 ? <WorkflowArtifactList artifacts={artifacts} /> : null}
            {(run.events ?? []).length > 3 ? (
              <div className="mt-2 border-t border-(--divider-subtle-color) pt-2">
                <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
                  {t("room.workflow_event_timeline")}
                </div>
                <WorkflowRunEventList events={[...(run.events ?? [])].reverse()} />
              </div>
            ) : null}
          </details>
        </>
      ) : null}
      {human_checkpoint ? (
        <WorkflowHumanCheckpointPanel
          checkpoint={human_checkpoint}
          disabled={resumingRunId === run.run_id}
          draft={humanCheckpointResponseDraft}
          onDraftChange={(value) => onHumanCheckpointResponseChange(run.run_id, value)}
          onResume={resume_human_checkpoint}
          validationIssues={human_checkpoint_response_validation.issues}
        />
      ) : null}
    </div>
  );
}

function WorkflowHumanCheckpointPanel({
  checkpoint,
  disabled,
  draft,
  onDraftChange,
  onResume,
  validationIssues,
}: {
  checkpoint: WorkflowHumanCheckpointSurface;
  disabled: boolean;
  draft: string;
  onDraftChange: (value: string) => void;
  onResume: () => void;
  validationIssues: WorkflowHumanCheckpointResponseIssue[];
}) {
  const { t } = useI18n();
  const rows = workflow_human_checkpoint_rows(checkpoint, {
    checkpoint: t("room.workflow_checkpoint"),
    key: t("room.workflow_call_key"),
    metadata: t("room.workflow_metadata"),
    phase: t("room.workflow_phase"),
    schema: t("room.workflow_schema"),
  });
  const response_fields = workflowHumanCheckpointResponseFields(checkpoint);
  return (
    <div className="mt-2 rounded-[7px] border border-[color:color-mix(in_srgb,var(--accent)_34%,var(--divider-subtle-color)_66%)] bg-[color:color-mix(in_srgb,var(--accent)_6%,var(--surface-panel-background)_94%)] px-2 py-2">
      <div className="flex min-w-0 items-center justify-between gap-2">
        <div className="flex min-w-0 items-center gap-1.5 text-[10.5px] font-semibold uppercase text-(--text-soft)">
          <UserCheck className="h-3 w-3 shrink-0 text-[var(--accent)]" />
          <span className="truncate">{t("room.workflow_human_checkpoint")}</span>
        </div>
        {checkpoint.label ? (
          <span
            className="max-w-[150px] truncate rounded-[5px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-1.5 py-0.5 text-[10px] font-semibold text-(--text-default)"
            title={checkpoint.label}
          >
            {checkpoint.label}
          </span>
        ) : null}
      </div>
      {checkpoint.prompt ? (
        <div className="mt-1.5 whitespace-pre-wrap break-words rounded-[6px] bg-[color:color-mix(in_srgb,#141413_4%,transparent)] px-2 py-1.5 text-[11.5px] leading-5 text-(--text-strong)">
          {checkpoint.prompt}
        </div>
      ) : null}
      {rows.length > 0 ? (
        <div className="mt-2 grid min-w-0 grid-cols-2 gap-x-2 gap-y-1 text-[10.5px] max-sm:grid-cols-1">
          {rows.map((row) => (
            <div className="min-w-0" key={row.key} title={row.title}>
              <span className="text-(--text-soft)">{row.label}: </span>
              <span className="text-(--text-default)">{row.value}</span>
            </div>
          ))}
        </div>
      ) : null}
      {response_fields.length > 0 ? (
        <div className="mt-2 min-w-0">
          <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
            {t("room.workflow_human_structured_response")}
          </div>
          <div className="grid min-w-0 grid-cols-2 gap-2 max-sm:grid-cols-1">
            {response_fields.map((field) => (
              <WorkflowHumanCheckpointResponseFieldControl
                field={field}
                key={field.key}
                onChange={(value) => onDraftChange(updateWorkflowHumanCheckpointResponseDraft(draft, field, value))}
                value={workflowHumanCheckpointResponseFieldValue(draft, field)}
              />
            ))}
          </div>
        </div>
      ) : null}
      {validationIssues.length > 0 ? (
        <div className="mt-2 rounded-[6px] border border-[color:color-mix(in_srgb,#d97757_34%,var(--divider-subtle-color)_66%)] bg-[color:color-mix(in_srgb,#d97757_8%,transparent)] px-2 py-1.5 text-[10.5px] font-semibold text-[#b45f48]">
          {t("room.workflow_human_response_invalid", {
            fields: workflow_human_checkpoint_issue_titles(validationIssues),
          })}
        </div>
      ) : null}
      {response_fields.length > 0 ? (
        <details className="mt-2 rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5">
          <summary className="cursor-pointer select-none text-[10.5px] font-semibold uppercase text-(--text-soft)">
            {t("room.workflow_human_raw_response")}
          </summary>
          <WorkflowHumanCheckpointRawResponseInput
            draft={draft}
            label={t("room.workflow_human_response")}
            onDraftChange={onDraftChange}
            placeholder={t("room.workflow_human_response_placeholder")}
          />
        </details>
      ) : (
        <WorkflowHumanCheckpointRawResponseInput
          draft={draft}
          label={t("room.workflow_human_response")}
          onDraftChange={onDraftChange}
          placeholder={t("room.workflow_human_response_placeholder")}
        />
      )}
      <div className="mt-2 flex justify-end">
        <button
          className="inline-flex h-6 max-w-[132px] items-center gap-1 rounded-[6px] border border-(--divider-subtle-color) px-2 text-[10.5px] font-semibold text-(--text-strong) transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60"
          disabled={disabled}
          onClick={onResume}
          title={t("room.workflow_resume_checkpoint")}
          type="button"
        >
          {disabled ? (
            <LoaderCircle className="h-3 w-3 shrink-0 animate-spin" />
          ) : (
            <UserCheck className="h-3 w-3 shrink-0" />
          )}
          <span className="truncate">{t("room.workflow_resume_checkpoint")}</span>
        </button>
      </div>
    </div>
  );
}

function WorkflowHumanCheckpointResponseFieldControl({
  field,
  onChange,
  value,
}: {
  field: WorkflowHumanCheckpointResponseField;
  onChange: (value: boolean | string) => void;
  value: boolean | string;
}) {
  const label = field.required ? `${field.title} *` : field.title;
  if (field.kind === "checkbox") {
    return (
      <label
        className="flex min-w-0 items-center gap-2 rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5 text-[11.5px] font-semibold text-(--text-default)"
        title={field.description || field.title}
      >
        <input
          checked={value === true}
          className="h-3.5 w-3.5 shrink-0 accent-[var(--accent)]"
          onChange={(event) => onChange(event.target.checked)}
          type="checkbox"
        />
        <span className="truncate">{label}</span>
      </label>
    );
  }
  return (
    <label
      className="block min-w-0 text-[10.5px] font-semibold uppercase text-(--text-soft)"
      title={field.description || field.title}
    >
      {label}
      {field.kind === "select" ? (
        <select
          className="mt-1 h-7 w-full rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 text-[11.5px] normal-case text-(--text-strong) outline-none focus:border-[var(--accent)]"
          onChange={(event) => onChange(event.target.value)}
          value={typeof value === "string" ? value : ""}
        >
          {!field.required ? <option value="" /> : null}
          {field.options.map((option) => (
            <option key={option} value={option}>
              {option}
            </option>
          ))}
        </select>
      ) : (
        <input
          className="mt-1 h-7 w-full rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 text-[11.5px] normal-case text-(--text-strong) outline-none focus:border-[var(--accent)]"
          onChange={(event) => onChange(event.target.value)}
          type={field.kind === "number" ? "number" : "text"}
          value={typeof value === "string" ? value : ""}
        />
      )}
    </label>
  );
}

function WorkflowHumanCheckpointRawResponseInput({
  draft,
  label,
  onDraftChange,
  placeholder,
}: {
  draft: string;
  label: string;
  onDraftChange: (value: string) => void;
  placeholder: string;
}) {
  return (
    <label className="mt-2 block min-w-0 text-[10.5px] font-semibold uppercase text-(--text-soft)">
      {label}
      <textarea
        className="mt-1 min-h-16 w-full resize-y rounded-[7px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5 text-[11.5px] normal-case leading-5 text-(--text-strong) outline-none focus:border-[var(--accent)]"
        onChange={(event) => onDraftChange(event.target.value)}
        placeholder={placeholder}
        spellCheck={false}
        value={draft}
      />
    </label>
  );
}

function workflow_human_checkpoint_issue_titles(issues: WorkflowHumanCheckpointResponseIssue[]): string {
  return issues.map((issue) => issue.title).filter((title) => title.trim()).join(", ");
}

interface WorkflowHumanCheckpointRow {
  key: string;
  label: string;
  title: string;
  value: string;
}

function workflow_human_checkpoint_rows(
  checkpoint: WorkflowHumanCheckpointSurface,
  labels: {
    checkpoint: string;
    key: string;
    metadata: string;
    phase: string;
    schema: string;
  },
): WorkflowHumanCheckpointRow[] {
  const rows: WorkflowHumanCheckpointRow[] = [];
  workflow_push_human_checkpoint_row(rows, "key", labels.key, checkpoint.key);
  workflow_push_human_checkpoint_row(rows, "checkpoint", labels.checkpoint, checkpoint.checkpoint);
  workflow_push_human_checkpoint_row(rows, "phase", labels.phase, checkpoint.phase);
  workflow_push_human_checkpoint_row(rows, "metadata", labels.metadata, checkpoint.metadata);
  workflow_push_human_checkpoint_row(rows, "schema", labels.schema, checkpoint.schema);
  return rows;
}

function workflow_push_human_checkpoint_row(
  rows: WorkflowHumanCheckpointRow[],
  key: string,
  label: string,
  value: unknown,
) {
  const summary = workflow_human_checkpoint_value_summary(value);
  if (!summary) {
    return;
  }
  rows.push({
    key,
    label,
    title: workflow_human_checkpoint_value_title(value),
    value: summary,
  });
}

function workflow_human_checkpoint_value_summary(value: unknown): string {
  if (typeof value === "string") {
    return value.trim();
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  if (Array.isArray(value)) {
    return `${value.length} items`;
  }
  const record = workflow_plain_record(value);
  if (record) {
    const keys = Object.keys(record).filter((key) => key.trim());
    return keys.length > 0 ? keys.slice(0, 4).join(", ") : "{}";
  }
  return "";
}

function workflow_human_checkpoint_value_title(value: unknown): string {
  if (typeof value === "string") {
    return value.trim();
  }
  try {
    const encoded = JSON.stringify(value);
    return typeof encoded === "string" ? encoded : workflow_human_checkpoint_value_summary(value);
  } catch {
    return workflow_human_checkpoint_value_summary(value);
  }
}

function workflow_plain_record(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function WorkflowRunStateList({ rows }: { rows: WorkflowRunStateRow[] }) {
  const { t } = useI18n();
  if (rows.length === 0) {
    return null;
  }
  return (
    <div className="mt-2 border-t border-(--divider-subtle-color) pt-2">
      <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
        {t("room.workflow_state")}
      </div>
      <div className="grid min-w-0 grid-cols-2 gap-x-2 gap-y-1 text-[10.5px] text-(--text-soft) max-sm:grid-cols-1">
        {rows.map((row) => (
          <div className="min-w-0" key={row.key} title={row.title}>
            <span className="font-semibold text-(--text-default)">{row.label}: </span>
            <span className="break-words">{row.value}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

function WorkflowCompletedResultList({ rows }: { rows: WorkflowCompletedResultRow[] }) {
  const { t } = useI18n();
  if (rows.length === 0) {
    return null;
  }
  return (
    <div className="mt-2 border-t border-(--divider-subtle-color) pt-2">
      <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
        {t("room.workflow_completed_results")}
      </div>
      <div className="space-y-1.5">
        {rows.map((row) => (
          <div
            className="rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5"
            key={row.key}
            title={row.title}
          >
            <div className="flex min-w-0 items-center justify-between gap-2">
              <div className="flex min-w-0 flex-col">
                <span className="truncate text-[11.5px] font-semibold text-(--text-strong)">
                  {row.label}
                </span>
                <span className="truncate text-[10.5px] text-(--text-soft)">
                  {row.callKey}
                </span>
              </div>
              <WorkflowStatusPill status={row.status} />
            </div>
            <p
              className={cn(
                "mt-1 line-clamp-2 text-[10.5px] leading-4",
                row.tone === "danger" ? "text-[#b45f48]" : "text-(--text-default)",
              )}
            >
              {row.summary}
            </p>
            {row.detail ? (
              <p className="mt-0.5 truncate text-[10px] text-(--text-soft)">
                {row.detail}
              </p>
            ) : null}
          </div>
        ))}
      </div>
    </div>
  );
}

function WorkflowLaunchDecisionList({ rows }: { rows: WorkflowLaunchDecisionRow[] }) {
  const { t } = useI18n();
  if (rows.length === 0) {
    return null;
  }
  return (
    <div className="mt-2 border-t border-(--divider-subtle-color) pt-2">
      <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
        {t("room.workflow_launch_decision")}
      </div>
      <div className="grid min-w-0 grid-cols-2 gap-x-2 gap-y-1 text-[10.5px] text-(--text-soft) max-sm:grid-cols-1">
        {rows.map((row) => (
          <div className="min-w-0" key={row.key} title={row.title ?? row.value}>
            <span className="font-semibold text-(--text-default)">{row.label}: </span>
            <span className="break-words">{row.value}</span>
          </div>
        ))}
      </div>
    </div>
  );
}

function WorkflowNodeRunDetailList({
  nodeRuns,
  relatedRuns,
}: {
  nodeRuns: WorkflowNodeRun[];
  relatedRuns: WorkflowRun[];
}) {
  const { t } = useI18n();
  return (
    <div className="mt-2 space-y-1.5">
      {nodeRuns.map((node_run) => {
        const childRun = workflow_child_run_for_node(node_run, relatedRuns);
        const hasChildRun = workflow_node_run_has_child(node_run);
        return (
          <div
            className="rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5"
            key={node_run.node_run_id}
          >
            <div className="flex min-w-0 items-center justify-between gap-2">
              <div className="flex min-w-0 items-center gap-1.5">
                <span className="truncate text-[11.5px] font-semibold text-(--text-strong)">
                  {node_run.node_key}
                </span>
                <WorkflowStatusPill status={node_run.status} />
              </div>
              <span className="shrink-0 text-[10.5px] text-(--text-soft)">
                {t("room.workflow_attempt_number", { attempt: node_run.attempt })}
              </span>
            </div>
            <div className="mt-1 grid min-w-0 grid-cols-2 gap-x-2 gap-y-1 text-[10.5px] text-(--text-soft)">
              {node_run.task_id ? (
                <WorkflowNodeRunField label={t("room.workflow_task_id")} value={node_run.task_id} />
              ) : null}
              {workflow_node_run_field(node_run, "workflow_checkpoint") ? (
                <WorkflowNodeRunField
                  label={t("room.workflow_checkpoint")}
                  value={workflow_node_run_field(node_run, "workflow_checkpoint")}
                />
              ) : null}
              {workflow_node_run_field(node_run, "workflow_call_key") ? (
                <WorkflowNodeRunField
                  label={t("room.workflow_call_key")}
                  value={workflow_node_run_field(node_run, "workflow_call_key")}
                />
              ) : null}
              {workflow_node_run_field(node_run, "workflow_phase") ? (
                <WorkflowNodeRunField
                  label={t("room.workflow_phase")}
                  value={workflow_node_run_field(node_run, "workflow_phase")}
                />
              ) : null}
              {workflow_node_run_field(node_run, "workflow_agent_type") ? (
                <WorkflowNodeRunField
                  label={t("room.workflow_agent_type")}
                  value={workflow_node_run_field(node_run, "workflow_agent_type")}
                />
              ) : null}
            </div>
            <WorkflowChildRunSummary childRun={childRun} nodeRun={node_run} />
            {node_run.error ? (
              <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-[#d97757]">{node_run.error}</p>
            ) : null}
            {!hasChildRun && workflow_node_run_output_text(node_run) ? (
              <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-(--text-default)">
                {workflow_node_run_output_text(node_run)}
              </p>
            ) : null}
          </div>
        );
      })}
    </div>
  );
}

function WorkflowChildRunSummary({
  childRun,
  nodeRun,
}: {
  childRun: WorkflowRun | null;
  nodeRun: WorkflowNodeRun;
}) {
  const { t } = useI18n();
  const childRunId = workflow_node_run_field(nodeRun, "child_run_id");
  const childWorkflowId = workflow_node_run_field(nodeRun, "child_workflow_id");
  const childStatus = childRun?.status ?? workflow_node_run_field(nodeRun, "status");
  const childSummary = childRun?.summary || workflow_node_run_output_text(nodeRun);
  const childPhase = childRun?.latest_phase || workflow_node_run_field(nodeRun, "workflow_phase");
  const childProgress = childRun ? workflowRunProgressFromSurface(childRun) : null;
  const childRunReused = workflow_node_run_flag(nodeRun, "child_run_reused");
  const childNextAction = workflow_recovery_action_label(childRun?.recovery?.next_action ?? "", {
    wait_for_active_nodes: t("room.workflow_waiting"),
    retry_workflow_node: t("room.workflow_retry_node"),
    retry_failed_script: t("room.workflow_retry_script"),
    resume_workflow: t("room.workflow_resume"),
    redispatch_active_nodes: t("room.workflow_recover_stale_node"),
    pause_workflow: t("room.workflow_pause"),
    cancel_workflow: t("room.workflow_cancel_run"),
  });
  if (!childRunId && !childWorkflowId) {
    return null;
  }
  return (
    <div className="mt-1.5 border-t border-(--divider-subtle-color) pt-1.5">
      <div className="flex min-w-0 items-center gap-1.5 text-[10.5px] font-semibold text-(--text-default)">
        <Workflow className="h-3 w-3 shrink-0 text-[var(--accent)]" />
        <span className="truncate">{t("room.workflow_child_run")}</span>
        {childStatus ? <WorkflowStatusPill status={childStatus} /> : null}
      </div>
      <div className="mt-1 grid min-w-0 grid-cols-2 gap-x-2 gap-y-1 text-[10.5px] text-(--text-soft)">
        {childRunId ? (
          <WorkflowNodeRunField label={t("room.workflow_child_run_id")} value={short_identifier(childRunId)} />
        ) : null}
        {childWorkflowId ? (
          <WorkflowNodeRunField label={t("room.workflow_child_workflow")} value={short_identifier(childWorkflowId)} />
        ) : null}
        {childRunReused ? (
          <WorkflowNodeRunField label={t("room.workflow_child_recovery")} value={t("room.workflow_child_run_reused")} />
        ) : null}
        {childPhase ? (
          <WorkflowNodeRunField label={t("room.workflow_phase")} value={childPhase} />
        ) : null}
        {childProgress && childProgress.nodeCount > 0 ? (
          <WorkflowNodeRunField
            label={t("room.workflow_progress")}
            value={t("room.workflow_node_attempts", {
              completed: childProgress.completedNodeCount,
              total: childProgress.nodeCount,
              failed: childProgress.failedNodeCount,
              running: childProgress.runningNodeCount,
            })}
          />
        ) : null}
        {childNextAction ? (
          <WorkflowNodeRunField label={t("room.workflow_next_action")} value={childNextAction} />
        ) : null}
      </div>
      {childSummary ? (
        <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-(--text-default)">
          {childSummary}
        </p>
      ) : null}
    </div>
  );
}

function workflow_recovery_action_label(action: string, labels: Record<string, string>): string {
  if (!action || action === "none") {
    return "";
  }
  return labels[action] ?? workflow_readable_identifier(action);
}

function WorkflowArtifactList({ artifacts }: { artifacts: WorkflowArtifact[] }) {
  const { t } = useI18n();
  return (
    <div className="mt-2 border-t border-(--divider-subtle-color) pt-2">
      <div className="mb-1 text-[10.5px] font-semibold uppercase text-(--text-soft)">
        {t("room.workflow_artifacts")}
      </div>
      <div className="space-y-1.5">
        {artifacts.map((artifact) => (
          <div
            className="rounded-[6px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2 py-1.5"
            key={artifact.artifact_id}
          >
            <div className="flex min-w-0 items-center gap-1.5">
              <FileText className="h-3 w-3 shrink-0 text-(--icon-muted)" />
              <span className="truncate text-[11.5px] font-semibold text-(--text-strong)">
                {artifact.title}
              </span>
              <span className="shrink-0 rounded-[5px] border border-(--divider-subtle-color) px-1.5 py-0.5 text-[9.5px] uppercase text-(--text-soft)">
                {artifact.kind}
              </span>
            </div>
            {workflow_artifact_preview(artifact) ? (
              <p className="mt-1 line-clamp-2 break-words text-[10.5px] leading-4 text-(--text-default)">
                {workflow_artifact_preview(artifact)}
              </p>
            ) : null}
          </div>
        ))}
      </div>
    </div>
  );
}

function WorkflowNodeRunField({ label, value }: { label: string; value: string }) {
  return (
    <div className="min-w-0">
      <span className="shrink-0 font-semibold text-(--text-default)">{label}: </span>
      <span className="break-all">{value}</span>
    </div>
  );
}

function WorkflowRunEventList({ events }: { events: WorkflowEvent[] }) {
  if (events.length === 0) {
    return null;
  }
  return (
    <div className="mt-2 space-y-1">
      {events.map((event) => {
        const details = workflowEventDetails(event);
        return (
          <div className="min-w-0 text-[10.5px] text-(--text-soft)" key={event.event_id}>
            <div className="flex min-w-0 items-center gap-1.5">
              <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-[var(--accent)] opacity-65" />
              <span className="shrink-0 font-semibold text-(--text-default)">{workflow_event_label(event.event_type)}</span>
              {event.message ? <span className="min-w-0 truncate">{event.message}</span> : null}
            </div>
            {details.length > 0 ? (
              <div className="ml-3 mt-1 flex min-w-0 flex-wrap gap-1">
                {details.map((detail) => (
                  <span
                    className="max-w-full truncate rounded-[5px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-1.5 py-0.5"
                    key={detail}
                    title={detail}
                  >
                    {detail}
                  </span>
                ))}
              </div>
            ) : null}
          </div>
        );
      })}
    </div>
  );
}

function workflow_child_run_for_node(
  node_run: WorkflowNodeRun,
  relatedRuns: WorkflowRun[],
): WorkflowRun | null {
  const child_run_id = workflow_node_run_field(node_run, "child_run_id");
  if (!child_run_id) {
    return null;
  }
  return relatedRuns.find((run) => run.run_id === child_run_id) ?? null;
}

function workflow_node_run_has_child(node_run: WorkflowNodeRun): boolean {
  return Boolean(
    workflow_node_run_field(node_run, "child_run_id") ||
      workflow_node_run_field(node_run, "child_workflow_id"),
  );
}

function workflow_node_run_output_text(node_run: WorkflowNodeRun): string {
  const output = node_run.output;
  if (!output) {
    return "";
  }
  const patch = output.patch;
  if (patch && typeof patch === "object" && !Array.isArray(patch)) {
    const summary = string_record_value(patch as Record<string, unknown>, "summary");
    if (summary) {
      return summary;
    }
  }
  for (const key of ["summary", "content", "description", "message"]) {
    const value = string_record_value(output, key);
    if (value) {
      return value;
    }
  }
  return "";
}

function workflow_artifact_preview(artifact: WorkflowArtifact): string {
  return (artifact.uri || artifact.content || "").trim();
}

function string_record_value(record: Record<string, unknown> | undefined, key: string): string {
  const value = record?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function short_identifier(value: string): string {
  return value.length > 8 ? value.slice(0, 8) : value;
}

function workflow_readable_identifier(value: string): string {
  return value
    .split(/[_-]+/)
    .map((part) => part.trim())
    .filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
    .join(" ");
}

interface WorkflowRunGoalScopeBinding {
  goal_id: string | null;
  goal_scope: WorkflowRunGoalScope;
}

async function workflow_run_goal_scope(
  session_key: string | null,
): Promise<WorkflowRunGoalScopeBinding> {
  if (!session_key) {
    return { goal_id: null, goal_scope: "room" };
  }
  const goal = await getCurrentGoalApi(session_key);
  if (goal?.id) {
    return { goal_id: goal.id, goal_scope: "current_goal" };
  }
  return { goal_id: null, goal_scope: "unbound" };
}

function workflow_resume_scan_key(
  room_id: string | null,
  conversation_id: string | null,
  goal_scope: WorkflowRunGoalScopeBinding,
): string {
  return [
    room_id ?? "",
    conversation_id ?? "",
    goal_scope.goal_scope,
    goal_scope.goal_id ?? "",
  ].join(":");
}

function workflow_goal_event_matches_session(
  event: EventMessage,
  session_key: string | null,
): boolean {
  if (!session_key || !WORKFLOW_GOAL_EVENT_TYPES.has(event.event_type)) {
    return false;
  }
  const event_session_key = typeof event.data?.session_key === "string"
    ? event.data.session_key
    : event.session_key;
  return event_session_key === session_key;
}

function workflow_event_matches_room(
  event: EventMessage,
  room_id: string | null,
  conversation_id: string | null,
): boolean {
  const event_room_id = typeof event.data?.room_id === "string" ? event.data.room_id : event.room_id;
  const event_conversation_id = typeof event.data?.conversation_id === "string"
    ? event.data.conversation_id
    : event.conversation_id;
  if (event_room_id && room_id && event_room_id !== room_id) {
    return false;
  }
  if (event_conversation_id && conversation_id && event_conversation_id !== conversation_id) {
    return false;
  }
  return true;
}

function workflow_event_label(event_type: string): string {
  switch (event_type) {
    case "script_yielded":
      return "Script";
    case "script_waiting_for_human":
      return "Waiting";
    case "script_completed":
      return "Done";
    case "node_dispatch_started":
    case "node_retry_dispatched":
    case "node_room_dispatch_started":
      return "Dispatch";
    case "node_task_running":
      return "Node";
    case "node_task_succeeded":
      return "Done";
    case "node_task_failed":
      return "Failed";
    case "node_retry_queued":
      return "Retry";
    case "run_resumed":
      return "Resume";
    case "run_paused":
      return "Pause";
    case "run_cancelled":
      return "Cancel";
    default:
      return event_type.replaceAll("_", " ");
  }
}

function WorkflowStatusPill({ status }: { status: string }) {
  return (
    <span className="shrink-0 rounded-full border border-(--divider-subtle-color) px-2 py-0.5 text-[10px] font-semibold uppercase text-(--text-soft)">
      {status}
    </span>
  );
}

function WorkflowRunStatusIcon({ status }: { status: WorkflowRunStatus }) {
  if (status === "succeeded") {
    return <CheckCircle2 className="h-3.5 w-3.5 shrink-0 text-[#788c5d]" />;
  }
  if (status === "failed" || status === "cancelled") {
    return <AlertCircle className="h-3.5 w-3.5 shrink-0 text-[#d97757]" />;
  }
  if (status === "running") {
    return <LoaderCircle className="h-3.5 w-3.5 shrink-0 animate-spin text-[#6a9bcc]" />;
  }
  return <CircleDot className="h-3.5 w-3.5 shrink-0 text-(--icon-muted)" />;
}

function workflow_run_status_label(status: WorkflowRunStatus): string {
  switch (status) {
    case "queued":
      return "Queued";
    case "running":
      return "Running";
    case "paused":
      return "Paused";
    case "succeeded":
      return "Succeeded";
    case "failed":
      return "Failed";
    case "cancelled":
      return "Cancelled";
    default:
      return status;
  }
}

function EmptyWorkflowList({ isLoading }: { isLoading: boolean }) {
  const { t } = useI18n();
  return (
    <div className="rounded-[8px] border border-dashed border-(--divider-subtle-color) px-4 py-7 text-center">
      {isLoading ? (
        <LoaderCircle className="mx-auto h-4 w-4 animate-spin text-(--icon-muted)" />
      ) : (
        <Workflow className="mx-auto h-4 w-4 text-(--icon-muted)" />
      )}
      <p className="mt-3 text-[12px] font-semibold text-(--text-strong)">
        {isLoading ? t("common.loading") : t("room.workflow_empty_title")}
      </p>
      <p className="mt-1 text-[11px] leading-5 text-(--text-soft)">
        {t("room.workflow_empty_description")}
      </p>
    </div>
  );
}

function WorkflowEmptyState({
  isCreating,
  onCreate,
}: {
  isCreating: boolean;
  onCreate: () => void;
}) {
  const { t } = useI18n();
  return (
    <div className="flex h-full min-h-[360px] items-center justify-center">
      <div className="max-w-[420px] text-center">
        <div className="mx-auto flex h-11 w-11 items-center justify-center rounded-full border border-(--surface-avatar-border) bg-(--surface-avatar-background) text-(--icon-default) shadow-(--surface-avatar-shadow)">
          <Workflow className="h-4.5 w-4.5" />
        </div>
        <h3 className="mt-4 text-[17px] font-black text-(--text-strong)">
          {t("room.workflow_empty_title")}
        </h3>
        <p className="mt-2 text-[12.5px] leading-6 text-(--text-soft)">
          {t("room.workflow_empty_description")}
        </p>
        <button
          className="mt-5 inline-flex h-8 items-center gap-1.5 rounded-[7px] border border-[color:color-mix(in_srgb,#d97757_52%,var(--divider-subtle-color)_48%)] bg-[color:color-mix(in_srgb,#d97757_10%,var(--surface-panel-background)_90%)] px-3 text-[12px] font-semibold text-(--text-strong) transition hover:border-[#d97757]"
          disabled={isCreating}
          onClick={onCreate}
          type="button"
        >
          {isCreating ? (
            <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
          ) : (
            <Plus className="h-3.5 w-3.5" />
          )}
          {t("room.workflow_new")}
        </button>
      </div>
    </div>
  );
}
