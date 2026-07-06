"use client";

import { ReactNode, useCallback, useEffect, useMemo, useState } from "react";
import {
  AlertCircle,
  ArrowRight,
  CheckCircle2,
  CircleDot,
  Code2,
  Command,
  GitBranch,
  LoaderCircle,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  Save,
  Workflow,
  X,
} from "lucide-react";

import {
  WORKFLOW_MUTATED_EVENT,
  create_workflow_api,
  create_workflow_run_with_current_goal_api,
  list_workflow_commands_api,
  list_workflow_runs_api,
  list_workflows_api,
  retry_workflow_node_run_api,
  update_workflow_api,
} from "@/lib/api/workflow-api";
import { build_room_shared_session_key } from "@/lib/conversation/session-key";
import { cn, format_relative_time } from "@/lib/utils";
import { get_desktop_websocket_protocols } from "@/config/desktop-runtime";
import { get_agent_ws_url } from "@/config/options";
import { useAppEventSubscription, useWebSocket } from "@/lib/websocket";
import { useI18n } from "@/shared/i18n/i18n-context";
import { WorkspaceSurfaceToolbarAction } from "@/shared/ui/workspace/surface/workspace-surface-header";
import { WorkspaceSurfaceView } from "@/shared/ui/workspace/surface/workspace-surface-view";
import type {
  UpdateWorkflowDefinitionInput,
  WorkflowEvent,
  WorkflowCommand,
  WorkflowDefinition,
  WorkflowNode,
  WorkflowNodeRun,
  WorkflowRun,
  WorkflowRunStatus,
} from "@/types/conversation/workflow";
import type { EventMessage } from "@/types/conversation/message";

const WORKFLOW_ACTIVE_REFRESH_INTERVAL_MS = 3000;

interface RoomWorkflowSurfaceProps {
  room_id: string | null;
  conversation_id: string | null;
  header_action?: ReactNode;
}

export function RoomWorkflowSurface({
  room_id,
  conversation_id,
  header_action,
}: RoomWorkflowSurfaceProps) {
  const { t } = useI18n();
  const [definitions, set_definitions] = useState<WorkflowDefinition[]>([]);
  const [runs, set_runs] = useState<WorkflowRun[]>([]);
  const [commands, set_commands] = useState<WorkflowCommand[]>([]);
  const [selected_workflow_id, set_selected_workflow_id] = useState<string | null>(null);
  const [is_loading, set_is_loading] = useState(false);
  const [is_creating, set_is_creating] = useState(false);
  const [running_workflow_id, set_running_workflow_id] = useState<string | null>(null);
  const [updating_workflow_id, set_updating_workflow_id] = useState<string | null>(null);
  const [retrying_node_run_id, set_retrying_node_run_id] = useState<string | null>(null);
  const [error_message, set_error_message] = useState<string | null>(null);
  const ws_url = get_agent_ws_url();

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

  const has_active_runs = useMemo(() => runs.some(is_workflow_run_active), [runs]);

  const reload = useCallback(async (options?: { silent?: boolean }) => {
    if (!options?.silent) {
      set_is_loading(true);
      set_error_message(null);
    }
    try {
      const [definition_list, run_list, command_list] = await Promise.all([
        list_workflows_api({ room_id }),
        list_workflow_runs_api({ room_id, conversation_id, limit: 30 }),
        list_workflow_commands_api({ room_id }),
      ]);
      set_definitions(definition_list.items);
      set_runs(run_list.items);
      set_commands(command_list.items);
      set_selected_workflow_id((current) => {
        if (current && definition_list.items.some((item) => item.workflow_id === current)) {
          return current;
        }
        return definition_list.items[0]?.workflow_id ?? null;
      });
    } catch (error) {
      if (!options?.silent) {
        set_error_message(error instanceof Error ? error.message : t("common.request_failed"));
      }
    } finally {
      if (!options?.silent) {
        set_is_loading(false);
      }
    }
  }, [conversation_id, room_id, t]);

  const handle_realtime_message = useCallback((raw_message: unknown) => {
    const event = raw_message as EventMessage;
    if (event.event_type !== "workflow_changed") {
      return;
    }
    if (!workflow_event_matches_room(event, room_id, conversation_id)) {
      return;
    }
    if (typeof document !== "undefined" && document.visibilityState !== "visible") {
      return;
    }
    void reload({ silent: true });
  }, [conversation_id, reload, room_id]);

  const { send: ws_send, state: ws_state } = useWebSocket({
    url: ws_url,
    protocols: get_desktop_websocket_protocols(),
    auto_connect: true,
    reconnect: true,
    heartbeat_interval: 30000,
    on_message: handle_realtime_message,
  });

  useAppEventSubscription(ws_send, ws_state);

  useEffect(() => {
    void reload();
  }, [reload]);

  useEffect(() => {
    if (typeof window === "undefined") {
      return;
    }
    const handle_workflow_mutated = (event: Event) => {
      const detail = (event as CustomEvent<Record<string, unknown>>).detail ?? {};
      const event_room_id = typeof detail.room_id === "string" ? detail.room_id : null;
      const event_conversation_id = typeof detail.conversation_id === "string" ? detail.conversation_id : null;
      if (event_room_id && room_id && event_room_id !== room_id) {
        return;
      }
      if (event_conversation_id && conversation_id && event_conversation_id !== conversation_id) {
        return;
      }
      void reload({ silent: true });
    };
    window.addEventListener(WORKFLOW_MUTATED_EVENT, handle_workflow_mutated);
    return () => window.removeEventListener(WORKFLOW_MUTATED_EVENT, handle_workflow_mutated);
  }, [conversation_id, reload, room_id]);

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
    if (!room_id) {
      set_error_message(t("room.workflow_room_required"));
      return;
    }
    set_is_creating(true);
    set_error_message(null);
    try {
      const suffix = Date.now().toString(36).slice(-5);
      const created = await create_workflow_api({
        scope: "room",
        room_id,
        name: `room-orchestration-${suffix}`,
        title: t("room.workflow_default_title"),
        description: t("room.workflow_default_description"),
        command_name: `room-flow-${suffix}`,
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
      await create_workflow_run_with_current_goal_api(workflow.workflow_id, {
        room_id,
        conversation_id,
        session_key: conversation_id ? build_room_shared_session_key(conversation_id) : null,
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
      const updated = await update_workflow_api(workflow.workflow_id, input);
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
    set_retrying_node_run_id(node_run.node_run_id);
    set_error_message(null);
    try {
      await retry_workflow_node_run_api(run.run_id, node_run.node_run_id, {
        reason: "Retry requested from Room workflow surface.",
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

  const action = (
    <div className="flex items-center gap-3">
      {header_action}
      <WorkspaceSurfaceToolbarAction
        aria_label={t("room.workflow_refresh")}
        disabled={is_loading}
        onClick={() => void reload()}
        title={t("room.workflow_refresh")}
      >
        <RefreshCw className={cn("h-3.5 w-3.5", is_loading && "animate-spin")} />
        <span className="hidden xl:inline">{t("room.workflow_refresh")}</span>
      </WorkspaceSurfaceToolbarAction>
      <WorkspaceSurfaceToolbarAction
        aria_label={t("room.workflow_new")}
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
      action={action}
      body_class_name="px-3 py-3 sm:px-4 xl:px-5"
      body_scrollable={false}
      content_class_name="flex h-full min-h-0 min-w-0 gap-4"
      eyebrow={t("room.workflows")}
      max_width_class_name="max-w-none"
      show_eyebrow={false}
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
                  is_active={selected_definition?.workflow_id === definition.workflow_id}
                  key={definition.workflow_id}
                  on_select={() => set_selected_workflow_id(definition.workflow_id)}
                />
              ))
            ) : (
              <EmptyWorkflowList is_loading={is_loading} />
            )}
          </div>
        </div>

        <div className="mt-4 border-t border-(--divider-subtle-color) pt-3">
          <div className="mb-2 inline-flex items-center gap-1.5 text-[11px] font-semibold uppercase text-(--text-soft)">
            <Command className="h-3.5 w-3.5 text-(--icon-muted)" />
            {t("room.workflow_commands")}
          </div>
          <div className="space-y-1.5">
            {commands.slice(0, 6).map((command) => (
              <div
                className="flex min-w-0 items-center justify-between gap-2 rounded-[7px] border border-(--divider-subtle-color) bg-(--surface-panel-background) px-2.5 py-1.5"
                key={`${command.source}:${command.command_name}`}
              >
                <code className="truncate text-[11px] font-semibold text-(--text-strong)">/{command.command_name}</code>
                <span className="shrink-0 text-[10px] text-(--text-soft)">{command.source}</span>
              </div>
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
            is_running={running_workflow_id === selected_definition.workflow_id}
            is_updating={updating_workflow_id === selected_definition.workflow_id}
            on_run={() => void handle_run_workflow(selected_definition)}
            on_update={(input) => handle_update_workflow(selected_definition, input)}
            on_retry_node_run={(run, node_run) => void handle_retry_node_run(run, node_run)}
            retrying_node_run_id={retrying_node_run_id}
            runs={selected_runs}
          />
        ) : (
          <WorkflowEmptyState
            is_creating={is_creating}
            on_create={() => void handle_create_workflow()}
          />
        )}
      </section>
    </WorkspaceSurfaceView>
  );
}

function WorkflowDefinitionItem({
  definition,
  is_active,
  on_select,
}: {
  definition: WorkflowDefinition;
  is_active: boolean;
  on_select: () => void;
}) {
  return (
    <button
      className={cn(
        "w-full rounded-[8px] border px-3 py-2.5 text-left transition duration-(--motion-duration-fast) ease-out",
        is_active
          ? "border-[color:color-mix(in_srgb,#d97757_48%,var(--divider-subtle-color)_52%)] bg-[color:color-mix(in_srgb,#faf9f5_74%,var(--surface-panel-background)_26%)]"
          : "border-(--divider-subtle-color) bg-transparent hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background)",
      )}
      onClick={on_select}
      type="button"
    >
      <div className="flex min-w-0 items-center justify-between gap-2">
        <span className="truncate text-[13px] font-semibold text-(--text-strong)">{definition.title}</span>
        <WorkflowStatusPill status={definition.status} />
      </div>
      <p className="mt-1 line-clamp-2 text-[11.5px] leading-5 text-(--text-soft)">
        {definition.description || definition.name}
      </p>
      {definition.command_enabled && definition.command_name ? (
        <code className="mt-2 inline-flex max-w-full items-center rounded-[5px] bg-[color:color-mix(in_srgb,#141413_6%,transparent)] px-1.5 py-0.5 text-[10.5px] font-semibold text-(--text-default)">
          /{definition.command_name}
        </code>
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
  is_running,
  is_updating,
  runs,
  on_run,
  on_update,
  on_retry_node_run,
  retrying_node_run_id,
}: {
  definition: WorkflowDefinition;
  is_running: boolean;
  is_updating: boolean;
  runs: WorkflowRun[];
  on_run: () => void;
  on_update: (input: UpdateWorkflowDefinitionInput) => Promise<void>;
  on_retry_node_run: (run: WorkflowRun, node_run: WorkflowNodeRun) => void;
  retrying_node_run_id: string | null;
}) {
  const { t } = useI18n();
  const nodes = definition.nodes ?? [];
  const phases = workflow_definition_phases(definition);
  const is_file_workflow = definition.metadata?.source === "file";
  const can_run = definition.status === "active";
  const [is_editing, set_is_editing] = useState(false);
  const [draft, set_draft] = useState(() => workflow_definition_draft(definition));
  useEffect(() => {
    set_is_editing(false);
    set_draft(workflow_definition_draft(definition));
  }, [definition]);
  const save_definition = async () => {
    try {
      await on_update({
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
        </div>
        <div className="flex shrink-0 items-center gap-2">
          {is_editing ? (
            <>
              <WorkspaceSurfaceToolbarAction
                aria_label={t("room.workflow_cancel_edit")}
                disabled={is_updating}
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
                aria_label={t("room.workflow_save")}
                disabled={is_updating || !draft.script.trim()}
                onClick={() => void save_definition()}
                title={t("room.workflow_save")}
                tone="primary"
              >
                {is_updating ? (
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
                  aria_label={t("room.workflow_edit")}
                  onClick={() => set_is_editing(true)}
                  title={t("room.workflow_edit")}
                >
                  <Pencil className="h-3.5 w-3.5" />
                  {t("room.workflow_edit")}
                </WorkspaceSurfaceToolbarAction>
              ) : null}
              <WorkspaceSurfaceToolbarAction
                aria_label={t("room.workflow_run")}
                disabled={is_running || !can_run}
                onClick={on_run}
                title={can_run ? t("room.workflow_run") : definition.status}
                tone="primary"
              >
                {is_running ? (
                  <LoaderCircle className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Play className="h-3.5 w-3.5" />
                )}
                {is_running ? t("room.workflow_running") : t("room.workflow_run")}
              </WorkspaceSurfaceToolbarAction>
            </>
          )}
        </div>
      </div>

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
              {runs.slice(0, 6).map((run) => (
                <WorkflowRunItem
                  key={run.run_id}
                  on_retry_node_run={on_retry_node_run}
                  retrying_node_run_id={retrying_node_run_id}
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

function WorkflowRunItem({
  run,
  on_retry_node_run,
  retrying_node_run_id,
}: {
  run: WorkflowRun;
  on_retry_node_run: (run: WorkflowRun, node_run: WorkflowNodeRun) => void;
  retrying_node_run_id: string | null;
}) {
  const { t } = useI18n();
  const label = workflow_run_status_label(run.status);
  const timestamp = Date.parse(run.created_at);
  const node_runs = run.node_runs ?? [];
  const recent_events = (run.events ?? []).slice(-3).reverse();
  const completed_node_count = node_runs.filter((node_run) =>
    ["succeeded", "failed", "skipped", "cancelled"].includes(node_run.status),
  ).length;
  const failed_node_count = node_runs.filter((node_run) => node_run.status === "failed").length;
  const retryable_node_runs = latest_retryable_node_runs(node_runs);
  return (
    <div className="rounded-[8px] border border-(--divider-subtle-color) px-3 py-2.5">
      <div className="flex min-w-0 items-center justify-between gap-2">
        <div className="flex min-w-0 items-center gap-2">
          <WorkflowRunStatusIcon status={run.status} />
          <span className="truncate text-[12.5px] font-semibold text-(--text-strong)">{label}</span>
        </div>
        <span className="shrink-0 text-[10.5px] text-(--text-soft)">
          {Number.isFinite(timestamp) ? format_relative_time(timestamp) : ""}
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
      {node_runs.length > 0 ? (
        <>
          <div className="mt-2 flex items-center justify-between gap-2">
            <div className="flex min-w-0 items-center gap-1.5 text-[10.5px] text-(--text-soft)">
              <GitBranch className="h-3 w-3 shrink-0 text-(--icon-muted)" />
              <span className="truncate">
                {t("room.workflow_node_attempts", {
                  done: completed_node_count,
                  total: node_runs.length,
                  failed: failed_node_count,
                })}
              </span>
            </div>
            {retryable_node_runs.length > 0 ? (
              <div className="flex shrink-0 flex-wrap justify-end gap-1">
                {retryable_node_runs.map((node_run) => (
                  <button
                    className="inline-flex h-6 max-w-[124px] items-center gap-1 rounded-[6px] border border-(--divider-subtle-color) px-2 text-[10.5px] font-semibold text-(--text-strong) transition hover:border-(--surface-interactive-hover-border) hover:bg-(--surface-hover-background) disabled:cursor-not-allowed disabled:opacity-60"
                    disabled={retrying_node_run_id === node_run.node_run_id}
                    key={node_run.node_run_id}
                    onClick={() => on_retry_node_run(run, node_run)}
                    title={`${t("room.workflow_retry_node")}: ${node_run.node_key}`}
                    type="button"
                  >
                    {retrying_node_run_id === node_run.node_run_id ? (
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
            <WorkflowNodeRunDetailList node_runs={node_runs} />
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
    </div>
  );
}

function WorkflowNodeRunDetailList({ node_runs }: { node_runs: WorkflowNodeRun[] }) {
  const { t } = useI18n();
  return (
    <div className="mt-2 space-y-1.5">
      {node_runs.map((node_run) => (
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
          </div>
          {node_run.error ? (
            <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-[#d97757]">{node_run.error}</p>
          ) : null}
          {workflow_node_run_output_text(node_run) ? (
            <p className="mt-1 line-clamp-2 text-[10.5px] leading-4 text-(--text-default)">
              {workflow_node_run_output_text(node_run)}
            </p>
          ) : null}
        </div>
      ))}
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
      {events.map((event) => (
        <div className="flex min-w-0 items-center gap-1.5 text-[10.5px] text-(--text-soft)" key={event.event_id}>
          <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-[var(--accent)] opacity-65" />
          <span className="shrink-0 font-semibold text-(--text-default)">{workflow_event_label(event.event_type)}</span>
          {event.message ? <span className="min-w-0 truncate">{event.message}</span> : null}
        </div>
      ))}
    </div>
  );
}

function latest_retryable_node_runs(node_runs: WorkflowNodeRun[]): WorkflowNodeRun[] {
  const by_node_key = new Map<string, WorkflowNodeRun>();
  for (const node_run of node_runs) {
    const current = by_node_key.get(node_run.node_key);
    if (!current || node_run.attempt > current.attempt) {
      by_node_key.set(node_run.node_key, node_run);
    }
  }
  return Array.from(by_node_key.values()).filter((node_run) =>
    ["failed", "cancelled", "skipped"].includes(node_run.status),
  );
}

function workflow_node_run_field(node_run: WorkflowNodeRun, key: string): string {
  const output_value = string_record_value(node_run.output, key);
  if (output_value) {
    return output_value;
  }
  const input_value = string_record_value(node_run.input, key);
  if (input_value) {
    return input_value;
  }
  const metadata = node_run.input?.metadata;
  if (metadata && typeof metadata === "object" && !Array.isArray(metadata)) {
    return string_record_value(metadata as Record<string, unknown>, key);
  }
  if (key === "workflow_checkpoint") {
    return string_record_value(node_run.input, "checkpoint");
  }
  if (key === "workflow_call_key") {
    return string_record_value(node_run.input, "call_key");
  }
  if (key === "workflow_phase") {
    return string_record_value(node_run.input, "phase");
  }
  return "";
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

function string_record_value(record: Record<string, unknown> | undefined, key: string): string {
  const value = record?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function short_identifier(value: string): string {
  return value.length > 8 ? value.slice(0, 8) : value;
}

function is_workflow_run_active(run: WorkflowRun): boolean {
  return run.status === "queued" || run.status === "running";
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
    case "script_completed":
      return "Done";
    case "node_dispatch_started":
    case "node_retry_dispatched":
      return "Dispatch";
    case "node_task_running":
      return "Node";
    case "node_task_succeeded":
      return "Done";
    case "node_task_failed":
      return "Failed";
    case "node_retry_queued":
      return "Retry";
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

function EmptyWorkflowList({ is_loading }: { is_loading: boolean }) {
  const { t } = useI18n();
  return (
    <div className="rounded-[8px] border border-dashed border-(--divider-subtle-color) px-4 py-7 text-center">
      {is_loading ? (
        <LoaderCircle className="mx-auto h-4 w-4 animate-spin text-(--icon-muted)" />
      ) : (
        <Workflow className="mx-auto h-4 w-4 text-(--icon-muted)" />
      )}
      <p className="mt-3 text-[12px] font-semibold text-(--text-strong)">
        {is_loading ? t("common.loading") : t("room.workflow_empty_title")}
      </p>
      <p className="mt-1 text-[11px] leading-5 text-(--text-soft)">
        {t("room.workflow_empty_description")}
      </p>
    </div>
  );
}

function WorkflowEmptyState({
  is_creating,
  on_create,
}: {
  is_creating: boolean;
  on_create: () => void;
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
          disabled={is_creating}
          onClick={on_create}
          type="button"
        >
          {is_creating ? (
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
