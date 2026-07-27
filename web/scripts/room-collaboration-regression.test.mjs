import assert from "node:assert/strict";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import ReactMarkdown from "react-markdown";

import { createServer } from "vite";

const webRoot = fileURLToPath(new URL("..", import.meta.url));
const server = await createServer({
  configFile: false,
  logLevel: "silent",
  resolve: { alias: { "@": path.join(webRoot, "src") } },
  root: webRoot,
  server: { middlewareMode: true },
});

test.after(async () => {
  await server.close();
});

test("会话标签只按稳定宽度约束进入溢出态", async () => {
  const {
    calculateConversationTabWidths,
    CONVERSATION_TABS_VIEWPORT_INSET,
    hasConversationTabsOverflow,
  } = await server.ssrLoadModule(
    "/src/shared/ui/workspace/controls/conversation-tabs/conversation-tabs-model.ts",
  );

  assert.equal(
    hasConversationTabsOverflow({
      conversationCount: 2,
      hasCreateButton: true,
      hasLeadingControl: true,
      trackWidth: 400,
    }),
    false,
    "标签仍可按最小可读宽度完整排布时不应进入溢出态",
  );
  assert.equal(
    hasConversationTabsOverflow({
      conversationCount: 4,
      hasCreateButton: true,
      hasLeadingControl: true,
      trackWidth: 400,
    }),
    true,
    "只有稳定宽度约束确认放不下全部标签时才进入溢出态",
  );
  assert.equal(
    hasConversationTabsOverflow({
      conversationCount: 4,
      hasCreateButton: true,
      hasLeadingControl: true,
      trackWidth: 700,
    }),
    false,
    "轨道扩宽后应直接退出溢出态而不依赖动画中的 DOM 尺寸",
  );
  assert.equal(CONVERSATION_TABS_VIEWPORT_INSET, 4);
  assert.equal(
    calculateConversationTabWidths({
      activeConversationId: "single",
      hasCreateButton: true,
      hasLeadingControl: true,
      hasTabsOverflow: false,
      orderedConversations: [{ conversation_id: "single" }],
      trackWidth: 400,
    }).get("single"),
    328,
    "单个标签应扣除右端固定创建入口和中央留白，不再为独立动作胶囊预留间距",
  );
});

test("会话标签暴露稳定的活动与非活动状态类", async () => {
  const { resolveWorkspaceConversationTabPresentation } =
    await server.ssrLoadModule(
      "/src/shared/ui/workspace/controls/conversation-tabs/workspace-conversation-tab-model.ts",
    );
  const active = resolveWorkspaceConversationTabPresentation({
    canClose: true,
    externalSessionLabel: null,
    isActive: true,
    title: "active",
  });
  const inactive = resolveWorkspaceConversationTabPresentation({
    canClose: true,
    externalSessionLabel: null,
    isActive: false,
    title: "inactive",
  });

  assert.match(
    active.rootClassName,
    /\bworkspace-surface-header-conversation-tab\b/,
  );
  assert.match(active.rootClassName, /\bworkspace-surface-header-active-tab\b/);
  assert.doesNotMatch(
    active.rootClassName,
    /\bworkspace-surface-header-inactive-tab\b/,
  );
  assert.match(
    inactive.rootClassName,
    /\bworkspace-surface-header-conversation-tab\b/,
  );
  assert.match(
    inactive.rootClassName,
    /\bworkspace-surface-header-inactive-tab\b/,
  );
  assert.doesNotMatch(
    inactive.rootClassName,
    /\bworkspace-surface-header-active-tab\b/,
  );
});

test("会话标签显式映射滚轮与触控板并在边界放行", async () => {
  const { scrollConversationTabsByWheel } = await server.ssrLoadModule(
    "/src/shared/ui/workspace/controls/conversation-tabs/use-conversation-tabs-scroll.ts",
  );
  const viewport = {
    clientWidth: 200,
    scrollLeft: 100,
    scrollWidth: 600,
  };

  assert.equal(
    scrollConversationTabsByWheel(
      viewport,
      { deltaMode: 0, deltaX: 0, deltaY: 40 },
    ),
    true,
  );
  assert.equal(viewport.scrollLeft, 140, "纵向鼠标滚轮应映射到横向标签轨道");

  assert.equal(
    scrollConversationTabsByWheel(
      viewport,
      { deltaMode: 0, deltaX: -30, deltaY: 5 },
    ),
    true,
  );
  assert.equal(viewport.scrollLeft, 110, "触控板主横轴应保持原始方向");

  viewport.scrollLeft = 400;
  assert.equal(
    scrollConversationTabsByWheel(
      viewport,
      { deltaMode: 0, deltaX: 0, deltaY: 40 },
    ),
    false,
    "到达右边界后应把滚动交还外层页面",
  );
  assert.equal(viewport.scrollLeft, 400);
});

test("工作区源码文件复用 Markdown 代码语义高亮语言", async () => {
  const {
    getWorkspaceFileCodeLanguage,
    getWorkspaceFilePreviewKind,
  } = await server.ssrLoadModule(
    "/src/features/conversation/shared/editor/workspace-file-preview-kind.ts",
  );

  assert.equal(getWorkspaceFilePreviewKind("scripts/check.py"), "text");
  assert.equal(getWorkspaceFileCodeLanguage("scripts/check.py"), "python");
  assert.equal(getWorkspaceFileCodeLanguage("Dockerfile"), "docker");
  assert.equal(getWorkspaceFileCodeLanguage("Dockerfile.release"), "docker");
  assert.equal(getWorkspaceFileCodeLanguage(".env.local"), "bash");
  assert.equal(getWorkspaceFileCodeLanguage("notes.txt"), null);
});

test("创建 Agent 时行为模板进入独立 API 字段", async () => {
  const { buildCreateAgentMutationParams } = await server.ssrLoadModule(
    "/src/features/agents/options/agent-options-mutation.ts",
  );
  const params = buildCreateAgentMutationParams(
    "Reviewer",
    { model: "model-a", provider: "provider-a" },
    {
      avatar: "1",
      description: "",
      profile_template: "## Role\\n\\n- Review code",
      vibe_tags: ["严谨"],
    },
  );

  assert.equal(params.profile_template, "## Role\\n\\n- Review code");
  assert.equal(params.description, "");
});

test("会话标签按创建时间稳定排序并独立恢复活动项", async () => {
  const {
    getConversationIdsByCreationTime,
    getInitialOpenConversationIds,
    reconcileOpenConversationIds,
  } = await server.ssrLoadModule(
    "/src/shared/ui/workspace/controls/conversation-tabs/conversation-tabs-model.ts",
  );
  const conversations = [
    {
      conversation_id: "third",
      created_at: 300,
      last_activity_at: 900,
    },
    {
      conversation_id: "first",
      created_at: 100,
      last_activity_at: 800,
    },
    {
      conversation_id: "second",
      created_at: 200,
      last_activity_at: 1000,
    },
  ];
  const orderedIds = getConversationIdsByCreationTime(conversations);

  assert.deepEqual(
    orderedIds,
    ["first", "second", "third"],
    "消息活动时间不得改变标签创建顺序",
  );
  assert.deepEqual(
    getInitialOpenConversationIds("third", orderedIds, orderedIds.length),
    orderedIds,
    "恢复最后活动标签时不得把该标签移动到首位",
  );
  assert.deepEqual(
    reconcileOpenConversationIds({
      conversationId: "second",
      currentIds: ["first", "third"],
      fillAvailable: false,
      maxOpenCount: orderedIds.length,
      orderedIds,
      pendingClosedId: null,
    }),
    orderedIds,
    "重新打开标签必须回到其创建时间位置",
  );
});

test("Room 无显式会话路由时优先恢复用户最后活动项", async () => {
  const { resolveSelectedConversationId } = await server.ssrLoadModule(
    "/src/pages/room/controller/model/room-conversation-model.ts",
  );
  const { buildRoomPageModel } = await server.ssrLoadModule(
    "/src/pages/room/controller/model/page/room-page-model.ts",
  );
  const conversations = [
    { conversation_id: "latest", last_activity_at: 300 },
    { conversation_id: "remembered", last_activity_at: 200 },
  ];

  assert.equal(
    resolveSelectedConversationId(null, conversations, "remembered"),
    "remembered",
    "切回 Room 时应恢复用户最后激活的标签",
  );
  assert.equal(
    resolveSelectedConversationId("latest", conversations, "remembered"),
    "latest",
    "显式 Conversation URL 仍然优先于本地恢复偏好",
  );
  assert.equal(
    resolveSelectedConversationId(null, conversations, "removed"),
    "latest",
    "已删除的恢复目标必须回退到当前有效会话",
  );

  const externalConversation = {
    conversation_id: "external:feishu",
    room_id: "room-a",
    session_key: "feishu:session",
  };
  const model = buildRoomPageModel({
    base: {
      activeRoomSession: null,
      availableRoomAgents: [],
      baseRoomConversations: conversations,
      currentAgent: null,
      currentRoom: null,
      currentRoomContext: null,
      roomMemberAgents: [],
      selectedBaseConversationId: "latest",
      workspaceAgentIds: [],
    },
    externalAgentSessions: [],
    externalRoomConversations: [externalConversation],
    isSelectionReady: true,
    preferredConversationId: externalConversation.conversation_id,
    routeRoomId: "room-a",
    routeSessionKey: null,
  });
  assert.equal(
    model.conversation.selectedId,
    externalConversation.conversation_id,
    "外部 Session 标签加载完成后也应恢复为最后活动项",
  );
});

test("聊天侧栏只按 Room 活动态显示 DM 和群组", async () => {
  const {
    getActiveRoomIds,
    pruneRoomActivity,
    replaceRoomActivitySnapshot,
    updateRoomActivity,
  } = await server.ssrLoadModule("/src/features/home/room-activity-resource.ts");

  pruneRoomActivity(new Set());
  updateRoomActivity("dm-room", "dm-round", "running");
  updateRoomActivity("group-room", "group-round", "running");
  updateRoomActivity("group-room", "group-round", "running", "agent_round", "slot-a");
  updateRoomActivity("group-room", "group-round", "running", "agent_round", "slot-b");
  updateRoomActivity("group-room", "group-round", "finished", "agent_round", "slot-a");
  assert.deepEqual(
    [...getActiveRoomIds()].sort(),
    ["dm-room", "group-room"],
    "DM 和群组必须共享同一 Room 活动态集合",
  );

  updateRoomActivity("group-room", "group-round", "finished");
  replaceRoomActivitySnapshot("dm-room", "dm-round", false);
  assert.deepEqual([...getActiveRoomIds()], [], "终态应清除 Room 活动态");
});

test("聊天行不读取持久化 Agent active 状态", async () => {
  const { buildConversationItems } = await server.ssrLoadModule(
    "/src/features/home/sidebar/sidebar-conversation-model.ts",
  );
  const agents = [{ id: "agent-a", name: "Amy", avatar: "" }];
  const rooms = [
    { id: "dm-room", room_type: "dm", dm_target_agent_id: "agent-a", members: [] },
    { id: "group-room", room_type: "room", name: "项目组", members: [{ id: "agent-a" }] },
    { id: "idle-room", room_type: "dm", dm_target_agent_id: "agent-a", members: [] },
  ];
  const conversations = rooms.map((room, index) => ({
    conversation_id: `${room.id}-conversation`,
    is_active: true,
    last_activity: `2026-07-20T0${index + 1}:00:00.000Z`,
    last_reply_preview: "preview",
    message_count: 1,
    room_id: room.id,
    room_type: room.room_type,
    session_key: `session:${room.id}`,
    status: "active",
    title: room.id,
  }));

  const items = buildConversationItems({
    activeRoomIds: new Set(["group-room"]),
    agents,
    conversations,
    rooms,
    untitledRoomLabel: "未命名 Room",
  });
  assert.deepEqual(
    Object.fromEntries(items.map((item) => [item.roomId, item.isWorking])),
    { "dm-room": false, "group-room": true, "idle-room": false },
  );
});

test("Room mention Markdown keeps the internal URL for the avatar chip", async () => {
  const { transformMarkdownUrl } = await server.ssrLoadModule(
    "/src/shared/ui/markdown/core/markdown-renderer-shared.tsx",
  );
  const components = {
    a: ({ href, children }) => React.createElement("a", { href }, children),
  };
  const html = renderToStaticMarkup(React.createElement(
    ReactMarkdown,
    { components, urlTransform: transformMarkdownUrl },
    "[Tom](agent-mention://tom)",
  ));

  assert.match(
    html,
    /href="agent-mention:\/\/tom"/,
    "mention 协议不能被 react-markdown 默认 URL 清理器吞掉",
  );
  assert.equal(
    transformMarkdownUrl("javascript:alert(1)"),
    "",
    "危险协议仍必须被默认白名单拦截",
  );
});

test("Workflow slash-command mention metadata stays searchable and sizes the popover", async () => {
  const {
    filterMentionTargets,
    getMentionPopoverLayout,
  } = await server.ssrLoadModule(
    "/src/shared/ui/mention/mention-target-model.ts",
  );

  const items = [
    {
      badges: ["编排", "plugin"],
      detail: "<parent-dir> <sub1> <sub2>",
      id: "modernize-harden",
      label: "/modernize-harden",
      marker: "/",
      subtitle: "Modernize and harden services before launching the workflow",
    },
    {
      id: "lead",
      label: "@Lead",
      marker: "@",
      subtitle: null,
    },
  ];

  assert.deepEqual(
    filterMentionTargets(items, "编排").map((item) => item.id),
    ["modernize-harden"],
  );
  assert.deepEqual(
    filterMentionTargets(items, "parent-dir").map((item) => item.id),
    ["modernize-harden"],
  );

  const aboveLayout = getMentionPopoverLayout(
    { bottom: 324, left: 20, top: 300, width: 280 },
    items,
    "above",
  );
  assert.equal(aboveLayout.left, 20);
  assert.equal(aboveLayout.minWidth, 280);
  assert.ok(
    aboveLayout.top < 200,
    "带 detail/subtitle 的 Workflow 命令不能按旧的两行高度定位",
  );

  const belowLayout = getMentionPopoverLayout(
    { bottom: 54, left: 20, top: 30, width: 180 },
    items,
    "auto",
  );
  assert.equal(belowLayout.top, 60);
  assert.equal(belowLayout.minWidth, 200);
});

test("Workflow slash-command preflight blocks duplicate Goal runs and records decision evidence", async () => {
  const {
    parseWorkflowSlashCommand,
    workflowRecommendationAttentionRun,
    workflowRecommendationForSlashCommand,
    workflowRecommendationRunNeedsAttention,
    workflowRecommendationTask,
    workflowSlashCommandDecisionSnapshot,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/group/chat/panel/controller/room-workflow-composer-model.ts",
  );

  const command = parseWorkflowSlashCommand("/release-orchestrator ship 1.2");
  assert.deepEqual(command, {
    commandName: "release-orchestrator",
    prompt: "ship 1.2",
  });
  assert.equal(
    workflowRecommendationTask(command, "/release-orchestrator ship 1.2"),
    "/release-orchestrator ship 1.2",
  );

  const recommendation = {
    action: "recommend_workflows",
    current_goal_run_preflight: {
      count: 2,
      goal_scope: "current_goal",
      guidance: "inspect first",
      items: [
        {
          created_at: "2026-07-21T00:00:00Z",
          recovery: {
            can_cancel: true,
            can_pause: true,
            can_redispatch_active: false,
            can_resume: false,
            can_retry: false,
            next_action: "wait_for_active_nodes",
            state: "running",
          },
          run_id: "run-active",
          status: "running",
          updated_at: "2026-07-21T00:00:00Z",
          workflow_id: "wf-release",
        },
        {
          created_at: "2026-07-20T00:00:00Z",
          run_id: "run-done",
          status: "succeeded",
          updated_at: "2026-07-20T00:00:00Z",
          workflow_id: "wf-release",
        },
      ],
    },
    decision_guidance: {
      avoid_workflow_when: [],
      selection_flow: [],
      use_workflow_when: [],
    },
    domain: "workflow",
    inferred_capabilities: ["workflow", "retry"],
    items: [
      {
        current_goal_runs: [
          {
            created_at: "2026-07-21T00:00:00Z",
            recovery: {
              can_cancel: true,
              can_pause: true,
              can_redispatch_active: false,
              can_resume: false,
              can_retry: false,
              next_action: "wait_for_active_nodes",
              state: "running",
            },
            run_id: "run-active",
            status: "running",
            updated_at: "2026-07-21T00:00:00Z",
            workflow_id: "wf-release",
          },
          {
            created_at: "2026-07-20T00:00:00Z",
            run_id: "run-done",
            status: "succeeded",
            updated_at: "2026-07-20T00:00:00Z",
            workflow_id: "wf-release",
          },
        ],
        match: {
          confidence: "high",
          matched_capabilities: ["workflow", "retry"],
          matched_terms: ["release"],
          reasons: ["command name"],
          score: 24,
        },
        name: "release-orchestrator",
        suggested_next_tools: [
          { args: { workflow_id: "wf-release" }, name: "get_workflow_definition", reason: "inspect" },
          { args: { run_id: "run-active" }, name: "get_workflow_run", reason: "recover" },
          { args: { name: "release-orchestrator", workflow_id: "wf-release" }, name: "start_workflow", reason: "launch" },
        ],
        title: "Release Orchestrator",
        workflow_id: "wf-release",
      },
    ],
    requested_capabilities: ["workflow"],
    scope: {
      conversation_id: "conversation-1",
      goal_id: "goal-1",
      room_id: "room-1",
    },
    task: "/release-orchestrator ship 1.2",
  };
  recommendation.run_preflight = recommendation.current_goal_run_preflight;
  recommendation.items[0].existing_run_goal_scope = "current_goal";
  recommendation.items[0].existing_runs = recommendation.items[0].current_goal_runs;

  const selected = workflowRecommendationForSlashCommand(recommendation, "release-orchestrator");
  assert.equal(selected.workflow_id, "wf-release");
  assert.equal(workflowRecommendationAttentionRun(selected)?.run_id, "run-active");
  assert.equal(workflowRecommendationRunNeedsAttention(selected.current_goal_runs[0]), true);
  assert.equal(workflowRecommendationRunNeedsAttention(selected.current_goal_runs[1]), false);

  const snapshot = workflowSlashCommandDecisionSnapshot(recommendation, selected);
  assert.deepEqual(snapshot.current_goal_run_preflight, {
    count: 2,
    goal_scope: "current_goal",
    run_ids: ["run-active", "run-done"],
  });
  assert.deepEqual(snapshot.run_preflight, {
    count: 2,
    goal_scope: "current_goal",
    run_ids: ["run-active", "run-done"],
  });
  assert.equal(snapshot.selected.name, "release-orchestrator");
  assert.deepEqual(snapshot.selected.current_goal_run_ids, ["run-active", "run-done"]);
  assert.deepEqual(snapshot.selected.existing_run_ids, ["run-active", "run-done"]);
  assert.equal(snapshot.selected.existing_run_goal_scope, "current_goal");
  assert.equal(snapshot.selected.suggested_next_tools[1].name, "get_workflow_run");
  assert.equal(snapshot.trigger, "slash_command_preflight");

  const {
    workflowRunLaunchDecisionRows,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-decision-model.ts",
  );
  const rows = workflowRunLaunchDecisionRows({
    decision: { workflow_recommendation: snapshot },
  }, {
    checked: "checked",
    currentGoalRuns: "Current Goal runs",
    match: "Match",
    nextTools: "Next tools",
    score: "score",
    trigger: "Trigger",
    workflow: "Workflow",
    workflowRuns: "Workflow runs",
  });
  assert.deepEqual(rows.map((row) => row.key), [
    "trigger",
    "workflow",
    "match",
    "current_goal_runs",
    "next_tools",
  ]);
  assert.equal(rows.find((row) => row.key === "workflow")?.value, "release-orchestrator");
  assert.match(rows.find((row) => row.key === "current_goal_runs")?.value ?? "", /2 checked/);
  assert.match(rows.find((row) => row.key === "next_tools")?.value ?? "", /get_workflow_run/);
});

test("Workflow slash-command preflight records unbound Room runs without Goal-specific fields", async () => {
  const {
    workflowRecommendationAttentionRun,
    workflowRecommendationForSlashCommand,
    workflowSlashCommandDecisionSnapshot,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/group/chat/panel/controller/room-workflow-composer-model.ts",
  );
  const run = {
    created_at: "2026-07-21T00:00:00Z",
    recovery: {
      can_cancel: true,
      can_pause: true,
      can_redispatch_active: false,
      can_resume: false,
      can_retry: true,
      next_action: "retry_workflow_node",
      state: "retryable_node",
    },
    run_id: "run-unbound",
    status: "failed",
    updated_at: "2026-07-21T00:00:00Z",
    workflow_id: "wf-release",
  };
  const recommendation = {
    action: "recommend_workflows",
    decision_guidance: {
      avoid_workflow_when: [],
      selection_flow: [],
      use_workflow_when: [],
    },
    domain: "workflow",
    inferred_capabilities: ["workflow", "retry"],
    items: [
      {
        existing_run_goal_scope: "unbound",
        existing_runs: [run],
        match: {
          confidence: "high",
          matched_capabilities: ["workflow", "retry"],
          matched_terms: ["release"],
          reasons: ["command name"],
          score: 24,
        },
        name: "release-orchestrator",
        suggested_next_tools: [
          { args: { workflow_id: "wf-release" }, name: "get_workflow_definition", reason: "inspect" },
          { args: { goal_scope: "unbound", limit: 10 }, name: "list_workflow_runs", reason: "preflight" },
          { args: { goal_scope: "unbound", run_id: "run-unbound" }, name: "get_workflow_run", reason: "recover" },
          { args: { name: "release-orchestrator", workflow_id: "wf-release" }, name: "start_workflow", reason: "launch" },
        ],
        title: "Release Orchestrator",
        workflow_id: "wf-release",
      },
    ],
    requested_capabilities: ["workflow"],
    run_preflight: {
      count: 1,
      goal_scope: "unbound",
      guidance: "inspect first",
      items: [run],
    },
    scope: {
      conversation_id: "conversation-1",
      room_id: "room-1",
    },
    task: "/release-orchestrator ship 1.2",
  };

  const selected = workflowRecommendationForSlashCommand(recommendation, "release-orchestrator");
  assert.equal(workflowRecommendationAttentionRun(selected)?.run_id, "run-unbound");

  const snapshot = workflowSlashCommandDecisionSnapshot(recommendation, selected);
  assert.equal(snapshot.current_goal_run_preflight, undefined);
  assert.deepEqual(snapshot.run_preflight, {
    count: 1,
    goal_scope: "unbound",
    run_ids: ["run-unbound"],
  });
  assert.deepEqual(snapshot.selected.current_goal_run_ids, []);
  assert.deepEqual(snapshot.selected.existing_run_ids, ["run-unbound"]);
  assert.equal(snapshot.selected.existing_run_goal_scope, "unbound");

  const {
    workflowRunLaunchDecisionRows,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-decision-model.ts",
  );
  const rows = workflowRunLaunchDecisionRows({
    decision: { workflow_recommendation: snapshot },
  }, {
    checked: "checked",
    currentGoalRuns: "Current Goal runs",
    match: "Match",
    nextTools: "Next tools",
    score: "score",
    trigger: "Trigger",
    workflow: "Workflow",
    workflowRuns: "Workflow runs",
  });
  assert.deepEqual(rows.map((row) => row.key), [
    "trigger",
    "workflow",
    "match",
    "workflow_runs",
    "next_tools",
  ]);
  assert.equal(rows.find((row) => row.key === "workflow_runs")?.label, "Workflow runs");
  assert.match(rows.find((row) => row.key === "workflow_runs")?.value ?? "", /1 checked/);
});

test("Workflow launch decision rows expose direct MCP start preflight state", async () => {
  const {
    workflowRunLaunchDecisionRows,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-decision-model.ts",
  );

  const rows = workflowRunLaunchDecisionRows({
    decision: {
      workflow_recommendation: {
        preflight: {
          checked: true,
          goal_scope: "unbound",
          reason: "Direct start_workflow checked the current launch scope before creating this run.",
          recommended_tool: "recommend_workflows",
        },
        scope: {
          conversation_id: "conversation-1",
          goal_scope: "unbound",
          room_id: "room-1",
        },
        selected: {
          name: "release-orchestrator",
          suggested_next_tools: [
            {
              args: { name: "release-orchestrator" },
              name: "start_workflow",
              reason: "Already launched through model-visible start_workflow.",
            },
          ],
        },
        trigger: "mcp_start_workflow",
      },
    },
  }, {
    checked: "checked",
    currentGoalRuns: "Current Goal runs",
    match: "Match",
    nextTools: "Next tools",
    notChecked: "not checked",
    preflight: "Preflight",
    score: "score",
    trigger: "Trigger",
    workflow: "Workflow",
    workflowRuns: "Workflow runs",
  });

  assert.deepEqual(rows.map((row) => row.key), [
    "trigger",
    "workflow",
    "preflight",
    "next_tools",
  ]);
  assert.equal(rows.find((row) => row.key === "workflow")?.value, "release-orchestrator");
  assert.equal(rows.find((row) => row.key === "preflight")?.label, "Preflight");
  assert.match(rows.find((row) => row.key === "preflight")?.value ?? "", /checked/);
  assert.match(rows.find((row) => row.key === "preflight")?.value ?? "", /recommend_workflows/);
  assert.match(rows.find((row) => row.key === "next_tools")?.value ?? "", /start_workflow/);
});

test("Workflow command center summarizes live runs and runtime contracts", async () => {
  const {
    workflowCommandCenterMetrics,
    workflowRuntimeContractFromDefinition,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-command-center-model.ts",
  );

  const definition = {
    command_enabled: true,
    command_name: "compose-flow",
    metadata: {
      recovery_rules: [
        { detail: "Keep helper call keys stable across reruns.", title: "Stable keys define the DAG identity" },
      ],
      runtime_helpers: [
        {
          name: "slash",
          recovery_behavior: "Child workflow results replay into the parent script.",
          signature: "slash(command, args, options)",
        },
      ],
    },
  };
  const runs = [
    {
      created_at: "2026-07-21T00:00:00Z",
      recovery: {
        can_redispatch_active: false,
        can_resume: false,
        can_retry: true,
        next_action: "retry_workflow_node",
        retryable_node_run_ids: ["node-failed"],
      },
      status: "failed",
      updated_at: "2026-07-21T01:00:00Z",
    },
    {
      created_at: "2026-07-21T00:10:00Z",
      recovery: {
        can_redispatch_active: false,
        can_resume: false,
        can_retry: false,
        next_action: "wait_for_active_nodes",
      },
      run_id: "run-latest",
      status: "running",
      updated_at: "2026-07-21T02:00:00Z",
    },
  ];

  const metrics = workflowCommandCenterMetrics(definition, runs, {
    active: "Active",
    command: "Command",
    next: "Next",
    noCommand: "No command",
    recovery: "Recovery",
    runs: "Runs",
  });
  assert.equal(metrics.find((metric) => metric.key === "command")?.value, "/compose-flow");
  assert.equal(metrics.find((metric) => metric.key === "runs")?.value, "2");
  assert.equal(metrics.find((metric) => metric.key === "active")?.value, "1");
  assert.equal(metrics.find((metric) => metric.key === "recovery")?.value, "1");
  assert.equal(metrics.find((metric) => metric.key === "next")?.value, "Wait For Active Nodes");
  assert.equal(metrics.find((metric) => metric.key === "next")?.title, "run-latest");

  const contract = workflowRuntimeContractFromDefinition(definition);
  assert.equal(contract.helpers[0].name, "slash");
  assert.equal(contract.helpers[0].signature, "slash(command, args, options)");
  assert.equal(contract.recoveryRules[0].title, "Stable keys define the DAG identity");
});

test("Workflow surface focus requests match context and lift the target run", async () => {
  const {
    workflowRunFocusMatchesContext,
    workflowRunsWithFocusedFirst,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-focus-model.ts",
  );

  const detail = {
    conversation_id: "conversation-1",
    room_id: "room-1",
    run_id: "run-target",
    workflow_id: "wf-target",
  };
  assert.equal(workflowRunFocusMatchesContext(detail, {
    conversation_id: "conversation-1",
    room_id: "room-1",
  }), true);
  assert.equal(workflowRunFocusMatchesContext(detail, {
    conversation_id: "conversation-2",
    room_id: "room-1",
  }), false);
  assert.equal(workflowRunFocusMatchesContext({ ...detail, run_id: "" }, {
    conversation_id: "conversation-1",
    room_id: "room-1",
  }), false);

  const runs = [
    { run_id: "run-a", workflow_id: "wf-1" },
    { run_id: "run-b", workflow_id: "wf-1" },
    { run_id: "run-target", workflow_id: "wf-target" },
  ];
  assert.deepEqual(
    workflowRunsWithFocusedFirst(runs, "run-target").map((run) => run.run_id),
    ["run-target", "run-a", "run-b"],
  );
  assert.equal(workflowRunsWithFocusedFirst(runs, "missing"), runs);
});

test("Room Workflow recovery controls separate checkpoint resume from active redispatch", async () => {
  const {
    workflowRunCanCancelFromSurface: canCancel,
    workflowRunCanPauseFromSurface: canPause,
    workflowRunProgressFromSurface,
    workflowRunCanRedispatchActiveFromSurface: canRedispatchActive,
    workflowRunCanResumeFromSurface: canResume,
    workflowRunHasRecoveryActionsFromSurface: hasRecoveryActions,
    workflowRunRecoveryRequestFromSurface,
    workflowRunNeedsManualResume: needsManualResume,
    workflowRunHasActiveNode: hasActiveNode,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-recovery-model.ts",
  );

  const baseRun = {
    run_id: "run-1",
    workflow_id: "wf-1",
    status: "running",
    created_at: "2026-07-04T12:00:00Z",
    updated_at: "2026-07-04T12:00:00Z",
  };

  const missingTaskRun = {
    ...baseRun,
    node_runs: [{
      node_run_id: "node-1",
      run_id: "run-1",
      node_key: "discover",
      attempt: 1,
      status: "running",
      executor_type: "agent",
      created_at: "2026-07-04T12:00:00Z",
      updated_at: "2026-07-04T12:00:00Z",
    }],
  };
  assert.equal(canResume(missingTaskRun), true);
  assert.equal(canRedispatchActive(missingTaskRun), false);
  assert.equal(needsManualResume(missingTaskRun), true);
  assert.equal(hasActiveNode(missingTaskRun), false);

  const activeTaskRun = {
    ...baseRun,
    node_runs: [{
      ...missingTaskRun.node_runs[0],
      task_id: "task-1",
    }],
  };
  assert.equal(canResume(activeTaskRun), false);
  assert.equal(canRedispatchActive(activeTaskRun), true);
  assert.equal(needsManualResume(activeTaskRun), false);
  assert.equal(hasActiveNode(activeTaskRun), true);

  const staleActiveAttemptRun = {
    ...baseRun,
    node_runs: [
      {
        ...missingTaskRun.node_runs[0],
        node_run_id: "node-stale-running",
        attempt: 1,
        task_id: "task-stale",
      },
      {
        ...missingTaskRun.node_runs[0],
        node_run_id: "node-succeeded",
        attempt: 2,
        status: "succeeded",
      },
    ],
  };
  assert.equal(hasActiveNode(staleActiveAttemptRun), false);
  assert.equal(canResume(staleActiveAttemptRun), true);
  assert.equal(canRedispatchActive(staleActiveAttemptRun), false);

  const retriedNodeRun = {
    ...baseRun,
    status: "failed",
    node_runs: [
      {
        ...missingTaskRun.node_runs[0],
        node_run_id: "node-stale-failed",
        node_key: "prepare",
        attempt: 1,
        status: "failed",
      },
      {
        ...missingTaskRun.node_runs[0],
        node_run_id: "node-succeeded",
        node_key: "prepare",
        attempt: 2,
        status: "succeeded",
      },
      {
        ...missingTaskRun.node_runs[0],
        node_run_id: "node-failed",
        node_key: "verify",
        attempt: 1,
        status: "failed",
      },
    ],
  };
  const progress = workflowRunProgressFromSurface(retriedNodeRun);
  assert.equal(progress.nodeCount, 2);
  assert.equal(progress.nodeRunCount, 3);
  assert.equal(progress.completedNodeCount, 2);
  assert.equal(progress.failedNodeCount, 1);
  assert.deepEqual(progress.retryableNodeRuns.map((nodeRun) => nodeRun.node_run_id), ["node-failed"]);

  const activeChildWorkflowRun = {
    ...baseRun,
    node_runs: [{
      ...missingTaskRun.node_runs[0],
      executor_type: "workflow",
      output: { child_run_id: "child-run-1" },
    }],
  };
  assert.equal(canResume(activeChildWorkflowRun), false);
  assert.equal(canRedispatchActive(activeChildWorkflowRun), false);
  assert.equal(needsManualResume(activeChildWorkflowRun), false);
  assert.equal(hasActiveNode(activeChildWorkflowRun), true);

  const stuckChildWorkflowStartupRun = {
    ...baseRun,
    node_runs: [{
      ...missingTaskRun.node_runs[0],
      executor_type: "workflow",
      output: { child_workflow_id: "child-workflow-1" },
    }],
  };
  assert.equal(canResume(stuckChildWorkflowStartupRun), false);
  assert.equal(canRedispatchActive(stuckChildWorkflowStartupRun), true);
  assert.equal(hasActiveNode(stuckChildWorkflowStartupRun), true);

  assert.equal(canResume({ ...baseRun, status: "paused", node_runs: activeTaskRun.node_runs }), true);
  assert.equal(canRedispatchActive({ ...baseRun, status: "paused", node_runs: activeTaskRun.node_runs }), false);
  assert.equal(canResume({ ...baseRun, status: "failed", node_runs: [] }), false);

  const suggestedRecoveryRun = {
    ...baseRun,
    recovery: {
      can_resume: false,
      can_retry: false,
      can_redispatch_active: false,
      can_pause: false,
      can_cancel: false,
      suggested_actions: [
        {
          action: "retry_workflow_node",
          tool: "retry_workflow_node",
          priority: 10,
          reason: "Retry suggested by shared recovery projection.",
          args: {
            run_id: "run-1",
            node_run_id: "node-suggested-failed",
            reason: "Room suggested retry.",
            input: { mode: "careful" },
          },
          node_run_id: "node-suggested-failed",
        },
        {
          action: "resume_human_checkpoint",
          tool: "resume_workflow",
          priority: 10,
          args: {
            run_id: "run-1",
            checkpoint_key: "approval",
            reason: "Room suggested checkpoint resume.",
            response: { approved: true },
          },
          checkpoint_key: "approval",
        },
        {
          action: "redispatch_active_nodes",
          tool: "resume_workflow",
          priority: 30,
          args: {
            run_id: "run-1",
            redispatch_active: true,
            reason: "Room suggested redispatch.",
          },
          node_run_ids: ["node-active"],
        },
        {
          action: "pause_workflow",
          tool: "pause_workflow",
          priority: 80,
          args: { run_id: "run-1", reason: "Room suggested pause." },
        },
        {
          action: "cancel_workflow",
          tool: "cancel_workflow",
          priority: 90,
          args: { run_id: "run-1", reason: "Room suggested cancel." },
        },
      ],
    },
    node_runs: [
      {
        ...missingTaskRun.node_runs[0],
        node_run_id: "node-suggested-failed",
        node_key: "verify",
        status: "failed",
      },
    ],
  };
  assert.equal(canResume(suggestedRecoveryRun), true);
  assert.equal(canRedispatchActive(suggestedRecoveryRun), true);
  assert.equal(canPause(suggestedRecoveryRun), true);
  assert.equal(canCancel(suggestedRecoveryRun), true);
  assert.deepEqual(
    workflowRunProgressFromSurface(suggestedRecoveryRun).retryableNodeRuns.map((nodeRun) => nodeRun.node_run_id),
    ["node-suggested-failed"],
  );
  assert.deepEqual(
    workflowRunRecoveryRequestFromSurface(suggestedRecoveryRun, "retry", suggestedRecoveryRun.node_runs[0]),
    {
      action: "retry",
      input: { mode: "careful" },
      nodeRunId: "node-suggested-failed",
      reason: "Room suggested retry.",
      runId: "run-1",
    },
  );
  assert.deepEqual(workflowRunRecoveryRequestFromSurface(suggestedRecoveryRun, "resume"), {
    action: "resume",
    checkpointKey: "approval",
    reason: "Room suggested checkpoint resume.",
    response: { approved: true },
    runId: "run-1",
  });
  assert.deepEqual(workflowRunRecoveryRequestFromSurface(suggestedRecoveryRun, "redispatch_active"), {
    action: "redispatch_active",
    reason: "Room suggested redispatch.",
    redispatchActive: true,
    runId: "run-1",
  });
  assert.deepEqual(workflowRunRecoveryRequestFromSurface(suggestedRecoveryRun, "pause"), {
    action: "pause",
    reason: "Room suggested pause.",
    runId: "run-1",
  });
  assert.deepEqual(workflowRunRecoveryRequestFromSurface(suggestedRecoveryRun, "cancel"), {
    action: "cancel",
    reason: "Room suggested cancel.",
    runId: "run-1",
  });

  const failedScriptRun = {
    ...baseRun,
    status: "failed",
    recovery: {
      can_resume: false,
      can_retry: true,
      can_redispatch_active: false,
      can_pause: false,
      can_cancel: true,
      next_action: "retry_failed_script",
      state: "failed_script",
      suggested_actions: [
        {
          action: "retry_failed_script",
          tool: "resume_workflow",
          priority: 10,
          reason: "Room suggested script retry.",
          args: {
            run_id: "run-script-failed",
            retry_failed_script: true,
            reason: "Retry failed script from Room surface.",
          },
        },
      ],
    },
  };
  assert.equal(canResume(failedScriptRun), true);
  assert.equal(hasRecoveryActions(failedScriptRun), true);
  assert.deepEqual(workflowRunRecoveryRequestFromSurface(failedScriptRun, "resume"), {
    action: "resume",
    checkpointKey: undefined,
    reason: "Retry failed script from Room surface.",
    retryFailedScript: true,
    runId: "run-script-failed",
  });
});

test("Workflow resume API preserves failed script retry requests", async () => {
  const originalFetch = globalThis.fetch;
  let requestInput = "";
  let requestInit;
  globalThis.fetch = async (input, init) => {
    requestInput = String(input);
    requestInit = init;
    return new Response(JSON.stringify({
      data: {
        run_id: "run-script-failed",
        workflow_id: "wf-1",
        status: "running",
        created_at: "2026-07-04T12:00:00Z",
        updated_at: "2026-07-04T12:00:01Z",
      },
    }), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  };

  try {
    const { resumeWorkflowRunApi } = await server.ssrLoadModule(
      "/src/lib/api/conversation/workflow-api.ts",
    );
    await resumeWorkflowRunApi("run-script-failed", {
      reason: "Retry failed script from Room surface.",
      retry_failed_script: true,
    });
  } finally {
    globalThis.fetch = originalFetch;
  }

  assert.match(requestInput, /\/workflow-runs\/run-script-failed\/resume$/);
  assert.deepEqual(JSON.parse(String(requestInit?.body)), {
    reason: "Retry failed script from Room surface.",
    retry_failed_script: true,
  });
});

test("Room Workflow human checkpoint model parses resume response drafts", async () => {
  const {
    parseWorkflowHumanCheckpointResponseDraft,
    updateWorkflowHumanCheckpointResponseDraft,
    validateWorkflowHumanCheckpointResponseDraft,
    workflowHumanCheckpointFromRun,
    workflowHumanCheckpointResponseInputFromDraft,
    workflowHumanCheckpointResponseFields,
    workflowHumanCheckpointResponseFieldValue,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-human-checkpoint-model.ts",
  );

  const run = {
    run_id: "run-human",
    workflow_id: "wf-human",
    status: "running",
    created_at: "2026-07-04T12:00:00Z",
    updated_at: "2026-07-04T12:00:00Z",
    recovery: {
      can_resume: true,
      can_retry: false,
      can_redispatch_active: false,
      can_pause: true,
      can_cancel: true,
      waiting_human_checkpoint: {
        key: "human:approval",
        label: "Release approval",
        checkpoint: "approval",
        phase: "Review",
        prompt: "Approve release?",
        metadata: { risk: "low" },
        schema: {
          type: "object",
          required: ["approved"],
          properties: {
            approved: { type: "boolean", title: "Approved" },
            note: { type: "string", description: "Decision note" },
            risk: { enum: ["low", "medium", "high"] },
            confidence: { type: "number" },
            ignored: { type: "array" },
          },
        },
      },
    },
  };

  assert.deepEqual(workflowHumanCheckpointFromRun(run), {
    checkpoint: "approval",
    key: "human:approval",
    label: "Release approval",
    metadata: { risk: "low" },
    phase: "Review",
    prompt: "Approve release?",
    schema: {
      type: "object",
      required: ["approved"],
      properties: {
        approved: { type: "boolean", title: "Approved" },
        note: { type: "string", description: "Decision note" },
        risk: { enum: ["low", "medium", "high"] },
        confidence: { type: "number" },
        ignored: { type: "array" },
      },
    },
  });
  const checkpoint = workflowHumanCheckpointFromRun(run);
  const fields = workflowHumanCheckpointResponseFields(checkpoint);
  assert.deepEqual(fields.map((field) => [field.key, field.kind, field.required, field.title]), [
    ["approved", "checkbox", true, "Approved"],
    ["note", "text", false, "note"],
    ["risk", "select", false, "risk"],
    ["confidence", "number", false, "confidence"],
  ]);
  assert.deepEqual(validateWorkflowHumanCheckpointResponseDraft(checkpoint, ""), {
    issues: [{ code: "required", key: "approved", title: "Approved" }],
    valid: false,
  });
  let draft = updateWorkflowHumanCheckpointResponseDraft("", fields[0], true);
  draft = updateWorkflowHumanCheckpointResponseDraft(draft, fields[1], "ship it");
  draft = updateWorkflowHumanCheckpointResponseDraft(draft, fields[2], "low");
  draft = updateWorkflowHumanCheckpointResponseDraft(draft, fields[3], "0.92");
  assert.equal(workflowHumanCheckpointResponseFieldValue(draft, fields[0]), true);
  assert.equal(workflowHumanCheckpointResponseFieldValue(draft, fields[1]), "ship it");
  assert.deepEqual(validateWorkflowHumanCheckpointResponseDraft(checkpoint, draft), {
    issues: [],
    valid: true,
  });
  assert.deepEqual(workflowHumanCheckpointResponseInputFromDraft(checkpoint, draft), {
    hasResponse: true,
    response: {
      approved: true,
      note: "ship it",
      risk: "low",
      confidence: 0.92,
    },
  });
  assert.deepEqual(parseWorkflowHumanCheckpointResponseDraft(draft), {
    hasResponse: true,
    response: {
      approved: true,
      note: "ship it",
      risk: "low",
      confidence: 0.92,
    },
  });
  const invalidNumberDraft = updateWorkflowHumanCheckpointResponseDraft(draft, fields[3], "not-a-number");
  assert.deepEqual(validateWorkflowHumanCheckpointResponseDraft(checkpoint, invalidNumberDraft), {
    issues: [{ code: "invalid_number", key: "confidence", title: "confidence" }],
    valid: false,
  });
  assert.deepEqual(parseWorkflowHumanCheckpointResponseDraft('{"approved":true,"note":"ship"}'), {
    hasResponse: true,
    response: { approved: true, note: "ship" },
  });
  assert.deepEqual(parseWorkflowHumanCheckpointResponseDraft("false"), {
    hasResponse: true,
    response: false,
  });
  assert.deepEqual(parseWorkflowHumanCheckpointResponseDraft("ship it"), {
    hasResponse: true,
    response: "ship it",
  });
  assert.deepEqual(parseWorkflowHumanCheckpointResponseDraft("  "), {
    hasResponse: false,
  });
});

test("Room Workflow state rows keep durable checkpoint resume state", async () => {
  const {
    workflowRunStateRows,
    workflowRunStateSnapshot,
  } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-state-model.ts",
  );

  const run = {
    run_id: "run-state",
    workflow_id: "wf-state",
    status: "running",
    created_at: "2026-07-04T12:00:00Z",
    updated_at: "2026-07-04T12:03:00Z",
    events: [
      {
        event_id: "wait",
        run_id: "run-state",
        event_type: "script_waiting_for_human",
        payload: {
          state: {
            cursor: { phase: "Review", step: 2 },
            objective: "verify release claim",
            __human_checkpoints: {
              "human:approval": { status: "waiting", prompt: "Approve continuation" },
            },
          },
        },
        created_at: "2026-07-04T12:01:00Z",
      },
      {
        event_id: "resume",
        run_id: "run-state",
        event_type: "run_resumed",
        payload: {
          state: {
            cursor: { phase: "Review", step: 2 },
            objective: "verify release claim",
            __human_checkpoints: {
              "human:approval": { status: "resumed", response: { approved: true } },
            },
          },
        },
        created_at: "2026-07-04T12:02:00Z",
      },
      {
        event_id: "yield",
        run_id: "run-state",
        event_type: "script_yielded",
        payload: {
          state: {
            cursor: { phase: "Synthesis", step: 3 },
            objective: "verify release claim",
            __human_checkpoints: {
              "human:approval": { status: "waiting", prompt: "Approve continuation" },
            },
          },
        },
        created_at: "2026-07-04T12:03:00Z",
      },
    ],
  };

  const snapshot = workflowRunStateSnapshot(run);
  assert.equal(snapshot.objective, "verify release claim");
  assert.equal(snapshot.cursor.phase, "Synthesis");
  assert.equal(snapshot.__human_checkpoints["human:approval"].status, "resumed");

  const rows = workflowRunStateRows(run);
  assert.deepEqual(
    rows.map((row) => [row.key, row.value]),
    [
      ["cursor", "phase, step"],
      ["objective", "verify release claim"],
      ["__human_checkpoints", "resumed 1"],
    ],
  );

  const canonical = workflowRunStateSnapshot({
    ...run,
    state: {
      cursor: { phase: "Stale projection", step: 3 },
      __human_checkpoints: {
        "human:approval": { status: "waiting" },
      },
    },
    execution: {
      version: 1,
      script: {
        status: "yielded",
        attempt: 1,
        state: {
          cursor: { phase: "Canonical", step: 4 },
          __human_checkpoints: {
            "human:approval": { status: "resumed", response: { approved: true } },
          },
        },
        state_captured: true,
      },
      last_event_sequence: 4,
      updated_at: "2026-07-04T12:04:00Z",
    },
  });
  assert.equal(canonical.cursor.phase, "Canonical");
  assert.equal(canonical.__human_checkpoints["human:approval"].status, "resumed");

  assert.deepEqual(workflowRunStateSnapshot({
    ...run,
    state: {},
    execution: {
      version: 1,
      script: {
        status: "yielded",
        attempt: 1,
        state: {},
        state_captured: true,
      },
      last_event_sequence: 4,
      updated_at: "2026-07-04T12:04:00Z",
    },
  }), {});

  assert.deepEqual(workflowRunStateSnapshot({
    ...run,
    events: [
      {
        event_id: "clear-newer",
        run_id: "run-state",
        event_sequence: 5,
        run_revision: 5,
        event_type: "script_yielded",
        payload: { state: {} },
        created_at: "2026-07-04T12:04:00Z",
      },
      {
        ...run.events[0],
        event_id: "stale-older",
        event_sequence: 4,
        run_revision: 4,
        created_at: "2026-07-04T12:05:00Z",
      },
    ],
  }), {});
});

test("Room Workflow completed result rows summarize helper snapshots", async () => {
  const { workflowCompletedResultRows } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-completed-result-model.ts",
  );

  const rows = workflowCompletedResultRows({
    completed_results: {
      "agent:verify": {
        attempt: 2,
        call_key: "agent:verify",
        error: "verification failed",
        executor_type: "agent",
        node_key: "verify",
        node_run_id: "node-run-verify-long",
        status: "failed",
        value: { summary: "stale finding" },
      },
      "slash:compose": {
        call_key: "slash:compose",
        status: "succeeded",
        value: {
          content: [{ text: "composed final answer", type: "text" }],
        },
      },
      "tool:publish": {
        attempt: 1,
        call_key: "tool:publish",
        executor_type: "tool",
        node_key: "publish",
        node_run_id: "node-run-publish-long",
        status: "succeeded",
        value: { summary: "published release" },
      },
    },
  });

  assert.deepEqual(
    rows.map((row) => [row.callKey, row.label, row.status, row.summary, row.tone]),
    [
      ["tool:publish", "publish", "succeeded", "published release", "success"],
      ["slash:compose", "slash:compose", "succeeded", "composed final answer", "success"],
      ["agent:verify", "verify", "failed", "verification failed", "danger"],
    ],
  );
  assert.match(rows[2].detail, /agent \/ failed \/ attempt 2/);
});

test("Goal Workflow rail groups events by run and keeps recovery signals", async () => {
  const {
    goalWorkflowControlActions,
    goalWorkflowRecoveryAction,
    goalWorkflowRecoveryActionKey,
    goalWorkflowRecoveryRequest,
    projectGoalWorkflowActivities,
  } = await server.ssrLoadModule(
    "/src/features/conversation/shared/goal/goal-workflow-activity-model.ts",
  );

  const event = (id, createdAt, payload) => ({
    id,
    goal_id: "goal-1",
    session_key: "room:group:1",
    event_type: "workflow_changed",
    source: "system",
    payload,
    created_at: createdAt,
  });
  const activities = projectGoalWorkflowActivities([
    event("e1", "2026-07-04T12:00:00Z", {
      action: "run_created",
      workflow_id: "wf-a",
	      run_id: "run-a",
	      command_name: "modernize-harden",
	      status: "running",
	      workflow_provenance: {
	        definition_source: "file",
	        file_path: "/Users/test/.claude/workflows/modernize-harden.js",
	        trace_path: "/Users/test/.claude/projects/nexus/workflows/run-claude.json",
	        subagent_count: 2,
	        transcript_count: 2,
	        claude_trace: {
	          run_id: "claude-run-1",
	          subagents: {
	            agent_count: 2,
	            transcript_count: 2,
	          },
	        },
	      },
	    }),
    event("e2", "2026-07-04T12:01:00Z", {
      action: "node_task_succeeded",
      workflow_id: "wf-a",
      run_id: "run-a",
      node_key: "discover",
      node_status: "succeeded",
      latest_phase: "Discovery",
    }),
    event("e3", "2026-07-04T12:02:00Z", {
      action: "node_task_failed",
      workflow_id: "wf-a",
      run_id: "run-a",
      node_key: "verify",
      node_run_id: "node-run-verify",
      node_status: "failed",
      attempt: 2,
      phase: "Verification",
      agent_type: "code-modernization:legacy-analyst",
      node_count: 4,
      active_node_count: 1,
      completed_node_count: 3,
      failed_node_count: 1,
      retryable_node_count: 1,
      recovery_state: "retryable_node",
      recovery_next_action: "retry_workflow_node",
      recovery_can_resume: false,
      recovery_can_retry: true,
      recovery_can_redispatch_active: false,
      recovery_can_pause: true,
      recovery_can_cancel: true,
      retryable_node_run_ids: ["node-run-verify"],
      recovery_suggested_actions: [
        {
          action: "retry_workflow_node",
          tool: "retry_workflow_node",
          priority: 10,
          kind: "primary",
          reason: "Retry the latest failed node.",
          args: {
            run_id: "run-a",
            node_run_id: "node-run-verify",
            reason: "Goal rail suggested retry.",
          },
          node_run_id: "node-run-verify",
          node_key: "verify",
          status: "failed",
          phase: "Verification",
          agent_type: "code-modernization:legacy-analyst",
        },
        {
          action: "wait_for_active_nodes",
          priority: 20,
          kind: "wait",
          active_node_run_ids: ["node-run-research"],
          node_contexts: [{
            node_run_id: "node-run-research",
            node_key: "research",
            status: "running",
            phase: "Research",
            agent_type: "general-purpose",
          }],
        },
        {
          action: "pause_workflow",
          tool: "pause_workflow",
          priority: 80,
          reason: "Pause before reviewing the workflow branch.",
          args: {
            run_id: "run-a",
            reason: "Goal rail suggested pause.",
          },
        },
        {
          action: "cancel_workflow",
          tool: "cancel_workflow",
          priority: 90,
          reason: "Cancel if this workflow branch is obsolete.",
          args: {
            run_id: "run-a",
            reason: "Goal rail suggested cancel.",
          },
        },
      ],
    }),
    event("e4", "2026-07-04T12:03:00Z", {
      action: "script_completed",
      workflow_id: "wf-b",
      run_id: "run-b",
      status: "succeeded",
      latest_phase: "Synthesis",
    }),
  ]);

  assert.equal(activities.length, 2);
  assert.equal(activities[0].runId, "run-b", "最新 run 应排在前面");
  assert.equal(activities[1].runId, "run-a");
  assert.equal(activities[1].eventCount, 3);
  assert.equal(activities[1].nodeCount, 4);
  assert.equal(activities[1].activeNodeCount, 1);
  assert.equal(activities[1].completedNodeCount, 3);
  assert.equal(activities[1].failedNodeCount, 1);
  assert.equal(activities[1].retryableNodeCount, 1);
  assert.equal(activities[1].recoveryState, "retryable_node");
  assert.equal(activities[1].recoveryNextAction, "retry_workflow_node");
  assert.equal(activities[1].recoveryCanResume, false);
  assert.equal(activities[1].recoveryCanRetry, true);
  assert.equal(activities[1].recoveryCanRedispatchActive, false);
  assert.equal(activities[1].recoveryCanPause, true);
  assert.equal(activities[1].recoveryCanCancel, true);
  assert.equal(activities[1].needsAttention, true);
  assert.equal(activities[1].latestNodeKey, "verify");
  assert.equal(activities[1].latestNodeRunId, "node-run-verify");
  assert.equal(activities[1].retryableNodeRunId, "node-run-verify");
  assert.deepEqual(activities[1].retryableNodeRunIds, ["node-run-verify"]);
  assert.equal(activities[1].latestAttempt, 2);
  assert.equal(activities[1].latestPhase, "Verification");
	  assert.equal(activities[1].latestAgentType, "code-modernization:legacy-analyst");
	  assert.equal(activities[1].commandName, "modernize-harden");
	  assert.equal(activities[1].workflowSource, "file");
	  assert.equal(activities[1].workflowFilePath, "/Users/test/.claude/workflows/modernize-harden.js");
	  assert.equal(activities[1].workflowTracePath, "/Users/test/.claude/projects/nexus/workflows/run-claude.json");
	  assert.equal(activities[1].workflowClaudeRunId, "claude-run-1");
	  assert.equal(activities[1].workflowSubagentCount, 2);
	  assert.equal(activities[1].workflowTranscriptCount, 2);
	  assert.equal(activities[1].recoverySuggestedActions.length, 4);
  assert.equal(activities[1].recoverySuggestion.sourceAction, "retry_workflow_node");
  assert.equal(activities[1].recoverySuggestion.phase, "Verification");
  assert.equal(activities[1].recoverySuggestedActions[1].nodeContexts[0].agentType, "general-purpose");
  assert.deepEqual(goalWorkflowControlActions(activities[1]), ["pause", "cancel"]);
  assert.equal(goalWorkflowRecoveryAction(activities[1]), "retry");
  assert.equal(goalWorkflowRecoveryActionKey("retry", activities[1]), "retry:run-a:node-run-verify");
  assert.deepEqual(goalWorkflowRecoveryRequest("retry", activities[1]), {
    action: "retry",
    nodeRunId: "node-run-verify",
    reason: "Goal rail suggested retry.",
    runId: "run-a",
  });
  assert.deepEqual(goalWorkflowRecoveryRequest("pause", activities[1]), {
    action: "pause",
    reason: "Goal rail suggested pause.",
    runId: "run-a",
  });
  assert.deepEqual(goalWorkflowRecoveryRequest("cancel", activities[1]), {
    action: "cancel",
    reason: "Goal rail suggested cancel.",
    runId: "run-a",
  });
});

test("Goal Workflow rail orders same-run recovery by durable revision", async () => {
  const { projectGoalWorkflowActivities } = await server.ssrLoadModule(
    "/src/features/conversation/shared/goal/goal-workflow-activity-model.ts",
  );
  const event = (id, createdAt, payload) => ({
    id,
    goal_id: "goal-1",
    session_key: "room:group:1",
    event_type: "workflow_changed",
    source: "system",
    payload,
    created_at: createdAt,
  });

  const [activity] = projectGoalWorkflowActivities([
    event("revision-3", "2026-07-04T12:01:00Z", {
      action: "run_resumed",
      workflow_id: "wf-a",
      run_id: "run-a",
      run_revision: 3,
      last_event_sequence: 3,
      status: "running",
      recovery_state: "running",
      recovery_next_action: "wait_for_active_nodes",
      recovery_can_retry: false,
      retryable_node_count: 0,
    }),
    event("revision-2-delayed", "2026-07-04T12:02:00Z", {
      action: "node_task_failed",
      workflow_id: "wf-a",
      run_id: "run-a",
      run_revision: 2,
      last_event_sequence: 2,
      status: "failed",
      recovery_state: "retryable_node",
      recovery_next_action: "retry_workflow_node",
      recovery_can_retry: true,
      retryable_node_count: 1,
      retryable_node_run_ids: ["node-run-stale"],
    }),
  ]);

  assert.equal(activity.runRevision, 3);
  assert.equal(activity.lastEventSequence, 3);
  assert.equal(activity.status, "running");
  assert.equal(activity.recoveryState, "running");
  assert.equal(activity.recoveryNextAction, "wait_for_active_nodes");
  assert.equal(activity.recoveryCanRetry, false);
  assert.equal(activity.retryableNodeCount, 0);
  assert.deepEqual(activity.retryableNodeRunIds, []);
  assert.equal(activity.updatedAt, "2026-07-04T12:01:00Z");
});

test("Goal Workflow rail keeps retry target after later parallel node updates", async () => {
  const {
    goalWorkflowRecoveryAction,
    goalWorkflowRecoveryActionKey,
    goalWorkflowRecoveryRequest,
    projectGoalWorkflowActivities,
  } = await server.ssrLoadModule(
    "/src/features/conversation/shared/goal/goal-workflow-activity-model.ts",
  );

  const event = (id, createdAt, payload) => ({
    id,
    goal_id: "goal-1",
    session_key: "room:group:1",
    event_type: "workflow_changed",
    source: "system",
    payload,
    created_at: createdAt,
  });

  const [activity] = projectGoalWorkflowActivities([
    event("failed", "2026-07-04T12:00:00Z", {
      action: "node_task_failed",
      workflow_id: "wf-a",
      run_id: "run-a",
      node_key: "verify",
      node_run_id: "node-run-verify",
      node_status: "failed",
      recovery_state: "retryable_node",
      recovery_next_action: "retry_workflow_node",
      recovery_can_retry: true,
      retryable_node_count: 1,
      recovery_suggested_actions: [{
        action: "retry_workflow_node",
        tool: "retry_workflow_node",
        priority: 10,
        args: {
          run_id: "run-a",
          node_run_id: "node-run-verify",
        },
        node_run_id: "node-run-verify",
      }],
    }),
    event("parallel-success", "2026-07-04T12:01:00Z", {
      action: "node_task_succeeded",
      workflow_id: "wf-a",
      run_id: "run-a",
      node_key: "publish",
      node_run_id: "node-run-publish",
      node_status: "succeeded",
      recovery_state: "retryable_node",
      recovery_next_action: "retry_workflow_node",
      recovery_can_retry: true,
      retryable_node_count: 1,
      retryable_node_run_ids: ["node-run-verify"],
    }),
  ]);

  assert.equal(activity.latestNodeRunId, "node-run-publish");
  assert.equal(activity.retryableNodeRunId, "node-run-verify");
  assert.equal(goalWorkflowRecoveryAction(activity), "retry");
  assert.equal(goalWorkflowRecoveryActionKey("retry", activity), "retry:run-a:node-run-verify");
  assert.equal(goalWorkflowRecoveryRequest("retry", activity).nodeRunId, "node-run-verify");
});

test("Goal Workflow rail carries failed script retry args", async () => {
  const {
    goalWorkflowRecoveryAction,
    goalWorkflowRecoveryActionKey,
    goalWorkflowRecoveryRequest,
    projectGoalWorkflowActivities,
  } = await server.ssrLoadModule(
    "/src/features/conversation/shared/goal/goal-workflow-activity-model.ts",
  );

  const [activity] = projectGoalWorkflowActivities([
    {
      id: "workflow-script-failed",
      goal_id: "goal-1",
      session_key: "room:group:1",
      event_type: "workflow_changed",
      source: "system",
      created_at: "2026-07-04T12:00:00Z",
      payload: {
        action: "script_failed",
        workflow_id: "wf-script",
        run_id: "run-script",
        status: "failed",
        recovery_state: "failed_script",
        recovery_next_action: "retry_failed_script",
        recovery_can_resume: false,
        recovery_can_retry: true,
        recovery_can_cancel: true,
        recovery_suggested_actions: [
          {
            action: "retry_failed_script",
            tool: "resume_workflow",
            priority: 10,
            reason: "Retry the failed workflow script.",
            args: {
              run_id: "run-script",
              retry_failed_script: true,
              reason: "Goal rail suggested script retry.",
            },
          },
        ],
      },
    },
  ]);

  assert.equal(activity.recoveryState, "failed_script");
  assert.equal(activity.recoveryNextAction, "retry_failed_script");
  assert.equal(activity.recoveryCanRetry, true);
  assert.equal(activity.needsAttention, true);
  assert.equal(goalWorkflowRecoveryAction(activity), "resume");
  assert.equal(goalWorkflowRecoveryActionKey("resume", activity), "resume:run-script:run-script");
  assert.deepEqual(goalWorkflowRecoveryRequest("resume", activity), {
    action: "resume",
    checkpointKey: undefined,
    reason: "Goal rail suggested script retry.",
    retryFailedScript: true,
    runId: "run-script",
  });
});

test("Goal Workflow rail clears stale recovery target ids from run snapshots", async () => {
  const {
    goalWorkflowRecoveryAction,
    projectGoalWorkflowActivities,
  } = await server.ssrLoadModule(
    "/src/features/conversation/shared/goal/goal-workflow-activity-model.ts",
  );

  const event = (id, createdAt, payload) => ({
    id,
    goal_id: "goal-1",
    session_key: "room:group:1",
    event_type: "workflow_changed",
    source: "system",
    payload,
    created_at: createdAt,
  });

  const [activity] = projectGoalWorkflowActivities([
    event("failed", "2026-07-04T12:00:00Z", {
      action: "node_task_failed",
      workflow_id: "wf-a",
      run_id: "run-a",
      node_key: "verify",
      node_run_id: "node-run-verify",
      node_status: "failed",
      recovery_state: "retryable_node",
      recovery_next_action: "retry_workflow_node",
      recovery_can_retry: true,
      retryable_node_count: 1,
      retryable_node_run_ids: ["node-run-verify"],
      recovery_suggested_actions: [{
        action: "retry_workflow_node",
        tool: "retry_workflow_node",
        priority: 10,
        args: {
          run_id: "run-a",
          node_run_id: "node-run-verify",
        },
        node_run_id: "node-run-verify",
      }],
    }),
    event("recovered", "2026-07-04T12:01:00Z", {
      action: "run_resumed",
      workflow_id: "wf-a",
      run_id: "run-a",
      recovery_state: "running",
      recovery_next_action: "wait_for_active_nodes",
      recovery_can_retry: false,
      retryable_node_count: 0,
    }),
  ]);

  assert.equal(activity.retryableNodeRunId, "");
  assert.deepEqual(activity.retryableNodeRunIds, []);
  assert.equal(activity.retryableNodeCount, 0);
  assert.deepEqual(activity.recoverySuggestedActions, []);
  assert.equal(activity.recoverySuggestion, null);
  assert.equal(goalWorkflowRecoveryAction(activity), null);
});

test("Goal Workflow rail tracks child workflow and human checkpoint attention", async () => {
  const {
    goalWorkflowControlActions,
    goalWorkflowRecoveryAction,
    goalWorkflowRecoveryRequest,
    projectGoalWorkflowActivities,
  } = await server.ssrLoadModule(
    "/src/features/conversation/shared/goal/goal-workflow-activity-model.ts",
  );

  const event = (id, createdAt, payload) => ({
    id,
    goal_id: "goal-1",
    session_key: "room:group:1",
    event_type: "workflow_changed",
    source: "system",
    payload,
    created_at: createdAt,
  });

  const activities = projectGoalWorkflowActivities([
    event("child-started", "2026-07-04T12:00:00Z", {
      action: "workflow_child_run_started",
      workflow_id: "wf-parent",
      run_id: "run-parent",
      node_key: "research-child",
      attempt: 1,
      status: "running",
      latest_phase: "Research",
    }),
    event("child-completed", "2026-07-04T12:01:00Z", {
      action: "workflow_child_run_completed",
      workflow_id: "wf-parent",
      run_id: "run-parent",
      node_key: "research-child",
      attempt: 1,
      status: "running",
      latest_phase: "Research",
    }),
    event("human-waiting", "2026-07-04T12:02:00Z", {
      action: "script_waiting_for_human",
      workflow_id: "wf-review",
      run_id: "run-review",
      command_name: "release-review",
      status: "paused",
      latest_phase: "Approval",
      recovery_state: "waiting_for_human",
      recovery_next_action: "resume_workflow",
      recovery_can_resume: true,
      recovery_suggested_actions: [{
        action: "resume_human_checkpoint",
        tool: "resume_workflow",
        priority: 10,
        reason: "Resume release approval checkpoint.",
        args: {
          run_id: "run-review",
          checkpoint_key: "approval",
          reason: "Goal rail suggested checkpoint resume.",
        },
        checkpoint_key: "approval",
        checkpoint: "Release approval",
        phase: "Approval",
        response_schema: {
          type: "object",
          required: ["approved"],
          properties: {
            approved: { type: "boolean", title: "Approved" },
          },
        },
        response_fields: [{
          key: "approved",
          type: "boolean",
          required: true,
          title: "Approved",
        }],
      }],
    }),
    event("tool-started", "2026-07-04T12:03:00Z", {
      action: "workflow_tool_call_started",
      workflow_id: "wf-tool",
      run_id: "run-tool",
      node_key: "publish",
      attempt: 1,
      status: "running",
      latest_phase: "Notify",
    }),
    event("tool-completed", "2026-07-04T12:04:00Z", {
      action: "workflow_tool_call_succeeded",
      workflow_id: "wf-tool",
      run_id: "run-tool",
      node_key: "publish",
      attempt: 1,
      status: "running",
      latest_phase: "Notify",
    }),
    event("active-recovery", "2026-07-04T12:05:00Z", {
      action: "node_task_running",
      workflow_id: "wf-recovery",
      run_id: "run-recovery",
      node_key: "stale-agent",
      attempt: 1,
      status: "running",
      latest_phase: "Recovery",
      node_count: 2,
      active_node_count: 1,
      completed_node_count: 1,
      failed_node_count: 0,
      retryable_node_count: 0,
      redispatch_active_node_count: 1,
      recovery_state: "waiting_for_node",
      recovery_next_action: "wait_for_active_nodes",
      recovery_can_resume: false,
      recovery_can_retry: false,
      recovery_can_redispatch_active: true,
      recovery_can_pause: true,
      recovery_can_cancel: true,
      active_node_run_ids: ["node-run-stale-agent"],
      redispatch_active_node_run_ids: ["node-run-stale-agent"],
      recovery_suggested_actions: [{
        action: "redispatch_active_nodes",
        tool: "resume_workflow",
        priority: 30,
        kind: "fallback",
        args: {
          run_id: "run-recovery",
          redispatch_active: true,
        },
        node_run_ids: ["node-run-stale-agent"],
        node_contexts: [{
          node_run_id: "node-run-stale-agent",
          node_key: "stale-agent",
          status: "running",
          phase: "Recovery",
          agent_type: "general-purpose",
        }],
      }],
    }),
  ], 5);

  const review = activities.find((activity) => activity.runId === "run-review");
  assert.ok(review, "human checkpoint run should stay visible");
  assert.equal(review.needsAttention, true);
  assert.equal(review.latestPhase, "Approval");
  assert.equal(review.recoverySuggestion.responseSchema.type, "object");
  assert.deepEqual(review.recoverySuggestion.responseFields, [{
    description: "",
    enum: [],
    key: "approved",
    required: true,
    title: "Approved",
    type: "boolean",
  }]);
  assert.equal(goalWorkflowRecoveryAction(review), null);
  assert.deepEqual(goalWorkflowControlActions(review), []);
  assert.equal(goalWorkflowRecoveryRequest("resume", review), null);

  const parent = activities.find((activity) => activity.runId === "run-parent");
  assert.ok(parent, "parent workflow run should stay visible");
  assert.equal(parent.latestNodeKey, "research-child");
  assert.equal(parent.latestAttempt, 1);
  assert.equal(parent.nodeCount, 1);
  assert.equal(parent.completedNodeCount, 1);
  assert.equal(parent.activeNodeCount, 0);
  assert.equal(parent.needsAttention, false);

  const tool = activities.find((activity) => activity.runId === "run-tool");
  assert.ok(tool, "tool workflow run should stay visible");
  assert.equal(tool.latestNodeKey, "publish");
  assert.equal(tool.latestAttempt, 1);
  assert.equal(tool.completedNodeCount, 1);
  assert.equal(tool.activeNodeCount, 0);
  assert.equal(tool.needsAttention, false);

  const recovery = activities.find((activity) => activity.runId === "run-recovery");
  assert.ok(recovery, "active redispatch recovery should stay visible");
  assert.equal(recovery.needsAttention, true);
  assert.equal(recovery.redispatchActiveNodeCount, 1);
  assert.equal(recovery.retryableNodeCount, 0);
  assert.equal(recovery.recoveryState, "waiting_for_node");
  assert.equal(recovery.recoveryNextAction, "wait_for_active_nodes");
  assert.equal(recovery.recoveryCanRedispatchActive, true);
  assert.deepEqual(recovery.activeNodeRunIds, ["node-run-stale-agent"]);
  assert.deepEqual(recovery.redispatchActiveNodeRunIds, ["node-run-stale-agent"]);
  assert.equal(goalWorkflowRecoveryAction(recovery), "redispatch_active");
  assert.deepEqual(goalWorkflowRecoveryRequest("redispatch_active", recovery), {
    action: "redispatch_active",
    reason: "Stale active workflow node recovery requested from Goal workflow rail.",
    redispatchActive: true,
    runId: "run-recovery",
  });
});

test("Room Workflow event details expose child workflow and tool calls", async () => {
  const { workflowEventDetails } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-event-model.ts",
  );

  const details = workflowEventDetails({
    event_id: "event-1",
    event_type: "script_yielded",
    message: "Workflow JS script yielded pending calls.",
    payload: {
      workflow_calls: [{
        key: "workflow:modernize",
        name: "modernize-harden",
        label: "modernize",
        phase: "Command",
      }],
      tool_calls: [{
        key: "tool:publish",
        server: "nexus_room",
        name: "publish_public_message",
        label: "publish",
        phase: "Notify",
      }],
    },
    created_at: "2026-07-04T12:00:00Z",
  });

  assert.ok(
    details.includes("Workflow modernize (Command)"),
    `expected child workflow detail, got ${JSON.stringify(details)}`,
  );
  assert.ok(
    details.includes("Tool publish (Notify)"),
    `expected tool call detail, got ${JSON.stringify(details)}`,
  );

  const dispatchDetails = workflowEventDetails({
    event_id: "event-2",
    event_type: "node_dispatch_started",
    message: "Workflow node dispatched to the Room runtime.",
    payload: {
      node_key: "audit",
      attempt: 2,
      phase: "Discovery",
      agent_type: "code-modernization:legacy-analyst",
      target_agent_ids: ["agent-worker"],
    },
    created_at: "2026-07-04T12:01:00Z",
  });
  for (const expected of [
    "Node audit",
    "Attempt 2",
    "Phase Discovery",
    "Agent type code-modernization:legacy-analyst",
    "Targets agent-worker",
  ]) {
    assert.ok(
      dispatchDetails.includes(expected),
      `expected dispatch detail ${expected}, got ${JSON.stringify(dispatchDetails)}`,
    );
  }

  const childStartedDetails = workflowEventDetails({
    event_id: "event-3",
    event_type: "workflow_child_run_started",
    message: "Workflow child run started.",
    payload: {
      child_run_id: "run-child",
      child_run_reused: true,
      child_status: "running",
      child_workflow_id: "wf-child",
      node_key: "research-child",
    },
    created_at: "2026-07-04T12:02:00Z",
  });
  for (const expected of [
    "Node research-child",
    "Child run run-child",
    "Child workflow wf-child",
    "Child status running",
    "Reused child run",
  ]) {
    assert.ok(
      childStartedDetails.includes(expected),
      `expected child started detail ${expected}, got ${JSON.stringify(childStartedDetails)}`,
    );
  }
});

test("Room Workflow node run fields expose routing aliases", async () => {
  const { workflowNodeRunField, workflowNodeRunFlag } = await server.ssrLoadModule(
    "/src/features/conversation/room/workflows/room-workflow-node-run-model.ts",
  );

  const nodeRun = {
    node_run_id: "node-run-verify",
    run_id: "run-1",
    node_key: "verify",
    attempt: 1,
    status: "failed",
    executor_type: "agent",
    input: {
      agent_type: "code-modernization:legacy-analyst",
      call_key: "call-verify",
      metadata: {
        checkpoint: "metadata-checkpoint",
        workflow_agent_type: "metadata-agent",
      },
      phase: "Verification",
    },
    output: {
      child_run_reused: true,
      workflow_checkpoint: "output-checkpoint",
    },
    created_at: "2026-07-04T12:00:00Z",
    updated_at: "2026-07-04T12:00:00Z",
  };

  assert.equal(workflowNodeRunField(nodeRun, "workflow_phase"), "Verification");
  assert.equal(workflowNodeRunField(nodeRun, "workflow_agent_type"), "code-modernization:legacy-analyst");
  assert.equal(workflowNodeRunField(nodeRun, "workflow_call_key"), "call-verify");
  assert.equal(workflowNodeRunField(nodeRun, "workflow_checkpoint"), "output-checkpoint");
  assert.equal(workflowNodeRunFlag(nodeRun, "child_run_reused"), true);

  assert.equal(
    workflowNodeRunField({ ...nodeRun, input: { metadata: nodeRun.input.metadata }, output: {} }, "workflow_agent_type"),
    "metadata-agent",
  );
});

test("real Room cancellation guidance is projected once into Amy Thread", async () => {
  const { buildGroupRoundCardModel } = await server.ssrLoadModule(
    "/src/features/conversation/room/group/thread/round-card/group-round-card-model.ts",
  );
  const { getRoomThreadMessages } = await server.ssrLoadModule(
    "/src/features/conversation/room/group/round/round-thread-model.ts",
  );

  const guide = {
    agent_id: "",
    content: "@Amy 算了不用了",
    delivery_policy: "guide",
    message_id: "msg_user_1716c22bc29d6240762bcf11",
    role: "user",
    round_id: "goal_continuation_9263beccd6692dd24807",
    session_key: "room:group:91c68883cc96",
    source_round_id: "round_21eae091f80fa6a69b71ace2",
    target_agent_ids: ["367448a0264b"],
    timestamp: 1784083409342,
  };
  const amyReply = {
    agent_id: "367448a0264b",
    content: [{
      type: "text",
      text: "收到，这个任务取消了。有需要再找我。<nexus_room_no_reply/>",
    }],
    is_complete: true,
    message_id: "d71ae7953d4401554941272e",
    role: "assistant",
    round_id: "goal_continuation_9263beccd6692dd24807",
    session_key: "room:group:91c68883cc96",
    timestamp: 1784083437370,
  };
  const devinReply = {
    agent_id: "0ed5434a8c13",
    content: [{ type: "text", text: "不应进入 Amy Thread" }],
    is_complete: true,
    message_id: "devin-reply",
    role: "assistant",
    round_id: "goal_continuation_9263beccd6692dd24807",
    session_key: "room:group:91c68883cc96",
    timestamp: 1784083437371,
  };
  const messages = [guide, amyReply, devinReply];

  const mainTimeline = buildGroupRoundCardModel({
    agentAvatarMap: {},
    agentNameMap: {
      "0ed5434a8c13": "Devin",
      "367448a0264b": "Amy",
    },
    messages,
    pendingPermissions: [],
    pendingSlots: [],
  });
  assert.deepEqual(mainTimeline.userMessages, [], "引导不能再次出现在 Room 主时间线");
  assert.deepEqual(
    mainTimeline.completedEntries.map((entry) => entry.agent_id),
    [amyReply.agent_id],
    "本轮公区只应投影一次 Amy 回复",
  );

  const amyThread = getRoomThreadMessages(messages, "367448a0264b");
  assert.deepEqual(
    amyThread.map((message) => message.message_id),
    [guide.message_id, amyReply.message_id],
    "Amy Thread 只能接收这一条引导和 Amy 的执行链",
  );
  assert.equal(
    amyThread[1].content[0].text,
    "收到，这个任务取消了。有需要再找我。",
    "Thread 直接内容必须剥离 Room 控制标记",
  );
});

test("Room chat ACK with empty pending preserves the active slot", async () => {
  const { mergeChatAckPendingSlots } = await server.ssrLoadModule(
    "/src/hooks/agent/runtime/model/conversation-runtime-reconciliation.ts",
  );
  const activeSlot = {
    agent_id: "367448a0264b",
    agent_round_id: "agent-round-active",
    msg_id: "slot-active",
    round_id: "round-active",
    status: "streaming",
    timestamp: 1784083409342,
  };
  const emptyAck = {
    client_message_id: "client-message-queued",
    client_request_id: "client-request-queued",
    pending: [],
    pending_snapshot: false,
    round_id: "round-active",
    user_message_id: "user-message-queued",
  };

  assert.deepEqual(
    mergeChatAckPendingSlots([activeSlot], emptyAck),
    [activeSlot],
    "普通 queue ACK 不能覆盖仍在运行的 Agent slot",
  );
  assert.deepEqual(
    mergeChatAckPendingSlots([activeSlot], {
      ...emptyAck,
      pending_snapshot: true,
    }),
    [],
    "权威 pending snapshot 才可以用空数组清除 slot",
  );
});
