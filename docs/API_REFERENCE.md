# Nexus 后端 API 说明书

本说明书基于后端路由定义 `internal/app/server/routes.go` 与前端 API 客户端 `web/src/lib/api/*.ts` 整理，描述后端提供给前端的全部 HTTP 接口与 WebSocket 实时通信协议。

## 目录

- [通用约定](#通用约定)
- [1. 核心与系统](#1-核心与系统)
- [2. 认证与个人资料](#2-认证与个人资料)
- [3. 设置（偏好 / 运行时 / Provider）](#3-设置偏好--运行时--provider)
- [4. Agent 管理](#4-agent-管理)
- [5. Session 会话与消息](#5-session-会话与消息)
- [6. Workspace 工作区](#6-workspace-工作区)
- [7. Skill 技能](#7-skill-技能)
- [8. Room 房间与对话](#8-room-房间与对话)
- [9. Launcher 启动器](#9-launcher-启动器)
- [10. Capability 能力总览与 Loop](#10-capability-能力总览与-loop)
- [11. Connector 连接器](#11-connector-连接器)
- [12. Channel 通道与配对](#12-channel-通道与配对)
- [13. Scheduled Tasks 定时任务](#13-scheduled-tasks-定时任务)
- [14. Heartbeat 心跳自动化](#14-heartbeat-心跳自动化)
- [15. Goal 目标](#15-goal-目标)
- [16. Workflow 编排](#16-workflow-编排)
- [17. Admin 订阅管理](#17-admin-订阅管理)
- [18. WebSocket 实时通信](#18-websocket-实时通信)
- [附：路径前缀与别名](#附路径前缀与别名)

---

## 通用约定

### 基础前缀

- 所有 API 默认前缀：`/nexus/v1`（由后端 `config.APIPrefix` 控制，前端 `getAgentApiBaseUrl()` 解析 `VITE_API_URL`，默认 `/nexus/v1`）。
- WebSocket 默认路径：`/nexus/v1/chat/ws`（前端 `getAgentWsUrl()` 解析 `VITE_WS_URL`）。
- 桌面端运行时可通过桌面壳配置覆盖 `apiBaseUrl` / `wsUrl`。

### 认证

- 所有请求携带 Cookie（前端 `fetch` 固定 `credentials: "include"`）。
- 桌面端通过 `applyDesktopRequestHeaders` 注入会话令牌头。
- 未认证返回 `401`，前端会广播 `nexus:auth-required` 事件（`notify_on_401` 可在单次请求关闭）；WebSocket 鉴权失败以关闭码 `4401` 通知。

### 响应格式

统一响应体 `ApiResponse<T>`：

```jsonc
{
  "data": { /* 业务数据 */ }
  // 其余元字段可选
}
```

错误响应示例：

```jsonc
{ "detail": "错误描述" }              // 直接 detail
{ "message": "错误描述" }             // 直接 message
{ "data": { "detail": "...", "request_id": "..." } } // 嵌套错误
```

前端 `requestApi<T>` 在 `response.ok` 时取出 `data` 返回；失败时抛出 `ApiRequestError(message, status)` 或 `UnauthorizedError`。

### 请求约定

- `body` 为对象/数组时自动 `JSON.stringify` 并设置 `Content-Type: application/json`。
- `FormData` / `URLSearchParams` / `Blob` 等保持原样，不强制 JSON。
- 默认超时 `30_000ms`，可通过 `timeout_ms` 覆盖（如 Git Skill 操作使用 `360_000ms`）。
- 可传入 `AbortSignal` 进行取消。

---

## 1. 核心与系统

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/health` | 健康检查 | — |
| GET | `/system/version` | 系统版本信息（project/version/git_commit/build_date/goos/goarch/target/release_url） | `getSystemVersionApi` |
| GET | `/runtime/options` | 运行时配置（default_agent_id、默认 provider/model、preferences） | `hydrateRuntimeOptions` |

`/runtime/options` 在应用启动时拉取，用于初始化默认 Agent、Provider 与用户偏好。

---

## 2. 认证与个人资料

| 方法 | 路径 | 说明 | 请求体 / 参数 | 前端函数 |
|------|------|------|---------------|---------|
| GET | `/auth/status` | 登录状态 | — | `getAuthStatus` |
| POST | `/auth/login` | 登录 | `{ username, password }` | `loginApi` |
| POST | `/auth/logout` | 登出 | — | `logoutApi` |
| GET | `/settings/profile` | 个人资料（含 token 用量、订阅、可改密标识） | — | `getPersonalProfileApi` |
| PATCH | `/settings/profile` | 更新个人资料 | `{ avatar }` | `updatePersonalProfileApi` |
| POST | `/settings/profile/password` | 修改密码 | `{ current_password, new_password }` | `changePasswordApi` |

`AuthStatus` 字段：`auth_required`、`authenticated`、`username`、`user_id`、`display_name`、`role`、`avatar`、`auth_method`、`setup_required`、`access_token_enabled` 等。

---

## 3. 设置（偏好 / 运行时 / Provider）

### 偏好与运行时

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/settings/preferences` | 获取用户偏好 |
| PATCH | `/settings/preferences` | 更新用户偏好 |
| GET | `/settings/runtime/nxs/status` | NXS 运行时状态（前端 `getNxsRuntimeStatusApi`，超时 8s） |

模型偏好使用 `{ provider, model }` 结构。主会话、后台、图片生成和视觉模型分别保存在 `default_model_selection`、`default_background_model_selection`、`default_image_generation_model_selection` 与 `default_vision_model_selection`。主链无法承载图片时，nxs 才把这个视觉模型作为 `ViewImage` 的按需分析入口。

### Provider 配置（`/settings/providers`）

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/settings/provider-presets` | Provider 预设列表 | `listProviderPresetsApi` |
| GET | `/settings/providers` | Provider 配置列表 | `listProviderConfigsApi` |
| GET | `/settings/providers/options` | Provider 可选项（query: `agent_runtime_kind`） | `listProviderOptionsApi` |
| POST | `/settings/providers` | 创建 Provider 配置 | `createProviderConfigApi` |
| PUT | `/settings/providers/{provider}` | 更新 Provider 配置 | `updateProviderConfigApi` |
| DELETE | `/settings/providers/{provider}` | 删除 Provider 配置（query: `force=1` 强删） | `deleteProviderConfigApi` |
| POST | `/settings/providers/{provider}/models/fetch` | 拉取 Provider 远端模型 | `fetchProviderModelsApi` |
| PUT | `/settings/providers/{provider}/models/{model_id}` | 更新单个模型 | `updateProviderModelApi` |
| POST | `/settings/providers/{provider}/models/{model_id}/default` | 设为默认模型 | — |
| POST | `/settings/providers/{provider}/test` | 测试 Provider 配置 | `testProviderConfigApi` |
| POST | `/settings/providers/{provider}/models/{model_id}/test` | 测试单个模型 | `testProviderModelApi` |

`GET /settings/providers/options` 返回按用途过滤的模型列表，包括 `chat_items`、`background_items`、`image_generation_items` 和 `vision_items`。`vision_items` 只包含模型卡明确声明支持图片输入的已启用模型；能力未知的模型不会自动进入该列表。

Provider 预设通过 `endpoint_mode` 声明端点来源：`fixed` 使用内置目录，`resource` 由用户填写资源级 Base URL，`custom` 使用完整自定义端点。内置 Azure OpenAI 预设属于 `resource`：接受资源根地址、`/openai/` 或 `/openai/v1` 并统一保存为 v1 Base URL；Azure 请求中的 `model` 必须使用实际 deployment name，因此该预设关闭远端模型同步，使用“添加模型”录入 deployment name。历史上以 `provider=azure` 保存、且地址可安全归一化的 Custom Provider 会在读取时投影为内置 Azure preset，下一次保存后正式持久化；其他自定义 Azure operation URL 保持原配置。

### 共享项目 ACL

仅在 Linux `NEXUS_RUNTIME_ISOLATION_MODE=enforce` 下可用；其他部署返回 `501`。

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/projects` | owner/admin 查看完整 registry；普通成员只看到自己已加入的项目，成员表仅保留自身 |
| POST | `/projects` | owner/admin 创建或 ensure 项目，body: `{ project_id }` |
| PUT | `/projects/{project_id}/members/{owner_user_id}` | admin 设置成员权限，body: `{ access: "read" \| "write" \| "none" }` |

新项目会由 root-owned launcher 原子授予创建者 `write`；对已存在项目执行
`POST /projects` 不会自动加入调用者。

---

## 4. Agent 管理

| 方法 | 路径 | 说明 | 请求体 / 参数 | 前端函数 |
|------|------|------|---------------|---------|
| GET | `/agents` | Agent 列表 | — | `getAgents` |
| POST | `/agents` | 创建 Agent，并将行为模板原子写入新 workspace 的 `AGENTS.md` | `{ name, options, avatar, description, profile_template, vibe_tags }` | `createAgentApi` |
| GET | `/agents/profile-template` | 获取创建 Agent 使用的默认行为模板 | — | `getAgentProfileTemplateApi` |
| GET | `/agents/validate/name` | 校验名称（query: `name`, `exclude_agent_id`） | — | `validateAgentNameApi` |
| GET | `/agents/{agent_id}` | Agent 详情 | — | — |
| PATCH | `/agents/{agent_id}` | 更新 Agent | `{ name, options, avatar, description, vibe_tags }` | `updateAgentApi` |
| DELETE | `/agents/{agent_id}` | 删除 Agent | — | `deleteAgentApi` |
| GET | `/agents/{agent_id}/sessions` | Agent 的会话列表 | — | `getAgentSessionsApi` |
| GET | `/agents/{agent_id}/private-domain/threads` | 私域线程列表 | — | — |
| GET | `/agents/{agent_id}/private-domain/threads/{thread_id}/events` | 私域线程事件 | — | — |

`Agent.options.skill_ids` 保存平台 Skill 的稳定 ID，或用户级外部 Skill 的 `external:<skill_name>` 引用。平台 Skill 由全局兼容根提供；外部 Skill 共享 `<workspace>/<owner>/.agents/skills`（系统 owner 使用 `<workspace>/.agents/skills`）。Agent workspace 不保存它们的副本；只有 workspace-local Skill 保留 workspace 文件。

`description` 是目录与提示词中的短摘要；`profile_template` 是创建期行为模板，两者不可互换。前端先从服务端读取默认模板，用户修改后随创建请求提交；传空时服务端仍使用同一默认模板。

### Agent 技能挂载

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/agents/{agent_id}/skills` | Agent 已安装技能 | `getAgentSkillsApi` |
| POST | `/agents/{agent_id}/skills` | 安装技能（body: `{ skill_name }`） | `installSkillApi` |
| DELETE | `/agents/{agent_id}/skills/{skill_name}` | 卸载技能 | `uninstallSkillApi` |

---

## 5. Session 会话与消息

### 会话列表

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/sessions` | 全部会话（DM 视角） | `getConversations` |
| POST | `/sessions` | 创建会话 | — |
| PATCH | `/sessions/{session_key}` | 更新会话 | — |
| DELETE | `/sessions/{session_key}` | 删除会话 | — |

### 消息与轮次

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/sessions/messages` | 按 `session_key` 查消息（分页） | `getSessionMessagesApi` |
| GET | `/sessions/rounds` | 会话轮次索引 | `getSessionRoundIndexApi` |
| GET | `/sessions/{session_key}/messages` | 按路径查消息 | — |

消息分页 query 参数：`limit`、`before_round_id`、`before_round_timestamp`、`around_round_id`、`around_limit`。返回 `{ items, has_more, next_before_round_id, next_before_round_timestamp }`。

### 子 Agent 任务（Subagent Tasks）

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/sessions/{session_key}/tasks` | 任务列表 |
| GET | `/sessions/{session_key}/tasks/{task_id}/messages` | 任务消息 |
| POST | `/sessions/{session_key}/tasks/{task_id}/messages` | 向任务发送消息 |
| POST | `/sessions/{session_key}/tasks/{task_id}/stop` | 停止任务 |

列表响应的 `data` 为 `{ runtime_kind, capabilities, items }`。每个 item 也携带自身的
`runtime_kind` 与 `{ observe, transcript, stop, send_message, resume }`，历史记录与当前
会话 runtime 不一致时以前者为准。`nxs` 支持观察、完整 thread、停止、续聊与同 task
恢复；Claude Code 支持观察、完整 thread 与停止，不支持宿主侧续聊/恢复；未知 runtime
只开放观察和 transcript。向不支持续聊的 runtime 发送消息会返回 HTTP 409，错误码为
`subagent_operation_unsupported`。

task 消息优先投影 `transcript_path`。Claude Code 的 `local_agent` 若只提供指向 child
JSONL 的 `output_file`，服务端也会将它投影成与主会话一致的富消息 thread；普通文本
`output_file` 则保留为 output 摘要。

> Room 会话下的对应接口见 [Room 对话子任务](#对话-conversation)。

---

## 6. Workspace 工作区

针对单个 Agent 的工作区文件操作。

| 方法 | 路径 | 说明 | 请求体 / 参数 | 前端函数 |
|------|------|------|---------------|---------|
| GET | `/agents/{agent_id}/workspace/files` | 文件树 | — | `getWorkspaceFilesApi` |
| GET | `/agents/{agent_id}/workspace/memory` | SDK 文件式记忆投影（索引、主题、日志及 frontmatter 元数据） | — | `getAgentMemorySnapshotApi` |
| GET | `/agents/{agent_id}/workspace/file` | 读文件内容 | query: `path` | `getWorkspaceFileContentApi` |
| PUT | `/agents/{agent_id}/workspace/file` | 写文件内容 | `{ path, content }` | `updateWorkspaceFileContentApi` |
| POST | `/agents/{agent_id}/workspace/upload` | 上传文件 | FormData: `file`, `path?` | `uploadWorkspaceFileApi` |
| GET | `/agents/{agent_id}/workspace/download` | 下载文件 | query: `path`, `disposition=attachment\|inline` | `downloadWorkspaceFileApi` / `getWorkspaceFilePreviewUrl` |
| POST | `/agents/{agent_id}/workspace/reveal` | 在文件夹中定位 | `{ path }` | 桌面端调用 |
| POST | `/agents/{agent_id}/workspace/entry` | 新建文件/目录 | `{ path, entry_type, content }` | `createWorkspaceEntryApi` |
| PATCH | `/agents/{agent_id}/workspace/entry` | 重命名 | `{ path, new_path }` | `renameWorkspaceEntryApi` |
| DELETE | `/agents/{agent_id}/workspace/entry` | 删除条目 | query: `path` | `deleteWorkspaceEntryApi` |

桌面端调用 `reveal`；浏览器端通过 `download` 接口下载文件。

长期记忆由内置 `nxs` SDK 子进程维护为 Agent 工作区中的 `MEMORY.md` 索引与 `memory/` 主题文件。Nexus 不参与提取或召回；只提供只读工作区投影供 Web 展示，正文编辑仍使用通用工作区文件接口。

---

## 7. Skill 技能

### 全局技能市场

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/skills` | 全部技能（query: `agent_id`,`category_key`,`source_type`,`scope`,`q`） | `getAvailableSkillsApi` |
| GET | `/skills/{skill_name}` | 技能详情（query: `agent_id`） | `getSkillDetailApi` |
| POST | `/skills/import/local` | 导入本地技能；认证部署仅允许 FormData `file`，未认证本地单用户部署兼容 `local_path` | `importLocalSkillApi` |
| POST | `/skills/import/git` | 从 Git 仓库导入（body: `{ url, branch, path }`） | `importGitSkillApi` |
| GET | `/skills/search/external` | 搜索社区技能（query: `q`,`include_readme`） | `searchExternalSkillsApi` |
| GET | `/skills/external/preview` | 社区技能预览（query: `detail_url`） | `getExternalSkillPreviewApi` |
| POST | `/skills/import/skills-sh` | 从社区来源导入 | `importExternalSkillApi` |
| GET | `/skills/sources` | 社区来源配置列表 | `listExternalSkillSourcesApi` |
| PATCH | `/skills/sources/{source_id}` | 更新来源配置 | `updateExternalSkillSourceApi` |
| POST | `/skills/check-updates` | 检查更新 | `checkSkillUpdatesApi` |
| POST | `/skills/update-imported` | 批量更新已导入 | `updateImportedSkillsApi` |
| POST | `/skills/{skill_name}/update` | 更新单个技能 | `updateSingleSkillApi` |
| DELETE | `/skills/{skill_name}` | 删除技能 | `deleteSkillApi` |

> Git 类操作耗时较长，前端统一使用 `360_000ms` 超时。

---

## 8. Room 房间与对话

### 房间管理

| 方法 | 路径 | 说明 | 请求体 | 前端函数 |
|------|------|------|--------|---------|
| GET | `/rooms/dm/{agent_id}` | 确保并返回 DM 房间 | — | `ensureDirectRoom` |
| GET | `/rooms` | 房间列表（query: `limit`） | — | `listRooms` |
| POST | `/rooms` | 创建房间 | `{ agent_ids, name, description, title, avatar, skill_names?, host_agent_id?, host_auto_reply_enabled?, private_messages_enabled? }` | `createRoom` |
| GET | `/rooms/{room_id}` | 房间详情 | — | — |
| PATCH | `/rooms/{room_id}` | 更新房间 | 同上 | `updateRoom` |
| DELETE | `/rooms/{room_id}` | 删除房间 | — | `deleteRoom` |
| GET | `/rooms/{room_id}/contexts` | 房间上下文聚合（room+members+conversations+sessions） | — | `getRoomContexts` |

### 成员管理

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| POST | `/rooms/{room_id}/members` | 添加成员（body: `{ agent_id }`） | `addRoomMember` |
| DELETE | `/rooms/{room_id}/members/{agent_id}` | 移除成员 | `removeRoomMember` |

### 对话（Conversation）

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| POST | `/rooms/{room_id}/conversations` | 创建对话（body: `{ title? }`） | `createRoomConversation` |
| PATCH | `/rooms/{room_id}/conversations/{conversation_id}` | 更新对话 | `updateRoomConversation` |
| DELETE | `/rooms/{room_id}/conversations/{conversation_id}` | 删除对话 | `deleteRoomConversation` |
| GET | `/rooms/{room_id}/conversations/{conversation_id}/messages` | 对话消息（分页参数同 Session） | `getRoomConversationMessages` |
| POST | `/rooms/{room_id}/conversations/{conversation_id}/attachments/upload` | 上传对话附件（FormData） | `uploadRoomConversationAttachmentApi` |
| POST | `/rooms/{room_id}/conversations/{conversation_id}/close` | 关闭对话运行时 | `closeRoomConversationRuntime` |

#### 对话子任务

| 方法 | 路径 | 说明 |
|------|------|------|
| GET | `/rooms/{room_id}/conversations/{conversation_id}/tasks` | 任务列表 |
| GET | `.../tasks/{task_id}/messages` | 任务消息 |
| POST | `.../tasks/{task_id}/messages` | 发送任务消息 |
| POST | `.../tasks/{task_id}/stop` | 停止任务 |

响应结构、runtime capability 与 transcript 投影规则同 Session 子 Agent 接口。Room
task 的控制请求由 task item 的 `host_agent_id` 路由到实际承载该 subagent 的 Agent slot。

---

## 9. Launcher 启动器

| 方法 | 路径 | 说明 | 请求体 | 前端函数 |
|------|------|------|--------|---------|
| GET | `/launcher/bootstrap` | 启动引导数据 | — | `getLauncherBootstrapApi` |
| GET | `/launcher/suggestions` | 启动建议 | — | — |
| POST | `/launcher/query` | 解析启动查询 | `{ query }` → `{ action_type, target_id, initial_message? }` | `queryLauncher` |

`action_type` 取值：`open_agent_dm` / `open_room` / `open_app`。

---

## 10. Capability 能力总览与 Loop

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/capability/summary` | 能力汇总（技能数、已连连接器、定时任务、通道、配对、Loop） | `getCapabilitySummaryApi` |
| GET | `/capability/loops` | Loop 列表（query: `locale`） | `listLoopsApi` |
| GET | `/capability/loops/{slug}` | Loop 详情（query: `locale`） | `getLoopApi` |

---

## 11. Connector 连接器

| 方法 | 路径 | 说明 | 请求体 / 参数 | 前端函数 |
|------|------|------|---------------|---------|
| GET | `/connectors` | 连接器列表（query: `q`,`category`,`status`） | — | `getConnectorsApi` |
| GET | `/connectors/categories` | 分类 | — | — |
| GET | `/connectors/count` | 数量 | — | — |
| GET | `/connectors/{connector_id}` | 连接器详情 | — | `getConnectorDetailApi` |
| PUT | `/connectors/{connector_id}/oauth-client` | 保存自有 OAuth Client | `{ client_id, client_secret }` | `saveConnectorOauthClientApi` |
| DELETE | `/connectors/{connector_id}/oauth-client` | 删除自有 OAuth Client | — | `deleteConnectorOauthClientApi` |
| GET | `/connectors/{connector_id}/auth-url` | 获取授权 URL | query: `redirect_uri`, `shop` | `getConnectorAuthUrlApi` |
| POST | `/connectors/oauth/callback` | OAuth 回调 | `{ code, state, redirect_uri }` | `completeConnectorOAuthApi` |
| POST | `/connectors/{connector_id}/device/start` | 启动 Device Flow | — | `startConnectorDeviceAuthApi` |
| POST | `/connectors/{connector_id}/device/poll` | 轮询 Device Flow | `{ device_code }` | `pollConnectorDeviceAuthApi` |
| POST | `/connectors/{connector_id}/connect` | 授权连接 | `{ auth_code? / api_key? / token? / redirect_uri? }` | `connectConnectorApi` |
| POST | `/connectors/{connector_id}/disconnect` | 断开连接 | — | `disconnectConnectorApi` |

---

## 12. Channel 通道与配对

### 通道配置（`/capability/channels`）

支持的 `channel_type`：`dingtalk` / `wechat` / `weixin-personal` / `feishu` / `telegram` / `discord`。

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/capability/channels` | 通道配置列表 | `listChannelsApi` |
| PUT | `/capability/channels/{channel_type}/config` | 保存配置（body: `{ agent_id, config, credentials }`） | `upsertChannelConfigApi` |
| DELETE | `/capability/channels/{channel_type}/config` | 删除配置 | `deleteChannelConfigApi` |
| DELETE | `/capability/channels/{channel_type}/accounts/{account_id}` | 删除账号 | `deleteChannelAccountApi` |
| POST | `/capability/channels/{channel_type}/login` | 启动登录流程 | `startChannelLoginApi` |
| GET | `/capability/channels/{channel_type}/login/{login_id}` | 查询登录状态 | `getChannelLoginApi` |
| POST | `/capability/channels/{channel_type}/login/{login_id}/verify-code` | 提交验证码（body: `{ verify_code }`） | `submitChannelLoginVerifyCodeApi` |

`ChannelLoginView.status`：`running` / `verify_code_required` / `succeeded` / `error` / `expired` / `cancelled`。

### 配对（Pairing）

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/capability/pairings` | 配对列表（query: `channel_type`,`status`,`agent_id`） | `listPairingsApi` |
| POST | `/capability/pairings` | 创建配对 | `createPairingApi` |
| PATCH | `/capability/pairings/{pairing_id}` | 更新配对 | `updatePairingApi` |
| DELETE | `/capability/pairings/{pairing_id}` | 删除配对 | `deletePairingApi` |

`ImPairingStatus`：`pending` / `active` / `disabled` / `rejected`；`ImChatType`：`dm` / `group`。

### 通道消息入口（外部适配器调用）

| 方法 | 路径 |
|------|------|
| POST | `/channels/messages` |
| POST | `/channels/internal/messages` |
| POST | `/channels/discord/messages` |
| POST | `/channels/telegram/messages` |
| POST | `/channels/dingtalk/messages` |
| POST | `/channels/feishu/messages` |
| POST | `/channels/weixin-personal/messages` |

---

## 13. Scheduled Tasks 定时任务

定时任务同时提供 **结构化路径**（`/capability/scheduled/tasks`）与 **扁平别名**（`/scheduled/tasks`），接口等价。前端统一使用结构化路径。

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/capability/scheduled/reports/daily` | 日报 | — |
| GET | `/capability/scheduled/tasks` | 任务列表（query: `agent_id`） | `listScheduledTasksApi` |
| POST | `/capability/scheduled/tasks` | 创建任务 | `createScheduledTaskApi` |
| PATCH | `/capability/scheduled/tasks/{job_id}` | 更新任务 | `updateScheduledTaskApi` |
| DELETE | `/capability/scheduled/tasks/{job_id}` | 删除任务 | `deleteScheduledTaskApi` |
| POST | `/capability/scheduled/tasks/{job_id}/run` | 立即执行 | `runScheduledTaskApi` |
| POST | `/capability/scheduled/tasks/{job_id}/recover` | 恢复运行 | `recoverScheduledTaskRunApi` |
| GET | `/capability/scheduled/tasks/{job_id}/status` | 状态详情（含 recent_runs/events） | — |
| PATCH | `/capability/scheduled/tasks/{job_id}/status` | 更新状态 | `updateScheduledTaskStatusApi` |
| GET | `/capability/scheduled/tasks/{job_id}/runs` | 执行记录列表 | `listScheduledTaskRunsApi` |
| GET | `/capability/scheduled/tasks/{job_id}/events` | 事件列表 | — |
| POST | `/capability/scheduled/tasks/{job_id}/runs/{run_id}/delivery/retry` | 重试投递 | `retryScheduledTaskRunDeliveryApi` |

运行时通过 `nexus_automation` MCP 暴露 8 个意图级工具，底层 HTTP 和 Service 接口不受模型工具粒度约束：

| 工具 | 说明 |
|------|------|
| `create_scheduled_task` | 创建任务 |
| `find_scheduled_tasks` | 查找当前或已删除任务；历史查询使用 `include_deleted=true` |
| `update_scheduled_task` | 修改任务以及通过 `enabled` 启停任务 |
| `delete_scheduled_task` | 删除任务 |
| `inspect_scheduled_task` | 通过 `view=status|runs|events` 检查状态、运行历史或审计 |
| `get_scheduled_task_report` | 按日期聚合运行和投递情况 |
| `run_scheduled_task` | 立即执行一次，不改变后续排程 |
| `repair_scheduled_task` | 通过 `action=recover|retry_delivery` 恢复卡住运行或补发失败投递 |

创建和更新任务可传 `expires_at`（RFC3339）。到期后任务自动停用，但不会中断已经开始的 run；更新时传 `clear_expires_at: true` 可清除截止时间。

运行记录的 `trigger_kind` 使用 `scheduled`、`misfire`、`manual` 区分正常到点、错过窗口处理和手动执行。`cron` 只用于 `schedule.kind`，不再表示整个任务系统。

调度策略由服务端环境变量控制：

| 配置项 | 默认值 | 说明 |
|------|------|------|
| `AUTOMATION_SCHEDULER_LEASE_SECONDS` | `30` | 多实例 leader 租约时长 |
| `AUTOMATION_RECURRING_JITTER_MAX_SECONDS` | `900` | 循环任务稳定 jitter 上限 |
| `AUTOMATION_MISFIRE_POLICY` | `run_once` | 恢复时补跑一次；可设为 `skip` |
| `AUTOMATION_MISFIRE_GRACE_SECONDS` | `60` | `skip` 策略允许的延迟窗口 |
| `AUTOMATION_MAX_ENABLED_TASKS_PER_USER` | `100` | 单用户已启用任务上限 |

---

## 14. Heartbeat 心跳自动化

| 方法 | 路径 | 说明 | 请求体 | 前端函数 |
|------|------|------|--------|---------|
| GET | `/automation/heartbeat/{agent_id}` | 心跳配置与状态 | — | `getHeartbeatConfigApi` |
| PUT | `/automation/heartbeat/{agent_id}` | 更新心跳配置 | `HeartbeatUpdateInput` | `updateHeartbeatApi` |
| POST | `/automation/heartbeat/{agent_id}/wake` | 唤醒 | `{ mode?, text? }`（默认 `mode=now`） | `wakeHeartbeatApi` |

返回的心跳时间字段（`next_run_at` / `last_heartbeat_at` / `last_ack_at`）会被前端转换为时间戳。

---

## 15. Goal 目标

| 方法 | 路径 | 说明 | 请求体 | 前端函数 |
|------|------|------|--------|---------|
| GET | `/goals/current` | 当前目标（query: `session_key`） | — | `getCurrentGoalApi` |
| POST | `/goals` | 创建目标；UI 可显式原位替换当前目标 | `{ session_key, objective, token_budget?, replace_existing?, metadata? }` | `createGoalApi` |
| PATCH | `/goals/{goal_id}` | 更新目标 | `{ objective?, token_budget?, metadata? }` | `updateGoalApi` |
| POST | `/goals/{goal_id}/pause` | 暂停 | — | `pauseGoalApi` |
| POST | `/goals/{goal_id}/resume` | 恢复 | — | `resumeGoalApi` |
| POST | `/goals/{goal_id}/clear` | 清除 | — | `clearGoalApi` |
| GET | `/goals/{goal_id}/events` | 目标事件流 | — | — |

### App-Server 线程目标 RPC

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/app-server/thread/goal/set` | 设置线程目标 |
| POST | `/app-server/thread/goal/get` | 获取线程目标 |
| POST | `/app-server/thread/goal/clear` | 清除线程目标 |

---

## 16. Workflow 编排

Workflow API 负责可复用 JS workflow 定义、Claude-style 斜杠命令、Room/Goal 绑定运行、断点恢复和节点重试。前端入口位于 Room Workflow surface，模型入口为 Room runtime 内建 `nexus_workflow` MCP server。

内建模板和已保存 workflow 的 `runtime_helpers` / `recovery_rules` 是模型和 UI 共用的脚本契约，会作为 `list_workflows` command 项与 `get_workflow_definition` definition 项的一等字段输出，并保留在 definition metadata 中作为审计来源。`parallel(tasks, { concurrency?, failFast? })` 用于 bounded fan-out/fan-in 子任务派发，适合 Claude-style 多 subagent 并行工作；`failFast:false` 会把失败节点作为结果数组元素返回，让脚本生成 retry-aware summary，同时由 `recovery.suggested_actions` 指向具体失败 `node_run_id`。`pipeline(items, ...steps, options)` 用于多阶段映射，底层同样通过 durable helper call key 在 resume 时回放已完成节点。`agent(..., { schema })` 会把结构化输出 schema 写入节点指令；Room task 完成后，Workflow 会先按该 schema 校验将要 replay 给脚本的结构化结果，失败时把该 attempt 持久化为 failed node，并在 `output.schema_validation.issues` 暴露原因，后续走普通 retry/recovery。`completedResults[callKey]` 暴露 agent、room、tool、child workflow 的 raw completed-result envelope，用于高级恢复判断和调试；普通 `await agent(...)` / `await room(...)` / `await tool(...)` / `await Workflow(...)` 仍返回干净的业务值。HTTP `WorkflowRun.completed_results` 和 MCP `get_workflow_run.run.completed_results` 暴露同一份 latest-attempt 恢复快照，让模型和 UI 可以直接看到下一次脚本重入会读取的 call-key 结果。

如果 JS script 在执行中抛错，runtime 会把抛错前已经记录的 `state()`、checkpoint、logs、pending helper call summaries 和 artifacts 写入 `script_failed` 事件；artifacts 同样会作为 run artifacts 持久化，供 Room/Goal 和 MCP run details 审计。`script_failed` 中的 state 目前只作为失败证据展示，不会被普通 resume 自动当成下一轮运行状态；失败脚本 run 会在 `recovery.suggested_actions` 暴露 `retry_failed_script`，调用 `resume_workflow` / `/workflow-runs/{run_id}/resume` 时必须显式传 `retry_failed_script=true` 才会清除失败终止标记并从最近一次正常持久化 checkpoint state 重新执行脚本。

`WorkflowRun.execution` 是版本化的 durable execution snapshot，持久化 committed script state、script attempt/status、独立的 `script_failed` 现场、当前 terminal status/kind/event 引用、unresolved human checkpoints、latest phase 与包含显式 `null` 的 final result。failed-script retry 只有在当前 terminal kind 为 `script` 且 event 引用与 `script.failure` 匹配时才成立；后续 `dispatch`、`node`、`control` 或显式 script result 终态不会复用旧脚本失败建议。canonical lifecycle、script retry 与 terminal node transition 在同一事务中校验 expected `revision` 和 allowed source status，再提交 snapshot/event；并发 cancel、resume、retry 或晚到脚本结果若基于旧 revision，会返回 transition conflict、重读当前 run，并在 HTTP 边界映射为 `409 Conflict`，而不是覆盖新真相。`WorkflowRun.state` 是供 HTTP/Room/MCP 直接消费的 committed state 投影；`state_captured=true` 且 state 为 `{}` 表示脚本已明确清空状态，不能回退旧事件。run 同时返回单调 `revision` / `last_event_sequence`，每条 event 返回 run 内 `event_sequence` / `run_revision`。列表和详情中的 `events` 是按 sequence 升序排列的最新审计窗口，不再承担当前运行态真相；没有 snapshot 的旧 run 才从完整相关事件历史兼容重建，并在下一次执行状态提交后进入 snapshot 路径。

完整审计流通过 `/workflow-runs/{run_id}/events` 或 MCP `list_workflow_run_events` 按 `event_sequence` 增量读取。每一页先捕获 owner-scoped `run_revision` 与 `last_event_sequence` 水位，再只返回 `after_sequence < event_sequence <= last_event_sequence` 的事件，因此并发追加只会在后续读取中出现，不会改变已返回页的边界。`next_after_sequence` 是下一次请求游标，`caught_up` 只表示已追平该响应捕获的水位；没有 event 的 aggregate mutation 仍会推进 `run_revision`，所以 revision 大于 event watermark 是正常状态，不能把 revision 当作事件游标。非法负游标或 `limit` 越界返回 `400`；游标超前、游标锚点缺失、首部截断或页内 sequence 缺口返回结构化 `cursor_state=cursor_ahead|history_gap`、空 events 和 `gap.requires_snapshot_refresh=true`，不会静默推进游标。调用者必须先通过 run detail / `get_workflow_run` 重读 canonical execution/recovery snapshot，再决定新的事件观察位置。

Agent/Room 节点尝试的 `node_runs[].dispatch` 是 Workflow outbound side effect 的 canonical truth，包含稳定 `dispatch_id` / `idempotency_key` / `request_fingerprint`、epoch、状态、lease owner/expiry、单调 fencing token、delivery attempt、稳定 Room round/message ID、外部 admission/task receipt 和 accepted/settled 时间。发送前 Workflow 会在内部 outbox 同时持久化不可变的 canonical Room request envelope 并领取 fenced claim；envelope 不通过 HTTP/MCP 响应暴露。到期 `claimed` / `ambiguous` 恢复从 envelope 重建完全相同的请求，不重跑 JS，也不受后续 definition、prompt renderer 或 Room target resolution 漂移影响；不可恢复的单条记录会写入持久 backoff deadline，避免阻塞同批其他 dispatch。`failed` dispatch 也会进入 due scanner：如果 definitive send failure 已提交但进程在写 node/run failure 前退出，恢复会从 canonical `last_error` 幂等投影节点和 run 失败，而不是重放 Room 请求。Room 以相同幂等键和 canonical fingerprint 原子写入 admission inbox，重复请求只返回原 round/message receipt，不会重复持久化用户输入。sender 在 Room 已受理但启动回执丢失时把 dispatch 标记为 `ambiguous` 并以同一 identity 核对 receipt；`accepted` 但尚未提交 node running 投影时，还必须证明 admission 对应当前进程中的 active runtime。`accepted` 且 node 仍 running 的 dispatch 会按 `recovery_not_before` 周期性做 read-only admission/runtime liveness verification：健康时只顺延下次验证，detached 时进入 fresh-attempt replacement，lookup 失败时写持久 backoff。已启动但 detached 的 admission、旧进程持有的 accepted dispatch，以及显式 `redispatch_active` 都不会复用 task-bound attempt：系统先原子取消旧 node attempt 并持久化 attempt+1 replacement intent，再停止或结算旧执行，最后以新的 dispatch / round / message identity 派发 fresh attempt；进程在任一阶段退出后都能继续该 intent，晚到旧 task event 也不能绑定新 attempt。取消 run 会先提交 durable terminal fence 并原子 settle active dispatches，再 best-effort 停止 TaskID 或 stable RoundID 对应的外部执行，因此 stop 期间到达的 Room task event 不能把取消覆盖为成功或失败。Room task 终态与 accepted dispatch 的 `settled` 状态、external task ID 和审计事件在同一事务提交。

| 方法 | 路径 | 说明 | 请求体 / 参数 | 前端函数 |
|------|------|------|---------------|---------|
| GET | `/workflow-templates` | 内建 workflow 创建模板目录，包含模板 ID、阶段、能力和建议命令前缀；生成脚本会写入 durable `state()` cursor 与摘要 checkpoint | — | `listWorkflowTemplatesApi` |
| GET | `/workflows` | workflow 定义列表；query: `room_id?`；文件同步定义会携带 Claude workflow JS 文件、project run JSON trace metadata、subagent transcript 摘要索引和稳定 `claude_trace` 摘要 | — | `listWorkflowsApi` |
| POST | `/workflows` | 创建 workflow 定义；空脚本时按 `template_id` 生成模板脚本 | `{ scope?, room_id?, name, title, description?, template_id?, command_name?, command_enabled?, script?, nodes?, metadata? }` | `createWorkflowApi` |
| GET | `/workflows/{workflow_id}` | workflow 定义详情 | — | — |
| PATCH | `/workflows/{workflow_id}` | 更新 workflow 定义；文件同步 workflow 只能修改源文件 | `{ title?, description?, command_name?, command_enabled?, status?, script?, metadata? }` | `updateWorkflowApi` |
| GET | `/workflow-commands` | 可发现 slash command 目录；query: `room_id?` | — | `listWorkflowCommandsApi` |
| POST | `/workflow-recommendations` | 按当前 Room/Goal 任务推荐可复用 workflow，并返回启动前 run preflight、已有 run 恢复摘要和建议下一步工具 | `{ room_id?, conversation_id?, session_key?, goal_id?, task, capabilities?, limit? }` | `recommendWorkflowsWithCurrentGoalApi` |
| POST | `/workflow-commands/{command_name}/runs` | 通过 slash command 创建 workflow run，并自动绑定当前 Room/Goal 输入 | `CreateWorkflowRunInput` | `createWorkflowCommandRunApi` |
| GET | `/workflow-runs` | workflow run 列表；query: `workflow_id?`, `room_id?`, `conversation_id?`, `goal_id?`, `goal_scope?`, `limit?`；每个 run 返回 canonical `execution` / `state`、revision/event watermark、`latest_phase`、`progress`、`recovery` 和安全 `workflow_provenance` 投影 | — | `listWorkflowRunsApi` |
| POST | `/workflows/{workflow_id}/runs` | 创建 workflow run | `CreateWorkflowRunInput` | `createWorkflowRunApi` |
| GET | `/workflow-runs/{run_id}` | workflow run 详情，包含 canonical execution snapshot、节点尝试、最新 sequence 审计事件、artifacts、`latest_phase`、latest-attempt `progress`、`recovery.suggested_actions` 和 `workflow_provenance` 来源摘要 | — | — |
| GET | `/workflow-runs/{run_id}/events` | owner-scoped durable event cursor page；query: `after_sequence?`（默认 0）、`limit?`（默认 100，范围 1..500）；返回 captured run revision/watermark、next cursor、caught-up 状态和显式 gap recovery | — | — |
| POST | `/workflow-runs/resume-active` | 批量恢复指定 Room/Goal 范围内仍可推进的 run；`redispatch_active` 仅用于已确认 active node 任务或 child workflow 启动断线/丢失的恢复 | `{ workflow_id?, room_id?, conversation_id?, goal_id?, goal_scope?, limit?, reason?, redispatch_active? }` | `resumeActiveWorkflowRunsApi` |
| POST | `/workflow-runs/{run_id}/resume` | 恢复暂停、缺失任务或 human checkpoint 等可恢复 run；`redispatch_active` 可显式重派发已断线的 active node 任务或 child workflow 启动；`retry_failed_script` 仅用于 recovery 建议的失败 JS script 重试 | `{ reason?, checkpoint_key?, response?, redispatch_active?, retry_failed_script? }` | `resumeWorkflowRunApi` |
| POST | `/workflow-runs/{run_id}/pause` | 暂停自动推进 | `{ reason? }` | `pauseWorkflowRunApi` |
| POST | `/workflow-runs/{run_id}/cancel` | 取消 run，并级联停止活跃 Room/child workflow 节点 | `{ reason? }` | `cancelWorkflowRunApi` |
| POST | `/workflow-runs/{run_id}/node-runs/{node_run_id}/retry` | 重试失败、取消或跳过的最新节点尝试 | `{ reason?, input? }` | `retryWorkflowNodeRunApi` |

`CreateWorkflowRunInput` 字段：`room_id`、`conversation_id`、`session_key`、`goal_id`、`goal_task_id`、`script_path`、`resume_from_run_id`、`input`、`decision`。`script_path` 是 Claude `Workflow({ scriptPath, args })` 的 HTTP 兼容字段：Nexus 只会把它解析到已同步的 `.claude/workflows`、Claude project trace 或 plugin workflow 文件，且在同时传 `workflow_id` / slash command 时校验它们指向同一 workflow。`resume_from_run_id` 是 Claude `resumeFromRunId` 的 HTTP/slash-command 兼容字段：传入时不会创建新 run，而是先校验 run 属于当前 workflow/Room/会话作用域，再走普通恢复路径继续该 run。前端 `createWorkflowRunWithCurrentGoalApi` 和 `createWorkflowCommandRunWithCurrentGoalApi` 会读取当前 Goal，并把 token budget 快照写入 `input.goal_budget`。

`resume_workflow` / `/workflow-runs/{run_id}/resume` 在传入 `checkpoint_key` 时会先校验该 key 是否仍处于 waiting human checkpoint；key 不存在或已恢复时返回 workflow invalid input，不写入 `run_resumed`，也不会把 run 从 paused 改成 running。未传 `checkpoint_key` 时仍会默认解析最近一个 waiting human checkpoint；普通 paused/resumable run 可继续用无 checkpoint 的 resume。失败 JS script run 不会被普通 resume 重启；只有 recovery 建议 `retry_failed_script` 且请求显式传 `retry_failed_script=true` 时，服务端才写入 `script_retry_started`，清空上一次 `error` / `finished_at`，并重新派发脚本。`response` 可传任意 JSON 值并返回给 JS `human()` / `waitForUser()` / `confirm()`；Room Workflow surface 的人工断点输入会优先按 JSON 解析，无法解析时按普通文本提交。若 waiting checkpoint 暴露的是简单 object `schema.properties`，Room surface 会渲染 string/number/boolean/enum 字段并同步生成 JSON response，同时保留原始 JSON/text 编辑入口；结构化表单与后端 resume 校验都会检查 required、object/array items、string/number/integer/boolean 和 enum 字段，HTTP/MCP 入口传入明显不符合 schema 的 payload 时也会返回 workflow invalid input，且不会写入 `run_resumed`。

`WorkflowRecommendationList.run_preflight` 是启动前作用域检查的通用投影：有 active Goal 时 `goal_scope=current_goal`，无 active Goal 但位于 Room conversation 时 `goal_scope=unbound`；为了兼容旧 UI，current Goal 场景还会同步输出 `current_goal_run_preflight`。每个推荐项的 `existing_runs` 和 `existing_run_goal_scope` 表示同一作用域下与候选 workflow 匹配的已有 run；只有 current Goal 场景才额外输出旧字段 `current_goal_runs`。模型和 UI 应优先检查 `run_preflight` / `existing_runs`，根据 `recovery.suggested_actions` 决定等待、恢复、重试、暂停或取消，再调用 `start_workflow`。

HTTP `WorkflowRun.recovery` 是从 durable execution snapshot、run lifecycle 和 latest-attempt node runs 派生的恢复视图，包含 `state`、`next_action`、`can_resume`、`can_retry`、`can_redispatch_active`、`can_pause`、`can_cancel`、`active_node_run_ids`、`redispatch_active_node_run_ids`、`retryable_node_run_ids`、`waiting_human_checkpoint` 和 `suggested_actions`；legacy run 才从完整相关事件历史兼容重建 execution truth。`waiting_human_checkpoint` 会保留 JS `human()` / `waitForUser()` / `confirm()` 的 key、prompt、phase、metadata 和响应 `schema`，使 Room UI、Goal loop 与 MCP 调用者能看到人工断点需要的结构化回答形状；对应的 `resume_human_checkpoint` suggested action 会同步带上 `response_schema` 和从简单 object schema 提炼出的 `response_fields`，让模型和 UI 不必重新解析原始 checkpoint。失败脚本 run 会输出 `state=failed_script`、`next_action=retry_failed_script`、`can_retry=true`，并给出 `resume_workflow` args `{ run_id, retry_failed_script: true }`；这类动作不设置 `can_resume`，避免和普通继续混淆。snapshot 持久化执行真相，但 recovery capability/action 视图仍由 service 层统一生成，供 Room Workflow surface、Goal loop 和 runtime 恢复入口共享；MCP 工具只把该协议投影渲染成模型友好的 node run 对象和兼容旧输出的 `suggested_tools`，不再独立决定恢复状态。`WorkflowRun.workflow_provenance` 同样是 service 层生成的安全投影，来自 run input 与 launch decision 中私有的 definition snapshot；它可暴露 `definition_source`、`file_path`、`trace_path`、`script_path`、模板/能力/阶段摘要和 Claude `claude_trace` / subagent 统计，但不会暴露 workflow `script` 或 raw `command_body`。`get_workflow_run` 会输出该 provenance，`launch_decision` 仍过滤内部 `workflow_definition` snapshot；`list_workflow_runs` 的 HTTP 响应保留 run provenance 供 Room UI 渲染，MCP run 列表仍只给恢复摘要，完整来源需调用 `get_workflow_run`。绑定 Goal 的隐藏 continuation 会从最近 `workflow_changed` 事件中提取 run、phase、progress、recovery next action、capability、target node run IDs、human response fields 和短 provenance（来源文件、Claude run id、subagent/transcript 数量），作为 `Workflow recovery context` 注入下一轮内部 Goal prompt，让主智能体先检查对应 run，再决定等待、继续、重试或显式恢复；人工断点必须在已有答案时传入匹配 `response_fields` / `response_schema` 的 `response`，否则应等待或询问。运行中的 Goal round 也会把 retry、resume、waiting human、resumable、failed script retry 或 explicit redispatch 这类 actionable recovery 事件排入 `goal` contextual guidance，并带上 `get_workflow_run` 的 inspect args 与 `retry_workflow_node` / `resume_workflow` 的 next-tool args；普通等待节点事件只保留在事件流和下一轮 continuation context 中，避免刷屏。Goal Workflow activity rail 使用同一恢复投影：`retry_workflow_node` 优先依赖 `workflow_changed.retryable_node_run_ids[0]` 调用节点重试，缺失时回退到事件自身 `node_run_id`；普通 `resume_workflow`、`retry_failed_script` 与 explicit redispatch 复用 `/workflow-runs/{run_id}/resume`，失败脚本重试会随 suggested action 带上 `retry_failed_script=true`，带结构化 `response_fields` / `response_schema` 的 `resume_human_checkpoint` 只保留为注意力提示，具体回答仍在 Room Workflow surface 或模型已掌握 response 时提交。

JS `Workflow({ name, args })` child workflow 调用以 `parent_run_id` + `parent_node_run_id` + `workflow_call_key` 作为单次父节点尝试的 durable identity。恢复、startup recovery 或显式 `redispatch_active` 在父节点已经创建 child run 但 `workflow_child_run_started` / `child_run_id` 写入丢失时，会复用该 child run 并回写父节点；只有 `retry_workflow_node` 或 retry policy 创建新的父节点 attempt 时才会启动新的 child workflow run。复用恢复会在 `workflow_child_run_started` 事件 payload、节点 `output`、模型可见 `node_runs`、`workflow_changed` 广播和 Goal 事件上下文中保留 `child_run_reused=true` 与 `child_run_reuse_reason`，供 Room Workflow surface、Goal loop 和 MCP 调用者审计恢复来源。

Room runtime 内建 `nexus_workflow` MCP server 暴露给模型的工具包括：`recommend_workflows`、`list_workflow_templates`、`create_workflow`、`list_workflows`、`get_workflow_definition`、`start_workflow`、`list_workflow_runs`、`get_workflow_run`、`list_workflow_run_events`、`pause_workflow`、`cancel_workflow`、`resume_workflow`、`retry_workflow_node`。`recommend_workflows` 是模型判断是否使用 Workflow 的首选入口，会输出与 HTTP 推荐一致的 `run_preflight`、`existing_runs` 和 `suggested_next_tools`。`start_workflow` 默认先检查当前 Goal 或无 Goal 时的 unbound Room 作用域；如果已有匹配的 active、paused、resumable、retryable 或可控制 run，会返回 `start_workflow_preflight_required`、`matching_runs` 和 `suggested_next_tools`，不会创建新 run。只有确认需要并行重复运行时才传 `allow_duplicate=true`。传 `script_path` 或 Claude camelCase `scriptPath` 时，`start_workflow` 会先解析已同步的 Claude workflow 文件，再按解析出的 workflow_id 进入同一套 preflight、创建和恢复校验。传 `resume_from_run_id` 或 Claude camelCase `resumeFromRunId` 时，`start_workflow` 会按当前 Room/Goal scope 检查并恢复该 run，不再创建新 run；如果同时传 `workflow_id`、`name` 或 `script_path`，目标 run 还必须属于对应 workflow。真正创建 run 后，工具会把 `mcp_start_workflow` launch decision 写入 `decision.workflow_recommendation`，记录 Room/Goal 作用域、启动目标、preflight checked 状态和 override 状态。`list_workflow_runs` 和 `get_workflow_run` 的 `recovery` 摘要包含 `can_resume`、`can_retry`、`can_redispatch_active`、`active_node_runs`、`redispatch_active_node_runs`、`retryable_node_runs`、`waiting_human_checkpoint`、兼容旧输出的 `suggested_tools`，以及带优先级、原因、目标节点/检查点、human `response_schema` / `response_fields` 和 ready-to-call MCP 参数的 `suggested_actions`，供 Room agent 区分等待、普通恢复、节点重试、失败脚本重试、人工断点回答和显式 active redispatch。`list_workflow_run_events` 复用相同 Room/Goal scope guard，正常分页会给出 ready-to-call 下一页参数，cursor gap/ahead 会建议先调用 `get_workflow_run` 刷新 canonical snapshot。`resume_workflow` 的 `retry_failed_script` 参数只应从 `recovery.suggested_actions` 复制使用，不能作为普通 failed run 的默认恢复。

---

## 17. Admin 订阅管理

> 仅管理员可见。

| 方法 | 路径 | 说明 | 前端函数 |
|------|------|------|---------|
| GET | `/admin/subscription/overview` | 订阅总览 | `getSubscriptionOverviewApi` |
| POST | `/admin/subscription/plans` | 创建套餐 | `createSubscriptionPlanApi` |
| PUT | `/admin/subscription/plans/{plan_key}` | 更新套餐 | `updateSubscriptionPlanApi` |
| PUT | `/admin/subscription/users/{user_id}` | 更新用户订阅 | `updateUserSubscriptionApi` |

### 管理员 Provider（订阅维度）

`/admin/subscription/providers/*` 与 `/settings/providers/*` 结构一致，额外管理订阅维度的 Provider 与模型：

| 方法 | 路径 |
|------|------|
| GET | `/admin/subscription/providers` |
| POST | `/admin/subscription/providers` |
| PUT | `/admin/subscription/providers/{provider}` |
| DELETE | `/admin/subscription/providers/{provider}` |
| POST | `/admin/subscription/providers/{provider}/models/fetch` |
| PUT | `/admin/subscription/providers/{provider}/models/{model_id}` |
| POST | `/admin/subscription/providers/{provider}/test` |
| POST | `/admin/subscription/providers/{provider}/models/{model_id}/test` |

对应前端：`listSubscriptionProviderConfigsApi`、`createSubscriptionProviderConfigApi`、`updateSubscriptionProviderConfigApi`、`deleteSubscriptionProviderConfigApi`、`fetchSubscriptionProviderModelsApi`、`updateSubscriptionProviderModelApi`、`testSubscriptionProviderConfigApi`、`testSubscriptionProviderModelApi`。

---

## 18. WebSocket 实时通信

### 连接

- 端点：`GET /chat/ws`（默认 `/nexus/v1/chat/ws`），协议升级为 WebSocket。
- Origin 白名单由后端 `AllowedWebSocketOrigins` 控制；未配置时兼容允许全部来源，生产环境应显式配置。
- 桌面端可使用子协议 `nexus-desktop`。
- 鉴权失败以关闭码 `4401` 通知前端，触发 `nexus:auth-required`。
- 读超时 90s，服务端每 30s 发 Ping；前端心跳间隔默认 30s、超时 10s。

### 客户端 → 服务端消息

消息体为 JSON，必含 `type` 字段。前端 `WebSocketClient.send` 支持离线排队的类型：`ping` / `bind_session` / `unbind_session` / `subscribe_room` / `unsubscribe_room` / `subscribe_workspace` / `unsubscribe_workspace` / `subscribe_app_events` / `unsubscribe_app_events`；业务消息（`chat` / `interrupt` / `permission_response` / `input_queue`）不排队，连接不可用时直接丢弃。

| `type` | 说明 | 关键字段 |
|--------|------|---------|
| `ping` | 心跳 | — （回 `pong`） |
| `bind_session` | 绑定会话 | `session_key` |
| `unbind_session` | 解绑会话 | `session_key` |
| `subscribe_room` | 订阅房间事件 | `room_id` |
| `unsubscribe_room` | 取消订阅房间 | `room_id` |
| `subscribe_workspace` | 订阅工作区事件 | `agent_id` |
| `unsubscribe_workspace` | 取消订阅工作区 | `agent_id` |
| `subscribe_app_events` | 订阅应用事件 | — |
| `unsubscribe_app_events` | 取消订阅应用事件 | — |
| `chat` | 发送对话消息 | `session_key`, `agent_id?`, `room_id?`, `conversation_id?`, `content`, `attachments?`, `client_request_id`, `client_message_id`, `delivery_policy` |
| `interrupt` | 中断当前轮次 | `session_key`, `round_id`（DM）/ `msg_id`（Room） |
| `input_queue` | 输入队列操作 | `session_key`, `action`/`action_type`, `client_request_id?`, `client_message_id?`, `item_id?`, `content?`, `attachments?`, `ordered_ids?`, `delivery_policy` |
| `permission_response` | 权限请求响应 | 由权限运行时约定 |

> 带 `method` 字段的消息会进入 App-Server RPC 通道（`handleAppServerRPC`），用于 Goal 等线程级 RPC。

### `chat` 消息字段说明

- `delivery_policy`：投递策略，由 `protocol.NormalizeChatDeliveryPolicy` 归一化（如 `queue` / `immediate`）。
- `attachments`：附件列表，经 `protocol.ChatAttachmentsFromAny` 解析。
- `client_request_id`：单次 WebSocket 发送尝试，用于匹配服务端 ACK 或错误事件。
- `client_message_id`：逻辑消息身份；`input_queue enqueue` 在 ACK 未知后重试时必须复用，用于后端持久化幂等去重。
- Room 会话额外支持 `room_id`、`conversation_id`、`agent_id`（附件归属 Agent）。

### 服务端 → 客户端事件

服务端通过 `WebSocketSender.SendEvent` 推送 `event_type` 标识的事件，前端 `onMessage` 回调统一消费。常见事件由 `internal/protocol` 构造，包括：

- `pong` — 心跳响应。
- `chat_ack` — 对话消息受理确认，回传 `client_request_id` / `client_message_id` 与后端生成的 canonical round/message identity。
- `input_queue_ack` — 用户入队请求持久化确认，仅向请求连接单播；回传 `client_request_id`、稳定 `client_message_id`、canonical `item_id` 与 `duplicate`。共享队列当前状态仍由 `input_queue` 快照表达。
- `round_status` — 轮次状态变更（`running` / `finished` / `interrupted` / `error`）；失败终态可在 `data.message` 携带可展示原因。
- `runtime_status` — Runtime 瞬时阶段；`status: "compacting"` 表示正在压缩上下文，`status: null` 清除该阶段。
- `gateway_error` — 网关错误（`error_type` 含 `chat_error` / `interrupt_error` / `input_queue_error` / `not_implemented` / `unknown_message_type` / `permission_request_not_found` 等）。
- `workflow_changed` — Workflow 定义或运行状态变更；payload 包含 `action`、`workflow_id`、`run_id?`、`run_revision?`、`last_event_sequence?`、`node_key?`、`node_run_id?`、Room/Goal 绑定、`latest_phase?`、节点进度计数、`recovery_state`、`recovery_next_action`、`recovery_can_*` capability，以及 `active_node_run_ids`、`retryable_node_run_ids`、`redispatch_active_node_run_ids` 和 `redispatch_active_node_count` 用于标记可检查、重试或显式恢复的 target node runs；绑定 run 的事件还可携带轻量 `workflow_provenance`，用于 Goal rail 和 Goal continuation 展示来源、Claude run id、subagent/transcript 统计。
- Room / Workspace / App Event 订阅渠道推送的实时事件（房间消息、工作区文件变更、应用级事件）。
- Goal 事件广播（经 `goal_event_broadcaster` 推送到 `goalRPCSubs`）。

事件模型在 `internal/protocol/event.go` 定义，前端类型见 `web/src/types/generated/protocol.ts`（由 `tools/protocol-tsgen` 生成）。

---

## 附：路径前缀与别名

- **API 前缀**：所有路径默认带 `/nexus/v1` 前缀。下表以外，后端还为部分能力提供等价的别名路径，前端优先使用结构化路径：
  - `/capability/scheduled/*` ↔ `/scheduled/*`（定时任务扁平别名）
- **静态资源**：`mountWebAppRoutes` 托管 Vite 构建产物，`/assets/*` 长缓存（immutable），HTML 文件 `no-cache`；非 API 路径回退到 `index.html` / `app.html` / `settings.html` / `oauth-callback.html`。
