// INPUT: Workflow HTTP, MCP, Room, Goal, and web clients exchanging canonical workflow definitions and runs.
// OUTPUT: Shared protocol structs, enums, recovery projections, execution snapshots, and dispatch truth.
// POS: Cross-boundary Workflow contract source consumed by backend services, storage projections, and TS mirrors.
package protocol

import (
	"errors"
	"time"
)

// WorkflowDefinitionStatus 表示可复用 workflow 定义的生命周期状态。
type WorkflowDefinitionStatus string

const (
	WorkflowDefinitionStatusDraft    WorkflowDefinitionStatus = "draft"
	WorkflowDefinitionStatusActive   WorkflowDefinitionStatus = "active"
	WorkflowDefinitionStatusArchived WorkflowDefinitionStatus = "archived"
)

// WorkflowRunStatus 表示一次 workflow 执行的生命周期状态。
type WorkflowRunStatus string

const (
	WorkflowRunStatusQueued    WorkflowRunStatus = "queued"
	WorkflowRunStatusRunning   WorkflowRunStatus = "running"
	WorkflowRunStatusPaused    WorkflowRunStatus = "paused"
	WorkflowRunStatusSucceeded WorkflowRunStatus = "succeeded"
	WorkflowRunStatusFailed    WorkflowRunStatus = "failed"
	WorkflowRunStatusCancelled WorkflowRunStatus = "cancelled"
)

// WorkflowRunScriptStatus 表示 durable execution snapshot 中 JS 脚本的执行状态。
type WorkflowRunScriptStatus string

const (
	WorkflowRunScriptStatusNotStarted      WorkflowRunScriptStatus = "not_started"
	WorkflowRunScriptStatusRunning         WorkflowRunScriptStatus = "running"
	WorkflowRunScriptStatusYielded         WorkflowRunScriptStatus = "yielded"
	WorkflowRunScriptStatusWaitingForHuman WorkflowRunScriptStatus = "waiting_for_human"
	WorkflowRunScriptStatusFailed          WorkflowRunScriptStatus = "failed"
	WorkflowRunScriptStatusRetrying        WorkflowRunScriptStatus = "retrying"
	WorkflowRunScriptStatusCompleted       WorkflowRunScriptStatus = "completed"
	WorkflowRunScriptStatusCancelled       WorkflowRunScriptStatus = "cancelled"
)

// WorkflowRunTerminalKind 表示当前 run 终态由哪类执行边界产生。
type WorkflowRunTerminalKind string

const (
	WorkflowRunTerminalKindScript   WorkflowRunTerminalKind = "script"
	WorkflowRunTerminalKindResult   WorkflowRunTerminalKind = "result"
	WorkflowRunTerminalKindDispatch WorkflowRunTerminalKind = "dispatch"
	WorkflowRunTerminalKindNode     WorkflowRunTerminalKind = "node"
	WorkflowRunTerminalKindControl  WorkflowRunTerminalKind = "control"
)

// WorkflowRunGoalScope 表示 workflow run 查询或恢复时的 Goal 绑定范围。
type WorkflowRunGoalScope string

const (
	WorkflowRunGoalScopeCurrentGoal WorkflowRunGoalScope = "current_goal"
	WorkflowRunGoalScopeGoal        WorkflowRunGoalScope = "goal"
	WorkflowRunGoalScopeRoom        WorkflowRunGoalScope = "room"
	WorkflowRunGoalScopeUnbound     WorkflowRunGoalScope = "unbound"
)

// WorkflowNodeRunStatus 表示 workflow 节点执行尝试的状态。
type WorkflowNodeRunStatus string

const (
	WorkflowNodeRunStatusPending   WorkflowNodeRunStatus = "pending"
	WorkflowNodeRunStatusRunning   WorkflowNodeRunStatus = "running"
	WorkflowNodeRunStatusSucceeded WorkflowNodeRunStatus = "succeeded"
	WorkflowNodeRunStatusFailed    WorkflowNodeRunStatus = "failed"
	WorkflowNodeRunStatusSkipped   WorkflowNodeRunStatus = "skipped"
	WorkflowNodeRunStatusCancelled WorkflowNodeRunStatus = "cancelled"
)

// WorkflowDispatchKind 表示 workflow 节点向外部执行面发出的调用类型。
type WorkflowDispatchKind string

const (
	WorkflowDispatchKindAgent WorkflowDispatchKind = "agent"
	WorkflowDispatchKindRoom  WorkflowDispatchKind = "room"
)

// WorkflowDispatchStatus 表示 durable outbound dispatch 的生命周期状态。
type WorkflowDispatchStatus string

const (
	WorkflowDispatchStatusPlanned   WorkflowDispatchStatus = "planned"
	WorkflowDispatchStatusClaimed   WorkflowDispatchStatus = "claimed"
	WorkflowDispatchStatusAccepted  WorkflowDispatchStatus = "accepted"
	WorkflowDispatchStatusSettled   WorkflowDispatchStatus = "settled"
	WorkflowDispatchStatusAmbiguous WorkflowDispatchStatus = "ambiguous"
	WorkflowDispatchStatusFailed    WorkflowDispatchStatus = "failed"
)

// WorkflowExecutorType 表示 workflow 节点的执行主体。
type WorkflowExecutorType string

const (
	WorkflowExecutorTypeAgent    WorkflowExecutorType = "agent"
	WorkflowExecutorTypeWorkflow WorkflowExecutorType = "workflow"
	WorkflowExecutorTypeHuman    WorkflowExecutorType = "human"
	WorkflowExecutorTypeTool     WorkflowExecutorType = "tool"
	WorkflowExecutorTypeRoom     WorkflowExecutorType = "room"
)

var (
	// ErrWorkflowDefinitionNotFound 表示 workflow 定义不存在。
	ErrWorkflowDefinitionNotFound = errors.New("workflow definition not found")
	// ErrWorkflowRunNotFound 表示 workflow 运行记录不存在。
	ErrWorkflowRunNotFound = errors.New("workflow run not found")
	// ErrWorkflowRunConflict 表示 workflow run 已在调用方读取后发生并发变化。
	ErrWorkflowRunConflict = errors.New("workflow run changed concurrently")
	// ErrWorkflowInvalidInput 表示 workflow 请求参数非法。
	ErrWorkflowInvalidInput = errors.New("workflow invalid input")
)

// WorkflowDefinition 表示可保存和复用的 workflow。
type WorkflowDefinition struct {
	WorkflowID     string                   `json:"workflow_id"`
	OwnerUserID    string                   `json:"owner_user_id,omitempty"`
	Scope          string                   `json:"scope"`
	RoomID         string                   `json:"room_id,omitempty"`
	Name           string                   `json:"name"`
	Title          string                   `json:"title"`
	Description    string                   `json:"description,omitempty"`
	CommandName    string                   `json:"command_name,omitempty"`
	CommandEnabled bool                     `json:"command_enabled"`
	Status         WorkflowDefinitionStatus `json:"status"`
	Script         string                   `json:"script"`
	Nodes          []WorkflowNode           `json:"nodes,omitempty"`
	Metadata       map[string]any           `json:"metadata,omitempty"`
	ClaudeTrace    *WorkflowClaudeTrace     `json:"claude_trace,omitempty"`
	CreatedAt      time.Time                `json:"created_at"`
	UpdatedAt      time.Time                `json:"updated_at"`
}

// WorkflowClaudeTrace 表示从 Claude project workflow run trace 提取的安全摘要。
type WorkflowClaudeTrace struct {
	RunID          string                         `json:"run_id,omitempty"`
	WorkflowName   string                         `json:"workflow_name,omitempty"`
	Status         string                         `json:"status,omitempty"`
	Summary        string                         `json:"summary,omitempty"`
	Timestamp      string                         `json:"timestamp,omitempty"`
	DefaultModel   string                         `json:"default_model,omitempty"`
	ScriptPath     string                         `json:"script_path,omitempty"`
	AgentCount     int64                          `json:"agent_count,omitempty"`
	DurationMs     int64                          `json:"duration_ms,omitempty"`
	TotalTokens    int64                          `json:"total_tokens,omitempty"`
	TotalToolCalls int64                          `json:"total_tool_calls,omitempty"`
	LogsCount      int64                          `json:"logs_count,omitempty"`
	Subagents      *WorkflowClaudeSubagentSummary `json:"subagents,omitempty"`
}

// WorkflowClaudeSubagentSummary 表示 Claude workflow subagent transcript 的统计摘要。
type WorkflowClaudeSubagentSummary struct {
	Directory                string                               `json:"directory,omitempty"`
	AgentCount               int64                                `json:"agent_count,omitempty"`
	MetaCount                int64                                `json:"meta_count,omitempty"`
	TranscriptCount          int64                                `json:"transcript_count,omitempty"`
	MessageCount             int64                                `json:"message_count,omitempty"`
	AssistantMessageCount    int64                                `json:"assistant_message_count,omitempty"`
	UserMessageCount         int64                                `json:"user_message_count,omitempty"`
	AttachmentMessageCount   int64                                `json:"attachment_message_count,omitempty"`
	ToolUseEventCount        int64                                `json:"tool_use_event_count,omitempty"`
	ToolUseBlockCount        int64                                `json:"tool_use_block_count,omitempty"`
	ToolResultBlockCount     int64                                `json:"tool_result_block_count,omitempty"`
	InputTokens              int64                                `json:"input_tokens,omitempty"`
	OutputTokens             int64                                `json:"output_tokens,omitempty"`
	CacheReadInputTokens     int64                                `json:"cache_read_input_tokens,omitempty"`
	CacheCreationInputTokens int64                                `json:"cache_creation_input_tokens,omitempty"`
	MaxSpawnDepth            int64                                `json:"max_spawn_depth,omitempty"`
	FirstTimestamp           string                               `json:"first_timestamp,omitempty"`
	LastTimestamp            string                               `json:"last_timestamp,omitempty"`
	AgentTypes               map[string]int64                     `json:"agent_types,omitempty"`
	Agents                   []WorkflowClaudeSubagentAgentSummary `json:"agents,omitempty"`
	SummarizedAgentCount     int64                                `json:"summarized_agent_count,omitempty"`
	AgentsTruncated          bool                                 `json:"agents_truncated,omitempty"`
}

// WorkflowClaudeSubagentAgentSummary 表示单个 Claude workflow subagent transcript 的统计摘要。
type WorkflowClaudeSubagentAgentSummary struct {
	AgentID                  string           `json:"agent_id,omitempty"`
	AgentType                string           `json:"agent_type,omitempty"`
	SpawnDepth               int64            `json:"spawn_depth,omitempty"`
	MetaPath                 string           `json:"meta_path,omitempty"`
	TranscriptPath           string           `json:"transcript_path,omitempty"`
	TranscriptSizeBytes      int64            `json:"transcript_size_bytes,omitempty"`
	TranscriptModTime        string           `json:"transcript_mod_time,omitempty"`
	MessageCount             int64            `json:"message_count,omitempty"`
	AssistantMessageCount    int64            `json:"assistant_message_count,omitempty"`
	UserMessageCount         int64            `json:"user_message_count,omitempty"`
	AttachmentMessageCount   int64            `json:"attachment_message_count,omitempty"`
	ToolUseEventCount        int64            `json:"tool_use_event_count,omitempty"`
	ToolUseBlockCount        int64            `json:"tool_use_block_count,omitempty"`
	ToolResultBlockCount     int64            `json:"tool_result_block_count,omitempty"`
	InputTokens              int64            `json:"input_tokens,omitempty"`
	OutputTokens             int64            `json:"output_tokens,omitempty"`
	CacheReadInputTokens     int64            `json:"cache_read_input_tokens,omitempty"`
	CacheCreationInputTokens int64            `json:"cache_creation_input_tokens,omitempty"`
	FirstTimestamp           string           `json:"first_timestamp,omitempty"`
	LastTimestamp            string           `json:"last_timestamp,omitempty"`
	StopReasons              map[string]int64 `json:"stop_reasons,omitempty"`
	TranscriptError          string           `json:"transcript_error,omitempty"`
}

// WorkflowRunProvenance 表示一次 workflow run 使用的安全 definition/source 摘要。
type WorkflowRunProvenance struct {
	WorkflowID        string                 `json:"workflow_id,omitempty"`
	Name              string                 `json:"name,omitempty"`
	Title             string                 `json:"title,omitempty"`
	CommandName       string                 `json:"command_name,omitempty"`
	DefinitionSource  string                 `json:"definition_source,omitempty"`
	FileSourceType    string                 `json:"file_source_type,omitempty"`
	FilePath          string                 `json:"file_path,omitempty"`
	TracePath         string                 `json:"trace_path,omitempty"`
	SourceScriptPath  string                 `json:"source_script_path,omitempty"`
	ScriptPath        string                 `json:"script_path,omitempty"`
	TemplateID        string                 `json:"template_id,omitempty"`
	TemplateTitle     string                 `json:"template_title,omitempty"`
	Capabilities      []string               `json:"capabilities,omitempty"`
	Phases            []WorkflowCommandPhase `json:"phases,omitempty"`
	ClaudeTrace       *WorkflowClaudeTrace   `json:"claude_trace,omitempty"`
	SubagentCount     int64                  `json:"subagent_count,omitempty"`
	TranscriptCount   int64                  `json:"transcript_count,omitempty"`
	ToolUseEventCount int64                  `json:"tool_use_event_count,omitempty"`
}

// WorkflowNode 表示 workflow DAG 中的一个执行节点。
type WorkflowNode struct {
	NodeID       string               `json:"node_id"`
	WorkflowID   string               `json:"workflow_id,omitempty"`
	NodeKey      string               `json:"node_key"`
	Title        string               `json:"title"`
	Description  string               `json:"description,omitempty"`
	ExecutorType WorkflowExecutorType `json:"executor_type"`
	ExecutorRef  string               `json:"executor_ref,omitempty"`
	DependsOn    []string             `json:"depends_on,omitempty"`
	InputSchema  map[string]any       `json:"input_schema,omitempty"`
	OutputSchema map[string]any       `json:"output_schema,omitempty"`
	Position     map[string]any       `json:"position,omitempty"`
	CreatedAt    time.Time            `json:"created_at"`
	UpdatedAt    time.Time            `json:"updated_at"`
}

// WorkflowRun 表示一次 workflow 执行记录。
type WorkflowRun struct {
	RunID             string                                `json:"run_id"`
	WorkflowID        string                                `json:"workflow_id"`
	OwnerUserID       string                                `json:"owner_user_id,omitempty"`
	RoomID            string                                `json:"room_id,omitempty"`
	ConversationID    string                                `json:"conversation_id,omitempty"`
	SessionKey        string                                `json:"session_key,omitempty"`
	GoalID            string                                `json:"goal_id,omitempty"`
	GoalTaskID        string                                `json:"goal_task_id,omitempty"`
	Status            WorkflowRunStatus                     `json:"status"`
	Input             map[string]any                        `json:"input,omitempty"`
	Decision          map[string]any                        `json:"decision,omitempty"`
	Summary           string                                `json:"summary,omitempty"`
	Error             string                                `json:"error,omitempty"`
	Revision          int64                                 `json:"revision"`
	LastEventSequence int64                                 `json:"last_event_sequence"`
	Execution         *WorkflowRunExecutionSnapshot         `json:"execution,omitempty"`
	State             map[string]any                        `json:"state"`
	LatestPhase       string                                `json:"latest_phase,omitempty"`
	Progress          *WorkflowRunProgress                  `json:"progress,omitempty"`
	Recovery          *WorkflowRunRecovery                  `json:"recovery,omitempty"`
	Provenance        *WorkflowRunProvenance                `json:"workflow_provenance,omitempty"`
	CompletedResults  map[string]WorkflowRunCompletedResult `json:"completed_results,omitempty"`
	NodeRuns          []WorkflowNodeRun                     `json:"node_runs,omitempty"`
	Events            []WorkflowEvent                       `json:"events,omitempty"`
	ExecutionEvents   []WorkflowEvent                       `json:"-"`
	Artifacts         []WorkflowArtifact                    `json:"artifacts,omitempty"`
	StartedAt         *time.Time                            `json:"started_at,omitempty"`
	FinishedAt        *time.Time                            `json:"finished_at,omitempty"`
	CreatedAt         time.Time                             `json:"created_at"`
	UpdatedAt         time.Time                             `json:"updated_at"`
}

// WorkflowRunExecutionSnapshot 是 run 当前可恢复执行真相；events 仅保留审计职责。
type WorkflowRunExecutionSnapshot struct {
	Version                 int                                  `json:"version"`
	Script                  WorkflowRunScriptSnapshot            `json:"script"`
	LatestPhase             string                               `json:"latest_phase,omitempty"`
	WaitingHumanCheckpoints []WorkflowRunHumanCheckpointSnapshot `json:"waiting_human_checkpoints,omitempty"`
	FinalResult             *WorkflowRunFinalResultSnapshot      `json:"final_result,omitempty"`
	Terminal                *WorkflowRunTerminalSnapshot         `json:"terminal,omitempty"`
	LastEventID             string                               `json:"last_event_id,omitempty"`
	LastEventSequence       int64                                `json:"last_event_sequence"`
	UpdatedAt               time.Time                            `json:"updated_at"`
}

// WorkflowRunScriptSnapshot 保存最后一次 committed state，并把失败现场作为独立证据保留。
type WorkflowRunScriptSnapshot struct {
	Status        WorkflowRunScriptStatus   `json:"status"`
	Attempt       int                       `json:"attempt"`
	State         map[string]any            `json:"state,omitempty"`
	StateCaptured bool                      `json:"state_captured"`
	Failure       *WorkflowRunScriptFailure `json:"failure,omitempty"`
}

// WorkflowRunScriptFailure 保存脚本失败现场；retry 默认仍从 committed state 恢复。
type WorkflowRunScriptFailure struct {
	Error         string         `json:"error"`
	State         map[string]any `json:"state,omitempty"`
	StateCaptured bool           `json:"state_captured"`
	EventID       string         `json:"event_id"`
	Attempt       int            `json:"attempt"`
	FailedAt      time.Time      `json:"failed_at"`
}

// WorkflowRunHumanCheckpointSnapshot 保存一个仍待响应的人工 checkpoint。
type WorkflowRunHumanCheckpointSnapshot struct {
	Key     string         `json:"key"`
	Details map[string]any `json:"details,omitempty"`
}

// WorkflowRunFinalResultSnapshot 区分显式 return null 与尚无最终结果。
type WorkflowRunFinalResultSnapshot struct {
	Value       any       `json:"value"`
	EventID     string    `json:"event_id"`
	CompletedAt time.Time `json:"completed_at"`
}

// WorkflowRunTerminalSnapshot 将当前终态绑定到产生它的事件，避免旧失败证据误导恢复。
type WorkflowRunTerminalSnapshot struct {
	Status     WorkflowRunStatus       `json:"status"`
	Kind       WorkflowRunTerminalKind `json:"kind"`
	EventID    string                  `json:"event_id,omitempty"`
	Message    string                  `json:"message,omitempty"`
	OccurredAt time.Time               `json:"occurred_at"`
}

// WorkflowRunCompletedResult 表示脚本重入时按 helper call key 注入的 latest-attempt 完成结果。
type WorkflowRunCompletedResult struct {
	CallKey      string                `json:"call_key"`
	NodeRunID    string                `json:"node_run_id,omitempty"`
	NodeKey      string                `json:"node_key,omitempty"`
	Status       WorkflowNodeRunStatus `json:"status"`
	ExecutorType WorkflowExecutorType  `json:"executor_type,omitempty"`
	Attempt      int                   `json:"attempt,omitempty"`
	Value        any                   `json:"value,omitempty"`
	Error        string                `json:"error,omitempty"`
}

// WorkflowRunProgress 表示 workflow run 的 latest-attempt 进度摘要。
type WorkflowRunProgress struct {
	NodeCount          int `json:"node_count"`
	NodeRunCount       int `json:"node_run_count"`
	PendingNodeCount   int `json:"pending_node_count"`
	RunningNodeCount   int `json:"running_node_count"`
	ActiveNodeCount    int `json:"active_node_count"`
	SucceededNodeCount int `json:"succeeded_node_count"`
	CompletedNodeCount int `json:"completed_node_count"`
	FailedNodeCount    int `json:"failed_node_count"`
	SkippedNodeCount   int `json:"skipped_node_count"`
	CancelledNodeCount int `json:"cancelled_node_count"`
	RetryableNodeCount int `json:"retryable_node_count"`
}

// WorkflowRunRecovery 表示 workflow run 的恢复状态和下一步建议。
type WorkflowRunRecovery struct {
	State                      string                       `json:"state,omitempty"`
	NextAction                 string                       `json:"next_action,omitempty"`
	CanResume                  bool                         `json:"can_resume"`
	CanRetry                   bool                         `json:"can_retry"`
	CanRedispatchActive        bool                         `json:"can_redispatch_active"`
	CanPause                   bool                         `json:"can_pause"`
	CanCancel                  bool                         `json:"can_cancel"`
	ActiveNodeRunIDs           []string                     `json:"active_node_run_ids,omitempty"`
	RedispatchActiveNodeRunIDs []string                     `json:"redispatch_active_node_run_ids,omitempty"`
	RetryableNodeRunIDs        []string                     `json:"retryable_node_run_ids,omitempty"`
	WaitingHumanCheckpoint     map[string]any               `json:"waiting_human_checkpoint,omitempty"`
	SuggestedActions           []WorkflowRunSuggestedAction `json:"suggested_actions,omitempty"`
}

// WorkflowRunSuggestedAction 表示 UI 和模型可共用的 workflow 恢复动作建议。
type WorkflowRunSuggestedAction struct {
	Action           string                              `json:"action"`
	Tool             string                              `json:"tool,omitempty"`
	Priority         int                                 `json:"priority"`
	Kind             string                              `json:"kind,omitempty"`
	Reason           string                              `json:"reason,omitempty"`
	Args             map[string]any                      `json:"args,omitempty"`
	NodeRunID        string                              `json:"node_run_id,omitempty"`
	NodeKey          string                              `json:"node_key,omitempty"`
	Status           string                              `json:"status,omitempty"`
	CheckpointKey    string                              `json:"checkpoint_key,omitempty"`
	Checkpoint       string                              `json:"checkpoint,omitempty"`
	Phase            string                              `json:"phase,omitempty"`
	ResponseSchema   map[string]any                      `json:"response_schema,omitempty"`
	ResponseFields   []WorkflowRunSuggestedResponseField `json:"response_fields,omitempty"`
	AgentType        string                              `json:"agent_type,omitempty"`
	ActiveNodeRunIDs []string                            `json:"active_node_run_ids,omitempty"`
	NodeRunIDs       []string                            `json:"node_run_ids,omitempty"`
	NodeContexts     []WorkflowRunSuggestedNodeContext   `json:"node_contexts,omitempty"`
}

// WorkflowRunSuggestedResponseField 表示人工 checkpoint 恢复动作需要填写的响应字段。
type WorkflowRunSuggestedResponseField struct {
	Key         string   `json:"key,omitempty"`
	Type        string   `json:"type,omitempty"`
	Required    bool     `json:"required,omitempty"`
	Title       string   `json:"title,omitempty"`
	Description string   `json:"description,omitempty"`
	Enum        []string `json:"enum,omitempty"`
}

// WorkflowRunSuggestedNodeContext 表示恢复动作关联节点的路由上下文。
type WorkflowRunSuggestedNodeContext struct {
	NodeRunID string `json:"node_run_id,omitempty"`
	NodeKey   string `json:"node_key,omitempty"`
	Status    string `json:"status,omitempty"`
	Phase     string `json:"phase,omitempty"`
	AgentType string `json:"agent_type,omitempty"`
}

// WorkflowNodeRun 表示 workflow DAG 节点的一次执行尝试。
type WorkflowNodeRun struct {
	NodeRunID    string                `json:"node_run_id"`
	RunID        string                `json:"run_id"`
	NodeID       string                `json:"node_id,omitempty"`
	NodeKey      string                `json:"node_key"`
	Attempt      int                   `json:"attempt"`
	Status       WorkflowNodeRunStatus `json:"status"`
	ExecutorType WorkflowExecutorType  `json:"executor_type"`
	ExecutorRef  string                `json:"executor_ref,omitempty"`
	TaskID       string                `json:"task_id,omitempty"`
	SessionKey   string                `json:"session_key,omitempty"`
	Input        map[string]any        `json:"input,omitempty"`
	Output       map[string]any        `json:"output,omitempty"`
	Error        string                `json:"error,omitempty"`
	Dispatch     *WorkflowDispatch     `json:"dispatch,omitempty"`
	StartedAt    *time.Time            `json:"started_at,omitempty"`
	FinishedAt   *time.Time            `json:"finished_at,omitempty"`
	CreatedAt    time.Time             `json:"created_at"`
	UpdatedAt    time.Time             `json:"updated_at"`
}

// WorkflowDispatch 是节点尝试当前 durable outbound dispatch 的 canonical truth。
type WorkflowDispatch struct {
	DispatchID         string                 `json:"dispatch_id"`
	RunID              string                 `json:"run_id"`
	NodeRunID          string                 `json:"node_run_id"`
	Kind               WorkflowDispatchKind   `json:"kind"`
	Epoch              int                    `json:"epoch"`
	IdempotencyKey     string                 `json:"idempotency_key"`
	RequestFingerprint string                 `json:"request_fingerprint"`
	Status             WorkflowDispatchStatus `json:"status"`
	LeaseOwner         string                 `json:"lease_owner,omitempty"`
	LeaseExpiresAt     *time.Time             `json:"lease_expires_at,omitempty"`
	FencingToken       int64                  `json:"fencing_token"`
	Attempt            int                    `json:"attempt"`
	RoundID            string                 `json:"round_id,omitempty"`
	UserMessageID      string                 `json:"user_message_id,omitempty"`
	ExternalID         string                 `json:"external_id,omitempty"`
	RedispatchSource   string                 `json:"redispatch_source,omitempty"`
	Receipt            map[string]any         `json:"receipt,omitempty"`
	LastError          string                 `json:"last_error,omitempty"`
	AcceptedAt         *time.Time             `json:"accepted_at,omitempty"`
	SettledAt          *time.Time             `json:"settled_at,omitempty"`
	CreatedAt          time.Time              `json:"created_at"`
	UpdatedAt          time.Time              `json:"updated_at"`
}

// WorkflowEvent 表示 workflow run 的审计和可视化事件。
type WorkflowEvent struct {
	EventID       string         `json:"event_id"`
	RunID         string         `json:"run_id"`
	EventSequence int64          `json:"event_sequence"`
	RunRevision   int64          `json:"run_revision"`
	EventType     string         `json:"event_type"`
	NodeID        string         `json:"node_id,omitempty"`
	Message       string         `json:"message,omitempty"`
	Payload       map[string]any `json:"payload,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
}

// WorkflowEventCursorState 表示增量事件游标相对当前 durable 事件历史的位置。
type WorkflowEventCursorState string

const (
	WorkflowEventCursorStateOK         WorkflowEventCursorState = "ok"
	WorkflowEventCursorStateHistoryGap WorkflowEventCursorState = "history_gap"
	WorkflowEventCursorStateAhead      WorkflowEventCursorState = "cursor_ahead"
)

// WorkflowEventCursorGap 明确要求消费者重读 canonical run snapshot，不能静默跨过事件缺口。
type WorkflowEventCursorGap struct {
	ExpectedSequence        int64 `json:"expected_sequence"`
	AvailableSequence       int64 `json:"available_sequence"`
	RequiresSnapshotRefresh bool  `json:"requires_snapshot_refresh"`
}

// WorkflowEventPage 返回固定 run watermark 内的 durable 审计事件页。
// RunRevision 可能大于 LastEventSequence，因为没有审计事件的 aggregate mutation 也会推进 revision。
type WorkflowEventPage struct {
	RunID                  string                   `json:"run_id"`
	AfterSequence          int64                    `json:"after_sequence"`
	NextAfterSequence      int64                    `json:"next_after_sequence"`
	RunRevision            int64                    `json:"run_revision"`
	LastEventSequence      int64                    `json:"last_event_sequence"`
	FirstAvailableSequence int64                    `json:"first_available_sequence"`
	HasMore                bool                     `json:"has_more"`
	CaughtUp               bool                     `json:"caught_up"`
	CursorState            WorkflowEventCursorState `json:"cursor_state"`
	Gap                    *WorkflowEventCursorGap  `json:"gap,omitempty"`
	Events                 []WorkflowEvent          `json:"events"`
}

// WorkflowArtifact 表示 workflow run 产出的结构化结果。
type WorkflowArtifact struct {
	ArtifactID string    `json:"artifact_id"`
	RunID      string    `json:"run_id"`
	NodeID     string    `json:"node_id,omitempty"`
	Kind       string    `json:"kind"`
	Title      string    `json:"title"`
	URI        string    `json:"uri,omitempty"`
	Content    string    `json:"content,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
}

// WorkflowCommand 表示 slash command 可发现入口。
type WorkflowCommand struct {
	CommandName                  string                          `json:"command_name"`
	Title                        string                          `json:"title"`
	Description                  string                          `json:"description,omitempty"`
	WhenToUse                    string                          `json:"when_to_use,omitempty"`
	ArgumentHint                 string                          `json:"argument_hint,omitempty"`
	RequiresCommandOrchestration bool                            `json:"requires_command_orchestration,omitempty"`
	DefinitionSource             string                          `json:"definition_source,omitempty"`
	TemplateID                   string                          `json:"template_id,omitempty"`
	TemplateTitle                string                          `json:"template_title,omitempty"`
	Capabilities                 []string                        `json:"capabilities,omitempty"`
	FilePath                     string                          `json:"file_path,omitempty"`
	CommandFilePath              string                          `json:"command_file_path,omitempty"`
	ArgsTemplate                 map[string]any                  `json:"args_template,omitempty"`
	Phases                       []WorkflowCommandPhase          `json:"phases,omitempty"`
	RuntimeHelpers               []WorkflowTemplateRuntimeHelper `json:"runtime_helpers,omitempty"`
	RecoveryRules                []WorkflowTemplateRecoveryRule  `json:"recovery_rules,omitempty"`
	ClaudeTrace                  *WorkflowClaudeTrace            `json:"claude_trace,omitempty"`
	Source                       string                          `json:"source"`
	WorkflowID                   string                          `json:"workflow_id,omitempty"`
	Enabled                      bool                            `json:"enabled"`
}

// WorkflowCommandPhase 表示模型在启动前可见的 workflow 阶段摘要。
type WorkflowCommandPhase struct {
	Title  string `json:"title"`
	Detail string `json:"detail,omitempty"`
}

// RecommendWorkflowRequest 表示为一项 Room/Goal 任务推荐可复用 workflow 的请求。
type RecommendWorkflowRequest struct {
	OwnerUserID    string   `json:"-"`
	RoomID         string   `json:"room_id,omitempty"`
	ConversationID string   `json:"conversation_id,omitempty"`
	SessionKey     string   `json:"session_key,omitempty"`
	GoalID         string   `json:"goal_id,omitempty"`
	Task           string   `json:"task"`
	Capabilities   []string `json:"capabilities,omitempty"`
	Limit          int      `json:"limit,omitempty"`
}

// WorkflowRecommendationList 表示 workflow 推荐结果和启动前检查。
type WorkflowRecommendationList struct {
	Domain                  string                                 `json:"domain"`
	Action                  string                                 `json:"action"`
	Task                    string                                 `json:"task"`
	Scope                   WorkflowRecommendationScope            `json:"scope"`
	DecisionGuidance        WorkflowRecommendationDecisionGuidance `json:"decision_guidance"`
	RequestedCapabilities   []string                               `json:"requested_capabilities"`
	InferredCapabilities    []string                               `json:"inferred_capabilities"`
	Items                   []WorkflowRecommendation               `json:"items"`
	RunPreflight            *WorkflowRecommendationRunPreflight    `json:"run_preflight,omitempty"`
	CurrentGoalRunPreflight *WorkflowRecommendationRunPreflight    `json:"current_goal_run_preflight,omitempty"`
	Fallback                *WorkflowRecommendationFallback        `json:"fallback,omitempty"`
}

// WorkflowRecommendationScope 表示推荐计算所处的 Room/Goal 范围。
type WorkflowRecommendationScope struct {
	RoomID         string `json:"room_id,omitempty"`
	ConversationID string `json:"conversation_id,omitempty"`
	SessionKey     string `json:"session_key,omitempty"`
	GoalID         string `json:"goal_id,omitempty"`
}

// WorkflowRecommendationDecisionGuidance 表示模型和 UI 共用的 workflow 选择规则。
type WorkflowRecommendationDecisionGuidance struct {
	UseWorkflowWhen   []string `json:"use_workflow_when"`
	AvoidWorkflowWhen []string `json:"avoid_workflow_when"`
	SelectionFlow     []string `json:"selection_flow"`
}

// WorkflowRecommendation 表示一个可复用 workflow 候选及其启动前建议。
type WorkflowRecommendation struct {
	Name                         string                             `json:"name"`
	Title                        string                             `json:"title"`
	Description                  string                             `json:"description,omitempty"`
	WorkflowID                   string                             `json:"workflow_id"`
	WhenToUse                    string                             `json:"when_to_use,omitempty"`
	ArgumentHint                 string                             `json:"argument_hint,omitempty"`
	RequiresCommandOrchestration bool                               `json:"requires_command_orchestration,omitempty"`
	DefinitionSource             string                             `json:"definition_source,omitempty"`
	TemplateID                   string                             `json:"template_id,omitempty"`
	TemplateTitle                string                             `json:"template_title,omitempty"`
	Capabilities                 []string                           `json:"capabilities,omitempty"`
	FilePath                     string                             `json:"file_path,omitempty"`
	CommandFilePath              string                             `json:"command_file_path,omitempty"`
	ArgsTemplate                 map[string]any                     `json:"args_template,omitempty"`
	Phases                       []WorkflowCommandPhase             `json:"phases,omitempty"`
	ClaudeTrace                  *WorkflowClaudeTrace               `json:"claude_trace,omitempty"`
	Match                        WorkflowRecommendationMatch        `json:"match"`
	SuggestedNextTools           []WorkflowRecommendationNextTool   `json:"suggested_next_tools"`
	ExistingRuns                 []WorkflowRecommendationRunSummary `json:"existing_runs,omitempty"`
	ExistingRunGoalScope         string                             `json:"existing_run_goal_scope,omitempty"`
	CurrentGoalRuns              []WorkflowRecommendationRunSummary `json:"current_goal_runs,omitempty"`
	ExistingRunGuidance          string                             `json:"existing_run_guidance,omitempty"`
}

// WorkflowRecommendationMatch 表示任务与 workflow 候选的匹配信号。
type WorkflowRecommendationMatch struct {
	Score               int      `json:"score"`
	Confidence          string   `json:"confidence"`
	Reasons             []string `json:"reasons"`
	MatchedCapabilities []string `json:"matched_capabilities"`
	MatchedTerms        []string `json:"matched_terms"`
}

// WorkflowRecommendationNextTool 表示推荐后建议调用的模型工具或 UI 动作。
type WorkflowRecommendationNextTool struct {
	Name                         string         `json:"name"`
	Args                         map[string]any `json:"args,omitempty"`
	Reason                       string         `json:"reason,omitempty"`
	ArgumentHint                 string         `json:"argument_hint,omitempty"`
	ArgsTemplate                 map[string]any `json:"args_template,omitempty"`
	RequiresCommandOrchestration bool           `json:"requires_command_orchestration,omitempty"`
}

// WorkflowRecommendationRunPreflight 表示当前作用域内 workflow runs 的启动前检查。
type WorkflowRecommendationRunPreflight struct {
	GoalScope string                             `json:"goal_scope"`
	Count     int                                `json:"count"`
	Items     []WorkflowRecommendationRunSummary `json:"items"`
	Guidance  string                             `json:"guidance"`
}

// WorkflowRecommendationRunSummary 表示 workflow run 恢复判断所需的轻量摘要。
type WorkflowRecommendationRunSummary struct {
	RunID             string               `json:"run_id"`
	WorkflowID        string               `json:"workflow_id"`
	Status            WorkflowRunStatus    `json:"status"`
	Trigger           string               `json:"trigger,omitempty"`
	CommandName       string               `json:"command_name,omitempty"`
	GoalID            string               `json:"goal_id,omitempty"`
	LatestPhase       string               `json:"latest_phase,omitempty"`
	Progress          *WorkflowRunProgress `json:"progress,omitempty"`
	RetryableNodeRuns []WorkflowNodeRun    `json:"retryable_node_runs,omitempty"`
	ActiveNodeRunIDs  []string             `json:"active_node_run_ids,omitempty"`
	Recovery          *WorkflowRunRecovery `json:"recovery,omitempty"`
	CreatedAt         time.Time            `json:"created_at"`
	UpdatedAt         time.Time            `json:"updated_at"`
}

// WorkflowRecommendationFallback 表示没有命中候选时的创建建议。
type WorkflowRecommendationFallback struct {
	Reason             string                           `json:"reason"`
	SuggestedNextTools []WorkflowRecommendationNextTool `json:"suggested_next_tools"`
}

// WorkflowTemplate 表示可保存 Workflow 的脚本模板目录项。
type WorkflowTemplate struct {
	TemplateID     string                          `json:"template_id"`
	Title          string                          `json:"title"`
	Description    string                          `json:"description,omitempty"`
	WhenToUse      string                          `json:"when_to_use,omitempty"`
	CommandName    string                          `json:"command_name,omitempty"`
	Capabilities   []string                        `json:"capabilities,omitempty"`
	Phases         []WorkflowCommandPhase          `json:"phases,omitempty"`
	RuntimeHelpers []WorkflowTemplateRuntimeHelper `json:"runtime_helpers,omitempty"`
	RecoveryRules  []WorkflowTemplateRecoveryRule  `json:"recovery_rules,omitempty"`
}

// WorkflowTemplateRuntimeHelper 表示模板脚本可直接使用的 JS helper 契约。
type WorkflowTemplateRuntimeHelper struct {
	Name             string `json:"name"`
	Signature        string `json:"signature,omitempty"`
	Description      string `json:"description,omitempty"`
	RecoveryBehavior string `json:"recovery_behavior,omitempty"`
}

// WorkflowTemplateRecoveryRule 表示模板的持久恢复和重试约束。
type WorkflowTemplateRecoveryRule struct {
	Title  string `json:"title"`
	Detail string `json:"detail,omitempty"`
}

// WorkflowChangeEvent 表示 workflow 变更广播的轻量 payload。
type WorkflowChangeEvent struct {
	Action                      string                       `json:"action"`
	WorkflowID                  string                       `json:"workflow_id,omitempty"`
	RunID                       string                       `json:"run_id,omitempty"`
	RunRevision                 int64                        `json:"run_revision,omitempty"`
	LastEventSequence           int64                        `json:"last_event_sequence,omitempty"`
	Trigger                     string                       `json:"trigger,omitempty"`
	CommandName                 string                       `json:"command_name,omitempty"`
	NodeRunID                   string                       `json:"node_run_id,omitempty"`
	NodeKey                     string                       `json:"node_key,omitempty"`
	Attempt                     int                          `json:"attempt,omitempty"`
	Phase                       string                       `json:"phase,omitempty"`
	AgentType                   string                       `json:"agent_type,omitempty"`
	ChildRunID                  string                       `json:"child_run_id,omitempty"`
	ChildWorkflowID             string                       `json:"child_workflow_id,omitempty"`
	ChildStatus                 WorkflowRunStatus            `json:"child_status,omitempty"`
	ChildRunReused              bool                         `json:"child_run_reused,omitempty"`
	ChildRunReuseReason         string                       `json:"child_run_reuse_reason,omitempty"`
	RoomID                      string                       `json:"room_id,omitempty"`
	ConversationID              string                       `json:"conversation_id,omitempty"`
	GoalID                      string                       `json:"goal_id,omitempty"`
	GoalTaskID                  string                       `json:"goal_task_id,omitempty"`
	Status                      WorkflowRunStatus            `json:"status,omitempty"`
	NodeStatus                  WorkflowNodeRunStatus        `json:"node_status,omitempty"`
	LatestPhase                 string                       `json:"latest_phase,omitempty"`
	RecoveryState               string                       `json:"recovery_state,omitempty"`
	RecoveryNextAction          string                       `json:"recovery_next_action,omitempty"`
	RecoveryCanResume           bool                         `json:"recovery_can_resume,omitempty"`
	RecoveryCanRetry            bool                         `json:"recovery_can_retry,omitempty"`
	RecoveryCanRedispatchActive bool                         `json:"recovery_can_redispatch_active,omitempty"`
	RecoveryCanPause            bool                         `json:"recovery_can_pause,omitempty"`
	RecoveryCanCancel           bool                         `json:"recovery_can_cancel,omitempty"`
	ActiveNodeRunIDs            []string                     `json:"active_node_run_ids,omitempty"`
	RedispatchActiveNodeRunIDs  []string                     `json:"redispatch_active_node_run_ids,omitempty"`
	RetryableNodeRunIDs         []string                     `json:"retryable_node_run_ids,omitempty"`
	RecoverySuggestedActions    []WorkflowRunSuggestedAction `json:"recovery_suggested_actions,omitempty"`
	WorkflowProvenance          *WorkflowRunProvenance       `json:"workflow_provenance,omitempty"`
	NodeCount                   int                          `json:"node_count,omitempty"`
	ActiveNodeCount             int                          `json:"active_node_count,omitempty"`
	CompletedNodeCount          int                          `json:"completed_node_count,omitempty"`
	FailedNodeCount             int                          `json:"failed_node_count,omitempty"`
	RetryableNodeCount          int                          `json:"retryable_node_count,omitempty"`
	RedispatchActiveNodeCount   int                          `json:"redispatch_active_node_count,omitempty"`
}

// CreateWorkflowDefinitionRequest 表示创建 workflow 定义的请求。
type CreateWorkflowDefinitionRequest struct {
	OwnerUserID    string                      `json:"-"`
	Scope          string                      `json:"scope,omitempty"`
	RoomID         string                      `json:"room_id,omitempty"`
	Name           string                      `json:"name"`
	Title          string                      `json:"title"`
	Description    string                      `json:"description,omitempty"`
	TemplateID     string                      `json:"template_id,omitempty"`
	CommandName    string                      `json:"command_name,omitempty"`
	CommandEnabled *bool                       `json:"command_enabled,omitempty"`
	Script         string                      `json:"script,omitempty"`
	Nodes          []CreateWorkflowNodeRequest `json:"nodes,omitempty"`
	Metadata       map[string]any              `json:"metadata,omitempty"`
}

// UpdateWorkflowDefinitionRequest 表示更新可复用 workflow 定义的请求。
type UpdateWorkflowDefinitionRequest struct {
	OwnerUserID    string                    `json:"-"`
	Title          *string                   `json:"title,omitempty"`
	Description    *string                   `json:"description,omitempty"`
	CommandName    *string                   `json:"command_name,omitempty"`
	CommandEnabled *bool                     `json:"command_enabled,omitempty"`
	Status         *WorkflowDefinitionStatus `json:"status,omitempty"`
	Script         *string                   `json:"script,omitempty"`
	Metadata       map[string]any            `json:"metadata,omitempty"`
}

// CreateWorkflowNodeRequest 表示创建 workflow 节点的请求。
type CreateWorkflowNodeRequest struct {
	NodeKey      string               `json:"node_key"`
	Title        string               `json:"title"`
	Description  string               `json:"description,omitempty"`
	ExecutorType WorkflowExecutorType `json:"executor_type"`
	ExecutorRef  string               `json:"executor_ref,omitempty"`
	DependsOn    []string             `json:"depends_on,omitempty"`
	InputSchema  map[string]any       `json:"input_schema,omitempty"`
	OutputSchema map[string]any       `json:"output_schema,omitempty"`
	Position     map[string]any       `json:"position,omitempty"`
}

// CreateWorkflowRunRequest 表示创建 workflow run 的请求。
type CreateWorkflowRunRequest struct {
	OwnerUserID     string         `json:"-"`
	RoomID          string         `json:"room_id,omitempty"`
	ConversationID  string         `json:"conversation_id,omitempty"`
	SessionKey      string         `json:"session_key,omitempty"`
	GoalID          string         `json:"goal_id,omitempty"`
	GoalTaskID      string         `json:"goal_task_id,omitempty"`
	ScriptPath      string         `json:"script_path,omitempty"`
	ResumeFromRunID string         `json:"resume_from_run_id,omitempty"`
	Input           map[string]any `json:"input,omitempty"`
	Decision        map[string]any `json:"decision,omitempty"`
}

// ResumeWorkflowRunRequest 表示恢复 workflow run 的请求。
type ResumeWorkflowRunRequest struct {
	OwnerUserID       string `json:"-"`
	Reason            string `json:"reason,omitempty"`
	CheckpointKey     string `json:"checkpoint_key,omitempty"`
	Response          any    `json:"response,omitempty"`
	RedispatchActive  bool   `json:"redispatch_active,omitempty"`
	RetryFailedScript bool   `json:"retry_failed_script,omitempty"`
}

// ResumeWorkflowRunsRequest 表示批量恢复 workflow run 的请求。
type ResumeWorkflowRunsRequest struct {
	OwnerUserID      string               `json:"-"`
	WorkflowID       string               `json:"workflow_id,omitempty"`
	RoomID           string               `json:"room_id,omitempty"`
	ConversationID   string               `json:"conversation_id,omitempty"`
	GoalID           string               `json:"goal_id,omitempty"`
	GoalScope        WorkflowRunGoalScope `json:"goal_scope,omitempty"`
	Limit            int                  `json:"limit,omitempty"`
	Reason           string               `json:"reason,omitempty"`
	RedispatchActive bool                 `json:"redispatch_active,omitempty"`
}

// PauseWorkflowRunRequest 表示暂停 workflow run 的请求。
type PauseWorkflowRunRequest struct {
	OwnerUserID string `json:"-"`
	Reason      string `json:"reason,omitempty"`
}

// CancelWorkflowRunRequest 表示取消 workflow run 的请求。
type CancelWorkflowRunRequest struct {
	OwnerUserID string `json:"-"`
	Reason      string `json:"reason,omitempty"`
}

// RetryWorkflowNodeRunRequest 表示重试 workflow 节点执行尝试的请求。
type RetryWorkflowNodeRunRequest struct {
	OwnerUserID string         `json:"-"`
	Reason      string         `json:"reason,omitempty"`
	Input       map[string]any `json:"input,omitempty"`
}

// WorkflowDefinitionList 表示 workflow 定义列表响应。
type WorkflowDefinitionList struct {
	Items []WorkflowDefinition `json:"items"`
}

// WorkflowRunList 表示 workflow run 列表响应。
type WorkflowRunList struct {
	Items []WorkflowRun `json:"items"`
}

// WorkflowCommandList 表示 workflow slash command 列表响应。
type WorkflowCommandList struct {
	Items []WorkflowCommand `json:"items"`
}

// WorkflowTemplateList 表示 workflow 模板目录响应。
type WorkflowTemplateList struct {
	Items []WorkflowTemplate `json:"items"`
}
