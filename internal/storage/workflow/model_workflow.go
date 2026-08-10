// INPUT: Workflow query filters, durable event windows, and asynchronous task mutation requests.
// OUTPUT: Semantic storage models shared by Workflow repository operations.
// POS: Storage-layer contracts; protocol-facing response models remain in internal/protocol.
package workflow

import (
	"errors"
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

var (
	// ErrNodeDispatchNotFound 表示 owner-scoped dispatch 不存在。
	ErrNodeDispatchNotFound = errors.New("workflow node dispatch not found")
	// ErrNodeDispatchIdentityConflict 表示同一 epoch 或 idempotency key 指向不同请求。
	ErrNodeDispatchIdentityConflict = errors.New("workflow node dispatch identity conflict")
	// ErrNodeDispatchFenceConflict 表示写入方持有的 fencing token 已失效。
	ErrNodeDispatchFenceConflict = errors.New("workflow node dispatch fencing token conflict")
	// ErrNodeDispatchStateConflict 表示 dispatch 当前状态不允许目标 transition。
	ErrNodeDispatchStateConflict = errors.New("workflow node dispatch state conflict")
	// ErrNodeDispatchRequestInvalid 表示 durable request envelope 无法可靠编码或读取。
	ErrNodeDispatchRequestInvalid = errors.New("workflow node dispatch request is invalid")
)

// RunFilter 表示 workflow run 查询条件。
type RunFilter struct {
	OwnerUserID    string
	WorkflowID     string
	RoomID         string
	ConversationID string
	GoalID         string
	GoalIDEmpty    bool
	Limit          int
}

// RunEventWindow 是 owner-scoped 读取时捕获的固定 run watermark 与事件窗口。
type RunEventWindow struct {
	RunID                  string
	RunRevision            int64
	LastEventSequence      int64
	FirstAvailableSequence int64
	AfterSequenceExists    bool
	Events                 []protocol.WorkflowEvent
}

// NodeRunTaskUpdate 表示从 Room subagent task 事件原子反写节点尝试与可选 accepted dispatch settlement。
type NodeRunTaskUpdate struct {
	OwnerUserID        string
	RunID              string
	PreferredNodeRunID string
	PreferredNodeKey   string
	TaskID             string
	SessionKey         string
	Status             protocol.WorkflowNodeRunStatus
	Output             map[string]any
	Error              string
	StartedAt          *time.Time
	FinishedAt         *time.Time
	Event              protocol.WorkflowEvent
	DispatchSettlement *NodeDispatchOutcome
	Guard              RunTransitionGuard
}

// NodeDispatchPlan 是一次 owner-scoped durable dispatch claim 请求。
type NodeDispatchPlan struct {
	OwnerUserID        string
	RunID              string
	NodeRunID          string
	DispatchID         string
	Kind               protocol.WorkflowDispatchKind
	Epoch              int
	IdempotencyKey     string
	RequestFingerprint string
	Request            map[string]any
	LeaseOwner         string
	LeaseDuration      time.Duration
	RoundID            string
	UserMessageID      string
	RedispatchSource   string
	ReclaimAmbiguous   bool
	Event              protocol.WorkflowEvent
	Guard              RunTransitionGuard
}

// NodeDispatchClaimResult 区分本次取得发送权、已被外部接受和当前 lease 被占用。
type NodeDispatchClaimResult struct {
	Dispatch        protocol.WorkflowDispatch
	Acquired        bool
	AlreadyAccepted bool
	RunRevision     int64
	Event           *protocol.WorkflowEvent
}

// NodeDispatchRecoveryTarget 是进程级扫描发现的精确 canonical outbox 消费目标。
type NodeDispatchRecoveryTarget struct {
	OwnerUserID string
	RunID       string
	NodeRunID   string
	DispatchID  string
}

// NodeDispatchAcceptance 提交外部执行面已经接受同一 fenced dispatch 的回执。
type NodeDispatchAcceptance struct {
	OwnerUserID       string
	RunID             string
	NodeRunID         string
	DispatchID        string
	LeaseOwner        string
	FencingToken      int64
	ExternalID        string
	Receipt           map[string]any
	AcceptedAt        time.Time
	RecoveryNotBefore time.Time
	Event             protocol.WorkflowEvent
}

// NodeDispatchOutcome 提交 claimed dispatch 的失败、歧义或 settled 结果。
type NodeDispatchOutcome struct {
	OwnerUserID  string
	RunID        string
	NodeRunID    string
	DispatchID   string
	LeaseOwner   string
	FencingToken int64
	ExternalID   string
	Receipt      map[string]any
	Error        string
	OccurredAt   time.Time
	Event        protocol.WorkflowEvent
}

// NodeDispatchUpdateResult 描述一次 fenced 状态提交是否真正改变了 canonical truth。
type NodeDispatchUpdateResult struct {
	Dispatch    protocol.WorkflowDispatch
	Applied     bool
	RunRevision int64
	Event       *protocol.WorkflowEvent
}
