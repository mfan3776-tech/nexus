// INPUT: Workflow query filters, durable event windows, and asynchronous task mutation requests.
// OUTPUT: Semantic storage models shared by Workflow repository operations.
// POS: Storage-layer contracts; protocol-facing response models remain in internal/protocol.
package workflow

import (
	"time"

	"github.com/nexus-research-lab/nexus/internal/protocol"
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

// NodeRunTaskUpdate 表示从 Room subagent task 事件反写到 workflow 节点尝试的状态变更。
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
	Guard              RunTransitionGuard
}
