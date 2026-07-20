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

// NodeRunTaskUpdate 表示从 Room subagent task 事件反写到 workflow 节点尝试的状态变更。
type NodeRunTaskUpdate struct {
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
}
