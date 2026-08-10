// INPUT: Room 内部 chat 的稳定幂等键、请求指纹、receipt 身份以及启动租约。
// OUTPUT: 可回放的 admission receipt、单调 fencing token 和明确的状态转换结果。
// POS: Room chat 接受与启动的持久化模型；不承载 realtime 执行或 Workflow 编排。
package roomchat

import (
	"errors"
	"time"
)

// State 是内部 Room chat admission 的持久状态。
type State string

const (
	StateAccepted  State = "accepted"
	StateLaunching State = "launching"
	StateStarted   State = "started"
	StateFailed    State = "failed"
)

var (
	// ErrIdempotencyConflict 表示同一作用域的幂等键被用于不同请求。
	ErrIdempotencyConflict = errors.New("room chat admission idempotency conflict")
	// ErrAdmissionNotFound 表示 owner/conversation 作用域内不存在目标 admission。
	ErrAdmissionNotFound = errors.New("room chat admission not found")
	// ErrStaleLaunchClaim 表示启动租约 owner、fencing token 或状态已经过期。
	ErrStaleLaunchClaim = errors.New("stale room chat launch claim")
)

// Admission 是一次内部 Room chat 请求的持久接受凭据。
type Admission struct {
	AdmissionID        string
	OwnerUserID        string
	ConversationID     string
	IdempotencyKey     string
	RequestFingerprint string
	State              State
	RoundID            string
	UserMessageID      string
	LeaseOwner         string
	LeaseExpiresAt     *time.Time
	FencingToken       int64
	DeliveryAttempt    int
	LastError          string
	AcceptedAt         time.Time
	StartedAt          *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

// AdmitInput 描述一次内部 Room chat 的持久接受请求。
type AdmitInput struct {
	AdmissionID        string
	OwnerUserID        string
	ConversationID     string
	IdempotencyKey     string
	RequestFingerprint string
	RoundID            string
	UserMessageID      string
	Now                time.Time
}

// AdmitResult 返回 canonical receipt；Duplicate 表示该幂等键此前已被接受。
type AdmitResult struct {
	Admission Admission
	Duplicate bool
}

// ClaimLaunchInput 描述启动外部执行前的租约领取。
type ClaimLaunchInput struct {
	AdmissionID    string
	OwnerUserID    string
	ConversationID string
	LeaseOwner     string
	Now            time.Time
	LeaseExpiresAt time.Time
}

// ClaimLaunchResult 返回领取后的状态；active lease 会得到 Claimed=false。
type ClaimLaunchResult struct {
	Admission Admission
	Claimed   bool
}

// LaunchTransitionInput 描述带 fencing 的启动完成或失败写入。
type LaunchTransitionInput struct {
	AdmissionID    string
	OwnerUserID    string
	ConversationID string
	LeaseOwner     string
	FencingToken   int64
	Now            time.Time
	Error          string
}
