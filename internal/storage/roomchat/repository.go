// INPUT: 已校验租户作用域的 Room chat admission、幂等键和启动租约转换。
// OUTPUT: SQLite/PostgreSQL 一致的幂等 receipt、原子 claim 与 fencing 保护写入。
// POS: 内部 Room chat admission 的 SQL 真相源；外部执行必须在成功 ClaimLaunch 后发生。
package roomchat

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/config"
	"github.com/nexus-research-lab/nexus/internal/storage"
)

const admissionColumns = `admission_id,
    owner_user_id,
    conversation_id,
    idempotency_key,
    request_fingerprint,
    state,
    round_id,
    user_message_id,
    lease_owner,
    lease_expires_at,
    fencing_token,
    delivery_attempt,
    last_error,
    accepted_at,
    started_at,
    created_at,
    updated_at`

// Repository 封装内部 Room chat admission 的 SQL 读写。
type Repository struct {
	db      *sql.DB
	dialect storage.SQLDialect
}

// NewRepository 创建 Room chat admission 仓储。
func NewRepository(cfg config.Config, db *sql.DB) *Repository {
	return &Repository{
		db:      db,
		dialect: storage.NewSQLDialect(cfg.DatabaseDriver),
	}
}

// Admit 原子接受一个幂等请求；相同指纹重放返回原 receipt，不同指纹返回冲突。
func (r *Repository) Admit(ctx context.Context, input AdmitInput) (AdmitResult, error) {
	input = normalizeAdmitInput(input)
	if err := validateAdmitInput(input); err != nil {
		return AdmitResult{}, err
	}

	query := fmt.Sprintf(`INSERT INTO room_chat_admissions (
    admission_id,
    owner_user_id,
    conversation_id,
    idempotency_key,
    request_fingerprint,
    state,
    round_id,
    user_message_id,
    accepted_at,
    created_at,
    updated_at
) VALUES (%s)
ON CONFLICT(owner_user_id, conversation_id, idempotency_key) DO NOTHING`, r.dialect.BindList(11))
	result, err := r.db.ExecContext(
		ctx,
		query,
		input.AdmissionID,
		input.OwnerUserID,
		input.ConversationID,
		input.IdempotencyKey,
		input.RequestFingerprint,
		StateAccepted,
		input.RoundID,
		input.UserMessageID,
		input.Now,
		input.Now,
		input.Now,
	)
	if err != nil {
		return AdmitResult{}, err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return AdmitResult{}, err
	}

	admission, err := r.GetByKey(ctx, input.OwnerUserID, input.ConversationID, input.IdempotencyKey)
	if err != nil {
		return AdmitResult{}, err
	}
	if admission.RequestFingerprint != input.RequestFingerprint {
		return AdmitResult{}, ErrIdempotencyConflict
	}
	return AdmitResult{
		Admission: *admission,
		Duplicate: rows == 0,
	}, nil
}

// GetByID 读取 owner/conversation 作用域内的 admission。
func (r *Repository) GetByID(
	ctx context.Context,
	ownerUserID string,
	conversationID string,
	admissionID string,
) (*Admission, error) {
	query := fmt.Sprintf(
		`SELECT %s
FROM room_chat_admissions
WHERE owner_user_id = %s
  AND conversation_id = %s
  AND admission_id = %s`,
		admissionColumns,
		r.dialect.Bind(1),
		r.dialect.Bind(2),
		r.dialect.Bind(3),
	)
	return scanAdmission(r.db.QueryRowContext(
		ctx,
		query,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(conversationID),
		strings.TrimSpace(admissionID),
	))
}

// GetByKey 读取 owner/conversation 作用域内幂等键对应的 canonical receipt。
func (r *Repository) GetByKey(
	ctx context.Context,
	ownerUserID string,
	conversationID string,
	idempotencyKey string,
) (*Admission, error) {
	query := fmt.Sprintf(
		`SELECT %s
FROM room_chat_admissions
WHERE owner_user_id = %s
  AND conversation_id = %s
  AND idempotency_key = %s`,
		admissionColumns,
		r.dialect.Bind(1),
		r.dialect.Bind(2),
		r.dialect.Bind(3),
	)
	return scanAdmission(r.db.QueryRowContext(
		ctx,
		query,
		strings.TrimSpace(ownerUserID),
		strings.TrimSpace(conversationID),
		strings.TrimSpace(idempotencyKey),
	))
}

// ClaimLaunch 领取一次外部启动权；accepted/failed 或租约已过期的 launching 才能成功。
func (r *Repository) ClaimLaunch(ctx context.Context, input ClaimLaunchInput) (ClaimLaunchResult, error) {
	input = normalizeClaimLaunchInput(input)
	if err := validateClaimLaunchInput(input); err != nil {
		return ClaimLaunchResult{}, err
	}

	query := fmt.Sprintf(`UPDATE room_chat_admissions
SET state = 'launching',
    lease_owner = %s,
    lease_expires_at = %s,
    fencing_token = fencing_token + 1,
    delivery_attempt = delivery_attempt + 1,
    last_error = '',
    updated_at = %s
WHERE admission_id = %s
  AND owner_user_id = %s
  AND conversation_id = %s
  AND (
      state IN ('accepted', 'failed')
      OR (
          state = 'launching'
          AND (lease_expires_at IS NULL OR lease_expires_at <= %s)
      )
  )
RETURNING %s`,
		r.dialect.Bind(1),
		r.dialect.Bind(2),
		r.dialect.Bind(3),
		r.dialect.Bind(4),
		r.dialect.Bind(5),
		r.dialect.Bind(6),
		r.dialect.Bind(7),
		admissionColumns,
	)
	admission, err := scanAdmission(r.db.QueryRowContext(
		ctx,
		query,
		input.LeaseOwner,
		input.LeaseExpiresAt,
		input.Now,
		input.AdmissionID,
		input.OwnerUserID,
		input.ConversationID,
		input.Now,
	))
	if err == nil {
		return ClaimLaunchResult{Admission: *admission, Claimed: true}, nil
	}
	if !errors.Is(err, ErrAdmissionNotFound) {
		return ClaimLaunchResult{}, err
	}

	current, getErr := r.GetByID(ctx, input.OwnerUserID, input.ConversationID, input.AdmissionID)
	if getErr != nil {
		return ClaimLaunchResult{}, getErr
	}
	return ClaimLaunchResult{Admission: *current, Claimed: false}, nil
}

// MarkStarted 只允许当前 lease owner 和 fencing token 确认外部启动成功。
func (r *Repository) MarkStarted(ctx context.Context, input LaunchTransitionInput) (*Admission, error) {
	input = normalizeLaunchTransitionInput(input)
	if err := validateLaunchTransitionInput(input); err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`UPDATE room_chat_admissions
SET state = 'started',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = '',
    started_at = %s,
    updated_at = %s
WHERE admission_id = %s
  AND owner_user_id = %s
  AND conversation_id = %s
  AND state = 'launching'
  AND lease_owner = %s
  AND fencing_token = %s
RETURNING %s`,
		r.dialect.Bind(1),
		r.dialect.Bind(2),
		r.dialect.Bind(3),
		r.dialect.Bind(4),
		r.dialect.Bind(5),
		r.dialect.Bind(6),
		r.dialect.Bind(7),
		admissionColumns,
	)
	return r.scanLaunchTransition(ctx, input, query, input.Now, input.Now)
}

// MarkFailed 只允许当前 lease owner 和 fencing token 释放本次启动并记录错误。
func (r *Repository) MarkFailed(ctx context.Context, input LaunchTransitionInput) (*Admission, error) {
	input = normalizeLaunchTransitionInput(input)
	if err := validateLaunchTransitionInput(input); err != nil {
		return nil, err
	}
	query := fmt.Sprintf(`UPDATE room_chat_admissions
SET state = 'failed',
    lease_owner = NULL,
    lease_expires_at = NULL,
    last_error = %s,
    updated_at = %s
WHERE admission_id = %s
  AND owner_user_id = %s
  AND conversation_id = %s
  AND state = 'launching'
  AND lease_owner = %s
  AND fencing_token = %s
RETURNING %s`,
		r.dialect.Bind(1),
		r.dialect.Bind(2),
		r.dialect.Bind(3),
		r.dialect.Bind(4),
		r.dialect.Bind(5),
		r.dialect.Bind(6),
		r.dialect.Bind(7),
		admissionColumns,
	)
	return r.scanLaunchTransition(ctx, input, query, input.Error, input.Now)
}

func (r *Repository) scanLaunchTransition(
	ctx context.Context,
	input LaunchTransitionInput,
	query string,
	leadingArgs ...any,
) (*Admission, error) {
	args := append(leadingArgs,
		input.AdmissionID,
		input.OwnerUserID,
		input.ConversationID,
		input.LeaseOwner,
		input.FencingToken,
	)
	admission, err := scanAdmission(r.db.QueryRowContext(ctx, query, args...))
	if err == nil {
		return admission, nil
	}
	if !errors.Is(err, ErrAdmissionNotFound) {
		return nil, err
	}
	if _, getErr := r.GetByID(ctx, input.OwnerUserID, input.ConversationID, input.AdmissionID); getErr != nil {
		return nil, getErr
	}
	return nil, ErrStaleLaunchClaim
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanAdmission(row rowScanner) (*Admission, error) {
	var admission Admission
	var state string
	var leaseOwner sql.NullString
	var leaseExpiresAt sql.NullTime
	var startedAt sql.NullTime
	if err := row.Scan(
		&admission.AdmissionID,
		&admission.OwnerUserID,
		&admission.ConversationID,
		&admission.IdempotencyKey,
		&admission.RequestFingerprint,
		&state,
		&admission.RoundID,
		&admission.UserMessageID,
		&leaseOwner,
		&leaseExpiresAt,
		&admission.FencingToken,
		&admission.DeliveryAttempt,
		&admission.LastError,
		&admission.AcceptedAt,
		&startedAt,
		&admission.CreatedAt,
		&admission.UpdatedAt,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrAdmissionNotFound
		}
		return nil, err
	}
	admission.State = State(strings.TrimSpace(state))
	admission.LeaseOwner = strings.TrimSpace(leaseOwner.String)
	admission.LeaseExpiresAt = nullTimePointer(leaseExpiresAt)
	admission.StartedAt = nullTimePointer(startedAt)
	admission.AcceptedAt = admission.AcceptedAt.UTC()
	admission.CreatedAt = admission.CreatedAt.UTC()
	admission.UpdatedAt = admission.UpdatedAt.UTC()
	return &admission, nil
}

func normalizeAdmitInput(input AdmitInput) AdmitInput {
	input.AdmissionID = strings.TrimSpace(input.AdmissionID)
	input.OwnerUserID = strings.TrimSpace(input.OwnerUserID)
	input.ConversationID = strings.TrimSpace(input.ConversationID)
	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	input.RequestFingerprint = strings.TrimSpace(input.RequestFingerprint)
	input.RoundID = strings.TrimSpace(input.RoundID)
	input.UserMessageID = strings.TrimSpace(input.UserMessageID)
	input.Now = normalizeNow(input.Now)
	return input
}

func validateAdmitInput(input AdmitInput) error {
	switch {
	case input.AdmissionID == "":
		return errors.New("admission_id is required")
	case input.OwnerUserID == "":
		return errors.New("owner_user_id is required")
	case input.ConversationID == "":
		return errors.New("conversation_id is required")
	case input.IdempotencyKey == "":
		return errors.New("idempotency_key is required")
	case input.RequestFingerprint == "":
		return errors.New("request_fingerprint is required")
	case input.RoundID == "":
		return errors.New("round_id is required")
	case input.UserMessageID == "":
		return errors.New("user_message_id is required")
	default:
		return nil
	}
}

func normalizeClaimLaunchInput(input ClaimLaunchInput) ClaimLaunchInput {
	input.AdmissionID = strings.TrimSpace(input.AdmissionID)
	input.OwnerUserID = strings.TrimSpace(input.OwnerUserID)
	input.ConversationID = strings.TrimSpace(input.ConversationID)
	input.LeaseOwner = strings.TrimSpace(input.LeaseOwner)
	input.Now = normalizeNow(input.Now)
	input.LeaseExpiresAt = input.LeaseExpiresAt.UTC()
	return input
}

func validateClaimLaunchInput(input ClaimLaunchInput) error {
	switch {
	case input.AdmissionID == "":
		return errors.New("admission_id is required")
	case input.OwnerUserID == "":
		return errors.New("owner_user_id is required")
	case input.ConversationID == "":
		return errors.New("conversation_id is required")
	case input.LeaseOwner == "":
		return errors.New("lease_owner is required")
	case input.LeaseExpiresAt.IsZero():
		return errors.New("lease_expires_at is required")
	case !input.LeaseExpiresAt.After(input.Now):
		return errors.New("lease_expires_at must be after now")
	default:
		return nil
	}
}

func normalizeLaunchTransitionInput(input LaunchTransitionInput) LaunchTransitionInput {
	input.AdmissionID = strings.TrimSpace(input.AdmissionID)
	input.OwnerUserID = strings.TrimSpace(input.OwnerUserID)
	input.ConversationID = strings.TrimSpace(input.ConversationID)
	input.LeaseOwner = strings.TrimSpace(input.LeaseOwner)
	input.Error = strings.TrimSpace(input.Error)
	input.Now = normalizeNow(input.Now)
	return input
}

func validateLaunchTransitionInput(input LaunchTransitionInput) error {
	switch {
	case input.AdmissionID == "":
		return errors.New("admission_id is required")
	case input.OwnerUserID == "":
		return errors.New("owner_user_id is required")
	case input.ConversationID == "":
		return errors.New("conversation_id is required")
	case input.LeaseOwner == "":
		return errors.New("lease_owner is required")
	case input.FencingToken <= 0:
		return errors.New("fencing_token must be positive")
	default:
		return nil
	}
}

func normalizeNow(value time.Time) time.Time {
	if value.IsZero() {
		return time.Now().UTC()
	}
	return value.UTC()
}

func nullTimePointer(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	normalized := value.Time.UTC()
	return &normalized
}
