// INPUT: Internal Room chat requests with stable client identities.
// OUTPUT: Canonical request fingerprints and deterministic round/message/slot identities.
// POS: Room durable admission identity policy shared by Workflow delivery and replay.
package realtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/nexus-research-lab/nexus/internal/infra/authctx"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	roomchatstore "github.com/nexus-research-lab/nexus/internal/storage/roomchat"
)

// ErrRoomChatIdempotencyConflict 表示同一 Room admission key 被用于不同请求。
var ErrRoomChatIdempotencyConflict = errors.New("room chat idempotency key conflicts with an existing request")

// ErrRoomChatAdmissionNotFound 表示 canonical Room admission 尚未建立。
var ErrRoomChatAdmissionNotFound = errors.New("room chat admission not found")

const roomChatAdmissionLeaseDuration = 45 * time.Second

func normalizeRoomChatAdmissionRequest(request *ChatRequest) {
	if request == nil || strings.TrimSpace(request.ClientRequestID) == "" {
		return
	}
	request.ClientRequestID = strings.TrimSpace(request.ClientRequestID)
	if strings.TrimSpace(request.RoundID) == "" {
		request.RoundID = deterministicRoomChatID(
			"workflow_round",
			request.ConversationID,
			request.ClientRequestID,
		)
	}
	if strings.TrimSpace(request.UserMessageID) == "" {
		request.UserMessageID = deterministicRoomChatID(
			"workflow_message",
			request.ConversationID,
			request.ClientRequestID,
		)
	}
}

func roomChatRequestFingerprint(request ChatRequest) string {
	payload := struct {
		SessionKey            string
		RoomID                string
		ConversationID        string
		AttachmentAgentID     string
		Content               string
		GoalContext           string
		GoalID                string
		GoalObjectiveRevision int64
		Attachments           []protocol.ChatAttachment
		TargetAgentIDs        []string
		DeliveryPolicy        protocol.ChatDeliveryPolicy
		BroadcastUserMessage  bool
		Internal              bool
		InputOptions          any
		PermissionMode        string
	}{
		SessionKey:            strings.TrimSpace(request.SessionKey),
		RoomID:                strings.TrimSpace(request.RoomID),
		ConversationID:        strings.TrimSpace(request.ConversationID),
		AttachmentAgentID:     strings.TrimSpace(request.AttachmentAgentID),
		Content:               strings.TrimSpace(request.Content),
		GoalContext:           strings.TrimSpace(request.GoalContext),
		GoalID:                strings.TrimSpace(request.GoalID),
		GoalObjectiveRevision: request.GoalObjectiveRevision,
		Attachments:           slices.Clone(request.Attachments),
		TargetAgentIDs:        normalizeExplicitTargetAgentIDs(request.TargetAgentIDs),
		DeliveryPolicy:        protocol.NormalizeChatDeliveryPolicy(string(request.DeliveryPolicy)),
		BroadcastUserMessage:  request.BroadcastUserMessage,
		Internal:              request.Internal,
		InputOptions:          request.InputOptions,
		PermissionMode:        string(request.PermissionMode),
	}
	encoded, _ := json.Marshal(payload)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// CanonicalChatRequestFingerprint returns the Room-owned semantic fingerprint
// used by durable internal admission and its Workflow sender.
func CanonicalChatRequestFingerprint(request ChatRequest) string {
	return roomChatRequestFingerprint(request)
}

func deterministicRoomChatID(prefix string, values ...string) string {
	hash := sha256.New()
	for _, value := range values {
		_, _ = hash.Write([]byte(strings.TrimSpace(value)))
		_, _ = hash.Write([]byte{0})
	}
	return strings.TrimSpace(prefix) + "_" + hex.EncodeToString(hash.Sum(nil))[:24]
}

func roomChatInputAlreadyPersisted(history []protocol.Message, request ChatRequest) (bool, error) {
	clientRequestID := strings.TrimSpace(request.ClientRequestID)
	if clientRequestID == "" {
		return false, nil
	}
	fingerprint := roomChatRequestFingerprint(request)
	for _, item := range history {
		if strings.TrimSpace(anyString(item["client_request_id"])) != clientRequestID {
			continue
		}
		existingFingerprint := strings.TrimSpace(anyString(item["idempotency_fingerprint"]))
		if existingFingerprint != "" && existingFingerprint != fingerprint {
			return false, ErrRoomChatIdempotencyConflict
		}
		return true, nil
	}
	return false, nil
}

func (e *roomChatExecution) useAdmissionReceipt(receipt ChatReceipt) {
	if e == nil {
		return
	}
	e.admissionID = strings.TrimSpace(receipt.AdmissionID)
	if roundID := strings.TrimSpace(receipt.RoundID); roundID != "" {
		e.request.RoundID = roundID
	}
	if userMessageID := strings.TrimSpace(receipt.UserMessageID); userMessageID != "" {
		e.request.UserMessageID = userMessageID
	}
	e.userMessage = newRoomUserMessage(
		e.request,
		e.sessionKey,
		e.roomID,
		e.conversationID,
		e.attachments,
		e.targetAgentIDs,
		e.deliveryPolicy,
	)
	annotateRoomUserMessage(e.contextValue, e.userMessage)
}

func (s *Service) roomChatAdmissionAlreadyRunning(execution *roomChatExecution, receipt ChatReceipt) bool {
	if s == nil || execution == nil || strings.TrimSpace(receipt.AdmissionID) == "" {
		return false
	}
	active := s.rounds.findByAdmission(
		execution.sessionKey,
		receipt.AdmissionID,
		receipt.ClientRequestID,
		receipt.RoundID,
		roomChatRequestFingerprint(execution.request),
	)
	return active != nil
}

// LookupChatAdmissionReceipt reads durable admission and in-process runtime
// attachment truth without re-running mutable Room preparation or quota checks.
func (s *Service) LookupChatAdmissionReceipt(
	ctx context.Context,
	ownerUserID string,
	request ChatRequest,
) (ChatReceipt, error) {
	if s == nil || s.chatAdmissions == nil {
		return ChatReceipt{}, ErrRoomChatAdmissionNotFound
	}
	normalizeRoomChatAdmissionRequest(&request)
	sessionKey, conversationID, err := s.validateChatRequest(request)
	if err != nil {
		return ChatReceipt{}, err
	}
	ownerUserID = strings.TrimSpace(ownerUserID)
	clientRequestID := strings.TrimSpace(request.ClientRequestID)
	if !request.Internal || ownerUserID == "" || clientRequestID == "" {
		return ChatReceipt{}, ErrRoomChatAdmissionNotFound
	}
	admission, err := s.chatAdmissions.GetByKey(ctx, ownerUserID, conversationID, clientRequestID)
	if errors.Is(err, roomchatstore.ErrAdmissionNotFound) {
		return ChatReceipt{}, ErrRoomChatAdmissionNotFound
	}
	if err != nil {
		return ChatReceipt{}, err
	}
	fingerprint := roomChatRequestFingerprint(request)
	if admission.RequestFingerprint != fingerprint {
		return ChatReceipt{}, ErrRoomChatIdempotencyConflict
	}
	receipt := roomChatReceiptFromAdmission(*admission, true)
	receipt.RuntimeAttached = s.rounds.findByAdmission(
		sessionKey,
		receipt.AdmissionID,
		receipt.ClientRequestID,
		receipt.RoundID,
		fingerprint,
	) != nil
	return receipt, nil
}

// ReconcileChatAdmissionReceipt reads canonical admission truth and commits a
// started receipt when the matching in-process round is already attached. It
// never re-runs mutable Room preparation, target resolution, or quota checks.
func (s *Service) ReconcileChatAdmissionReceipt(
	ctx context.Context,
	ownerUserID string,
	request ChatRequest,
) (ChatReceipt, error) {
	receipt, err := s.LookupChatAdmissionReceipt(ctx, ownerUserID, request)
	if err != nil || receipt.Started || !receipt.RuntimeAttached {
		return receipt, err
	}
	started, err := s.startRoomChatAdmission(ctx, receipt)
	if err == nil {
		return started, nil
	}
	current, reloadErr := s.LookupChatAdmissionReceipt(ctx, ownerUserID, request)
	if reloadErr == nil && current.Started {
		return current, nil
	}
	return receipt, errors.Join(err, reloadErr)
}

func (s *Service) claimRoomChatAdmission(execution *roomChatExecution) (ChatReceipt, bool, error) {
	if execution == nil {
		return ChatReceipt{}, false, errors.New("room chat execution is required")
	}
	request := execution.request
	now := time.Now().UTC()
	ownerUserID := strings.TrimSpace(authctx.OwnerUserID(execution.ctx))
	receipt := ChatReceipt{
		OwnerUserID:     ownerUserID,
		ConversationID:  execution.conversationID,
		ClientRequestID: strings.TrimSpace(request.ClientRequestID),
		RoundID:         strings.TrimSpace(request.RoundID),
		UserMessageID:   strings.TrimSpace(request.UserMessageID),
		Accepted:        true,
		AcceptedAt:      now,
	}
	if !request.Internal || receipt.ClientRequestID == "" || s.chatAdmissions == nil {
		return receipt, true, nil
	}

	admitResult, err := s.chatAdmissions.Admit(execution.ctx, roomchatstore.AdmitInput{
		AdmissionID:        deterministicRoomChatID("room_admission", ownerUserID, execution.conversationID, receipt.ClientRequestID),
		OwnerUserID:        ownerUserID,
		ConversationID:     execution.conversationID,
		IdempotencyKey:     receipt.ClientRequestID,
		RequestFingerprint: roomChatRequestFingerprint(request),
		RoundID:            receipt.RoundID,
		UserMessageID:      receipt.UserMessageID,
		Now:                now,
	})
	if err != nil {
		if errors.Is(err, roomchatstore.ErrIdempotencyConflict) {
			return ChatReceipt{}, false, ErrRoomChatIdempotencyConflict
		}
		return ChatReceipt{}, false, err
	}
	receipt = roomChatReceiptFromAdmission(admitResult.Admission, admitResult.Duplicate)
	if admitResult.Admission.State == roomchatstore.StateStarted {
		return receipt, false, nil
	}

	claimResult, err := s.chatAdmissions.ClaimLaunch(execution.ctx, roomchatstore.ClaimLaunchInput{
		AdmissionID:    admitResult.Admission.AdmissionID,
		OwnerUserID:    ownerUserID,
		ConversationID: execution.conversationID,
		LeaseOwner:     s.admissionOwner,
		Now:            now,
		LeaseExpiresAt: now.Add(roomChatAdmissionLeaseDuration),
	})
	if err != nil {
		return receipt, false, err
	}
	receipt = roomChatReceiptFromAdmission(claimResult.Admission, admitResult.Duplicate)
	if !claimResult.Claimed {
		return receipt, false, nil
	}
	return receipt, true, nil
}

func (s *Service) startRoomChatAdmission(ctx context.Context, receipt ChatReceipt) (ChatReceipt, error) {
	now := time.Now().UTC()
	if s.chatAdmissions == nil || strings.TrimSpace(receipt.AdmissionID) == "" {
		receipt.Started = true
		receipt.StartedAt = &now
		return receipt, nil
	}
	admission, err := s.chatAdmissions.MarkStarted(ctx, roomchatstore.LaunchTransitionInput{
		AdmissionID:    receipt.AdmissionID,
		OwnerUserID:    receipt.OwnerUserID,
		ConversationID: receipt.ConversationID,
		LeaseOwner:     receipt.LeaseOwner,
		FencingToken:   receipt.FencingToken,
		Now:            now,
	})
	if err != nil {
		return receipt, err
	}
	started := roomChatReceiptFromAdmission(*admission, receipt.Duplicate)
	started.RuntimeAttached = receipt.RuntimeAttached
	return started, nil
}

// failRoomChatAdmissionBeforeLaunch records only definitive failures that
// happened before the runtime side effect was handed off. Once startRound has
// returned, the admission must remain launching until the same active round
// reconciles it or its fenced lease expires.
func (s *Service) failRoomChatAdmissionBeforeLaunch(ctx context.Context, receipt ChatReceipt, cause error) {
	if s.chatAdmissions == nil || strings.TrimSpace(receipt.AdmissionID) == "" || receipt.FencingToken <= 0 {
		return
	}
	_, err := s.chatAdmissions.MarkFailed(ctx, roomchatstore.LaunchTransitionInput{
		AdmissionID:    receipt.AdmissionID,
		OwnerUserID:    receipt.OwnerUserID,
		ConversationID: receipt.ConversationID,
		LeaseOwner:     receipt.LeaseOwner,
		FencingToken:   receipt.FencingToken,
		Now:            time.Now().UTC(),
		Error:          strings.TrimSpace(cause.Error()),
	})
	if err != nil && !errors.Is(err, roomchatstore.ErrStaleLaunchClaim) {
		s.loggerFor(ctx).Warn("持久化 Room chat admission 启动失败状态失败",
			"admission_id", receipt.AdmissionID,
			"err", err,
		)
	}
}

func roomChatReceiptFromAdmission(admission roomchatstore.Admission, duplicate bool) ChatReceipt {
	return ChatReceipt{
		AdmissionID:     admission.AdmissionID,
		OwnerUserID:     admission.OwnerUserID,
		ConversationID:  admission.ConversationID,
		ClientRequestID: admission.IdempotencyKey,
		RoundID:         admission.RoundID,
		UserMessageID:   admission.UserMessageID,
		LeaseOwner:      admission.LeaseOwner,
		Duplicate:       duplicate,
		Accepted:        true,
		Started:         admission.State == roomchatstore.StateStarted,
		FencingToken:    admission.FencingToken,
		AcceptedAt:      admission.AcceptedAt,
		StartedAt:       admission.StartedAt,
	}
}
