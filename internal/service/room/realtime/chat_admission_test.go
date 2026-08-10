package realtime_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	serverapp "github.com/nexus-research-lab/nexus/internal/app/server"
	"github.com/nexus-research-lab/nexus/internal/protocol"
	runtimectx "github.com/nexus-research-lab/nexus/internal/runtime"
	permissionctx "github.com/nexus-research-lab/nexus/internal/runtime/permission"
	authsvc "github.com/nexus-research-lab/nexus/internal/service/auth"
	realtimesvc "github.com/nexus-research-lab/nexus/internal/service/room/realtime"
	roomchatstore "github.com/nexus-research-lab/nexus/internal/storage/roomchat"
	workspacestore "github.com/nexus-research-lab/nexus/internal/storage/workspace"
)

func TestInternalRoomChatAdmissionReplaysAcrossServiceRestart(t *testing.T) {
	cfg := newRoomTestConfig(t)
	migrateRoomSQLite(t, cfg.DatabaseURL)

	agentService, db, err := serverapp.NewAgentService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	roomService := serverapp.NewRoomServiceWithDB(cfg, db, agentService)
	ctx := authsvc.WithPrincipal(context.Background(), &authsvc.Principal{
		UserID:   "owner-room-admission",
		Username: "room-owner",
		Role:     authsvc.RoleOwner,
	})
	memberAgent := createTestAgent(t, agentService, ctx, "Durable admission agent")
	roomContext, err := createSingleAgentGroupRoom(ctx, roomService, memberAgent.AgentID)
	if err != nil {
		t.Fatal(err)
	}

	firstClient := newFakeRoomClient()
	started := make(chan struct{})
	var startedOnce sync.Once
	firstClient.onQuery = func(context.Context, string) error {
		startedOnce.Do(func() { close(started) })
		return nil
	}
	firstFactory := &fakeRoomFactory{clients: []*fakeRoomClient{firstClient}}
	firstRuntime := runtimectx.NewManager()
	firstService := realtimesvc.NewServiceWithFactory(
		cfg,
		roomService,
		agentService,
		firstRuntime,
		permissionctx.NewContext(),
		firstFactory,
	)
	firstService.SetChatAdmissionStore(roomchatstore.NewRepository(cfg, db))

	request := realtimesvc.ChatRequest{
		SessionKey:           protocol.BuildRoomSharedSessionKey(roomContext.Conversation.ID),
		RoomID:               roomContext.Room.ID,
		ConversationID:       roomContext.Conversation.ID,
		Content:              "Execute the durable Workflow node.",
		TargetAgentIDs:       []string{memberAgent.AgentID},
		ClientRequestID:      "workflow-dispatch-node-1",
		BroadcastUserMessage: true,
		Internal:             true,
	}
	firstReceipt, err := firstService.HandleChatWithReceipt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if !firstReceipt.Accepted || !firstReceipt.Started || !firstReceipt.RuntimeAttached || firstReceipt.Duplicate ||
		firstReceipt.AdmissionID == "" || firstReceipt.RoundID == "" || firstReceipt.UserMessageID == "" {
		t.Fatalf("first receipt = %+v", firstReceipt)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first admission did not start its Room runtime")
	}
	lookupReceipt, err := firstService.LookupChatAdmissionReceipt(ctx, "owner-room-admission", request)
	if err != nil {
		t.Fatal(err)
	}
	if !lookupReceipt.Duplicate || !lookupReceipt.Started || !lookupReceipt.RuntimeAttached ||
		lookupReceipt.AdmissionID != firstReceipt.AdmissionID {
		t.Fatalf("same-service admission lookup = %+v, first = %+v", lookupReceipt, firstReceipt)
	}

	replayedReceipt, err := firstService.HandleChatWithReceipt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if !replayedReceipt.Duplicate || !replayedReceipt.Started || !replayedReceipt.RuntimeAttached ||
		replayedReceipt.AdmissionID != firstReceipt.AdmissionID ||
		replayedReceipt.RoundID != firstReceipt.RoundID ||
		replayedReceipt.UserMessageID != firstReceipt.UserMessageID {
		t.Fatalf("same-service replay receipt = %+v, first = %+v", replayedReceipt, firstReceipt)
	}
	if len(firstFactory.Options()) != 1 {
		t.Fatalf("same admission started %d runtimes, want 1", len(firstFactory.Options()))
	}

	restartedFactory := &fakeRoomFactory{clients: []*fakeRoomClient{newFakeRoomClient()}}
	restartedService := realtimesvc.NewServiceWithFactory(
		cfg,
		roomService,
		agentService,
		runtimectx.NewManager(),
		permissionctx.NewContext(),
		restartedFactory,
	)
	restartedService.SetChatAdmissionStore(roomchatstore.NewRepository(cfg, db))
	restartedLookup, err := restartedService.LookupChatAdmissionReceipt(ctx, "owner-room-admission", request)
	if err != nil {
		t.Fatal(err)
	}
	if !restartedLookup.Duplicate || !restartedLookup.Started || restartedLookup.RuntimeAttached ||
		restartedLookup.AdmissionID != firstReceipt.AdmissionID {
		t.Fatalf("restart admission lookup = %+v, first = %+v", restartedLookup, firstReceipt)
	}
	if len(restartedFactory.Options()) != 0 {
		t.Fatalf("read-only admission lookup started %d runtimes", len(restartedFactory.Options()))
	}
	restartedReceipt, err := restartedService.HandleChatWithReceipt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if !restartedReceipt.Duplicate || !restartedReceipt.Started || restartedReceipt.RuntimeAttached ||
		restartedReceipt.AdmissionID != firstReceipt.AdmissionID {
		t.Fatalf("restart replay receipt = %+v, first = %+v", restartedReceipt, firstReceipt)
	}
	if len(restartedFactory.Options()) != 0 {
		t.Fatalf("restart replay started %d duplicate runtimes", len(restartedFactory.Options()))
	}

	conflicting := request
	conflicting.Content = "A different Workflow node request."
	if _, err = restartedService.HandleChatWithReceipt(ctx, conflicting); !errors.Is(err, realtimesvc.ErrRoomChatIdempotencyConflict) {
		t.Fatalf("same key with different intent error = %v", err)
	}

	history, err := workspacestore.NewRoomHistoryStore(cfg.WorkspacePath).ReadMessages(roomContext.Conversation.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	matchingInputs := 0
	for _, message := range history {
		if clientRequestID, _ := message["client_request_id"].(string); clientRequestID == request.ClientRequestID {
			matchingInputs++
		}
	}
	if matchingInputs != 1 {
		t.Fatalf("persisted Workflow inputs = %d, want 1; history=%+v", matchingInputs, history)
	}

	sendFakeAssistantResult(firstClient, "room-admission-result", "done")
	waitForRoomAdmissionRoundFinished(t, firstRuntime, request.SessionKey)
}

type transientRoomAdmissionStore struct {
	*roomchatstore.Repository

	mu              sync.Mutex
	failMarkStarted bool
	markFailedCalls int
}

func (s *transientRoomAdmissionStore) MarkStarted(
	ctx context.Context,
	input roomchatstore.LaunchTransitionInput,
) (*roomchatstore.Admission, error) {
	s.mu.Lock()
	if s.failMarkStarted {
		s.failMarkStarted = false
		s.mu.Unlock()
		return nil, errors.New("injected room admission started persistence failure")
	}
	s.mu.Unlock()
	return s.Repository.MarkStarted(ctx, input)
}

func (s *transientRoomAdmissionStore) MarkFailed(
	ctx context.Context,
	input roomchatstore.LaunchTransitionInput,
) (*roomchatstore.Admission, error) {
	s.mu.Lock()
	s.markFailedCalls++
	s.mu.Unlock()
	return s.Repository.MarkFailed(ctx, input)
}

func TestInternalRoomChatAdmissionReconcilesRunningRoundAfterReceiptFailure(t *testing.T) {
	cfg := newRoomTestConfig(t)
	migrateRoomSQLite(t, cfg.DatabaseURL)

	agentService, db, err := serverapp.NewAgentService(cfg)
	if err != nil {
		t.Fatal(err)
	}
	roomService := serverapp.NewRoomServiceWithDB(cfg, db, agentService)
	ctx := authsvc.WithPrincipal(context.Background(), &authsvc.Principal{
		UserID:   "owner-room-admission-reconcile",
		Username: "room-owner",
		Role:     authsvc.RoleOwner,
	})
	memberAgent := createTestAgent(t, agentService, ctx, "Admission reconciliation agent")
	roomContext, err := createSingleAgentGroupRoom(ctx, roomService, memberAgent.AgentID)
	if err != nil {
		t.Fatal(err)
	}

	client := newFakeRoomClient()
	started := make(chan struct{})
	var startedOnce sync.Once
	client.onQuery = func(context.Context, string) error {
		startedOnce.Do(func() { close(started) })
		return nil
	}
	factory := &fakeRoomFactory{clients: []*fakeRoomClient{client}}
	runtimeManager := runtimectx.NewManager()
	service := realtimesvc.NewServiceWithFactory(
		cfg,
		roomService,
		agentService,
		runtimeManager,
		permissionctx.NewContext(),
		factory,
	)
	store := &transientRoomAdmissionStore{
		Repository:      roomchatstore.NewRepository(cfg, db),
		failMarkStarted: true,
	}
	service.SetChatAdmissionStore(store)

	request := realtimesvc.ChatRequest{
		SessionKey:           protocol.BuildRoomSharedSessionKey(roomContext.Conversation.ID),
		RoomID:               roomContext.Room.ID,
		ConversationID:       roomContext.Conversation.ID,
		Content:              "Start once even if the durable started receipt fails.",
		TargetAgentIDs:       []string{memberAgent.AgentID},
		ClientRequestID:      "workflow-dispatch-reconcile-running",
		BroadcastUserMessage: true,
		Internal:             true,
	}
	firstReceipt, err := service.HandleChatWithReceipt(ctx, request)
	if err == nil {
		t.Fatal("first delivery unexpectedly persisted its started receipt")
	}
	if !firstReceipt.Accepted || firstReceipt.Started || !firstReceipt.RuntimeAttached || firstReceipt.AdmissionID == "" {
		t.Fatalf("first receipt = %+v", firstReceipt)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("first delivery did not start its Room runtime")
	}
	admissionAfterReceiptFailure, err := store.GetByID(
		ctx,
		firstReceipt.OwnerUserID,
		firstReceipt.ConversationID,
		firstReceipt.AdmissionID,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	markFailedCalls := store.markFailedCalls
	store.mu.Unlock()
	if admissionAfterReceiptFailure.State != roomchatstore.StateLaunching ||
		admissionAfterReceiptFailure.LeaseExpiresAt == nil ||
		markFailedCalls != 0 {
		t.Fatalf(
			"post-launch receipt failure must retain launching lease: admission=%+v markFailedCalls=%d",
			admissionAfterReceiptFailure,
			markFailedCalls,
		)
	}

	activeLeaseReceipt, err := service.HandleChatWithReceipt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if !activeLeaseReceipt.Duplicate ||
		!activeLeaseReceipt.Accepted ||
		activeLeaseReceipt.Started ||
		!activeLeaseReceipt.RuntimeAttached ||
		activeLeaseReceipt.FencingToken != firstReceipt.FencingToken {
		t.Fatalf("active-lease replay receipt = %+v, first = %+v", activeLeaseReceipt, firstReceipt)
	}
	if len(factory.Options()) != 1 {
		t.Fatalf("active-lease replay started %d runtimes, want 1", len(factory.Options()))
	}

	if _, err = db.ExecContext(
		ctx,
		`UPDATE room_chat_admissions SET lease_expires_at = ? WHERE admission_id = ?`,
		time.Now().UTC().Add(-time.Minute),
		firstReceipt.AdmissionID,
	); err != nil {
		t.Fatal(err)
	}

	reconciled, err := service.HandleChatWithReceipt(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if !reconciled.Duplicate || !reconciled.Accepted || !reconciled.Started || !reconciled.RuntimeAttached ||
		reconciled.AdmissionID != firstReceipt.AdmissionID ||
		reconciled.RoundID != firstReceipt.RoundID {
		t.Fatalf("reconciled receipt = %+v, first = %+v", reconciled, firstReceipt)
	}
	if len(factory.Options()) != 1 {
		t.Fatalf("receipt recovery started %d runtimes, want 1", len(factory.Options()))
	}

	history, err := workspacestore.NewRoomHistoryStore(cfg.WorkspacePath).ReadMessages(roomContext.Conversation.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	matchingInputs := 0
	for _, message := range history {
		if clientRequestID, _ := message["client_request_id"].(string); clientRequestID == request.ClientRequestID {
			matchingInputs++
		}
	}
	if matchingInputs != 1 {
		t.Fatalf("persisted Workflow inputs = %d, want 1; history=%+v", matchingInputs, history)
	}

	sendFakeAssistantResult(client, "room-admission-reconciled-result", "done")
	waitForRoomAdmissionRoundFinished(t, runtimeManager, request.SessionKey)
}

func waitForRoomAdmissionRoundFinished(t *testing.T, manager *runtimectx.Manager, sessionKey string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(manager.GetRunningRoundIDs(sessionKey)) == 0 {
			// finishRound unregisters the runtime before the synchronous queue,
			// subagent-drain, and post-round handoff tail has returned.
			time.Sleep(100 * time.Millisecond)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Room admission round did not finish: %+v", manager.GetRunningRoundIDs(sessionKey))
}
