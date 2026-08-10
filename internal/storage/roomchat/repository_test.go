package roomchat

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexus-research-lab/nexus/internal/config"

	_ "modernc.org/sqlite"
)

func TestRepositoryAdmitReplayAndConflict(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 10, 0, 0, 0, time.UTC)
	first, err := repository.Admit(ctx, AdmitInput{
		AdmissionID:        "admission-1",
		OwnerUserID:        "owner-1",
		ConversationID:     "conversation-1",
		IdempotencyKey:     "workflow:node-run-1",
		RequestFingerprint: "sha256:first",
		RoundID:            "round-1",
		UserMessageID:      "message-1",
		Now:                now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.Duplicate || first.Admission.State != StateAccepted {
		t.Fatalf("first admit = %+v", first)
	}

	replay, err := repository.Admit(ctx, AdmitInput{
		AdmissionID:        "admission-replay",
		OwnerUserID:        "owner-1",
		ConversationID:     "conversation-1",
		IdempotencyKey:     "workflow:node-run-1",
		RequestFingerprint: "sha256:first",
		RoundID:            "round-replay",
		UserMessageID:      "message-replay",
		Now:                now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !replay.Duplicate {
		t.Fatalf("replay duplicate = false, want true: %+v", replay)
	}
	if replay.Admission.AdmissionID != "admission-1" ||
		replay.Admission.RoundID != "round-1" ||
		replay.Admission.UserMessageID != "message-1" ||
		!replay.Admission.AcceptedAt.Equal(now) {
		t.Fatalf("replay did not preserve canonical receipt: %+v", replay.Admission)
	}

	_, err = repository.Admit(ctx, AdmitInput{
		AdmissionID:        "admission-conflict",
		OwnerUserID:        "owner-1",
		ConversationID:     "conversation-1",
		IdempotencyKey:     "workflow:node-run-1",
		RequestFingerprint: "sha256:different",
		RoundID:            "round-conflict",
		UserMessageID:      "message-conflict",
		Now:                now.Add(2 * time.Minute),
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("conflict error = %v, want %v", err, ErrIdempotencyConflict)
	}
}

func TestRepositoryClaimLaunchConcurrent(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 11, 0, 0, 0, time.UTC)
	admission := admitTestRequest(t, repository, now)

	const workers = 8
	start := make(chan struct{})
	results := make(chan ClaimLaunchResult, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for index := 0; index < workers; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			result, err := repository.ClaimLaunch(ctx, ClaimLaunchInput{
				AdmissionID:    admission.AdmissionID,
				OwnerUserID:    admission.OwnerUserID,
				ConversationID: admission.ConversationID,
				LeaseOwner:     "worker-" + string(rune('a'+index)),
				Now:            now,
				LeaseExpiresAt: now.Add(time.Minute),
			})
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}(index)
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent claim: %v", err)
	}

	claimed := 0
	var winner Admission
	for result := range results {
		if result.Claimed {
			claimed++
			winner = result.Admission
		}
	}
	if claimed != 1 {
		t.Fatalf("claimed count = %d, want 1", claimed)
	}
	if winner.State != StateLaunching || winner.FencingToken != 1 || winner.DeliveryAttempt != 1 {
		t.Fatalf("winner = %+v", winner)
	}
}

func TestRepositoryExpiredLeaseTakeoverAndStaleFence(t *testing.T) {
	repository := newTestRepository(t)
	ctx := context.Background()
	now := time.Date(2026, 7, 27, 12, 0, 0, 0, time.UTC)
	admission := admitTestRequest(t, repository, now)

	first, err := repository.ClaimLaunch(ctx, ClaimLaunchInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-a",
		Now:            now,
		LeaseExpiresAt: now.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	active, err := repository.ClaimLaunch(ctx, ClaimLaunchInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-b",
		Now:            now.Add(30 * time.Second),
		LeaseExpiresAt: now.Add(90 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if active.Claimed {
		t.Fatalf("active lease was reclaimed: %+v", active)
	}

	takeoverNow := now.Add(61 * time.Second)
	takeover, err := repository.ClaimLaunch(ctx, ClaimLaunchInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-b",
		Now:            takeoverNow,
		LeaseExpiresAt: takeoverNow.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !takeover.Claimed || takeover.Admission.FencingToken != first.Admission.FencingToken+1 ||
		takeover.Admission.DeliveryAttempt != 2 {
		t.Fatalf("takeover = %+v", takeover)
	}

	_, err = repository.MarkStarted(ctx, LaunchTransitionInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-a",
		FencingToken:   first.Admission.FencingToken,
		Now:            takeoverNow.Add(time.Second),
	})
	if !errors.Is(err, ErrStaleLaunchClaim) {
		t.Fatalf("stale start error = %v, want %v", err, ErrStaleLaunchClaim)
	}

	failed, err := repository.MarkFailed(ctx, LaunchTransitionInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-b",
		FencingToken:   takeover.Admission.FencingToken,
		Now:            takeoverNow.Add(2 * time.Second),
		Error:          "runtime unavailable",
	})
	if err != nil {
		t.Fatal(err)
	}
	if failed.State != StateFailed || failed.LastError != "runtime unavailable" ||
		failed.LeaseOwner != "" || failed.LeaseExpiresAt != nil {
		t.Fatalf("failed admission = %+v", failed)
	}

	retryNow := takeoverNow.Add(3 * time.Second)
	retry, err := repository.ClaimLaunch(ctx, ClaimLaunchInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-c",
		Now:            retryNow,
		LeaseExpiresAt: retryNow.Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Claimed || retry.Admission.FencingToken != 3 || retry.Admission.DeliveryAttempt != 3 ||
		retry.Admission.LastError != "" {
		t.Fatalf("retry claim = %+v", retry)
	}

	_, err = repository.MarkFailed(ctx, LaunchTransitionInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-b",
		FencingToken:   takeover.Admission.FencingToken,
		Now:            retryNow.Add(time.Second),
		Error:          "late failure",
	})
	if !errors.Is(err, ErrStaleLaunchClaim) {
		t.Fatalf("stale failure error = %v, want %v", err, ErrStaleLaunchClaim)
	}

	startedAt := retryNow.Add(2 * time.Second)
	started, err := repository.MarkStarted(ctx, LaunchTransitionInput{
		AdmissionID:    admission.AdmissionID,
		OwnerUserID:    admission.OwnerUserID,
		ConversationID: admission.ConversationID,
		LeaseOwner:     "worker-c",
		FencingToken:   retry.Admission.FencingToken,
		Now:            startedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if started.State != StateStarted || started.StartedAt == nil || !started.StartedAt.Equal(startedAt) ||
		started.LeaseOwner != "" || started.LeaseExpiresAt != nil {
		t.Fatalf("started admission = %+v", started)
	}
}

func admitTestRequest(t *testing.T, repository *Repository, now time.Time) Admission {
	t.Helper()
	result, err := repository.Admit(context.Background(), AdmitInput{
		AdmissionID:        "admission-1",
		OwnerUserID:        "owner-1",
		ConversationID:     "conversation-1",
		IdempotencyKey:     "workflow:node-run-1",
		RequestFingerprint: "sha256:first",
		RoundID:            "round-1",
		UserMessageID:      "message-1",
		Now:                now,
	})
	if err != nil {
		t.Fatal(err)
	}
	return result.Admission
}

func newTestRepository(t *testing.T) *Repository {
	t.Helper()
	db, err := sql.Open("sqlite", "file:room-chat-admission-test-"+strings.ReplaceAll(t.Name(), "/", "-")+"?mode=memory&cache=shared")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })
	applyMigrationFile(t, db, "../../../db/migrations/sqlite/00056_room_chat_admissions.sql")
	return NewRepository(config.Config{DatabaseDriver: "sqlite"}, db)
}

func applyMigrationFile(t *testing.T, db *sql.DB, path string) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	upSQL := strings.Split(string(body), "-- +goose Down")[0]
	upSQL = strings.ReplaceAll(upSQL, "-- +goose Up", "")
	for _, statement := range strings.Split(upSQL, ";") {
		statement = strings.TrimSpace(statement)
		if statement == "" {
			continue
		}
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("exec migration %s statement %q: %v", path, statement, err)
		}
	}
}
