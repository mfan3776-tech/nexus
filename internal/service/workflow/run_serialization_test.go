package workflow

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWorkflowRunSerializationIsPerRunAndRejectsSynchronousSelfReentry(t *testing.T) {
	service := &Service{}
	ctx := context.Background()
	runOneCtx, unlockRunOne, err := service.lockWorkflowRun(ctx, "run-one")
	if err != nil {
		t.Fatal(err)
	}

	if _, unlock, err := service.lockWorkflowRun(runOneCtx, "run-one"); !errors.Is(err, ErrRunConflict) {
		unlock()
		t.Fatalf("same-context self reentry error = %v, want %v", err, ErrRunConflict)
	}

	runTwoAcquired := make(chan struct{})
	runTwoRelease := make(chan struct{})
	go func() {
		_, unlock, lockErr := service.lockWorkflowRun(context.Background(), "run-two")
		if lockErr != nil {
			return
		}
		close(runTwoAcquired)
		<-runTwoRelease
		unlock()
	}()
	select {
	case <-runTwoAcquired:
	case <-time.After(time.Second):
		t.Fatal("different Workflow run was blocked by run-one")
	}
	close(runTwoRelease)

	secondRunOneAcquired := make(chan struct{})
	go func() {
		_, unlock, lockErr := service.lockWorkflowRun(context.Background(), "run-one")
		if lockErr != nil {
			return
		}
		close(secondRunOneAcquired)
		unlock()
	}()
	select {
	case <-secondRunOneAcquired:
		t.Fatal("same Workflow run was not serialized")
	case <-time.After(20 * time.Millisecond):
	}
	unlockRunOne()
	select {
	case <-secondRunOneAcquired:
	case <-time.After(time.Second):
		t.Fatal("same Workflow run did not continue after unlock")
	}
}
