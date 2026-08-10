package server

import (
	"testing"
	"time"
)

func TestWorkflowDispatchRecoveryDelayUsesLeaseDeadlineAndPeriodicFallback(t *testing.T) {
	now := time.Date(2026, 7, 27, 12, 0, 0, 0, time.UTC)
	soon := now.Add(12 * time.Second)
	past := now.Add(-time.Second)
	far := now.Add(time.Minute)

	tests := []struct {
		name      string
		nextDueAt *time.Time
		retry     bool
		want      time.Duration
	}{
		{name: "nearest lease deadline", nextDueAt: &soon, want: 12 * time.Second},
		{name: "overdue target backs off", nextDueAt: &past, want: workflowDispatchRecoveryRetry},
		{name: "repository error backs off", nextDueAt: &soon, retry: true, want: workflowDispatchRecoveryRetry},
		{name: "far deadline keeps periodic scan", nextDueAt: &far, want: workflowDispatchRecoveryPoll},
		{name: "no lease keeps periodic scan", want: workflowDispatchRecoveryPoll},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if got := workflowDispatchRecoveryDelay(now, testCase.nextDueAt, testCase.retry); got != testCase.want {
				t.Fatalf("workflowDispatchRecoveryDelay() = %s, want %s", got, testCase.want)
			}
		})
	}
}
