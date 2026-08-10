// INPUT: Workflow run IDs and mutation contexts that may recursively enter in-process MCP tools.
// OUTPUT: Per-run serialization with explicit same-run reentrancy rejection and no cross-run global lock.
// POS: Workflow aggregate mutation concurrency boundary shared by resume, due dispatch, and replacement recovery.
package workflow

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

type workflowRunLockEntry struct {
	mutex sync.Mutex
	refs  int
}

type workflowRunLockSet struct {
	mutex   sync.Mutex
	entries map[string]*workflowRunLockEntry
}

type workflowRunMutationScopeKey struct{}

func (s *Service) lockWorkflowRun(
	ctx context.Context,
	runID string,
) (context.Context, func(), error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return ctx, func() {}, ErrRunNotFound
	}
	scope, _ := ctx.Value(workflowRunMutationScopeKey{}).(map[string]struct{})
	if _, exists := scope[runID]; exists {
		return ctx, func() {}, fmt.Errorf("%w: Workflow run %s cannot synchronously mutate itself", ErrRunConflict, runID)
	}
	nextScope := make(map[string]struct{}, len(scope)+1)
	for activeRunID := range scope {
		nextScope[activeRunID] = struct{}{}
	}
	nextScope[runID] = struct{}{}
	ctx = context.WithValue(ctx, workflowRunMutationScopeKey{}, nextScope)

	entry := s.runLocks.acquire(runID)
	entry.mutex.Lock()
	return ctx, func() {
		entry.mutex.Unlock()
		s.runLocks.release(runID, entry)
	}, nil
}

func (s *workflowRunLockSet) acquire(runID string) *workflowRunLockEntry {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]*workflowRunLockEntry)
	}
	entry := s.entries[runID]
	if entry == nil {
		entry = &workflowRunLockEntry{}
		s.entries[runID] = entry
	}
	entry.refs++
	return entry
}

func (s *workflowRunLockSet) release(runID string, entry *workflowRunLockEntry) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	entry.refs--
	if entry.refs == 0 && s.entries[runID] == entry {
		delete(s.entries, runID)
	}
}
