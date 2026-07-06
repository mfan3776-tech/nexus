package workflow

import (
	"context"
	"encoding/json"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const workflowRunDefinitionSnapshotKey = "workflow_definition"

func workflowRunDecisionWithDefinitionSnapshot(decision map[string]any, definition protocol.WorkflowDefinition) map[string]any {
	next := cloneMap(decision)
	if next == nil {
		next = map[string]any{}
	}
	if snapshot := workflowDefinitionSnapshot(definition); len(snapshot) > 0 {
		next[workflowRunDefinitionSnapshotKey] = snapshot
	}
	return next
}

func (s *Service) definitionForRun(ctx context.Context, run protocol.WorkflowRun) (*protocol.WorkflowDefinition, error) {
	if definition, ok := workflowDefinitionFromRunDecision(run.Decision); ok {
		return &definition, nil
	}
	return s.GetDefinition(ctx, run.OwnerUserID, run.WorkflowID)
}

func workflowDefinitionSnapshot(definition protocol.WorkflowDefinition) map[string]any {
	body, err := json.Marshal(definition)
	if err != nil {
		return nil
	}
	var snapshot map[string]any
	if err := json.Unmarshal(body, &snapshot); err != nil {
		return nil
	}
	return snapshot
}

func workflowDefinitionFromRunDecision(decision map[string]any) (protocol.WorkflowDefinition, bool) {
	snapshot, ok := workflowMap(decision[workflowRunDefinitionSnapshotKey])
	if !ok {
		return protocol.WorkflowDefinition{}, false
	}
	body, err := json.Marshal(snapshot)
	if err != nil {
		return protocol.WorkflowDefinition{}, false
	}
	var definition protocol.WorkflowDefinition
	if err := json.Unmarshal(body, &definition); err != nil {
		return protocol.WorkflowDefinition{}, false
	}
	if definition.WorkflowID == "" || definition.Script == "" {
		return protocol.WorkflowDefinition{}, false
	}
	return definition, true
}
