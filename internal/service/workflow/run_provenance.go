// INPUT: Persisted workflow runs and private definition snapshots stored in launch decisions.
// OUTPUT: Safe Workflow source/provenance summaries for UI, MCP, and Goal-loop surfaces.
// POS: Projection boundary that exposes file/trace/subagent context without exposing script source.
package workflow

import (
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

func workflowRunProvenance(run protocol.WorkflowRun) *protocol.WorkflowRunProvenance {
	definition, hasDefinition := workflowDefinitionFromRunDecision(run.Decision)
	provenance := &protocol.WorkflowRunProvenance{
		WorkflowID:   strings.TrimSpace(run.WorkflowID),
		CommandName:  workflowRunCommandName(run),
		ScriptPath:   workflowString(run.Input["script_path"]),
		ClaudeTrace:  nil,
		Capabilities: nil,
		Phases:       nil,
	}
	if hasDefinition {
		provenance.WorkflowID = workflowFirstNonEmpty(definition.WorkflowID, provenance.WorkflowID)
		provenance.Name = strings.TrimSpace(definition.Name)
		provenance.Title = strings.TrimSpace(definition.Title)
		provenance.CommandName = workflowFirstNonEmpty(definition.CommandName, provenance.CommandName)
		provenance.DefinitionSource = workflowString(definition.Metadata["source"])
		provenance.FileSourceType = workflowString(definition.Metadata["file_source_type"])
		provenance.FilePath = workflowString(definition.Metadata["file_path"])
		provenance.TracePath = workflowString(definition.Metadata["trace_path"])
		provenance.SourceScriptPath = workflowString(definition.Metadata["source_script_path"])
		provenance.ScriptPath = workflowFirstNonEmpty(
			provenance.ScriptPath,
			provenance.SourceScriptPath,
			workflowString(definition.Metadata["script_path"]),
		)
		provenance.TemplateID = workflowString(definition.Metadata["template_id"])
		provenance.TemplateTitle = workflowString(definition.Metadata["template_title"])
		provenance.Capabilities = workflowCommandCapabilities(definition.Metadata["capabilities"])
		provenance.Phases = workflowCommandPhaseSummaries(definition.Metadata["phases"])
		provenance.ClaudeTrace = cloneWorkflowClaudeTrace(definition.ClaudeTrace)
		if provenance.ClaudeTrace == nil {
			provenance.ClaudeTrace = workflowClaudeTraceSummary(definition.Metadata)
		}
	}
	if provenance.ClaudeTrace != nil {
		provenance.ScriptPath = workflowFirstNonEmpty(provenance.ScriptPath, provenance.ClaudeTrace.ScriptPath)
		provenance.SubagentCount = workflowRunProvenanceSubagentCount(provenance.ClaudeTrace)
		provenance.TranscriptCount = workflowRunProvenanceTranscriptCount(provenance.ClaudeTrace)
		provenance.ToolUseEventCount = workflowRunProvenanceToolUseEventCount(provenance.ClaudeTrace)
	}
	if !hasDefinition && provenance.ScriptPath == "" && provenance.ClaudeTrace == nil {
		return nil
	}
	if workflowRunProvenanceEmpty(provenance) {
		return nil
	}
	return provenance
}

func workflowRunEventProvenance(provenance *protocol.WorkflowRunProvenance) *protocol.WorkflowRunProvenance {
	if provenance == nil {
		return nil
	}
	next := *provenance
	next.Capabilities = append([]string(nil), provenance.Capabilities...)
	next.Phases = append([]protocol.WorkflowCommandPhase(nil), provenance.Phases...)
	next.ClaudeTrace = workflowRunEventClaudeTrace(provenance.ClaudeTrace)
	if workflowRunProvenanceEmpty(&next) {
		return nil
	}
	return &next
}

func workflowRunEventClaudeTrace(trace *protocol.WorkflowClaudeTrace) *protocol.WorkflowClaudeTrace {
	if trace == nil {
		return nil
	}
	next := *trace
	next.Subagents = workflowRunEventSubagentSummary(trace.Subagents)
	return &next
}

func workflowRunEventSubagentSummary(summary *protocol.WorkflowClaudeSubagentSummary) *protocol.WorkflowClaudeSubagentSummary {
	if summary == nil {
		return nil
	}
	next := *summary
	next.AgentTypes = cloneWorkflowTraceIntMap(summary.AgentTypes)
	next.Agents = nil
	return &next
}

func workflowRunProvenanceSubagentCount(trace *protocol.WorkflowClaudeTrace) int64 {
	if trace == nil {
		return 0
	}
	if trace.Subagents != nil && trace.Subagents.AgentCount > 0 {
		return trace.Subagents.AgentCount
	}
	return trace.AgentCount
}

func workflowRunProvenanceTranscriptCount(trace *protocol.WorkflowClaudeTrace) int64 {
	if trace == nil || trace.Subagents == nil {
		return 0
	}
	return trace.Subagents.TranscriptCount
}

func workflowRunProvenanceToolUseEventCount(trace *protocol.WorkflowClaudeTrace) int64 {
	if trace == nil {
		return 0
	}
	if trace.Subagents != nil && trace.Subagents.ToolUseEventCount > 0 {
		return trace.Subagents.ToolUseEventCount
	}
	return trace.TotalToolCalls
}

func workflowRunProvenanceEmpty(provenance *protocol.WorkflowRunProvenance) bool {
	return provenance == nil ||
		provenance.WorkflowID == "" &&
			provenance.Name == "" &&
			provenance.Title == "" &&
			provenance.CommandName == "" &&
			provenance.DefinitionSource == "" &&
			provenance.FileSourceType == "" &&
			provenance.FilePath == "" &&
			provenance.TracePath == "" &&
			provenance.SourceScriptPath == "" &&
			provenance.ScriptPath == "" &&
			provenance.TemplateID == "" &&
			provenance.TemplateTitle == "" &&
			len(provenance.Capabilities) == 0 &&
			len(provenance.Phases) == 0 &&
			provenance.ClaudeTrace == nil &&
			provenance.SubagentCount == 0 &&
			provenance.TranscriptCount == 0 &&
			provenance.ToolUseEventCount == 0
}

func cloneWorkflowClaudeTrace(trace *protocol.WorkflowClaudeTrace) *protocol.WorkflowClaudeTrace {
	if trace == nil {
		return nil
	}
	next := *trace
	next.Subagents = cloneWorkflowClaudeSubagentSummary(trace.Subagents)
	return &next
}

func cloneWorkflowClaudeSubagentSummary(summary *protocol.WorkflowClaudeSubagentSummary) *protocol.WorkflowClaudeSubagentSummary {
	if summary == nil {
		return nil
	}
	next := *summary
	next.AgentTypes = cloneWorkflowTraceIntMap(summary.AgentTypes)
	next.Agents = append([]protocol.WorkflowClaudeSubagentAgentSummary(nil), summary.Agents...)
	return &next
}

func cloneWorkflowTraceIntMap(values map[string]int64) map[string]int64 {
	if len(values) == 0 {
		return nil
	}
	result := make(map[string]int64, len(values))
	for key, value := range values {
		if key = strings.TrimSpace(key); key != "" {
			result[key] = value
		}
	}
	return result
}
