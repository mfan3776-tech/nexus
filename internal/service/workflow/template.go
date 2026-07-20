package workflow

import (
	"fmt"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const defaultWorkflowTemplateID = "room-dag"

type workflowTemplateSpec struct {
	TemplateID   string
	Title        string
	Description  string
	WhenToUse    string
	CommandName  string
	Capabilities []string
	Phases       []protocol.WorkflowCommandPhase
	Script       func(name string, description string) string
}

var workflowTemplateSpecs = []workflowTemplateSpec{
	{
		TemplateID:  defaultWorkflowTemplateID,
		Title:       "Room DAG orchestration",
		Description: "Clarify a Room goal, fan out independent agent nodes, then synthesize evidence back into the Room.",
		WhenToUse:   "Use for reusable long-running Room work that benefits from explicit phases, subagent fan-out, retryable nodes, and Goal-level synthesis.",
		CommandName: "room-flow",
		Capabilities: []string{
			"agent",
			"pipeline",
			"parallel",
			"room",
			"state",
			"retry",
		},
		Phases: []protocol.WorkflowCommandPhase{
			{Title: "Discovery", Detail: "Clarify the objective, constraints, DAG nodes, and evidence requirements."},
			{Title: "Parallel work", Detail: "Fan out independent work to Room members or subagents."},
			{Title: "Synthesis", Detail: "Merge node outputs back into the Room Goal and decide the next action."},
		},
		Script: roomDAGWorkflowScript,
	},
	{
		TemplateID:  "tool-preflight",
		Title:       "Tool-assisted preflight",
		Description: "Inspect available workflow tools, dispatch focused agent work, and keep a durable state checkpoint.",
		WhenToUse:   "Use when a workflow should make a safe MCP tool call before deciding which subagent work to launch.",
		CommandName: "tool-flow",
		Capabilities: []string{
			"tool",
			"agent",
			"state",
			"retry",
		},
		Phases: []protocol.WorkflowCommandPhase{
			{Title: "Tool preflight", Detail: "Call an in-process Nexus MCP tool and persist its structured output."},
			{Title: "Execution", Detail: "Dispatch a focused agent with the tool output and objective."},
			{Title: "Result", Detail: "Return a durable summary for Room/Goal recovery."},
		},
		Script: toolPreflightWorkflowScript,
	},
	{
		TemplateID:  "human-gated",
		Title:       "Human-gated release",
		Description: "Draft work with an agent, pause for a human checkpoint, then synthesize the approved result.",
		WhenToUse:   "Use when a long-running Room workflow must stop for explicit human approval before publishing or committing the final result.",
		CommandName: "review-flow",
		Capabilities: []string{
			"agent",
			"human",
			"room",
			"state",
			"resume",
		},
		Phases: []protocol.WorkflowCommandPhase{
			{Title: "Draft", Detail: "Ask an agent to produce the candidate result and evidence."},
			{Title: "Human checkpoint", Detail: "Pause until a user approves, rejects, or supplies changes."},
			{Title: "Release synthesis", Detail: "Resume and publish the approved summary into the Room."},
		},
		Script: humanGatedWorkflowScript,
	},
}

// ListTemplates 返回可保存 workflow 的内建模板目录。
func (s *Service) ListTemplates() protocol.WorkflowTemplateList {
	items := make([]protocol.WorkflowTemplate, 0, len(workflowTemplateSpecs))
	for _, spec := range workflowTemplateSpecs {
		items = append(items, workflowTemplateOutput(spec))
	}
	return protocol.WorkflowTemplateList{Items: items}
}

// DefaultScript 生成可保存的 JavaScript workflow 模板。
func DefaultScript(name string, description string) string {
	return DefaultScriptForTemplate(defaultWorkflowTemplateID, name, description)
}

func DefaultScriptForTemplate(templateID string, name string, description string) string {
	spec := workflowTemplateByID(templateID)
	if spec.Script == nil {
		spec = workflowTemplateByID(defaultWorkflowTemplateID)
	}
	return spec.Script(name, description)
}

func workflowTemplateByID(templateID string) workflowTemplateSpec {
	templateID = normalizeWorkflowTemplateID(templateID)
	if templateID == "" {
		templateID = defaultWorkflowTemplateID
	}
	for _, spec := range workflowTemplateSpecs {
		if spec.TemplateID == templateID {
			return spec
		}
	}
	return workflowTemplateSpec{}
}

func normalizeWorkflowTemplateID(value string) string {
	return normalizeSlug(strings.TrimSpace(value))
}

func workflowTemplateOutput(spec workflowTemplateSpec) protocol.WorkflowTemplate {
	return protocol.WorkflowTemplate{
		TemplateID:   spec.TemplateID,
		Title:        spec.Title,
		Description:  spec.Description,
		WhenToUse:    spec.WhenToUse,
		CommandName:  spec.CommandName,
		Capabilities: append([]string(nil), spec.Capabilities...),
		Phases:       append([]protocol.WorkflowCommandPhase(nil), spec.Phases...),
	}
}

func workflowTemplateMetadata(base map[string]any, spec workflowTemplateSpec) map[string]any {
	metadata := cloneMap(base)
	if metadata == nil {
		metadata = map[string]any{}
	}
	if spec.TemplateID == "" {
		return metadata
	}
	metadata["template_id"] = spec.TemplateID
	metadata["template_title"] = spec.Title
	metadata["template_description"] = spec.Description
	metadata["when_to_use"] = workflowFirstNonEmpty(workflowString(metadata["when_to_use"]), spec.WhenToUse)
	if len(spec.Capabilities) > 0 {
		capabilities := make([]any, 0, len(spec.Capabilities))
		for _, capability := range spec.Capabilities {
			capability = strings.TrimSpace(capability)
			if capability != "" {
				capabilities = append(capabilities, capability)
			}
		}
		if len(capabilities) > 0 {
			metadata["capabilities"] = capabilities
		}
	}
	if len(spec.Phases) > 0 {
		phases := make([]any, 0, len(spec.Phases))
		for _, phase := range spec.Phases {
			if strings.TrimSpace(phase.Title) == "" {
				continue
			}
			item := map[string]any{"title": phase.Title}
			if strings.TrimSpace(phase.Detail) != "" {
				item["detail"] = phase.Detail
			}
			phases = append(phases, item)
		}
		if len(phases) > 0 {
			metadata["phases"] = phases
		}
	}
	return metadata
}

func roomDAGWorkflowScript(name string, description string) string {
	name = strings.TrimSpace(name)
	description = strings.TrimSpace(description)
	if description == "" {
		description = "Coordinate a reusable multi-agent workflow."
	}
	return fmt.Sprintf(`export const meta = {
  name: %q,
  description: %q,
  whenToUse: "Use when a Room needs a reusable long-running workflow that can fan out subagents, resume after node results, and synthesize evidence back into the Room Goal.",
  phases: [
    { title: "Discovery", detail: "Clarify the objective, constraints, DAG nodes, and evidence requirements." },
    { title: "Parallel work", detail: "Fan out independent tasks to Room members or subagents." },
    { title: "Synthesis", detail: "Merge node outputs back into the Room Goal and decide the next action." },
  ],
  resumable: true,
  maxRetries: 2,
  concurrency: 4,
};

const objective = (typeof args === "string" && args.trim()) || input.prompt || input.objective || meta.description;
const workflowContext = globalThis.workflow ?? {};
const runContext = globalThis.run ?? {};
const nodeRuns = globalThis.nodeRuns ?? globalThis.node_runs ?? [];
const nodeRunByKey = Object.fromEntries(nodeRuns.map(node => [node.node_key ?? node.label, node]));
state({
  template_id: "room-dag",
  objective,
  cursor: { phase: "Discovery", step: 1, checkpoint: "discovery" },
});

function workflowMetadata(label, task = {}) {
  const nodeRun = nodeRunByKey[label] ?? {};
  return {
    workflow_id: workflowContext.workflow_id ?? workflowContext.id,
    run_id: runContext.run_id ?? runContext.id,
    goal_id: runContext.goal_id,
    goal_task_id: runContext.goal_task_id,
    node_key: label,
    node_run_id: nodeRun.node_run_id ?? nodeRun.id,
  };
}

function workflowTargetOptions(task = {}) {
  return {
    targetAgentId: task.targetAgentId ?? task.target_agent_id,
    targetAgentIds: task.targetAgentIds ?? task.target_agent_ids,
    targetAgentName: task.targetAgentName ?? task.target_agent_name,
    agentType: task.agentType ?? task.agent_type,
    taskType: task.taskType ?? task.task_type,
    name: task.name ?? task.label,
    description: task.description,
    model: task.model,
    teamName: task.teamName ?? task.team_name,
    outputFile: task.outputFile ?? task.output_file,
  };
}

phase("Discovery");
const discovery = await agent(
  "Clarify the workflow objective, constraints, DAG nodes, and required evidence.\n\n" +
    "Objective:\n" + objective,
  {
    key: "discovery",
    label: "discovery",
    phase: "Discovery",
    checkpoint: "discovery",
    metadata: workflowMetadata("discovery"),
    retry: { maxAttempts: meta.maxRetries },
  },
);
state("discovery_summary", discovery?.summary ?? discovery?.content ?? discovery);

const tasks = discovery.tasks ?? [
  {
    label: "parallel-work",
    prompt: "Execute the workflow objective and preserve evidence: " + objective,
  },
];

phase("Parallel work");
state({
  cursor: { phase: "Parallel work", step: 2, checkpoint: "parallel-work" },
  planned_task_count: tasks.length,
});
const work = await pipeline(tasks, task =>
  agent(task.prompt ?? String(task), {
    ...workflowTargetOptions(task),
    key: "node:" + (task.label ?? "workflow-node"),
    label: task.label ?? "workflow-node",
    phase: "Parallel work",
    checkpoint: "node:" + (task.label ?? "workflow-node"),
    metadata: workflowMetadata(task.label ?? "workflow-node", task),
    retry: { maxAttempts: meta.maxRetries },
  }),
  {
    concurrency: meta.concurrency,
    failFast: false,
  }
);

const failed = work.filter?.(item => item?.status === "failed") ?? [];
state("work_summary", { total: work.length ?? 0, failed: failed.length });
if (failed.length > 0) {
  state("cursor", { phase: "Parallel work", step: 2, checkpoint: "parallel-work", status: "needs_retry" });
  return {
    status: "needs_retry",
    summary: "Some workflow nodes failed. Retry only the failed node attempts.",
    failed,
    discovery,
    work,
  };
}

phase("Synthesis");
state("cursor", { phase: "Synthesis", step: 3, checkpoint: "synthesis" });
const synthesis = await room("Synthesize node outputs into the Room goal with evidence and open questions.", {
  key: "synthesis",
  label: "synthesis",
  phase: "Synthesis",
  checkpoint: "synthesis",
  metadata: workflowMetadata("synthesis"),
  retry: { maxAttempts: meta.maxRetries },
});
state({
  synthesis_summary: synthesis?.summary ?? synthesis?.content ?? synthesis,
  cursor: { phase: "Synthesis", step: 3, checkpoint: "synthesis", status: "completed" },
});

return {
  status: "succeeded",
  summary: "Workflow finished. Review node outputs before merging back into the Room goal.",
  discovery,
  work,
  synthesis,
};
`, name, description)
}

func toolPreflightWorkflowScript(name string, description string) string {
	name = strings.TrimSpace(name)
	description = strings.TrimSpace(description)
	if description == "" {
		description = "Inspect available workflow tools, then dispatch focused work with a durable preflight result."
	}
	return fmt.Sprintf(`export const meta = {
  name: %q,
  description: %q,
  whenToUse: "Use when a Room workflow should call a safe Nexus MCP tool before launching subagent work.",
  phases: [
    { title: "Tool preflight", detail: "Call nexus_workflow.list_workflows and persist structured output." },
    { title: "Execution", detail: "Dispatch a focused agent with the preflight result and objective." },
    { title: "Result", detail: "Return a durable summary for Room and Goal recovery." },
  ],
  resumable: true,
  maxRetries: 2,
};

const objective = (typeof args === "string" && args.trim()) || input.prompt || input.objective || meta.description;
const previousPreflight = state("workflow_tool_preflight");
state({
  template_id: "tool-preflight",
  objective,
  cursor: { phase: "Tool preflight", step: 1, checkpoint: "workflow-catalog" },
});

phase("Tool preflight");
const catalog = previousPreflight ?? await tool("nexus_workflow.list_workflows", {}, {
  key: "workflow-catalog",
  label: "workflow-catalog",
  phase: "Tool preflight",
  checkpoint: "workflow-catalog",
  retry: { maxAttempts: meta.maxRetries },
  metadata: { node_key: "workflow-catalog" },
});
state("workflow_tool_preflight", catalog);

phase("Execution");
state("cursor", { phase: "Execution", step: 2, checkpoint: "tool-assisted-execution" });
const execution = await agent(
  "Execute the workflow objective using the tool preflight context below. Preserve concrete evidence and identify whether another reusable workflow should be invoked.\n\n" +
    "Objective:\n" + objective + "\n\n" +
    "Tool preflight:\n" + JSON.stringify(catalog, null, 2),
  {
    key: "tool-assisted-execution",
    label: "tool-assisted-execution",
    phase: "Execution",
    checkpoint: "tool-assisted-execution",
    metadata: { node_key: "tool-assisted-execution" },
    retry: { maxAttempts: meta.maxRetries },
  },
);
state("execution_summary", execution?.summary ?? execution?.content ?? execution);

phase("Result");
state("cursor", { phase: "Result", step: 3, checkpoint: "result", status: execution?.status === "failed" ? "needs_retry" : "completed" });
return {
  status: execution?.status === "failed" ? "needs_retry" : "succeeded",
  summary: execution?.summary || "Tool-assisted workflow finished.",
  catalog,
  execution,
};
`, name, description)
}

func humanGatedWorkflowScript(name string, description string) string {
	name = strings.TrimSpace(name)
	description = strings.TrimSpace(description)
	if description == "" {
		description = "Draft a result, pause for human approval, then synthesize the approved release."
	}
	return fmt.Sprintf(`export const meta = {
  name: %q,
  description: %q,
  whenToUse: "Use when a Room workflow must stop for human approval before publishing or committing final output.",
  phases: [
    { title: "Draft", detail: "Ask an agent to produce a candidate result with evidence." },
    { title: "Human checkpoint", detail: "Pause until a user approves, rejects, or supplies edits." },
    { title: "Release synthesis", detail: "Resume and summarize the approved result into the Room." },
  ],
  resumable: true,
  maxRetries: 2,
};

const objective = (typeof args === "string" && args.trim()) || input.prompt || input.objective || meta.description;
state({
  template_id: "human-gated",
  objective,
  cursor: { phase: "Draft", step: 1, checkpoint: "draft" },
});

phase("Draft");
const draft = await agent(
  "Draft the requested result and include evidence, risks, and open questions.\n\nObjective:\n" + objective,
  {
    key: "draft",
    label: "draft",
    phase: "Draft",
    checkpoint: "draft",
    metadata: { node_key: "draft" },
    retry: { maxAttempts: meta.maxRetries },
  },
);
state("draft_summary", draft?.summary ?? draft?.content ?? draft);

phase("Human checkpoint");
state("cursor", { phase: "Human checkpoint", step: 2, checkpoint: "release-approval", status: "waiting" });
const approval = await human("Review the workflow draft and choose whether it can be released.", {
  key: "release-approval",
  label: "release-approval",
  phase: "Human checkpoint",
  checkpoint: "release-approval",
  metadata: { node_key: "release-approval" },
  schema: {
    type: "object",
    properties: {
      approved: { type: "boolean" },
      notes: { type: "string" },
    },
    required: ["approved"],
  },
});
state("approval_summary", { approved: approval?.approved === true, notes: approval?.notes || "" });

if (!approval || approval.approved !== true) {
  state("cursor", { phase: "Human checkpoint", step: 2, checkpoint: "release-approval", status: "changes_requested" });
  return {
    status: "paused",
    summary: "Workflow draft is waiting for requested changes.",
    draft,
    approval,
  };
}

phase("Release synthesis");
state("cursor", { phase: "Release synthesis", step: 3, checkpoint: "release-synthesis" });
const synthesis = await room(
  "Synthesize the approved workflow draft into the Room with evidence and any remaining caveats.\n\n" +
    "Approval notes:\n" + (approval.notes || "") + "\n\n" +
    "Draft:\n" + JSON.stringify(draft, null, 2),
  {
    key: "release-synthesis",
    label: "release-synthesis",
    phase: "Release synthesis",
    checkpoint: "release-synthesis",
    metadata: { node_key: "release-synthesis" },
  },
);
state({
  release_summary: synthesis?.summary ?? synthesis?.content ?? synthesis,
  cursor: { phase: "Release synthesis", step: 3, checkpoint: "release-synthesis", status: "completed" },
});

return {
  status: "succeeded",
  summary: "Human-gated workflow released after approval.",
  draft,
  approval,
  synthesis,
};
`, name, description)
}
