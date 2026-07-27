package workflow

import (
	"fmt"
	"strings"

	"github.com/nexus-research-lab/nexus/internal/protocol"
)

const defaultWorkflowTemplateID = "room-dag"

type workflowTemplateSpec struct {
	TemplateID     string
	Title          string
	Description    string
	WhenToUse      string
	CommandName    string
	Capabilities   []string
	Phases         []protocol.WorkflowCommandPhase
	RuntimeHelpers []protocol.WorkflowTemplateRuntimeHelper
	RecoveryRules  []protocol.WorkflowTemplateRecoveryRule
	Script         func(name string, description string) string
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
		RuntimeHelpers: workflowTemplateRuntimeHelpers("state", "completedResults", "phase", "agent", "parallel", "pipeline", "room", "artifact"),
		RecoveryRules:  workflowTemplateRecoveryRules("stable-keys", "completed-results", "parallel-fan-in", "retry-latest", "failed-script-retry", "room-synthesis"),
		Script:         roomDAGWorkflowScript,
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
		RuntimeHelpers: workflowTemplateRuntimeHelpers("state", "completedResults", "phase", "tool", "agent", "artifact"),
		RecoveryRules:  workflowTemplateRecoveryRules("state-cache", "completed-results", "tool-auto-resume", "retry-latest", "failed-script-retry"),
		Script:         toolPreflightWorkflowScript,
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
		RuntimeHelpers: workflowTemplateRuntimeHelpers("state", "completedResults", "phase", "agent", "human", "room", "artifact"),
		RecoveryRules:  workflowTemplateRecoveryRules("stable-keys", "human-checkpoint", "completed-results", "failed-script-retry", "room-synthesis"),
		Script:         humanGatedWorkflowScript,
	},
	{
		TemplateID:  "workflow-composition",
		Title:       "Workflow composition",
		Description: "Invoke an existing reusable workflow through a slash command, then synthesize the child result back into the Room.",
		WhenToUse:   "Use when a long-running Room workflow should delegate a subproblem to another saved workflow instead of duplicating its script logic.",
		CommandName: "compose-flow",
		Capabilities: []string{
			"workflow",
			"slash",
			"room",
			"state",
			"resume",
		},
		Phases: []protocol.WorkflowCommandPhase{
			{Title: "Child workflow", Detail: "Launch a reusable child workflow by slash command name and wait for its durable run result."},
			{Title: "Synthesis", Detail: "Merge the child workflow output back into the parent Room and Goal context."},
		},
		RuntimeHelpers: workflowTemplateRuntimeHelpers("state", "completedResults", "phase", "slash", "workflow", "room", "artifact"),
		RecoveryRules:  workflowTemplateRecoveryRules("stable-keys", "child-workflow", "completed-results", "failed-script-retry", "room-synthesis"),
		Script:         workflowCompositionScript,
	},
}

func workflowTemplateRuntimeHelperByName(name string) protocol.WorkflowTemplateRuntimeHelper {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "agent":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "agent",
			Signature:        "agent(prompt, options)",
			Description:      "Dispatch a retryable Room member or subagent node with stable key, label, phase, checkpoint, metadata, and target routing.",
			RecoveryBehavior: "When the node has completed, the script rerun receives the persisted node result instead of dispatching the same call again.",
		}
	case "artifact":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "artifact",
			Signature:        "artifact(kind, title, content, options)",
			Description:      "Persist a structured workflow artifact that remains attached to the run for Room and Goal review.",
			RecoveryBehavior: "Artifacts are inserted with stable ids during yields, human checkpoints, completion, or script failure and remain available after reload.",
		}
	case "completedresults", "completed_results":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "completedResults",
			Signature:        "completedResults[callKey]",
			Description:      "Read the raw persisted helper-result envelope for completed agent, room, tool, and child workflow calls.",
			RecoveryBehavior: "The map is rebuilt from latest node attempts before every script rerun; ordinary `await helper(...)` calls still return the clean value.",
		}
	case "human":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "human",
			Signature:        "human(prompt, options)",
			Description:      "Pause the run on a durable human checkpoint with optional response schema.",
			RecoveryBehavior: "resume_workflow can answer the checkpoint; the next script rerun receives the stored response.",
		}
	case "phase":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "phase",
			Signature:        "phase(name)",
			Description:      "Record the current workflow phase in the event stream for UI, Goal rail, and model recovery context.",
			RecoveryBehavior: "Latest phase is committed into the durable execution snapshot; legacy runs fall back to persisted checkpoint events.",
		}
	case "pipeline":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "pipeline",
			Signature:        "pipeline(items, ...steps, options)",
			Description:      "Map items through one or more async steps with bounded concurrency for fan-out/fan-in DAG work.",
			RecoveryBehavior: "Pending helper calls yield the script; completed item results are hydrated on the next rerun.",
		}
	case "parallel":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "parallel",
			Signature:        "parallel(tasks, { concurrency?, failFast? })",
			Description:      "Run multiple async helper calls as a bounded fan-out group and return ordered fan-in results.",
			RecoveryBehavior: "`failFast:false` keeps failed node results in the returned array so scripts can summarize failures and let recovery retry only the failed node attempts.",
		}
	case "room":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "room",
			Signature:        "room(prompt, options)",
			Description:      "Dispatch synthesis or coordination work back through the Room runtime.",
			RecoveryBehavior: "Room node completion is treated like an agent node and is replayed as a completed result on resume.",
		}
	case "state":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "state",
			Signature:        "state(key?, value?)",
			Description:      "Read, merge, or write durable script state for cursors, cached preflights, summaries, and checkpoint bookkeeping.",
			RecoveryBehavior: "Committed state is restored from the versioned execution snapshot before each script execution; legacy runs fall back to yielded, completed, waiting, and resumed events.",
		}
	case "tool":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "tool",
			Signature:        "tool(ref, args, options)",
			Description:      "Call an allowed in-process Nexus MCP tool and persist its structured output as a workflow node result.",
			RecoveryBehavior: "Tool-only yields auto-resume after the tool result is stored; failed tool nodes can be retried by node_run_id.",
		}
	case "workflow":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "Workflow",
			Signature:        "Workflow(spec, options)",
			Description:      "Launch a child reusable workflow by workflow_id or command name.",
			RecoveryBehavior: "Child workflow node runs track child_run_id and stay active until the child run reaches a terminal state.",
		}
	case "slash":
		return protocol.WorkflowTemplateRuntimeHelper{
			Name:             "slash",
			Signature:        "slash(command, args, options)",
			Description:      "Invoke a reusable workflow slash command from inside another workflow.",
			RecoveryBehavior: "Slash invocations are normalized to child workflow calls and recover through the same child_run_id tracking.",
		}
	default:
		return protocol.WorkflowTemplateRuntimeHelper{}
	}
}

func workflowTemplateRecoveryRuleByName(name string) protocol.WorkflowTemplateRecoveryRule {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "completed-results":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Completed helper calls are replayed",
			Detail: "On every script rerun, persisted node results are injected by stable call key so completed helper calls return their previous value instead of dispatching again.",
		}
	case "child-workflow":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Child workflows are tracked by child_run_id",
			Detail: "Workflow(...) and slash(...) nodes remain active while the child run is queued or running, then replay the child result into the parent script.",
		}
	case "human-checkpoint":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Human checkpoints pause and resume explicitly",
			Detail: "human(...) writes a waiting checkpoint into state; resume_workflow resolves that checkpoint and provides the response on the next script pass.",
		}
	case "retry-latest":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Retry only the latest failed node attempt",
			Detail: "retry_workflow_node creates a new attempt for the selected failed, cancelled, or skipped node_run_id without restarting the whole run.",
		}
	case "failed-script-retry":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Failed scripts require explicit retry",
			Detail: "A script_failed run exposes recovery.suggested_actions.retry_failed_script; call resume_workflow with retry_failed_script=true to restart from persisted checkpoint state.",
		}
	case "parallel-fan-in":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Parallel fan-in preserves failed node evidence",
			Detail: "parallel(..., { failFast:false }) returns failed node results instead of throwing, so the script can finish with a retry-aware summary while recovery.suggested_actions targets the failed node_run_id.",
		}
	case "room-synthesis":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Synthesis returns through the Room",
			Detail: "room(...) nodes write their output back to the workflow run and Goal rail before the script advances to completion.",
		}
	case "stable-keys":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Stable keys define the DAG identity",
			Detail: "Every helper call should keep a stable key, label, and checkpoint so resume and retry can match the same logical node across script reruns.",
		}
	case "state-cache":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "State caches expensive preflight work",
			Detail: "state(...) should store preflight outputs and cursors so resumed scripts can continue from persisted evidence.",
		}
	case "tool-auto-resume":
		return protocol.WorkflowTemplateRecoveryRule{
			Title:  "Tool-only yields resume automatically",
			Detail: "When a script yields only tool(...) calls, the runtime stores tool results and immediately re-executes the script to continue orchestration.",
		}
	default:
		return protocol.WorkflowTemplateRecoveryRule{}
	}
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
		TemplateID:     spec.TemplateID,
		Title:          spec.Title,
		Description:    spec.Description,
		WhenToUse:      spec.WhenToUse,
		CommandName:    spec.CommandName,
		Capabilities:   append([]string(nil), spec.Capabilities...),
		Phases:         append([]protocol.WorkflowCommandPhase(nil), spec.Phases...),
		RuntimeHelpers: append([]protocol.WorkflowTemplateRuntimeHelper(nil), spec.RuntimeHelpers...),
		RecoveryRules:  append([]protocol.WorkflowTemplateRecoveryRule(nil), spec.RecoveryRules...),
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
	if helpers := workflowTemplateRuntimeHelperMetadata(spec.RuntimeHelpers); len(helpers) > 0 {
		metadata["runtime_helpers"] = helpers
	}
	if rules := workflowTemplateRecoveryRuleMetadata(spec.RecoveryRules); len(rules) > 0 {
		metadata["recovery_rules"] = rules
	}
	return metadata
}

func workflowTemplateRuntimeHelpers(names ...string) []protocol.WorkflowTemplateRuntimeHelper {
	result := make([]protocol.WorkflowTemplateRuntimeHelper, 0, len(names))
	for _, name := range names {
		helper := workflowTemplateRuntimeHelperByName(name)
		if strings.TrimSpace(helper.Name) == "" {
			continue
		}
		result = append(result, helper)
	}
	return result
}

func workflowTemplateRecoveryRules(names ...string) []protocol.WorkflowTemplateRecoveryRule {
	result := make([]protocol.WorkflowTemplateRecoveryRule, 0, len(names))
	for _, name := range names {
		rule := workflowTemplateRecoveryRuleByName(name)
		if strings.TrimSpace(rule.Title) == "" {
			continue
		}
		result = append(result, rule)
	}
	return result
}

func workflowTemplateRuntimeHelperMetadata(items []protocol.WorkflowTemplateRuntimeHelper) []any {
	if len(items) == 0 {
		return nil
	}
	result := make([]any, 0, len(items))
	for _, item := range items {
		if strings.TrimSpace(item.Name) == "" {
			continue
		}
		output := map[string]any{"name": item.Name}
		if strings.TrimSpace(item.Signature) != "" {
			output["signature"] = item.Signature
		}
		if strings.TrimSpace(item.Description) != "" {
			output["description"] = item.Description
		}
		if strings.TrimSpace(item.RecoveryBehavior) != "" {
			output["recovery_behavior"] = item.RecoveryBehavior
		}
		result = append(result, output)
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func workflowTemplateRecoveryRuleMetadata(items []protocol.WorkflowTemplateRecoveryRule) []any {
	if len(items) == 0 {
		return nil
	}
	result := make([]any, 0, len(items))
	for _, item := range items {
		if strings.TrimSpace(item.Title) == "" {
			continue
		}
		output := map[string]any{"title": item.Title}
		if strings.TrimSpace(item.Detail) != "" {
			output["detail"] = item.Detail
		}
		result = append(result, output)
	}
	if len(result) == 0 {
		return nil
	}
	return result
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
const work = await parallel(tasks.map(task => () =>
  agent(task.prompt ?? String(task), {
    ...workflowTargetOptions(task),
    key: "node:" + (task.label ?? "workflow-node"),
    label: task.label ?? "workflow-node",
    phase: "Parallel work",
    checkpoint: "node:" + (task.label ?? "workflow-node"),
    metadata: workflowMetadata(task.label ?? "workflow-node", task),
    retry: { maxAttempts: meta.maxRetries },
  })),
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

func workflowCompositionScript(name string, description string) string {
	name = strings.TrimSpace(name)
	description = strings.TrimSpace(description)
	if description == "" {
		description = "Delegate a subproblem to another reusable workflow, then synthesize the child result."
	}
	return fmt.Sprintf(`export const meta = {
  name: %q,
  description: %q,
  whenToUse: "Use when a parent Room workflow should compose an existing reusable workflow through its slash command instead of duplicating that logic.",
  phases: [
    { title: "Child workflow", detail: "Launch a reusable child workflow by slash command name and wait for its durable run result." },
    { title: "Synthesis", detail: "Merge the child workflow output back into the parent Room and Goal context." },
  ],
  resumable: true,
  maxRetries: 2,
};

const objective = (typeof args === "string" && args.trim()) || input.prompt || input.objective || meta.description;
const childCommand = String(input.child_command || input.childCommand || input.command_name || input.commandName || "room-flow").replace(/^\/+/, "");
const childArgs = input.child_args ?? input.childArgs ?? objective;
state({
  template_id: "workflow-composition",
  objective,
  child_command: childCommand,
  cursor: { phase: "Child workflow", step: 1, checkpoint: "child-workflow" },
});

phase("Child workflow");
const child = await slash(childCommand, childArgs, {
  key: "child-workflow:" + childCommand,
  label: "child-workflow:" + childCommand,
  phase: "Child workflow",
  checkpoint: "child-workflow",
  metadata: {
    node_key: "child-workflow",
    child_command: childCommand,
  },
  retry: { maxAttempts: meta.maxRetries },
});
state("child_summary", child?.summary ?? child?.content ?? child);

phase("Synthesis");
state("cursor", { phase: "Synthesis", step: 2, checkpoint: "composition-synthesis" });
const synthesis = await room(
  "Synthesize the child workflow result into the parent Room Goal. Preserve the child run evidence, remaining risks, and next action.\n\n" +
    "Parent objective:\n" + objective + "\n\n" +
    "Child command: /" + childCommand + "\n\n" +
    "Child result:\n" + JSON.stringify(child, null, 2),
  {
    key: "composition-synthesis",
    label: "composition-synthesis",
    phase: "Synthesis",
    checkpoint: "composition-synthesis",
    metadata: { node_key: "composition-synthesis", child_command: childCommand },
  },
);
state({
  synthesis_summary: synthesis?.summary ?? synthesis?.content ?? synthesis,
  cursor: { phase: "Synthesis", step: 2, checkpoint: "composition-synthesis", status: "completed" },
});

return {
  status: "succeeded",
  summary: "Workflow composition finished. Review the child workflow evidence before closing the parent Goal.",
  child_command: childCommand,
  child,
  synthesis,
};
`, name, description)
}
