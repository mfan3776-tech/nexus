package workflow

import (
	"fmt"
	"strings"
)

// DefaultScript 生成可保存的 JavaScript workflow 模板。
func DefaultScript(name string, description string) string {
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

const tasks = discovery.tasks ?? [
  {
    label: "parallel-work",
    prompt: "Execute the workflow objective and preserve evidence: " + objective,
  },
];

phase("Parallel work");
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
if (failed.length > 0) {
  return {
    status: "needs_retry",
    summary: "Some workflow nodes failed. Retry only the failed node attempts.",
    failed,
    discovery,
    work,
  };
}

phase("Synthesis");
const synthesis = await agent("Synthesize node outputs into the Room goal with evidence and open questions.", {
  key: "synthesis",
  label: "synthesis",
  phase: "Synthesis",
  checkpoint: "synthesis",
  metadata: workflowMetadata("synthesis"),
  retry: { maxAttempts: meta.maxRetries },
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
