/**
 * INPUT: Workflow node run API payloads.
 * OUTPUT: Stable node run field values for Room Workflow surfaces.
 * POS: Pure projection model for node-level Workflow routing context.
 */

import type { WorkflowNodeRun } from "@/types/conversation/workflow";

export function workflowNodeRunField(node_run: WorkflowNodeRun, key: string): string {
  const direct_value = stringRecordValue(node_run as unknown as Record<string, unknown>, key);
  if (direct_value) {
    return direct_value;
  }
  const source_keys = workflowNodeRunFieldSourceKeys(key);
  const output_value = firstStringRecordValue(node_run.output, source_keys);
  if (output_value) {
    return output_value;
  }
  const input_value = firstStringRecordValue(node_run.input, source_keys);
  if (input_value) {
    return input_value;
  }
  const metadata = node_run.input?.metadata;
  if (metadata && typeof metadata === "object" && !Array.isArray(metadata)) {
    const metadata_value = firstStringRecordValue(metadata as Record<string, unknown>, source_keys);
    if (metadata_value) {
      return metadata_value;
    }
  }
  return "";
}

export function workflowNodeRunFlag(node_run: WorkflowNodeRun, key: string): boolean {
  if (booleanRecordValue(node_run as unknown as Record<string, unknown>, key)) {
    return true;
  }
  if (booleanRecordValue(node_run.output, key)) {
    return true;
  }
  if (booleanRecordValue(node_run.input, key)) {
    return true;
  }
  return false;
}

function workflowNodeRunFieldSourceKeys(key: string): string[] {
  switch (key) {
    case "workflow_checkpoint":
      return ["workflow_checkpoint", "checkpoint"];
    case "workflow_call_key":
      return ["workflow_call_key", "call_key"];
    case "workflow_phase":
      return ["workflow_phase", "phase"];
    case "workflow_agent_type":
      return ["workflow_agent_type", "agent_type"];
    default:
      return [key];
  }
}

function firstStringRecordValue(record: Record<string, unknown> | undefined, keys: string[]): string {
  for (const key of keys) {
    const value = stringRecordValue(record, key);
    if (value) {
      return value;
    }
  }
  return "";
}

function stringRecordValue(record: Record<string, unknown> | undefined, key: string): string {
  const value = record?.[key];
  return typeof value === "string" ? value.trim() : "";
}

function booleanRecordValue(record: Record<string, unknown> | undefined, key: string): boolean {
  return record?.[key] === true;
}
