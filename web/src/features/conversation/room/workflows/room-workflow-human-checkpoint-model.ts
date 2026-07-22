/**
 * INPUT: Workflow run recovery payloads and human checkpoint response drafts.
 * OUTPUT: Room Workflow human checkpoint display model and parsed resume response input.
 * POS: Pure projection model for human checkpoint resume controls.
 */

import type { WorkflowRun } from "@/types/conversation/workflow";

export interface WorkflowHumanCheckpointSurface {
  checkpoint: string;
  key: string;
  label: string;
  metadata: Record<string, unknown> | null;
  phase: string;
  prompt: string;
  schema: unknown;
}

export interface WorkflowHumanCheckpointResponseInput {
  hasResponse: boolean;
  response?: unknown;
}

export function workflowHumanCheckpointFromRun(run: WorkflowRun): WorkflowHumanCheckpointSurface | null {
  const source = workflowRecord(run.recovery?.waiting_human_checkpoint);
  if (!source || Object.keys(source).length === 0) {
    return null;
  }
  const key = workflowRecordString(source, "key") || workflowRecordString(source, "checkpoint_key");
  const checkpoint = workflowRecordString(source, "checkpoint") || workflowRecordString(source, "name");
  const label = workflowRecordString(source, "label") || checkpoint || key;
  const metadata = workflowRecord(source.metadata);
  return {
    checkpoint,
    key,
    label,
    metadata: metadata ? { ...metadata } : null,
    phase: workflowRecordString(source, "phase"),
    prompt: workflowRecordString(source, "prompt") || workflowRecordString(source, "message"),
    schema: source.schema ?? null,
  };
}

export function parseWorkflowHumanCheckpointResponseDraft(raw: string): WorkflowHumanCheckpointResponseInput {
  const trimmed = raw.trim();
  if (!trimmed) {
    return { hasResponse: false };
  }
  try {
    return {
      hasResponse: true,
      response: JSON.parse(trimmed) as unknown,
    };
  } catch {
    return {
      hasResponse: true,
      response: trimmed,
    };
  }
}

function workflowRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function workflowRecordString(record: Record<string, unknown>, key: string): string {
  const value = record[key];
  return typeof value === "string" ? value.trim() : "";
}
