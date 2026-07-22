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

export type WorkflowHumanCheckpointResponseFieldKind = "checkbox" | "number" | "select" | "text";

export interface WorkflowHumanCheckpointResponseField {
  description: string;
  key: string;
  kind: WorkflowHumanCheckpointResponseFieldKind;
  options: string[];
  required: boolean;
  title: string;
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

export function workflowHumanCheckpointResponseFields(
  checkpoint: WorkflowHumanCheckpointSurface,
): WorkflowHumanCheckpointResponseField[] {
  const schema = workflowRecord(checkpoint.schema);
  if (!schema || workflowJSONSchemaType(schema) !== "object") {
    return [];
  }
  const properties = workflowRecord(schema.properties);
  if (!properties) {
    return [];
  }
  const required = new Set(workflowStringArray(schema.required));
  const fields: WorkflowHumanCheckpointResponseField[] = [];
  for (const [key, rawProperty] of Object.entries(properties)) {
    const property = workflowRecord(rawProperty);
    if (!property || !key.trim()) {
      continue;
    }
    const options = workflowEnumOptions(property);
    const valueType = workflowJSONSchemaType(property);
    const kind = workflowHumanCheckpointFieldKind(valueType, options);
    if (!kind) {
      continue;
    }
    fields.push({
      description: workflowRecordString(property, "description"),
      key,
      kind,
      options,
      required: required.has(key),
      title: workflowRecordString(property, "title") || workflowHumanCheckpointFieldTitle(key),
    });
  }
  return fields;
}

export function workflowHumanCheckpointResponseFieldValue(
  raw: string,
  field: WorkflowHumanCheckpointResponseField,
): boolean | string {
  const draft = workflowResponseDraftRecord(raw);
  const value = draft?.[field.key];
  if (field.kind === "checkbox") {
    return value === true;
  }
  if (typeof value === "string") {
    return value;
  }
  if (typeof value === "number" || typeof value === "boolean") {
    return String(value);
  }
  return "";
}

export function updateWorkflowHumanCheckpointResponseDraft(
  raw: string,
  field: WorkflowHumanCheckpointResponseField,
  value: boolean | string,
): string {
  const next = { ...(workflowResponseDraftRecord(raw) ?? {}) };
  if (field.kind === "checkbox") {
    next[field.key] = value === true;
    return JSON.stringify(next, null, 2);
  }
  const text = typeof value === "string" ? value : String(value);
  if (!field.required && !text.trim()) {
    delete next[field.key];
    return JSON.stringify(next, null, 2);
  }
  if (field.kind === "number") {
    const numberValue = Number(text);
    next[field.key] = Number.isFinite(numberValue) ? numberValue : text;
    return JSON.stringify(next, null, 2);
  }
  next[field.key] = text;
  return JSON.stringify(next, null, 2);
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

function workflowJSONSchemaType(record: Record<string, unknown>): string {
  const value = record.type;
  if (typeof value === "string") {
    return value.trim().toLowerCase();
  }
  if (Array.isArray(value)) {
    return value.find((item) => typeof item === "string" && item.trim() && item !== "null")
      ?.trim()
      .toLowerCase() ?? "";
  }
  return "";
}

function workflowHumanCheckpointFieldKind(
  valueType: string,
  options: string[],
): WorkflowHumanCheckpointResponseFieldKind | null {
  if (options.length > 0) {
    return "select";
  }
  switch (valueType) {
    case "boolean":
      return "checkbox";
    case "integer":
    case "number":
      return "number";
    case "":
    case "string":
      return "text";
    default:
      return null;
  }
}

function workflowEnumOptions(record: Record<string, unknown>): string[] {
  const raw = record.enum;
  if (!Array.isArray(raw)) {
    return [];
  }
  return raw
    .filter((item) => typeof item === "string" || typeof item === "number" || typeof item === "boolean")
    .map((item) => String(item));
}

function workflowStringArray(value: unknown): string[] {
  if (!Array.isArray(value)) {
    return [];
  }
  return value
    .filter((item): item is string => typeof item === "string" && item.trim().length > 0)
    .map((item) => item.trim());
}

function workflowHumanCheckpointFieldTitle(key: string): string {
  return key.replace(/^_+/, "").replace(/[_-]+/g, " ");
}

function workflowResponseDraftRecord(raw: string): Record<string, unknown> | null {
  const parsed = parseWorkflowHumanCheckpointResponseDraft(raw);
  return workflowRecord(parsed.response);
}
