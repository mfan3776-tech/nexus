const fs = require("fs");
const crypto = require("crypto");
const vm = require("vm");

function normalize_script(script) {
  return String(script || "")
    .replace(/^\s*export\s+const\s+meta\s*=/m, "const meta =")
    .replace(/^\s*export\s+default\s+/m, "return ");
}

function normalize_metadata(value) {
  const result = {};
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return result;
  }
  for (const [key, raw] of Object.entries(value)) {
    if (raw === undefined || raw === null) {
      continue;
    }
    const normalized = safe_json(raw);
    if (normalized === null || normalized === undefined) {
      continue;
    }
    result[String(key)] = normalized;
  }
  return result;
}

function first_defined(...values) {
  for (const value of values) {
    if (value === undefined || value === null) {
      continue;
    }
    if (String(value).trim() === "") {
      continue;
    }
    return value;
  }
  return undefined;
}

function metadata_text(value) {
  if (Array.isArray(value)) {
    return value
      .map(item => String(item ?? "").trim())
      .filter(Boolean)
      .join(",");
  }
  return String(value ?? "").trim();
}

function normalize_command_name(value) {
  return String(value ?? "").trim().replace(/^\/+/, "");
}

function set_metadata_option(metadata, key, value) {
  const text = metadata_text(value);
  if (!text || metadata[key]) {
    return;
  }
  metadata[key] = safe_json(value);
}

function apply_agent_option_metadata(metadata, options) {
  set_metadata_option(metadata, "target_agent_ids", first_defined(options.targetAgentIds, options.target_agent_ids));
  set_metadata_option(metadata, "target_agent_id", first_defined(options.targetAgentId, options.target_agent_id, options.agentId, options.agent_id));
  set_metadata_option(metadata, "target_agent", first_defined(options.targetAgent, options.target_agent));
  set_metadata_option(metadata, "target_agent_name", first_defined(options.targetAgentName, options.target_agent_name, options.agentName, options.agent_name));
  set_metadata_option(metadata, "agent_type", first_defined(options.agentType, options.agent_type));
  set_metadata_option(metadata, "task_type", first_defined(options.taskType, options.task_type));
  set_metadata_option(metadata, "description", options.description);
  set_metadata_option(metadata, "name", options.name);
  set_metadata_option(metadata, "model", options.model);
  set_metadata_option(metadata, "team_name", first_defined(options.teamName, options.team_name));
  set_metadata_option(metadata, "output_file", first_defined(options.outputFile, options.output_file));
  return metadata;
}

function safe_json(value) {
  try {
    const encoded = JSON.stringify(value, (_key, raw) => {
      if (typeof raw === "bigint") {
        return raw.toString();
      }
      if (typeof raw === "function" || typeof raw === "symbol") {
        return undefined;
      }
      return raw;
    });
    return encoded === undefined ? null : JSON.parse(encoded);
  } catch (error) {
    return { error: String(error && error.message ? error.message : error) };
  }
}

function stringify_metadata(metadata) {
  const result = {};
  for (const [key, value] of Object.entries(metadata || {})) {
    const text = metadata_text(value);
    if (text) {
      result[key] = text;
    }
  }
  return result;
}

function normalize_budget(value) {
  const budget = value && typeof value === "object" && !Array.isArray(value) ? value : {};
  const total = positive_number(budget.total);
  const used = positive_number(budget.used);
  let remaining = positive_number(budget.remaining);
  if (total > 0 && remaining === 0) {
    remaining = Math.max(0, total - used);
  }
  if (total === 0) {
    remaining = Number.MAX_SAFE_INTEGER;
  }
  return { total, used, remaining };
}

function normalize_state(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return {};
  }
  const normalized = safe_json(value);
  return normalized && typeof normalized === "object" && !Array.isArray(normalized) ? normalized : {};
}

function positive_number(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 0;
}

function stable_value(value) {
  if (Array.isArray(value)) {
    return value.map(stable_value);
  }
  if (value && typeof value === "object") {
    const result = {};
    for (const key of Object.keys(value).sort()) {
      result[key] = stable_value(value[key]);
    }
    return result;
  }
  return value;
}

function stable_json(value) {
  return JSON.stringify(stable_value(value));
}

function metadata_for_call_key(metadata) {
  const result = {};
  for (const [key, value] of Object.entries(metadata || {})) {
    if (key === "node_run_id") {
      continue;
    }
    result[key] = value;
  }
  return result;
}

function workflow_agent_call_key(call, occurrence = 0) {
  const payload = {
    prompt: call.prompt,
    label: call.label,
    checkpoint: call.checkpoint,
    agent_type: call.agent_type,
    phase: call.phase,
    schema: call.schema,
    metadata: metadata_for_call_key(call.metadata),
    retry: call.retry,
  };
  if (occurrence > 0) {
    payload.occurrence = occurrence;
    return "v3:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
  }
  return "v2:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
}

function workflow_child_call_key(call, occurrence = 0) {
  const payload = {
    name: call.name,
    workflow_id: call.workflow_id,
    script_path: call.script_path,
    resume_from_run_id: call.resume_from_run_id,
    args: call.args,
    label: call.label,
    checkpoint: call.checkpoint,
    phase: call.phase,
    metadata: metadata_for_call_key(call.metadata),
    retry: call.retry,
  };
  if (occurrence > 0) {
    payload.occurrence = occurrence;
    return "wf3:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
  }
  return "wf2:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
}

function workflow_room_call_key(call, occurrence = 0) {
  const payload = {
    prompt: call.prompt,
    label: call.label,
    checkpoint: call.checkpoint,
    phase: call.phase,
    metadata: metadata_for_call_key(call.metadata),
  };
  if (occurrence > 0) {
    payload.occurrence = occurrence;
    return "room3:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
  }
  return "room2:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
}

function workflow_tool_call_key(call, occurrence = 0) {
  const payload = {
    server: call.server,
    name: call.name,
    arguments: call.arguments,
    label: call.label,
    checkpoint: call.checkpoint,
    phase: call.phase,
    metadata: metadata_for_call_key(call.metadata),
    retry: call.retry,
  };
  if (occurrence > 0) {
    payload.occurrence = occurrence;
    return "tool3:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
  }
  return "tool2:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
}

function workflow_human_call_key(call, occurrence = 0) {
  const payload = {
    prompt: call.prompt,
    label: call.label,
    checkpoint: call.checkpoint,
    phase: call.phase,
    schema: call.schema,
    metadata: metadata_for_call_key(call.metadata),
  };
  if (occurrence > 0) {
    payload.occurrence = occurrence;
    return "human3:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
  }
  return "human2:" + crypto.createHash("sha256").update(stable_json(payload)).digest("hex");
}

function explicit_call_key(value, prefix) {
  const text = String(value ?? "").trim();
  if (!text) {
    return "";
  }
  return prefix + ":" + text;
}

function call_key_with_occurrence(base_key, occurrence) {
  if (occurrence <= 0) {
    return base_key;
  }
  return base_key + "#" + String(occurrence + 1);
}

function format_log_arg(value) {
  if (typeof value === "string") {
    return value;
  }
  try {
    return JSON.stringify(value);
  } catch (_error) {
    return String(value);
  }
}

function parse_tool_ref(value) {
  const text = String(value ?? "").trim();
  if (!text) {
    return { server: "", name: "" };
  }
  if (text.startsWith("mcp__")) {
    const parts = text.split("__").filter(Boolean);
    if (parts.length >= 3) {
      return {
        server: parts[1],
        name: parts.slice(2).join("__"),
      };
    }
  }
  const dot = text.indexOf(".");
  if (dot > 0 && dot + 1 < text.length) {
    return {
      server: text.slice(0, dot),
      name: text.slice(dot + 1),
    };
  }
  return { server: "", name: text };
}

class WorkflowPending extends Error {
  constructor() {
    super("workflow pending calls");
    this.workflowPending = true;
  }
}

function is_workflow_pending(error) {
  return Boolean(error && error.workflowPending);
}

function pending_agent_result() {
  const error = new WorkflowPending();
  let result;
  result = {
    then(on_fulfilled, on_rejected) {
      if (typeof on_rejected !== "function") {
        return result;
      }
      return Promise.reject(error).then(on_fulfilled, on_rejected);
    },
    catch() {
      return result;
    },
    finally() {
      return result;
    },
  };
  return result;
}

function completed_helper_result(value) {
  return Boolean(
    value &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    (value.__nexus_workflow_result === true || value.__nexus_workflow_agent_result === true)
  );
}

function completed_helper_error(result) {
  const status = String(result.status || "failed");
  const message = String(result.error || ("workflow helper " + status));
  const error = new Error(message);
  error.workflowHelperStatus = status;
  error.workflowHelperValue = result.value;
  error.workflowAgentStatus = status;
  error.workflowAgentValue = result.value;
  error.workflowNodeRunId = String(result.node_run_id || "");
  return error;
}

function completed_helper_rejected(result) {
  return ["failed", "cancelled", "canceled", "skipped"].includes(String(result.status || "").toLowerCase());
}

function failed_parallel_result(error) {
  if (error && error.workflowAgentValue !== undefined) {
    return error.workflowAgentValue;
  }
  return {
    status: String(error && error.workflowAgentStatus ? error.workflowAgentStatus : "failed"),
    error: String(error && error.message ? error.message : error),
  };
}

async function main() {
  const request = JSON.parse(fs.readFileSync(0, "utf8") || "{}");
  const agent_calls = [];
  const agent_call_keys = new Set();
  const agent_call_occurrences = new Map();
  const workflow_calls = [];
  const workflow_call_keys = new Set();
  const workflow_call_occurrences = new Map();
  const room_calls = [];
  const room_call_keys = new Set();
  const room_call_occurrences = new Map();
  const tool_calls = [];
  const tool_call_keys = new Set();
  const tool_call_occurrences = new Map();
  const human_calls = [];
  const human_call_keys = new Set();
  const human_call_occurrences = new Map();
  const checkpoints = [];
  const artifacts = [];
  const logs = [];
  const completed_results = request.completed_results ||
    request.completed_helper_results ||
    request.completed_agent_results ||
    {};
  const workflow_budget = normalize_budget(request.budget);
  const workflow_state = normalize_state(request.state);

  const console_api = {};
  for (const level of ["log", "info", "warn", "error"]) {
    console_api[level] = (...args) => {
      logs.push({
        level,
        message: args.map(format_log_arg).join(" "),
      });
    };
  }

  function agent(prompt, options = {}) {
    const metadata = apply_agent_option_metadata(normalize_metadata(options.metadata), options);
    const label = String(options.label || metadata.node_key || options.checkpoint || "agent");
    const checkpoint = options.checkpoint === undefined ? "" : String(options.checkpoint);
    const call = {
      prompt: String(prompt ?? ""),
      label,
      checkpoint,
      agent_type: String(options.agentType || options.agent_type || ""),
      phase: String(options.phase || ""),
      schema: safe_json(options.schema ?? null),
      metadata,
      metadata_strings: stringify_metadata(metadata),
      retry: safe_json(options.retry ?? null),
    };
    const explicit_key = explicit_call_key(first_defined(options.key, options.callKey, options.call_key), "agent");
    const base_key = explicit_key || workflow_agent_call_key(call);
    const occurrence = agent_call_occurrences.get(base_key) || 0;
    agent_call_occurrences.set(base_key, occurrence + 1);
    call.key = explicit_key
      ? call_key_with_occurrence(base_key, occurrence)
      : (occurrence === 0 ? base_key : workflow_agent_call_key(call, occurrence));
    if (Object.prototype.hasOwnProperty.call(completed_results, call.key)) {
      const completed = completed_results[call.key];
      if (completed_helper_result(completed)) {
        if (completed_helper_rejected(completed)) {
          return Promise.reject(completed_helper_error(completed));
        }
        return Promise.resolve(completed.value ?? null);
      }
      return Promise.resolve(completed);
    }
    if (!agent_call_keys.has(call.key)) {
      agent_calls.push(call);
      agent_call_keys.add(call.key);
    }
    return pending_agent_result();
  }

  function room(prompt, options = {}) {
    const metadata = apply_agent_option_metadata(normalize_metadata(options.metadata), options);
    const label = String(options.label || metadata.node_key || options.checkpoint || "room");
    const checkpoint = options.checkpoint === undefined ? "" : String(options.checkpoint);
    const call = {
      prompt: String(prompt ?? ""),
      label,
      checkpoint,
      phase: String(options.phase || ""),
      metadata,
      metadata_strings: stringify_metadata(metadata),
    };
    const explicit_key = explicit_call_key(first_defined(options.key, options.callKey, options.call_key), "room");
    const base_key = explicit_key || workflow_room_call_key(call);
    const occurrence = room_call_occurrences.get(base_key) || 0;
    room_call_occurrences.set(base_key, occurrence + 1);
    call.key = explicit_key
      ? call_key_with_occurrence(base_key, occurrence)
      : (occurrence === 0 ? base_key : workflow_room_call_key(call, occurrence));
    if (Object.prototype.hasOwnProperty.call(completed_results, call.key)) {
      const completed = completed_results[call.key];
      if (completed_helper_result(completed)) {
        if (completed_helper_rejected(completed)) {
          return Promise.reject(completed_helper_error(completed));
        }
        return Promise.resolve(completed.value ?? null);
      }
      return Promise.resolve(completed);
    }
    if (!room_call_keys.has(call.key)) {
      room_calls.push(call);
      room_call_keys.add(call.key);
    }
    return pending_agent_result();
  }

  function tool(spec = {}, args_value = undefined, options = {}) {
    const value = spec && typeof spec === "object" && !Array.isArray(spec)
      ? spec
      : null;
    const option_source = value
      ? { ...value, ...(options && typeof options === "object" && !Array.isArray(options) ? options : {}) }
      : (options && typeof options === "object" && !Array.isArray(options) ? options : {});
    const ref = parse_tool_ref(
      value
        ? first_defined(value.ref, value.toolRef, value.tool_ref, value.name, value.tool, value.tool_name)
        : spec,
    );
    const server = String(first_defined(
      option_source.server,
      option_source.serverName,
      option_source.server_name,
      option_source.mcpServer,
      option_source.mcp_server,
      ref.server,
    ) || "");
    const name = String(first_defined(
      option_source.name,
      option_source.tool,
      option_source.toolName,
      option_source.tool_name,
      ref.name,
    ) || "");
    if (!name.trim()) {
      throw new Error("tool(...) requires a tool name");
    }
    const args = value && Object.prototype.hasOwnProperty.call(value, "arguments")
      ? value.arguments
      : (value && Object.prototype.hasOwnProperty.call(value, "args") ? value.args : args_value);
    const metadata = normalize_metadata(option_source.metadata);
    const label = String(first_defined(option_source.label, name));
    const checkpoint = option_source.checkpoint === undefined ? "" : String(option_source.checkpoint);
    const retry_option = option_source.retry;
    const retry = retry_option === undefined || retry_option === null ? null : safe_json(retry_option);
    const call = {
      server,
      name,
      arguments: safe_json(args ?? {}),
      label,
      checkpoint,
      phase: String(option_source.phase || ""),
      metadata,
      metadata_strings: stringify_metadata(metadata),
    };
    if (retry !== null) {
      call.retry = retry;
    }
    const explicit_key = explicit_call_key(
      first_defined(option_source.key, option_source.callKey, option_source.call_key),
      "tool",
    );
    const base_key = explicit_key || workflow_tool_call_key(call);
    const occurrence = tool_call_occurrences.get(base_key) || 0;
    tool_call_occurrences.set(base_key, occurrence + 1);
    call.key = explicit_key
      ? call_key_with_occurrence(base_key, occurrence)
      : (occurrence === 0 ? base_key : workflow_tool_call_key(call, occurrence));
    if (Object.prototype.hasOwnProperty.call(completed_results, call.key)) {
      const completed = completed_results[call.key];
      if (completed_helper_result(completed)) {
        if (completed_helper_rejected(completed)) {
          return Promise.reject(completed_helper_error(completed));
        }
        return Promise.resolve(completed.value ?? null);
      }
      return Promise.resolve(completed);
    }
    if (!tool_call_keys.has(call.key)) {
      tool_calls.push(call);
      tool_call_keys.add(call.key);
    }
    return pending_agent_result();
  }

  function human(prompt, options = {}) {
    const metadata = normalize_metadata(options.metadata);
    const label = String(options.label || options.checkpoint || "human");
    const checkpoint = options.checkpoint === undefined ? "" : String(options.checkpoint);
    const call = {
      prompt: String(prompt ?? ""),
      label,
      checkpoint,
      phase: String(options.phase || ""),
      schema: safe_json(options.schema ?? null),
      metadata,
      metadata_strings: stringify_metadata(metadata),
    };
    const explicit_key = explicit_call_key(first_defined(options.key, options.callKey, options.call_key), "human");
    const base_key = explicit_key || workflow_human_call_key(call);
    const occurrence = human_call_occurrences.get(base_key) || 0;
    human_call_occurrences.set(base_key, occurrence + 1);
    call.key = explicit_key
      ? call_key_with_occurrence(base_key, occurrence)
      : (occurrence === 0 ? base_key : workflow_human_call_key(call, occurrence));

    const checkpoints_state = workflow_state.__human_checkpoints &&
      typeof workflow_state.__human_checkpoints === "object" &&
      !Array.isArray(workflow_state.__human_checkpoints)
      ? workflow_state.__human_checkpoints
      : {};
    const current = checkpoints_state[call.key];
    if (current && typeof current === "object" && !Array.isArray(current)) {
      const status = String(current.status || "").toLowerCase();
      if (["resumed", "approved", "answered", "completed"].includes(status)) {
        return Promise.resolve(safe_json(current.response === undefined ? true : current.response));
      }
    }

    const checkpoint_state = {
      status: "waiting",
      prompt: call.prompt,
      label: call.label,
      checkpoint: call.checkpoint,
      phase: call.phase,
      metadata: call.metadata,
    };
    if (call.schema !== null && call.schema !== undefined) {
      checkpoint_state.schema = call.schema;
    }
    workflow_state.__human_checkpoints = {
      ...checkpoints_state,
      [call.key]: checkpoint_state,
    };
    if (!human_call_keys.has(call.key)) {
      human_calls.push(call);
      human_call_keys.add(call.key);
    }
    return pending_agent_result();
  }

  function Workflow(spec = {}, options = {}) {
    const value = spec && typeof spec === "object" && !Array.isArray(spec)
      ? spec
      : { name: spec };
    const metadata = normalize_metadata(value.metadata || options.metadata);
    const retry_option = value.retry === undefined ? options.retry : value.retry;
    const retry = retry_option === undefined || retry_option === null ? null : safe_json(retry_option);
    const name = String(value.name || value.command_name || value.workflow || options.name || "");
    const workflow_id = String(value.workflow_id || value.workflowId || options.workflow_id || options.workflowId || "");
    const script_path = String(first_defined(
      value.scriptPath,
      value.script_path,
      options.scriptPath,
      options.script_path,
    ) || "");
    const resume_from_run_id = String(first_defined(
      value.resumeFromRunId,
      value.resume_from_run_id,
      value.run_id,
      options.resumeFromRunId,
      options.resume_from_run_id,
      options.run_id,
    ) || "");
    const label = String(value.label || options.label || name || workflow_id || script_path || "workflow");
    const explicit_key = explicit_call_key(
      first_defined(value.key, value.callKey, value.call_key, options.key, options.callKey, options.call_key),
      "workflow",
    );
    const checkpoint = value.checkpoint === undefined && options.checkpoint === undefined
      ? ""
      : String(value.checkpoint === undefined ? options.checkpoint : value.checkpoint);
    const phase = String(value.phase || options.phase || "");
    const call = {
      name: name.replace(/^\/+/, ""),
      workflow_id,
      script_path,
      resume_from_run_id,
      args: safe_json(value.args === undefined ? options.args : value.args),
      label,
      checkpoint,
      phase,
      metadata,
      metadata_strings: stringify_metadata(metadata),
    };
    if (retry !== null) {
      call.retry = retry;
    }
    if (!call.name && !call.workflow_id && !call.script_path && !call.resume_from_run_id) {
      throw new Error("Workflow(...) requires name, workflow_id, scriptPath, or resumeFromRunId");
    }
    const base_key = explicit_key || workflow_child_call_key(call);
    const occurrence = workflow_call_occurrences.get(base_key) || 0;
    workflow_call_occurrences.set(base_key, occurrence + 1);
    call.key = explicit_key
      ? call_key_with_occurrence(base_key, occurrence)
      : (occurrence === 0 ? base_key : workflow_child_call_key(call, occurrence));
    if (Object.prototype.hasOwnProperty.call(completed_results, call.key)) {
      const completed = completed_results[call.key];
      if (completed_helper_result(completed)) {
        if (completed_helper_rejected(completed)) {
          return Promise.reject(completed_helper_error(completed));
        }
        return Promise.resolve(completed.value ?? null);
      }
      return Promise.resolve(completed);
    }
    if (!workflow_call_keys.has(call.key)) {
      workflow_calls.push(call);
      workflow_call_keys.add(call.key);
    }
    return pending_agent_result();
  }

  function slash(command_name, args_value = undefined, options = {}) {
    const value = command_name && typeof command_name === "object" && !Array.isArray(command_name)
      ? command_name
      : null;
    const option_source = value
      ? { ...value, ...(options && typeof options === "object" && !Array.isArray(options) ? options : {}) }
      : (options && typeof options === "object" && !Array.isArray(options) ? options : {});
    const name = normalize_command_name(
      value
        ? first_defined(value.commandName, value.command_name, value.name, value.workflow)
        : command_name,
    );
    if (!name) {
      throw new Error("slash(...) requires a command name");
    }
    const args = value && Object.prototype.hasOwnProperty.call(value, "args")
      ? value.args
      : args_value;
    const metadata = normalize_metadata(option_source.metadata);
    set_metadata_option(metadata, "workflow_invocation", "slash_command");
    set_metadata_option(metadata, "workflow_command_name", name);
    set_metadata_option(metadata, "slash_command", "/" + name);
    const label = String(first_defined(option_source.label, "command:" + name));
    return Workflow({
      name,
      args,
      label,
      checkpoint: first_defined(option_source.checkpoint, label),
      phase: String(option_source.phase || "Slash command"),
      metadata,
      key: first_defined(option_source.key, option_source.callKey, option_source.call_key),
      retry: option_source.retry,
    });
  }

  async function parallel(tasks, options = {}) {
    const values = Array.isArray(tasks) ? tasks : [];
    const rawConcurrency = Number(options.concurrency || options.maxConcurrency || 16);
    const concurrency = Math.max(1, Math.min(Number.isFinite(rawConcurrency) ? rawConcurrency : 16, 16));
    const fail_fast = options.failFast !== false && options.fail_fast !== false;
    const results = new Array(values.length);
    let next = 0;
    let pending = false;
    async function worker() {
      for (;;) {
        const index = next;
        next += 1;
        if (index >= values.length) {
          return;
        }
        const task = values[index];
        try {
          results[index] = typeof task === "function" ? await task() : await task;
        } catch (error) {
          if (is_workflow_pending(error)) {
            pending = true;
            continue;
          }
          if (!fail_fast) {
            results[index] = failed_parallel_result(error);
            continue;
          }
          throw error;
        }
      }
    }
    await Promise.all(Array.from({ length: Math.min(concurrency, values.length) }, worker));
    if (pending) {
      throw new WorkflowPending();
    }
    return results;
  }

  async function pipeline(items, ...steps) {
    let options = {};
    if (steps.length > 0) {
      const last = steps[steps.length - 1];
      if (last && typeof last === "object" && !Array.isArray(last)) {
        options = last;
        steps = steps.slice(0, -1);
      }
    }
    let current = (Array.isArray(items) ? items : []).map(item => ({ item, original: item }));
    for (const step of steps) {
      if (typeof step !== "function") {
        continue;
      }
      const runnable = current
        .filter(entry => entry.item !== null && entry.item !== undefined)
        .map((entry, index) => ({ ...entry, index }));
      const mapped = await parallel(
        runnable.map(entry => () => step(entry.item, entry.original, entry.index)),
        options,
      );
      const next = [];
      mapped.forEach((value, index) => {
        const source = runnable[index];
        const values = Array.isArray(value) ? value : [value];
        values
          .filter(item => item !== null && item !== undefined)
          .forEach(item => next.push({ item, original: source ? source.original : item }));
      });
      current = next;
    }
    return current.map(entry => entry.item);
  }

  async function checkpoint(name, data = {}) {
    const item = {
      name: String(name ?? ""),
      data: safe_json(data),
    };
    checkpoints.push(item);
    return data;
  }

  function artifact(kind, title, content, options = {}) {
    let payload = {};
    if (kind && typeof kind === "object" && !Array.isArray(kind)) {
      payload = kind;
    } else {
      payload = {
        kind,
        title,
        content,
        ...options,
      };
    }
    const item = {
      kind: String(payload.kind || "text"),
      title: String(payload.title || "Workflow artifact"),
      uri: payload.uri === undefined ? "" : String(payload.uri),
      content: payload.content === undefined ? "" : String(payload.content),
      node_key: payload.nodeKey === undefined ? String(payload.node_key || "") : String(payload.nodeKey),
      node_run_id: payload.nodeRunId === undefined ? String(payload.node_run_id || "") : String(payload.nodeRunId),
    };
    artifacts.push(item);
    return item;
  }

  function log(message) {
    console_api.log(message);
  }

  function phase(name) {
    checkpoints.push({
      name: String(name ?? ""),
      data: { type: "phase" },
    });
  }

  function state(key, value) {
    if (arguments.length === 0) {
      return safe_json(workflow_state);
    }
    if (key && typeof key === "object" && !Array.isArray(key)) {
      const next = normalize_state(key);
      for (const [name, item] of Object.entries(next)) {
        workflow_state[name] = item;
      }
      return safe_json(workflow_state);
    }
    const name = String(key ?? "").trim();
    if (!name) {
      return undefined;
    }
    if (arguments.length === 1) {
      return safe_json(workflow_state[name]);
    }
    if (value === undefined) {
      delete workflow_state[name];
      return undefined;
    }
    workflow_state[name] = safe_json(value);
    return safe_json(workflow_state[name]);
  }

  const context = {
    input: request.input || {},
    args: request.args ?? "",
    workflow: request.workflow || {},
    run: request.run || {},
    nodeRuns: request.node_runs || [],
    node_runs: request.node_runs || [],
    completedResults: safe_json(completed_results),
    completed_results: safe_json(completed_results),
    completedAgentResults: safe_json(completed_results),
    completed_agent_results: safe_json(completed_results),
    agent,
    room,
    tool,
    Tool: tool,
    Workflow,
    slash,
    slashCommand: slash,
    slash_command: slash,
    command: slash,
    parallel,
    pipeline,
    checkpoint,
    artifact,
    human,
    waitForUser: human,
    wait_for_user: human,
    confirm: human,
    log,
    phase,
    state,
    budget: {
      total: workflow_budget.total,
      used: workflow_budget.used,
      remaining: () => workflow_budget.remaining,
    },
    URL,
    console: console_api,
  };
  context.globalThis = context;
  context.global = context;

  const script = normalize_script(request.script);
  const wrapped = `(async () => {\n${script}\n})()`;
  const sandbox = vm.createContext(context, {
    codeGeneration: {
      strings: false,
      wasm: false,
    },
  });
  let value;
  let pending = false;
  let script_error = "";
  try {
    value = await vm.runInContext(wrapped, sandbox, {
      timeout: Number(request.timeout_ms || 1000),
      displayErrors: true,
    });
  } catch (error) {
    if (!is_workflow_pending(error)) {
      script_error = String(error && error.stack ? error.stack : error);
    } else {
      pending = true;
    }
  }

  process.stdout.write(
    JSON.stringify({
      ok: script_error === "",
      error: script_error,
      pending,
      value: safe_json(value),
      agent_calls: safe_json(agent_calls),
      workflow_calls: safe_json(workflow_calls),
      room_calls: safe_json(room_calls),
      tool_calls: safe_json(tool_calls),
      human_calls: safe_json(human_calls),
      checkpoints: safe_json(checkpoints),
      artifacts: safe_json(artifacts),
      logs: safe_json(logs),
      state: safe_json(workflow_state),
	  state_captured: true,
    }),
  );
}

main().catch((error) => {
  process.stdout.write(
    JSON.stringify({
      ok: false,
      error: String(error && error.stack ? error.stack : error),
    }),
  );
  process.exitCode = 1;
});
