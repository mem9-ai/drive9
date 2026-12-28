import { clientFetch, hasActiveLayerView, UnsupportedInLayerViewError, InvalidLayerViewRequestError } from "./view.js";
const MAX_RUNTIME_FRAME_BYTES = 1 << 20;
const RUNTIME_CANCEL_TIMEOUT_MS = 20_000;

export type RuntimeSandbox = "new" | "warm";

/** Where the command runs: the whole drive is at /workspace, and the command starts in /workspace/<root>. */
export interface RuntimeWorkspace {
  /** Drive9 directory such as "/repo". Defaults to "/". */
  root?: string;
  /** Selects one LayerFS view of the workspace. */
  layer_id?: string;
  /** Selects one read-only Published FS on the main view. */
  deps_fs_id?: string | undefined;
  read_only?: boolean;
}

/**
 * One command. Set `argv` to run it as-is, or `command` to run a shell command
 * line through `/bin/sh -c`. Drive9 never retries a request automatically.
 */
export interface ExecRequest {
  argv?: string[];
  command?: string;
  /** Relative to the root directory unless absolute. */
  cwd?: string;
  env?: Record<string, string>;
  workspace?: RuntimeWorkspace;
  timeout_ms?: number;
  /** Start in a new sandbox instead of reusing the warm one. */
  fresh?: boolean;
  /** Selects a sandbox provider (for example "agentcore"). */
  sandbox?: string | undefined;
}

export interface ExecStarted {
  executionId: string;
  /** Working directory inside the sandbox. */
  cwd: string;
  /** "warm" when the previous command's sandbox was reused. */
  sandbox: RuntimeSandbox | "";
}

export interface ExecOptions {
  signal?: AbortSignal;
  /** The entrypoint has started. The user's command may still fail to launch. */
  onStarted?: (event: ExecStarted) => void | Promise<void>;
  onStdout?: (chunk: Uint8Array) => void | Promise<void>;
  onStderr?: (chunk: Uint8Array) => void | Promise<void>;
}

export interface ExecResult {
  executionId: string;
  exitCode: number;
  durationMs: number;
  sandbox: RuntimeSandbox | "";
}

export interface RuntimeCapabilities {
  version: number;
  provider: string;
  /** Only files under workspace_path persist. */
  persistence: string;
  workspace_path: string;
  user: string;
  streaming: boolean;
  cancel: boolean;
  heartbeat_ms: number;
  default_timeout_ms: number;
  max_timeout_ms: number;
  max_output_bytes: number;
  max_active_per_tenant: number;
  warm_sandbox_idle_ms: number;
}

export class RuntimeExecutionError extends Error {
  readonly executionId: string;
  readonly code: string;

  constructor(code: string, message: string, executionId = "", options?: ErrorOptions) {
    super(message || `runtime execution failed: ${code}`, options);
    this.name = "RuntimeExecutionError";
    this.code = code;
    this.executionId = executionId;
  }
}

export class RuntimeStartError extends RuntimeExecutionError {
  /** HTTP rejection status. Undefined for local validation and NDJSON error frames. */
  readonly statusCode?: number;

  constructor(code: string, message: string, executionId = "", options?: ErrorOptions & { statusCode?: number }) {
    super(code, message, executionId, options);
    this.name = "RuntimeStartError";
    this.statusCode = options?.statusCode;
  }
}

export class RuntimeTimeoutError extends RuntimeExecutionError {
  constructor(message: string, executionId: string) {
    super("timed_out", message, executionId);
    this.name = "RuntimeTimeoutError";
  }
}

export class RuntimeCanceledError extends RuntimeExecutionError {
  constructor(message: string, executionId: string) {
    super("canceled", message, executionId);
    this.name = "RuntimeCanceledError";
  }
}

/** The owner or server is at its concurrency limit; nothing started. Safe to retry. */
export class RuntimeBusyError extends Error {
  readonly retryAfterMs: number;

  constructor(message: string, retryAfterMs: number) {
    super(message);
    this.name = "RuntimeBusyError";
    this.retryAfterMs = retryAfterMs;
  }
}

/** The server does not offer remote exec. */
export class RuntimeNotEnabledError extends Error {
  constructor() {
    super("remote exec is not enabled on this server");
    this.name = "RuntimeNotEnabledError";
  }
}

export function isRuntimeBusy(error: unknown): boolean {
  return error instanceof RuntimeBusyError;
}

export class RuntimeOutcomeUnknownError extends Error {
  readonly executionId: string;
  override readonly cause: unknown;

  constructor(message: string, executionId = "", cause?: unknown) {
    super(message, { cause });
    this.name = "RuntimeOutcomeUnknownError";
    this.executionId = executionId;
    this.cause = cause;
  }
}

export function isRuntimeOutcomeUnknown(error: unknown): boolean {
  return error instanceof RuntimeOutcomeUnknownError;
}

interface RuntimeClient {
  readonly baseUrl: string;
  authHeaders(init?: Record<string, string>): Record<string, string>;
}

interface WireFrame {
  type?: unknown;
  execution_id?: unknown;
  cwd?: unknown;
  sandbox?: unknown;
  data_base64?: unknown;
  exit_code?: unknown;
  duration_ms?: unknown;
  error_code?: unknown;
  message?: unknown;
}

export async function exec(client: RuntimeClient, input: ExecRequest, options: ExecOptions = {}): Promise<ExecResult> {
  const { command, argv, cwd, env, timeout_ms, fresh, sandbox: provider, workspace = {}, ...extra } = input;
  if (command !== undefined && argv !== undefined) {
    throw new RuntimeStartError("invalid_request", "set either argv or command, not both");
  }
  const resolvedArgv = command !== undefined ? ["/bin/sh", "-c", command] : argv;
  if (!resolvedArgv || resolvedArgv.length === 0) {
    throw new RuntimeStartError("invalid_request", "a command is required");
  }
  if (!isObject(workspace)) {
    throw new RuntimeStartError("invalid_request", "workspace must be an object");
  }
  if ("deps_layer_id" in input || "deps_layer_id" in workspace) {
    throw new RuntimeStartError("invalid_request", "deps_layer_id is no longer supported; use workspace.deps_fs_id");
  }
  // Snapshot each field once so getters and custom toJSON cannot change the validated selection.
  const { root, layer_id, deps_fs_id, read_only, ...workspaceExtra } = workspace;
  // Go's JSON decoder folds case, but only the exact field participates in dependency admission.
  const depsKey = /^deps_fs_id$/iu;
  if (Object.keys(extra).some(key => /^workspace$/iu.test(key) || (key !== "deps_fs_id" && depsKey.test(key))) ||
      Object.keys(workspaceExtra).some(key => depsKey.test(key))) {
    throw new RuntimeStartError("invalid_request", "use the exact lowercase field workspace.deps_fs_id");
  }
  if (provider !== undefined && (typeof provider !== "string" || !provider || provider.trim() !== provider || provider.startsWith("-"))) {
    throw new RuntimeStartError("invalid_request", "sandbox must be a non-empty provider name");
  }
  if (deps_fs_id !== undefined) {
    if (typeof deps_fs_id !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(deps_fs_id)) {
      throw new RuntimeStartError("invalid_request", "workspace.deps_fs_id must be a valid Published FS ID");
    }
    if (hasActiveLayerView(client) || (layer_id !== undefined && layer_id !== "") ||
        Object.keys(workspaceExtra).some(key => /^layer_id$/iu.test(key))) {
      throw new RuntimeStartError("invalid_request", "workspace.deps_fs_id requires the main view and cannot be combined with layer_id");
    }
  }
  // Keep extra fields for server validation, including misspelled constraints.
  const body = {
    ...extra, toJSON: undefined, argv: resolvedArgv, cwd, env, timeout_ms, fresh, sandbox: provider,
    workspace: { ...workspaceExtra, toJSON: undefined, root, layer_id, deps_fs_id, read_only },
  };
  const endpoint = `${client.baseUrl}/v1/runtime/exec`;
  let response: Response;
  try {
    response = await clientFetch(client, endpoint, {
      method: "POST",
      headers: client.authHeaders({ "Content-Type": "application/json", Accept: "application/x-ndjson" }),
      body: JSON.stringify(body),
      signal: options.signal,
      redirect: "error",
    });
  } catch (error) {
    if (error instanceof UnsupportedInLayerViewError || error instanceof InvalidLayerViewRequestError) throw error;
    throw unknownOutcome("runtime request ended before a terminal frame", "", error);
  }
  if (!response.ok) {
    const depsResponse = deps_fs_id !== undefined && !response.redirected && response.url === new URL(endpoint).href;
    if (response.status === 404 && !depsResponse) throw new RuntimeNotEnabledError();
    const failure = await readRuntimeError(response, depsResponse && (response.status === 404 || response.status === 503));
    if (response.status === 404 && (failure.code !== "PUBLISHED_FS_NOT_FOUND" || !failure.message)) {
      throw new RuntimeNotEnabledError();
    }
    const depsUnavailable = depsResponse && response.status === 503 && failure.code === "PUBLISHED_FS_UNAVAILABLE" && failure.message !== "";
    // A gateway error after forwarding a request cannot prove rejection.
    if (!depsUnavailable && (response.status < 400 || response.status >= 500 || response.status === 408)) {
      throw unknownOutcome(failure.message || `HTTP ${response.status}`);
    }
    if (response.status === 429) {
      const seconds = Number.parseInt(response.headers.get("retry-after") ?? "", 10);
      throw new RuntimeBusyError(failure.message || "too many commands are running", (Number.isFinite(seconds) && seconds > 0 ? seconds : 5) * 1000);
    }
    throw new RuntimeStartError(failure.code || "http_error", failure.message || `HTTP ${response.status}`, "", {
      statusCode: response.status,
    });
  }
  const contentType = response.headers.get("content-type")?.split(";", 1)[0].trim();
  if (contentType !== "application/x-ndjson" || !response.body) {
    throw unknownOutcome(`unexpected runtime response content type ${JSON.stringify(contentType || "")}`);
  }

  let executionId = "";
  let sawOutput = false;
  let sandbox: RuntimeSandbox | "" = "";
  try {
    for await (const line of runtimeLines(response.body, options.signal)) {
      // JS trim treats U+FEFF as whitespace, unlike Go's bytes.TrimSpace.
      if (line.trim() === "" && !line.includes("\uFEFF")) continue;
      const wire = parseWireFrame(line);
      const kind = requiredString(wire.type, "frame type");
      validateFrame(wire, kind, executionId);
      if (kind === "heartbeat") continue;
      if (kind === "started") {
        executionId = wire.execution_id as string;
        sandbox = (wire.sandbox ?? "") as RuntimeSandbox | "";
        try {
          await options.onStarted?.({ executionId, cwd: (wire.cwd ?? "") as string, sandbox });
        } catch (error) {
          await cancelAfterLostObservation(client, executionId);
          throw unknownOutcome("runtime started callback failed", executionId, error);
        }
        continue;
      }
      if (kind === "stdout" || kind === "stderr") {
        sawOutput = true;
        const data = decodeBase64(wire.data_base64 as string);
        try {
          if (kind === "stdout") await options.onStdout?.(data);
          else await options.onStderr?.(data);
        } catch (error) {
          await cancelAfterLostObservation(client, executionId);
          throw unknownOutcome(`runtime ${kind} callback failed`, executionId, error);
        }
        continue;
      }
      if (kind === "exit") {
        return {
          executionId,
          exitCode: wire.exit_code as number,
          durationMs: wire.duration_ms as number,
          sandbox,
        };
      }
      if (kind === "error") {
        const error = terminalError(wire, executionId !== "", sawOutput);
        // An explicit outcome_unknown is terminal. Only a contradiction needs cleanup.
        if (executionId && options.signal?.aborted && wire.error_code !== "outcome_unknown" &&
            error instanceof RuntimeOutcomeUnknownError) {
          await cancelAfterLostObservation(client, executionId);
        }
        throw error;
      }
    }
  } catch (error) {
    if (error instanceof RuntimeExecutionError || error instanceof RuntimeOutcomeUnknownError) throw error;
    if (options.signal?.aborted && executionId) {
      if (error instanceof RuntimeReadError) throw await runtimeAbortError(client, executionId, error.cause);
      // A cancel ACK cannot resolve a protocol violation already observed in buffered data.
      await cancelAfterLostObservation(client, executionId);
    }
    const cause = error instanceof RuntimeReadError ? error.cause : error;
    throw unknownOutcome("runtime stream ended without a valid terminal frame", executionId, cause);
  }
  if (options.signal?.aborted && executionId) {
    throw await runtimeAbortError(client, executionId, options.signal.reason);
  }
  throw unknownOutcome("runtime stream ended without a terminal frame", executionId);
}

export async function getRuntimeCapabilities(client: RuntimeClient, signal?: AbortSignal): Promise<RuntimeCapabilities> {
  const response = await clientFetch(client, `${client.baseUrl}/v1/runtime/capabilities`, {
    headers: client.authHeaders(),
    signal,
    redirect: "error",
  });
  if (response.status === 404) throw new RuntimeNotEnabledError();
  if (!response.ok) {
    const failure = await readRuntimeError(response);
    throw new RuntimeExecutionError(failure.code || "http_error", failure.message || `HTTP ${response.status}`);
  }
  const value = await readRuntimeJSON(response);
  if (!isObject(value)) throw new Error("runtime capabilities must be an object");
  // Capabilities may grow; unknown fields are ignored.
  const capabilities = value as unknown as RuntimeCapabilities;
  if (typeof capabilities.version !== "number" || capabilities.version < 2 || capabilities.streaming !== true) {
    throw new Error("server runtime is too old for this client; upgrade the server");
  }
  return capabilities;
}

export async function cancelRuntimeExecution(client: RuntimeClient, executionId: string, signal?: AbortSignal): Promise<void> {
  if (!validExecutionId(executionId)) throw new Error("invalid runtime execution id");
  let response: Response;
  try {
    response = await clientFetch(client, `${client.baseUrl}/v1/runtime/executions/${encodeURIComponent(executionId)}/cancel`, {
      method: "POST",
      headers: client.authHeaders(),
      signal,
      redirect: "error",
    });
  } catch (error) {
    if (error instanceof UnsupportedInLayerViewError || error instanceof InvalidLayerViewRequestError) throw error;
    throw unknownOutcome("runtime cancellation outcome is unknown", executionId, error);
  }
  if (!response.ok) {
    const failure = await readRuntimeError(response);
    if (failure.code === "outcome_unknown") {
      throw unknownOutcome("runtime cancellation outcome is unknown", executionId);
    }
    throw new RuntimeExecutionError(failure.code || "http_error", failure.message || `HTTP ${response.status}`, executionId);
  }
  const body = await readRuntimeJSON(response);
  if (!isObject(body) || body.canceled !== true || Object.keys(body).some((key) => key !== "canceled")) {
    throw unknownOutcome("server did not confirm runtime cancellation", executionId);
  }
}

function terminalError(wire: WireFrame, started: boolean, sawOutput: boolean): Error {
  const executionId = wire.execution_id === undefined ? "" : wire.execution_id as string;
  const code = wire.error_code as string;
  const message = wire.message as string;
  if (code === "invalid_request" || code === "unavailable" || code === "start_failed") {
    // AgentCore can confirm start_failed after its entrypoint starts, before user argv runs.
    if (started && (code !== "start_failed" || sawOutput)) {
      return unknownOutcome(message, executionId, new RuntimeExecutionError(code, message, executionId));
    }
    return new RuntimeStartError(code, message, executionId);
  }
  if (code === "timed_out") return new RuntimeTimeoutError(message, executionId);
  if (code === "canceled") return new RuntimeCanceledError(message, executionId);
  if (code === "outcome_unknown") {
    return unknownOutcome(message, executionId, new RuntimeExecutionError(code, message, executionId));
  }
  return new RuntimeExecutionError(code, message, executionId);
}

function validateFrame(wire: WireFrame, kind: string, executionId: string): void {
  if ((wire.cwd !== undefined && typeof wire.cwd !== "string") ||
      (wire.sandbox !== undefined && typeof wire.sandbox !== "string") ||
      ((kind === "started" || kind === "error") && wire.sandbox !== undefined && wire.sandbox !== "new" && wire.sandbox !== "warm")) {
    throw new Error(`invalid runtime ${kind} metadata`);
  }
  if (kind === "heartbeat") {
    if (hasOutputOrTerminalFields(wire) || wire.cwd !== undefined || wire.sandbox !== undefined ||
        (wire.execution_id !== undefined && (executionId ? wire.execution_id !== executionId : !validExecutionId(wire.execution_id)))) {
      throw new Error("invalid runtime heartbeat frame");
    }
    return;
  }
  if (kind === "started") {
    if (executionId || !validExecutionId(wire.execution_id) || hasOutputOrTerminalFields(wire)) {
      throw new Error("invalid runtime started frame");
    }
    return;
  }
  if (kind === "stdout" || kind === "stderr") {
    if (!executionId || wire.execution_id !== executionId || !nonemptyString(wire.data_base64) ||
        wire.exit_code !== undefined || wire.duration_ms !== undefined || wire.error_code !== undefined || wire.message !== undefined) {
      throw new Error("invalid runtime output frame");
    }
    return;
  }
  if (kind === "exit") {
    if (!executionId || wire.execution_id !== executionId || !Number.isSafeInteger(wire.exit_code) ||
        (wire.exit_code as number) < 0 || (wire.exit_code as number) > 255 || !Number.isSafeInteger(wire.duration_ms) ||
        (wire.duration_ms as number) < 0 || wire.data_base64 !== undefined ||
        wire.error_code !== undefined || wire.message !== undefined) {
      throw new Error("invalid runtime exit frame");
    }
    return;
  }
  if (kind === "error") {
    const id = wire.execution_id === undefined ? "" : requiredString(wire.execution_id, "execution id");
    if ((executionId && id !== executionId) || (!executionId && id && !validExecutionId(id)) ||
        !nonemptyString(wire.error_code) || !nonemptyString(wire.message) || wire.data_base64 !== undefined ||
        wire.exit_code !== undefined || wire.duration_ms !== undefined) {
      throw new Error("invalid runtime error frame");
    }
    return;
  }
  throw new Error(`unknown runtime frame type ${JSON.stringify(kind)}`);
}

async function cancelAfterLostObservation(client: RuntimeClient, executionId: string): Promise<void> {
  if (!executionId) return;
  try {
    await cancelRuntimeExecution(client, executionId, AbortSignal.timeout(RUNTIME_CANCEL_TIMEOUT_MS));
  } catch {
    // Cleanup cannot replace the original observation failure.
  }
}

async function runtimeAbortError(client: RuntimeClient, executionId: string, cause: unknown): Promise<Error> {
  try {
    await cancelRuntimeExecution(client, executionId, AbortSignal.timeout(RUNTIME_CANCEL_TIMEOUT_MS));
    return new RuntimeCanceledError("the command was canceled", executionId);
  } catch (cancelError) {
    return unknownOutcome("runtime cancellation outcome is unknown", executionId, new AggregateError([cause, cancelError]));
  }
}

class RuntimeReadError extends Error {}

async function* runtimeLines(stream: ReadableStream<Uint8Array>, signal?: AbortSignal): AsyncGenerator<string> {
  const reader = stream.getReader();
  let pending: Uint8Array = new Uint8Array(0);
  let complete = false;
  try {
    while (true) {
      const { value, done } = await readRuntimeChunk(reader, signal).catch(cause => {
        throw new RuntimeReadError("runtime stream read failed", { cause });
      });
      if (done) {
        complete = true;
        break;
      }
      if (!value) continue;
      pending = concatBytes(pending, value);
      while (true) {
        const newline = pending.indexOf(10);
        if (newline < 0) break;
        if (newline > MAX_RUNTIME_FRAME_BYTES) throw new Error(`runtime frame exceeds ${MAX_RUNTIME_FRAME_BYTES} bytes`);
        yield new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(pending.subarray(0, newline));
        pending = pending.slice(newline + 1);
      }
      if (pending.byteLength > MAX_RUNTIME_FRAME_BYTES) throw new Error(`runtime frame exceeds ${MAX_RUNTIME_FRAME_BYTES} bytes`);
    }
    if (pending.byteLength > 0) {
      yield new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(pending);
    }
  } finally {
    if (!complete) void reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

function readRuntimeChunk(reader: ReadableStreamDefaultReader<Uint8Array>, signal?: AbortSignal): Promise<ReadableStreamReadResult<Uint8Array>> {
  if (!signal) return reader.read();
  if (signal.aborted) return Promise.reject(signal.reason ?? new Error("runtime observation aborted"));
  return new Promise((resolve, reject) => {
    const onAbort = () => reject(signal.reason ?? new Error("runtime observation aborted"));
    signal.addEventListener("abort", onAbort, { once: true });
    reader.read().then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

function concatBytes(left: Uint8Array, right: Uint8Array): Uint8Array {
  if (left.byteLength === 0) return right.slice();
  const joined = new Uint8Array(left.byteLength + right.byteLength);
  joined.set(left);
  joined.set(right, left.byteLength);
  return joined;
}

// A repeated top-level name is evidence even when its value or the rest of
// the object is truncated. Skip quoted values and nested objects/arrays.
function hasDuplicateRuntimeKeys(text: string): boolean {
  const start = text.search(/[^ \t\r\n]/);
  if (text[start] !== "{") return false;
  const keys = new Set<string>();
  let depth = 1;
  let separator = start;
  for (let i = start + 1; i < text.length; i++) {
    if (separator >= 0 && text[i] !== '"') {
      if (" \t\r\n".includes(text[i])) continue;
      return false;
    }
    switch (text[i]) {
      case '"': {
        const quote = i;
        while (++i < text.length && text[i] !== '"') {
          if (text[i] === "\\") i++;
        }
        if (separator >= 0) {
          const key: string = JSON.parse(text.slice(quote, i + 1));
          if (keys.has(key)) {
            // Match Go's token decoder: an earlier syntax error takes precedence.
            JSON.parse(text.slice(0, separator) + "}");
            return true;
          }
          keys.add(key);
          separator = -1;
        }
        break;
      }
      case "{": case "[": depth++; break;
      case "}": case "]":
        if (--depth === 0) return false;
        break;
      case ",":
        if (depth === 1) separator = i;
        break;
    }
  }
  return false;
}

function parseWireFrame(line: string): WireFrame {
  const parsed = JSON.parse(line) as unknown;
  if (!isObject(parsed)) throw new Error("runtime frame must be an object");
  if (hasDuplicateRuntimeKeys(line)) throw new Error("duplicate runtime response field");
  rejectUnknownFields(parsed, new Set(["type", "execution_id", "cwd", "sandbox", "data_base64", "exit_code", "duration_ms", "error_code", "message"]), "runtime frame");
  return parsed as WireFrame;
}

function decodeBase64(value: string): Uint8Array {
  if (value === "" || value.length % 4 !== 0 || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    throw new Error("invalid runtime output encoding");
  }
  const decoded = Buffer.from(value, "base64");
  if (decoded.toString("base64") !== value) throw new Error("invalid runtime output encoding");
  return new Uint8Array(decoded);
}

function hasOutputOrTerminalFields(frame: WireFrame): boolean {
  return frame.data_base64 !== undefined || frame.exit_code !== undefined || frame.duration_ms !== undefined ||
    frame.error_code !== undefined || frame.message !== undefined;
}

function requiredString(value: unknown, name: string): string {
  if (typeof value !== "string" || value === "") throw new Error(`invalid ${name}`);
  return value;
}

function nonemptyString(value: unknown): value is string {
  return typeof value === "string" && value !== "";
}

function validExecutionId(value: unknown): value is string {
  return typeof value === "string" && value.length >= 8 && value.length <= 80 && /^[A-Za-z0-9_-]+$/.test(value);
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function rejectUnknownFields(value: Record<string, unknown>, allowed: Set<string>, name: string): void {
  for (const key of Object.keys(value)) {
    if (!allowed.has(key)) throw new Error(`unknown ${name} field ${key}`);
  }
}

async function readRuntimeJSON(response: Response, checkDuplicates = false): Promise<unknown> {
  if (!response.body) throw new Error("runtime response body is missing");
  const reader = response.body.getReader();
  let bytes: Uint8Array<ArrayBufferLike> = new Uint8Array(0);
  let complete = false;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        complete = true;
        break;
      }
      if (!value) continue;
      if (bytes.byteLength + value.byteLength > MAX_RUNTIME_FRAME_BYTES) {
        throw new Error(`runtime response exceeds ${MAX_RUNTIME_FRAME_BYTES} bytes`);
      }
      bytes = concatBytes(bytes, value);
    }
  } finally {
    if (!complete) void reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
  // Lossy decoding may reveal ambiguity, but only strict decoding can prove rejection.
  if (checkDuplicates && hasDuplicateRuntimeKeys(new TextDecoder("utf-8", { ignoreBOM: true }).decode(bytes))) {
    throw unknownOutcome("duplicate dependency response field");
  }
  return JSON.parse(new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes)) as unknown;
}

async function readRuntimeError(response: Response, checkDuplicates = false): Promise<{ code: string; message: string }> {
  try {
    const value = await readRuntimeJSON(response, checkDuplicates);
    if (isObject(value)) {
      return {
        code: typeof value.code === "string" ? value.code : "",
        message: typeof value.error === "string" ? value.error : "",
      };
    }
  } catch (error) {
    if (error instanceof RuntimeOutcomeUnknownError) throw error;
    // Return the bounded generic status below.
  }
  return { code: "", message: `HTTP ${response.status}` };
}

function unknownOutcome(message: string, executionId = "", cause?: unknown): RuntimeOutcomeUnknownError {
  return new RuntimeOutcomeUnknownError(message, executionId, cause);
}
