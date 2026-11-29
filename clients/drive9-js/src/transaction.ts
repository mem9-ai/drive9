import type { Client } from "./client.js";
import { ConflictError, Drive9Error, StatusError } from "./error.js";
import type { LayerCreateRequest, LayerDeleteResult, LayerInfo, LayerMergeResult } from "./models.js";
import {
  InvalidLayerViewRequestError,
  type ClientTxGate,
  getClientTxGate,
  hasActiveLayerView,
  parseCanonicalBaseOrigin,
  setClientTxGate,
  setClientViewBinding,
  validateLayerId,
} from "./view.js";

export const DefaultTransactionTTLSeconds = 300;
export const MaxTransactionTTLSeconds = 3600;
export const DefaultTransactionCleanupTimeoutMs = 15_000;
export const MaxTransactionCleanupTimeoutMs = 300_000;

export type TransactionStage = "callback" | "inflight" | "merge";

export interface TransactionOptions {
  baseRootPath?: string;
  name?: string;
  tags?: Record<string, string>;
  actorId?: string;
  /** Crash-safety expiry in seconds (safe integer in 1..3600). Defaults to 300; 0/NaN/Infinity/negatives rejected. */
  ttlSeconds?: number;
  /** Preserve the Layer (skip deleteLayer) when mergeLayer fails with 409 MERGE_CONFLICT. */
  keepOnConflict?: boolean;
  /** Cancels CreateLayer, in-callback tx operations, and MergeLayer. */
  signal?: AbortSignal;
  /** Independent timeout in ms (safe integer in 1..300000) for best-effort deleteLayer cleanup. Defaults to 15000. */
  cleanupTimeoutMs?: number;
  /** Invoked whenever best-effort deleteLayer cleanup fails on an abort path. */
  onCleanupError?: (layerId: string, cleanupError: unknown) => void;
}

export interface TransactionResult<T = void> {
  value: T;
  layerId: string;
  status: string;
  appliedPaths: number;
}

export class TransactionClosedError extends Drive9Error {
  constructor(message = "transaction client is closed") {
    super(message);
    this.name = "TransactionClosedError";
  }
}

export class TransactionPendingIOError extends Drive9Error {
  constructor(message = "transaction callback returned with in-flight operations on tx") {
    super(message);
    this.name = "TransactionPendingIOError";
  }
}

export class TransactionAbortedError extends Drive9Error {
  readonly layerId: string;
  readonly stage: TransactionStage;
  readonly preserved: boolean;
  override readonly cause: unknown;
  readonly cleanupError?: unknown;
  readonly cleanupHookError?: unknown;

  constructor(
    layerId: string,
    stage: TransactionStage,
    preserved: boolean,
    cause: unknown,
    cleanupError?: unknown,
    cleanupHookError?: unknown
  ) {
    const causeMsg = cause instanceof Error ? cause.message : String(cause);
    let msg = `transaction ${layerId} aborted at ${stage}: ${causeMsg}`;
    if (preserved) {
      msg += " (layer preserved on conflict)";
    }
    if (cleanupError !== undefined) {
      const cMsg = cleanupError instanceof Error ? cleanupError.message : String(cleanupError);
      if (cleanupHookError !== undefined) {
        const hMsg = cleanupHookError instanceof Error ? cleanupHookError.message : String(cleanupHookError);
        msg += ` (cleanup failed: ${cMsg}; onCleanupError failed: ${hMsg})`;
      } else {
        msg += ` (cleanup failed: ${cMsg})`;
      }
    }
    super(msg, { cause });
    this.name = "TransactionAbortedError";
    this.layerId = layerId;
    this.stage = stage;
    this.preserved = preserved;
    this.cause = cause;
    this.cleanupError = cleanupError;
    this.cleanupHookError = cleanupHookError;
  }
}

export class TransactionOutcomeUnknownError extends Drive9Error {
  readonly layerId: string;
  override readonly cause: unknown;

  constructor(layerId: string, cause: unknown) {
    const causeMsg = cause instanceof Error ? cause.message : String(cause);
    super(`transaction ${layerId} commit outcome unknown: ${causeMsg}`, { cause });
    this.name = "TransactionOutcomeUnknownError";
    this.layerId = layerId;
    this.cause = cause;
  }
}

export function isTransactionOutcomeUnknown(error: unknown): error is TransactionOutcomeUnknownError {
  return error instanceof TransactionOutcomeUnknownError;
}

export function isTransactionAborted(error: unknown): error is TransactionAbortedError {
  return error instanceof TransactionAbortedError;
}

export function isMergeConflict(error: unknown): boolean {
  let cur: unknown = error;
  while (cur !== undefined && cur !== null) {
    if (cur instanceof StatusError && cur.statusCode === 409 && cur.code === "MERGE_CONFLICT") {
      return true;
    }
    if (cur instanceof Error && "cause" in cur && cur.cause !== cur) {
      cur = cur.cause;
      continue;
    }
    break;
  }
  return false;
}

const UNCONDITIONAL_PRECOMMIT_STATUSES = new Set([
  400, 401, 402, 403, 405, 409, 413, 415, 422, 429,
]);

const SYNC_NON_NETWORK_METHODS = new Set([
  "viewBinding",
  "baseURL",
  "fsUrl",
  "vaultUrl",
  "authHeaders",
  "cachedSmallFileThreshold",
  "setActor",
  "withSmallFileThreshold",
]);

const STREAM_RETURNING_METHODS = new Set([
  "readStream",
  "readStreamRange",
  "archive",
]);

const RESPONSE_RETURNING_METHODS = new Set([
  "rawPost",
  "rawDelete",
]);

class ManagedTxGate implements ClientTxGate {
  private closed = false;
  private inflight = 0;
  private readonly controller = new AbortController();
  private readonly cleanupOuterListener?: () => void;

  constructor(outerSignal?: AbortSignal) {
    if (outerSignal) {
      if (outerSignal.aborted) {
        this.controller.abort(outerSignal.reason);
      } else {
        const onAbort = () => this.controller.abort(outerSignal.reason);
        outerSignal.addEventListener("abort", onAbort, { once: true });
        this.cleanupOuterListener = () => outerSignal.removeEventListener("abort", onAbort);
      }
    }
  }

  get signal(): AbortSignal {
    return this.controller.signal;
  }

  isClosed(): boolean {
    return this.closed;
  }

  createClosedError(): Drive9Error {
    return new TransactionClosedError();
  }

  acquire(): () => void {
    if (this.closed) {
      throw new TransactionClosedError();
    }
    this.inflight++;
    let released = false;
    return () => {
      if (!released) {
        released = true;
        this.inflight--;
      }
    };
  }

  seal(): number {
    this.closed = true;
    const rem = this.inflight;
    this.cleanupOuterListener?.();
    if (!this.controller.signal.aborted) {
      this.controller.abort(new TransactionClosedError());
    }
    return rem;
  }
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function parseSingleJSONObject(rawText: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(rawText);
  if (!isPlainObject(parsed)) {
    throw new Drive9Error("expected JSON object response");
  }
  return parsed;
}

function parseStatusErrorFromText(statusCode: number, rawText: string): StatusError {
  let message = `HTTP ${statusCode}`;
  let serverRevision: number | undefined;
  let code: string | undefined;
  try {
    const parsed = JSON.parse(rawText) as Record<string, unknown>;
    if (isPlainObject(parsed)) {
      if (typeof parsed.error === "string" && parsed.error) {
        message = parsed.error;
      } else if (typeof parsed.message === "string" && parsed.message) {
        message = parsed.message;
      } else if (isPlainObject(parsed.error)) {
        if (typeof parsed.error.message === "string" && parsed.error.message) {
          message = parsed.error.message;
        }
        if (typeof parsed.error.code === "string" && parsed.error.code) {
          code = parsed.error.code;
        }
      }
      if (typeof parsed.code === "string" && parsed.code) {
        code = parsed.code;
      }
      if (typeof parsed.server_revision === "number") {
        serverRevision = parsed.server_revision;
      }
    }
  } catch {
    if (rawText) {
      message = `HTTP ${statusCode}: ${rawText}`;
    }
  }
  if (statusCode === 409) {
    return new ConflictError(message, statusCode, serverRevision, code);
  }
  return new StatusError(message, statusCode, code);
}

function isRedirectStatus(status: number): boolean {
  return status >= 300 && status < 400;
}

function abortReasonOf(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException("The operation was aborted.", "AbortError");
}

function wrapTrackedReadableStream(
  inner: ReadableStream<Uint8Array>,
  txSignal: AbortSignal,
  release: () => void
): ReadableStream<Uint8Array> {
  const reader = inner.getReader();
  let settled = false;
  const finish = () => {
    if (!settled) {
      settled = true;
      txSignal.removeEventListener("abort", onAbort);
      release();
    }
  };
  const onAbort = () => {
    const reason = abortReasonOf(txSignal);
    finish();
    void reader.cancel(reason).catch(() => {});
  };
  const stream = new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        if (txSignal.aborted) {
          const reason = abortReasonOf(txSignal);
          finish();
          throw reason;
        }
        try {
          const { done, value } = await reader.read();
          if (txSignal.aborted) {
            const reason = abortReasonOf(txSignal);
            finish();
            throw reason;
          }
          if (done) {
            finish();
            controller.close();
            return;
          }
          controller.enqueue(value);
        } catch (err) {
          finish();
          throw err;
        }
      },
      async cancel(reason) {
        try {
          await reader.cancel(reason);
        } catch (err) {
          if (!txSignal.aborted) {
            throw err;
          }
        } finally {
          finish();
        }
      },
    },
    { highWaterMark: 0 }
  );
  if (txSignal.aborted) {
    onAbort();
  } else {
    txSignal.addEventListener("abort", onAbort, { once: true });
  }
  return stream;
}

function wrapTrackedResponse(resp: Response, txSignal: AbortSignal, release: () => void): Response {
  if (
    !resp.body ||
    resp.bodyUsed ||
    resp.status === 204 ||
    resp.status === 205 ||
    resp.status === 304
  ) {
    release();
    return resp;
  }
  const trackedBody = wrapTrackedReadableStream(resp.body, txSignal, release);
  return new Response(trackedBody, {
    status: resp.status,
    statusText: resp.statusText,
    headers: resp.headers,
  });
}

function createManagedTransactionClient(
  rawTx: Client,
  layerId: string,
  baseOrigin: URL,
  gate: ManagedTxGate
): Client {
  const binding = { layerId, fence: 0, baseOrigin, txManaged: true };
  setClientViewBinding(rawTx, binding);
  setClientTxGate(rawTx, gate);

  const proxy = new Proxy(rawTx, {
    get(target, prop, receiver) {
      if (prop === "withView") {
        return () => {
          throw new InvalidLayerViewRequestError("transaction client cannot rebind views");
        };
      }
      if (prop === "transaction") {
        return async () => {
          throw new InvalidLayerViewRequestError(
            "nested layer transactions are not supported; call transaction on a main-bound client"
          );
        };
      }
      if (prop === "warm") {
        return async () => {
          if (gate.isClosed()) {
            return;
          }
          const release = gate.acquire();
          try {
            await target.warm();
          } finally {
            release();
          }
        };
      }
      if (prop === "newStreamWriter") {
        return (...args: Parameters<Client["newStreamWriter"]>) => target.newStreamWriter(...args);
      }

      const value = Reflect.get(target, prop, receiver);
      if (typeof value !== "function") {
        return value;
      }
      if (typeof prop === "string" && SYNC_NON_NETWORK_METHODS.has(prop)) {
        return (...args: unknown[]) => {
          const out = (value as (...a: unknown[]) => unknown).apply(target, args);
          return out === target ? proxy : out;
        };
      }
      if (typeof prop === "string" && STREAM_RETURNING_METHODS.has(prop)) {
        return async (...args: unknown[]) => {
          const release = gate.acquire();
          try {
            const stream = (await (value as (...a: unknown[]) => Promise<ReadableStream<Uint8Array>>).apply(
              target,
              args
            )) as ReadableStream<Uint8Array>;
            return wrapTrackedReadableStream(stream, gate.signal, release);
          } catch (err) {
            release();
            throw err;
          }
        };
      }
      if (typeof prop === "string" && RESPONSE_RETURNING_METHODS.has(prop)) {
        return async (...args: unknown[]) => {
          const release = gate.acquire();
          try {
            const resp = (await (value as (...a: unknown[]) => Promise<Response>).apply(
              target,
              args
            )) as Response;
            return wrapTrackedResponse(resp, gate.signal, release);
          } catch (err) {
            release();
            throw err;
          }
        };
      }
      return async (...args: unknown[]) => {
        const release = gate.acquire();
        try {
          const out = await (value as (...a: unknown[]) => unknown).apply(target, args);
          return out === target ? proxy : out;
        } finally {
          release();
        }
      };
    },
  });

  setClientViewBinding(proxy, binding);
  setClientTxGate(proxy, gate);
  return proxy;
}

async function createTransactionLayer(
  client: Client,
  req: LayerCreateRequest,
  signal?: AbortSignal
): Promise<LayerInfo> {
  const resp = await fetch(`${client.baseUrl}/v1/layers`, {
    method: "POST",
    headers: client.authHeaders({ "Content-Type": "application/json" }),
    body: JSON.stringify(req),
    redirect: "manual",
    signal,
  });

  if (isRedirectStatus(resp.status)) {
    void resp.body?.cancel().catch(() => {});
    throw new Drive9Error(`create layer: unexpected HTTP redirect ${resp.status}`);
  }
  const rawText = await resp.text();
  if (resp.status !== 200) {
    if (resp.status >= 400) {
      throw parseStatusErrorFromText(resp.status, rawText);
    }
    throw new Drive9Error(`create layer: unexpected HTTP status ${resp.status}`);
  }
  let parsed: Record<string, unknown>;
  try {
    parsed = parseSingleJSONObject(rawText);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    throw new Drive9Error(`create layer decode: ${msg}`, { cause: err });
  }
  const layerId = typeof parsed.layer_id === "string" ? parsed.layer_id : "";
  validateLayerId(layerId);
  return parsed as unknown as LayerInfo;
}

async function cleanupTransactionLayer(
  client: Client,
  layerId: string,
  cleanupTimeoutMs: number
): Promise<unknown> {
  try {
    const resp = await fetch(`${client.baseUrl}/v1/layers/${layerId}`, {
      method: "DELETE",
      headers: client.authHeaders(),
      redirect: "manual",
      signal: AbortSignal.timeout(cleanupTimeoutMs),
    });
    if (isRedirectStatus(resp.status)) {
      void resp.body?.cancel().catch(() => {});
      return new Drive9Error(`delete layer ${layerId}: unexpected HTTP redirect ${resp.status}`);
    }
    const rawText = await resp.text();
    if (resp.status === 200) {
      const parsed = parseSingleJSONObject(rawText) as unknown as LayerDeleteResult;
      if (parsed.layer_id !== layerId || (parsed.status !== "deleted" && parsed.status !== "reaping")) {
        return new Drive9Error(
          `delete layer ${layerId} unexpected payload: layer_id=${JSON.stringify(parsed.layer_id)} status=${JSON.stringify(parsed.status)}`
        );
      }
      return undefined;
    }
    const statusErr = parseStatusErrorFromText(resp.status, rawText);
    if (resp.status === 404 && statusErr.code === "LAYER_NOT_FOUND") {
      return undefined;
    }
    if (resp.status < 400) {
      return new Drive9Error(`delete layer ${layerId}: unexpected HTTP status ${resp.status}`);
    }
    return statusErr;
  } catch (err) {
    return err;
  }
}

function isDefiniteMergeAbort(status: number, code?: string): boolean {
  if (UNCONDITIONAL_PRECOMMIT_STATUSES.has(status)) {
    return true;
  }
  return status === 404 && code === "LAYER_NOT_FOUND";
}

export async function runTransactionImpl<T = void>(
  client: Client,
  cloneRawClient: () => Client,
  fn: (tx: Client) => Promise<T>,
  options?: TransactionOptions
): Promise<TransactionResult<T>> {
  if (typeof fn !== "function") {
    throw new InvalidLayerViewRequestError("transaction callback must be a function");
  }
  if (options !== undefined && (typeof options !== "object" || options === null || Array.isArray(options))) {
    throw new InvalidLayerViewRequestError("transaction options must be an object");
  }
  if (hasActiveLayerView(client) || getClientTxGate(client)) {
    throw new InvalidLayerViewRequestError(
      "nested layer transactions are not supported; call transaction on a main-bound client"
    );
  }
  const baseOrigin = parseCanonicalBaseOrigin(client.baseUrl);

  const ttlSeconds = options?.ttlSeconds === undefined ? DefaultTransactionTTLSeconds : options.ttlSeconds;
  if (
    typeof ttlSeconds !== "number" ||
    !Number.isSafeInteger(ttlSeconds) ||
    ttlSeconds < 1 ||
    ttlSeconds > MaxTransactionTTLSeconds
  ) {
    throw new InvalidLayerViewRequestError(
      `ttlSeconds ${String(options?.ttlSeconds)} must be a safe integer in 1..${MaxTransactionTTLSeconds}`
    );
  }

  const cleanupTimeoutMs =
    options?.cleanupTimeoutMs === undefined ? DefaultTransactionCleanupTimeoutMs : options.cleanupTimeoutMs;
  if (
    typeof cleanupTimeoutMs !== "number" ||
    !Number.isSafeInteger(cleanupTimeoutMs) ||
    cleanupTimeoutMs < 1 ||
    cleanupTimeoutMs > MaxTransactionCleanupTimeoutMs
  ) {
    throw new InvalidLayerViewRequestError(
      `cleanupTimeoutMs ${String(options?.cleanupTimeoutMs)} must be a safe integer in 1..${MaxTransactionCleanupTimeoutMs}`
    );
  }

  if (options?.onCleanupError !== undefined && typeof options.onCleanupError !== "function") {
    throw new InvalidLayerViewRequestError("onCleanupError must be a function");
  }

  if (options?.signal?.aborted) {
    throw abortReasonOf(options.signal);
  }

  const layer = await createTransactionLayer(
    client,
    {
      name: options?.name,
      base_root_path: options?.baseRootPath,
      tags: options?.tags,
      actor_id: options?.actorId,
      ttl_seconds: ttlSeconds,
    },
    options?.signal
  );
  const layerId = layer.layer_id;

  const runCleanup = async (): Promise<{ cleanupError?: unknown; cleanupHookError?: unknown }> => {
    const cErr = await cleanupTransactionLayer(client, layerId, cleanupTimeoutMs);
    if (cErr === undefined) {
      return {};
    }
    if (!options?.onCleanupError) {
      return { cleanupError: cErr };
    }
    try {
      await options.onCleanupError(layerId, cErr);
      return { cleanupError: cErr };
    } catch (hookErr) {
      return { cleanupError: cErr, cleanupHookError: hookErr };
    }
  };

  const gate = new ManagedTxGate(options?.signal);
  const tx = createManagedTransactionClient(cloneRawClient(), layerId, baseOrigin, gate);

  let value: T;
  try {
    value = await fn(tx);
  } catch (cbErr) {
    gate.seal();
    const { cleanupError, cleanupHookError } = await runCleanup();
    throw new TransactionAbortedError(layerId, "callback", false, cbErr, cleanupError, cleanupHookError);
  }

  const rem = gate.seal();
  if (rem > 0) {
    const { cleanupError, cleanupHookError } = await runCleanup();
    throw new TransactionAbortedError(
      layerId,
      "inflight",
      false,
      new TransactionPendingIOError(),
      cleanupError,
      cleanupHookError
    );
  }

  if (options?.signal?.aborted) {
    const cancelCause = abortReasonOf(options.signal);
    const { cleanupError, cleanupHookError } = await runCleanup();
    throw new TransactionAbortedError(layerId, "merge", false, cancelCause, cleanupError, cleanupHookError);
  }

  let mergeResp: Response;
  try {
    mergeResp = await fetch(`${client.baseUrl}/v1/layers/${layerId}/merge`, {
      method: "POST",
      headers: client.authHeaders({ "Content-Type": "application/json" }),
      body: "{}",
      redirect: "manual",
      signal: options?.signal,
    });
  } catch (err) {
    throw new TransactionOutcomeUnknownError(layerId, err);
  }

  if (isRedirectStatus(mergeResp.status)) {
    void mergeResp.body?.cancel().catch(() => {});
    throw new TransactionOutcomeUnknownError(
      layerId,
      new Drive9Error(`merge layer: unexpected HTTP redirect ${mergeResp.status}`)
    );
  }

  let rawMergeBody: string;
  try {
    rawMergeBody = await mergeResp.text();
  } catch (readErr) {
    if (UNCONDITIONAL_PRECOMMIT_STATUSES.has(mergeResp.status)) {
      const se = new StatusError(`HTTP ${mergeResp.status}`, mergeResp.status);
      const { cleanupError, cleanupHookError } = await runCleanup();
      throw new TransactionAbortedError(layerId, "merge", false, se, cleanupError, cleanupHookError);
    }
    throw new TransactionOutcomeUnknownError(layerId, readErr);
  }

  if (mergeResp.status === 200) {
    let parsed: LayerMergeResult;
    try {
      parsed = parseSingleJSONObject(rawMergeBody) as unknown as LayerMergeResult;
    } catch (err) {
      throw new TransactionOutcomeUnknownError(layerId, err);
    }
    if (
      parsed.layer_id !== layerId ||
      parsed.status !== "merged" ||
      typeof parsed.applied_paths !== "number" ||
      !Number.isInteger(parsed.applied_paths) ||
      parsed.applied_paths < 0
    ) {
      throw new TransactionOutcomeUnknownError(
        layerId,
        new Drive9Error(
          `merge layer HTTP 200 unexpected payload: layer_id=${JSON.stringify(parsed.layer_id)} status=${JSON.stringify(parsed.status)} applied_paths=${String(parsed.applied_paths)}`
        )
      );
    }
    return {
      value,
      layerId: parsed.layer_id,
      status: parsed.status,
      appliedPaths: parsed.applied_paths,
    };
  }

  const statusErr = parseStatusErrorFromText(mergeResp.status, rawMergeBody);
  if (isDefiniteMergeAbort(mergeResp.status, statusErr.code)) {
    if (options?.keepOnConflict && mergeResp.status === 409 && statusErr.code === "MERGE_CONFLICT") {
      throw new TransactionAbortedError(layerId, "merge", true, statusErr);
    }
    const { cleanupError, cleanupHookError } = await runCleanup();
    throw new TransactionAbortedError(layerId, "merge", false, statusErr, cleanupError, cleanupHookError);
  }

  const unknownCause =
    mergeResp.status < 400
      ? new Drive9Error(`merge layer: unexpected HTTP status ${mergeResp.status}`)
      : statusErr;
  throw new TransactionOutcomeUnknownError(layerId, unknownCause);
}
