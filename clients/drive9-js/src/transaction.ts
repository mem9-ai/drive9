import type { Client } from "./client.js";
import { Drive9Error, StatusError, checkError } from "./error.js";
import type {
  BatchReadSmallResult,
  BatchStatResult,
  BatchWriteItem,
  BatchWriteResult,
  FileInfo,
  LayerCreateRequest,
  LayerDeleteResult,
  LayerInfo,
  LayerMergeResult,
  StatMetadataResult,
  StatResult,
  WriteOptions,
} from "./models.js";
import {
  InvalidLayerViewRequestError,
  hasActiveLayerView,
  parseCanonicalBaseOrigin,
  setClientRequestScope,
  validateLayerId,
} from "./view.js";

export const DefaultTransactionTTLSeconds = 300;
export const MaxTransactionTTLSeconds = 3600;

const DEFAULT_CLEANUP_TIMEOUT_MS = 15_000;
const MAX_CONTROL_BODY_BYTES = 1 << 20;

const UNCONDITIONAL_PRECOMMIT_STATUSES = new Set([
  400,
  401,
  402,
  403,
  405,
  409,
  413,
  415,
  422,
  429,
]);

export interface TransactionOptions {
  baseRootPath?: string;
  name?: string;
  tags?: Record<string, string>;
  actorId?: string;
  ttlSeconds?: number;
  signal?: AbortSignal;
}

export interface Transaction {
  readonly layerId: string;
  read(path: string): Promise<Uint8Array>;
  readAt(path: string, offset: number, length: number): Promise<Uint8Array>;
  write(path: string, data: Uint8Array, options?: number | WriteOptions): Promise<void>;
  writeWithRevision(path: string, data: Uint8Array, options?: number | WriteOptions): Promise<number>;
  createFile(path: string): Promise<number>;
  stat(path: string): Promise<StatResult>;
  statMetadata(path: string): Promise<StatMetadataResult>;
  list(path: string): Promise<FileInfo[]>;
  mkdir(path: string, mode?: number): Promise<void>;
  rename(oldPath: string, newPath: string): Promise<void>;
  copy(srcPath: string, dstPath: string): Promise<void>;
  symlink(target: string, linkPath: string): Promise<void>;
  hardlink(srcPath: string, dstPath: string): Promise<void>;
  chmod(path: string, mode: number): Promise<void>;
  delete(path: string): Promise<void>;
  deleteFile(path: string): Promise<void>;
  deleteDir(path: string): Promise<void>;
  removeAll(path: string): Promise<void>;
  batchStat(paths: string[]): Promise<BatchStatResult[]>;
  batchReadSmall(paths: string[], maxBytes?: number): Promise<BatchReadSmallResult[]>;
  batchWrite(items: BatchWriteItem[]): Promise<BatchWriteResult[]>;
}

export class TransactionClosedError extends Drive9Error {
  constructor(message = "transaction is closed") {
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

export class TransactionOutcomeUnknownError extends Drive9Error {
  readonly layerId: string;

  constructor(layerId: string, cause: unknown) {
    const detail = cause instanceof Error ? cause.message : String(cause);
    super(`transaction ${layerId} commit outcome unknown: ${detail}`, { cause });
    this.name = "TransactionOutcomeUnknownError";
    this.layerId = layerId;
  }
}

export function isTransactionOutcomeUnknown(err: unknown): err is TransactionOutcomeUnknownError {
  return err instanceof TransactionOutcomeUnknownError;
}

export function isMergeConflict(err: unknown): boolean {
  const seen = new Set<unknown>();
  const stack: unknown[] = [err];
  while (stack.length > 0) {
    const cur = stack.pop();
    if (!cur || typeof cur !== "object" || seen.has(cur)) {
      continue;
    }
    seen.add(cur);
    if (cur instanceof StatusError && cur.statusCode === 409 && cur.code === "MERGE_CONFLICT") {
      return true;
    }
    if (cur instanceof AggregateError) {
      for (const item of cur.errors) {
        stack.push(item);
      }
    }
    if ("cause" in cur && cur.cause !== undefined) {
      stack.push(cur.cause);
    }
  }
  return false;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function isRedirectStatus(status: number): boolean {
  return status >= 300 && status < 400;
}

function abortReasonOf(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException("The operation was aborted.", "AbortError");
}

function formatError(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function throwWithCleanupError(cause: unknown, layerId: string, cleanupErr: unknown): never {
  if (cleanupErr === undefined) {
    throw cause;
  }
  throw new AggregateError(
    [cause, cleanupErr],
    `${formatError(cause)} (cleanup layer ${layerId} failed: ${formatError(cleanupErr)})`,
    { cause }
  );
}

async function readBoundedText(resp: Response): Promise<string> {
  if (!resp.body) {
    return "";
  }
  const reader = resp.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > MAX_CONTROL_BODY_BYTES) {
        await reader.cancel().catch(() => {});
        throw new Drive9Error(`control response exceeded ${MAX_CONTROL_BODY_BYTES} bytes`);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  return Buffer.concat(chunks, total).toString("utf8");
}

function parseSingleJSONObject(rawText: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(rawText);
  if (!isPlainObject(parsed)) {
    throw new Drive9Error("expected JSON object response");
  }
  return parsed;
}

async function statusErrorFromText(statusCode: number, rawText: string): Promise<StatusError> {
  try {
    await checkError(new Response(rawText, { status: statusCode, headers: { "Content-Type": "application/json" } }));
  } catch (err) {
    if (err instanceof StatusError) {
      return err;
    }
  }
  return new StatusError(`HTTP ${statusCode}`, statusCode);
}

function isDefiniteMergeAbort(status: number, code?: string): boolean {
  if (UNCONDITIONAL_PRECOMMIT_STATUSES.has(status)) {
    return true;
  }
  return status === 404 && code === "LAYER_NOT_FOUND";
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
  const rawText = await readBoundedText(resp);
  if (resp.status !== 200) {
    if (resp.status >= 400) {
      throw await statusErrorFromText(resp.status, rawText);
    }
    throw new Drive9Error(`create layer: unexpected HTTP status ${resp.status}`);
  }
  let parsed: Record<string, unknown>;
  try {
    parsed = parseSingleJSONObject(rawText);
  } catch (err) {
    throw new Drive9Error(`create layer decode: ${formatError(err)}`, { cause: err });
  }
  const layerId = typeof parsed.layer_id === "string" ? parsed.layer_id : "";
  validateLayerId(layerId);
  return parsed as unknown as LayerInfo;
}

async function cleanupTransactionLayer(client: Client, layerId: string): Promise<unknown> {
  try {
    const resp = await fetch(`${client.baseUrl}/v1/layers/${layerId}`, {
      method: "DELETE",
      headers: client.authHeaders(),
      redirect: "manual",
      signal: AbortSignal.timeout(DEFAULT_CLEANUP_TIMEOUT_MS),
    });
    if (isRedirectStatus(resp.status)) {
      void resp.body?.cancel().catch(() => {});
      return new Drive9Error(`delete layer ${layerId}: unexpected HTTP redirect ${resp.status}`);
    }
    const rawText = await readBoundedText(resp);
    if (resp.status === 200) {
      const parsed = parseSingleJSONObject(rawText) as unknown as LayerDeleteResult;
      if (parsed.layer_id !== layerId || (parsed.status !== "deleted" && parsed.status !== "reaping")) {
        return new Drive9Error(
          `delete layer ${layerId} unexpected payload: layer_id=${JSON.stringify(parsed.layer_id)} status=${JSON.stringify(parsed.status)}`
        );
      }
      return undefined;
    }
    const statusErr = await statusErrorFromText(resp.status, rawText);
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

function createScopedTransaction(
  viewClient: Client,
  layerId: string,
  outerSignal?: AbortSignal
): { tx: Transaction; seal: () => number } {
  const controller = new AbortController();
  const activeOps = new Set<Promise<unknown>>();
  let closed = false;
  let detachOuter: (() => void) | undefined;

  if (outerSignal) {
    const onOuterAbort = () => {
      if (!controller.signal.aborted) {
        controller.abort(abortReasonOf(outerSignal));
      }
    };
    if (outerSignal.aborted) {
      onOuterAbort();
    } else {
      outerSignal.addEventListener("abort", onOuterAbort, { once: true });
      detachOuter = () => outerSignal.removeEventListener("abort", onOuterAbort);
    }
  }

  setClientRequestScope(viewClient, {
    signal: controller.signal,
    isClosed: () => closed,
    createClosedError: () => new TransactionClosedError(),
  });

  const runOp = <R>(op: () => Promise<R>): Promise<R> => {
    if (closed) {
      return Promise.reject(new TransactionClosedError());
    }
    if (controller.signal.aborted) {
      return Promise.reject(abortReasonOf(controller.signal));
    }
    let settled = false;
    let p: Promise<R> | undefined;
    p = (async () => {
      try {
        return await op();
      } finally {
        settled = true;
        if (p !== undefined) {
          activeOps.delete(p);
        }
      }
    })();
    if (!settled) {
      activeOps.add(p);
    }
    return p;
  };

  const seal = (): number => {
    closed = true;
    const pending = activeOps.size;
    for (const p of activeOps) {
      p.catch(() => {});
    }
    detachOuter?.();
    detachOuter = undefined;
    if (!controller.signal.aborted) {
      controller.abort(new TransactionClosedError());
    }
    return pending;
  };

  const rawTx: Transaction = {
    layerId,
    read: (path) => runOp(() => viewClient.read(path)),
    readAt: (path, offset, length) => runOp(() => viewClient.readAt(path, offset, length)),
    write: (path, data, options) => runOp(() => viewClient.write(path, data, options)),
    writeWithRevision: (path, data, options) => runOp(() => viewClient.writeWithRevision(path, data, options)),
    createFile: (path) => runOp(() => viewClient.createFile(path)),
    stat: (path) => runOp(() => viewClient.stat(path)),
    statMetadata: (path) => runOp(() => viewClient.statMetadata(path)),
    list: (path) => runOp(() => viewClient.list(path)),
    mkdir: (path, mode) => runOp(() => viewClient.mkdir(path, mode)),
    rename: (oldPath, newPath) => runOp(() => viewClient.rename(oldPath, newPath)),
    copy: (srcPath, dstPath) => runOp(() => viewClient.copy(srcPath, dstPath)),
    symlink: (target, linkPath) => runOp(() => viewClient.symlink(target, linkPath)),
    hardlink: (srcPath, dstPath) => runOp(() => viewClient.hardlink(srcPath, dstPath)),
    chmod: (path, mode) => runOp(() => viewClient.chmod(path, mode)),
    delete: (path) => runOp(() => viewClient.delete(path)),
    deleteFile: (path) => runOp(() => viewClient.deleteFile(path)),
    deleteDir: (path) => runOp(() => viewClient.deleteDir(path)),
    removeAll: (path) => runOp(() => viewClient.removeAll(path)),
    batchStat: (paths) => runOp(() => viewClient.batchStat(paths)),
    batchReadSmall: (paths, maxBytes) => runOp(() => viewClient.batchReadSmall(paths, maxBytes)),
    batchWrite: (items) => runOp(() => viewClient.batchWrite(items)),
  };

  return { tx: Object.freeze(rawTx), seal };
}

export async function runTransactionImpl<T = void>(
  client: Client,
  fn: (tx: Transaction) => Promise<T>,
  options?: TransactionOptions
): Promise<T> {
  if (typeof fn !== "function") {
    throw new InvalidLayerViewRequestError("transaction callback must be a function");
  }
  if (options !== undefined && (typeof options !== "object" || options === null || Array.isArray(options))) {
    throw new InvalidLayerViewRequestError("transaction options must be an object");
  }
  if (hasActiveLayerView(client)) {
    throw new InvalidLayerViewRequestError(
      "nested layer transactions are not supported; call transaction on a main-bound client"
    );
  }
  parseCanonicalBaseOrigin(client.baseUrl);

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

  let viewClient: Client;
  try {
    viewClient = client.withView({ layerId });
  } catch (err) {
    throwWithCleanupError(err, layerId, await cleanupTransactionLayer(client, layerId));
  }

  const { tx, seal } = createScopedTransaction(viewClient, layerId, options?.signal);

  let value: T;
  try {
    value = await fn(tx);
  } catch (cbErr) {
    seal();
    throwWithCleanupError(cbErr, layerId, await cleanupTransactionLayer(client, layerId));
  }

  const pending = seal();
  if (pending > 0) {
    throwWithCleanupError(
      new TransactionPendingIOError(),
      layerId,
      await cleanupTransactionLayer(client, layerId)
    );
  }

  if (options?.signal?.aborted) {
    throwWithCleanupError(
      abortReasonOf(options.signal),
      layerId,
      await cleanupTransactionLayer(client, layerId)
    );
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
    rawMergeBody = await readBoundedText(mergeResp);
  } catch (readErr) {
    if (UNCONDITIONAL_PRECOMMIT_STATUSES.has(mergeResp.status)) {
      const se = new StatusError(`HTTP ${mergeResp.status}`, mergeResp.status);
      throwWithCleanupError(se, layerId, await cleanupTransactionLayer(client, layerId));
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
    return value;
  }

  const statusErr = await statusErrorFromText(mergeResp.status, rawMergeBody);
  if (isDefiniteMergeAbort(mergeResp.status, statusErr.code)) {
    throwWithCleanupError(statusErr, layerId, await cleanupTransactionLayer(client, layerId));
  }

  const unknownCause =
    mergeResp.status < 400
      ? new Drive9Error(`merge layer: unexpected HTTP status ${mergeResp.status}`)
      : statusErr;
  throw new TransactionOutcomeUnknownError(layerId, unknownCause);
}
