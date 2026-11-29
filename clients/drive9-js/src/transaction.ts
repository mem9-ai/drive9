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
export const MaxLayerBaseRootBytes = 512;

const DEFAULT_CLEANUP_TIMEOUT_MS = 15_000;
const MAX_CONTROL_BODY_BYTES = 1 << 20;
const WINDOWS_DRIVE_SEGMENT_RE = /(?:^|\/)[A-Za-z]:[\\/]/;

// Server invariant (tidbcloud/fs handleFSLayerMerge + layer_errors.go):
// POST /v1/layers/{id}/merge applies atomically in one database transaction.
// Every status below — including all 409 conflict codes and 413 MERGE_TOO_LARGE —
// is rejected before commit, so DeleteLayer is safe. Never add 5xx or 408 here.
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

export type TransactionWriteOptions = Omit<WriteOptions, "description">;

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
  write(path: string, data: Uint8Array, options?: number | TransactionWriteOptions): Promise<void>;
  writeWithRevision(path: string, data: Uint8Array, options?: number | TransactionWriteOptions): Promise<number>;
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
    const detail = formatError(cause);
    super(`transaction ${layerId} commit outcome unknown: ${detail}`, { cause });
    this.name = "TransactionOutcomeUnknownError";
    this.layerId = layerId;
  }
}

export function asTransactionOutcomeUnknown(err: unknown): TransactionOutcomeUnknownError | undefined {
  const seen = new Set<unknown>();
  const stack: unknown[] = [err];
  while (stack.length > 0) {
    const cur = stack.pop();
    if (!cur || typeof cur !== "object" || seen.has(cur)) {
      continue;
    }
    seen.add(cur);
    if (cur instanceof TransactionOutcomeUnknownError) {
      return cur;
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
  return undefined;
}

export function isTransactionOutcomeUnknown(err: unknown): boolean {
  return asTransactionOutcomeUnknown(err) !== undefined;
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

function isRedirectResponse(resp: Response): boolean {
  return resp.type === "opaqueredirect" || isRedirectStatus(resp.status);
}

const GO_UNICODE_SPACE_TRIM_RE =
  /^[\t\n\v\f\r \u0085\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000]+|[\t\n\v\f\r \u0085\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000]+$/g;

// Mirrors tidbcloud/fs CanonicalizeLayerBaseRoot (strings.TrimSpace before CanonicalizeDir).
function validateTransactionBaseRootPath(raw: unknown): void {
  if (raw === undefined) {
    return;
  }
  if (typeof raw !== "string") {
    throw new InvalidLayerViewRequestError("baseRootPath must be a string");
  }
  const trimmed = raw.replace(GO_UNICODE_SPACE_TRIM_RE, "");
  if (trimmed === "" || trimmed === "/") {
    return;
  }
  if (/\p{Cs}/u.test(trimmed)) {
    throw new InvalidLayerViewRequestError(`invalid baseRootPath ${JSON.stringify(raw)}: invalid lone UTF-16 surrogate`);
  }
  for (let i = 0; i < trimmed.length; i++) {
    const code = trimmed.charCodeAt(i);
    if (code === 0x00) {
      throw new InvalidLayerViewRequestError(`invalid baseRootPath ${JSON.stringify(raw)}: path contains NUL character`);
    }
    if (code >= 0x01 && code <= 0x1f && code !== 0x09 && code !== 0x0a && code !== 0x0d) {
      throw new InvalidLayerViewRequestError(
        `invalid baseRootPath ${JSON.stringify(raw)}: path contains control character 0x${code.toString(16).padStart(2, "0")}`
      );
    }
  }
  if (trimmed.includes("\\")) {
    const detail = WINDOWS_DRIVE_SEGMENT_RE.test(trimmed)
      ? "drive9 paths are absolute POSIX paths with no Windows drive letter"
      : "drive9 paths use forward slashes";
    throw new InvalidLayerViewRequestError(`invalid baseRootPath ${JSON.stringify(raw)}: ${detail}`);
  }
  const withSlash = trimmed.startsWith("/") ? trimmed : `/${trimmed}`;
  const rawSegments = withSlash.replace(/^\/+|\/+$/g, "").split("/");
  const cleanSegments: string[] = [];
  for (const seg of rawSegments) {
    if (seg === "") continue;
    if (seg === "." || seg === "..") {
      throw new InvalidLayerViewRequestError(
        `invalid baseRootPath ${JSON.stringify(raw)}: path contains ${JSON.stringify(seg)} segment`
      );
    }
    cleanSegments.push(seg);
  }
  const canon = cleanSegments.length === 0 ? "/" : `/${cleanSegments.join("/")}`.normalize("NFC");
  if (Buffer.byteLength(canon, "utf8") > MaxLayerBaseRootBytes) {
    throw new InvalidLayerViewRequestError(
      `invalid baseRootPath ${JSON.stringify(raw)}: exceeds ${MaxLayerBaseRootBytes} bytes`
    );
  }
}

function abortReasonOf(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException("The operation was aborted.", "AbortError");
}

function formatError(err: unknown): string {
  try {
    if (err instanceof Error) {
      return String(err.message);
    }
    return String(err);
  } catch {
    return "non-printable error value";
  }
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

  if (isRedirectResponse(resp)) {
    void resp.body?.cancel().catch(() => {});
    throw new Drive9Error(`create layer: unexpected HTTP redirect ${resp.status}`);
  }
  let rawText: string;
  try {
    rawText = await readBoundedText(resp);
  } catch (readErr) {
    if (resp.status >= 400) {
      throw new StatusError(`HTTP ${resp.status} (body read error: ${formatError(readErr)})`, resp.status);
    }
    throw readErr;
  }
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
    if (isRedirectResponse(resp)) {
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
    if (resp.status < 400) {
      return new Drive9Error(`delete layer ${layerId}: unexpected HTTP status ${resp.status}`);
    }
    const statusErr = await statusErrorFromText(resp.status, rawText);
    if (resp.status === 404 && statusErr.code === "LAYER_NOT_FOUND") {
      return undefined;
    }
    return statusErr;
  } catch (err) {
    return err;
  }
}

interface TrackedFailureNode {
  observed: boolean;
  rejected: boolean;
  suppressedBySeal: boolean;
  error: unknown;
  parent?: TrackedFailureNode;
  forwardsParentRejection: boolean;
  forwardingChildren: number;
}

class TrackedOpPromise<T> extends Promise<T> {
  static get [Symbol.species](): PromiseConstructor {
    return Promise;
  }
}

interface SealSummary {
  pending: number;
  hasUnobservedError: boolean;
  unobservedError: unknown;
}

function createScopedTransaction(
  viewClient: Client,
  layerId: string,
  outerSignal?: AbortSignal
): { tx: Transaction; seal: (cbFailed?: boolean, cbError?: unknown) => SealSummary } {
  const controller = new AbortController();
  const activeOpNodes = new Map<Promise<unknown>, TrackedFailureNode>();
  const unobservedFailures = new Set<TrackedFailureNode>();
  let closed = false;
  let hasSurfacedError = false;
  let surfacedError: unknown;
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

  const markObserved = (target: TrackedFailureNode): void => {
    let cur: TrackedFailureNode | undefined = target;
    while (cur) {
      if (cur.forwardingChildren === 0) {
        cur.observed = true;
        unobservedFailures.delete(cur);
      }
      if (!cur.forwardsParentRejection || !cur.parent) {
        break;
      }
      cur.forwardsParentRejection = false;
      cur.parent.forwardingChildren--;
      if (cur.parent.forwardingChildren > 0) {
        break;
      }
      cur = cur.parent;
    }
  };

  const shouldSuppressPostCloseError = (node: TrackedFailureNode, err: unknown, isRootOp: boolean): boolean => {
    if (isRootOp || node.forwardingChildren > 0) {
      return true;
    }
    if (err instanceof TransactionClosedError) {
      return true;
    }
    if (outerSignal?.aborted && Object.is(err, abortReasonOf(outerSignal))) {
      return true;
    }
    if (hasSurfacedError && Object.is(err, surfacedError)) {
      return true;
    }
    for (let cur: TrackedFailureNode | undefined = node; cur; cur = cur.parent) {
      if (cur.suppressedBySeal && cur.rejected && Object.is(err, cur.error)) {
        return true;
      }
    }
    return false;
  };

  const trackPromiseNode = <T>(p: Promise<T>, existingNode: TrackedFailureNode, isRootOp: boolean): Promise<T> => {
    const node = existingNode;
    Object.setPrototypeOf(p, TrackedOpPromise.prototype);
    Promise.prototype.then.call(p, undefined, (err) => {
      node.rejected = true;
      node.error = err;
      if (node.observed) {
        return;
      }
      if (!closed) {
        unobservedFailures.add(node);
        return;
      }
      if (!shouldSuppressPostCloseError(node, err, isRootOp)) {
        queueMicrotask(() => {
          if (!node.observed && node.forwardingChildren === 0 && !shouldSuppressPostCloseError(node, err, isRootOp)) {
            void Promise.reject(err);
          }
        });
      }
    });
    let bypassing = false;
    p.then = function <TResult1 = T, TResult2 = never>(
      onFulfilled?: ((value: T) => TResult1 | PromiseLike<TResult1>) | null,
      onRejected?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null
    ): Promise<TResult1 | TResult2> {
      const handlesRejection = !bypassing && typeof onRejected === "function";
      if (handlesRejection) {
        markObserved(node);
      }
      if (closed) {
        if (!handlesRejection) {
          node.forwardingChildren++;
        }
        return Promise.prototype.then.call(this, onFulfilled, onRejected) as Promise<TResult1 | TResult2>;
      }
      const forwardsRejection = !handlesRejection;
      if (forwardsRejection) {
        node.forwardingChildren++;
        node.observed = false;
      }
      const childNode: TrackedFailureNode = {
        observed: false,
        rejected: false,
        suppressedBySeal: false,
        error: undefined,
        parent: node,
        forwardsParentRejection: forwardsRejection,
        forwardingChildren: 0,
      };
      if (forwardsRejection && node.rejected) {
        childNode.rejected = true;
        childNode.error = node.error;
        unobservedFailures.add(childNode);
      }
      const wrapCallback = <A, B>(cb: ((arg: A) => B) | null | undefined): ((arg: A) => B) | null | undefined => {
        if (typeof cb !== "function") {
          return cb;
        }
        return (arg: A): B => {
          try {
            return cb(arg);
          } catch (syncErr) {
            childNode.rejected = true;
            childNode.error = syncErr;
            if (!childNode.observed && !closed) {
              unobservedFailures.add(childNode);
            }
            throw syncErr;
          }
        };
      };
      const next = Promise.prototype.then.call(
        this,
        wrapCallback(onFulfilled),
        wrapCallback(onRejected)
      ) as Promise<TResult1 | TResult2>;
      return trackPromiseNode(next, childNode, false);
    };
    p.catch = function <TResult = never>(
      onRejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null
    ): Promise<T | TResult> {
      return this.then(undefined, onRejected);
    };
    p.finally = function (onFinally?: (() => void) | null): Promise<T> {
      bypassing = true;
      try {
        return Promise.prototype.finally.call(this, onFinally) as Promise<T>;
      } finally {
        bypassing = false;
      }
    };
    return p;
  };

  const runOp = <R>(op: () => Promise<R>): Promise<R> => {
    if (closed) {
      return Promise.reject(new TransactionClosedError());
    }
    const node: TrackedFailureNode = {
      observed: false,
      rejected: false,
      suppressedBySeal: false,
      error: undefined,
      forwardsParentRejection: false,
      forwardingChildren: 0,
    };
    let settled = false;
    let raw: Promise<R> | undefined;
    raw = (async () => {
      try {
        if (controller.signal.aborted) {
          throw abortReasonOf(controller.signal);
        }
        return await op();
      } catch (err) {
        node.rejected = true;
        node.error = err;
        if (!node.observed && !closed) {
          unobservedFailures.add(node);
        }
        throw err;
      } finally {
        settled = true;
        if (raw !== undefined) {
          activeOpNodes.delete(raw);
        }
      }
    })();
    if (!settled) {
      activeOpNodes.set(raw, node);
    }
    return trackPromiseNode(raw, node, true);
  };

  const seal = (cbFailed = false, cbError?: unknown): SealSummary => {
    closed = true;
    if (cbFailed) {
      hasSurfacedError = true;
      surfacedError = cbError;
    }
    const pending = activeOpNodes.size;
    for (const [p, opNode] of activeOpNodes) {
      opNode.suppressedBySeal = true;
      Promise.prototype.then.call(p, undefined, () => {});
    }
    detachOuter?.();
    detachOuter = undefined;
    if (!controller.signal.aborted) {
      controller.abort(new TransactionClosedError());
    }
    for (const f of unobservedFailures) {
      if (f.rejected && !f.observed) {
        const err = f.error;
        if (!hasSurfacedError) {
          hasSurfacedError = true;
          surfacedError = err;
        }
        for (const u of unobservedFailures) {
          u.suppressedBySeal = true;
        }
        unobservedFailures.clear();
        return { pending, hasUnobservedError: true, unobservedError: err };
      }
    }
    unobservedFailures.clear();
    return { pending, hasUnobservedError: false, unobservedError: undefined };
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
      "layer transactions require a main-bound client; view-bound clients are not supported"
    );
  }
  parseCanonicalBaseOrigin(client.baseUrl);
  const baseRootPath = options?.baseRootPath;
  const name = options?.name;
  const rawTags = options?.tags;
  const tags = rawTags ? { ...rawTags } : undefined;
  const actorId = options?.actorId;
  const rawTtlSeconds = options?.ttlSeconds;
  validateTransactionBaseRootPath(baseRootPath);

  const ttlSeconds = rawTtlSeconds === undefined ? DefaultTransactionTTLSeconds : rawTtlSeconds;
  if (
    typeof ttlSeconds !== "number" ||
    !Number.isSafeInteger(ttlSeconds) ||
    ttlSeconds < 1 ||
    ttlSeconds > MaxTransactionTTLSeconds
  ) {
    throw new InvalidLayerViewRequestError(
      `ttlSeconds ${formatError(ttlSeconds)} must be a safe integer in 1..${MaxTransactionTTLSeconds}`
    );
  }

  const signal = options?.signal;
  if (
    signal !== undefined &&
    (typeof signal !== "object" ||
      signal === null ||
      typeof signal.aborted !== "boolean" ||
      typeof signal.addEventListener !== "function" ||
      typeof signal.removeEventListener !== "function")
  ) {
    throw new InvalidLayerViewRequestError("transaction signal must be an AbortSignal");
  }
  if (signal?.aborted) {
    throw abortReasonOf(signal);
  }

  const layer = await createTransactionLayer(
    client,
    {
      name,
      base_root_path: baseRootPath,
      tags,
      actor_id: actorId,
      ttl_seconds: ttlSeconds,
    },
    signal
  );
  const layerId = layer.layer_id;

  if (signal?.aborted) {
    throwWithCleanupError(abortReasonOf(signal), layerId, await cleanupTransactionLayer(client, layerId));
  }

  let viewClient: Client;
  try {
    viewClient = client.withView({ layerId });
  } catch (err) {
    throwWithCleanupError(err, layerId, await cleanupTransactionLayer(client, layerId));
  }

  const { tx, seal } = createScopedTransaction(viewClient, layerId, signal);

  let value: T;
  try {
    value = await fn(tx);
  } catch (cbErr) {
    seal(true, cbErr);
    throwWithCleanupError(cbErr, layerId, await cleanupTransactionLayer(client, layerId));
  }

  const sealed = seal();
  if (sealed.hasUnobservedError) {
    throwWithCleanupError(
      sealed.unobservedError,
      layerId,
      await cleanupTransactionLayer(client, layerId)
    );
  }
  if (sealed.pending > 0) {
    throwWithCleanupError(
      new TransactionPendingIOError(),
      layerId,
      await cleanupTransactionLayer(client, layerId)
    );
  }

  if (signal?.aborted) {
    throwWithCleanupError(
      abortReasonOf(signal),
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
      signal,
    });
  } catch (err) {
    throw new TransactionOutcomeUnknownError(layerId, err);
  }

  if (isRedirectResponse(mergeResp)) {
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
    // tidbcloud/fs LayerMergeResult.AppliedPaths has no omitempty and always emits >= 0.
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
          `merge layer HTTP 200 unexpected payload: layer_id=${JSON.stringify(parsed.layer_id)} status=${JSON.stringify(parsed.status)} applied_paths=${JSON.stringify(parsed.applied_paths)}`
        )
      );
    }
    return value;
  }

  if (mergeResp.status < 400) {
    throw new TransactionOutcomeUnknownError(
      layerId,
      new Drive9Error(`merge layer: unexpected HTTP status ${mergeResp.status}`)
    );
  }

  const statusErr = await statusErrorFromText(mergeResp.status, rawMergeBody);
  if (isDefiniteMergeAbort(mergeResp.status, statusErr.code)) {
    throwWithCleanupError(statusErr, layerId, await cleanupTransactionLayer(client, layerId));
  }

  throw new TransactionOutcomeUnknownError(layerId, statusErr);
}
