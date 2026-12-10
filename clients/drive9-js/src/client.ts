import * as fs from "fs";
import * as path from "path";

import { appendStreamImpl } from "./append.js";
import { bodyInit } from "./compat.js";
import { checkError, Drive9Error, StatusError } from "./error.js";
import {
  mayBeExtentDirectWriteRejection,
  writeDirectOnlyImpl,
  writeExtentBytesImpl,
} from "./extent.js";
import {
  bindLayerMount,
  createLayer,
  deleteLayer,
  forkLayer,
  getLayer,
  listAllLayers,
  listLayers,
  mergeLayer,
  renewLayerMount,
  unbindLayerMount,
} from "./layer.js";
import {
  deleteGitWorkspace,
  getGitObjectPack,
  getGitOverlayEntry,
  getGitState,
  getGitWorkspace,
  getGitWorkspaceByRoot,
  listGitObjectPacks,
  listGitOverlayEntries,
  listGitTree,
  listGitWorkspaces,
  putGitObjectPack,
  putGitOverlayEntry,
  replaceGitTree,
  upsertGitState,
  upsertGitWorkspace,
} from "./git.js";
import {
  appendJournalEntries,
  createJournal,
  readJournalEntries,
  searchJournal,
  verifyJournal,
} from "./journal.js";
import {
  MaxBatchReadSmallPaths,
  MaxBatchStatPaths,
  MaxBatchWriteBytes,
  MaxBatchWriteItems,
  MaxLayerViewBatchWriteItems,
} from "./models.js";
import type {
  BatchReadSmallResult,
  BatchStatResult,
  BatchWriteItem,
  BatchWriteResult,
  ContentLayout,
  EventHandler,
  EventLifecycle,
  FileInfo,
  GitObjectPack,
  GitObjectPackRequest,
  GitOverlayEntry,
  GitOverlayEntryRequest,
  GitState,
  GitStateRequest,
  GitTreeNode,
  GitTreeReplaceRequest,
  GitWorkspace,
  GitWorkspaceRequest,
  IssueScopedTokenRequest,
  IssueScopedTokenResponse,
  Journal,
  JournalAppendResponse,
  JournalCreateRequest,
  JournalEntry,
  JournalEntryInput,
  JournalSearchMatch,
  JournalSearchRequest,
  JournalVerifyResult,
  LayerCreateRequest,
  LayerDeleteOptions,
  LayerDeleteResult,
  LayerForkRequest,
  LayerInfo,
  LayerListOptions,
  LayerListPage,
  LayerMergeResult,
  LayerMountBindRequest,
  LayerMountLease,
  LayerMountRenewRequest,
  LayerMountUnbindRequest,
  LayerMountUnbindResult,
  SearchResult,
  StatMetadataResult,
  StatResult,
  StorageType,
  TenantStatus,
  UploadSummary,
  VaultGrantIssueRequest,
  VaultGrantIssueResponse,
  VaultGrantRevokeRequest,
  ViewBinding,
  WatchEventsOptions,
  WriteOptions,
} from "./models.js";
import { patchFileImpl, type ProgressFn, type ReadPartFn } from "./patch.js";
import { StreamWriter } from "./stream.js";
import { issueScopedToken, revokeScopedToken, revokeScopedTokenByAPIKey } from "./tokens.js";
import {
  readStreamImpl,
  readStreamRangeImpl,
  resumeUploadImpl,
  writeStreamImpl,
  writeStreamWithSummaryImpl,
} from "./transfer.js";
import { Semaphore } from "./utils.js";
import {
  clientFetch,
  getClientViewBinding,
  hasActiveLayerView,
  scopedSleep,
  setClientViewBinding,
  throwIfClientScopeAborted,
  validateViewBinding,
} from "./view.js";
import {
  runTransactionImpl,
  type Transaction,
  type TransactionOptions,
} from "./transaction.js";
import {
  createVaultSecret,
  deleteVaultSecret,
  issueVaultGrant,
  issueVaultToken,
  listReadableVaultSecrets,
  listVaultSecrets,
  queryVaultAudit,
  readVaultSecret,
  readVaultSecretAsOwner,
  readVaultSecretField,
  readVaultSecretFieldAsOwner,
  revokeVaultGrant,
  revokeVaultToken,
  updateVaultSecret,
} from "./vault.js";
import { watchEvents, watchEventsWithLifecycle } from "./events.js";
import { archiveImpl, archiveToFileImpl, type ArchiveOptions } from "./archive.js";
import {
  cancelRuntimeExecution,
  exec,
  getRuntimeCapabilities,
  type RuntimeCapabilities,
  type ExecOptions,
  type ExecRequest,
  type ExecResult,
} from "./runtime.js";

const DEFAULT_SMALL_FILE_THRESHOLD = 50_000;
/**
 * Entries per page when the client has to walk a directory. It matches the
 * server's own single-response ceiling, so a large directory takes as few round
 * trips as the server allows.
 */
const LIST_PAGE_SIZE = 10000;
const DEFAULT_SERVER = "https://api.drive9.ai";
const DOWNLOAD_DIR_CONCURRENCY = 16;

// REMOVE_ALL_MAX_RETRIES bounds the 503 retry loop for recursive deletes. The
// server answers 503 when a batched recursive delete exhausts its per-request
// budget; the sweep is resumable and idempotent, so re-issuing the same DELETE
// continues where it left off.
const REMOVE_ALL_MAX_RETRIES = 4;

// REMOVE_ALL_MAX_RETRY_DELAY_MS caps the delay honored from a Retry-After
// header so a pathological value (e.g. Retry-After: 999999) cannot block the
// caller for days.
const REMOVE_ALL_MAX_RETRY_DELAY_MS = 60_000;

function removeAllRetryDelay(retryAfter: string, backoff: number): number {
  if (/^\d+$/.test(retryAfter)) {
    // Honoring 0 as an immediate retry is intentional: the server explicitly
    // dictates the delay, and the loop is bounded to REMOVE_ALL_MAX_RETRIES + 1 requests.
    return Math.min(Number(retryAfter) * 1000, REMOVE_ALL_MAX_RETRY_DELAY_MS);
  }
  return backoff;
}

interface Drive9Config {
  server?: string;
  current_context?: string;
  contexts?: Record<string, Drive9Context>;
}

interface Drive9Context {
  type?: string;
  server?: string;
  api_key?: string;
}

function defaultConfigPath(): string {
  const override = process.env.DRIVE9_CONFIG?.trim();
  if (override) return override;
  const home = process.env.HOME || process.env.USERPROFILE || "";
  return path.join(home, ".drive9", "config");
}

function credentialsFromContext(cfg: Drive9Config, name: string): { server: string; apiKey: string } | undefined {
  const entry = cfg.contexts?.[name];
  const kind = entry?.type?.trim() || "owner";
  if (!entry || (kind !== "owner" && kind !== "fs_scoped")) return undefined;
  const apiKey = entry.api_key?.trim();
  if (!apiKey) return undefined;
  const server = entry.server?.trim() || cfg.server?.trim();
  if (!server) return undefined;
  return { server, apiKey };
}

function loadConfigFile(): { server?: string; apiKey?: string } | undefined {
  const cfgPath = defaultConfigPath();
  try {
    const data = fs.readFileSync(cfgPath, "utf-8");
    const cfg = JSON.parse(data) as Drive9Config;
    if (cfg.current_context) {
      const current = credentialsFromContext(cfg, cfg.current_context);
      if (current) return current;
    }
    return { server: cfg.server?.trim() || undefined };
  } catch (err) {
    if (typeof err === "object" && err && "code" in err && err.code === "ENOENT") {
      return undefined;
    }
    console.warn(`drive9: failed to load config from ${cfgPath}: ${err}`);
    return undefined;
  }
}

function loadConfig(): { server: string; apiKey?: string } {
  const envServer = process.env.DRIVE9_SERVER?.trim() || process.env.DRIVE9_BASE?.trim() || undefined;
  const envKey = process.env.DRIVE9_API_KEY?.trim() || undefined;
  const file = loadConfigFile();
  return {
    server: envServer || file?.server || DEFAULT_SERVER,
    apiKey: envKey || file?.apiKey,
  };
}

function normalizeWriteOptions(options?: number | WriteOptions): Required<Pick<WriteOptions, "expectedRevision">> & Omit<WriteOptions, "expectedRevision"> {
  if (typeof options === "number") {
    return { expectedRevision: options };
  }
  return {
    expectedRevision: options?.expectedRevision ?? -1,
    tags: options?.tags,
    description: options?.description,
  };
}

async function streamToBytes(stream: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const resp = new Response(stream);
  return new Uint8Array(await resp.arrayBuffer());
}

function rawPayload(body: unknown): { body?: BodyInit; contentType?: string } {
  if (body == null) return {};
  if (body instanceof Uint8Array) return { body: bodyInit(body), contentType: "application/octet-stream" };
  if (typeof body === "string") return { body, contentType: "application/json" };
  if (body instanceof ArrayBuffer) return { body, contentType: "application/octet-stream" };
  if (typeof body === "object" && "getReader" in body) return { body: body as BodyInit };
  return { body: JSON.stringify(body), contentType: "application/json" };
}

export class Client {
  readonly baseUrl: string;
  readonly apiKey?: string;
  smallFileThreshold: number;
  private actor = "";
  private statusCache?: TenantStatus;

  constructor(baseUrl?: string, apiKey?: string) {
    const cfg = loadConfig();
    this.baseUrl = (baseUrl ?? cfg.server).replace(/\/$/, "");
    this.apiKey = (apiKey ?? cfg.apiKey) || undefined;
    this.smallFileThreshold = DEFAULT_SMALL_FILE_THRESHOLD;
  }

  static defaultClient(): Client {
    return new Client();
  }

  withSmallFileThreshold(threshold: number): this {
    this.smallFileThreshold = threshold;
    return this;
  }

  setActor(actor: string): void {
    this.actor = actor;
  }

  viewBinding(): { layerId: string; fence: number } {
    const b = getClientViewBinding(this);
    return { layerId: b.layerId, fence: b.fence };
  }

  withView(binding: ViewBinding): Client {
    const validated = validateViewBinding(binding, this.baseUrl);
    const cp = new Client(this.baseUrl, this.apiKey ?? "");
    cp.smallFileThreshold = this.smallFileThreshold;
    cp.actor = this.actor;
    cp.statusCache = this.statusCache;
    setClientViewBinding(cp, validated);
    return cp;
  }

  baseURL(): string {
    return this.baseUrl;
  }

  fsUrl(path: string): string {
    const p = path.startsWith("/") ? path : `/${path}`;
    const encodedPath = p.split("/").map((segment) => encodeURIComponent(segment)).join("/");
    return `${this.baseUrl}/v1/fs${encodedPath}`;
  }

  vaultUrl(path: string): string {
    const p = path.startsWith("/") ? path : `/${path}`;
    return `${this.baseUrl}/v1/vault${p}`;
  }

  authHeaders(init?: Record<string, string>): Record<string, string> {
    const h: Record<string, string> = { ...init };
    if (this.apiKey) {
      h.Authorization = `Bearer ${this.apiKey}`;
    }
    if (this.actor) {
      h["X-Dat9-Actor"] = this.actor;
    }
    return h;
  }

  async warm(): Promise<void> {
    try {
      await this.status();
    } catch {
      // Go SDK Warm is best-effort; keep that contract for startup paths.
    }
  }

  async status(): Promise<TenantStatus> {
    if (this.statusCache) return this.statusCache;
    const resp = await clientFetch(this, `${this.baseUrl}/v1/status`, { headers: this.authHeaders() });
    await checkError(resp);
    this.statusCache = (await resp.json()) as TenantStatus;
    if (typeof this.statusCache.inline_threshold === "number" && this.statusCache.inline_threshold > 0) {
      this.smallFileThreshold = this.statusCache.inline_threshold;
    }
    return this.statusCache;
  }

  async maxUploadBytes(): Promise<number> {
    const status = await this.status();
    return typeof status.max_upload_bytes === "number" ? status.max_upload_bytes : 0;
  }

  async smallFileThresholdValue(): Promise<number> {
    const status = await this.status();
    return typeof status.inline_threshold === "number" ? status.inline_threshold : this.smallFileThreshold;
  }

  cachedSmallFileThreshold(): number {
    return this.smallFileThreshold;
  }

  async rawPost(endpoint: string, body?: unknown): Promise<Response> {
    const payload = rawPayload(body);
    const headers = this.authHeaders(payload.contentType ? { "Content-Type": payload.contentType } : undefined);
    const resp = await clientFetch(this, `${this.baseUrl}${endpoint}`, { method: "POST", headers, body: payload.body });
    await checkError(resp);
    return resp;
  }

  async rawDelete(endpoint: string, body?: unknown): Promise<Response> {
    const payload = rawPayload(body);
    const headers = this.authHeaders(payload.contentType ? { "Content-Type": payload.contentType } : undefined);
    const resp = await clientFetch(this, `${this.baseUrl}${endpoint}`, { method: "DELETE", headers, body: payload.body });
    await checkError(resp);
    return resp;
  }

  async exec(input: ExecRequest, options?: ExecOptions): Promise<ExecResult> {
    return exec(this, input, options);
  }

  async runtimeCapabilities(signal?: AbortSignal): Promise<RuntimeCapabilities> {
    return getRuntimeCapabilities(this, signal);
  }

  async cancelRuntimeExecution(executionId: string, signal?: AbortSignal): Promise<void> {
    return cancelRuntimeExecution(this, executionId, signal);
  }

  async write(path: string, data: Uint8Array, options?: number | WriteOptions): Promise<void> {
    await this.writeWithRevision(path, data, options);
  }

  async writeWithRevision(path: string, data: Uint8Array, options?: number | WriteOptions): Promise<number> {
    const opts = normalizeWriteOptions(options);
    try {
      return await writeDirectOnlyImpl(this, path, data, opts);
    } catch (err) {
      if (mayBeExtentDirectWriteRejection(err, opts.expectedRevision)) {
        let isExtentTarget = false;
        try {
          const st = await this.stat(path);
          isExtentTarget = !st.isDir && st.content_layout === "extent";
        } catch {
          throw err;
        }
        if (isExtentTarget) {
          const res = await writeExtentBytesImpl(this, path, data, opts);
          return res.revision;
        }
      }
      throw err;
    }
  }

  async createFile(path: string): Promise<number> {
    const resp = await clientFetch(this, `${this.fsUrl(path)}?create=1`, { method: "POST", headers: this.authHeaders() });
    await checkError(resp);
    const body = (await resp.json().catch(() => undefined)) as { revision?: number } | undefined;
    return body?.revision || 0;
  }

  async symlink(target: string, linkPath: string): Promise<void> {
    const resp = await clientFetch(this, `${this.fsUrl(linkPath)}?symlink=1`, {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ target }),
    });
    await checkError(resp);
  }

  async hardlink(srcPath: string, dstPath: string): Promise<void> {
    const resp = await clientFetch(this, `${this.fsUrl(dstPath)}?hardlink=1`, {
      method: "POST",
      headers: this.#sourcePathHeaders("X-Dat9-Hardlink-Source", srcPath),
    });
    await checkError(resp);
  }

  async read(path: string): Promise<Uint8Array> {
    return streamToBytes(await this.readStream(path));
  }

  async readAt(path: string, offset: number, length: number): Promise<Uint8Array> {
    return streamToBytes(await this.readStreamRange(path, offset, length));
  }

  async append(path: string, data: Uint8Array, options?: WriteOptions): Promise<void> {
    await appendStreamImpl(this, path, data, data.length, options);
  }

  async appendStream(path: string, stream: ReadableStream<Uint8Array> | Uint8Array, size: number, options?: WriteOptions): Promise<void> {
    await appendStreamImpl(this, path, stream, size, options);
  }

  /**
   * List a directory. The listing is complete. A server that bounds one response
   * refuses an over-large directory with 413, and this then walks the pages with
   * ?limit/?after; the first request stays the bare "?list=1", so a server that
   * predates paging answers it exactly as before. Under a layer view the gateway
   * pages with ?cursor/?next_cursor instead, and that walk is followed too.
   */
  async list(path: string): Promise<FileInfo[]> {
    // The page size is fixed before the walk starts: 0 is the bare "?list=1"
    // request every server understands, LIST_PAGE_SIZE is the retry a bounded
    // server forces by refusing that request with 413.
    //
    // A 200 can already carry a cursor, which moves the bare walk onto pages. A
    // refusal from there on belongs to that walk, and the retry below must not
    // start it over from the first page.
    let escalated = false;
    const walk = async (pageSize: number): Promise<FileInfo[]> => {
      const out: FileInfo[] = [];
      let cursor = "";
      let after = "";
      let limit = pageSize;
      // seen holds every cursor accepted so far: a server that cycles a->b->a
      // never repeats its own previous cursor, so only the whole set tells a
      // live walk from a spin.
      const seen = new Set<string>();
      for (;;) {
        let query = "?list=1";
        if (cursor) {
          query += `&cursor=${encodeURIComponent(cursor)}`;
        } else if (limit > 0) {
          query += `&limit=${limit}`;
          if (after) query += `&after=${encodeURIComponent(after)}`;
        }
        const resp = await clientFetch(this, `${this.fsUrl(path)}${query}`, { headers: this.authHeaders() });
        await checkError(resp);
        const body = (await resp.json()) as {
          entries?: Array<{
            name: string; size: number; isDir: boolean; mtime?: number; mode?: number; hasMode?: boolean;
            resource_id?: string; revision?: number; nlink?: number;
          }>;
          next?: string;
          next_cursor?: string;
        };
        for (const e of body.entries || []) {
          const info: FileInfo = {
            name: e.name,
            size: e.size,
            isDir: e.isDir,
            mtime: e.mtime != null ? new Date(e.mtime * 1000) : undefined,
            mode: e.mode,
            hasMode: e.hasMode,
          };
          if (e.resource_id) info.resource_id = e.resource_id;
          if (e.revision) info.revision = e.revision;
          if (e.nlink) info.nlink = e.nlink;
          out.push(info);
        }
        if (body.next_cursor) {
          // The view walk uses its own cursor, and it spins the same way when the
          // gateway replays one.
          if (seen.has(body.next_cursor)) {
            throw new Drive9Error(`list ${path}: server repeated the cursor ${JSON.stringify(body.next_cursor)}`);
          }
          seen.add(body.next_cursor);
          cursor = body.next_cursor;
          if (pageSize === 0) escalated = true;
          continue;
        }
        if (!body.next) return out;
        if (seen.has(body.next)) {
          throw new Drive9Error(`list ${path}: server repeated the cursor ${JSON.stringify(body.next)}`);
        }
        seen.add(body.next);
        after = body.next;
        if (pageSize === 0) escalated = true;
        limit = LIST_PAGE_SIZE;
      }
    };
    try {
      return await walk(0);
    } catch (err) {
      if (escalated || !(err instanceof StatusError) || err.statusCode !== 413) throw err;
    }
    // The directory is above the server's single-response bound: walk it in pages.
    return walk(LIST_PAGE_SIZE);
  }

  async batchStat(paths: string[]): Promise<BatchStatResult[]> {
    if (paths.length === 0) return [];
    if (paths.length > MaxBatchStatPaths) {
      throw new Drive9Error(`batch stat: ${paths.length} paths exceeds limit of ${MaxBatchStatPaths}`);
    }
    const resp = await clientFetch(this, `${this.baseUrl}/v1/fs:batch-stat`, {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ paths }),
    });
    await checkError(resp);
    const body = (await resp.json()) as { results?: BatchStatResult[] };
    const results = body.results || [];
    if (results.length !== paths.length) {
      throw new Drive9Error(`batch stat: got ${results.length} results for ${paths.length} paths`);
    }
    return results;
  }

  async batchReadSmall(paths: string[], maxBytes = 0): Promise<BatchReadSmallResult[]> {
    if (paths.length === 0) return [];
    if (paths.length > MaxBatchReadSmallPaths) {
      throw new Drive9Error(`batch read-small: ${paths.length} paths exceeds limit of ${MaxBatchReadSmallPaths}`);
    }
    const resp = await clientFetch(this, `${this.baseUrl}/v1/fs:batch-read-small`, {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ paths, max_bytes: maxBytes }),
    });
    await checkError(resp);
    const body = (await resp.json()) as { results?: Array<Omit<BatchReadSmallResult, "data"> & { data?: string }> };
    const results = body.results || [];
    if (results.length !== paths.length) {
      throw new Drive9Error(`batch read-small: got ${results.length} results for ${paths.length} paths`);
    }
    return results.map((r, i) => {
      if (r.path !== paths[i]) {
        throw new Drive9Error(`batch read-small: result[${i}] path = ${r.path}, want ${paths[i]}`);
      }
      return { ...r, data: r.data ? new Uint8Array(Buffer.from(r.data, "base64")) : undefined };
    });
  }

  async batchWrite(items: BatchWriteItem[]): Promise<BatchWriteResult[]> {
    if (items.length === 0) return [];
    const maxItems = hasActiveLayerView(this) ? MaxLayerViewBatchWriteItems : MaxBatchWriteItems;
    if (items.length > maxItems) {
      throw new Drive9Error(`batch write: ${items.length} items exceeds limit of ${maxItems}`);
    }
    let totalBytes = 0;
    const wireItems = items.map((item) => {
      if ("tags" in item && item.tags !== undefined) throw new Drive9Error("batch write does not support tags");
      totalBytes += item.data.byteLength;
      if (totalBytes > MaxBatchWriteBytes) {
        throw new Drive9Error(`batch write: ${totalBytes} bytes exceeds limit of ${MaxBatchWriteBytes}`);
      }
      return {
        path: item.path,
        data: Buffer.from(item.data).toString("base64"),
        expected_revision: item.expectedRevision ?? -1,
        ...(item.mode != null ? { mode: item.mode, hasMode: true } : {}),
      };
    });
    const resp = await clientFetch(this, `${this.baseUrl}/v1/fs:batch-write`, {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ items: wireItems }),
    });
    await checkError(resp);
    const body = (await resp.json()) as { results?: BatchWriteResult[] };
    const results = body.results || [];
    if (results.length !== items.length) {
      throw new Drive9Error(`batch write: got ${results.length} results for ${items.length} items`);
    }
    for (let i = 0; i < results.length; i++) {
      if (results[i].path !== items[i].path) {
        throw new Drive9Error(`batch write: result[${i}] path = ${results[i].path}, want ${items[i].path}`);
      }
    }
    return results;
  }

  async stat(path: string): Promise<StatResult> {
    // A compressing proxy in front of the server may answer HEAD with Content-Encoding and
    // the compressed length, or with no Content-Length at all (fetch asks for gzip/br by
    // default), so ask for the bytes as they are. Where the header cannot be set (browsers)
    // or is ignored, the JSON stat answers instead.
    for (let attempt = 1; ; attempt++) {
      const head = await this.#head(path);
      if (head.sized) return head.result;
      // Everything from the JSON stat's one observation, so size and identity agree; it
      // has no mode, which HEAD gives only if both requests saw the same object.
      let meta: StatMetadataResult;
      try {
        meta = await this.statMetadata(path);
      } catch (err) {
        // A server without the JSON stat: HEAD's answer, its size marked unreliable.
        if (isUnsupportedStatMetadata(err)) return { ...head.result, degraded: true };
        throw err;
      }
      const id = head.result.resource_id;
      if (meta.isdir === head.result.isDir && (!meta.resource_id || !id || meta.resource_id === id)) {
        return {
          size: meta.size,
          isDir: meta.isdir,
          revision: meta.revision || 0,
          mtime: meta.mtime != null ? new Date(meta.mtime * 1000) : undefined,
          mode: head.result.mode,
          hasMode: head.result.hasMode,
          resource_id: meta.resource_id || undefined,
          nlink: meta.nlink || undefined,
          storage_type: meta.storage_type || head.result.storage_type,
          content_layout: meta.content_layout || head.result.content_layout,
        };
      }
      // The name was replaced between the two requests: observe it again.
      if (attempt === 3) throw new Drive9Error(`stat: ${path} kept changing while it was read`);
    }
  }

  /** The HEAD stat; `sized` is false when its size cannot be trusted (see stat). */
  async #head(path: string): Promise<{ result: StatResult; sized: boolean }> {
    const resp = await clientFetch(this, this.fsUrl(path), {
      method: "HEAD", headers: this.authHeaders({ "Accept-Encoding": "identity" }),
    });
    if (resp.status === 404) {
      throw new Drive9Error(`not found: ${path}`);
    }
    if (!resp.ok) {
      throw new StatusError(`HTTP ${resp.status}`, resp.status);
    }
    const isDir = resp.headers.get("x-dat9-isdir") === "true";
    const modeHeader = resp.headers.get("x-dat9-mode");
    const length = resp.headers.get("content-length")?.trim();
    const encoding = resp.headers.get("content-encoding")?.trim().toLowerCase();
    const revision = Number(resp.headers.get("x-dat9-revision") || "0");
    const mtimeHeader = resp.headers.get("x-dat9-mtime");
    const nlinkHeader = resp.headers.get("x-dat9-nlink");
    const storageTypeHeader = resp.headers.get("x-dat9-storage-type");
    const contentLayoutHeader = resp.headers.get("x-dat9-content-layout");
    return {
      sized: isDir || (!!length && /^\d+$/.test(length) && (!encoding || encoding === "identity")),
      result: {
        size: Number(length || "0"),
        isDir,
        revision,
        mtime: mtimeHeader ? new Date(Number(mtimeHeader) * 1000) : undefined,
        mode: modeHeader ? Number(modeHeader) : undefined,
        hasMode: modeHeader != null,
        resource_id: resp.headers.get("x-dat9-resource-id") || undefined,
        nlink: nlinkHeader ? Number(nlinkHeader) : undefined,
        storage_type: (storageTypeHeader as StorageType | null) || undefined,
        content_layout: (contentLayoutHeader as ContentLayout | null) || undefined,
      },
    };
  }

  async statMetadata(path: string): Promise<StatMetadataResult> {
    const resp = await clientFetch(this, `${this.fsUrl(path)}?stat=1`, { headers: this.authHeaders() });
    await checkError(resp);
    const contentType = resp.headers.get("content-type") || "";
    if (!contentType.toLowerCase().startsWith("application/json")) {
      throw new Drive9Error(`stat metadata fallback: unexpected Content-Type ${contentType}`);
    }
    const body = (await resp.json()) as StatMetadataResult;
    return {
      ...body,
      storage_type: body.storage_type || (resp.headers.get("x-dat9-storage-type") as StorageType | null) || undefined,
      content_layout: body.content_layout || (resp.headers.get("x-dat9-content-layout") as ContentLayout | null) || undefined,
      tags: body.tags || {},
    };
  }

  async statMetadataCompat(path: string): Promise<StatMetadataResult> {
    try {
      const out = await this.statMetadata(path);
      if (!out.isdir && out.resource_id && (!out.content_layout || !out.storage_type)) {
        try {
          // HEAD only: its headers are what is missing, not a size.
          const { result: head } = await this.#head(path);
          if (!head.isDir && head.resource_id && head.resource_id === out.resource_id) {
            if (!out.storage_type && head.storage_type) {
              out.storage_type = head.storage_type;
            }
            if (!out.content_layout && head.content_layout) {
              out.content_layout = head.content_layout;
            }
          }
        } catch {
          // Best-effort backfill against servers that omit layout on GET ?stat=1.
        }
      }
      return out;
    } catch (err) {
      if (!isUnsupportedStatMetadata(err)) throw err;
      // HEAD only: stat() could ask the JSON endpoint that just failed again.
      const { result: st } = await this.#head(path);
      return {
        size: st.size,
        isdir: st.isDir,
        resource_id: st.resource_id,
        nlink: st.nlink,
        revision: st.revision,
        mtime: st.mtime ? Math.floor(st.mtime.getTime() / 1000) : undefined,
        content_type: "",
        storage_type: st.storage_type,
        content_layout: st.content_layout,
        semantic_text: "",
        tags: {},
        degraded: true,
      };
    }
  }

  async delete(path: string): Promise<void> {
    const resp = await clientFetch(this, this.fsUrl(path), { method: "DELETE", headers: this.authHeaders() });
    await checkError(resp);
  }

  async deleteFile(path: string): Promise<void> {
    const resp = await clientFetch(this, `${this.fsUrl(path)}?kind=file`, { method: "DELETE", headers: this.authHeaders() });
    await checkError(resp);
  }

  async deleteDir(path: string): Promise<void> {
    const resp = await clientFetch(this, `${this.fsUrl(path)}?kind=dir`, { method: "DELETE", headers: this.authHeaders() });
    await checkError(resp);
  }

  async removeAll(path: string): Promise<void> {
    const url = `${this.fsUrl(path)}?recursive=1`;
    let backoff = 1000;
    for (let attempt = 0; ; attempt++) {
      const resp = await clientFetch(this, url, { method: "DELETE", headers: this.authHeaders() });
      if (resp.status === 503 && attempt < REMOVE_ALL_MAX_RETRIES) {
        const retryAfter = (resp.headers.get("retry-after") || "").trim();
        await resp.text().catch(() => "");
        throwIfClientScopeAborted(this);
        await scopedSleep(this, removeAllRetryDelay(retryAfter, backoff));
        backoff *= 2;
        continue;
      }
      await checkError(resp);
      return;
    }
  }

  async copy(srcPath: string, dstPath: string): Promise<void> {
    const headers = this.#sourcePathHeaders("X-Dat9-Copy-Source", srcPath);
    const resp = await clientFetch(this, `${this.fsUrl(dstPath)}?copy`, { method: "POST", headers });
    await checkError(resp);
  }

  async rename(oldPath: string, newPath: string): Promise<void> {
    const headers = this.#sourcePathHeaders("X-Dat9-Rename-Source", oldPath);
    const resp = await clientFetch(this, `${this.fsUrl(newPath)}?rename`, { method: "POST", headers });
    await checkError(resp);
  }

  #sourcePathHeaders(name: string, path: string): Record<string, string> {
    // Fetch headers reject arbitrary UTF-8/control characters and trim edge
    // whitespace. Keep ordinary ASCII compatible with older servers and use the server's
    // explicit path encoding for other valid filenames.
    return this.authHeaders(/[^\x20-\x7e]/.test(path) || path.trim() !== path
      ? { [name]: Buffer.from(path, "utf8").toString("base64url"), "X-Dat9-Path-Encoding": "base64url" }
      : { [name]: path });
  }

  async mkdir(path: string, mode = 0o755): Promise<void> {
    const suffix = mode === 0o755 ? "?mkdir" : `?mkdir&mode=${encodeURIComponent(String(mode))}`;
    const resp = await clientFetch(this, `${this.fsUrl(path)}${suffix}`, { method: "POST", headers: this.authHeaders() });
    await checkError(resp);
  }

  async chmod(path: string, mode: number): Promise<void> {
    const resp = await clientFetch(this, `${this.fsUrl(path)}?chmod`, {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ mode }),
    });
    await checkError(resp);
  }

  async sql(query: string): Promise<unknown[]> {
    const resp = await clientFetch(this, `${this.baseUrl}/v1/sql`, {
      method: "POST",
      headers: this.authHeaders({ "Content-Type": "application/json" }),
      body: JSON.stringify({ query }),
    });
    await checkError(resp);
    return (await resp.json()) as unknown[];
  }

  async grep(query: string, pathPrefix: string, limit = 0): Promise<SearchResult[]> {
    let url = `${this.fsUrl(pathPrefix)}?grep=${encodeURIComponent(query)}`;
    if (limit > 0) url += `&limit=${limit}`;
    const resp = await clientFetch(this, url, { headers: this.authHeaders() });
    await checkError(resp);
    return (await resp.json()) as SearchResult[];
  }

  async find(pathPrefix: string, params: Record<string, string> = {}): Promise<SearchResult[]> {
    const qs = new URLSearchParams({ find: "", ...params });
    const resp = await clientFetch(this, `${this.fsUrl(pathPrefix)}?${qs.toString()}`, { headers: this.authHeaders() });
    await checkError(resp);
    return (await resp.json()) as SearchResult[];
  }

  async writeStream(
    path: string,
    stream: ReadableStream<Uint8Array> | Uint8Array,
    size: number,
    options?: number | WriteOptions
  ): Promise<void> {
    return writeStreamImpl(this, path, stream, size, options);
  }

  async writeStreamWithSummary(
    path: string,
    stream: ReadableStream<Uint8Array> | Uint8Array,
    size: number,
    options?: number | WriteOptions
  ): Promise<UploadSummary> {
    return writeStreamWithSummaryImpl(this, path, stream, size, options);
  }

  async readStream(path: string): Promise<ReadableStream<Uint8Array>> {
    return readStreamImpl(this, path);
  }

  async readStreamRange(path: string, offset: number, length: number): Promise<ReadableStream<Uint8Array>> {
    return readStreamRangeImpl(this, path, offset, length);
  }

  async downloadToFile(remotePath: string, localPath: string): Promise<void> {
    const stream = await this.readStream(remotePath);
    const reader = stream.getReader();
    await new Promise<void>((resolve, reject) => {
      const out = fs.createWriteStream(localPath);
      out.on("error", reject);
      out.on("finish", resolve);
      void (async () => {
        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            if (!out.write(Buffer.from(value))) {
              await new Promise((drain) => out.once("drain", drain));
            }
          }
          out.end();
        } catch (err) {
          out.destroy();
          reject(err);
        }
      })();
    });
  }

  /**
   * Download a remote directory tree as a streaming tar.gz archive. The
   * returned ReadableStream can be piped to a file or stdout. Filtering uses
   * the same pattern forms as the Go CLI (subpath, prefix, exact/glob).
   */
  async archive(remoteDir: string, opts?: ArchiveOptions): Promise<ReadableStream<Uint8Array>> {
    return archiveImpl(this, remoteDir, opts ?? {});
  }

  /**
   * Download a remote directory tree to a local archive file (tar.gz by
   * default, or zip via opts.format). Convenience wrapper around archive().
   */
  async archiveToFile(remoteDir: string, localPath: string, opts?: ArchiveOptions): Promise<void> {
    return archiveToFileImpl(this, remoteDir, localPath, opts ?? {});
  }

  /**
   * Download an entire remote directory tree to a local directory.
   *
   * The local directory is created if it does not exist; if it exists it
   * must be a directory. Any pre-existing descendant path is treated as
   * a conflict and aborts the download before any file is written, so
   * downloadDir never overwrites or truncates existing local files.
   * Symlinks in the remote tree are rejected.
   *
   * If a download fails after the preflight phase, successfully-written
   * files and created directories remain on disk; cleanup is the caller's
   * responsibility.
   *
   * Mirrors the Go SDK's Client.DownloadDirCtx and the CLI's
   * `drive9 fs cp -r` remote→local path.
   *
   * Note: the preflight and mkdir phases use synchronous fs.*Sync calls
   * which block the Node.js event loop. For trees with many descendants
   * this may cause a brief stall in server-side contexts. The BFS walk
   * and parallel download phase are fully async.
   */
  async downloadDir(remotePath: string, localPath: string): Promise<void> {
    // Source must exist and be a directory.
    const info = await this.stat(remotePath);
    if (!info.isDir) {
      throw new Drive9Error(`downloadDir requires a directory source; ${remotePath} is a file`);
    }

    // Walk the remote tree via list() BFS, collecting relative dirs and
    // files BEFORE touching the local filesystem so a malformed listing
    // or transport error can't leave a partial dst dir.
    //
    // Note: unlike the Go SDK's walkRemoteTreeBFS (which honors
    // context.Context), this BFS loop has no AbortSignal cancellation
    // path. A cancelled operation will complete the walk before the
    // error surfaces. This is a known parity gap for future work.
    const dirs: string[] = []; // relative (slash-separated) dir paths
    const files: { remote: string; rel: string }[] = []; // relative file paths
    const queue: string[] = [""]; // relative paths to expand; "" = root
    while (queue.length > 0) {
      const rel = queue.shift()!;
      const absDir = rel === "" ? remotePath : `${remotePath}/${rel}`;
      const entries = await this.list(absDir);
      for (const e of entries) {
        const childRel = rel === "" ? e.name : `${rel}/${e.name}`;
        // Reject entry names that could escape localPath.
        joinLocalSafe(localPath, childRel);
        // Reject symlinks — same as the Go SDK's remoteInfoIsSymlink.
        if (e.hasMode && (e.mode! & 0o170000) === 0o120000) {
          throw new Drive9Error(`downloadDir does not support symlinks (path: ${childRel})`);
        }
        if (e.isDir) {
          dirs.push(childRel);
          queue.push(childRel);
        } else {
          files.push({ remote: `${remotePath}/${childRel}`, rel: childRel });
        }
      }
    }

    // Pre-resolve every local destination path using joinLocalSafe so
    // a malicious/malformed remote name (e.g. "../escape.txt") cannot
    // escape localPath.
    const dstFiles = files.map((f) => ({
      remote: f.remote,
      local: joinLocalSafe(localPath, f.rel),
    }));
    const dstDirs = dirs.map((d) => joinLocalSafe(localPath, d));

    // Destination root preflight.
    let dstExists = false;
    try {
      const dstInfo = fs.statSync(localPath);
      dstExists = true;
      if (!dstInfo.isDirectory()) {
        throw new Drive9Error(`local destination ${localPath} exists and is not a directory`);
      }
    } catch (err: unknown) {
      if (!isNodeError(err, "ENOENT")) throw err;
    }

    // Descendant preflight: any pre-existing dir/file under localPath
    // is a conflict. Uses lstatSync (not statSync) so a pre-existing
    // symlink also counts as a conflict — we don't want to follow a
    // symlink into someone else's directory.
    preflightLocalDestinations([...dstDirs, ...dstFiles.map((f) => f.local)]);

    // Create dst root if needed.
    if (!dstExists) {
      fs.mkdirSync(localPath, { recursive: true });
    }

    // Create descendant dirs in parent-before-child order (sorted by
    // path length). Empty dirs are preserved.
    dstDirs.sort((a, b) => a.length - b.length);
    for (const d of dstDirs) {
      fs.mkdirSync(d, { recursive: true });
    }

    // Bounded-parallel download. Sibling failures are collected; the
    // first error is re-thrown after all in-flight downloads settle.
    // If one or more downloads fail, successfully-written files and
    // created directories remain on disk; cleanup is the caller's
    // responsibility.
    const sem = new Semaphore(DOWNLOAD_DIR_CONCURRENCY);
    const errors: unknown[] = [];
    await Promise.all(
      dstFiles.map(async (f) => {
        await sem.acquire();
        try {
          await this.downloadToFile(f.remote, f.local);
        } catch (err) {
          errors.push(err);
        } finally {
          sem.release();
        }
      })
    );
    if (errors.length > 0) {
      throw errors[0];
    }
  }

  async resumeUpload(path: string, data: Uint8Array): Promise<void> {
    return resumeUploadImpl(this, path, data);
  }

  async patchFile(
    path: string,
    newSize: number,
    dirtyParts: number[],
    readPart: ReadPartFn,
    progress?: ProgressFn,
    partSize?: number
  ): Promise<void> {
    return patchFileImpl(this, path, newSize, dirtyParts, readPart, progress, partSize);
  }

  newStreamWriter(path: string, totalSize: number, options: number | WriteOptions = -1, abortOnError = true): StreamWriter {
    return new StreamWriter(this, path, totalSize, options, abortOnError);
  }

  async issueScopedToken(req: IssueScopedTokenRequest): Promise<IssueScopedTokenResponse> {
    return issueScopedToken(this, req);
  }

  async revokeScopedToken(tokenId: string): Promise<void> {
    return revokeScopedToken(this, tokenId);
  }

  async revokeScopedTokenByAPIKey(apiKey: string): Promise<void> {
    return revokeScopedTokenByAPIKey(this, apiKey);
  }

  async createVaultSecret(name: string, fields: Record<string, unknown>): Promise<import("./models.js").VaultSecret> {
    return createVaultSecret(this, name, fields);
  }

  async updateVaultSecret(name: string, fields: Record<string, unknown>): Promise<import("./models.js").VaultSecret> {
    return updateVaultSecret(this, name, fields);
  }

  async deleteVaultSecret(name: string): Promise<void> {
    return deleteVaultSecret(this, name);
  }

  async listVaultSecrets(): Promise<import("./models.js").VaultSecret[]> {
    return listVaultSecrets(this);
  }

  async issueVaultToken(agentId: string, taskId: string, scope: string[], ttlSeconds: number): Promise<import("./models.js").VaultTokenIssueResponse> {
    return issueVaultToken(this, agentId, taskId, scope, ttlSeconds);
  }

  async revokeVaultToken(tokenId: string): Promise<void> {
    return revokeVaultToken(this, tokenId);
  }

  async issueVaultGrant(req: VaultGrantIssueRequest): Promise<VaultGrantIssueResponse> {
    return issueVaultGrant(this, req);
  }

  async revokeVaultGrant(grantId: string, req: VaultGrantRevokeRequest = {}): Promise<void> {
    return revokeVaultGrant(this, grantId, req);
  }

  async queryVaultAudit(secretName?: string, limit?: number): Promise<import("./models.js").VaultAuditEvent[]> {
    return queryVaultAudit(this, secretName, limit);
  }

  async listReadableVaultSecrets(): Promise<string[]> {
    return listReadableVaultSecrets(this);
  }

  async readVaultSecret(name: string): Promise<Record<string, unknown>> {
    return readVaultSecret(this, name);
  }

  async readVaultSecretField(name: string, field: string): Promise<string> {
    return readVaultSecretField(this, name, field);
  }

  async readVaultSecretAsOwner(name: string): Promise<Record<string, unknown>> {
    return readVaultSecretAsOwner(this, name);
  }

  async readVaultSecretFieldAsOwner(name: string, field: string): Promise<string> {
    return readVaultSecretFieldAsOwner(this, name, field);
  }

  async watchEvents(actor: string, handler: EventHandler, options: WatchEventsOptions = {}): Promise<void> {
    return watchEvents(this, actor, handler, options);
  }

  async watchEventsWithLifecycle(
    actor: string,
    handler: EventHandler,
    lifecycle: EventLifecycle = {},
    options: WatchEventsOptions = {}
  ): Promise<void> {
    return watchEventsWithLifecycle(this, actor, handler, lifecycle, options);
  }

  async createLayer(req: LayerCreateRequest = {}): Promise<LayerInfo> {
    return createLayer(this, req);
  }

  async listLayers(options?: LayerListOptions): Promise<LayerListPage> {
    return listLayers(this, options);
  }

  async listAllLayers(): Promise<LayerInfo[]> {
    return listAllLayers(this);
  }

  async getLayer(ref: string): Promise<LayerInfo> {
    return getLayer(this, ref);
  }

  async forkLayer(ref: string, req: LayerForkRequest = {}): Promise<LayerInfo> {
    return forkLayer(this, ref, req);
  }

  async mergeLayer(ref: string): Promise<LayerMergeResult> {
    return mergeLayer(this, ref);
  }

  async deleteLayer(ref: string, options?: LayerDeleteOptions | boolean): Promise<LayerDeleteResult> {
    return deleteLayer(this, ref, options);
  }

  async bindLayerMount(layerId: string, req: LayerMountBindRequest): Promise<LayerMountLease> {
    return bindLayerMount(this, layerId, req);
  }

  async renewLayerMount(layerId: string, req: LayerMountRenewRequest): Promise<LayerMountLease> {
    return renewLayerMount(this, layerId, req);
  }

  async unbindLayerMount(layerId: string, req: LayerMountUnbindRequest): Promise<LayerMountUnbindResult> {
    return unbindLayerMount(this, layerId, req);
  }

  async upsertGitWorkspace(req: GitWorkspaceRequest): Promise<GitWorkspace> {
    return upsertGitWorkspace(this, req);
  }

  async getGitWorkspaceByRoot(rootPath: string): Promise<GitWorkspace> {
    return getGitWorkspaceByRoot(this, rootPath);
  }

  async getGitWorkspace(workspaceId: string): Promise<GitWorkspace> {
    return getGitWorkspace(this, workspaceId);
  }

  async deleteGitWorkspace(workspaceId: string): Promise<void> {
    return deleteGitWorkspace(this, workspaceId);
  }

  async listGitWorkspaces(): Promise<GitWorkspace[]> {
    return listGitWorkspaces(this);
  }

  async replaceGitTree(workspaceId: string, req: GitTreeReplaceRequest): Promise<void> {
    return replaceGitTree(this, workspaceId, req);
  }

  async listGitTree(workspaceId: string, commitSHA: string): Promise<GitTreeNode[]> {
    return listGitTree(this, workspaceId, commitSHA);
  }

  async upsertGitState(workspaceId: string, req: GitStateRequest): Promise<GitState> {
    return upsertGitState(this, workspaceId, req);
  }

  async getGitState(workspaceId: string): Promise<GitState> {
    return getGitState(this, workspaceId);
  }

  async putGitObjectPack(workspaceId: string, req: GitObjectPackRequest): Promise<GitObjectPack> {
    return putGitObjectPack(this, workspaceId, req);
  }

  async listGitObjectPacks(workspaceId: string): Promise<GitObjectPack[]> {
    return listGitObjectPacks(this, workspaceId);
  }

  async getGitObjectPack(workspaceId: string, packId: string): Promise<GitObjectPack> {
    return getGitObjectPack(this, workspaceId, packId);
  }

  async putGitOverlayEntry(workspaceId: string, req: GitOverlayEntryRequest): Promise<GitOverlayEntry> {
    return putGitOverlayEntry(this, workspaceId, req);
  }

  async getGitOverlayEntry(workspaceId: string, relPath: string): Promise<GitOverlayEntry> {
    return getGitOverlayEntry(this, workspaceId, relPath);
  }

  async listGitOverlayEntries(workspaceId: string): Promise<GitOverlayEntry[]> {
    return listGitOverlayEntries(this, workspaceId);
  }

  async createJournal(req: JournalCreateRequest): Promise<Journal> {
    return createJournal(this, req);
  }

  async appendJournalEntries(journalId: string, appendId: string, entries: JournalEntryInput[]): Promise<JournalAppendResponse> {
    return appendJournalEntries(this, journalId, appendId, entries);
  }

  async readJournalEntries(journalId: string, afterSeq = 0, limit = 0): Promise<JournalEntry[]> {
    return readJournalEntries(this, journalId, afterSeq, limit);
  }

  async searchJournal(req: JournalSearchRequest): Promise<JournalSearchMatch[]> {
    return searchJournal(this, req);
  }

  async verifyJournal(journalId: string): Promise<JournalVerifyResult> {
    return verifyJournal(this, journalId);
  }

  /**
   * Stages file and directory changes on an isolated view and publishes them
   * together to `main` when `fn` resolves, returning `fn`'s return value.
   *
   * Uses write-set conflict checks on modified paths and required parent
   * directories (`isMergeConflict`) and rejects transactions above the server's
   * merge budget before commit (`413 MERGE_TOO_LARGE`); it is not a serializable
   * database transaction and does not roll back external side effects or writes
   * on an outer `main` `Client`. Starting another `transaction` on an outer
   * `main` `Client` inside `fn` creates an independent Layer off `main` that
   * commits or aborts on its own.
   *
   * `options.ttlSeconds` (default `300`, max `3600`) sets the server lease
   * lifetime of the staging Layer rather than aborting `fn` directly; if the
   * Layer expires before merge, subsequent `tx` operations or `MergeLayer` fail
   * with `404 LAYER_NOT_FOUND` (and if cancellation or a transport, body-read,
   * or decode failure prevents reading `layer_id` from a `CreateLayer` response,
   * the server reclaims any created Layer when `ttlSeconds` expires). Pass
   * `options.signal` (e.g. `AbortSignal.timeout(...)`) to enforce a client-side
   * deadline across transaction control requests and `tx` operations (`options.signal`
   * does not interrupt `fn` directly while awaiting unrelated promises, so
   * non-`tx` work must observe the signal separately before cleanup can run),
   * and `await` every `tx` call and any `.then` / `.catch` / `.finally` chain or
   * `Promise.all` / `Promise.race` / `Promise.resolve` combinator wrapping `tx`
   * calls before returning from `fn`.
   */
  async transaction<T = void>(
    fn: (tx: Transaction) => Promise<T>,
    options?: TransactionOptions
  ): Promise<T> {
    return runTransactionImpl(this, fn, options);
  }
}

// joinLocalSafe joins a local base with a slash-separated relative
// segment, rejecting anything that would escape the base (`..`,
// absolute segments). This is needed because `rel` originates from
// server-supplied directory listings: a misbehaving or compromised
// server could return entry names like "../etc/passwd" and a naive
// path.join would write outside localPath.
function joinLocalSafe(base: string, rel: string): string {
  if (rel === "" || rel === ".") return base;
  if (rel.startsWith("/")) {
    throw new Drive9Error(`relative segment must not start with /: ${rel}`);
  }
  for (const seg of rel.split("/")) {
    if (seg === "..") {
      throw new Drive9Error(`relative segment must not contain ..: ${rel}`);
    }
  }
  // Resolve both sides to the same (absolute) coordinate system before
  // the prefix check, so a relative base like "downloaded" works just as
  // well as an absolute one like "/tmp/downloaded".
  const joined = path.resolve(path.join(base, rel));
  const cleanBase = path.resolve(base);
  if (cleanBase !== "" && !joined.startsWith(cleanBase + path.sep) && joined !== cleanBase) {
    throw new Drive9Error(`computed path ${joined} escapes base ${base}`);
  }
  return path.join(base, rel);
}

// preflightLocalDestinations checks every local destination path with
// lstatSync. Any path that exists aborts the download before any
// mkdir/download.
function preflightLocalDestinations(paths: string[]): void {
  const seen = new Set<string>();
  for (const p of paths) {
    if (seen.has(p)) continue;
    seen.add(p);
    try {
      fs.lstatSync(p);
      throw new Drive9Error(`local destination ${p} already exists; downloadDir refuses to overwrite`);
    } catch (err: unknown) {
      if (!isNodeError(err, "ENOENT")) throw err;
    }
  }
}

// isNodeError reports whether `err` is a Node.js filesystem error with
// the given code (e.g. "ENOENT"). Used to distinguish "path does not
// exist" from other stat/lstat failures.
function isNodeError(err: unknown, code: string): boolean {
  return err instanceof Error && (err as NodeJS.ErrnoException).code === code;
}

/** A failure of GET ?stat=1 that means the server (or a proxy) does not offer it. */
function isUnsupportedStatMetadata(err: unknown): boolean {
  const status = err instanceof StatusError ? err.statusCode : 0;
  return status === 400 || status === 405 || status === 501
    || (err instanceof Error && err.message.includes("stat metadata fallback"));
}
