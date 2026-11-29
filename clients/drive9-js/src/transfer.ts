import type { Client } from "./client.js";
import { bodyInit } from "./compat.js";
import { Drive9Error, StatusError, checkError } from "./error.js";
import {
  ExtentPresignUnsupportedError,
  ResourceMismatchError,
  abortUploadV2BestEffort,
  initiateUploadV2WithLayout,
  isExtentLayoutMismatchError,
  isExtentUploadPlan,
  mayBeExtentDirectWriteRejection,
  parseExtentReadPlanResponse,
  serveExtentPlanStream,
  uploadExtentSequentialImpl,
  validateRequestedWriteLayout,
  writeDirectOnlyImpl,
  writeExtentBytesImpl,
  type InternalWriteOptions,
} from "./extent.js";
import type {
  CompletePart,
  PresignedPart,
  UploadMeta,
  UploadPlan,
  UploadPlanV2,
  UploadSummary,
} from "./models.js";
import { Semaphore } from "./utils.js";
import {
  UnsupportedInLayerViewError,
  clientFetch,
  fetchViewObjectRedirect,
  getClientViewBinding,
  presignedFetch,
  rewriteRequestForView,
  hasActiveLayerView,
} from "./view.js";

const PART_SIZE = 8 * 1024 * 1024;
const UPLOAD_MAX_CONCURRENCY = 16;
const UPLOAD_MAX_BUFFER_BYTES = 256 * 1024 * 1024;

function uploadParallelism(partSize: number): number {
  const byMemory = Math.max(1, Math.floor(UPLOAD_MAX_BUFFER_BYTES / partSize));
  return Math.min(byMemory, UPLOAD_MAX_CONCURRENCY);
}

// CRC32C lookup table (Castagnoli polynomial)
const CRC32C_TABLE = new Int32Array(256);
(function initTable() {
  for (let i = 0; i < 256; i++) {
    let crc = i;
    for (let j = 0; j < 8; j++) {
      crc = crc & 1 ? (crc >>> 1) ^ 0x82f63b78 : crc >>> 1;
    }
    CRC32C_TABLE[i] = crc;
  }
})();

function bytesToBase64(bytes: Uint8Array): string {
  const binString = Array.from(bytes, (b) => String.fromCharCode(b)).join("");
  return (globalThis as any).btoa(binString);
}

export function computeCrc32c(data: Uint8Array): string {
  let crc = ~0;
  for (let i = 0; i < data.length; i++) {
    crc = (crc >>> 8) ^ CRC32C_TABLE[(crc ^ data[i]) & 0xff];
  }
  crc = ~crc >>> 0;
  return bytesToBase64(
    new Uint8Array([
      (crc >>> 24) & 0xff,
      (crc >>> 16) & 0xff,
      (crc >>> 8) & 0xff,
      crc & 0xff,
    ])
  );
}

async function streamToUint8Array(stream: ReadableStream<Uint8Array>, size: number): Promise<Uint8Array> {
  const result = new Uint8Array(size);
  let offset = 0;
  const reader = stream.getReader();
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    result.set(value, offset);
    offset += value.length;
  }
  return result.slice(0, offset);
}

async function fetchReadPlan(client: Client, path: string, range?: string) {
  const headers = client["authHeaders"]({ "X-Dat9-Extent-Read-Plan": "1", ...(range && { Range: range }) });
  const req = rewriteRequestForView(getClientViewBinding(client), client.fsUrl(path), {
    method: "GET",
    headers,
    redirect: "manual",
  });
  const resp = await presignedFetch(client, req.url, req.init);
  return { resp, sourceUrl: resp.url || req.url };
}

export async function readStreamImpl(client: Client, path: string): Promise<ReadableStream<Uint8Array>> {
  const { resp, sourceUrl } = await fetchReadPlan(client, path);
  const status = resp.status;
  if (status === 302 || status === 307) {
    const location = resp.headers.get("location") || resp.headers.get("Location");
    if (!location) throw new Drive9Error("302 without Location header");
    const resp2 = await fetchViewObjectRedirect(client, sourceUrl, location);
    await checkError(resp2);
    if (!resp2.body) throw new Drive9Error("empty response body");
    return resp2.body;
  }
  if (status < 300 && resp.headers.get("x-dat9-content-layout") === "extent") {
    const plan = await parseExtentReadPlanResponse(resp);
    return serveExtentPlanStream(client, path, plan, -1, -1);
  }
  await checkError(resp);
  if (!resp.body) throw new Drive9Error("empty response body");
  return resp.body;
}

export async function readStreamRangeImpl(
  client: Client,
  path: string,
  offset: number,
  length: number
): Promise<ReadableStream<Uint8Array>> {
  if (offset < 0) {
    throw new Drive9Error("read offset must be >= 0");
  }
  if (length < 0) {
    throw new Drive9Error("read length must be >= 0");
  }
  if (length === 0) {
    return new ReadableStream({
      start(controller) {
        controller.close();
      },
    });
  }
  const rangeHeader = `bytes=${offset}-${offset + length - 1}`;
  const { resp, sourceUrl } = await fetchReadPlan(client, path, rangeHeader);
  const status = resp.status;
  if (status === 302 || status === 307) {
    const location = resp.headers.get("location") || resp.headers.get("Location");
    if (!location) throw new Drive9Error("302 without Location header");
    const resp2 = await fetchViewObjectRedirect(client, sourceUrl, location, { Range: rangeHeader });
    if (resp2.status === 416) {
      await resp2.text().catch(() => "");
      return new ReadableStream({ start(c) { c.close(); } });
    }
    await checkError(resp2);
    if (!resp2.body) throw new Drive9Error("empty response body");
    if (resp2.status === 206) return sliceStream(resp2.body, 0, length);
    // 200: server ignored range; slice locally
    return sliceStream(resp2.body, offset, length);
  }
  if (status === 416) {
    await resp.text().catch(() => "");
    return new ReadableStream({ start(c) { c.close(); } });
  }
  if (status < 300 && resp.headers.get("x-dat9-content-layout") === "extent") {
    const plan = await parseExtentReadPlanResponse(resp);
    return serveExtentPlanStream(client, path, plan, length, offset + length - 1);
  }
  if (resp.status >= 300) {
    await checkError(resp);
    throw new StatusError(`HTTP ${resp.status}`, resp.status);
  }
  if (!resp.body) throw new Drive9Error("empty response body");
  if (status === 206) {
    return sliceStream(resp.body, 0, length);
  }
  return sliceStream(resp.body, offset, length);
}

async function sliceStream(body: ReadableStream<Uint8Array>, offset: number, length: number): Promise<ReadableStream<Uint8Array>> {
  const reader = body.getReader();
  let skipped = 0;
  let emitted = 0;
  return new ReadableStream({
    pull(controller) {
      return reader.read().then(({ done, value }) => {
        if (done) {
          controller.close();
          return;
        }
        let buf = value;
        if (skipped < offset) {
          const toSkip = Math.min(buf.length, offset - skipped);
          buf = buf.subarray(toSkip);
          skipped += toSkip;
        }
        if (emitted < length) {
          const toEmit = Math.min(buf.length, length - emitted);
          if (toEmit > 0) {
            controller.enqueue(buf.subarray(0, toEmit));
            emitted += toEmit;
          }
        }
        if (emitted >= length) {
          controller.close();
          reader.cancel().catch(() => {});
        }
      });
    },
    cancel() {
      return reader.cancel();
    },
  });
}

export async function writeStreamImpl(
  client: Client,
  path: string,
  stream: ReadableStream<Uint8Array> | Uint8Array,
  size: number,
  options?: number | InternalWriteOptions
): Promise<void> {
  await writeStreamWithSummaryImpl(client, path, stream, size, options);
}

export async function writeStreamWithSummaryImpl(
  client: Client,
  path: string,
  stream: ReadableStream<Uint8Array> | Uint8Array,
  size: number,
  options?: number | InternalWriteOptions
): Promise<UploadSummary> {
  const opts = normalizeWriteOptions(options);
  if (hasActiveLayerView(client) && opts.description) {
    throw new UnsupportedInLayerViewError("description metadata is unsupported in layer view");
  }
  validateRequestedWriteLayout(opts.layout);
  const started = new Date();
  const threshold = client["smallFileThreshold"];
  let data: Uint8Array;
  let effectiveSize: number;
  if (stream instanceof Uint8Array) {
    // The byte length is authoritative for an in-memory buffer, so ignore a
    // missing/incorrect `size` argument: JS callers routinely omit it, and
    // an `undefined` size otherwise fails every `size < threshold` check and
    // silently routes a small file through multipart/S3 instead of inline.
    data = stream;
    effectiveSize = data.length;
  } else {
    if (typeof size !== "number" || !Number.isFinite(size) || size < 0) {
      throw new Error(
        `writeStreamWithSummary requires a finite non-negative size for a ReadableStream, got ${String(size)}`
      );
    }
    data = await streamToUint8Array(stream, size);
    effectiveSize = data.length;
  }

  const forceExtent = opts.layout === "extent" || (!opts.layout && opts.targetLayout === "extent");
  if (forceExtent && effectiveSize === 0) {
    const res = await writeExtentBytesImpl(client, path, data, opts);
    return uploadSummary(path, 0, "extent_v2", started, res.partSize || undefined, res.totalParts, res.uploadedParts);
  }
  if (!forceExtent && (effectiveSize === 0 || effectiveSize < threshold)) {
    try {
      await writeDirectOnlyImpl(client, path, data, opts);
      return uploadSummary(path, effectiveSize, "direct_put", started);
    } catch (err) {
      if (opts.layout !== "single" && mayBeExtentDirectWriteRejection(err, opts.expectedRevision)) {
        let isExtentTarget = false;
        try {
          const st = await client.stat(path);
          isExtentTarget = !st.isDir && st.content_layout === "extent";
        } catch {
          throw err;
        }
        if (isExtentTarget) {
          const res = await writeExtentBytesImpl(client, path, data, opts);
          return uploadSummary(
            path,
            effectiveSize,
            "extent_v2",
            started,
            res.partSize || undefined,
            res.totalParts,
            res.uploadedParts
          );
        }
      }
      throw err;
    }
  }

  const wantExtent = forceExtent || (opts.layout !== "single" && opts.targetLayout !== "single");
  if (wantExtent) {
    let plan: UploadPlanV2 | undefined;
    try {
      plan = await initiateUploadV2WithLayout(
        client,
        path,
        data.length,
        opts.expectedRevision,
        opts.description || "",
        "extent",
        opts.expectedResourceId
      );
    } catch (initErr) {
      if (opts.layout === "extent") {
        throw initErr;
      }
      const msg = initErr instanceof Error ? initErr.message : String(initErr);
      if (msg.includes("v2 upload API not available")) {
        if (opts.expectedResourceId) {
          throw new ResourceMismatchError(path);
        }
        const v1Plan = await writeStreamV1(client, path, data, opts);
        return uploadSummary(path, effectiveSize, "multipart_v1", started, v1Plan.part_size, v1Plan.parts.length, v1Plan.parts.length);
      }
      if (!isExtentLayoutMismatchError(initErr)) {
        throw initErr;
      }
    }

    if (plan) {
      if (isExtentUploadPlan(plan) || (opts.layout === "extent" && !plan.key)) {
        try {
          const { uploadedParts } = await uploadExtentSequentialImpl(client, plan, data, opts.tags);
          return uploadSummary(path, effectiveSize, "extent_v2", started, plan.part_size, plan.total_parts, uploadedParts);
        } catch (extErr) {
          await abortUploadV2BestEffort(client, plan.upload_id);
          if (opts.layout === "extent" || !(extErr instanceof ExtentPresignUnsupportedError)) {
            throw extErr;
          }
        }
      } else {
        if (opts.layout === "extent") {
          await abortUploadV2BestEffort(client, plan.upload_id);
          throw new Drive9Error(`server ignored layout=extent on ${path}`);
        }
        try {
          const parts = await uploadPartsV2(client, plan, data);
          await completeUploadV2(client, plan.upload_id, parts, opts.tags);
          return uploadSummary(path, effectiveSize, "multipart_v2", started, plan.part_size, plan.total_parts, plan.total_parts);
        } catch (classicErr) {
          await abortUploadV2BestEffort(client, plan.upload_id);
          throw classicErr;
        }
      }
    }
  }

  try {
    const plan = await writeStreamV2(client, path, data, opts);
    return uploadSummary(path, effectiveSize, "multipart_v2", started, plan.part_size, plan.total_parts, plan.total_parts);
  } catch (err) {
    if (!opts.layout && isExtentLayoutMismatchError(err)) {
      const res = await writeExtentBytesImpl(client, path, data, opts);
      return uploadSummary(path, effectiveSize, "extent_v2", started, res.partSize || undefined, res.totalParts, res.uploadedParts);
    }
    const msg = err instanceof Error ? err.message : String(err);
    if (opts.layout !== "extent" && msg.includes("v2 upload API not available")) {
      if (opts.expectedResourceId) {
        throw new ResourceMismatchError(path);
      }
      const plan = await writeStreamV1(client, path, data, opts);
      return uploadSummary(path, effectiveSize, "multipart_v1", started, plan.part_size, plan.parts.length, plan.parts.length);
    } else {
      throw err;
    }
  }
}

function normalizeWriteOptions(options?: number | InternalWriteOptions): Required<Pick<InternalWriteOptions, "expectedRevision">> & Omit<InternalWriteOptions, "expectedRevision"> {
  if (typeof options === "number") return { expectedRevision: options };
  return {
    expectedRevision: options?.expectedRevision ?? -1,
    expectedResourceId: options?.expectedResourceId,
    tags: options?.tags,
    description: options?.description,
    layout: options?.layout,
    targetLayout: options?.targetLayout,
  };
}

function uploadSummary(
  path: string,
  size: number,
  mode: UploadSummary["mode"],
  started: Date,
  partSize?: number,
  totalParts?: number,
  uploadedParts?: number
): UploadSummary {
  const finished = new Date();
  return {
    type: "upload",
    mode,
    started_at: started.toISOString(),
    finished_at: finished.toISOString(),
    elapsed_seconds: (finished.getTime() - started.getTime()) / 1000,
    remote_path: path,
    total_bytes: size,
    part_size_bytes: partSize,
    total_parts: totalParts,
    uploaded_parts: uploadedParts,
  };
}

function expectedRevisionPayload(expectedRevision: number): { expected_revision?: number } {
  return expectedRevision >= 0 ? { expected_revision: expectedRevision } : {};
}

async function writeStreamV1(
  client: Client,
  path: string,
  data: Uint8Array,
  options: Required<Pick<InternalWriteOptions, "expectedRevision">> & Omit<InternalWriteOptions, "expectedRevision">
): Promise<UploadPlan> {
  const checksums = computePartChecksums(data, PART_SIZE);
  const plan = await initiateUpload(client, path, data.length, checksums, options.expectedRevision, options.description || "");
  await uploadPartsV1(client, plan, data);
  await completeUpload(client, plan.upload_id, options.tags);
  return plan;
}

async function writeStreamV2(
  client: Client,
  path: string,
  data: Uint8Array,
  options: Required<Pick<InternalWriteOptions, "expectedRevision">> & Omit<InternalWriteOptions, "expectedRevision">
): Promise<UploadPlanV2> {
  const plan = await initiateUploadV2WithLayout(
    client,
    path,
    data.length,
    options.expectedRevision,
    options.description || "",
    "",
    options.expectedResourceId
  );
  try {
    const parts = await uploadPartsV2(client, plan, data);
    await completeUploadV2(client, plan.upload_id, parts, options.tags);
    return plan;
  } catch (err) {
    await abortUploadV2(client, plan.upload_id);
    throw err;
  }
}

function computePartChecksums(data: Uint8Array, partSize: number): string[] {
  const count = Math.max(1, Math.ceil(data.length / partSize));
  const out: string[] = [];
  for (let i = 0; i < count; i++) {
    const start = i * partSize;
    const end = Math.min(start + partSize, data.length);
    out.push(computeCrc32c(data.subarray(start, end)));
  }
  return out;
}

async function initiateUpload(
  client: Client,
  path: string,
  size: number,
  checksums: string[],
  expectedRevision: number,
  description: string
): Promise<UploadPlan> {
  try {
    return await initiateUploadByBody(client, path, size, checksums, expectedRevision, description);
  } catch (err) {
    const status = err instanceof StatusError ? err.statusCode : 0;
    const msg = err instanceof Error ? err.message : String(err);
    if (status === 404 || status === 405) {
      return initiateUploadLegacy(client, path, size, checksums, expectedRevision, description);
    }
    if (status === 400 && msg.toLowerCase().includes("unknown upload action")) {
      return initiateUploadLegacy(client, path, size, checksums, expectedRevision, description);
    }
    throw err;
  }
}

async function initiateUploadByBody(
  client: Client,
  path: string,
  size: number,
  checksums: string[],
  expectedRevision: number,
  description: string
): Promise<UploadPlan> {
  const resp = await clientFetch(client, `${client.baseUrl}/v1/uploads/initiate`, {
    method: "POST",
    headers: client["authHeaders"]({ "Content-Type": "application/json" }),
    body: JSON.stringify({ path, total_size: size, part_checksums: checksums, ...expectedRevisionPayload(expectedRevision), description }),
  });
  if (resp.status === 202) {
    return (await resp.json()) as UploadPlan;
  }
  const text = await resp.text().catch(() => "");
  throw new StatusError(text || `HTTP ${resp.status}`, resp.status);
}

async function initiateUploadLegacy(
  client: Client,
  path: string,
  size: number,
  checksums: string[],
  expectedRevision: number,
  description: string
): Promise<UploadPlan> {
  const headers = client["authHeaders"]({ "Content-Type": "application/octet-stream" });
  headers["X-Dat9-Content-Length"] = String(size);
  if (checksums.length) headers["X-Dat9-Part-Checksums"] = checksums.join(",");
  if (expectedRevision >= 0) headers["X-Dat9-Expected-Revision"] = String(expectedRevision);
  if (description) headers["X-Dat9-Description"] = description;
  const resp = await clientFetch(client, client.fsUrl(path), { method: "PUT", headers });
  await checkError(resp);
  return (await resp.json()) as UploadPlan;
}

async function uploadPartsV1(client: Client, plan: UploadPlan, data: Uint8Array): Promise<void> {
  const parallelism = uploadParallelism(plan.part_size);
  const semaphore = new Semaphore(parallelism);
  const tasks: Promise<void>[] = [];
  for (const part of plan.parts) {
    const offset = (part.number - 1) * plan.part_size;
    const chunk = data.subarray(offset, offset + part.size);
    tasks.push(
      (async () => {
        await semaphore.acquire();
        try {
          await uploadOnePart(client, part.url, chunk, part.checksum_crc32c, part.headers);
        } finally {
          semaphore.release();
        }
      })()
    );
  }
  await Promise.all(tasks);
}

async function uploadOnePart(
  client: Client,
  url: string,
  data: Uint8Array,
  checksumCrc32c?: string,
  signedHeaders?: Record<string, unknown>
): Promise<void> {
  const checksum = checksumCrc32c || computeCrc32c(data);
  const headers: Record<string, string> = {};
  let shouldSendChecksum = true;
  if (signedHeaders) {
    for (const [k, v] of Object.entries(signedHeaders)) {
      if (typeof v === "string" && k.toLowerCase() !== "host") {
        headers[k] = v;
        if (k.toLowerCase() === "x-amz-checksum-crc32c" || k.toLowerCase() === "x-goog-hash") {
          shouldSendChecksum = false;
        }
      }
    }
  }
  // Only inject the S3-style CRC32C header when the server did not already
  // presign a checksum header (GCS signs CRC32C into x-goog-hash).
  if (shouldSendChecksum) {
    headers["x-amz-checksum-crc32c"] = checksum;
  }
  const resp = await presignedFetch(client, url, {
    method: "PUT",
    headers,
    body: bodyInit(data),
  });
  await checkError(resp);
}

async function completeUpload(client: Client, uploadId: string, tags?: Record<string, string>): Promise<void> {
  const body = tags != null ? JSON.stringify({ tags }) : undefined;
  const resp = await clientFetch(client, `${client.baseUrl}/v1/uploads/${uploadId}/complete`, {
    method: "POST",
    headers: client["authHeaders"](tags != null ? { "Content-Type": "application/json" } : undefined),
    body,
  });
  await checkError(resp);
}

async function uploadPartsV2(client: Client, plan: UploadPlanV2, data: Uint8Array): Promise<CompletePart[]> {
  const psize = plan.part_size;
  const totalParts = Math.max(1, Math.ceil(data.length / psize));
  const parallelism = uploadParallelism(psize);
  const semaphore = new Semaphore(parallelism);
  const tasks: Promise<CompletePart>[] = [];
  const results: (CompletePart | undefined)[] = new Array(totalParts).fill(undefined);

  for (let i = 1; i <= totalParts; i++) {
    const num = i;
    tasks.push(
      (async () => {
        await semaphore.acquire();
        try {
          const offset = (num - 1) * psize;
          const chunk = data.subarray(offset, Math.min(offset + psize, data.length));
          const presigned = await presignOnePart(client, plan.upload_id, num);
          const etag = await uploadOnePartV2(client, plan.upload_id, presigned, chunk);
          const part: CompletePart = { number: num, etag };
          results[num - 1] = part;
          return part;
        } finally {
          semaphore.release();
        }
      })()
    );
  }
  await Promise.all(tasks);
  return results.filter((p): p is CompletePart => p !== undefined);
}

async function presignOnePart(client: Client, uploadId: string, partNumber: number): Promise<PresignedPart> {
  const resp = await clientFetch(client, `${client.baseUrl}/v2/uploads/${uploadId}/presign`, {
    method: "POST",
    headers: client["authHeaders"]({ "Content-Type": "application/json" }),
    body: JSON.stringify({ part_number: partNumber }),
  });
  await checkError(resp);
  return (await resp.json()) as PresignedPart;
}

async function uploadOnePartV2(
  client: Client,
  uploadId: string,
  part: PresignedPart,
  data: Uint8Array
): Promise<string> {
  const headers = presignedHeaders(part);
  let resp = await presignedFetch(client, part.url, { method: "PUT", headers, body: bodyInit(data) });
  if (resp.status === 403) {
    const fresh = await presignOnePart(client, uploadId, part.number);
    resp = await presignedFetch(client, fresh.url, { method: "PUT", headers: presignedHeaders(fresh), body: bodyInit(data) });
  }
  await checkError(resp);
  return resp.headers.get("etag") || "";
}

function presignedHeaders(part: PresignedPart): Record<string, string> {
  const headers: Record<string, string> = {};
  if (part.headers) {
    for (const [k, v] of Object.entries(part.headers)) {
      if (typeof v === "string") headers[k] = v;
    }
  }
  return headers;
}

async function completeUploadV2(client: Client, uploadId: string, parts: CompletePart[], tags?: Record<string, string>): Promise<void> {
  const resp = await clientFetch(client, `${client.baseUrl}/v2/uploads/${uploadId}/complete`, {
    method: "POST",
    headers: client["authHeaders"]({ "Content-Type": "application/json" }),
    body: JSON.stringify({ parts, tags }),
  });
  await checkError(resp);
}

async function abortUploadV2(client: Client, uploadId: string): Promise<void> {
  await clientFetch(client, `${client.baseUrl}/v2/uploads/${uploadId}/abort`, {
    method: "POST",
    headers: client["authHeaders"](),
  });
}

export async function resumeUploadImpl(
  client: Client,
  path: string,
  data: Uint8Array
): Promise<void> {
  const meta = await queryUpload(client, path);
  const checksums = computePartChecksums(data, PART_SIZE);
  const plan = await requestResume(client, meta.upload_id, checksums);
  if (plan.parts.length === 0) {
    await completeUpload(client, meta.upload_id);
    return;
  }
  await uploadMissingParts(client, plan, data);
  await completeUpload(client, meta.upload_id);
}

async function queryUpload(client: Client, path: string): Promise<UploadMeta> {
  const resp = await clientFetch(client, `${client.baseUrl}/v1/uploads?path=${encodeURIComponent(path)}&status=UPLOADING`, {
    headers: client["authHeaders"](),
  });
  await checkError(resp);
  const body = (await resp.json()) as { uploads?: UploadMeta[] };
  const uploads = body.uploads || [];
  const first = uploads[0];
  if (!first) throw new Drive9Error(`no active upload for ${path}`);
  return first;
}

async function requestResume(client: Client, uploadId: string, checksums: string[]): Promise<UploadPlan> {
  try {
    return await requestResumeByBody(client, uploadId, checksums);
  } catch (err) {
    const status = err instanceof StatusError ? err.statusCode : 0;
    const msg = err instanceof Error ? err.message : String(err);
    if (status === 400 && msg.toLowerCase().includes("missing x-dat9-part-checksums header")) {
      return requestResumeLegacy(client, uploadId, checksums);
    }
    throw err;
  }
}

async function requestResumeByBody(client: Client, uploadId: string, checksums: string[]): Promise<UploadPlan> {
  const resp = await clientFetch(client, `${client.baseUrl}/v1/uploads/${uploadId}/resume`, {
    method: "POST",
    headers: client["authHeaders"]({ "Content-Type": "application/json" }),
    body: JSON.stringify({ part_checksums: checksums }),
  });
  const status = resp.status;
  if (status === 200 || status === 202) {
    return (await resp.json()) as UploadPlan;
  }
  const text = await resp.text().catch(() => "");
  throw new StatusError(text || `HTTP ${status}`, status);
}

async function requestResumeLegacy(client: Client, uploadId: string, checksums: string[]): Promise<UploadPlan> {
  const headers = client["authHeaders"]({ "Content-Type": "application/octet-stream" });
  if (checksums.length) headers["X-Dat9-Part-Checksums"] = checksums.join(",");
  const resp = await clientFetch(client, `${client.baseUrl}/v1/uploads/${uploadId}/resume`, {
    method: "POST",
    headers,
  });
  if (resp.status === 410) {
    throw new Drive9Error(`upload ${uploadId} has expired`);
  }
  await checkError(resp);
  return (await resp.json()) as UploadPlan;
}

async function uploadMissingParts(client: Client, plan: UploadPlan, data: Uint8Array): Promise<void> {
  const parallelism = uploadParallelism(plan.part_size);
  const semaphore = new Semaphore(parallelism);
  const tasks: Promise<void>[] = [];
  for (const part of plan.parts) {
    const offset = (part.number - 1) * plan.part_size;
    const chunk = data.subarray(offset, offset + part.size);
    tasks.push(
      (async () => {
        await semaphore.acquire();
        try {
          await uploadOnePart(client, part.url, chunk, part.checksum_crc32c, part.headers);
        } finally {
          semaphore.release();
        }
      })()
    );
  }
  await Promise.all(tasks);
}
