import type { Client } from "./client.js";
import { bodyInit } from "./compat.js";
import { checkError, Drive9Error, StatusError } from "./error.js";
import {
  initiateUploadV2WithLayout,
  isExtentLayoutMismatchError,
  isExtentUploadPlan,
  presignExtentChecksums,
  putExtentBlock,
  sha256Hex,
} from "./extent.js";
import type { CompletePart, PresignedPart, UploadPlanV2, WriteOptions } from "./models.js";
import { Semaphore } from "./utils.js";
import {
  UnsupportedInLayerViewError,
  assertClientTxOpen,
  clientFetch,
  getClientTxGate,
  hasActiveLayerView,
  presignedFetch,
} from "./view.js";

const UPLOAD_MAX_CONCURRENCY = 16;

interface StreamState {
  started: boolean;
  closing: boolean;
  completed: boolean;
  aborted: boolean;
  plan?: UploadPlanV2;
  uploaded: Map<number, CompletePart>;
  err?: Drive9Error;
}

export class StreamWriter {
  private client: Client;
  private path: string;
  private totalSize: number;
  private expectedRevision: number;
  private description: string;
  private tags?: Record<string, string>;
  private abortOnError: boolean;
  private state: StreamState;
  private sem: Semaphore;
  private inflight: number;
  private inflightZeroResolvers: (() => void)[];
  #txRelease?: () => void;
  #abortPromise?: Promise<void>;

  constructor(
    client: Client,
    path: string,
    totalSize: number,
    expectedRevision: number | WriteOptions = -1,
    abortOnError = true
  ) {
    this.client = client;
    this.path = path;
    this.totalSize = totalSize;
    if (typeof expectedRevision === "number") {
      this.expectedRevision = expectedRevision;
      this.description = "";
    } else {
      this.expectedRevision = expectedRevision.expectedRevision ?? -1;
      this.description = expectedRevision.description || "";
      this.tags = expectedRevision.tags;
    }
    this.abortOnError = abortOnError;
    this.state = {
      started: false,
      closing: false,
      completed: false,
      aborted: false,
      uploaded: new Map(),
    };
    this.sem = new Semaphore(UPLOAD_MAX_CONCURRENCY);
    this.inflight = 0;
    this.inflightZeroResolvers = [];
    const gate = getClientTxGate(client);
    if (gate) {
      try {
        this.#txRelease = gate.acquire();
      } catch (err) {
        this.state.err = err instanceof Drive9Error ? err : new Drive9Error(String(err));
      }
    }
  }

  #releaseTx(): void {
    if (this.#txRelease) {
      const rel = this.#txRelease;
      this.#txRelease = undefined;
      rel();
    }
  }

  async writePart(partNum: number, data: Uint8Array): Promise<void> {
    assertClientTxOpen(this.client);
    const opRelease = getClientTxGate(this.client)?.acquire();
    this.inflight++;
    try {
      if (this.state.err) {
        throw this.state.err;
      }
      if (partNum < 1) {
        throw new Drive9Error("part number must be >= 1");
      }
      if (hasActiveLayerView(this.client) && this.description) {
        throw new UnsupportedInLayerViewError("description metadata is unsupported in layer view");
      }
      if (this.state.completed) {
        throw new Drive9Error("stream writer already completed");
      }
      if (this.state.aborted) {
        throw new Drive9Error("stream writer already aborted");
      }
      if (this.state.closing) {
        throw new Drive9Error("stream writer is closing");
      }
      await this.#ensureInitiated();
      if (this.state.err) {
        throw this.state.err;
      }
      if (this.state.completed) {
        throw new Drive9Error("stream writer already completed");
      }
      if (this.state.aborted) {
        throw new Drive9Error("stream writer already aborted");
      }
      if (this.state.closing) {
        throw new Drive9Error("stream writer is closing");
      }

      await this.#uploadSinglePart(partNum, data);
    } finally {
      this.inflight--;
      if (this.inflight === 0) {
        for (const r of this.inflightZeroResolvers) r();
        this.inflightZeroResolvers = [];
      }
      opRelease?.();
    }
  }

  async #ensureInitiated(): Promise<void> {
    if (this.state.started) {
      return;
    }
    try {
      const plan = await this.initiate();
      this.state.plan = plan;
      this.state.started = true;
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      if (msg.includes("v2 upload API not available")) {
        throw new Drive9Error("streaming upload requires v2 protocol: v2 upload API not available");
      }
      throw new Drive9Error(`initiate stream upload: ${msg}`);
    }
  }

  async #uploadSinglePart(partNum: number, data: Uint8Array): Promise<void> {
    const plan = this.state.plan!;
    if (plan.total_parts && partNum > plan.total_parts) {
      throw new Drive9Error(
        `part number ${partNum} exceeds total_parts ${plan.total_parts}`
      );
    }
    if (this.state.uploaded.has(partNum)) {
      throw new Drive9Error(`part ${partNum} already uploaded`);
    }

    await this.sem.acquire();
    const client = this.client;
    const uploadId = plan.upload_id;
    try {
      if (isExtentUploadPlan(plan)) {
        const checksum = sha256Hex(data);
        const [p] = await presignExtentChecksums(client, uploadId, [{ number: partNum, checksum }]);
        if (!p.skip_upload) {
          try {
            await putExtentBlock(p.url, p.headers, data, client);
          } catch (err) {
            if (!(err instanceof StatusError && (err.statusCode === 403 || err.statusCode === 409 || err.statusCode === 412))) {
              throw err;
            }
            const [fresh] = await presignExtentChecksums(client, uploadId, [{ number: partNum, checksum }]);
            if (!fresh.skip_upload) {
              await putExtentBlock(fresh.url, fresh.headers, data, client);
            }
          }
        }
        this.state.uploaded.set(partNum, { number: partNum, etag: checksum });
      } else {
        const p = await presignOnePart(client, uploadId, partNum);
        const etag = await uploadOnePartV2(client, uploadId, p, data);
        this.state.uploaded.set(partNum, { number: partNum, etag });
      }
    } catch (e) {
      if (this.abortOnError && !this.state.aborted && !this.state.completed) {
        this.abort().catch(() => {});
      }
      const msg = e instanceof Error ? e.message : String(e);
      this.state.err = new Drive9Error(`upload part ${partNum}: ${msg}`);
      throw this.state.err;
    } finally {
      this.sem.release();
    }
  }

  async complete(finalPartNum: number, finalPartData: Uint8Array): Promise<void> {
    assertClientTxOpen(this.client);
    const opRelease = getClientTxGate(this.client)?.acquire();
    try {
      if (this.state.completed) {
        throw new Drive9Error("stream writer already completed");
      }
      if (this.state.aborted) {
        throw new Drive9Error("stream writer already aborted");
      }
      if (this.state.closing) {
        throw new Drive9Error("stream writer is closing");
      }
      this.state.closing = true;
      try {
        await this.waitInflight();

        if (this.state.err) {
          throw this.state.err;
        }
        if (this.state.aborted) {
          throw new Drive9Error("stream writer already aborted");
        }
        if (finalPartData.length > 0) {
          if (finalPartNum < 1) {
            throw new Drive9Error("part number must be >= 1");
          }
          if (hasActiveLayerView(this.client) && this.description) {
            throw new UnsupportedInLayerViewError("description metadata is unsupported in layer view");
          }
          await this.#ensureInitiated();
          await this.#uploadSinglePart(finalPartNum, finalPartData);
        }

        if (!this.state.started || !this.state.plan) {
          throw new Drive9Error("stream writer was never started");
        }
        if (this.state.err) {
          throw this.state.err;
        }

        const plan = this.state.plan;
        if (this.state.uploaded.size === 0) {
          throw new Drive9Error("no parts uploaded in stream upload");
        }
        const maxPart = Math.max(...this.state.uploaded.keys());
        const parts: CompletePart[] = [];
        for (let i = 1; i <= maxPart; i++) {
          const part = this.state.uploaded.get(i);
          if (!part) {
            throw new Drive9Error(`missing part ${i} in stream upload`);
          }
          parts.push(part);
        }

        await completeUploadV2(this.client, plan.upload_id, parts, this.tags);
        this.state.completed = true;
      } finally {
        await this.waitInflight();
        if (this.#abortPromise) {
          await this.#abortPromise.catch(() => {});
        }
        this.#releaseTx();
      }
    } finally {
      opRelease?.();
    }
  }

  async abort(): Promise<void> {
    if (this.state.completed) return;
    if (this.#abortPromise) {
      await this.#abortPromise;
      return;
    }
    if (this.state.aborted) return;

    const gate = getClientTxGate(this.client);
    const opRelease = gate && !gate.isClosed() ? gate.acquire() : undefined;
    const ownsClosing = !this.state.closing;
    this.state.closing = true;
    this.state.aborted = true;
    this.#abortPromise = (async () => {
      try {
        await this.waitInflight();
        if (this.state.plan && !gate?.isClosed()) {
          await abortUploadV2(this.client, this.state.plan.upload_id);
        }
      } finally {
        if (ownsClosing) {
          this.#releaseTx();
        }
        opRelease?.();
      }
    })();
    await this.#abortPromise;
  }

  private async waitInflight(): Promise<void> {
    if (this.inflight === 0) return;
    await new Promise<void>((resolve) => this.inflightZeroResolvers.push(resolve));
  }

  private async initiate(): Promise<UploadPlanV2> {
    try {
      return await initiateUploadV2WithLayout(
        this.client,
        this.path,
        this.totalSize,
        this.expectedRevision,
        this.description,
        ""
      );
    } catch (err) {
      if (isExtentLayoutMismatchError(err)) {
        return initiateUploadV2WithLayout(
          this.client,
          this.path,
          this.totalSize,
          this.expectedRevision,
          this.description,
          "extent"
        );
      }
      throw err;
    }
  }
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
