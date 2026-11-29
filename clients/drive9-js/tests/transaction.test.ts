import * as fs from "node:fs";
import * as http from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import {
  Client,
  DefaultTransactionTTLSeconds,
  InvalidLayerViewRequestError,
  MaxTransactionCleanupTimeoutMs,
  MaxTransactionTTLSeconds,
  StatusError,
  TransactionAbortedError,
  TransactionClosedError,
  TransactionOutcomeUnknownError,
  TransactionPendingIOError,
  isMergeConflict,
  isTransactionAborted,
  isTransactionOutcomeUnknown,
} from "../src/index.js";

const TEST_LAYER_ID = "layer_01j8z4r9w3m5n7p9q2s4t6v8xz";

interface TestServerHandle {
  url: string;
  close: () => Promise<void>;
}

async function startServer(
  handler: (req: http.IncomingMessage, res: http.ServerResponse) => void
): Promise<TestServerHandle> {
  const srv = http.createServer(handler);
  await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", () => resolve()));
  const addr = srv.address() as { port: number };
  return {
    url: `http://127.0.0.1:${addr.port}`,
    close: () =>
      new Promise<void>((resolve) => {
        srv.closeAllConnections?.();
        srv.close(() => resolve());
      }),
  };
}

function sendJSON(res: http.ServerResponse, status: number, payload: unknown): void {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(payload));
}

function readReqBody(req: http.IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

describe("Client.transaction (v1.1)", () => {
  const activeServers: TestServerHandle[] = [];

  afterEach(async () => {
    while (activeServers.length > 0) {
      const s = activeServers.pop()!;
      await s.close();
    }
  });

  it("stages multi-file mutations in isolation and publishes atomically on merge", async () => {
    let mainFiles = new Map<string, Buffer>([["/workspace/old.txt", Buffer.from("v1")]]);
    const stagedFiles = new Map<string, Buffer>([["/workspace/old.txt", Buffer.from("v1")]]);
    let gotCreateBody: Record<string, unknown> | undefined;
    let deleteCount = 0;

    const srv = await startServer(async (req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      const viewPrefix = `/v1/views/${TEST_LAYER_ID}/v1/fs`;

      if (req.method === "POST" && u.pathname === "/v1/layers") {
        gotCreateBody = JSON.parse((await readReqBody(req)).toString("utf-8")) as Record<string, unknown>;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }

      if (u.pathname.startsWith(`${viewPrefix}/`)) {
        const fsPath = decodeURIComponent(u.pathname.slice(viewPrefix.length));
        if (req.method === "POST" && u.searchParams.has("mkdir")) {
          sendJSON(res, 200, { ok: true });
          return;
        }
        if (req.method === "POST" && u.searchParams.has("rename")) {
          const src = String(req.headers["x-dat9-rename-source"] || "");
          stagedFiles.set(fsPath, Buffer.from(stagedFiles.get(src) || []));
          stagedFiles.delete(src);
          sendJSON(res, 200, { ok: true });
          return;
        }
        if (req.method === "PUT") {
          stagedFiles.set(fsPath, await readReqBody(req));
          sendJSON(res, 200, { revision: 2 });
          return;
        }
        if (req.method === "GET") {
          const val = stagedFiles.get(fsPath);
          if (!val) {
            sendJSON(res, 404, { error: "not found", code: "NOT_FOUND" });
            return;
          }
          res.writeHead(200);
          res.end(val);
          return;
        }
        if (req.method === "DELETE") {
          stagedFiles.delete(fsPath);
          sendJSON(res, 200, { ok: true });
          return;
        }
      }

      if (u.pathname.startsWith("/v1/fs/")) {
        const fsPath = decodeURIComponent(u.pathname.slice("/v1/fs".length));
        const val = mainFiles.get(fsPath);
        if (!val) {
          sendJSON(res, 404, { error: "not found", code: "NOT_FOUND" });
          return;
        }
        res.writeHead(200);
        res.end(val);
        return;
      }

      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        mainFiles = new Map(stagedFiles);
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 3 });
        return;
      }

      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteCount++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        return;
      }

      res.writeHead(500);
      res.end("unexpected route");
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "test-key");
    const result = await client.transaction(
      async (tx) => {
        await tx.mkdir("/workspace/release");
        await tx.write("/workspace/release/draft.txt", new TextEncoder().encode("atomic-v2"));
        await tx.rename("/workspace/release/draft.txt", "/workspace/release/final.txt");
        await tx.delete("/workspace/old.txt");

        expect(new TextDecoder().decode(await tx.read("/workspace/release/final.txt"))).toBe("atomic-v2");
        expect(new TextDecoder().decode(await client.read("/workspace/old.txt"))).toBe("v1");
        await expect(client.read("/workspace/release/final.txt")).rejects.toThrow(StatusError);

        return { published: true };
      },
      { baseRootPath: "/workspace", name: "release-tx" }
    );

    expect(result).toEqual({
      value: { published: true },
      layerId: TEST_LAYER_ID,
      status: "merged",
      appliedPaths: 3,
    });
    expect(gotCreateBody?.ttl_seconds).toBe(DefaultTransactionTTLSeconds);
    expect(gotCreateBody?.base_root_path).toBe("/workspace");
    expect(deleteCount).toBe(0);
    expect(new TextDecoder().decode(await client.read("/workspace/release/final.txt"))).toBe("atomic-v2");
    await expect(client.read("/workspace/old.txt")).rejects.toThrow(StatusError);
  });

  it("enforces strict Phase 1 validation with zero network requests", async () => {
    let hits = 0;
    const srv = await startServer((_req, res) => {
      hits++;
      res.writeHead(500);
      res.end();
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "test-key");

    await expect(client.transaction(null as unknown as () => Promise<void>)).rejects.toThrow(
      InvalidLayerViewRequestError
    );
    await expect(
      client.transaction(async () => {}, [] as unknown as Record<string, unknown>)
    ).rejects.toThrow(InvalidLayerViewRequestError);

    const viewClient = client.withView({ layerId: TEST_LAYER_ID });
    await expect(viewClient.transaction(async () => {})).rejects.toThrow(InvalidLayerViewRequestError);

    for (const badTtl of [0, -1, MaxTransactionTTLSeconds + 1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(client.transaction(async () => {}, { ttlSeconds: badTtl })).rejects.toThrow(
        InvalidLayerViewRequestError
      );
    }

    for (const badCleanup of [0, -5, MaxTransactionCleanupTimeoutMs + 1, 2.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(client.transaction(async () => {}, { cleanupTimeoutMs: badCleanup })).rejects.toThrow(
        InvalidLayerViewRequestError
      );
    }

    const badOriginClient = new Client("ftp://example.com", "test-key");
    await expect(badOriginClient.transaction(async () => {})).rejects.toThrow(InvalidLayerViewRequestError);

    const ac = new AbortController();
    ac.abort(new Error("pre-canceled"));
    await expect(client.transaction(async () => {}, { signal: ac.signal })).rejects.toThrow("pre-canceled");

    expect(hits).toBe(0);
  });

  it("rejects redirects and surfaces unwrapped errors on CreateLayer", async () => {
    let redirectFollowed = 0;
    const srv1 = await startServer((req, res) => {
      if (req.url === "/redir") {
        redirectFollowed++;
        res.writeHead(200);
        res.end();
        return;
      }
      res.writeHead(307, { Location: "/redir" });
      res.end();
    });
    activeServers.push(srv1);

    const c1 = new Client(srv1.url, "k");
    await expect(c1.transaction(async () => {})).rejects.toThrow(/unexpected HTTP redirect 307/);
    expect(redirectFollowed).toBe(0);

    const srv2 = await startServer((_req, res) => {
      sendJSON(res, 503, { error: "layer create disabled", code: "LAYER_CREATE_DISABLED" });
    });
    activeServers.push(srv2);

    const c2 = new Client(srv2.url, "k");
    let caught: unknown;
    try {
      await c2.transaction(async () => {});
    } catch (e) {
      caught = e;
    }
    expect(caught).toBeInstanceOf(StatusError);
    expect((caught as StatusError).statusCode).toBe(503);
    expect((caught as StatusError).code).toBe("LAYER_CREATE_DISABLED");
    expect(isTransactionAborted(caught)).toBe(false);
    expect(isTransactionOutcomeUnknown(caught)).toBe(false);
  });

  it("detects un-awaited WriteStream blocked in input reader, open StreamWriter, and unread ReadStream", async () => {
    // 1. WriteStream blocked in caller input stream before any HTTP packet is sent.
    let fsHits = 0;
    let mergeHits = 0;
    let deleteHits = 0;

    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        return;
      }
      if (u.pathname.endsWith("/merge")) {
        mergeHits++;
        res.writeHead(200);
        res.end();
        return;
      }
      if (req.method === "GET" && u.pathname.startsWith(`/v1/views/${TEST_LAYER_ID}/v1/fs/`)) {
        res.writeHead(200);
        res.end("stream-payload");
        return;
      }
      fsHits++;
      sendJSON(res, 200, { revision: 1 });
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "k");
    let releasePull!: () => void;
    let pullEntered!: () => void;
    const enteredPromise = new Promise<void>((resolve) => {
      pullEntered = resolve;
    });
    const blockedStream = new ReadableStream<Uint8Array>({
      pull(controller) {
        pullEntered();
        return new Promise<void>((resolve) => {
          releasePull = () => {
            controller.close();
            resolve();
          };
        });
      },
    });

    let bgPromise!: Promise<void>;
    let err: unknown;
    try {
      await client.transaction(async (tx) => {
        bgPromise = tx.writeStream("/a.txt", blockedStream, 16);
        bgPromise.catch(() => {});
        await enteredPromise;
      });
    } catch (e) {
      err = e;
    } finally {
      releasePull?.();
      await bgPromise?.catch(() => {});
    }

    expect(isTransactionAborted(err)).toBe(true);
    expect((err as TransactionAbortedError).stage).toBe("inflight");
    expect((err as TransactionAbortedError).cause).toBeInstanceOf(TransactionPendingIOError);
    expect(fsHits).toBe(0);
    expect(mergeHits).toBe(0);
    expect(deleteHits).toBe(1);

    // 2. Open StreamWriter without complete/abort aborts with stage="inflight".
    await expect(
      client.transaction(async (tx) => {
        tx.newStreamWriter("/big.bin", 1024);
      })
    ).rejects.toMatchObject({
      name: "TransactionAbortedError",
      stage: "inflight",
    });
    expect(mergeHits).toBe(0);

    // 3. Unread ReadStream aborts with stage="inflight", whereas drained ReadStream merges.
    let leakedStream: ReadableStream<Uint8Array> | undefined;
    await expect(
      client.transaction(async (tx) => {
        leakedStream = await tx.readStream("/doc.txt");
      })
    ).rejects.toMatchObject({
      name: "TransactionAbortedError",
      stage: "inflight",
    });
    await leakedStream?.cancel().catch(() => {});
    expect(mergeHits).toBe(0);
  });

  it("blocks view rebinding/control routes on tx and enforces post-seal semantics on warm & cold caches", async () => {
    let statusHits = 0;
    let fsHits = 0;
    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "GET" && u.pathname === "/v1/status") {
        statusHits++;
        sendJSON(res, 200, { status: "ok", inline_threshold: 32768, max_upload_bytes: 10485760 });
        return;
      }
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 0 });
        return;
      }
      fsHits++;
      sendJSON(res, 200, { revision: 1 });
    });
    activeServers.push(srv);

    const warmClient = new Client(srv.url, "k");
    await warmClient.warm();
    expect(statusHits).toBe(1);

    let escapedTx!: Client;
    await warmClient.transaction(async (tx) => {
      escapedTx = tx;
      expect(tx).toBeInstanceOf(Client);
      expect(tx.viewBinding()).toEqual({ layerId: TEST_LAYER_ID, fence: 0 });
      expect(tx.baseURL()).toBe(srv.url);

      expect(() => tx.withView({ layerId: TEST_LAYER_ID })).toThrow(InvalidLayerViewRequestError);
      expect(() => tx.withView({ layerId: "" })).toThrow(InvalidLayerViewRequestError);
      await expect(tx.transaction(async () => {})).rejects.toThrow(InvalidLayerViewRequestError);
      await expect(tx.createLayer({ ttl_seconds: 60 })).rejects.toThrow(InvalidLayerViewRequestError);
      await expect(tx.mergeLayer(TEST_LAYER_ID)).rejects.toThrow(InvalidLayerViewRequestError);
      await expect(tx.deleteLayer(TEST_LAYER_ID)).rejects.toThrow(InvalidLayerViewRequestError);
      await expect(tx.rawPost("/v1/mounts", {})).rejects.toThrow(InvalidLayerViewRequestError);
    });

    // Post-seal error-returning methods fail with TransactionClosedError (even warmed status()!).
    await expect(escapedTx.status()).rejects.toThrow(TransactionClosedError);
    await expect(escapedTx.maxUploadBytes()).rejects.toThrow(TransactionClosedError);
    await expect(escapedTx.smallFileThresholdValue()).rejects.toThrow(TransactionClosedError);
    await expect(escapedTx.write("/after.txt", new Uint8Array([1]))).rejects.toThrow(TransactionClosedError);
    await expect(escapedTx.read("/after.txt")).rejects.toThrow(TransactionClosedError);
    await expect(escapedTx.readStreamRange("/after.txt", 0, 0)).rejects.toThrow(TransactionClosedError);

    const tmpLocal = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "d9-tx-")), "never-created.bin");
    await expect(escapedTx.downloadToFile("/remote.bin", tmpLocal)).rejects.toThrow(TransactionClosedError);
    expect(fs.existsSync(tmpLocal)).toBe(false);

    const sw = escapedTx.newStreamWriter("/sw.bin", 10);
    await expect(sw.writePart(1, new Uint8Array([1]))).rejects.toThrow(TransactionClosedError);
    await expect(sw.complete(1, new Uint8Array([1]))).rejects.toThrow(TransactionClosedError);

    // Post-seal non-error compatibility methods perform zero network requests.
    await escapedTx.warm();
    expect(escapedTx.cachedSmallFileThreshold()).toBe(32768);
    expect(statusHits).toBe(1);
    expect(fsHits).toBe(0);

    const coldClient = new Client(srv.url, "k");
    let coldEscaped!: Client;
    await coldClient.transaction(async (tx) => {
      coldEscaped = tx;
    });
    await coldEscaped.warm();
    expect(coldEscaped.cachedSmallFileThreshold()).toBe(50_000);
    expect(statusHits).toBe(1);
  });

  it("handles pre-MergeLayer signal abort, DeleteLayer payload validation, and onCleanupError", async () => {
    let mergeHits = 0;
    let deleteHits = 0;
    let gotForceQuery: string | null = null;
    const cleanupEvents: Array<{ layerId: string; err: unknown }> = [];

    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        gotForceQuery = u.searchParams.get("force");
        // Return malformed 200 {} to verify strict cleanup response validation!
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end("{}");
        return;
      }
      if (u.pathname.endsWith("/merge")) {
        mergeHits++;
      }
      res.writeHead(500);
      res.end();
    });
    activeServers.push(srv);

    const ac = new AbortController();
    const client = new Client(srv.url, "k");
    let caught: unknown;
    try {
      await client.transaction(
        async () => {
          ac.abort(new Error("caller-canceled-before-merge"));
        },
        {
          signal: ac.signal,
          onCleanupError: (layerId, err) => cleanupEvents.push({ layerId, err }),
        }
      );
    } catch (e) {
      caught = e;
    }

    expect(isTransactionAborted(caught)).toBe(true);
    expect(isTransactionOutcomeUnknown(caught)).toBe(false);
    expect((caught as TransactionAbortedError).stage).toBe("merge");
    expect((caught as TransactionAbortedError).cleanupError).toBeDefined();
    expect(gotForceQuery).toBeNull();
    expect(mergeHits).toBe(0);
    expect(deleteHits).toBe(1);
    expect(cleanupEvents).toHaveLength(1);
    expect(cleanupEvents[0].layerId).toBe(TEST_LAYER_ID);

    // Throwing or rejecting inside onCleanupError must preserve TransactionAbortedError (cause + cleanupError + layerId).
    const cbSentinel = new Error("callback-primary-failure");
    const hookBoom = new Error("hook-threw");
    let caughtSyncHook: unknown;
    try {
      await client.transaction(
        async () => {
          throw cbSentinel;
        },
        {
          onCleanupError: () => {
            throw hookBoom;
          },
        }
      );
    } catch (e) {
      caughtSyncHook = e;
    }
    expect(isTransactionAborted(caughtSyncHook)).toBe(true);
    expect((caughtSyncHook as TransactionAbortedError).layerId).toBe(TEST_LAYER_ID);
    expect((caughtSyncHook as TransactionAbortedError).stage).toBe("callback");
    expect((caughtSyncHook as TransactionAbortedError).cause).toBe(cbSentinel);
    expect((caughtSyncHook as TransactionAbortedError).cleanupError).toBeDefined();
    expect((caughtSyncHook as TransactionAbortedError).cleanupHookError).toBe(hookBoom);

    const asyncHookBoom = new Error("async-hook-rejected");
    let caughtAsyncHook: unknown;
    try {
      await client.transaction(
        async () => {
          throw cbSentinel;
        },
        {
          onCleanupError: async () => {
            throw asyncHookBoom;
          },
        }
      );
    } catch (e) {
      caughtAsyncHook = e;
    }
    expect(isTransactionAborted(caughtAsyncHook)).toBe(true);
    expect((caughtAsyncHook as TransactionAbortedError).cause).toBe(cbSentinel);
    expect((caughtAsyncHook as TransactionAbortedError).cleanupError).toBeDefined();
    expect((caughtAsyncHook as TransactionAbortedError).cleanupHookError).toBe(asyncHookBoom);
  });

  it("partitions MergeLayer outcomes exhaustively into Committed, Aborted, and OutcomeUnknown", async () => {
    // Bucket B: definite pre-commit rejections & keepOnConflict
    for (const tc of [
      { status: 409, body: { error: "conflict", code: "MERGE_CONFLICT" }, keep: false, wantPreserved: false, wantDel: 1, wantConflict: true },
      { status: 409, body: { error: "conflict", code: "MERGE_CONFLICT" }, keep: true, wantPreserved: true, wantDel: 0, wantConflict: true },
      { status: 409, body: { error: "mounted", code: "LAYER_MOUNTED_BUSY" }, keep: true, wantPreserved: false, wantDel: 1, wantConflict: false },
      { status: 413, body: { error: "too large", code: "MERGE_TOO_LARGE" }, keep: false, wantPreserved: false, wantDel: 1, wantConflict: false },
      { status: 404, body: { error: "expired", code: "LAYER_NOT_FOUND" }, keep: false, wantPreserved: false, wantDel: 1, wantConflict: false },
      { status: 405, body: { error: "method not allowed" }, keep: false, wantPreserved: false, wantDel: 1, wantConflict: false },
      { status: 415, body: { error: "unsupported media" }, keep: false, wantPreserved: false, wantDel: 1, wantConflict: false },
    ]) {
      let delCalls = 0;
      const srv = await startServer((req, res) => {
        const u = new URL(req.url || "/", "http://127.0.0.1");
        if (req.method === "POST" && u.pathname === "/v1/layers") {
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
          return;
        }
        if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
          sendJSON(res, tc.status, tc.body);
          return;
        }
        if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
          delCalls++;
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "reaping" });
          return;
        }
        res.writeHead(500);
        res.end();
      });
      activeServers.push(srv);

      const client = new Client(srv.url, "k");
      let err: unknown;
      try {
        await client.transaction(async () => {}, { keepOnConflict: tc.keep });
      } catch (e) {
        err = e;
      }
      expect(isTransactionAborted(err)).toBe(true);
      expect(isTransactionOutcomeUnknown(err)).toBe(false);
      expect(isMergeConflict(err)).toBe(tc.wantConflict);
      expect((err as TransactionAbortedError).preserved).toBe(tc.wantPreserved);
      expect((err as TransactionAbortedError).cleanupError).toBeUndefined();
      expect(delCalls).toBe(tc.wantDel);
    }

    // Bucket C: ambiguous statuses, redirects, malformed 200 JSON, and in-flight abort -> zero deleteLayer!
    for (const tc of [
      { status: 201, raw: JSON.stringify({ layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 }) },
      { status: 202, raw: "{}" },
      { status: 204, raw: "" },
      { status: 200, raw: "{}" },
      { status: 200, raw: "null" },
      { status: 200, raw: JSON.stringify({ layer_id: TEST_LAYER_ID, status: "merged" }) },
      { status: 200, raw: JSON.stringify({ layer_id: TEST_LAYER_ID, status: "merged", applied_paths: null }) },
      { status: 200, raw: JSON.stringify({ layer_id: TEST_LAYER_ID, status: "merged", applied_paths: -1 }) },
      { status: 200, raw: `{"layer_id":"${TEST_LAYER_ID}","status":"merged","applied_paths":1}{}` },
      { status: 302, raw: "", location: "/redir" },
      { status: 307, raw: "", location: "/redir" },
      { status: 404, raw: JSON.stringify({ error: "gateway 404" }) },
      { status: 408, raw: JSON.stringify({ error: "timeout" }) },
      { status: 410, raw: JSON.stringify({ error: "gone" }) },
      { status: 502, raw: "bad gateway" },
      { status: 504, raw: "gateway timeout" },
    ]) {
      let fnCalls = 0;
      let mergeCalls = 0;
      let delCalls = 0;
      let redirCalls = 0;
      const srv = await startServer((req, res) => {
        const u = new URL(req.url || "/", "http://127.0.0.1");
        if (u.pathname === "/redir") {
          redirCalls++;
          res.writeHead(200);
          res.end();
          return;
        }
        if (req.method === "POST" && u.pathname === "/v1/layers") {
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
          return;
        }
        if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
          mergeCalls++;
          const headers: Record<string, string> = {};
          if (tc.location) headers.Location = tc.location;
          res.writeHead(tc.status, headers);
          res.end(tc.raw);
          return;
        }
        if (req.method === "DELETE") {
          delCalls++;
        }
        res.writeHead(500);
        res.end();
      });
      activeServers.push(srv);

      const client = new Client(srv.url, "k");
      let err: unknown;
      try {
        await client.transaction(async () => {
          fnCalls++;
        });
      } catch (e) {
        err = e;
      }
      expect(isTransactionOutcomeUnknown(err)).toBe(true);
      expect(isTransactionAborted(err)).toBe(false);
      expect((err as TransactionOutcomeUnknownError).layerId).toBe(TEST_LAYER_ID);
      expect(fnCalls).toBe(1);
      expect(mergeCalls).toBe(1);
      expect(delCalls).toBe(0);
      expect(redirCalls).toBe(0);
    }

    // In-flight abort during MergeLayer -> OutcomeUnknown without deleteLayer.
    let inFlightDelCalls = 0;
    let releaseMerge!: () => void;
    let mergeEntered!: () => void;
    const mergeEnteredPromise = new Promise<void>((resolve) => {
      mergeEntered = resolve;
    });
    const srvTimeout = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        mergeEntered();
        releaseMerge = () => {
          res.destroy();
        };
        return;
      }
      if (req.method === "DELETE") {
        inFlightDelCalls++;
      }
      res.writeHead(500);
      res.end();
    });
    activeServers.push(srvTimeout);

    const ac = new AbortController();
    const timeoutClient = new Client(srvTimeout.url, "k");
    const txPromise = timeoutClient.transaction(async () => {}, { signal: ac.signal });
    await mergeEnteredPromise;
    ac.abort(new Error("in-flight-merge-timeout"));
    let timeoutErr: unknown;
    try {
      await txPromise;
    } catch (e) {
      timeoutErr = e;
    } finally {
      releaseMerge?.();
    }
    expect(isTransactionOutcomeUnknown(timeoutErr)).toBe(true);
    expect(inFlightDelCalls).toBe(0);
  });

  it("preserves proxy guards on fluent methods, tracks rawPost/rawDelete bodies, and drains StreamWriter/aborted streams", async () => {
    let fsMainPutHits = 0;
    let mergeHits = 0;
    let partUploadProceed!: () => void;
    let partUploadEntered!: () => void;
    const partUploadEnteredPromise = new Promise<void>((resolve) => {
      partUploadEntered = resolve;
    });

    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        mergeHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        return;
      }
      if (u.pathname.startsWith("/v1/fs/")) {
        fsMainPutHits++;
        sendJSON(res, 200, { revision: 1 });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/views/${TEST_LAYER_ID}/v1/fs/dir`) {
        sendJSON(res, 200, { ok: true });
        return;
      }
      if (req.method === "GET" && u.pathname === `/v1/views/${TEST_LAYER_ID}/v1/fs/chunked.bin`) {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.write(Buffer.from("chunk-1"));
        req.on("close", () => res.destroy());
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/views/${TEST_LAYER_ID}/v2/uploads/initiate`) {
        sendJSON(res, 200, {
          upload_id: "u1",
          key: "k1",
          part_size: 4,
          total_parts: 2,
          checksum_contract: { required: false },
        });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/views/${TEST_LAYER_ID}/v2/uploads/u1/presign`) {
        sendJSON(res, 200, { number: 1, url: `${srv.url}/s3-part-1` });
        return;
      }
      if (req.method === "PUT" && u.pathname === "/s3-part-1") {
        partUploadEntered();
        partUploadProceed = () => {
          res.writeHead(200, { ETag: '"e1"' });
          res.end();
        };
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/views/${TEST_LAYER_ID}/v2/uploads/u1/abort`) {
        sendJSON(res, 200, { status: "aborted" });
        return;
      }
      res.writeHead(500);
      res.end();
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "k");

    // 1. Fluent withSmallFileThreshold(n) retains managed proxy & blocks withView escape; consumed rawPost merges cleanly.
    const okRes = await client.transaction(async (tx) => {
      const chained = tx.withSmallFileThreshold(1024);
      expect(chained).toBe(tx);
      expect(() => chained.withView({ layerId: "" })).toThrow(InvalidLayerViewRequestError);
      await expect(chained.transaction(async () => {})).rejects.toBeInstanceOf(InvalidLayerViewRequestError);

      const rawResp = await chained.rawPost("/v1/fs/dir?mkdir=1", {});
      const parsed = (await rawResp.json()) as { ok?: boolean };
      expect(parsed.ok).toBe(true);
    });
    expect(okRes.status).toBe("merged");
    expect(fsMainPutHits).toBe(0);
    expect(mergeHits).toBe(1);

    // 2. Unread rawPost response body remains pending ("inflight") and never merges; cancel() afterwards resolves cleanly.
    let heldRawResp: Response | undefined;
    let rawPendingErr: unknown;
    try {
      await client.transaction(async (tx) => {
        heldRawResp = await tx.rawPost("/v1/fs/dir?mkdir=1", {});
      });
    } catch (e) {
      rawPendingErr = e;
    }
    await expect(heldRawResp?.body?.cancel()).resolves.toBeUndefined();
    expect(isTransactionAborted(rawPendingErr)).toBe(true);
    expect((rawPendingErr as TransactionAbortedError).stage).toBe("inflight");
    expect((rawPendingErr as TransactionAbortedError).cause).toBeInstanceOf(TransactionPendingIOError);
    expect(mergeHits).toBe(1);

    // 3. Outer signal abort on open readStream releases stream slot -> stage="merge" (not "inflight") and cancel() resolves cleanly.
    const ac = new AbortController();
    let heldStream: ReadableStream<Uint8Array> | undefined;
    let signalAbortErr: unknown;
    try {
      await client.transaction(
        async (tx) => {
          heldStream = await tx.readStream("/chunked.bin");
          await new Promise((r) => setTimeout(r, 10));
          ac.abort(new Error("caller-stop"));
        },
        { signal: ac.signal }
      );
    } catch (e) {
      signalAbortErr = e;
    }
    await expect(heldStream?.cancel()).resolves.toBeUndefined();
    expect(isTransactionAborted(signalAbortErr)).toBe(true);
    expect((signalAbortErr as TransactionAbortedError).stage).toBe("merge");
    expect(mergeHits).toBe(1);

    // 4. Concurrent StreamWriter.complete failure cannot prematurely release txGate while part 1 is still uploading.
    let bgPartPromise!: Promise<void>;
    let firstCompletePromise!: Promise<void>;
    let swPendingErr: unknown;
    try {
      await client.transaction(async (tx) => {
        const sw = tx.newStreamWriter("/stream.bin", 8);
        bgPartPromise = sw.writePart(1, new Uint8Array([1, 2, 3, 4]));
        bgPartPromise.catch(() => {});
        await partUploadEnteredPromise;
        firstCompletePromise = sw.complete(2, new Uint8Array([5, 6, 7, 8]));
        firstCompletePromise.catch(() => {});
        // Second concurrent complete throws synchronously ("stream writer is closing") and must NOT release txGate!
        await expect(sw.complete(2, new Uint8Array([5]))).rejects.toThrow(/closing/);
      });
    } catch (e) {
      swPendingErr = e;
    } finally {
      partUploadProceed?.();
      await Promise.allSettled([bgPartPromise, firstCompletePromise]);
    }
    expect(isTransactionAborted(swPendingErr)).toBe(true);
    expect((swPendingErr as TransactionAbortedError).stage).toBe("inflight");
    expect(mergeHits).toBe(1);
  });
});
