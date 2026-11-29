import { getEventListeners } from "node:events";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";

import {
  Client,
  DefaultTransactionTTLSeconds,
  Drive9Error,
  InvalidLayerViewRequestError,
  MaxLayerBaseRootBytes,
  MaxTransactionTTLSeconds,
  StatusError,
  TransactionClosedError,
  TransactionOutcomeUnknownError,
  TransactionPendingIOError,
  asTransactionOutcomeUnknown,
  isMergeConflict,
  isTransactionOutcomeUnknown,
  type Transaction,
} from "../src/index.js";
import { presignedFetch, setClientRequestScope } from "../src/view.js";

const TEST_LAYER_ID = "layer_01j8z6kh2w9x4p7r3t5v8y0b2d";

interface TestServer {
  url: string;
  close: () => Promise<void>;
}

async function startServer(
  handler: (req: http.IncomingMessage, res: http.ServerResponse) => void
): Promise<TestServer> {
  const srv = http.createServer(handler);
  await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", resolve));
  const { port } = srv.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    close: () =>
      new Promise<void>((resolve) => {
        srv.closeAllConnections?.();
        srv.close(() => resolve());
      }),
  };
}

function sendJSON(res: http.ServerResponse, status: number, payload: unknown): void {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    "Content-Type": "application/json",
    "Content-Length": Buffer.byteLength(body),
  });
  res.end(body);
}

function readBody(req: http.IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

describe("Client.transaction", () => {
  const activeServers: TestServer[] = [];

  afterEach(async () => {
    while (activeServers.length > 0) {
      const s = activeServers.pop();
      if (s) await s.close();
    }
  });

  it("validates inputs before issuing any HTTP request", async () => {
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
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(StatusError);
    expect((caught as StatusError).statusCode).toBe(503);
    expect((caught as StatusError).code).toBe("LAYER_CREATE_DISABLED");
    expect(isTransactionOutcomeUnknown(caught)).toBe(false);
  });

  it("stages mutations on narrow tx, publishes atomically, and returns Promise<T> directly", async () => {
    const mainFiles = new Map<string, Uint8Array>([["/base.txt", new TextEncoder().encode("from-main")]]);
    const stagedFiles = new Map<string, Uint8Array | null>();
    let createBody: Record<string, unknown> = {};
    let mergeHits = 0;
    let deleteHits = 0;

    const viewPrefix = `/v1/views/${TEST_LAYER_ID}`;
    const srv = await startServer(async (req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        createBody = JSON.parse((await readBody(req)).toString("utf8")) as Record<string, unknown>;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        mergeHits++;
        for (const [k, v] of stagedFiles.entries()) {
          if (v === null) mainFiles.delete(k);
          else mainFiles.set(k, v);
        }
        sendJSON(res, 200, {
          layer_id: TEST_LAYER_ID,
          status: "merged",
          applied_paths: stagedFiles.size,
        });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        return;
      }
      if (u.pathname.startsWith(`${viewPrefix}/v1/fs`)) {
        const sub = u.pathname.slice(viewPrefix.length);
        if (sub === "/v1/fs:batch-write" && req.method === "POST") {
          const payload = JSON.parse((await readBody(req)).toString("utf8")) as {
            items: Array<{ path: string; data: string }>;
          };
          const results = payload.items.map((item) => {
            stagedFiles.set(item.path, new Uint8Array(Buffer.from(item.data, "base64")));
            return { path: item.path, status: 200, revision: 2 };
          });
          sendJSON(res, 200, { results });
          return;
        }
        if (sub === "/v1/fs:batch-stat" && req.method === "POST") {
          const payload = JSON.parse((await readBody(req)).toString("utf8")) as { paths: string[] };
          sendJSON(res, 200, {
            results: payload.paths.map((p) => ({ path: p, status: 200, size: 5, isDir: false, revision: 1 })),
          });
          return;
        }
        if (sub === "/v1/fs:batch-read-small" && req.method === "POST") {
          const payload = JSON.parse((await readBody(req)).toString("utf8")) as { paths: string[] };
          sendJSON(res, 200, {
            results: payload.paths.map((p) => {
              const bytes = stagedFiles.get(p) ?? mainFiles.get(p) ?? new Uint8Array();
              return { path: p, status: 200, data: Buffer.from(bytes).toString("base64"), size: bytes.byteLength };
            }),
          });
          return;
        }
        const fsPath = decodeURIComponent(sub.slice("/v1/fs".length));
        if (req.method === "PUT") {
          stagedFiles.set(fsPath, new Uint8Array(await readBody(req)));
          sendJSON(res, 200, { revision: 1 });
          return;
        }
        if (req.method === "POST") {
          await readBody(req);
          if (u.searchParams.has("rename")) {
            const src = String(req.headers["x-dat9-rename-source"] || "");
            stagedFiles.set(fsPath, stagedFiles.get(src) ?? null);
            stagedFiles.set(src, null);
          } else if (u.searchParams.has("copy")) {
            const src = String(req.headers["x-dat9-copy-source"] || "");
            const data = stagedFiles.get(src) ?? mainFiles.get(src);
            if (data) stagedFiles.set(fsPath, new Uint8Array(data));
          } else if (u.searchParams.has("create")) {
            stagedFiles.set(fsPath, new Uint8Array());
            sendJSON(res, 200, { revision: 1 });
            return;
          }
          sendJSON(res, 200, { ok: true });
          return;
        }
        if (req.method === "DELETE") {
          stagedFiles.set(fsPath, null);
          sendJSON(res, 200, { ok: true });
          return;
        }
        if (req.method === "HEAD") {
          const data = stagedFiles.has(fsPath) ? stagedFiles.get(fsPath) : mainFiles.get(fsPath);
          if (!data) {
            res.writeHead(404);
            res.end();
            return;
          }
          res.writeHead(200, { "Content-Length": String(data.byteLength), "X-Dat9-Revision": "1" });
          res.end();
          return;
        }
        if (req.method === "GET") {
          if (u.searchParams.has("stat")) {
            sendJSON(res, 200, { size: 5, isdir: false, revision: 1, content_type: "text/plain", semantic_text: "", tags: {} });
            return;
          }
          if (u.searchParams.has("list")) {
            sendJSON(res, 200, { entries: [{ name: "final.txt", size: 5, isDir: false }] });
            return;
          }
          const data = stagedFiles.has(fsPath) ? stagedFiles.get(fsPath) : mainFiles.get(fsPath);
          if (!data) {
            sendJSON(res, 404, { error: "not found" });
            return;
          }
          if (req.headers.range) {
            res.writeHead(206);
            res.end(Buffer.from(data.subarray(0, 2)));
            return;
          }
          res.writeHead(200);
          res.end(Buffer.from(data));
          return;
        }
      }
      if (u.pathname.startsWith("/v1/fs/")) {
        const fsPath = decodeURIComponent(u.pathname.slice("/v1/fs".length));
        const data = mainFiles.get(fsPath);
        if (!data) {
          sendJSON(res, 404, { error: "not found" });
          return;
        }
        res.writeHead(200);
        res.end(Buffer.from(data));
        return;
      }
      res.writeHead(500);
      res.end();
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "test-key");
    let leakedTx!: Transaction;

    const out = await client.transaction(async (tx) => {
      leakedTx = tx;
      expect(tx.layerId).toBe(TEST_LAYER_ID);
      expect("withView" in tx).toBe(false);
      expect("newStreamWriter" in tx).toBe(false);
      expect("rawPost" in tx).toBe(false);

      await tx.mkdir("/rel");
      await tx.write("/rel/draft.txt", new TextEncoder().encode("alpha"));
      await tx.writeWithRevision("/rel/cas.txt", new TextEncoder().encode("cas"), 0);
      await tx.createFile("/rel/empty.txt");
      await tx.copy("/base.txt", "/rel/copied.txt");
      await tx.rename("/rel/draft.txt", "/rel/final.txt");
      await tx.symlink("final.txt", "/rel/link");
      await tx.hardlink("/rel/final.txt", "/rel/hard");
      await tx.chmod("/rel/final.txt", 0o644);
      await tx.deleteFile("/rel/empty.txt");
      await tx.deleteDir("/rel/sub");
      await tx.delete("/rel/hard");
      await tx.removeAll("/rel/link");

      expect(new TextDecoder().decode(await tx.read("/rel/final.txt"))).toBe("alpha");
      expect(new TextDecoder().decode(await tx.readAt("/rel/final.txt", 0, 2))).toBe("al");
      await expect(client.read("/rel/final.txt")).rejects.toThrow();

      await tx.stat("/rel/final.txt");
      await tx.statMetadata("/rel/final.txt");
      await tx.list("/rel");
      await tx.batchStat(["/rel/final.txt"]);
      await tx.batchReadSmall(["/rel/final.txt"], 1024);
      const bw = await tx.batchWrite([{ path: "/rel/batch.txt", data: new TextEncoder().encode("batch") }]);
      expect(bw[0]?.status).toBe(200);

      return { publishedVersion: 2 };
    });

    expect(out).toEqual({ publishedVersion: 2 });
    expect(createBody.ttl_seconds).toBe(DefaultTransactionTTLSeconds);
    expect(mergeHits).toBe(1);
    expect(deleteHits).toBe(0);
    expect(new TextDecoder().decode(await client.read("/rel/final.txt"))).toBe("alpha");

    await expect(leakedTx.write("/rel/late.txt", new Uint8Array([1]))).rejects.toThrow(TransactionClosedError);
  });

  it("discards staged changes on callback throw and joins cleanup failure via AggregateError", async () => {
    let mergeHits = 0;
    let deleteHits = 0;
    let failDelete = false;

    const srv = await startServer(async (req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname.endsWith("/merge")) {
        mergeHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        if (failDelete) {
          sendJSON(res, 503, { error: "reaper busy", code: "BUSY" });
          return;
        }
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        return;
      }
      await readBody(req);
      sendJSON(res, 200, { revision: 1 });
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "k");
    class DomainFailure extends Error {}
    const domainErr = new DomainFailure("second write rejected");

    let caught1: unknown;
    try {
      await client.transaction(async (tx) => {
        await tx.write("/a.txt", new Uint8Array([1]));
        throw domainErr;
      });
    } catch (err) {
      caught1 = err;
    }
    expect(caught1).toBe(domainErr);
    expect(mergeHits).toBe(0);
    expect(deleteHits).toBe(1);

    failDelete = true;
    let caught2: unknown;
    try {
      await client.transaction(async () => {
        throw domainErr;
      });
    } catch (err) {
      caught2 = err;
    }
    expect(caught2).toBeInstanceOf(AggregateError);
    expect((caught2 as AggregateError).cause).toBe(domainErr);
    expect((caught2 as AggregateError).errors[0]).toBe(domainErr);
    expect((caught2 as AggregateError).errors[1]).toBeInstanceOf(StatusError);
  });

  it("aborts with TransactionPendingIOError when callback forgets await on tx operation", async () => {
    let mergeHits = 0;
    let deleteHits = 0;
    let notifyReadStarted!: () => void;
    const readStarted = new Promise<void>((resolve) => {
      notifyReadStarted = resolve;
    });
    let notifyReadClosed!: () => void;
    const readClosed = new Promise<void>((resolve) => {
      notifyReadClosed = resolve;
    });

    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "reaping" });
        return;
      }
      if (u.pathname.endsWith("/merge")) {
        mergeHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 });
        return;
      }
      if (req.method === "GET") {
        notifyReadStarted();
        req.on("close", () => {
          notifyReadClosed();
        });
      }
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "k");
    await expect(
      client.transaction(async (tx) => {
        void tx.read("/unawaited.txt");
        await readStarted;
      })
    ).rejects.toThrow(TransactionPendingIOError);

    await readClosed;
    expect(mergeHits).toBe(0);
    expect(deleteHits).toBe(1);
  });

  it("aborts presigned block PUT when tx.write overwrites an extent file without await", async () => {
    let mergeHits = 0;
    let deleteHits = 0;
    let notifyPutStarted!: () => void;
    const putStarted = new Promise<void>((resolve) => {
      notifyPutStarted = resolve;
    });
    let notifyPutClosed!: () => void;
    const putClosed = new Promise<void>((resolve) => {
      notifyPutClosed = resolve;
    });

    const objSrv = await startServer((req, _res) => {
      if (req.method === "PUT") {
        notifyPutStarted();
        req.on("close", () => {
          notifyPutClosed();
        });
      }
    });
    activeServers.push(objSrv);

    const viewPrefix = `/v1/views/${TEST_LAYER_ID}`;
    const apiSrv = await startServer(async (req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "reaping" });
        return;
      }
      if (u.pathname.endsWith("/merge")) {
        mergeHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 });
        return;
      }
      if (req.method === "PUT" && u.pathname === `${viewPrefix}/v1/fs/sticky.bin`) {
        await readBody(req);
        sendJSON(res, 500, { error: "internal storage error" });
        return;
      }
      if (req.method === "HEAD" && u.pathname === `${viewPrefix}/v1/fs/sticky.bin`) {
        res.writeHead(200, {
          "Content-Length": "4",
          "X-Dat9-Revision": "3",
          "X-Dat9-Content-Layout": "extent",
        });
        res.end();
        return;
      }
      if (req.method === "POST" && u.pathname === `${viewPrefix}/v2/uploads/initiate`) {
        await readBody(req);
        sendJSON(res, 202, { upload_id: "up-ext-1", part_size: 4096, total_parts: 1 });
        return;
      }
      if (req.method === "POST" && u.pathname === `${viewPrefix}/v2/uploads/up-ext-1/presign-batch`) {
        await readBody(req);
        sendJSON(res, 200, {
          parts: [{ number: 1, url: `${objSrv.url}/block-1`, headers: { "x-test": "1" } }],
        });
        return;
      }
      if (req.method === "POST" && u.pathname === `${viewPrefix}/v2/uploads/up-ext-1/abort`) {
        sendJSON(res, 200, { ok: true });
        return;
      }
      res.writeHead(500);
      res.end();
    });
    activeServers.push(apiSrv);

    const client = new Client(apiSrv.url, "k");
    await expect(
      client.transaction(async (tx) => {
        void tx.write("/sticky.bin", new Uint8Array([1, 2, 3, 4]));
        await putStarted;
      })
    ).rejects.toThrow(TransactionPendingIOError);

    await putClosed;
    expect(mergeHits).toBe(0);
    expect(deleteHits).toBe(1);
  });

  it("preserves outer abort reason when callback catches rejected tx call after signal abort", async () => {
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
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 0 });
        return;
      }
      res.writeHead(500);
      res.end();
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "k");
    const ac = new AbortController();
    const cancelReason = new Error("caller-canceled-mid-callback");
    let leakedTx!: Transaction;

    let caught: unknown;
    try {
      await client.transaction(
        async (tx) => {
          leakedTx = tx;
          ac.abort(cancelReason);
          await tx.write("/ignored.txt", new Uint8Array([1])).catch(() => {});
          return "done";
        },
        { signal: ac.signal }
      );
    } catch (err) {
      caught = err;
    }

    expect(caught).toBe(cancelReason);
    expect(mergeHits).toBe(0);
    expect(deleteHits).toBe(1);

    for (let i = 0; i < 3; i++) {
      await expect(leakedTx.write("/after.txt", new Uint8Array([1]))).rejects.toThrow(TransactionClosedError);
    }
  });

  it("classifies 409 MERGE_CONFLICT and ambiguous merge outcomes without retrying or deleting", async () => {
    let deleteHits = 0;
    const conflictSrv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        sendJSON(res, 409, { error: "conflict on /a.txt", code: "MERGE_CONFLICT" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteHits++;
        sendJSON(res, 404, { error: "not found", code: "LAYER_NOT_FOUND" });
        return;
      }
    });
    activeServers.push(conflictSrv);

    const conflictClient = new Client(conflictSrv.url, "k");
    let conflictErr: unknown;
    try {
      await conflictClient.transaction(async () => {});
    } catch (err) {
      conflictErr = err;
    }
    expect(isMergeConflict(conflictErr)).toBe(true);
    expect(isTransactionOutcomeUnknown(conflictErr)).toBe(false);
    expect(deleteHits).toBe(1);

    const ambiguousResponders: Array<{
      name: string;
      respond: (req: http.IncomingMessage, res: http.ServerResponse) => void;
    }> = [
      {
        name: "socket destroy",
        respond: (_req, res) => {
          res.socket?.destroy();
        },
      },
      {
        name: "HTTP 502",
        respond: (_req, res) => sendJSON(res, 502, { error: "bad gateway" }),
      },
      {
        name: "HTTP 408",
        respond: (_req, res) => sendJSON(res, 408, { error: "timeout" }),
      },
      {
        name: "proxy 404 without code",
        respond: (_req, res) => {
          res.writeHead(404);
          res.end("<html>404</html>");
        },
      },
      {
        name: "HTTP 302 redirect",
        respond: (_req, res) => {
          res.writeHead(302, { Location: "/other" });
          res.end();
        },
      },
      {
        name: "HTTP 200 missing applied_paths",
        respond: (_req, res) => sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged" }),
      },
      {
        name: "HTTP 200 malformed JSON",
        respond: (_req, res) => {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end('{"layer_id":');
        },
      },
    ];

    for (const tc of ambiguousResponders) {
      let mergeCount = 0;
      let delCount = 0;
      const srv = await startServer((req, res) => {
        const u = new URL(req.url || "/", "http://127.0.0.1");
        if (req.method === "POST" && u.pathname === "/v1/layers") {
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
          return;
        }
        if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
          mergeCount++;
          tc.respond(req, res);
          return;
        }
        if (req.method === "DELETE") {
          delCount++;
          res.writeHead(200);
          res.end();
        }
      });
      activeServers.push(srv);

      const cli = new Client(srv.url, "k");
      let caught: unknown;
      try {
        await cli.transaction(async () => "ok");
      } catch (err) {
        caught = err;
      }
      expect(isTransactionOutcomeUnknown(caught), tc.name).toBe(true);
      expect(caught).toBeInstanceOf(TransactionOutcomeUnknownError);
      expect((caught as TransactionOutcomeUnknownError).layerId).toBe(TEST_LAYER_ID);
      expect(mergeCount, tc.name).toBe(1);
      expect(delCount, tc.name).toBe(0);
    }
  });

  it("aborts tx.removeAll 503 Retry-After backoff immediately on signal abort and on pending-IO seal", async () => {
    let deleteLayerHits = 0;
    let mergeHits = 0;
    let removeAllStartedResolve: (() => void) | undefined;
    const removeAllStarted = new Promise<void>((resolve) => {
      removeAllStartedResolve = resolve;
    });

    let removeAllHits = 0;
    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/views/${TEST_LAYER_ID}/v1/fs/tree` && u.searchParams.get("recursive") === "1") {
        removeAllHits++;
        res.writeHead(503, {
          "Content-Type": "application/json",
          "Retry-After": "60",
        });
        res.end(JSON.stringify({ error: "budget exhausted" }));
        removeAllStartedResolve?.();
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        deleteLayerHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        mergeHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 0 });
      }
    });
    activeServers.push(srv);

    const client = new Client(srv.url, "k");
    const origSetTimeout = globalThis.setTimeout;
    let notifyBackoffArmed: (() => void) | undefined;
    globalThis.setTimeout = ((fn: TimerHandler, ms?: number, ...args: unknown[]) => {
      const handle = origSetTimeout(fn, ms, ...args);
      if (typeof ms === "number" && ms >= 50_000) {
        queueMicrotask(() => notifyBackoffArmed?.());
      }
      return handle;
    }) as typeof setTimeout;

    try {
      const backoffArmed1 = new Promise<void>((r) => {
        notifyBackoffArmed = r;
      });
      const ac = new AbortController();
      const start1 = Date.now();
      const txPromise = client.transaction(
        async (tx) => {
          await tx.removeAll("/tree");
        },
        { signal: ac.signal }
      );
      await removeAllStarted;
      await backoffArmed1;
      ac.abort(new Error("stop-removeall"));
      await expect(txPromise).rejects.toThrow("stop-removeall");
      expect(Date.now() - start1).toBeLessThan(2000);
      expect(removeAllHits).toBe(1);
      expect(deleteLayerHits).toBe(1);
      expect(mergeHits).toBe(0);

      let secondStartedResolve: (() => void) | undefined;
      removeAllStartedResolve = () => secondStartedResolve?.();
      const secondStarted = new Promise<void>((resolve) => {
        secondStartedResolve = resolve;
      });
      const backoffArmed2 = new Promise<void>((r) => {
        notifyBackoffArmed = r;
      });
      const start2 = Date.now();
      let pendingRemove: Promise<void> | undefined;
      await expect(
        client.transaction(async (tx) => {
          pendingRemove = tx.removeAll("/tree");
          await secondStarted;
          await backoffArmed2;
        })
      ).rejects.toBeInstanceOf(TransactionPendingIOError);
      await expect(pendingRemove).rejects.toBeInstanceOf(TransactionClosedError);
      expect(Date.now() - start2).toBeLessThan(2000);
      expect(removeAllHits).toBe(2);
      expect(deleteLayerHits).toBe(2);
      expect(mergeHits).toBe(0);
    } finally {
      globalThis.setTimeout = origSetTimeout;
    }
  });

  it("keeps merged signals abortable while streaming response bodies and releases fallback listeners on EOF", async () => {
    const srv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (u.pathname === "/slow-stream") {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.write("head");
        return;
      }
      if (u.pathname === "/fast-body") {
        res.writeHead(200, { "Content-Type": "text/plain" });
        res.end("done");
      }
    });
    activeServers.push(srv);

    const anyDescriptor = Object.getOwnPropertyDescriptor(AbortSignal, "any");
    try {
      for (const fallback of [false, true]) {
        if (fallback) {
          Object.defineProperty(AbortSignal, "any", { value: undefined, configurable: true });
        } else if (anyDescriptor) {
          Object.defineProperty(AbortSignal, "any", anyDescriptor);
        }
        for (const source of ["scope", "request"] as const) {
          const scope = new AbortController();
          const request = new AbortController();
          const scopedClient = {};
          setClientRequestScope(scopedClient, {
            signal: scope.signal,
            isClosed: () => false,
            createClosedError: () => new TransactionClosedError(),
          });
          const resp = await presignedFetch(scopedClient, `${srv.url}/slow-stream`, {
            signal: request.signal,
          });
          const bodyRead = resp.text();
          (source === "scope" ? scope : request).abort(new Error(`abort-${source}-${String(fallback)}`));
          await expect(bodyRead).rejects.toThrow(`abort-${source}-${String(fallback)}`);
          scope.abort();
          request.abort();
        }
      }

      Object.defineProperty(AbortSignal, "any", { value: undefined, configurable: true });
      const scope = new AbortController();
      const request = new AbortController();
      const scopedClient = {};
      setClientRequestScope(scopedClient, {
        signal: scope.signal,
        isClosed: () => false,
        createClosedError: () => new TransactionClosedError(),
      });
      const resp = await presignedFetch(scopedClient, `${srv.url}/fast-body`, {
        signal: request.signal,
      });
      expect(resp.url).toBe(`${srv.url}/fast-body`);
      expect(resp.redirected).toBe(false);
      expect(await resp.text()).toBe("done");
      expect(getEventListeners(scope.signal, "abort")).toHaveLength(0);
      expect(getEventListeners(request.signal, "abort")).toHaveLength(0);
    } finally {
      if (anyDescriptor) {
        Object.defineProperty(AbortSignal, "any", anyDescriptor);
      } else {
        Reflect.deleteProperty(AbortSignal, "any");
      }
    }
  });

  it("covers BaseRootPath validation, CreateLayer race cancellation, 413 MERGE_TOO_LARGE, wrapped OutcomeUnknown, post-close Tx, and concurrent/outer Transactions", async () => {
    let zeroHits = 0;
    const noopSrv = await startServer((_req, res) => {
      zeroHits++;
      res.writeHead(500).end();
    });
    activeServers.push(noopSrv);
    const zeroCli = new Client(noopSrv.url, "k");
    for (const bad of [
      "/workspace/../etc",
      "/workspace/./sub",
      "/workspace\\sub",
      "C:\\workspace",
      "/workspace/\x01bad",
      "/workspace/\uD800lone",
      "/workspace/\uDC00lone",
      `/${"a".repeat(MaxLayerBaseRootBytes)}`,
    ]) {
      await expect(zeroCli.transaction(async () => {}, { baseRootPath: bad })).rejects.toThrow(
        InvalidLayerViewRequestError
      );
    }
    expect(zeroHits).toBe(0);

    const acceptedRoots: string[] = [];
    const unicodeSrv = await startServer(async (req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      const raw = await readBody(req);
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        const parsed = JSON.parse(raw.toString("utf8")) as { base_root_path?: string };
        acceptedRoots.push(parsed.base_root_path ?? "");
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 0 });
      }
    });
    activeServers.push(unicodeSrv);
    const unicodeCli = new Client(unicodeSrv.url, "k");
    const validRoots = ["/workspace/😀", "/workspace/𠮷", "/workspace/中文", "/C:/foo"];
    for (const good of validRoots) {
      await unicodeCli.transaction(async () => {}, { baseRootPath: good });
    }
    expect(acceptedRoots).toEqual(validRoots);

    // @ts-expect-error description is unsupported in Layer views and excluded from TransactionWriteOptions
    const _badOpts: Parameters<Transaction["write"]>[2] = { description: "nope" };
    void _badOpts;

    const createAbort = new AbortController();
    let fnCalled = false;
    let createDelHits = 0;
    const raceSrv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        createDelHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
      }
    });
    activeServers.push(raceSrv);
    const origFetch = globalThis.fetch;
    globalThis.fetch = async (input, init) => {
      const urlStr = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (urlStr === `${raceSrv.url}/v1/layers` && init?.method === "POST") {
        const resp = await origFetch(input, { ...init, signal: undefined });
        const txt = await resp.text();
        createAbort.abort(new Error("canceled-right-after-create"));
        return new Response(txt, { status: 200, headers: { "Content-Type": "application/json" } });
      }
      return origFetch(input, init);
    };
    try {
      await expect(
        new Client(raceSrv.url, "k").transaction(
          async () => {
            fnCalled = true;
          },
          { signal: createAbort.signal }
        )
      ).rejects.toThrow("canceled-right-after-create");
    } finally {
      globalThis.fetch = origFetch;
    }
    expect(fnCalled).toBe(false);
    expect(createDelHits).toBe(1);

    let tooLargeDelHits = 0;
    const tooLargeSrv = await startServer((req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
        return;
      }
      if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
        sendJSON(res, 413, { error: "merge too large", code: "MERGE_TOO_LARGE" });
        return;
      }
      if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
        tooLargeDelHits++;
        sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
      }
    });
    activeServers.push(tooLargeSrv);
    let tooLargeErr: unknown;
    let escapedTx: Transaction | undefined;
    try {
      await new Client(tooLargeSrv.url, "k").transaction(async (tx) => {
        escapedTx = tx;
      });
    } catch (err) {
      tooLargeErr = err;
    }
    expect(tooLargeErr).toBeInstanceOf(StatusError);
    expect((tooLargeErr as StatusError).statusCode).toBe(413);
    expect((tooLargeErr as StatusError).code).toBe("MERGE_TOO_LARGE");
    expect(isTransactionOutcomeUnknown(tooLargeErr)).toBe(false);
    expect(tooLargeDelHits).toBe(1);
    await expect(escapedTx!.read("/after-close.txt")).rejects.toBeInstanceOf(TransactionClosedError);

    const rawUnknown = new TransactionOutcomeUnknownError(TEST_LAYER_ID, new Error("socket hang up"));
    const wrappedUnknown = new Error("retry wrapper", { cause: new AggregateError([rawUnknown], "agg") });
    expect(isTransactionOutcomeUnknown(wrappedUnknown)).toBe(true);
    expect(asTransactionOutcomeUnknown(wrappedUnknown)?.layerId).toBe(TEST_LAYER_ID);

    const layerA = TEST_LAYER_ID;
    const layerB = "layer_01j8z6kh2w9x4p7r3t5v8y0b2e";
    let seq = 0;
    const merged: string[] = [];
    const deleted: string[] = [];
    const putLayerByPath = new Map<string, string>();
    const multiSrv = await startServer(async (req, res) => {
      const u = new URL(req.url || "/", "http://127.0.0.1");
      await readBody(req);
      if (req.method === "POST" && u.pathname === "/v1/layers") {
        seq++;
        sendJSON(res, 200, { layer_id: seq % 2 === 1 ? layerA : layerB, state: "active" });
        return;
      }
      if (req.method === "PUT" && u.pathname.startsWith("/v1/views/")) {
        const rest = u.pathname.slice("/v1/views/".length);
        const slash = rest.indexOf("/");
        const layerId = rest.slice(0, slash);
        const fsPath = rest.slice(slash + "/v1/fs".length);
        putLayerByPath.set(fsPath, layerId);
        sendJSON(res, 200, { revision: 1 });
        return;
      }
      if (req.method === "POST" && u.pathname.endsWith("/merge")) {
        const id = u.pathname.split("/")[3]!;
        merged.push(id);
        sendJSON(res, 200, { layer_id: id, status: "merged", applied_paths: 1 });
        return;
      }
      if (req.method === "DELETE" && u.pathname.startsWith("/v1/layers/")) {
        const id = u.pathname.slice("/v1/layers/".length);
        deleted.push(id);
        sendJSON(res, 200, { layer_id: id, status: "deleted" });
      }
    });
    activeServers.push(multiSrv);
    const sharedCli = new Client(multiSrv.url, "k");

    await sharedCli.transaction(async (tx) => {
      await Promise.all(
        Array.from({ length: 6 }, (_, i) => tx.write(`/p-${i}.txt`, new Uint8Array([i])))
      );
    });
    let seenC1 = "";
    let seenC2 = "";
    await Promise.all([
      sharedCli.transaction(async (tx) => {
        seenC1 = tx.layerId;
        await tx.write("/c1.txt", new Uint8Array([1]));
      }),
      sharedCli.transaction(async (tx) => {
        seenC2 = tx.layerId;
        await tx.write("/c2.txt", new Uint8Array([2]));
      }),
    ]);
    expect(seenC1).not.toBe(seenC2);
    expect(putLayerByPath.get("/c1.txt")).toBe(seenC1);
    expect(putLayerByPath.get("/c2.txt")).toBe(seenC2);

    merged.length = 0;
    deleted.length = 0;
    let outerId = "";
    let innerId = "";
    await expect(
      sharedCli.transaction(async (tx) => {
        outerId = tx.layerId;
        await tx.write("/outer.txt", new Uint8Array([1]));
        await sharedCli.transaction(async (innerTx) => {
          innerId = innerTx.layerId;
          await innerTx.write("/inner.txt", new Uint8Array([2]));
        });
        throw new Error("abort-outer");
      })
    ).rejects.toThrow("abort-outer");
    expect(putLayerByPath.get("/outer.txt")).toBe(outerId);
    expect(putLayerByPath.get("/inner.txt")).toBe(innerId);
    expect(merged).toEqual([innerId]);
    expect(deleted).toEqual([outerId]);
  });

  it("handles unobserved unawaited tx rejections, caught rejections, signal reassignment, and non-printable values", async () => {
    let unhandledCount = 0;
    const onUnhandled = () => {
      unhandledCount++;
    };
    process.on("unhandledRejection", onUnhandled);
    const origFetch = globalThis.fetch;
    try {
      let mergeHits = 0;
      let deleteHits = 0;
      let notifyClientBadSettled: (() => void) | undefined;
      globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
        const resp = await origFetch(input, init);
        if (String(input).endsWith("/dropped.txt")) {
          const origJson = resp.json.bind(resp);
          resp.json = async () => {
            const parsed = await origJson();
            queueMicrotask(() => {
              queueMicrotask(() => {
                queueMicrotask(() => {
                  notifyClientBadSettled?.();
                });
              });
            });
            return parsed;
          };
        }
        return resp;
      };
      const srv = await startServer(async (req, res) => {
        const u = new URL(req.url || "/", "http://127.0.0.1");
        await readBody(req);
        if (req.method === "POST" && u.pathname === "/v1/layers") {
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
          return;
        }
        if (req.method === "PUT" && u.pathname.endsWith("/dropped.txt")) {
          sendJSON(res, 403, { error: "quota denied", code: "FORBIDDEN" });
          return;
        }
        if (req.method === "PUT" && (u.pathname.endsWith("/ok.txt") || u.pathname.endsWith("/first.txt"))) {
          sendJSON(res, 200, { revision: 1 });
          return;
        }
        if (req.method === "HEAD" && u.pathname.endsWith("/missing.txt")) {
          res.writeHead(404).end();
          return;
        }
        if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
          mergeHits++;
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 });
          return;
        }
        if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
          deleteHits++;
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        }
      });
      activeServers.push(srv);
      const cli = new Client(srv.url, "k");

      const waitBadSettled = () =>
        new Promise<void>((resolve) => {
          notifyClientBadSettled = () => {
            notifyClientBadSettled = undefined;
            resolve();
          };
        });

      for (const runDetached of [
        async (tx: Transaction) => {
          const settled = waitBadSettled();
          void tx.write("/dropped.txt", new Uint8Array([1]));
          await settled;
          await tx.write("/ok.txt", new Uint8Array([2]));
        },
        async (tx: Transaction) => {
          const settled = waitBadSettled();
          void tx.write("/dropped.txt", new Uint8Array([1])).catch((err) => {
            throw err;
          });
          await settled;
          await tx.write("/ok.txt", new Uint8Array([2]));
        },
        async (tx: Transaction) => {
          const settled = waitBadSettled();
          void tx.write("/dropped.txt", new Uint8Array([1])).then(undefined, (err) => {
            throw err;
          });
          await settled;
          await tx.write("/ok.txt", new Uint8Array([2]));
        },
        async (tx: Transaction) => {
          const settled = waitBadSettled();
          void tx.write("/first.txt", new Uint8Array([1])).then(() => tx.write("/dropped.txt", new Uint8Array([2])));
          await settled;
          await tx.write("/ok.txt", new Uint8Array([3]));
        },
      ]) {
        const prevDeletes = deleteHits;
        let errOut: unknown;
        try {
          await cli.transaction(runDetached);
        } catch (err) {
          errOut = err;
        }
        await new Promise((r) => setTimeout(r, 15));
        expect(unhandledCount).toBe(0);
        expect(errOut).toBeInstanceOf(StatusError);
        expect((errOut as StatusError).statusCode).toBe(403);
        expect(mergeHits).toBe(0);
        expect(deleteHits).toBe(prevDeletes + 1);
      }

      for (const runThrownHandler of [
        async (tx: Transaction) => {
          let notifyThrown!: () => void;
          const threw = new Promise<void>((r) => {
            notifyThrown = r;
          });
          void tx.write("/first.txt", new Uint8Array([1])).then(() => {
            notifyThrown();
            throw new Error("handler-boom");
          });
          await threw;
          await Promise.resolve();
          await Promise.resolve();
          await tx.write("/ok.txt", new Uint8Array([2]));
        },
        async (tx: Transaction) => {
          let notifyThrown!: () => void;
          const threw = new Promise<void>((r) => {
            notifyThrown = r;
          });
          void tx.write("/first.txt", new Uint8Array([1])).finally(() => {
            notifyThrown();
            throw new Error("handler-boom");
          });
          await threw;
          await Promise.resolve();
          await Promise.resolve();
          await tx.write("/ok.txt", new Uint8Array([2]));
        },
      ]) {
        const prevDeletes = deleteHits;
        await expect(cli.transaction(runThrownHandler)).rejects.toThrow("handler-boom");
        await new Promise((r) => setTimeout(r, 15));
        expect(unhandledCount).toBe(0);
        expect(mergeHits).toBe(0);
        expect(deleteHits).toBe(prevDeletes + 1);
      }

      const deletesBeforeCommit = deleteHits;
      await cli.transaction(async (tx) => {
        try {
          await tx.stat("/missing.txt");
        } catch {
          await tx.write("/ok.txt", new Uint8Array([3]));
        }
      });
      expect(mergeHits).toBe(1);
      expect(deleteHits).toBe(deletesBeforeCommit);

      await expect(
        cli.transaction(async () => {}, { ttlSeconds: Object.create(null) as unknown as number })
      ).rejects.toBeInstanceOf(InvalidLayerViewRequestError);

      const originalAbort = new AbortController();
      const replacementAbort = new AbortController();
      const mutableOptions = { signal: originalAbort.signal };
      await expect(
        cli.transaction(async () => {
          originalAbort.abort(new Error("original-signal-aborted"));
          mutableOptions.signal = replacementAbort.signal;
        }, mutableOptions)
      ).rejects.toThrow("original-signal-aborted");
      expect(mergeHits).toBe(1);
      expect(deleteHits).toBe(deletesBeforeCommit + 1);

      const nullProtoSrv = await startServer((req, res) => {
        const u = new URL(req.url || "/", "http://127.0.0.1");
        if (req.method === "POST" && u.pathname === "/v1/layers") {
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
          return;
        }
        if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
          sendJSON(res, 503, { error: "reaper busy" });
          return;
        }
        if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
          res.writeHead(200, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              layer_id: TEST_LAYER_ID,
              status: "merged",
              applied_paths: { toString: null, valueOf: null },
            })
          );
        }
      });
      activeServers.push(nullProtoSrv);
      const nullProtoCli = new Client(nullProtoSrv.url, "k");

      let cleanupAggErr: unknown;
      try {
        await nullProtoCli.transaction(async () => {
          throw Object.create(null);
        });
      } catch (err) {
        cleanupAggErr = err;
      }
      expect(cleanupAggErr).toBeInstanceOf(AggregateError);
      expect((cleanupAggErr as Error).message).toContain(TEST_LAYER_ID);

      let badGetterAggErr: unknown;
      try {
        await nullProtoCli.transaction(async () => {
          const badErr = new Error("ignored");
          Object.defineProperty(badErr, "message", {
            get() {
              throw new Error("getter-boom");
            },
          });
          throw badErr;
        });
      } catch (err) {
        badGetterAggErr = err;
      }
      expect(badGetterAggErr).toBeInstanceOf(AggregateError);
      expect((badGetterAggErr as Error).message).toContain(TEST_LAYER_ID);

      let badReceiptErr: unknown;
      try {
        await nullProtoCli.transaction(async () => {});
      } catch (err) {
        badReceiptErr = err;
      }
      expect(badReceiptErr).toBeInstanceOf(TransactionOutcomeUnknownError);
      expect(asTransactionOutcomeUnknown(badReceiptErr)?.layerId).toBe(TEST_LAYER_ID);
    } finally {
      globalThis.fetch = origFetch;
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("handles recovered derived chains, post-seal continuations, option snapshots, and fallback stream edge cases", async () => {
    const unhandledReasons: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandledReasons.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);
    const origFetch = globalThis.fetch;
    try {
      let mergeHits = 0;
      let deleteHits = 0;
      let lastCreateBody: Record<string, unknown> | undefined;
      let releaseSlowRootGate: (() => void) | undefined;
      const srv = await startServer(async (req, res) => {
        const u = new URL(req.url || "/", "http://127.0.0.1");
        const raw = await readBody(req);
        if (req.method === "POST" && u.pathname === "/v1/layers") {
          lastCreateBody = raw.length > 0 ? (JSON.parse(raw.toString("utf8")) as Record<string, unknown>) : {};
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, state: "active" });
          return;
        }
        if (req.method === "HEAD" && u.pathname.endsWith("/missing.txt")) {
          res.writeHead(404).end();
          return;
        }
        if (req.method === "PUT" && u.pathname.endsWith("/dropped.txt")) {
          sendJSON(res, 403, { error: "quota denied", code: "FORBIDDEN" });
          return;
        }
        if (req.method === "PUT" && u.pathname.endsWith("/slow-403.txt")) {
          await new Promise<void>((r) => {
            releaseSlowRootGate = r;
          });
          sendJSON(res, 403, { error: "late root failure", code: "FORBIDDEN" });
          return;
        }
        if (req.method === "PUT" && u.pathname.endsWith("/ok.txt")) {
          sendJSON(res, 200, { revision: 1 });
          return;
        }
        if (req.method === "POST" && u.pathname === `/v1/layers/${TEST_LAYER_ID}/merge`) {
          mergeHits++;
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "merged", applied_paths: 1 });
          return;
        }
        if (req.method === "DELETE" && u.pathname === `/v1/layers/${TEST_LAYER_ID}`) {
          deleteHits++;
          sendJSON(res, 200, { layer_id: TEST_LAYER_ID, status: "deleted" });
        }
      });
      activeServers.push(srv);
      const cli = new Client(srv.url, "k");

      // 1. Recovered derived chains (.then, .finally, try/catch, Promise.allSettled) commit cleanly.
      for (const recoveredCase of [
        async (tx: Transaction) => {
          try {
            await tx.stat("/missing.txt").then((s) => s.size);
          } catch {
            // handled
          }
          await tx.write("/ok.txt", new Uint8Array([1]));
        },
        async (tx: Transaction) => {
          const fallbackSize = await tx
            .stat("/missing.txt")
            .then((s) => s.size)
            .catch(() => 0);
          expect(fallbackSize).toBe(0);
          await tx.write("/ok.txt", new Uint8Array([1]));
        },
        async (tx: Transaction) => {
          try {
            await tx.stat("/missing.txt").finally(() => {});
          } catch {
            // handled
          }
          await tx.write("/ok.txt", new Uint8Array([1]));
        },
        async (tx: Transaction) => {
          await tx
            .write("/dropped.txt", new Uint8Array([1]))
            .finally(() => {})
            .catch(() => {});
          await tx.write("/ok.txt", new Uint8Array([2]));
        },
        async (tx: Transaction) => {
          const settled = await Promise.allSettled([tx.stat("/missing.txt").then((s) => s.size)]);
          expect(settled).toHaveLength(1);
          expect(settled[0]?.status).toBe("rejected");
          await tx.write("/ok.txt", new Uint8Array([3]));
        },
      ]) {
        const prevMerges = mergeHits;
        const prevDeletes = deleteHits;
        await cli.transaction(recoveredCase);
        expect(mergeHits).toBe(prevMerges + 1);
        expect(deleteHits).toBe(prevDeletes);
        expect(unhandledReasons).toHaveLength(0);
      }

      // 2. Synchronous pre-population on an already-rejected op right before callback return aborts before merge.
      const mergesBeforeHop = mergeHits;
      const deletesBeforeHop = deleteHits;
      await expect(
        cli.transaction(async (tx) => {
          const p = tx.stat("/missing.txt");
          await p.catch(() => null);
          void p.then((s) => s.size);
        })
      ).rejects.toBeInstanceOf(Drive9Error);
      expect(mergeHits).toBe(mergesBeforeHop);
      expect(deleteHits).toBe(deletesBeforeHop + 1);
      expect(unhandledReasons).toHaveLength(0);

      // 3. Pre-seal derived async continuation rejecting after seal() surfaces unhandledRejection,
      // and post-seal .then() on a retained promise also surfaces unhandledRejection.
      let releasePostSeal!: () => void;
      const postSealGate = new Promise<void>((r) => {
        releasePostSeal = r;
      });
      let retainedOp!: Promise<void>;
      await cli.transaction(async (tx) => {
        retainedOp = tx.write("/ok.txt", new Uint8Array([4]));
        void retainedOp.then(async () => {
          await postSealGate;
          throw new Error("post-seal-async-boom");
        });
        await retainedOp;
      });
      expect(mergeHits).toBe(mergesBeforeHop + 1);
      expect(unhandledReasons).toHaveLength(0);

      releasePostSeal();
      await new Promise((r) => setTimeout(r, 20));
      expect(unhandledReasons.map((e) => (e as Error).message)).toEqual(["post-seal-async-boom"]);
      unhandledReasons.length = 0;

      void retainedOp.then(() => {
        throw new Error("after-close-sync-boom");
      });
      await new Promise((r) => setTimeout(r, 20));
      expect(unhandledReasons.map((e) => (e as Error).message)).toEqual(["after-close-sync-boom"]);
      unhandledReasons.length = 0;

      // Root tx.* op already reported via TransactionPendingIOError stays silent when settling late with non-abort 403.
      let slowRootDelivered403 = false;
      globalThis.fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
        if (String(input).endsWith("/slow-403.txt")) {
          await new Promise<void>((r) => {
            releaseSlowRootGate = r;
          });
          slowRootDelivered403 = true;
          return new Response(JSON.stringify({ error: "late root failure", code: "FORBIDDEN" }), {
            status: 403,
            headers: { "Content-Type": "application/json" },
          });
        }
        return origFetch(input, init);
      };
      await expect(
        cli.transaction(async (tx) => {
          void tx.write("/slow-403.txt", new Uint8Array([5]));
          while (!releaseSlowRootGate) {
            await new Promise((r) => setTimeout(r, 2));
          }
        })
      ).rejects.toBeInstanceOf(TransactionPendingIOError);
      releaseSlowRootGate?.();
      await new Promise((r) => setTimeout(r, 20));
      expect(slowRootDelivered403).toBe(true);
      expect(unhandledReasons).toHaveLength(0);
      globalThis.fetch = origFetch;

      // Escaped pre-seal derived promise chained after seal(): caught chain emits 0 unhandledRejections, uncaught emits 1.
      for (const catchPostClose of [true, false]) {
        let releaseEscaped!: () => void;
        const escapedGate = new Promise<void>((r) => {
          releaseEscaped = r;
        });
        let escapedDerived!: Promise<string>;
        await cli.transaction(async (tx) => {
          const op = tx.write("/ok.txt", new Uint8Array([6]));
          escapedDerived = op.then(async () => {
            await escapedGate;
            throw new Error("escaped-derived-boom");
          });
          await op;
        });
        const postCloseChain = escapedDerived.then((v) => v.toUpperCase());
        if (catchPostClose) {
          void postCloseChain.catch(() => "handled");
        }
        releaseEscaped();
        await new Promise((r) => setTimeout(r, 20));
        expect(unhandledReasons.map((e) => (e as Error).message)).toEqual(
          catchPostClose ? [] : ["escaped-derived-boom"]
        );
        unhandledReasons.length = 0;
      }

      // Attaching .catch() then an uncaught forwarding .then() on a pending op aborts before merge even on sync callback resolution.
      const mergesBeforeCatchThen = mergeHits;
      const deletesBeforeCatchThen = deleteHits;
      await expect(
        cli.transaction(
          (tx) =>
            new Promise<void>((resolve) => {
              const p = tx.stat("/missing.txt");
              void p.catch(() => resolve());
              void p.then((s) => s.size);
            })
        )
      ).rejects.toBeInstanceOf(Drive9Error);
      expect(mergeHits).toBe(mergesBeforeCatchThen);
      expect(deleteHits).toBe(deletesBeforeCatchThen + 1);
      expect(unhandledReasons).toHaveLength(0);

      // 4. Single-read snapshotting of baseRootPath, tags, and ttlSeconds, \uFEFF rejection parity, and signal.removeEventListener check.
      let baseRootReads = 0;
      let tagsReads = 0;
      const baseRootOpts = {
        get baseRootPath() {
          baseRootReads++;
          return baseRootReads === 1 ? "  /workspace  " : "/mutated";
        },
        get tags(): Record<string, string> | undefined {
          tagsReads++;
          return tagsReads === 1 ? { release: "v2" } : undefined;
        },
      };
      await cli.transaction(async () => {}, baseRootOpts);
      expect(baseRootReads).toBe(1);
      expect(tagsReads).toBe(1);
      expect(lastCreateBody?.base_root_path).toBe("  /workspace  ");
      expect(lastCreateBody?.tags).toEqual({ release: "v2" });

      // CreateLayer 503 with unreadable body still surfaces StatusError(503).
      globalThis.fetch = (async () =>
        new Response(
          new ReadableStream<Uint8Array>({
            pull() {
              throw new Error("truncated 503 stream");
            },
          }),
          { status: 503 }
        )) as typeof fetch;
      let create503Err: unknown;
      try {
        await cli.transaction(async () => {});
      } catch (err) {
        create503Err = err;
      } finally {
        globalThis.fetch = origFetch;
      }
      expect(create503Err).toBeInstanceOf(StatusError);
      expect((create503Err as StatusError).statusCode).toBe(503);

      let ttlReads = 0;
      await expect(
        cli.transaction(async () => {}, {
          get ttlSeconds() {
            ttlReads++;
            return ttlReads === 1 ? 0 : 300;
          },
        })
      ).rejects.toBeInstanceOf(InvalidLayerViewRequestError);
      expect(ttlReads).toBe(1);

      await expect(
        cli.transaction(async () => {}, { baseRootPath: `/${"a".repeat(MaxLayerBaseRootBytes - 2)}\uFEFF` })
      ).rejects.toBeInstanceOf(InvalidLayerViewRequestError);
      await expect(
        cli.transaction(async () => {}, {
          signal: { aborted: false, addEventListener() {} } as unknown as AbortSignal,
        })
      ).rejects.toBeInstanceOf(InvalidLayerViewRequestError);

      // 5. scopedFetch fallback: status < 200 (0 / 103) skips wrapping without RangeError or leaked listeners,
      // and cancel() during an in-flight pull() resolves cleanly without ERR_INVALID_STATE.
      const anyDescriptor = Object.getOwnPropertyDescriptor(AbortSignal, "any");
      Object.defineProperty(AbortSignal, "any", { value: undefined, configurable: true });
      try {
        for (const non2xxStatus of [0, 103, 600]) {
          const scopeCtrl = new AbortController();
          const reqCtrl = new AbortController();
          const fakeClient = {};
          setClientRequestScope(fakeClient, {
            signal: scopeCtrl.signal,
            isClosed: () => false,
            createClosedError: () => new TransactionClosedError(),
          });
          const rawBody = new ReadableStream<Uint8Array>({
            start(c) {
              c.enqueue(new Uint8Array([1]));
            },
          });
          const rawResp = new Response(rawBody, { status: 200 });
          Object.defineProperty(rawResp, "status", { value: non2xxStatus, configurable: true });
          globalThis.fetch = (async () => rawResp) as typeof fetch;

          const out = await presignedFetch(fakeClient, "https://unit.invalid/obj", { signal: reqCtrl.signal });
          expect(out).toBe(rawResp);
          expect(rawBody.locked).toBe(false);
          expect(getEventListeners(scopeCtrl.signal, "abort")).toHaveLength(0);
          expect(getEventListeners(reqCtrl.signal, "abort")).toHaveLength(0);
        }

        const scopeCtrl = new AbortController();
        const reqCtrl = new AbortController();
        const fakeClient = {};
        setClientRequestScope(fakeClient, {
          signal: scopeCtrl.signal,
          isClosed: () => false,
          createClosedError: () => new TransactionClosedError(),
        });
        let notifyPullEntered!: () => void;
        const pullEntered = new Promise<void>((r) => {
          notifyPullEntered = r;
        });
        let resolveUnderlyingCancel!: () => void;
        const rawBody = new ReadableStream<Uint8Array>({
          async pull(controller) {
            notifyPullEntered();
            await new Promise<void>((r) => {
              resolveUnderlyingCancel = r;
            });
            controller.close();
          },
          cancel() {
            resolveUnderlyingCancel?.();
          },
        });
        globalThis.fetch = (async () => new Response(rawBody, { status: 200 })) as typeof fetch;

        const wrappedResp = await presignedFetch(fakeClient, "https://unit.invalid/stream", {
          signal: reqCtrl.signal,
        });
        const reader = wrappedResp.body!.getReader();
        const pendingRead = reader.read();
        await pullEntered;
        await expect(reader.cancel("stop-during-pull")).resolves.toBeUndefined();
        await expect(pendingRead).resolves.toEqual({ done: true, value: undefined });
        expect(rawBody.locked).toBe(false);
        expect(getEventListeners(scopeCtrl.signal, "abort")).toHaveLength(0);
        expect(getEventListeners(reqCtrl.signal, "abort")).toHaveLength(0);

        const cancelErrBody = new ReadableStream<Uint8Array>({
          start(c) {
            c.enqueue(new Uint8Array([1]));
          },
          cancel() {
            throw new Error("underlying-cancel-failed");
          },
        });
        const cancelScope = new AbortController();
        const cancelReq = new AbortController();
        const cancelClient = {};
        setClientRequestScope(cancelClient, {
          signal: cancelScope.signal,
          isClosed: () => false,
          createClosedError: () => new TransactionClosedError(),
        });
        globalThis.fetch = (async () => new Response(cancelErrBody, { status: 200 })) as typeof fetch;
        const cancelWrapped = await presignedFetch(cancelClient, "https://unit.invalid/cancel-err", {
          signal: cancelReq.signal,
        });
        await expect(cancelWrapped.body!.cancel("abort")).rejects.toThrow("underlying-cancel-failed");
        expect(cancelErrBody.locked).toBe(false);
        expect(getEventListeners(cancelScope.signal, "abort")).toHaveLength(0);
        expect(getEventListeners(cancelReq.signal, "abort")).toHaveLength(0);
        expect(unhandledReasons).toHaveLength(0);
      } finally {
        if (anyDescriptor) {
          Object.defineProperty(AbortSignal, "any", anyDescriptor);
        } else {
          Reflect.deleteProperty(AbortSignal, "any");
        }
      }
    } finally {
      globalThis.fetch = origFetch;
      process.off("unhandledRejection", onUnhandled);
    }
  });
});
