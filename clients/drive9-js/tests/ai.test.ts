import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createServer, type Server } from "node:http";

import { Client } from "../src/client.js";
import { createDrive9Tools } from "../src/ai.js";

const ctx = { toolCallId: "test-call", messages: [] };

describe("createDrive9Tools (drive9/ai)", () => {
  let server: Server;
  let baseUrl: string;
  let files: Map<string, Uint8Array>;
  let tagsMap: Map<string, Record<string, string>>;
  let mkdirQueries: string[];
  let lastDescHeader: string | undefined;

  beforeAll(async () => {
    files = new Map();
    tagsMap = new Map();
    mkdirQueries = [];
    server = createServer(async (req, res) => {
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      if (url.pathname === "/v1/status") {
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify({ status: "active", inline_threshold: 65536 }));
        return;
      }
      const fsPath = decodeURIComponent(url.pathname.replace(/^\/v1\/fs/, "") || "/");
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.from(chunk));
      const body = Buffer.concat(chunks);

      if (req.method === "HEAD") {
        const data = files.get(fsPath);
        if (!data) {
          res.statusCode = 404;
          res.end();
          return;
        }
        res.setHeader("Content-Length", String(data.byteLength));
        res.setHeader("X-Dat9-IsDir", "false");
        res.setHeader("X-Dat9-Revision", "1");
        res.end();
        return;
      }

      if (req.method === "POST" && url.searchParams.has("mkdir")) {
        mkdirQueries.push(url.search);
        res.statusCode = 201;
        res.end();
        return;
      }

      if (req.method === "PUT") {
        files.set(fsPath, new Uint8Array(body));
        lastDescHeader = typeof req.headers["x-dat9-description"] === "string" ? req.headers["x-dat9-description"] : undefined;
        res.statusCode = 201;
        res.end();
        return;
      }

      if (req.method === "GET" && url.searchParams.has("stat")) {
        const data = files.get(fsPath);
        if (!data) {
          res.statusCode = 404;
          res.end("not found");
          return;
        }
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify({
          size: data.byteLength,
          isdir: false,
          revision: 2,
          content_type: "text/plain",
          tags: tagsMap.get(fsPath) ?? {},
        }));
        return;
      }

      if (req.method === "GET" && url.searchParams.has("grep")) {
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify([
          { path: "/workspace/in.md", name: "in.md", size_bytes: 10, score: 0.9 },
          { path: "/workspace2/secret.md", name: "secret.md", size_bytes: 12, score: 0.8 },
        ]));
        return;
      }

      if (req.method === "GET" && url.searchParams.has("find")) {
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify([
          { path: "/workspace/in.md", name: "in.md", size_bytes: 10 },
          { path: "/etc/passwd", name: "passwd", size_bytes: 100 },
        ]));
        return;
      }

      if (req.method === "GET" && url.searchParams.has("list")) {
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify({
          entries: Array.from(files.entries()).map(([p, d]) => ({
            name: p.split("/").pop() ?? p,
            size: d.byteLength,
            isDir: false,
          })),
        }));
        return;
      }

      if (req.method === "GET") {
        const data = files.get(fsPath);
        if (!data) {
          res.statusCode = 404;
          res.end("not found");
          return;
        }
        res.setHeader("Content-Length", String(data.byteLength));
        res.end(Buffer.from(data));
        return;
      }

      if (req.method === "DELETE") {
        if (!files.has(fsPath)) {
          res.statusCode = 404;
          res.end("not found");
          return;
        }
        files.delete(fsPath);
        res.statusCode = 204;
        res.end();
        return;
      }

      res.statusCode = 405;
      res.end("unsupported");
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    if (!addr || typeof addr === "string") throw new Error("unexpected server address");
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterAll(async () => {
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
      server.closeAllConnections();
    });
  });

  beforeEach(() => {
    files.clear();
    tagsMap.clear();
    mkdirQueries.length = 0;
    lastDescHeader = undefined;
  });

  it("omits mutating tools in readOnly mode", () => {
    const client = new Client(baseUrl, "placeholder-key");
    const tools = createDrive9Tools(client, { readOnly: true });
    expect(Object.keys(tools).sort()).toEqual([
      "drive9_find",
      "drive9_grep",
      "drive9_ls",
      "drive9_read",
      "drive9_stat",
    ]);
  });

  it("writes, reads, stats, mkdirs with default 0755, and preserves trailing spaces", async () => {
    const client = new Client(baseUrl, "placeholder-key");
    const tools = createDrive9Tools(client);

    await tools.drive9_mkdir.execute!({ path: "/notes" }, ctx);
    expect(mkdirQueries[0]).toBe("?mkdir");

    const wRes = await tools.drive9_write.execute!(
      { path: ":/notes/plan.md", content: "hello vercel ai", description: "sprint plan" },
      ctx
    );
    expect(wRes).toEqual({ path: "/notes/plan.md", bytes_written: 15 });
    expect(lastDescHeader).toBe("sprint plan");

    const rRes = await tools.drive9_read.execute!({ path: "/notes/plan.md" }, ctx);
    expect(rRes).toEqual({
      path: "/notes/plan.md",
      content: "hello vercel ai",
      bytes_read: 15,
      truncated: false,
    });

    // Trailing space filenames remain distinct.
    files.set("/notes/report.md", new TextEncoder().encode("keep"));
    files.set("/notes/report.md ", new TextEncoder().encode("delete"));
    await tools.drive9_rm.execute!({ path: "/notes/report.md " }, ctx);
    expect(files.has("/notes/report.md ")).toBe(false);
    expect(new TextDecoder().decode(files.get("/notes/report.md"))).toBe("keep");
  });

  it("handles UTF-8 truncation safely, rejects binary tail bypasses, and enforces maxReadBytes ceiling", async () => {
    const client = new Client(baseUrl, "placeholder-key");
    const tools = createDrive9Tools(client, { maxReadBytes: 16 });

    files.set("/zh.txt", new TextEncoder().encode("你好世界"));
    files.set("/ff.bin", new Uint8Array([0x68, 0x65, 0x6c, 0x6c, 0x6f, 0xff, 0x77]));
    files.set("/nul.bin", new Uint8Array([0x6f, 0x6b, 0xe4, 0x00, 0x6d]));

    const midRune = await tools.drive9_read.execute!({ path: "/zh.txt", max_bytes: 7 }, ctx);
    expect(midRune).toEqual({ path: "/zh.txt", content: "你好", bytes_read: 6, truncated: true });

    const exactRune = await tools.drive9_read.execute!({ path: "/zh.txt", max_bytes: 6 }, ctx);
    expect(exactRune).toEqual({ path: "/zh.txt", content: "你好", bytes_read: 6, truncated: true });

    await expect(tools.drive9_read.execute!({ path: "/zh.txt", max_bytes: 1 }, ctx)).rejects.toThrow(
      /smaller than the first UTF-8 character/
    );
    await expect(tools.drive9_read.execute!({ path: "/ff.bin", max_bytes: 6 }, ctx)).rejects.toThrow(/UTF-8/);
    await expect(tools.drive9_read.execute!({ path: "/nul.bin", max_bytes: 4 }, ctx)).rejects.toThrow(/UTF-8/);
    await expect(tools.drive9_read.execute!({ path: "/zh.txt", max_bytes: 32 }, ctx)).rejects.toThrow(
      /between 1 and 16/
    );
  });

  it("scopes paths under root, filters out-of-root search results, redacts errors, and blocks root deletion", async () => {
    const client = new Client(baseUrl, "placeholder-key");
    const tools = createDrive9Tools(client, { root: "/workspace" });

    const grepRes = (await tools.drive9_grep.execute!({ query: "needle" }, ctx)) as {
      results: { path: string }[];
    };
    expect(grepRes.results.map((r) => r.path)).toEqual(["/in.md"]);

    const findRes = (await tools.drive9_find.execute!({}, ctx)) as { results: { path: string }[] };
    expect(findRes.results.map((r) => r.path)).toEqual(["/in.md"]);

    await expect(tools.drive9_read.execute!({ path: "/../secret.txt" }, ctx)).rejects.toThrow(/\.\./);
    await expect(tools.drive9_rm.execute!({ path: "/", recursive: true }, ctx)).rejects.toThrow(/root directory/);
    await expect(tools.drive9_stat.execute!({ path: "/missing.md" }, ctx)).rejects.toSatisfy((err: Error) => {
      return !err.message.includes("/workspace");
    });
  });
});
