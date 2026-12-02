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
  let lastFindQuery: string | undefined;
  let lastTagHeaders: Record<string, string>;
  let requestCount: number;

  beforeAll(async () => {
    files = new Map();
    tagsMap = new Map();
    mkdirQueries = [];
    lastTagHeaders = {};
    requestCount = 0;
    server = createServer(async (req, res) => {
      requestCount++;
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

      if (req.method === "POST" && url.searchParams.has("rename")) {
        const src = decodeURIComponent(String(req.headers["x-dat9-rename-source"] ?? ""));
        const data = files.get(src);
        if (!data) {
          res.statusCode = 404;
          res.end("not found");
          return;
        }
        files.set(fsPath, data);
        files.delete(src);
        res.statusCode = 200;
        res.end();
        return;
      }

      if (req.method === "PUT") {
        files.set(fsPath, new Uint8Array(body));
        lastDescHeader = typeof req.headers["x-dat9-description"] === "string" ? req.headers["x-dat9-description"] : undefined;
        lastTagHeaders = {};
        const rawTag = req.headers["x-dat9-tag"];
        const tagValues = Array.isArray(rawTag) ? rawTag : rawTag ? [rawTag] : [];
        for (const item of tagValues) {
          for (const part of item.split(",")) {
            const idx = part.indexOf("=");
            if (idx > 0) {
              lastTagHeaders[part.slice(0, idx).trim()] = part.slice(idx + 1).trim();
            }
          }
        }
        if (Object.keys(lastTagHeaders).length > 0) {
          tagsMap.set(fsPath, { ...lastTagHeaders });
        }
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
        lastFindQuery = url.search;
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
        const rec = url.searchParams.get("recursive");
        if (rec === "1" || rec === "true") {
          const prefix = fsPath.endsWith("/") ? fsPath : `${fsPath}/`;
          for (const key of Array.from(files.keys())) {
            if (key === fsPath || key.startsWith(prefix)) {
              files.delete(key);
            }
          }
          res.statusCode = 204;
          res.end();
          return;
        }
        if (!files.has(fsPath)) {
          res.statusCode = 404;
          res.setHeader("Content-Type", "application/json");
          res.end(JSON.stringify({ error: `missing at /api/v1 ${fsPath} vs /workspace2/foo` }));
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
    requestCount = 0;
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

  it("validates required fields, types, and unknown keys before hitting backend (prevents data loss)", async () => {
    const client = new Client(baseUrl, "placeholder-key");
    const tools = createDrive9Tools(client);
    files.set("/existing.txt", new TextEncoder().encode("important data"));

    const validate = async (toolName: string, input: unknown) => {
      const schema = tools[toolName].inputSchema as {
        validate?: (v: unknown) => Promise<{ success: boolean }> | { success: boolean };
      };
      expect(typeof schema.validate).toBe("function");
      return await schema.validate!(input);
    };

    // Missing content on drive9_write must fail schema validation AND execute without touching /existing.txt.
    expect((await validate("drive9_write", { path: "/existing.txt" })).success).toBe(false);
    await expect(tools.drive9_write.execute!({ path: "/existing.txt" } as never, ctx)).rejects.toThrow(/content/);
    expect(new TextDecoder().decode(files.get("/existing.txt"))).toBe("important data");

    // String "false" for recursive on drive9_rm must fail validation AND execute without calling backend.
    expect((await validate("drive9_rm", { path: "/existing.txt", recursive: "false" })).success).toBe(false);
    await expect(
      tools.drive9_rm.execute!({ path: "/existing.txt", recursive: "false" } as never, ctx)
    ).rejects.toThrow(/recursive/);

    // Unknown property and non-string tag value must fail validation AND execute.
    expect((await validate("drive9_ls", { path: "/", extra: true })).success).toBe(false);
    expect((await validate("drive9_write", { path: "/a.txt", content: "hi", tags: { k: 123 } })).success).toBe(false);
    expect((await validate("drive9_write", { path: "/a.txt", content: "hi", description: "" })).success).toBe(false);
    await expect(
      tools.drive9_write.execute!({ path: "/a.txt", content: "hi", tags: { k: 123 } } as never, ctx)
    ).rejects.toThrow(/tags\.k/);

    // Zero HTTP requests should have reached the backend across all invalid calls.
    expect(requestCount).toBe(0);
    expect(new TextDecoder().decode(files.get("/existing.txt"))).toBe("important data");
  });

  it("covers ls, stat, append, mv, recursive rm, tags, find/grep limits, constructor bounds, and path-safe error redaction", async () => {
    const client = new Client(baseUrl, "placeholder-key");

    // Constructor validation.
    expect(() => createDrive9Tools(null as never)).toThrow(/client is required/);
    expect(() => createDrive9Tools(client, { maxReadBytes: 0 })).toThrow(/maxReadBytes/);
    expect(() => createDrive9Tools(client, { maxWriteBytes: 0 })).toThrow(/maxWriteBytes/);
    expect(() => createDrive9Tools(client, { root: "/../bad" })).toThrow(/\.\./);

    const tools = createDrive9Tools(client, { maxWriteBytes: 64 });

    // Write with tags + stat + ls.
    await tools.drive9_write.execute!(
      { path: "/docs/a.md", content: "v1", tags: { env: "prod" }, description: "release note" },
      ctx
    );
    expect(lastTagHeaders.env).toBe("prod");
    const st = await tools.drive9_stat.execute!({ path: "/docs/a.md" }, ctx);
    expect(st).toMatchObject({ path: "/docs/a.md", is_dir: false, size: 2, tags: { env: "prod" } });
    const ls = (await tools.drive9_ls.execute!({ path: "/docs" }, ctx)) as { entries: { name: string }[] };
    expect(ls.entries.some((e) => e.name === "a.md")).toBe(true);

    // Oversized write & description > 200 chars rejected.
    await expect(tools.drive9_write.execute!({ path: "/docs/big.md", content: "x".repeat(65) }, ctx)).rejects.toThrow(
      /maximum size/
    );
    await expect(
      tools.drive9_write.execute!({ path: "/docs/d.md", content: "ok", description: "a".repeat(201) }, ctx)
    ).rejects.toThrow(/200 characters/);

    // Append (small rewrite fallback via PUT on missing ?append) & oversized append.
    await tools.drive9_append.execute!({ path: "/docs/a.md", content: "+v2" }, ctx);
    expect(new TextDecoder().decode(files.get("/docs/a.md"))).toBe("v1+v2");
    await expect(tools.drive9_append.execute!({ path: "/docs/a.md", content: "x".repeat(65) }, ctx)).rejects.toThrow(
      /maximum size/
    );

    // Rename & recursive delete on non-root directory.
    await tools.drive9_mv.execute!({ src: "/docs/a.md", dst: "/docs/b.md" }, ctx);
    expect(files.has("/docs/a.md")).toBe(false);
    expect(files.has("/docs/b.md")).toBe(true);
    await tools.drive9_rm.execute!({ path: "/docs", recursive: true }, ctx);
    expect(files.has("/docs/b.md")).toBe(false);

    // Find filters + invalid size range + grep bounds.
    await tools.drive9_find.execute!(
      { path: "/", name: "*.md", tag: "env=prod", newer: "2026-01-01", older: "2026-12-31", min_size: 1, max_size: 100 },
      ctx
    );
    expect(lastFindQuery).toContain("name=*.md");
    expect(lastFindQuery).toContain("minsize=1");
    expect(lastFindQuery).toContain("maxsize=100");
    await expect(tools.drive9_find.execute!({ min_size: 50, max_size: 10 }, ctx)).rejects.toThrow(/exceed/);
    await expect(tools.drive9_find.execute!({ min_size: -1 }, ctx)).rejects.toThrow(/non-negative/);
    await expect(tools.drive9_grep.execute!({ query: "   " }, ctx)).rejects.toThrow(/query/);
    await expect(tools.drive9_grep.execute!({ query: "ok", limit: 101 }, ctx)).rejects.toThrow(/between 1 and 100/);

    // Error redaction respects path boundaries: /a must not corrupt /api/v1, /workspace must not corrupt /workspace2/foo.
    const shortRootTools = createDrive9Tools(client, { root: "/a" });
    await expect(shortRootTools.drive9_rm.execute!({ path: "/nope.txt" }, ctx)).rejects.toSatisfy((err: Error) => {
      return err.message.includes("/api/v1") && !err.message.includes("/a/nope.txt");
    });
    const wsTools = createDrive9Tools(client, { root: "/workspace" });
    await expect(wsTools.drive9_rm.execute!({ path: "/nope.txt" }, ctx)).rejects.toSatisfy((err: Error) => {
      return err.message.includes("/workspace2/foo") && !err.message.includes("/workspace/nope.txt");
    });
  });
});
