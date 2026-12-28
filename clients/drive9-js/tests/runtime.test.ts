import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { http, HttpResponse } from "msw";
import { setupServer } from "msw/node";
import {
  Client,
  RuntimeBusyError,
  RuntimeCanceledError,
  RuntimeNotEnabledError,
  RuntimeOutcomeUnknownError,
  RuntimeStartError,
  RuntimeTimeoutError,
  isRuntimeOutcomeUnknown,
} from "../src/index.js";

const server = setupServer();
beforeAll(() => server.listen({ onUnhandledRequest: "error" }));
afterAll(() => server.close());

describe("runtime exec", () => {
  it("submits sandbox and deps_fs_id on the main view", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", async ({ request }) => {
      const payload = await request.json() as Record<string, unknown>;
      expect(payload).toEqual({
        argv: ["/bin/sh", "-c", "tmux -V"],
        timeout_ms: 30000,
        workspace: { root: "/tidb-link/sessions/session-a", deps_fs_id: "tenant-A" },
        sandbox: "agentcore",
      });
      return new HttpResponse([
        `{"type":"started","execution_id":"rex_12345678","sandbox":"new"}`,
        `{"type":"exit","execution_id":"rex_12345678","exit_code":0,"duration_ms":1}`,
        "",
      ].join("\n"), { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    await expect(new Client("http://localhost:9009", "test-key").exec({
      command: "tmux -V",
      timeout_ms: 30000,
      sandbox: "agentcore",
      workspace: { root: "/tidb-link/sessions/session-a", deps_fs_id: "tenant-A" },
    })).resolves.toMatchObject({ exitCode: 0 });
  });

  it("validates and sends the same provider and dependency even with getters", async () => {
    let reads = 0;
    class Workspace {
      root = "/repo";
      get deps_fs_id() { return ++reads === 1 ? "tools-v1" : "wrong"; }
      toJSON() { return { deps_layer_id: "old" }; }
    }
    class Request {
      command = "tmux -V";
      get sandbox() { return "agentcore"; }
      workspace = new Workspace();
    }
    let payload: unknown;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", async ({ request }) => {
      payload = await request.json();
      return HttpResponse.json({ code: "PUBLISHED_FS_UNAVAILABLE", error: "unavailable" }, { status: 503 });
    }));
    await expect(new Client("http://localhost:9009", "test-key").exec(new Request()))
      .rejects.toMatchObject({ name: "RuntimeStartError", statusCode: 503 });
    expect(payload).toEqual({
      argv: ["/bin/sh", "-c", "tmux -V"], sandbox: "agentcore",
      workspace: { root: "/repo", deps_fs_id: "tools-v1" },
    });
    expect(reads).toBe(1);
  });

  it("preserves a MANIFEST line in a start rejection", async () => {
    const message = `MANIFEST line 3: source not found "bin/tmux"`;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () =>
      new HttpResponse(JSON.stringify({ type: "error", execution_id: "rex_12345678", error_code: "start_failed", message }) + "\n",
        { headers: { "Content-Type": "application/x-ndjson" } })));
    const result = new Client("http://localhost:9009", "test-key").exec({
      argv: ["tmux", "-V"], sandbox: "agentcore", workspace: { root: "/", deps_fs_id: "tenant-A" },
    });
    await expect(result).rejects.toMatchObject({ name: "RuntimeStartError", message, code: "start_failed", executionId: "rex_12345678" });
    await expect(result).rejects.toHaveProperty("statusCode", undefined);
  });

  it("keeps extra fields for FS validation instead of silently dropping constraints", async () => {
    const client = new Client("http://localhost:9009", "test-key");
    const request = {
      command: "true", deps_fs_id: "misplaced",
      workspace: { root: "/repo", readOnly: true, layerId: "wrong", persistence: "workspace" },
    };
    let payload: unknown;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", async ({ request }) => {
      payload = await request.json();
      return HttpResponse.json({ code: "invalid_request", error: "unknown field" }, { status: 400 });
    }));
    await expect(client.exec(request)).rejects.toMatchObject({ code: "invalid_request", statusCode: 400 });
    expect(payload).toEqual({
      argv: ["/bin/sh", "-c", "true"], deps_fs_id: "misplaced", workspace: request.workspace,
    });
  });

  it("rejects retired and conflicting dependency selectors before sending", async () => {
    const client = new Client("http://localhost:9009", "test-key");
    let calls = 0;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
      calls++;
      return new HttpResponse(null, { status: 400 });
    }));
    const legacy = { command: "true", deps_layer_id: "old" };
    await expect(client.exec(legacy)).rejects.toBeInstanceOf(RuntimeStartError);
    const conflict = client.withView({ layerId: "layer_01j8z6kh2m9q7w3r5t6y8v0p1a" }).exec({
      command: "true", workspace: { deps_fs_id: "A" },
    });
    await expect(conflict).rejects.toBeInstanceOf(RuntimeStartError);
    await expect(conflict).rejects.toMatchObject({ code: "invalid_request", statusCode: undefined });
    for (const key of ["LAYER_ID", "Layer_Id"]) {
      await expect(client.exec({
        command: "true", workspace: { deps_fs_id: "tools-v1", [key]: "feature" },
      })).rejects.toMatchObject({ name: "RuntimeStartError", code: "invalid_request", statusCode: undefined });
    }
    await expect(client.exec({
      argv: ["true"],
      workspace: { root: "/", deps_layer_id: "layer_old" },
    } as any)).rejects.toBeInstanceOf(RuntimeStartError);
    await expect(client.exec({
      argv: ["true"],
      workspace: { root: "/", layer_id: "layer-still-selected", deps_fs_id: "tenant-A" },
    })).rejects.toBeInstanceOf(RuntimeStartError);
    await expect(client.exec({
      argv: ["true"], workspace: { root: "/", deps_fs_id: " tenant-A" },
    })).rejects.toBeInstanceOf(RuntimeStartError);
    await expect(client.exec({
      argv: ["true"], sandbox: " ", workspace: { root: "/" },
    })).rejects.toBeInstanceOf(RuntimeStartError);
    expect(calls).toBe(0);
  });

  it("rejects noncanonical deps_fs_id casing locally, even alongside the canonical field", async () => {
    const client = new Client("http://localhost:9009", "test-key");
    let calls = 0;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
      calls++;
      return HttpResponse.json({ error: "unavailable", code: "PUBLISHED_FS_UNAVAILABLE" }, { status: 503 });
    }));
    for (const selection of [
      { workspace: { root: "/", DEPS_FS_ID: "tools-v1" } },
      { workspace: { root: "/", deps_FS_Id: "tools-v1" } },
      { workspace: { deps_fs_id: "tools-v1", Deps_Fs_Id: "other" } },
      { workspace: { root: "/", "dep\u017f_fs_id": "tools-v1" } },
      { DEPS_FS_ID: "tools-v1" },
      { WORKSPACE: { DEPS_FS_ID: "tools-v1" } },
      { WORKSPACE: { toJSON: () => ({ deps_fs_id: "tools-v1" }) } },
      { Workspace: { deps_fs_id: "tools-v1" } },
    ]) {
      const result = client.exec({ command: "true", ...selection });
      await expect(result).rejects.toBeInstanceOf(RuntimeStartError);
      await expect(result).rejects.toMatchObject({
        code: "invalid_request", message: expect.stringContaining("workspace.deps_fs_id"), statusCode: undefined,
      });
    }
    expect(calls).toBe(0);
  });

  it("accepts explicit undefined deps_fs_id as absent", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", async ({ request }) => {
      const payload = await request.json() as Record<string, unknown>;
      expect(payload).toEqual({ argv: ["true"], sandbox: "daytona", workspace: { root: "/" } });
      return new HttpResponse([
        `{"type":"started","execution_id":"rex_12345678","sandbox":"new"}`,
        `{"type":"exit","execution_id":"rex_12345678","exit_code":0,"duration_ms":1}`,
        "",
      ].join("\n"), { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    await expect(new Client("http://localhost:9009", "test-key").exec({
      argv: ["true"],
      sandbox: "daytona", workspace: { root: "/", deps_fs_id: undefined },
    })).resolves.toMatchObject({ exitCode: 0 });
  });

  it("enforces the Published FS ID grammar for deps_fs_id", async () => {
    const client = new Client("http://localhost:9009", "test-key");
    for (const deps of ["", "-x", "--help", "_x", "a.b", "a b", "a/b", " a", "é", "a".repeat(65)]) {
      await expect(client.exec({
        argv: ["true"], workspace: { root: "/", deps_fs_id: deps },
      })).rejects.toBeInstanceOf(RuntimeStartError);
    }
  });

  it("streams separate output and returns a nonzero exit", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", async ({ request }) => {
      expect(request.headers.get("authorization")).toBe("Bearer test-key");
      const payload = await request.json() as Record<string, unknown>;
      expect(payload).toMatchObject({
        argv: ["sh", "-c", "exit 7"],
        workspace: { root: "/project", layer_id: "pi-fork-layer" },
      });
      expect(payload.workspace).not.toHaveProperty("persistence");
      expect(payload).not.toHaveProperty("execution_class");
      expect(payload).not.toHaveProperty("resources");
      const body = [
        `{"type":"heartbeat"}`,
        `{"type":"started","execution_id":"rex_12345678","cwd":"/workspace","sandbox":"new"}`,
        `{"type":"heartbeat"}`,
        `{"type":"stdout","execution_id":"rex_12345678","data_base64":"aGVsbG8="}`,
        `{"type":"stderr","execution_id":"rex_12345678","data_base64":"d2Fybg=="}`,
        `{"type":"exit","execution_id":"rex_12345678","exit_code":7,"duration_ms":12}`,
        "",
      ].join("\n");
      return new HttpResponse(body, { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    const stdout: string[] = [];
    const stderr: string[] = [];
    const result = await new Client("http://localhost:9009", "test-key").exec({
      argv: ["sh", "-c", "exit 7"], workspace: { root: "/project", layer_id: "pi-fork-layer" },
    }, {
      onStdout: (chunk) => { stdout.push(new TextDecoder().decode(chunk)); },
      onStderr: (chunk) => { stderr.push(new TextDecoder().decode(chunk)); },
    });
    expect(result).toEqual({ executionId: "rex_12345678", exitCode: 7, durationMs: 12, sandbox: "new" });
    expect(stdout).toEqual(["hello"]);
    expect(stderr).toEqual(["warn"]);
  });

  it("does not retry when the stream ends before terminal", async () => {
    let calls = 0;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
      calls++;
      return new HttpResponse(`{"type":"started","execution_id":"rex_12345678"}\n`, {
        headers: { "Content-Type": "application/x-ndjson" },
      });
    }));
    const promise = new Client("http://localhost:9009", "test-key").exec({ argv: ["true"], workspace: { root: "/" } });
    await expect(promise).rejects.toBeInstanceOf(RuntimeOutcomeUnknownError);
    expect(calls).toBe(1);
  });

  it("does not trust a start failure for another execution", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse([
      `{"type":"started","execution_id":"rex_12345678"}`,
      `{"type":"error","execution_id":"rex_other000","error_code":"start_failed","message":"failed"}`,
      "",
    ].join("\n"), { headers: { "Content-Type": "application/x-ndjson" } })));
    await expect(new Client("http://localhost:9009", "test-key").exec({ command: "true" }))
      .rejects.toMatchObject({ name: "RuntimeOutcomeUnknownError", executionId: "rex_12345678" });
  });

  it("rejects malformed protocol as unknown", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse([
      `{"type":"started","execution_id":"rex_12345678"}`,
      `{"type":"stdout","execution_id":"rex_12345678","data_base64":"***"}`,
      "",
    ].join("\n"), { headers: { "Content-Type": "application/x-ndjson" } })));
    try {
      await new Client("http://localhost:9009", "test-key").exec({ argv: ["true"], workspace: { root: "/" } });
      throw new Error("expected runtime failure");
    } catch (error) {
      expect(isRuntimeOutcomeUnknown(error)).toBe(true);
    }
  });

  it.each([
    ["start_failed", RuntimeStartError],
    ["timed_out", RuntimeTimeoutError],
    ["canceled", RuntimeCanceledError],
    ["outcome_unknown", RuntimeOutcomeUnknownError],
  ])("maps %s to a typed error", async (code, expected) => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse(
      `{"type":"error","error_code":"${code}","message":"failed"}\n`,
      { headers: { "Content-Type": "application/x-ndjson" } },
    )));
    await expect(new Client("http://localhost:9009", "test-key").exec({ argv: ["true"], workspace: { root: "/" } }))
      .rejects.toBeInstanceOf(expected);
  });

  it("uses AbortSignal to request and confirm remote cancellation", async () => {
    let cancelCalls = 0;
    server.use(
      http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse(
        new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode(`{"type":"started","execution_id":"rex_12345678"}\n`));
          },
        }),
        { headers: { "Content-Type": "application/x-ndjson" } },
      )),
      http.post("http://localhost:9009/v1/runtime/executions/rex_12345678/cancel", () => {
        cancelCalls++;
        return HttpResponse.json({ canceled: true });
      }),
    );
    const controller = new AbortController();
    const promise = new Client("http://localhost:9009", "test-key").exec(
      { argv: ["sleep", "30"], workspace: { root: "/" } },
      { signal: controller.signal, onStarted: () => { controller.abort(); } },
    );
    await expect(promise).rejects.toBeInstanceOf(RuntimeCanceledError);
    expect(cancelCalls).toBe(1);
  });

  const started = '{"type":"started","execution_id":"rex_12345678"}\n';
  const wrongId = '{"type":"error","execution_id":"rex_other000","error_code":"start_failed","message":"failed"}\n';
  const exit = '{"type":"exit","execution_id":"rex_12345678","exit_code":7,"duration_ms":1}\n';
  const failure = (code: string) => JSON.stringify({
    type: "error", execution_id: "rex_12345678", error_code: code, message: "failed",
  }) + "\n";
  it.each([
    ["BOM on error", "\uFEFF" + failure("start_failed")],
    ["BOM on last line", "\uFEFF" + failure("start_failed").trimEnd()],
    ["BOM-only line", "\uFEFF\n" + exit],
    ["padded BOM", " \uFEFF \n" + failure("start_failed")],
    ["stdout cwd", '{"type":"stdout","execution_id":"rex_12345678","data_base64":"YQ==","cwd":42}\n' + exit],
    ["stderr sandbox", '{"type":"stderr","execution_id":"rex_12345678","data_base64":"YQ==","sandbox":null}\n' + exit],
    ["exit sandbox", exit.replace("}", ',"sandbox":false}')],
    ["exit cwd", exit.replace("}", ',"cwd":{}}')],
  ])("rejects %s before trusting a terminal result", async (_, tail) => {
    const output = vi.fn();
    const mock = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response(started + tail,
      { headers: { "Content-Type": "application/x-ndjson" } }));
    try {
      await expect(new Client("http://localhost:9009", "test-key").exec({ command: "true" },
        { onStdout: output, onStderr: output }))
        .rejects.toMatchObject({ name: "RuntimeOutcomeUnknownError", executionId: "rex_12345678" });
      expect(output).not.toHaveBeenCalled();
      expect(mock).toHaveBeenCalledTimes(1);
    } finally {
      mock.mockRestore();
    }
  });

  it("allows ordinary blank lines and preserves U+FEFF inside a diagnostic", async () => {
    const message = "before\uFEFFafter";
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse(
      started + " \t\r\n" + failure("start_failed").replace('"failed"', JSON.stringify(message)),
      { headers: { "Content-Type": "application/x-ndjson" } })));
    await expect(new Client("http://localhost:9009", "test-key").exec({ command: "true" }))
      .rejects.toMatchObject({ name: "RuntimeStartError", message });
  });

  it.each([
    ["invalid_request", failure("invalid_request"), true, RuntimeOutcomeUnknownError],
    ["unavailable", failure("unavailable"), false, RuntimeOutcomeUnknownError],
    ["start_failed", '{"type":"stderr","execution_id":"rex_12345678","data_base64":"YQ=="}\n' + failure("start_failed"), true, RuntimeOutcomeUnknownError],
    ["wrong ID", wrongId, true, RuntimeOutcomeUnknownError],
    ["wrong ID and failed cancel", wrongId, false, RuntimeOutcomeUnknownError],
    ["invalid JSON", "{\n", true, RuntimeOutcomeUnknownError],
    ["invalid UTF-8", Buffer.from([0xff, 10]), true, RuntimeOutcomeUnknownError],
    ["invalid base64", '{"type":"stdout","execution_id":"rex_12345678","data_base64":"***"}\n', true, RuntimeOutcomeUnknownError],
    ["oversized frame", "x".repeat((1 << 20) + 1), true, RuntimeOutcomeUnknownError],
    ["interrupted read", "", true, RuntimeCanceledError],
    ["unconfirmed cancel", "", false, RuntimeOutcomeUnknownError],
    ["confirmed start failure", wrongId.replace("rex_other000", "rex_12345678"), null, RuntimeStartError],
    ["unknown terminal", '{"type":"error","execution_id":"rex_12345678","error_code":"outcome_unknown","message":"lost"}\n', null, RuntimeOutcomeUnknownError],
    ["valid exit", exit, null, null],
  ] as const)("preserves execution evidence when onStarted aborts: %s", async (name, tail, ack, expected) => {
    const controller = new AbortController();
    const calls: string[] = [];
    const mock = vi.spyOn(globalThis, "fetch").mockImplementation(async url => {
      calls.push(String(url));
      if (String(url).endsWith("/cancel")) return Response.json({ canceled: ack });
      // One read delivers both frames before the abort can interrupt the next read.
      const bytes = Buffer.concat([Buffer.from(started), Buffer.from(tail)]);
      return new Response(bytes, { headers: { "Content-Type": "application/x-ndjson" } });
    });
    try {
      const result = new Client("http://localhost:9009", "test-key").exec(
        { command: "true" }, { signal: controller.signal, onStarted: () => controller.abort() },
      );
      if (expected) {
        await expect(result).rejects.toBeInstanceOf(expected);
        await expect(result).rejects.toMatchObject({ executionId: "rex_12345678" });
        if (["invalid_request", "unavailable", "start_failed"].includes(name)) {
          await expect(result).rejects.toMatchObject({ cause: { code: name, message: "failed" } });
        }
        if (tail === wrongId) await expect(result).rejects.toMatchObject({ cause: { message: "invalid runtime error frame" } });
      } else {
        await expect(result).resolves.toMatchObject({ exitCode: 7, executionId: "rex_12345678" });
      }
      const urls = ["http://localhost:9009/v1/runtime/exec"];
      if (ack !== null) {
        urls.push("http://localhost:9009/v1/runtime/executions/rex_12345678/cancel");
      }
      expect(calls).toEqual(urls);
    } finally {
      mock.mockRestore();
    }
  });

  it("requires confirmed cancellation", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/executions/rex_12345678/cancel", () => HttpResponse.json({ canceled: true })));
    await new Client("http://localhost:9009", "test-key").cancelRuntimeExecution("rex_12345678");

    server.use(http.post("http://localhost:9009/v1/runtime/executions/rex_12345678/cancel", () =>
      HttpResponse.json({ error: "unconfirmed", code: "outcome_unknown" }, { status: 503 })));
    const promise = new Client("http://localhost:9009", "test-key").cancelRuntimeExecution("rex_12345678");
    await expect(promise).rejects.toBeInstanceOf(RuntimeOutcomeUnknownError);
  });

  it("runs a command line through the shell and reports the sandbox", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", async ({ request }) => {
      const payload = await request.json() as Record<string, unknown>;
      expect(payload).toMatchObject({ argv: ["/bin/sh", "-c", "npm ci && npm test"], cwd: "web", workspace: {} });
      expect(payload).not.toHaveProperty("command");
      const body = [
        `{"type":"started","execution_id":"rex_12345678","cwd":"/workspace/web","sandbox":"warm"}`,
        `{"type":"exit","execution_id":"rex_12345678","exit_code":0,"duration_ms":3}`,
        "",
      ].join("\n");
      return new HttpResponse(body, { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    let started: unknown;
    const result = await new Client("http://localhost:9009", "test-key").exec(
      { command: "npm ci && npm test", cwd: "web" },
      { onStarted: (event) => { started = event; } },
    );
    expect(started).toEqual({ executionId: "rex_12345678", cwd: "/workspace/web", sandbox: "warm" });
    expect(result.sandbox).toBe("warm");
    await expect(new Client("http://localhost:9009", "test-key").exec({ command: "x", argv: ["y"] }))
      .rejects.toBeInstanceOf(RuntimeStartError);
  });

  it("types busy and disabled servers", async () => {
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () =>
      HttpResponse.json({ error: "too many commands are already running", code: "busy" }, { status: 429, headers: { "Retry-After": "7" } })));
    const busy = new Client("http://localhost:9009", "test-key").exec({ argv: ["true"] });
    await expect(busy).rejects.toBeInstanceOf(RuntimeBusyError);
    await expect(busy).rejects.toMatchObject({ retryAfterMs: 7000 });

    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse(null, { status: 404 })));
    await expect(new Client("http://localhost:9009", "test-key").exec({ argv: ["true"] })).rejects.toBeInstanceOf(RuntimeNotEnabledError);
  });

  it("reads capabilities leniently and rejects old servers", async () => {
    server.use(http.get("http://localhost:9009/v1/runtime/capabilities", () => HttpResponse.json({
      version: 2, provider: "daytona", persistence: "workspace", workspace_path: "/workspace", user: "agent",
      streaming: true, cancel: true, max_active_per_tenant: 4, future_field: true,
    })));
    await expect(new Client("http://localhost:9009", "test-key").runtimeCapabilities())
      .resolves.toMatchObject({ provider: "daytona", workspace_path: "/workspace", user: "agent" });

    server.use(http.get("http://localhost:9009/v1/runtime/capabilities", () => HttpResponse.json({ version: 1, streaming: true })));
    await expect(new Client("http://localhost:9009", "test-key").runtimeCapabilities()).rejects.toThrow("too old");

    server.use(http.get("http://localhost:9009/v1/runtime/capabilities", () => new HttpResponse(null, { status: 404 })));
    await expect(new Client("http://localhost:9009", "test-key").runtimeCapabilities()).rejects.toBeInstanceOf(RuntimeNotEnabledError);
  });
  it.each([
    ["start_failed", "", RuntimeStartError],
    ["start_failed", "stdout", RuntimeOutcomeUnknownError],
    ["start_failed", "stderr", RuntimeOutcomeUnknownError],
    ["outcome_unknown", "", RuntimeOutcomeUnknownError],
    ["invalid_request", "", RuntimeOutcomeUnknownError],
    ["unavailable", "", RuntimeOutcomeUnknownError],
  ] as const)("classifies %s after entrypoint startup with output '%s'", async (code, output, expected) => {
    const id = "rex_12345678";
    const frames = [
      { type: "started", execution_id: id, sandbox: "new" },
      { type: "heartbeat" },
      ...(output ? [{ type: output, execution_id: id, data_base64: "YQ==" }] : []),
      { type: "error", execution_id: id, error_code: code, message: "failed" },
    ];
    let calls = 0;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
      calls++;
      return new HttpResponse(frames.map(f => JSON.stringify(f)).join("\n") + "\n",
        { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    const result = new Client("http://localhost:9009", "test-key").exec({
      command: "true", cwd: "missing", sandbox: "agentcore", workspace: { deps_fs_id: "tools-v1" },
    });
    await expect(result).rejects.toBeInstanceOf(expected);
    await expect(result).rejects.toMatchObject({ executionId: id, message: "failed" });
    if (expected === RuntimeStartError) await expect(result).rejects.toMatchObject({ code, statusCode: undefined });
    expect(calls).toBe(1);
  });
  it.each([
    '"error_code":"outcome_unknown","error_code":"start_failed"',
    '"error_code":"start_failed","error\\u005fcode":"start_failed"',
    '"exit_code":null,"error_code":"start_failed"',
    '"duration_ms":null,"error_code":"start_failed"',
    '"cwd":42,"error_code":"start_failed"',
    '"sandbox":null,"error_code":"start_failed"',
    '"sandbox":"other","error_code":"start_failed"',
  ])("rejects ambiguous start evidence: %s", async fields => {
    let calls = 0;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
      calls++;
      return new HttpResponse(started + `{"type":"error","execution_id":"rex_12345678",${fields},"message":"failed"}\n`,
        { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    await expect(new Client("http://localhost:9009", "test-key").exec({ command: "true" }))
      .rejects.toMatchObject({ name: "RuntimeOutcomeUnknownError", executionId: "rex_12345678" });
    expect(calls).toBe(1);
  });

  it.each([
    [false, "rex_12345678", RuntimeStartError],
    [false, "bad", RuntimeOutcomeUnknownError],
    [false, "", RuntimeOutcomeUnknownError],
    [false, null, RuntimeOutcomeUnknownError],
    [false, 42, RuntimeOutcomeUnknownError],
    [true, undefined, RuntimeStartError],
    [true, "rex_12345678", RuntimeStartError],
    [true, "rex_other000", RuntimeOutcomeUnknownError],
    [true, "", RuntimeOutcomeUnknownError],
    [true, null, RuntimeOutcomeUnknownError],
    [true, 42, RuntimeOutcomeUnknownError],
  ] as const)("checks heartbeat ID after started=%s with ID %s", async (afterStart, id, expected) => {
    const heartbeat = JSON.stringify({ type: "heartbeat", execution_id: id });
    const terminal = JSON.stringify({
      type: "error", execution_id: afterStart ? "rex_12345678" : undefined,
      error_code: "start_failed", message: "failed",
    });
    let calls = 0;
    server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
      calls++;
      return new HttpResponse((afterStart ? started : "") + heartbeat + "\n" + terminal + "\n",
        { headers: { "Content-Type": "application/x-ndjson" } });
    }));
    const result = new Client("http://localhost:9009", "test-key").exec({ command: "true" });
    await expect(result).rejects.toBeInstanceOf(expected);
    await expect(result).rejects.toMatchObject({ executionId: afterStart ? "rex_12345678" : "" });
    expect(calls).toBe(1);
  });

  it("distinguishes dependency admission from gateway errors without resubmitting", async () => {
    const unavailable = '{"code":"PUBLISHED_FS_UNAVAILABLE","error":"published filesystem unavailable"}';
    const invalid = new TextEncoder().encode(unavailable);
    invalid[unavailable.indexOf("published")] = 0xff;
    const corrupt = (text: string) => {
      const bytes = new TextEncoder().encode(text);
      bytes[text.indexOf("!")] = 0xff;
      return bytes;
    };
    for (const [status, body, deps, expected] of [
      [503, "\uFEFF" + unavailable, true, "unknown"],
      [404, '\uFEFF{"code":"PUBLISHED_FS_NOT_FOUND","error":"gone"}', true, "disabled"],
      [404, '\uFEFF{"code":"other","code":"PUBLISHED_FS_NOT_FOUND","error":"gone"}', true, "disabled"],
      [404, corrupt('{"code":"other","code":"!"}'), true, "unknown"],
      [404, corrupt('{"code":"!","code":"other"}'), true, "unknown"],
      [404, corrupt('{"code":"PUBLISHED_FS_NOT_FOUND","error":"!"}'), true, "disabled"],
      [503, '{"code":"upstream_error","code":"PUBLISHED_FS_UNAVAILABLE","error":"oops"}', true, "unknown"],
      [503, '{"error":"oops","code":"PUBLISHED_FS_UNAVAILABLE","\\u0065rror":"oops"}', true, "unknown"],
      [404, '{"code":"other","code":"PUBLISHED_FS_NOT_FOUND","error":"gone"}', true, "unknown"],
      [404, '{"code":"other","code":"PUBLISHED_FS_NOT_FOUND"', true, "unknown"],
      [404, '{"code":"other","\\u0063ode"', true, "unknown"],
      [404, new TextEncoder().encode('{"code":"other","code":"缺').slice(0, -1), true, "unknown"],
      [404, new TextEncoder().encode('{"code":"缺').slice(0, -1), true, "disabled"],
      [404, '{"code":"other"', true, "disabled"],
      [404, '{"code":"other","meta":{"code":"nested"}', true, "disabled"],
      [404, '{"code":"other","error":"code"', true, "disabled"],
      [404, '{"code":invalid,"code":"gone"}', true, "disabled"],
      [404, '{"code":1,bad "code"', true, "disabled"],
      [404, '{"code":"other","meta":[{"code":"nested"}], "code":', true, "unknown"],
      [404, '{"code":"other","code":"gone"', false, "disabled"],
      [503, JSON.stringify({ code: "PUBLISHED_FS_UNAVAILABLE", error: 'a "code": {x} [y] \\ path', meta: { code: 2 } }), true, "PUBLISHED_FS_UNAVAILABLE"],
      [503, unavailable, true, "PUBLISHED_FS_UNAVAILABLE"],
      [503, unavailable.replace("published filesystem unavailable", "pool unavailable"), true, "PUBLISHED_FS_UNAVAILABLE"],
      [404, '{"code":"PUBLISHED_FS_NOT_FOUND","error":"gone"}', true, "PUBLISHED_FS_NOT_FOUND"],
      [403, '{"error":"scoped token cannot access published filesystem"}', true, "http_error"],
      [403, '{"error":"fs access denied"}', true, "http_error"],
      [400, '{"code":"invalid_request","error":"deps_fs_id unsupported"}', true, "invalid_request"],
      [404, "", true, "disabled"],
      [503, unavailable, false, "unknown"],
      [503, '{"code":"upstream_error","error":"service unavailable"}', true, "unknown"],
      [502, unavailable, true, "unknown"],
      [503, '{"Code":"PUBLISHED_FS_UNAVAILABLE","Error":"no"}', true, "unknown"],
      [503, invalid, true, "unknown"],
      [503, '{"code":"PUBLISHED_FS_UNAVAILABLE","error":""}', true, "unknown"],
      [503, '{"code":"PUBLISHED_FS_UNAVAILABLE"}', true, "unknown"],
      [503, unavailable + " ".repeat(1 << 20), true, "unknown"],
      [503, unavailable.slice(0, -1), true, "unknown"],
    ] as const) {
      let calls = 0;
      server.use(http.post("http://localhost:9009/v1/runtime/exec", () => {
        calls++;
        return new HttpResponse(body, { status, headers: { "Content-Type": "application/json" } });
      }));
      const result = new Client("http://localhost:9009", "test-key").exec({
        argv: ["true"], workspace: deps ? { deps_fs_id: "A" } : {},
      });
      if (expected === "unknown") await expect(result).rejects.toBeInstanceOf(RuntimeOutcomeUnknownError);
      else if (expected === "disabled") await expect(result).rejects.toBeInstanceOf(RuntimeNotEnabledError);
      else {
        await expect(result).rejects.toBeInstanceOf(RuntimeStartError);
        await expect(result).rejects.toMatchObject({ statusCode: status, code: expected, message: JSON.parse(String(body)).error });
      }
      expect(calls).toBe(1);
    }
  });

  it("treats redirects and gateway failures as unknown and 4xx as start failures", async () => {
    for (const [status, unknown] of [[300, true], [304, true], [307, true], [502, true], [504, true], [500, true], [408, true], [400, false], [403, false]] as const) {
      server.use(http.post("http://localhost:9009/v1/runtime/exec", () => new HttpResponse(null, { status })));
      const promise = new Client("http://localhost:9009", "test-key").exec({ argv: ["true"] });
      await expect(promise).rejects.toBeInstanceOf(unknown ? RuntimeOutcomeUnknownError : RuntimeStartError);
      if (!unknown) await expect(promise).rejects.toMatchObject({ statusCode: status, code: "http_error" });
    }
  });
});
