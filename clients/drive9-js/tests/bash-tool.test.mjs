import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { http, HttpResponse } from "msw";
import { setupServer } from "msw/node";
import { Client } from "drive9";
import { drive9HTTP } from "./helpers/drive9-http.js";

const [major, minor] = process.versions.node.split(".").map(Number);
const supported = major > 20 || (major === 20 && minor >= 19);

describe.skipIf(!supported)("bash-tool with Drive9 HTTP", () => {
  const server = setupServer();
  let example;
  let fixture;
  let client;
  beforeAll(async () => {
    example = await import("../examples/bash-tool.mjs");
    server.listen({ onUnhandledRequest: "error" });
  });
  beforeEach(() => {
    fixture = drive9HTTP();
    server.use(...fixture.handlers);
    client = new Client(fixture.base, "test-key").withSmallFileThreshold(1024 * 1024);
  });
  afterEach(() => server.resetHandlers());
  afterAll(() => server.close());

  it("runs all three tools and reconnects with a fresh runtime, then cleans up", async () => {
    const result = await example.runExample(client, { cleanup: true });
    expect(result).toMatchObject({ stdout: "persistent notes\n", persisted: "persistent notes\n" });
    expect(fixture.calls.some((call) => call.method === "PUT" && call.path === `${result.root}/notes.txt`)).toBe(true);
    expect([...fixture.nodes.keys()]).toEqual(["/"]);
  });

  it("surfaces remote permission errors and keeps the host credential outside the shell", async () => {
    fixture.put("/allowed/seed.txt", "visible");
    const { tools } = await example.createWorkspaceTools(client, "/allowed");
    const options = { toolCallId: "test", messages: [] };
    expect(await tools.readFile.execute({ path: "seed.txt" }, options)).toEqual({ content: "visible" });
    server.use(http.get(`${fixture.base}/v1/fs/allowed/seed.txt`, () => new HttpResponse(null, { status: 403 })));
    await expect(tools.readFile.execute({ path: "seed.txt" }, options)).rejects.toMatchObject({ code: "EACCES" });
    const env = await tools.bash.execute({ command: "env" }, options);
    expect(env.stdout).not.toContain("test-key");
    expect(env.stdout).not.toContain("DRIVE9_API_KEY");
    expect(fixture.calls.every((call) => call.path.startsWith("/allowed"))).toBe(true);
  });

  it("cleans up its directory when a tool cannot read the file it wrote", async () => {
    server.use(http.get(`${fixture.base}/v1/fs/*`, () => new HttpResponse(null, { status: 403 })));
    await expect(example.runExample(client, { cleanup: true })).rejects.toThrow();
    expect([...fixture.nodes.keys()]).toEqual(["/"]);
  });
});
