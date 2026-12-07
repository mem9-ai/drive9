import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { setupServer } from "msw/node";

import { Client } from "../src/index.js";
import { Drive9UnkernelFs } from "../src/unkernel.js";
import { drive9HTTP } from "./helpers/drive9-http.js";

const server = setupServer();
let fixture: ReturnType<typeof drive9HTTP>;
let client: Client;
let fs: Drive9UnkernelFs;

const text = (b: Uint8Array) => new TextDecoder().decode(b);
const bytes = (s: string) => new TextEncoder().encode(s);
const rw = { read: true, write: true, truncate: false, append: false };
const ro = { read: true, write: false, truncate: false, append: false };

beforeAll(() => server.listen({ onUnhandledRequest: "error" }));
afterEach(() => server.resetHandlers());
afterAll(() => server.close());
beforeEach(() => {
  fixture = drive9HTTP();
  fixture.put("/tenant/work/seed.txt", "hello world");
  server.use(...fixture.handlers);
  client = new Client(fixture.base, "test-key").withSmallFileThreshold(1024 * 1024);
  fs = new Drive9UnkernelFs(client, { root: "/tenant/work", attrCacheMs: 0 });
});

describe("Drive9UnkernelFs", () => {
  it("answers getattr and readdir with types, modes and stable inodes", async () => {
    await fs.mkdir("/sub", 0o750);
    await fs.symlink("/link", "seed.txt");
    expect(await fs.getattr("/seed.txt")).toMatchObject({ type: "file", mode: 0o644, size: 11, mtimeMs: 1700000000000, nlink: 1 });
    expect(await fs.getattr("/")).toMatchObject({ type: "dir" });
    expect(await fs.getattr("/link")).toMatchObject({ type: "symlink", mode: 0o777 });
    expect(await fs.readlink("/link")).toBe("seed.txt");
    const entries = await fs.readdir("/");
    expect(entries.sort((a, b) => a.name.localeCompare(b.name))).toEqual([
      { name: "link", type: "symlink" }, { name: "seed.txt", type: "file" }, { name: "sub", type: "dir" },
    ]);
    await fs.link("/seed.txt", "/hard");
    expect((await fs.getattr("/hard")).ino).toBe((await fs.getattr("/seed.txt")).ino);
    await expect(fs.getattr("/missing")).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("reads by range without fetching the whole file", async () => {
    const f = await fs.open("/seed.txt", ro);
    expect(text(await f.read(6, 100))).toBe("world");
    expect(text(await f.read(0, 5))).toBe("hello");
    expect(await f.read(50, 5)).toEqual(new Uint8Array(0));
    await f.close!();
    expect(fixture.calls.filter((c) => c.method === "GET" && c.path === "/tenant/work/seed.txt")).toHaveLength(2);
  });

  it("creates, writes at offsets and uploads at close", async () => {
    const f = await fs.create("/new.txt", 0o600);
    await f.write!(0, bytes("abc"));
    await f.write!(5, bytes("xy"));   // a hole is zero-filled
    expect(await fs.getattr("/new.txt")).toMatchObject({ size: 7, version: 0 });
    expect(text(fixture.nodes.get("/tenant/work/new.txt")!.data)).toBe("");
    await f.close!();
    expect(fixture.nodes.get("/tenant/work/new.txt")!.data).toEqual(new Uint8Array([97, 98, 99, 0, 0, 120, 121]));
    expect(fixture.nodes.get("/tenant/work/new.txt")!.mode).toBe(0o600);
    await expect(fs.create("/new.txt", 0o644)).rejects.toMatchObject({ code: "EEXIST" });
  });

  it("appends, truncates on open and resizes", async () => {
    const a = await fs.open("/seed.txt", { ...rw, append: true });
    await a.write!(0, bytes("!"));
    await a.close!();
    expect(text(fixture.nodes.get("/tenant/work/seed.txt")!.data)).toBe("hello world!");

    const t = await fs.open("/seed.txt", { ...rw, truncate: true });
    await t.write!(0, bytes("bye"));
    await t.fsync!();
    expect(text(fixture.nodes.get("/tenant/work/seed.txt")!.data)).toBe("bye");
    await t.setattr!({ size: 1 });
    await t.close!();
    expect(text(fixture.nodes.get("/tenant/work/seed.txt")!.data)).toBe("b");

    await fs.setattr("/seed.txt", { size: 3, mtimeMs: 1, uid: 0 });   // times and owners are ignored
    expect(fixture.nodes.get("/tenant/work/seed.txt")!.data).toEqual(new Uint8Array([98, 0, 0]));
  });

  it("keeps an open file working across a rename and a remove", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.write!(0, bytes("HELLO"));
    await fs.rename("/seed.txt", "/moved.txt");
    await f.close!();
    expect(text(fixture.nodes.get("/tenant/work/moved.txt")!.data)).toBe("HELLO world");
    expect(fixture.nodes.has("/tenant/work/seed.txt")).toBe(false);

    const g = await fs.open("/moved.txt", rw);
    await g.write!(0, bytes("X"));
    await fs.remove("/moved.txt", false);
    expect(text(await g.read(0, 3))).toBe("XEL");
    await g.close!();
    expect(fixture.nodes.has("/tenant/work/moved.txt")).toBe(false);
  });

  it("removes directories only when empty and replaces an empty directory on rename", async () => {
    await fs.mkdir("/d", 0o755);
    const f = await fs.create("/d/x", 0o644);
    await f.close!();
    await expect(fs.remove("/d", true)).rejects.toMatchObject({ code: "ENOTEMPTY" });
    await fs.mkdir("/e", 0o755);
    await fs.rename("/d", "/e");
    expect(fixture.nodes.has("/tenant/work/e/x")).toBe(true);
    await fs.remove("/e/x", false);
    await fs.remove("/e", true);
    expect((await fs.readdir("/")).map((e) => e.name)).toEqual(["seed.txt"]);
  });

  it("refuses changes when read-only", async () => {
    const r = new Drive9UnkernelFs(client, { root: "/tenant/work", readOnly: true });
    await expect(r.create("/x", 0o644)).rejects.toMatchObject({ code: "EROFS" });
    await expect(r.open("/seed.txt", rw)).rejects.toMatchObject({ code: "EROFS" });
    await expect(r.remove("/seed.txt", false)).rejects.toMatchObject({ code: "EROFS" });
    expect(text(await (await r.open("/seed.txt", ro)).read(0, 5))).toBe("hello");
  });

  it("serves getattr from a recent listing", async () => {
    const cached = new Drive9UnkernelFs(client, { root: "/tenant/work" });
    await cached.readdir("/");
    const heads = () => fixture.calls.filter((c) => c.method === "HEAD").length;
    const before = heads();
    expect(await cached.getattr("/seed.txt")).toMatchObject({ type: "file", size: 11 });
    expect(heads()).toBe(before);
  });
});

describe("Client.stat behind a compressing proxy", () => {
  it("takes the size from the JSON stat when HEAD has no Content-Length", async () => {
    const compressed = drive9HTTP({ compressHead: true });
    compressed.put("/big.txt", "x".repeat(70000));
    server.use(...compressed.handlers);
    const c = new Client(compressed.base, "test-key");
    expect((await c.stat("/big.txt")).size).toBe(70000);
  });
});

describe("Drive9UnkernelFs concurrent writes", () => {
  it("downloads once and keeps every write that arrives together", async () => {
    const f = await fs.open("/seed.txt", rw);
    await Promise.all([f.write!(0, bytes("H")), f.write!(6, bytes("W"))]);
    await f.close!();
    expect(text(fixture.nodes.get("/tenant/work/seed.txt")!.data)).toBe("Hello World");
    expect(fixture.calls.filter((c) => c.method === "GET" && c.path === "/tenant/work/seed.txt")).toHaveLength(1);
  });
});
