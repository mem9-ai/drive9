import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { http, HttpResponse } from "msw";
import { setupServer } from "msw/node";

import { Client } from "../src/index.js";
import { Drive9UnkernelFs } from "../src/unkernel.js";
import { drive9HTTP, type HeadProxy } from "./helpers/drive9-http.js";

const server = setupServer();
let fixture: ReturnType<typeof drive9HTTP>;
let client: Client;
let fs: Drive9UnkernelFs;

const text = (b: Uint8Array) => new TextDecoder().decode(b);
const bytes = (s: string) => new TextEncoder().encode(s);
const rw = { read: true, write: true, truncate: false, append: false };
const ro = { read: true, write: false, truncate: false, append: false };
const remote = (path: string) => text(fixture.nodes.get("/tenant/work" + path)!.data);
/**
 * Hold the first request `match` picks in flight until `release()`: before it takes effect,
 * or ("after") once it took effect, so its answer arrives late.
 */
function hold(match: (call: { method: string; path: string; query: string; range: string | null }) => boolean, when: "before" | "after" = "before") {
  let reached!: () => void;
  let release!: () => void;
  const arrived = new Promise<void>((r) => { reached = r; });
  const released = new Promise<void>((r) => { release = r; });
  fixture.hooks[when] = async (call) => {
    if (!match(call)) return;
    fixture.hooks[when] = undefined;
    reached();
    await released;
  };
  return { arrived, release };
}
/** Let whatever can run meanwhile run (an operation that should wait does not finish). */
const settle = (p: Promise<unknown>) => Promise.race([p, new Promise((r) => setTimeout(r, 20))]);
const fullGets = (path: string) => fixture.calls.filter((c) => c.method === "GET" && c.path === "/tenant/work" + path && !c.query && !c.range).length;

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
    expect(fixture.nodes.get("/tenant/work/sub")!.mode).toBe(0o750);
    await fs.symlink("/link", "seed.txt");
    expect(await fs.getattr("/seed.txt")).toMatchObject({ type: "file", mode: 0o644, size: 11, mtimeMs: 1700000000000, nlink: 1 });
    expect(await fs.getattr("/")).toMatchObject({ type: "dir" });
    expect(await fs.getattr("/link")).toMatchObject({ type: "symlink", mode: 0o777 });
    expect(await fs.readlink("/link")).toBe("seed.txt");
    await fs.link("/seed.txt", "/hard");
    const entries = (await fs.readdir("/")).sort((a, b) => a.name.localeCompare(b.name));
    expect(entries.map((e) => [e.name, e.type])).toEqual([["hard", "file"], ["link", "symlink"], ["seed.txt", "file"], ["sub", "dir"]]);
    // A listing gives the same inode as getattr, and hard links share it.
    for (const e of entries) expect(e.ino).toBe((await fs.getattr("/" + e.name)).ino);
    expect(entries[0].ino).toBe(entries[2].ino);
    expect(entries[0].ino).not.toBe(entries[1].ino);
    await expect(fs.getattr("/missing")).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("caches a listing's attributes with inode, link count and revision", async () => {
    await fs.link("/seed.txt", "/hard");
    const cached = new Drive9UnkernelFs(client, { root: "/tenant/work" });
    const heads = () => fixture.calls.filter((c) => c.method === "HEAD").length;
    const fresh = await fs.getattr("/seed.txt");
    await cached.readdir("/");
    const before = heads();
    expect(await cached.getattr("/seed.txt")).toEqual(fresh);
    expect(await cached.getattr("/hard")).toMatchObject({ ino: fresh.ino, nlink: 2 });
    expect(heads()).toBe(before);
  });

  it("does not cache listings without identity (older servers)", async () => {
    server.use(http.get(`${fixture.base}/v1/fs/tenant/work/`, () =>
      HttpResponse.json({ entries: [{ name: "seed.txt", isDir: false, size: 11 }] })));
    const cached = new Drive9UnkernelFs(client, { root: "/tenant/work" });
    expect(await cached.readdir("/")).toEqual([{ name: "seed.txt", type: "file" }]);
    server.resetHandlers(...fixture.handlers);
    expect((await cached.getattr("/seed.txt")).ino).toBeDefined();
  });

  it("bounds its attribute cache", async () => {
    for (let i = 0; i < 4200; i++) fixture.put(`/tenant/work/many/f${i}`, "");
    const cached = new Drive9UnkernelFs(client, { root: "/tenant/work" });
    expect(await cached.readdir("/many")).toHaveLength(4200);
    expect((cached as unknown as { attrs: Map<string, unknown> }).attrs.size).toBeLessThanOrEqual(4096);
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
    expect(remote("/new.txt")).toBe("");
    await f.close!();
    expect(fixture.nodes.get("/tenant/work/new.txt")!.data).toEqual(new Uint8Array([97, 98, 99, 0, 0, 120, 121]));
    expect(fixture.nodes.get("/tenant/work/new.txt")!.mode).toBe(0o600);
    await expect(fs.create("/new.txt", 0o644)).rejects.toMatchObject({ code: "EEXIST" });
  });

  it("gives a created file its server identity at once", async () => {
    const f = await fs.create("/new.txt", 0o644);
    const ino = (await f.getattr!()).ino;
    expect(ino).toBeDefined();
    await f.close!();
    expect((await fs.getattr("/new.txt")).ino).toBe(ino);
  });

  it("creates a name a stale cache still lists, and rolls back a create whose chmod fails", async () => {
    fixture.put("/tenant/work/gone.txt", "x");
    const cached = new Drive9UnkernelFs(client, { root: "/tenant/work" });
    await cached.readdir("/");
    fixture.nodes.delete("/tenant/work/gone.txt");   // another client removes it
    await (await cached.create("/gone.txt", 0o644)).close!();
    expect(fixture.nodes.has("/tenant/work/gone.txt")).toBe(true);

    // Scoped tokens cannot chmod.
    server.use(http.post(`${fixture.base}/v1/fs/tenant/work/private.txt`, ({ request }) =>
      new URL(request.url).searchParams.has("chmod") ? HttpResponse.json({ error: "owner only" }, { status: 403 }) : undefined));
    await expect(fs.create("/private.txt", 0o600)).rejects.toMatchObject({ code: "EACCES" });
    expect(fixture.nodes.has("/tenant/work/private.txt")).toBe(false);
  });

  it("appends, truncates on open and resizes", async () => {
    const a = await fs.open("/seed.txt", { ...rw, append: true });
    await a.write!(0, bytes("!"));
    await a.close!();
    expect(remote("/seed.txt")).toBe("hello world!");

    const t = await fs.open("/seed.txt", { ...rw, truncate: true });
    await t.write!(0, bytes("bye"));
    await t.fsync!();
    expect(remote("/seed.txt")).toBe("bye");
    await t.setattr!({ size: 1 });
    await t.close!();
    expect(remote("/seed.txt")).toBe("b");

    await fs.setattr("/seed.txt", { size: 3, mtimeMs: 1, uid: 0 });   // times and owners are ignored
    expect(fixture.nodes.get("/tenant/work/seed.txt")!.data).toEqual(new Uint8Array([98, 0, 0]));
  });

  it("keeps an open file working across a rename and a remove", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.write!(0, bytes("HELLO"));
    await fs.rename("/seed.txt", "/moved.txt");
    await f.close!();
    expect(remote("/moved.txt")).toBe("HELLO world");
    expect(fixture.nodes.has("/tenant/work/seed.txt")).toBe(false);

    const g = await fs.open("/moved.txt", rw);
    await g.write!(0, bytes("X"));
    await fs.remove("/moved.txt", false);
    expect(text(await g.read(0, 3))).toBe("XEL");
    await g.close!();
    expect(fixture.nodes.has("/tenant/work/moved.txt")).toBe(false);
  });

  it("keeps a removed file readable by handles that never loaded it", async () => {
    const r = await fs.open("/seed.txt", ro);
    const w = await fs.open("/seed.txt", rw);
    await fs.remove("/seed.txt", false);
    fixture.put("/tenant/work/seed.txt", "a different file");   // a new file takes the name
    expect(text(await r.read(0, 11))).toBe("hello world");
    await w.write!(0, bytes("J"));   // from memory, not the new file
    expect(text(await r.read(0, 5))).toBe("Jello");
    await w.setattr!({ mode: 0o600 });   // fchmod of the removed file: not the new one
    await w.close!();
    await r.close!();
    expect(remote("/seed.txt")).toBe("a different file");
    expect(fixture.nodes.get("/tenant/work/seed.txt")!.mode).toBe(0o644);
  });

  it("answers ESTALE for a removed file too large to keep", async () => {
    const small = new Drive9UnkernelFs(client, { root: "/tenant/work", attrCacheMs: 0, maxBufferedBytes: 4 });
    const r = await small.open("/seed.txt", ro);
    await small.remove("/seed.txt", false);
    await expect(r.read(0, 5)).rejects.toMatchObject({ code: "ESTALE" });
    await r.close!();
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

  it("refuses changes when read-only, through handles too", async () => {
    const r = new Drive9UnkernelFs(client, { root: "/tenant/work", readOnly: true });
    await expect(r.create("/x", 0o644)).rejects.toMatchObject({ code: "EROFS" });
    await expect(r.open("/seed.txt", rw)).rejects.toMatchObject({ code: "EROFS" });
    await expect(r.open("/seed.txt", { ...ro, truncate: true })).rejects.toMatchObject({ code: "EROFS" });
    await expect(r.remove("/seed.txt", false)).rejects.toMatchObject({ code: "EROFS" });
    await expect(r.setattr("/seed.txt", { mtimeMs: 1 })).rejects.toMatchObject({ code: "EROFS" });
    const f = await r.open("/seed.txt", ro);
    expect(f.write).toBeUndefined();
    await expect(f.setattr!({ size: 1 })).rejects.toMatchObject({ code: "EROFS" });
    expect(text(await f.read(0, 5))).toBe("hello");
    await f.close!();
    expect(remote("/seed.txt")).toBe("hello world");
    expect(fixture.calls.filter((c) => c.method !== "GET" && c.method !== "HEAD")).toEqual([]);
  });

  it("lets a handle not opened for writing neither write nor resize", async () => {
    const f = await fs.open("/seed.txt", ro);
    expect(f.write).toBeUndefined();
    await expect(f.setattr!({ size: 0 })).rejects.toMatchObject({ code: "EBADF" });
    await f.close!();
    expect(remote("/seed.txt")).toBe("hello world");
  });

  it("refuses a closed handle and closes once", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.close!();
    await f.close!();
    await expect(f.read(0, 1)).rejects.toMatchObject({ code: "EBADF" });
    await expect(f.write!(0, bytes("x"))).rejects.toMatchObject({ code: "EBADF" });
    expect(() => f.getattr!()).toThrow(expect.objectContaining({ code: "EBADF" }));
  });

  it("never opens, truncates or reads a symbolic link as a file", async () => {
    await fs.symlink("/link", "seed.txt");
    await expect(fs.open("/link", rw)).rejects.toMatchObject({ code: "ELOOP" });
    await expect(fs.setattr("/link", { size: 0 })).rejects.toMatchObject({ code: "EINVAL" });
    await expect(fs.readlink("/seed.txt")).rejects.toMatchObject({ code: "EINVAL" });
    expect(remote("/link")).toBe("seed.txt");
    expect(fullGets("/seed.txt")).toBe(0);
  });

  it("validates offsets and sizes, and a 0-byte write changes nothing", async () => {
    const f = await fs.open("/seed.txt", rw);
    await expect(f.read(-1, 5)).rejects.toMatchObject({ code: "EINVAL" });
    await expect(f.read(0, Number.NaN)).rejects.toMatchObject({ code: "EINVAL" });
    await expect(f.write!(-1, bytes("x"))).rejects.toMatchObject({ code: "EINVAL" });
    await expect(f.write!(1.5, bytes("x"))).rejects.toMatchObject({ code: "EINVAL" });
    await expect(f.setattr!({ size: -1 })).rejects.toMatchObject({ code: "EINVAL" });
    await expect(f.setattr!({ size: Number.NaN })).rejects.toMatchObject({ code: "EINVAL" });
    await expect(fs.setattr("/seed.txt", { size: -1 })).rejects.toMatchObject({ code: "EINVAL" });
    expect(await f.write!(100, new Uint8Array(0))).toBe(0);
    expect(await f.getattr!()).toMatchObject({ size: 11 });
    await f.close!();
    expect(remote("/seed.txt")).toBe("hello world");
    expect(fullGets("/seed.txt")).toBe(0);
    expect(fixture.calls.filter((c) => c.method === "PUT")).toEqual([]);
  });

  it("truncates a file larger than the write buffer without downloading it", async () => {
    const small = new Drive9UnkernelFs(client, { root: "/tenant/work", attrCacheMs: 0, maxBufferedBytes: 8 });
    await small.setattr("/seed.txt", { size: 5 });   // keeps only the prefix it reads by range
    expect(remote("/seed.txt")).toBe("hello");
    fixture.put("/tenant/work/seed.txt", "hello world");
    await small.setattr("/seed.txt", { size: 0 });
    expect(remote("/seed.txt")).toBe("");
    fixture.put("/tenant/work/seed.txt", "hello world");
    const t = await small.open("/seed.txt", { ...rw, truncate: true });
    await t.write!(0, bytes("short"));
    await t.close!();
    expect(remote("/seed.txt")).toBe("short");
    expect(fullGets("/seed.txt")).toBe(0);
    await expect(small.setattr("/seed.txt", { size: 9 })).rejects.toMatchObject({ code: "EFBIG" });
  });

  it("refuses paths outside the root and canonicalizes the rest", async () => {
    fixture.put("/secret.txt", "secret");
    for (const path of ["/../../secret.txt", "/a/../../../secret.txt", "/./seed.txt", "seed.txt", "", "/bad\0", "/bad\\path"]) {
      await expect(fs.getattr(path)).rejects.toMatchObject({ code: "EINVAL" });
      await expect(fs.open(path, ro)).rejects.toMatchObject({ code: "EINVAL" });
    }
    await expect(fs.rename("/seed.txt", "/../../secret.txt")).rejects.toMatchObject({ code: "EINVAL" });
    await expect(fs.link("/../../secret.txt", "/stolen")).rejects.toMatchObject({ code: "EINVAL" });
    expect(fixture.calls.some((c) => c.path === "/secret.txt")).toBe(false);

    const f = await fs.open("//seed.txt/", rw);
    await f.write!(0, bytes("HELLO, WORLD!"));
    expect(await fs.getattr("/seed.txt")).toMatchObject({ size: 13, version: 0 });
    await f.close!();

    const nfd = "/café.txt";
    await (await fs.create(nfd, 0o644)).close!();
    expect(await fs.getattr("/café.txt")).toMatchObject({ type: "file" });
  });

  it("validates its options", () => {
    expect(() => new Drive9UnkernelFs(client, { root: "tenant" })).toThrow(expect.objectContaining({ code: "EINVAL" }));
    expect(() => new Drive9UnkernelFs(client, { root: "/ten\0ant" })).toThrow(expect.objectContaining({ code: "EINVAL" }));
    expect(() => new Drive9UnkernelFs(client, { attrCacheMs: -1 })).toThrow(expect.objectContaining({ code: "EINVAL" }));
    expect(() => new Drive9UnkernelFs(client, { attrCacheMs: Number.NaN })).toThrow(expect.objectContaining({ code: "EINVAL" }));
    expect(() => new Drive9UnkernelFs(client, { maxBufferedBytes: Number.NaN })).toThrow(expect.objectContaining({ code: "EINVAL" }));
    expect(() => new Drive9UnkernelFs(client, { maxBufferedBytes: -1 })).toThrow(expect.objectContaining({ code: "EINVAL" }));
  });

  it("answers ENOTSUP for what a layer view cannot do", async () => {
    server.use(http.post(`${fixture.base}/v1/fs/tenant/work/link`, () =>
      HttpResponse.json({ error: "operation unsupported in layer view", code: "UNSUPPORTED_IN_LAYER_VIEW" }, { status: 501 })));
    await expect(fs.symlink("/link", "seed.txt")).rejects.toMatchObject({ code: "ENOTSUP" });
  });
});

describe("Drive9UnkernelFs renames", () => {
  it("detaches open handles of a replaced destination", async () => {
    fixture.put("/tenant/work/b.txt", "old b");
    const oldB = await fs.open("/b.txt", rw);
    await oldB.write!(0, bytes("OLD"));
    await fs.rename("/seed.txt", "/b.txt");
    expect(await fs.getattr("/b.txt")).toMatchObject({ size: 11 });
    expect(text(await oldB.read(0, 5))).toBe("OLD b");
    await oldB.close!();
    expect(remote("/b.txt")).toBe("hello world");
  });

  it("keeps an unloaded handle of a replaced destination readable", async () => {
    fixture.put("/tenant/work/b.txt", "old b");
    const oldB = await fs.open("/b.txt", ro);
    await fs.rename("/seed.txt", "/b.txt");
    expect(text(await oldB.read(0, 5))).toBe("old b");
    await oldB.close!();
  });

  it("does nothing when a name is renamed onto itself or onto another link of the same file", async () => {
    await fs.mkdir("/empty", 0o755);
    await fs.rename("/empty", "/empty");
    expect(fixture.nodes.get("/tenant/work/empty")?.directory).toBe(true);
    await fs.mkdir("/full", 0o755);
    await (await fs.create("/full/x", 0o644)).close!();
    await fs.rename("/full", "/full");
    expect(fixture.nodes.has("/tenant/work/full/x")).toBe(true);
    await fs.rename("/seed.txt", "/seed.txt");
    await fs.link("/seed.txt", "/hard");
    await fs.rename("/seed.txt", "/hard");
    expect(fixture.nodes.has("/tenant/work/seed.txt")).toBe(true);
    expect(fixture.nodes.has("/tenant/work/hard")).toBe(true);
    await expect(fs.rename("/missing", "/missing")).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("refuses to move a directory into itself", async () => {
    await fs.mkdir("/d", 0o755);
    await fs.mkdir("/d/sub", 0o755);
    await expect(fs.rename("/d", "/d/sub")).rejects.toMatchObject({ code: "EINVAL" });
    await expect(fs.rename("/d", "/d/new")).rejects.toMatchObject({ code: "EINVAL" });
    expect(fixture.nodes.get("/tenant/work/d/sub")?.directory).toBe(true);
  });

  it("waits for an upload in flight before it renames", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.write!(0, bytes("H"));
    let release!: () => void;
    fixture.hooks.beforeWrite = () => new Promise<void>((r) => { release = r; });
    const sync = f.fsync!();
    await vi.waitFor(() => expect(release).toBeDefined());
    const rename = fs.rename("/seed.txt", "/moved.txt");
    await new Promise((r) => setTimeout(r, 20));
    expect(fixture.nodes.has("/tenant/work/moved.txt")).toBe(false);   // not while the upload runs
    fixture.hooks.beforeWrite = undefined;
    release();
    await Promise.all([sync, rename]);
    expect(remote("/moved.txt")).toBe("Hello world");
    expect(fixture.nodes.has("/tenant/work/seed.txt")).toBe(false);
    await f.close!();
  });
});

describe("Drive9UnkernelFs shared open files", () => {
  it("downloads once and keeps every write that arrives together", async () => {
    const f = await fs.open("/seed.txt", rw);
    await Promise.all([f.write!(0, bytes("H")), f.write!(6, bytes("W"))]);
    await f.close!();
    expect(remote("/seed.txt")).toBe("Hello World");
    expect(fullGets("/seed.txt")).toBe(1);
  });

  it("keeps the writes of every handle open on one file", async () => {
    const a = await fs.open("/seed.txt", rw);
    const b = await fs.open("/seed.txt", rw);
    await a.write!(0, bytes("H"));
    await b.write!(6, bytes("W"));
    const r = await fs.open("/seed.txt", ro);
    expect(text(await r.read(0, 11))).toBe("Hello World");   // a reader sees them too
    await a.close!();
    await b.close!();
    await r.close!();
    expect(remote("/seed.txt")).toBe("Hello World");
  });

  it("truncates by name through the open file, so no handle undoes it", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.write!(0, bytes("HELLO"));
    await fs.setattr("/seed.txt", { size: 5 });
    expect(remote("/seed.txt")).toBe("HELLO");
    expect(await f.getattr!()).toMatchObject({ size: 5 });
    await f.close!();
    expect(remote("/seed.txt")).toBe("HELLO");
  });

  it("shares one file between its hard links", async () => {
    const a = await fs.open("/seed.txt", rw);
    await fs.link("/seed.txt", "/hard");
    const b = await fs.open("/hard", rw);
    await a.write!(0, bytes("H"));
    await b.write!(6, bytes("W"));
    expect(await fs.getattr("/hard")).toMatchObject({ size: 11, version: 0 });
    await a.close!();
    await b.close!();
    expect(remote("/seed.txt")).toBe("Hello World");

    // Opened by both names after the link was made.
    const c = await fs.open("/hard", rw);
    const d = await fs.open("/seed.txt", rw);
    await c.write!(0, bytes("J"));
    await d.write!(1, bytes("E"));
    await c.close!();
    await d.close!();
    expect(remote("/hard")).toBe("JEllo World");
  });

  it("keeps a write made while an upload is in flight", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.write!(0, bytes("v1"));
    let release!: () => void;
    fixture.hooks.beforeWrite = () => new Promise<void>((r) => { release = r; });
    const sync = f.fsync!();
    await vi.waitFor(() => expect(release).toBeDefined());
    await f.write!(0, bytes("V2"));
    fixture.hooks.beforeWrite = undefined;
    release();
    await sync;
    expect(remote("/seed.txt")).toBe("v1llo world");   // the upload sent what fsync saw
    expect(await f.getattr!()).toMatchObject({ version: 0 });   // and the newer write is still pending
    await f.close!();
    expect(remote("/seed.txt")).toBe("V2llo world");
  });

  it("updates the mode an open file reports", async () => {
    const f = await fs.open("/seed.txt", rw);
    await f.setattr!({ mode: 0o600 });
    expect(await f.getattr!()).toMatchObject({ mode: 0o600 });
    await fs.setattr("/seed.txt", { mode: 0o640 });
    expect(await f.getattr!()).toMatchObject({ mode: 0o640 });
    await f.close!();
    expect(fixture.nodes.get("/tenant/work/seed.txt")!.mode).toBe(0o640);
  });
});

describe("Drive9UnkernelFs operations in flight", () => {
  it("uploads a write that close overtakes on the last handle", async () => {
    const f = await fs.open("/seed.txt", rw);
    const download = hold((c) => c.method === "GET" && c.path === "/tenant/work/seed.txt");
    const writing = f.write!(0, bytes("HELLO"));
    await download.arrived;
    const closing = f.close!();
    await expect(f.write!(0, bytes("late"))).rejects.toMatchObject({ code: "EBADF" });
    download.release();
    expect(await writing).toBe(5);
    await closing;
    expect(remote("/seed.txt")).toBe("HELLO world");
  });

  it("uploads a resize that close overtakes on the last handle", async () => {
    const f = await fs.open("/seed.txt", rw);
    const prefix = hold((c) => c.method === "GET" && c.path === "/tenant/work/seed.txt");
    const resizing = f.setattr!({ size: 5 });
    await prefix.arrived;
    const closing = f.close!();
    prefix.release();
    await resizing;
    await closing;
    expect(remote("/seed.txt")).toBe("hello");
  });

  it("chmods an open file by its name after a rename it waited for", async () => {
    const f = await fs.open("/seed.txt", rw);
    const renamed = hold((c) => c.method === "POST" && c.query.includes("rename"));
    const renaming = fs.rename("/seed.txt", "/moved.txt");
    await renamed.arrived;
    const chmod = f.setattr!({ mode: 0o600 });
    renamed.release();
    await renaming;
    await chmod;
    expect(fixture.nodes.get("/tenant/work/moved.txt")!.mode).toBe(0o600);
    await f.close!();
  });

  it("never chmods a file that took the name of a removed open file", async () => {
    const f = await fs.open("/seed.txt", rw);
    let release!: () => void;
    let reached!: () => void;
    const arrived = new Promise<void>((r) => { reached = r; });
    server.use(http.delete(`${fixture.base}/v1/fs/tenant/work/seed.txt`, async () => {
      reached();
      await new Promise<void>((r) => { release = r; });
      fixture.nodes.delete("/tenant/work/seed.txt");
      fixture.put("/tenant/work/seed.txt", "another file");   // another client takes the name at once
      return HttpResponse.json({ status: "ok" });
    }));
    const removing = fs.remove("/seed.txt", false);
    await arrived;
    const chmod = f.setattr!({ mode: 0o600 });
    release();
    await removing;
    await chmod;
    expect(fixture.nodes.get("/tenant/work/seed.txt")!.mode).toBe(0o644);
    expect(await f.getattr!()).toMatchObject({ mode: 0o600 });
    await f.close!();
  });

  it("registers an open before a rename can replace the file", async () => {
    fixture.put("/tenant/work/b.txt", "old b");
    const old = fixture.nodes.get("/tenant/work/b.txt")!;
    let release!: () => void;
    let reached!: () => void;
    const arrived = new Promise<void>((r) => { reached = r; });
    // open's lookup sees the old b.txt, and its answer arrives late.
    server.use(http.head(`${fixture.base}/v1/fs/tenant/work/b.txt`, async () => {
      reached();
      await new Promise<void>((r) => { release = r; });
      return new HttpResponse(null, { headers: { "Content-Length": "5", "X-Dat9-IsDir": "false", "X-Dat9-Mode": "420",
        "X-Dat9-Revision": "1", "X-Dat9-Resource-ID": old.id, "X-Dat9-Nlink": "1" } });
    }, { once: true }));
    const opening = fs.open("/b.txt", rw);
    await arrived;
    const renaming = fs.rename("/seed.txt", "/b.txt");
    await Promise.race([renaming, new Promise((r) => setTimeout(r, 20))]);
    release();
    const f = await opening;
    await renaming;
    expect(text(await f.read(0, 5))).toBe("old b");   // the file it opened, not the replacement
    await f.close!();
    expect(remote("/b.txt")).toBe("hello world");
  });

  it("hands out a created file whose identity lookup fails", async () => {
    server.use(http.head(`${fixture.base}/v1/fs/tenant/work/new.txt`, () => new HttpResponse(null, { status: 500 }), { once: true }));
    const f = await fs.create("/new.txt", 0o644);
    await f.write!(0, bytes("x"));
    await f.close!();
    expect(remote("/new.txt")).toBe("x");
  });

  it("keeps the destination directory when a rename onto it fails", async () => {
    await fs.mkdir("/d", 0o755);
    await fs.mkdir("/e", 0o755);
    server.use(http.post(`${fixture.base}/v1/fs/tenant/work/e/`, () => HttpResponse.json({ error: "boom" }, { status: 500 }), { once: true }));
    await expect(fs.rename("/d", "/e")).rejects.toMatchObject({ code: "EIO" });
    expect(fixture.nodes.get("/tenant/work/e")?.directory).toBe(true);
    expect(fixture.nodes.get("/tenant/work/d")?.directory).toBe(true);
    await (await fs.create("/e/x", 0o644)).close!();
    await expect(fs.rename("/d", "/e")).rejects.toMatchObject({ code: "ENOTEMPTY" });
    expect(fixture.nodes.has("/tenant/work/e/x")).toBe(true);
  });
});

describe("Drive9UnkernelFs namespace ordering", () => {
  it("registers a created file before a rename can move it", async () => {
    const created = hold((c) => c.method === "POST" && c.query.includes("create"), "after");
    const creating = fs.create("/x", 0o644);
    await created.arrived;
    const renaming = fs.rename("/x", "/saved");
    await settle(renaming);
    created.release();
    const f = await creating;
    await renaming;
    await f.write!(0, bytes("mine"));
    await f.close!();
    expect(remote("/saved")).toBe("mine");   // the handle followed its file
    expect(fixture.nodes.has("/tenant/work/x")).toBe(false);
  });

  it("never hands a created file the state of a dirty handle whose file another client removed", async () => {
    fixture.put("/tenant/work/x", "");
    const old = await fs.open("/x", rw);
    await old.write!(0, bytes("old"));
    fixture.nodes.delete("/tenant/work/x");   // another client removes it
    const g = await fs.create("/x", 0o644);
    expect((await g.getattr!()).ino).not.toBe((await old.getattr!()).ino);
    expect(text(await g.read(0, 10))).toBe("");
    await g.write!(0, bytes("new"));
    await g.close!();
    expect(remote("/x")).toBe("new");
    expect(text(await old.read(0, 10))).toBe("old");   // still its own file, from memory
    await old.close!();   // detached: writes nowhere
    expect(remote("/x")).toBe("new");
  });

  it("keeps opens off a created file until its chmod succeeds or is rolled back", async () => {
    let reached!: () => void;
    let release!: () => void;
    const arrived = new Promise<void>((r) => { reached = r; });
    const released = new Promise<void>((r) => { release = r; });
    // Scoped tokens cannot chmod; the refusal arrives late.
    server.use(http.post(`${fixture.base}/v1/fs/tenant/work/x`, async ({ request }) => {
      if (!new URL(request.url).searchParams.has("chmod")) return undefined;
      reached();
      await released;
      return HttpResponse.json({ error: "owner only" }, { status: 403 });
    }));
    const creating = fs.create("/x", 0o600);
    await arrived;
    const opened = fs.open("/x", rw).then(async (f) => {
      await f.write!(0, bytes("old"));
      return f;
    }, () => undefined);
    await settle(opened);
    release();
    await expect(creating).rejects.toMatchObject({ code: "EACCES" });
    expect(fixture.nodes.has("/tenant/work/x")).toBe(false);
    const f = await opened;   // the rollback removed the file it would have opened
    const g = await fs.create("/x", 0o644);
    expect(text(await g.read(0, 10))).toBe("");
    await g.close!();
    await f?.close!();
    expect(remote("/x")).toBe("");
  });

  it("updates the link count open handles report", async () => {
    const f = await fs.open("/seed.txt", rw);
    await fs.link("/seed.txt", "/alias");
    expect(await f.getattr!()).toMatchObject({ nlink: 2 });
    await fs.remove("/alias", false);
    expect(await f.getattr!()).toMatchObject({ nlink: 1 });
    await fs.remove("/seed.txt", false);
    expect(await f.getattr!()).toMatchObject({ nlink: 0 });
    await f.close!();
  });

  it("gives a by-name chmod's mode only to the file it changed", async () => {
    const chmodded = hold((c) => c.method === "POST" && c.query.includes("chmod"), "after");
    const chmod = fs.setattr("/seed.txt", { mode: 0o600 });
    await chmodded.arrived;
    const renaming = fs.rename("/seed.txt", "/moved.txt");
    const creating = fs.create("/seed.txt", 0o644);
    await settle(Promise.all([renaming, creating]));
    chmodded.release();
    await chmod;
    await renaming;
    const g = await creating;
    expect(await g.getattr!()).toMatchObject({ mode: 0o644 });
    expect(fixture.nodes.get("/tenant/work/moved.txt")!.mode).toBe(0o600);
    await g.close!();
  });

  it("applies one file's chmods in order", async () => {
    const a = await fs.open("/seed.txt", rw);
    const b = await fs.open("/seed.txt", rw);
    const first = hold((c) => c.method === "POST" && c.query.includes("chmod"), "after");
    const chmodA = a.setattr!({ mode: 0o600 });
    await first.arrived;
    const chmodB = b.setattr!({ mode: 0o640 });
    await settle(chmodB);
    first.release();
    await Promise.all([chmodA, chmodB]);
    expect(fixture.nodes.get("/tenant/work/seed.txt")!.mode).toBe(0o640);
    expect(await a.getattr!()).toMatchObject({ mode: 0o640 });
    await a.close!();
    await b.close!();
  });
});

describe("Drive9UnkernelFs attribute cache", () => {
  const cachedFs = () => new Drive9UnkernelFs(client, { root: "/tenant/work", attrCacheMs: 60_000 });

  it("drops every hard link's cached attributes when the file changes", async () => {
    const c = cachedFs();
    await c.link("/seed.txt", "/alias.txt");
    expect(await c.getattr("/alias.txt")).toMatchObject({ size: 11, nlink: 2 });
    const f = await c.open("/seed.txt", rw);
    await f.write!(11, bytes("!"));
    await f.fsync!();
    expect(await c.getattr("/alias.txt")).toMatchObject({ size: 12 });
    await f.setattr!({ mode: 0o640 });
    expect(await c.getattr("/alias.txt")).toMatchObject({ mode: 0o640 });
    await f.close!();
    await c.setattr("/seed.txt", { mode: 0o600 });
    expect(await c.getattr("/alias.txt")).toMatchObject({ mode: 0o600 });
    await c.remove("/seed.txt", false);   // only /alias.txt is cached
    expect(await c.getattr("/alias.txt")).toMatchObject({ nlink: 1 });
  });

  it("does not cache a listing that a remove or rename overtook", async () => {
    for (const change of [(c: Drive9UnkernelFs) => c.remove("/seed.txt", false), (c: Drive9UnkernelFs) => c.rename("/seed.txt", "/moved.txt")]) {
      fixture.nodes.delete("/tenant/work/moved.txt");
      fixture.put("/tenant/work/seed.txt", "hello world");
      const node = fixture.nodes.get("/tenant/work/seed.txt")!;
      let release!: () => void;
      let reached!: () => void;
      const arrived = new Promise<void>((r) => { reached = r; });
      // The listing is taken before the change and answered after it.
      server.use(http.get(`${fixture.base}/v1/fs/tenant/work/`, async () => {
        reached();
        await new Promise<void>((r) => { release = r; });
        return HttpResponse.json({ entries: [{ name: "seed.txt", isDir: false, size: 11, mode: 0o644, hasMode: true,
          mtime: 1700000000, resource_id: node.id, revision: 1, nlink: 1 }] });
      }, { once: true }));
      const c = cachedFs();
      const listing = c.readdir("/");
      await arrived;
      await change(c);
      release();
      await listing;
      await expect(c.getattr("/seed.txt")).rejects.toMatchObject({ code: "ENOENT" });
    }
  });

  it("keeps a listed mode of 0 (the listing omits it)", async () => {
    server.use(http.get(`${fixture.base}/v1/fs/tenant/work/`, () => HttpResponse.json({ entries: [
      { name: "locked.txt", isDir: false, size: 1, hasMode: true, mtime: 1700000000, resource_id: "locked", revision: 1, nlink: 1 },
    ] }), { once: true }));
    const c = cachedFs();
    expect(await c.readdir("/")).toHaveLength(1);
    expect(await c.getattr("/locked.txt")).toMatchObject({ type: "file", mode: 0 });
  });
});

describe("Client.stat behind a compressing proxy", () => {
  const big = "x".repeat(70000);
  const statOf = async (headProxy: HeadProxy) => {
    const proxied = drive9HTTP({ headProxy });
    proxied.put("/big.txt", big);
    server.use(...proxied.handlers);
    const result = await new Client(proxied.base, "test-key").stat("/big.txt");
    return { result, proxied };
  };

  it.each<HeadProxy>(["br-no-length", "br-compressed-length", "no-length"])(
    "takes the size from the JSON stat (%s)", async (proxy) => {
      const { result, proxied } = await statOf(proxy);
      expect(result).toMatchObject({ size: 70000, isDir: false, revision: 1, resource_id: "2", mode: 0o644 });
      expect(proxied.calls.filter((c) => c.query === "?stat=1")).toHaveLength(1);
    });

  it("asks for identity encoding, so a proxy that honors it needs no second request", async () => {
    const { result, proxied } = await statOf("br-unless-identity");
    expect(result.size).toBe(70000);
    expect(proxied.calls.find((c) => c.method === "HEAD")!.acceptEncoding).toBe("identity");
    expect(proxied.calls.filter((c) => c.query === "?stat=1")).toHaveLength(0);
  });

  it("takes size and identity from the same answer", async () => {
    const proxied = drive9HTTP({ headProxy: "br-no-length" });
    proxied.put("/f.txt", "old");
    const id = proxied.nodes.get("/f.txt")!.id;
    // The file is rewritten between HEAD and the JSON stat.
    server.use(http.get(`${proxied.base}/v1/fs/f.txt`, ({ request }) =>
      new URL(request.url).searchParams.has("stat")
        ? HttpResponse.json({ size: 20, isdir: false, revision: 7, resource_id: id, nlink: 3, mtime: 1800000000, content_type: "", semantic_text: "", tags: {} })
        : undefined), ...proxied.handlers);
    expect(await new Client(proxied.base, "test-key").stat("/f.txt")).toMatchObject({
      size: 20, revision: 7, resource_id: id, nlink: 3, mtime: new Date(1800000000 * 1000), mode: 0o644,
    });
  });

  it("never pairs one object's mode with another's metadata", async () => {
    const proxied = drive9HTTP({ headProxy: "br-no-length" });
    proxied.put("/f", "target", 0o120777);
    let replaced = false;
    server.use(http.get(`${proxied.base}/v1/fs/f`, ({ request }) => {
      if (new URL(request.url).searchParams.has("stat") && !replaced) {
        replaced = true;
        proxied.put("/f", "a regular file");   // a link replaced by a file between HEAD and the JSON stat
      }
      return undefined;
    }), ...proxied.handlers);
    expect(await new Client(proxied.base, "test-key").stat("/f")).toMatchObject({
      size: 14, mode: 0o644, resource_id: proxied.nodes.get("/f")!.id,
    });

    // Still changing after three tries: an error, not a mix.
    server.use(http.get(`${proxied.base}/v1/fs/f`, ({ request }) => {
      if (new URL(request.url).searchParams.has("stat")) proxied.put("/f", "again");
      return undefined;
    }), ...proxied.handlers);
    await expect(new Client(proxied.base, "test-key").stat("/f")).rejects.toThrow(/kept changing/);
  });

  it("keeps HEAD's content layout when the JSON stat omits it", async () => {
    const proxied = drive9HTTP();
    proxied.put("/x.bin", "extent data");
    const id = proxied.nodes.get("/x.bin")!.id;
    server.use(http.head(`${proxied.base}/v1/fs/x.bin`, () => new HttpResponse(null, { headers: {
      "Content-Encoding": "br", "X-Dat9-IsDir": "false", "X-Dat9-Mode": "420", "X-Dat9-Revision": "1",
      "X-Dat9-Resource-ID": id, "X-Dat9-Content-Layout": "extent", "X-Dat9-Storage-Type": "s3",
    } })), ...proxied.handlers);
    expect(await new Client(proxied.base, "test-key").stat("/x.bin")).toMatchObject({
      size: 11, content_layout: "extent", storage_type: "s3", mode: 0o644,
    });
  });

  it("answers stat from HEAD, its size marked unreliable, when the JSON stat is unsupported", async () => {
    const proxied = drive9HTTP({ headProxy: "no-length" });
    proxied.put("/legacy.txt", "legacy");
    server.use(http.get(`${proxied.base}/v1/fs/legacy.txt`, ({ request }) =>
      new URL(request.url).searchParams.has("stat") ? HttpResponse.json({ error: "unsupported" }, { status: 501 }) : undefined),
    ...proxied.handlers);
    const legacy = new Client(proxied.base, "test-key");
    expect(await legacy.stat("/legacy.txt")).toMatchObject({
      isDir: false, mode: 0o644, resource_id: proxied.nodes.get("/legacy.txt")!.id, degraded: true,
    });
    // The unkernel adapter takes the size from the listing instead.
    const ufs = new Drive9UnkernelFs(legacy, { attrCacheMs: 0 });
    expect(await ufs.getattr("/legacy.txt")).toMatchObject({ type: "file", size: 6 });
    const f = await ufs.open("/legacy.txt", ro);
    expect(text(await f.read(0, 100))).toBe("legacy");
    await f.close!();
  });

  it("answers statMetadataCompat from HEAD alone when the JSON stat is unsupported", async () => {
    const proxied = drive9HTTP({ headProxy: "no-length" });
    proxied.put("/legacy.txt", "legacy");
    server.use(http.get(`${proxied.base}/v1/fs/legacy.txt`, ({ request }) =>
      new URL(request.url).searchParams.has("stat") ? HttpResponse.json({ error: "unsupported" }, { status: 501 }) : undefined),
    ...proxied.handlers);
    expect(await new Client(proxied.base, "test-key").statMetadataCompat("/legacy.txt")).toMatchObject({
      isdir: false, degraded: true, resource_id: proxied.nodes.get("/legacy.txt")!.id,
    });
  });

  it("does not ask for a directory's size", async () => {
    const proxied = drive9HTTP({ headProxy: "no-length" });
    proxied.put("/d/f.txt", "x");
    server.use(...proxied.handlers);
    expect(await new Client(proxied.base, "test-key").stat("/d")).toMatchObject({ isDir: true, size: 0 });
    expect(proxied.calls.filter((c) => c.query === "?stat=1")).toHaveLength(0);
  });
});
