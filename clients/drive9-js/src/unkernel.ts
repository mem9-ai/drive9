import { createHash } from "node:crypto";
import { posix } from "node:path";
import type { Fs, FsAttr, FsDirEntry, FsFile, FsOpenFlags, FsSetAttr, FsStatFs } from "unkernel";

import type { Client } from "./client.js";
import { errnoOf, hasInvalidPathChars, isEntryName, remotePath, removeEmptyDir, within } from "./fs-common.js";
import type { StatResult } from "./models.js";
import { writeStreamImpl } from "./transfer.js";

export interface Drive9UnkernelFsOptions {
  /** Existing remote directory the guest sees as the mount's root. Defaults to the tenant root. */
  root?: string;
  /** Answer every change with EROFS. Server-side scoped tokens are still recommended. */
  readOnly?: boolean;
  /**
   * How long (ms) attributes from a directory listing or a stat answer the guest's
   * getattr calls before the server is asked again. The guest itself caches for 1 s.
   * Default 1000; 0 disables.
   */
  attrCacheMs?: number;
  /** Largest file (bytes) an open file may hold in memory while it is written. Default 256 MiB. */
  maxBufferedBytes?: number;
}

/** Errors carry the errno name in `code`, which unkernel answers the guest with. */
export class Drive9UnkernelFsError extends Error {
  constructor(public readonly code: string, message: string, options?: ErrorOptions) {
    super(`${code}: ${message}`, options);
    this.name = "Drive9UnkernelFsError";
  }
}

/** Attribute cache entries kept at most; expired ones go first. */
const MAX_CACHED_ATTRS = 4096;

/**
 * Drive9 (TiDB Cloud Filesystem) as an unkernel file system, for `createKernel({ mounts })`
 * or `vm.mount(path, fs)`: the guest sees the remote directory over 9p.
 *
 * The guest's kernel resolves paths and symbolic links; this adapter answers for one
 * path at a time. Reads go to the server by range. All handles open on one file share
 * its state: from the first change the file is held in memory and uploaded whole at
 * fsync and close (Drive9 writes whole files), so other clients see a write when the
 * guest's program syncs or closes the file. An open file keeps working after its name
 * is removed or replaced (from memory; its changes are then no longer uploaded, even when
 * another hard link the guest never used still names it: Drive9 writes only by name). So
 * does one that a create on this mount finds another client removed: closing it succeeds
 * and writes nowhere, never into the file that took its name.
 * Timestamps and owners cannot be set and are ignored (so `touch` and `cp -p` work).
 */
export class Drive9UnkernelFs implements Fs {
  private readonly root: string;
  private readonly readOnly: boolean;
  private readonly attrCacheMs: number;
  private readonly maxBuffered: number;
  private readonly attrs = new Map<string, { attr: FsAttr; until: number }>();
  /** Counts changes; a lookup that overlapped one does not fill the cache (it may predate it). */
  private generation = 0;
  /** Open files by every name they are open by, so a rename or remove reaches them. */
  private readonly files = new Map<string, OpenFile>();
  /** Shared: I/O by an open file's name. Exclusive: changing names (remove, rename, link). */
  private readonly gate = new Gate();
  private readonly host: FileHost;

  constructor(private readonly client: Client, options: Drive9UnkernelFsOptions = {}) {
    const root = options.root ?? "/";
    if (!root.startsWith("/") || hasInvalidPathChars(root)) {
      throw new Drive9UnkernelFsError("EINVAL", "root must be an absolute Drive9 directory");
    }
    this.root = posix.normalize(root).replace(/\/+$/, "").normalize("NFC") || "/";
    this.readOnly = options.readOnly ?? false;
    this.attrCacheMs = options.attrCacheMs ?? 1000;
    if (!Number.isFinite(this.attrCacheMs) || this.attrCacheMs < 0) {
      throw new Drive9UnkernelFsError("EINVAL", "attrCacheMs must be a finite number >= 0");
    }
    this.maxBuffered = options.maxBufferedBytes ?? 256 << 20;
    if (!Number.isSafeInteger(this.maxBuffered) || this.maxBuffered < 0) {
      throw new Drive9UnkernelFsError("EINVAL", "maxBufferedBytes must be an integer >= 0");
    }
    this.host = {
      client,
      maxBuffered: this.maxBuffered,
      remote: (path) => this.remote(path),
      io: (path, operation) => this.io(path, operation),
      shared: (operation) => this.gate.run(false, operation),
      writable: (path) => this.writable(path),
      changed: (file) => { for (const name of file.names) this.forget(name, false, file.base); },
      release: (file) => this.release(file),
    };
  }

  async getattr(path: string): Promise<FsAttr> {
    path = canonical(path);
    const file = this.files.get(path);
    if (file?.dirty) return file.attr();
    const cached = this.attrs.get(path);
    if (cached && cached.until > Date.now()) return cached.attr;
    return this.fetchAttr(path);
  }

  async readdir(path: string): Promise<FsDirEntry[]> {
    path = canonical(path);
    const since = this.generation;
    const entries = await this.io(path, () => this.client.list(this.remote(path, true)));
    return entries.map((e) => {
      // Never let a malformed listing name a path outside this directory.
      if (!isEntryName(e.name)) throw new Drive9UnkernelFsError("EIO", `invalid directory entry in '${path}'`);
      const attr = toAttr({ ...e, revision: e.revision ?? 0 });
      // A listing that carries the identity answers getattr like a stat would. Without it
      // (old servers) the inode would differ from getattr's, so it is not cached.
      if (e.resource_id) this.remember(posix.join(path, e.name), attr, since);
      return attr.ino === undefined ? { name: e.name, type: attr.type } : { name: e.name, type: attr.type, ino: attr.ino };
    });
  }

  async open(path: string, flags: FsOpenFlags): Promise<FsFile> {
    path = canonical(path);
    const file = await this.lookup(path, async () => {
      const attr = await this.getattr(path);
      if (attr.type === "dir") throw new Drive9UnkernelFsError("EISDIR", `is a directory '${path}'`);
      // The guest's kernel follows links before it opens; never write a link's payload.
      if (attr.type !== "file") throw new Drive9UnkernelFsError("ELOOP", `a symbolic link '${path}'`);
      if (flags.write || flags.truncate) this.writable(path);
      return attr;
    });
    try {
      if (flags.truncate) await file.resize(0);   // uploaded at fsync/close
    } catch (error) {
      this.release(file);
      throw error;
    }
    return new Drive9File(this.host, file, flags.write, flags.append);
  }

  async create(path: string, mode: number): Promise<FsFile> {
    path = canonical(path);
    this.writable(path);
    const perm = mode & 0o7777;
    const chmod = perm !== 0o644;
    // From the create to the registered handle no rename or remove on this mount runs. A create
    // that may have to undo itself (its chmod can fail) holds the gate exclusively, so no open,
    // read or upload on this mount reaches the file before it is the guest's or removed again.
    const file = await this.gate.run(chmod, async () => {
      // The server answers an existing name with 409 (EEXIST).
      await this.io(path, () => this.client.createFile(this.remote(path)));
      this.forget(path);
      if (chmod) {
        try {
          await this.io(path, () => this.client.chmod(this.remote(path), perm));
        } catch (error) {
          // Scoped tokens cannot chmod: do not leave a file the guest was told was not created.
          await this.client.deleteFile(this.remote(path)).catch(() => {});
          this.forget(path);
          // The name was free on the server, so an open file still known by it is a removed one.
          this.detach(path);
          throw error;
        }
      }
      // Its identity from the server, not from an open file's state under this name (that may
      // be a removed predecessor), so the inode does not change once the attributes expire.
      let attr: FsAttr;
      try {
        attr = await this.fetchAttr(path);
      } catch (error) {
        if (error instanceof Drive9UnkernelFsError && error.code === "ENOENT") throw error;   // already gone
        // The file is created: still the guest's, though its inode may change once known.
        attr = { type: "file", mode: perm, size: 0, mtimeMs: Date.now(), nlink: 1 };
      }
      // An open file still known by this name, but not provably this new file, was removed by
      // another client: it keeps its handles (from memory) and no longer writes by this name.
      // One opened meanwhile on the new file (same inode) is kept.
      const stale = this.files.get(path);
      if (stale && (attr.ino === undefined || stale.base.ino !== attr.ino)) this.detach(path);
      return this.acquire(path, attr);
    });
    return new Drive9File(this.host, file, true, false);
  }

  async mkdir(path: string, mode: number): Promise<void> {
    path = canonical(path);
    this.writable(path);
    await this.io(path, () => this.client.mkdir(this.remote(path, true), mode & 0o7777));
    this.forget(path);
  }

  async symlink(path: string, target: string): Promise<void> {
    path = canonical(path);
    this.writable(path);
    if (!target || target.includes("\0")) throw new Drive9UnkernelFsError("EINVAL", "invalid symbolic link target");
    await this.io(path, () => this.client.symlink(target, this.remote(path)));
    this.forget(path);
  }

  async readlink(path: string): Promise<string> {
    path = canonical(path);
    if ((await this.getattr(path)).type !== "symlink") throw new Drive9UnkernelFsError("EINVAL", `not a symbolic link '${path}'`);
    // Drive9 keeps a link's target as its content.
    return new TextDecoder().decode(await this.io(path, () => this.client.read(this.remote(path))));
  }

  async remove(path: string, dir: boolean): Promise<void> {
    path = canonical(path);
    this.writable(path);
    if (path === "/") throw new Drive9UnkernelFsError("EBUSY", "cannot remove the mount's root");
    await this.gate.run(true, () => this.unlink(path, dir));
  }

  async rename(from: string, to: string): Promise<void> {
    from = canonical(from);
    to = canonical(to);
    this.writable(from);
    if (from === "/" || to === "/") throw new Drive9UnkernelFsError("EBUSY", "cannot rename the mount's root");
    await this.gate.run(true, async () => {
      const source = await this.getattr(from);
      if (from === to) return;
      if (source.type === "dir" && within(from, to)) {
        throw new Drive9UnkernelFsError("EINVAL", `cannot move '${from}' into itself '${to}'`);
      }
      const target = await this.statOrNull(to);
      if (target) {
        // Two names of one file: POSIX rename does nothing.
        if (source.ino !== undefined && source.ino === target.ino) return;
        if (source.type === "dir" && target.type !== "dir") throw new Drive9UnkernelFsError("ENOTDIR", `not a directory '${to}'`);
        if (source.type !== "dir" && target.type === "dir") throw new Drive9UnkernelFsError("EISDIR", `is a directory '${to}'`);
        if (target.type !== "dir") await this.files.get(to)?.keep(to);   // the replaced file stays readable by its open handles
      }
      const replaced = target?.type === "file" ? this.find(to, target.ino) : undefined;
      const isDir = source.type === "dir";
      try {
        await this.io(to, () => this.client.rename(this.remote(from, isDir), this.remote(to, isDir)));
      } catch (error) {
        // Drive9 replaces an empty directory in the rename itself and refuses one with entries.
        if (target?.type === "dir" && error instanceof Drive9UnkernelFsError && error.code === "EEXIST") {
          throw new Drive9UnkernelFsError("ENOTEMPTY", `directory not empty '${to}'`, { cause: error });
        }
        throw error;
      }
      this.forget(from, true);
      this.forget(to, true, target);
      this.detach(to);
      replaced?.relink(-1);
      for (const [path, file] of [...this.files]) {
        if (path !== from && !within(from, path)) continue;
        this.detach(path);
        this.attach(to + path.slice(from.length), file);
      }
    });
  }

  async link(target: string, path: string): Promise<void> {
    target = canonical(target);
    path = canonical(path);
    this.writable(path);
    await this.gate.run(true, async () => {
      const t = await this.getattr(target);
      if (t.type !== "file") throw new Drive9UnkernelFsError("EPERM", `not a regular file '${target}'`);
      await this.io(path, () => this.client.hardlink(this.remote(target), this.remote(path)));
      this.forget(target, false, t);   // every name of it: the link count changed
      this.forget(path);
      const file = this.find(target, t.ino);
      if (file) {
        this.attach(path, file);
        file.relink(1);
      }
    });
  }

  async setattr(path: string, attr: FsSetAttr): Promise<void> {
    path = canonical(path);
    this.writable(path);
    if (attr.size !== undefined) {
      const size = checkCount(attr.size);
      // truncate(2) by name: through the open file if there is one, so no handle undoes it.
      const file = await this.lookup(path, async () => {
        const current = await this.getattr(path);
        if (current.type === "dir") throw new Drive9UnkernelFsError("EISDIR", `is a directory '${path}'`);
        if (current.type !== "file") throw new Drive9UnkernelFsError("EINVAL", `not a regular file '${path}'`);
        return current;
      });
      try {
        await file.resize(size);
        await file.sync();
      } finally {
        this.release(file);
      }
    }
    if (attr.mode !== undefined) {
      const mode = attr.mode & 0o7777;
      // From the lookup to the open file's mode no name changes; in order with its handles' chmods.
      await this.gate.run(false, async () => {
        const current = await this.getattr(path);
        const chmod = async () => {
          await this.io(path, () => this.client.chmod(this.remote(path, current.type === "dir"), mode));
          this.forget(path, false, current);
        };
        const file = this.find(path, current.ino);
        if (file && (current.ino === undefined || file.base.ino === current.ino)) await file.changeMode(mode, chmod);
        else await chmod();
      });
    }
    // Timestamps and owners: Drive9 has no API to set them; ignored rather than failing.
  }

  statfs(): FsStatFs {
    // Drive9 has no free-space query; report a large, mostly free volume.
    return { bsize: 4096, blocks: 1 << 30, bfree: 1 << 29, files: 1 << 30, ffree: 1 << 29, namelen: 255 };
  }

  // ---- open files ----

  /**
   * The open file at `path` as `stat` finds it, with one more reference. No rename runs
   * in between: it would not see the file before it is registered under that name.
   */
  private lookup(path: string, stat: () => Promise<FsAttr>): Promise<OpenFile> {
    return this.gate.run(false, async () => this.acquire(path, await stat()));
  }

  /** The open file at `path` (one per file, shared by every handle), with one more reference. */
  private acquire(path: string, attr: FsAttr): OpenFile {
    const file = this.find(path, attr.ino) ?? new OpenFile(this.host, attr, this.maxBuffered);
    this.attach(path, file);
    file.refs++;
    return file;
  }

  /** The open file by this name, or by another name of the same file (a hard link). */
  private find(path: string, ino: FsAttr["ino"]): OpenFile | undefined {
    const file = this.files.get(path);
    if (file || ino === undefined) return file;
    for (const f of this.files.values()) if (f.base.ino === ino) return f;
    return undefined;
  }

  private release(file: OpenFile): void {
    if (--file.refs > 0) return;
    for (const name of [...file.names]) this.detach(name);
    file.drop();
  }

  private attach(path: string, file: OpenFile): void {
    this.detach(path);
    this.files.set(path, file);
    file.names.add(path);
  }

  private detach(path: string): void {
    const file = this.files.get(path);
    if (!file) return;
    this.files.delete(path);
    file.names.delete(path);
  }

  /** Remove a name; the caller holds the gate exclusively. */
  private async unlink(path: string, dir: boolean): Promise<void> {
    if (dir) {
      const empty = await this.io(path, () => removeEmptyDir(this.client, this.remote(path, true)));
      if (!empty) throw new Drive9UnkernelFsError("ENOTEMPTY", `directory not empty '${path}'`);
      this.forget(path, true);
    } else {
      // Its identity, for its other names; unknown: every file may be one.
      const attr = await this.getattr(path).catch((): FsAttr => ({ type: "file" }));
      const file = this.find(path, attr.ino);
      await this.files.get(path)?.keep(path);   // open handles keep reading it from memory
      await this.io(path, () => this.client.deleteFile(this.remote(path)));
      this.forget(path, false, attr);
      file?.relink(-1);
    }
    this.detach(path);
  }

  // ---- helpers ----

  /** Attributes from the server: neither an open file's state nor the cache. */
  private async fetchAttr(path: string): Promise<FsAttr> {
    const since = this.generation;
    const info = await this.io(path, () => this.client.stat(this.remote(path)));
    // HEAD's size is unreliable (an old server behind a compressing proxy): never let it
    // end the file early; the directory listing has the size.
    if (info.degraded && !info.isDir) info.size = await this.listedSize(path);
    const attr = toAttr(info);
    this.remember(path, attr, since);
    return attr;
  }

  private async listedSize(path: string): Promise<number> {
    const name = posix.basename(path);
    const entries = await this.io(path, () => this.client.list(this.remote(posix.dirname(path), true)));
    const entry = entries.find((e) => e.name === name);
    if (!entry) throw new Drive9UnkernelFsError("ENOENT", `no such file '${path}'`);
    return entry.size;
  }

  private async statOrNull(path: string): Promise<FsAttr | undefined> {
    try {
      return await this.getattr(path);
    } catch (error) {
      if (error instanceof Drive9UnkernelFsError && error.code === "ENOENT") return undefined;
      throw error;
    }
  }

  /** Cache what a lookup begun at generation `since` found, unless something changed meanwhile. */
  private remember(path: string, attr: FsAttr, since: number): void {
    if (this.attrCacheMs <= 0 || since !== this.generation) return;
    const now = Date.now();
    if (this.attrs.size >= MAX_CACHED_ATTRS) {
      for (const [p, e] of this.attrs) if (e.until <= now) this.attrs.delete(p);
      // Still full: the oldest go (a Map iterates in insertion order).
      for (const p of this.attrs.keys()) {
        if (this.attrs.size < MAX_CACHED_ATTRS) break;
        this.attrs.delete(p);
      }
    }
    this.attrs.delete(path);
    this.attrs.set(path, { attr, until: now + this.attrCacheMs });
  }

  /**
   * Drop cached attributes of a changed path (and what is under it) and of its directory,
   * and fence off lookups in flight. When the change shows through every name of a file
   * (`of`: data, mode, link count), its other names (hard links) go too: those with its
   * inode, or every file when the server gives no inode.
   */
  private forget(path: string, tree = false, of?: FsAttr): void {
    this.generation++;
    this.attrs.delete(path);
    this.attrs.delete(posix.dirname(path));
    const links = of?.type === "file";
    for (const [p, e] of this.attrs) {
      const alias = links && e.attr.type === "file" && (of.ino === undefined || e.attr.ino === of.ino);
      if (alias || (tree && within(path, p))) this.attrs.delete(p);
    }
  }

  private remote(path: string, directory = false): string {
    return remotePath(this.root, path, directory);
  }

  private writable(path: string): void {
    if (this.readOnly) throw new Drive9UnkernelFsError("EROFS", `read-only file system '${path}'`);
  }

  private async io<T>(path: string, operation: () => Promise<T>): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      if (error instanceof Drive9UnkernelFsError) throw error;
      // Never show the guest host URLs, credentials or server internals.
      throw new Drive9UnkernelFsError(errnoOf(error), `Drive9 operation failed '${path}'`, { cause: error });
    }
  }
}

/** What an open file needs from its file system. */
interface FileHost {
  readonly client: Client;
  readonly maxBuffered: number;
  remote(path: string): string;
  io<T>(path: string, operation: () => Promise<T>): Promise<T>;
  /** Run while no name changes (the gate's shared side). */
  shared<T>(operation: () => Promise<T>): Promise<T>;
  writable(path: string): void;
  /** Its data or mode changed on the server: drop what is cached for any of its names. */
  changed(file: OpenFile): void;
  release(file: OpenFile): void;
}

/**
 * One open file, shared by every handle open on it. Reads go to the server by range
 * until the file is loaded (at its first change); then it lives in memory until the
 * last handle closes. Changes count up `written`; an upload sends a snapshot and marks
 * what it sent as `synced`, so a change made during an upload is sent by the next one.
 */
class OpenFile {
  /** The names it is open by. Empty once all were removed or replaced: then nothing is uploaded. */
  readonly names = new Set<string>();
  refs = 0;
  base: FsAttr;
  private size: number;
  private data?: Uint8Array;   // the whole file once loaded; bytes past `size` are zero
  private written = 0;
  private synced = 0;
  private loading?: Promise<void>;
  private syncing: Promise<unknown> = Promise.resolve();
  private modes: Promise<unknown> = Promise.resolve();

  constructor(private readonly host: FileHost, base: FsAttr, private readonly maxBuffered: number) {
    this.base = base;
    this.size = base.size ?? 0;
  }

  get dirty(): boolean {
    return this.synced < this.written;
  }

  attr(): FsAttr {
    if (!this.dirty) return { ...this.base, size: this.size };
    // version 0: the guest must not cache data the server has not seen yet.
    return { ...this.base, size: this.size, mtimeMs: Date.now(), version: 0 };
  }

  async read(offset: number, length: number): Promise<Uint8Array> {
    if (!this.data && offset < this.size && length > 0) {
      const n = Math.min(length, this.size - offset);
      const bytes = await this.byName((remote) => this.host.client.readAt(remote, offset, n));
      if (bytes) return bytes;
      // Loaded meanwhile: memory has the latest bytes.
    }
    const n = Math.min(length, this.size - offset);
    return n > 0 ? this.data!.slice(offset, offset + n) : new Uint8Array(0);
  }

  async write(offset: number, chunk: Uint8Array, append: boolean): Promise<number> {
    if (!chunk.length) return 0;
    await this.load();
    const at = append ? this.size : offset;
    this.reserve(at + chunk.length);
    this.data!.set(chunk, at);
    this.size = Math.max(this.size, at + chunk.length);
    this.written++;
    return chunk.length;
  }

  async resize(size: number): Promise<void> {
    if (size === this.size) return;
    this.checkSize(size);
    // Shrinking needs only what stays: nothing for 0, else the prefix.
    while (!this.data) {
      if (size === 0) this.data = new Uint8Array(0);
      else if (size < this.size) {
        const prefix = await this.byName((remote) => this.host.client.readAt(remote, 0, size));
        if (prefix && !this.data) {
          this.data = new Uint8Array(size);
          this.data.set(prefix.subarray(0, size));
        }
      } else await this.load();
    }
    if (size > this.size) this.reserve(size);   // a new buffer, or zeros past `size` already
    else this.data = this.data.slice(0, size);
    this.size = size;
    this.written++;
  }

  /** EROFS on a read-only mount (handles check before they change anything). */
  checkWritable(): void {
    this.host.writable(this.name ?? "(removed file)");
  }

  /** A link to it was made (+1) or removed (-1) on this mount. */
  relink(delta: number): void {
    this.base = { ...this.base, nlink: Math.max(0, (this.base.nlink ?? 1) + delta) };
  }

  /**
   * Set the mode by `chmod`, one change at a time, so the mode it reports is the one the
   * server applied last. The caller holds the gate shared.
   */
  changeMode(mode: number, chmod: () => Promise<void>): Promise<void> {
    const run = this.modes.then(async () => {
      await chmod();
      this.base = { ...this.base, mode: mode & 0o7777 };
    });
    this.modes = run.catch(() => {});
    return run;
  }

  /** fchmod: by its name now (not the one before a rename or remove); only here once it has none. */
  chmod(mode: number): Promise<void> {
    return this.host.shared(() => this.changeMode(mode, async () => {
      const name = this.name;
      if (name === undefined) return;
      this.host.writable(name);
      await this.host.io(name, () => this.host.client.chmod(this.host.remote(name), mode & 0o7777));
      this.host.changed(this);
    }));
  }

  /** Upload what changed (one upload at a time, in order). */
  sync(): Promise<void> {
    const run = this.syncing.then(() => this.upload());
    this.syncing = run.catch(() => {});
    return run;
  }

  /** Before its last name goes (the caller holds the gate exclusively): load it so open handles keep it. */
  async keep(name: string): Promise<void> {
    if (this.names.size > 1 || this.data || this.size > this.maxBuffered) return;   // too large: reads get ESTALE
    const data = this.size ? await this.host.io(name, () => this.host.client.read(this.host.remote(name))) : new Uint8Array(0);
    if (!this.data) this.loaded(data);
  }

  /** After the last handle closed (each waits for its operations first). */
  drop(): void {
    this.data = undefined;
  }

  private get name(): string | undefined {
    for (const name of this.names) return name;
    return undefined;
  }

  private async upload(): Promise<void> {
    if (!this.dirty) return;
    await this.host.shared(async () => {
      const name = this.name;
      if (name === undefined || !this.dirty) return;   // unlinked: nowhere to write back
      this.host.writable(name);
      const written = this.written;
      const snapshot = this.data!.slice(0, this.size);   // later changes must not reach this upload
      await this.host.io(name, () => writeStreamImpl(this.host.client, this.host.remote(name), snapshot, snapshot.length));
      this.synced = Math.max(this.synced, written);
      // The server's revision is not known here; the guest derives a version from mtime and size.
      this.base = { ...this.base, size: snapshot.length, mtimeMs: Date.now() };
      delete this.base.version;
      this.host.changed(this);
    });
  }

  /** Server I/O by the current name, never while a name changes; undefined if loaded meanwhile. */
  private byName<T>(operation: (remote: string) => Promise<T>): Promise<T | undefined> {
    return this.host.shared(async () => {
      if (this.data) return undefined;
      const name = this.name;
      if (name === undefined) throw new Drive9UnkernelFsError("ESTALE", "the file was removed while open, and was too large to keep");
      return this.host.io(name, () => operation(this.host.remote(name)));
    });
  }

  private load(): Promise<void> {
    if (this.data) return Promise.resolve();
    // One download however many changes arrive at once.
    this.loading ??= (async () => {
      this.checkSize(this.size);
      const data = this.size ? await this.byName((remote) => this.host.client.read(remote)) : new Uint8Array(0);
      if (data && !this.data) this.loaded(data);
    })().finally(() => { this.loading = undefined; });
    return this.loading;
  }

  private loaded(data: Uint8Array): void {
    this.checkSize(data.length);
    this.data = data;
    this.size = data.length;
  }

  /** Room for `size` bytes (new bytes are zero). */
  private reserve(size: number): void {
    this.checkSize(size);
    if (size <= this.data!.length) return;
    const capacity = Math.min(this.maxBuffered, Math.max(size, Math.min(this.data!.length * 2, size + (64 << 20))));
    const next = new Uint8Array(capacity);
    next.set(this.data!.subarray(0, this.size));
    this.data = next;
  }

  private checkSize(size: number): void {
    if (size > this.maxBuffered) throw new Drive9UnkernelFsError("EFBIG", `file larger than the write buffer (${this.maxBuffered} bytes)`);
  }
}

/** One open of a file (a guest file descriptor's fid): what it may do, over the shared state. */
class Drive9File implements FsFile {
  /** Present only when opened for writing: unkernel answers a write through any other fid EBADF. */
  readonly write?: (offset: number, data: Uint8Array) => Promise<number>;
  private closed = false;
  private closing?: Promise<void>;
  /** Operations in flight: close waits for them, so none outlives its file. */
  private busy = 0;
  private idle?: () => void;

  constructor(private readonly host: FileHost, private readonly file: OpenFile, private readonly canWrite: boolean, append: boolean) {
    if (canWrite) {
      this.write = (offset, data) => this.run(() => {
        this.file.checkWritable();
        return this.file.write(checkCount(offset), data, append);
      });
    }
  }

  read(offset: number, length: number): Promise<Uint8Array> {
    return this.run(() => this.file.read(checkCount(offset), checkCount(length)));
  }

  getattr(): FsAttr {
    this.check();
    return this.file.attr();
  }

  setattr(attr: FsSetAttr): Promise<void> {
    return this.run(async () => {
      this.file.checkWritable();
      if (attr.size !== undefined) {
        if (!this.canWrite) throw new Drive9UnkernelFsError("EBADF", "file not open for writing");
        await this.file.resize(checkCount(attr.size));
      }
      if (attr.mode !== undefined) await this.file.chmod(attr.mode);
      // Timestamps and owners: ignored, as for Drive9UnkernelFs.setattr.
    });
  }

  fsync(): Promise<void> {
    return this.run(() => this.file.sync());
  }

  close(): Promise<void> {
    this.closed = true;   // from now on EBADF
    this.closing ??= (async () => {
      // A change still in flight is uploaded below, never dropped after it was acknowledged.
      if (this.busy) await new Promise<void>((resolve) => { this.idle = resolve; });
      try {
        await this.file.sync();
      } finally {
        this.host.release(this.file);
      }
    })();
    return this.closing;
  }

  private async run<T>(operation: () => Promise<T>): Promise<T> {
    this.check();
    this.busy++;
    try {
      return await operation();
    } finally {
      if (--this.busy === 0) this.idle?.();
    }
  }

  private check(): void {
    if (this.closed) throw new Drive9UnkernelFsError("EBADF", "file is closed");
  }
}

/** Many shared holders or one exclusive holder, first come first served. */
class Gate {
  private shared = 0;
  private exclusive = false;
  private readonly waiting: Array<{ exclusive: boolean; enter: () => void }> = [];

  async run<T>(exclusive: boolean, operation: () => Promise<T>): Promise<T> {
    if (this.waiting.length || !this.admits(exclusive)) {
      await new Promise<void>((enter) => this.waiting.push({ exclusive, enter }));
    } else this.take(exclusive);
    try {
      return await operation();
    } finally {
      if (exclusive) this.exclusive = false;
      else this.shared--;
      while (this.waiting.length && this.admits(this.waiting[0].exclusive)) {
        const next = this.waiting.shift()!;
        this.take(next.exclusive);
        next.enter();
      }
    }
  }

  private admits(exclusive: boolean): boolean {
    return !this.exclusive && !(exclusive && this.shared);
  }

  private take(exclusive: boolean): void {
    if (exclusive) this.exclusive = true;
    else this.shared++;
  }
}

/** A path as unkernel gives it ("/" or "/a/b"); anything else is refused, so nothing escapes the root. */
function canonical(path: string): string {
  if (typeof path !== "string" || !path.startsWith("/") || hasInvalidPathChars(path)) {
    throw new Drive9UnkernelFsError("EINVAL", "invalid path");
  }
  const parts = path.split("/").filter(Boolean);
  if (parts.some((p) => p === "." || p === "..")) throw new Drive9UnkernelFsError("EINVAL", "invalid path");
  return ("/" + parts.join("/")).normalize("NFC");
}

/** An offset, length or size: a non-negative integer. */
function checkCount(n: number): number {
  if (!Number.isInteger(n) || n < 0) throw new Drive9UnkernelFsError("EINVAL", `invalid offset or size ${n}`);
  return n;
}

function toAttr(info: StatResult): FsAttr {
  const mode = info.mode ?? 0;
  const type = info.isDir ? "dir" : (mode & 0o170000) === 0o120000 ? "symlink" : "file";
  const attr: FsAttr = {
    type,
    // A listing omits a mode of 0 but still says it has one.
    mode: info.mode !== undefined || info.hasMode ? mode & 0o7777 : type === "dir" ? 0o755 : 0o644,
    size: info.size,
    mtimeMs: info.mtime ? info.mtime.getTime() : 0,
    nlink: info.nlink || (type === "dir" ? 2 : 1),
  };
  // Hard links share a resource id: the same inode for every name.
  if (info.resource_id) attr.ino = inodeOf(info.resource_id);
  if (info.revision) attr.version = info.revision;
  return attr;
}

function inodeOf(resourceId: string): bigint {
  const h = createHash("sha256").update(resourceId).digest();
  return h.readBigUInt64BE(0) & 0x7fffffffffffffffn;
}
