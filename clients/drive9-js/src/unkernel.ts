import { createHash } from "node:crypto";
import { posix } from "node:path";
import type { Fs, FsAttr, FsDirEntry, FsFile, FsOpenFlags, FsSetAttr, FsStatFs } from "unkernel";

import type { Client } from "./client.js";
import { ConflictError, Drive9Error, StatusError } from "./error.js";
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

/**
 * Drive9 (TiDB Cloud Filesystem) as an unkernel file system, for `createKernel({ mounts })`
 * or `vm.mount(path, fs)`: the guest sees the remote directory over 9p.
 *
 * The guest's kernel resolves paths and symbolic links; this adapter answers for one
 * path at a time. Reads go to the server by range. A file opened for writing is held in
 * memory from its first write and uploaded whole at fsync and close (Drive9 writes whole
 * files), so other clients see a write when the guest's program syncs or closes the file.
 * Timestamps and owners cannot be set and are ignored (so `touch` and `cp -p` work).
 */
export class Drive9UnkernelFs implements Fs {
  private readonly root: string;
  private readonly readOnly: boolean;
  private readonly attrCacheMs: number;
  private readonly maxBuffered: number;
  private readonly attrs = new Map<string, { attr: FsAttr; until: number }>();
  /** Open files by their current path, so a rename or remove reaches them. */
  private readonly open_ = new Map<string, Set<Drive9File>>();

  constructor(private readonly client: Client, options: Drive9UnkernelFsOptions = {}) {
    const root = options.root ?? "/";
    if (!root.startsWith("/")) throw new Drive9UnkernelFsError("EINVAL", "root must be an absolute Drive9 directory");
    this.root = posix.normalize(root).replace(/\/+$/, "") || "/";
    this.readOnly = options.readOnly ?? false;
    this.attrCacheMs = options.attrCacheMs ?? 1000;
    this.maxBuffered = options.maxBufferedBytes ?? 256 << 20;
  }

  async getattr(path: string): Promise<FsAttr> {
    const files = this.open_.get(path);
    if (files) for (const f of files) if (f.dirty) return f.attr();
    const cached = this.attrs.get(path);
    if (cached && cached.until > Date.now()) return cached.attr;
    const attr = toAttr(await this.io(path, () => this.client.stat(this.remote(path))));
    this.remember(path, attr);
    return attr;
  }

  async readdir(path: string): Promise<FsDirEntry[]> {
    const entries = await this.io(path, () => this.client.list(this.remote(path, true)));
    return entries.map((e) => {
      // Never let a malformed listing name a path outside this directory.
      if (!e.name || e.name === "." || e.name === ".." || e.name.includes("/") || e.name.includes("\0")) {
        throw new Drive9UnkernelFsError("EIO", `invalid directory entry in '${path}'`);
      }
      const attr = toAttr({ size: e.size, isDir: e.isDir, revision: 0, mtime: e.mtime, mode: e.mode });
      // A listing has no inode or revision: cache only what it has, and let getattr
      // fill in the rest for files (version would otherwise change with every listing).
      delete attr.version;
      this.remember(posix.join(path, e.name), attr);
      return { name: e.name, type: attr.type };
    });
  }

  async open(path: string, flags: FsOpenFlags): Promise<FsFile> {
    const attr = await this.getattr(path);
    if (attr.type === "dir") throw new Drive9UnkernelFsError("EISDIR", `is a directory '${path}'`);
    if (flags.write || flags.truncate) this.writable(path);
    const file = new Drive9File(this, path, attr, flags.append);
    if (flags.truncate && (attr.size ?? 0) > 0) file.load(new Uint8Array(0));   // uploaded at fsync/close
    this.track(file);
    return file;
  }

  async create(path: string, mode: number): Promise<FsFile> {
    this.writable(path);
    if (await this.exists(path)) throw new Drive9UnkernelFsError("EEXIST", `file exists '${path}'`);
    await this.io(path, () => this.client.createFile(this.remote(path)));
    if ((mode & 0o7777) !== 0o644) await this.io(path, () => this.client.chmod(this.remote(path), mode & 0o7777));
    this.forget(path);
    const file = new Drive9File(this, path, { type: "file", mode: mode & 0o7777, size: 0, mtimeMs: Date.now() }, false);
    file.load(new Uint8Array(0));
    file.dirty = false;   // the server already has the empty file
    this.track(file);
    return file;
  }

  async mkdir(path: string, mode: number): Promise<void> {
    this.writable(path);
    await this.io(path, () => this.client.mkdir(this.remote(path, true), mode & 0o7777));
    this.forget(path);
  }

  async symlink(path: string, target: string): Promise<void> {
    this.writable(path);
    if (!target || target.includes("\0")) throw new Drive9UnkernelFsError("EINVAL", "invalid symbolic link target");
    await this.io(path, () => this.client.symlink(target, this.remote(path)));
    this.forget(path);
  }

  async readlink(path: string): Promise<string> {
    // Drive9 keeps a link's target as its content.
    return new TextDecoder().decode(await this.io(path, () => this.client.read(this.remote(path))));
  }

  async remove(path: string, dir: boolean): Promise<void> {
    this.writable(path);
    if (path === "/") throw new Drive9UnkernelFsError("EBUSY", "cannot remove the mount's root");
    await this.io(path, async () => {
      if (!dir) return this.client.deleteFile(this.remote(path));
      if ((await this.client.list(this.remote(path, true))).length) {
        throw new Drive9UnkernelFsError("ENOTEMPTY", `directory not empty '${path}'`);
      }
      try {
        await this.client.deleteDir(this.remote(path, true));
      } catch (error) {
        if (error instanceof StatusError && error.statusCode === 409) {
          throw new Drive9UnkernelFsError("ENOTEMPTY", `directory not empty '${path}'`, { cause: error });
        }
        throw error;
      }
    });
    this.forget(path, true);
    // Open files keep working from memory, but no longer write back to a path.
    for (const f of this.open_.get(path) ?? []) f.orphan();
    this.open_.delete(path);
  }

  async rename(from: string, to: string): Promise<void> {
    this.writable(from);
    if (from === "/" || to === "/") throw new Drive9UnkernelFsError("EBUSY", "cannot rename the mount's root");
    const source = await this.getattr(from);
    const target = await this.exists(to);
    if (target) {
      const t = await this.getattr(to);
      if (source.type === "dir" && t.type !== "dir") throw new Drive9UnkernelFsError("ENOTDIR", `not a directory '${to}'`);
      if (source.type !== "dir" && t.type === "dir") throw new Drive9UnkernelFsError("EISDIR", `is a directory '${to}'`);
      // POSIX rename replaces an empty directory; Drive9's rename does not replace one.
      if (t.type === "dir") await this.remove(to, true);
    }
    const isDir = source.type === "dir";
    await this.io(to, () => this.client.rename(this.remote(from, isDir), this.remote(to, isDir)));
    this.forget(from, true);
    this.forget(to, true);
    for (const [path, files] of [...this.open_]) {
      if (path !== from && !path.startsWith(from + "/")) continue;
      const moved = to + path.slice(from.length);
      this.open_.delete(path);
      for (const f of files) { f.path = moved; this.track(f); }
    }
  }

  async link(target: string, path: string): Promise<void> {
    this.writable(path);
    const t = await this.getattr(target);
    if (t.type !== "file") throw new Drive9UnkernelFsError("EPERM", `not a regular file '${target}'`);
    await this.io(path, () => this.client.hardlink(this.remote(target), this.remote(path)));
    this.forget(target);
    this.forget(path);
  }

  async setattr(path: string, attr: FsSetAttr): Promise<void> {
    if (attr.mode !== undefined || attr.size !== undefined) this.writable(path);
    if (attr.mode !== undefined) {
      const current = await this.getattr(path);
      await this.io(path, () => this.client.chmod(this.remote(path, current.type === "dir"), attr.mode! & 0o7777));
      this.forget(path);
    }
    if (attr.size !== undefined) {
      // truncate(2) by name: a temporary open file does the resize.
      const file = await this.open(path, { read: true, write: true, truncate: false, append: false });
      try { await file.setattr!({ size: attr.size }); } finally { await file.close!(); }
    }
    // Timestamps and owners: Drive9 has no API to set them; ignored rather than failing.
  }

  statfs(): FsStatFs {
    // Drive9 has no free-space query; report a large, mostly free volume.
    return { bsize: 4096, blocks: 1 << 30, bfree: 1 << 29, files: 1 << 30, ffree: 1 << 29, namelen: 255 };
  }

  // ---- used by Drive9File ----

  /** @internal */ async readRange(path: string, offset: number, length: number): Promise<Uint8Array> {
    return this.io(path, () => this.client.readAt(this.remote(path), offset, length));
  }

  /** @internal */ async readAll(path: string): Promise<Uint8Array> {
    return this.io(path, () => this.client.read(this.remote(path)));
  }

  /** @internal */ async upload(path: string, data: Uint8Array): Promise<void> {
    await this.io(path, () => writeStreamImpl(this.client, this.remote(path), data, data.length));
    this.forget(path);
  }

  /** @internal */ checkSize(path: string, size: number): void {
    if (size > this.maxBuffered) throw new Drive9UnkernelFsError("EFBIG", `file larger than the write buffer '${path}'`);
  }

  /** @internal */ untrack(file: Drive9File): void {
    const files = this.open_.get(file.path);
    if (!files) return;
    files.delete(file);
    if (!files.size) this.open_.delete(file.path);
  }

  // ---- helpers ----

  private track(file: Drive9File): void {
    let files = this.open_.get(file.path);
    if (!files) this.open_.set(file.path, (files = new Set()));
    files.add(file);
  }

  private async exists(path: string): Promise<boolean> {
    try {
      await this.getattr(path);
      return true;
    } catch (error) {
      if (error instanceof Drive9UnkernelFsError && error.code === "ENOENT") return false;
      throw error;
    }
  }

  private remember(path: string, attr: FsAttr): void {
    if (this.attrCacheMs > 0) this.attrs.set(path, { attr, until: Date.now() + this.attrCacheMs });
  }

  /** Drop cached attributes of a changed path (and what is under it) and of its directory. */
  private forget(path: string, tree = false): void {
    this.attrs.delete(path);
    this.attrs.delete(posix.dirname(path));
    if (tree) for (const p of this.attrs.keys()) if (p.startsWith(path + "/")) this.attrs.delete(p);
  }

  private remote(path: string, directory = false): string {
    const remote = this.root === "/" ? path : this.root + (path === "/" ? "" : path);
    return directory && remote !== "/" ? `${remote}/` : remote;
  }

  private writable(path: string): void {
    if (this.readOnly) throw new Drive9UnkernelFsError("EROFS", `read-only file system '${path}'`);
  }

  private async io<T>(path: string, operation: () => Promise<T>): Promise<T> {
    try {
      return await operation();
    } catch (error) {
      if (error instanceof Drive9UnkernelFsError) throw error;
      let code = "EIO";
      if (error instanceof StatusError) {
        code = ({
          400: "EINVAL", 401: "EACCES", 403: "EACCES", 404: "ENOENT",
          409: "EEXIST", 413: "EFBIG", 429: "EAGAIN", 507: "ENOSPC",
        } as Record<number, string>)[error.statusCode] ?? "EIO";
        if (error instanceof ConflictError && error.serverRevision !== undefined) code = "EAGAIN";
      } else if (error instanceof Drive9Error && error.message.startsWith("not found: ")) {
        code = "ENOENT";   // Client.stat's 404 carries no status code
      }
      // Never show the guest host URLs, credentials or server internals.
      throw new Drive9UnkernelFsError(code, `Drive9 operation failed '${path}'`, { cause: error });
    }
  }
}

/** An open regular file. Reads go to the server until the first write; then the file lives in memory until close. */
class Drive9File implements FsFile {
  private data?: Uint8Array;   // the whole file, once written to
  private size: number;
  dirty = false;
  private orphaned = false;
  private loading?: Promise<void>;

  constructor(private readonly fs: Drive9UnkernelFs, public path: string, private base: FsAttr, private readonly append: boolean) {
    this.size = base.size ?? 0;
  }

  load(data: Uint8Array): void {
    this.data = data;
    this.size = data.length;
    this.dirty = true;
  }

  orphan(): void {
    this.orphaned = true;
  }

  attr(): FsAttr {
    // version 0: the guest must not cache data the server has not seen yet.
    return { ...this.base, size: this.size, mtimeMs: this.dirty ? Date.now() : this.base.mtimeMs, version: this.dirty ? 0 : this.base.version };
  }

  async read(offset: number, length: number): Promise<Uint8Array> {
    if (offset >= this.size || length <= 0) return new Uint8Array(0);
    const n = Math.min(length, this.size - offset);
    if (this.data) return this.data.slice(offset, offset + n);
    return this.fs.readRange(this.path, offset, n);
  }

  async write(offset: number, chunk: Uint8Array): Promise<number> {
    await this.ensureLoaded();
    const at = this.append ? this.size : offset;
    const end = at + chunk.length;
    this.fs.checkSize(this.path, end);
    if (end > this.data!.length) this.grow(end);
    this.data!.set(chunk, at);
    this.size = Math.max(this.size, end);
    this.dirty = true;
    return chunk.length;
  }

  getattr(): FsAttr {
    return this.attr();
  }

  async setattr(attr: FsSetAttr): Promise<void> {
    if (attr.size !== undefined && attr.size !== this.size) {
      this.fs.checkSize(this.path, attr.size);
      await this.ensureLoaded();
      if (attr.size > this.data!.length) this.grow(attr.size);
      else this.data = this.data!.slice(0, attr.size);
      if (attr.size > this.size) this.data!.fill(0, this.size, attr.size);
      this.size = attr.size;
      this.dirty = true;
    }
    if (attr.mode !== undefined) await this.fs.setattr(this.path, { mode: attr.mode });
  }

  async fsync(): Promise<void> {
    if (!this.dirty || this.orphaned) return;
    const bytes = this.data!.subarray(0, this.size);
    await this.fs.upload(this.path, bytes);
    this.dirty = false;
    this.base = { ...this.base, size: this.size, mtimeMs: Date.now(), version: versionOf(bytes) };
  }

  async close(): Promise<void> {
    try {
      await this.fsync();
    } finally {
      this.fs.untrack(this);
      this.data = undefined;
    }
  }

  private ensureLoaded(): Promise<void> {
    if (this.data) return Promise.resolve();
    // One download however many writes arrive at once.
    this.loading ??= (async () => {
      this.fs.checkSize(this.path, this.size);
      const data = this.size ? await this.fs.readAll(this.path) : new Uint8Array(0);
      this.data ??= data;
      this.size = this.data.length;
    })().finally(() => { this.loading = undefined; });
    return this.loading;
  }

  private grow(min: number): void {
    const next = new Uint8Array(Math.max(min, Math.min(this.data!.length * 2, min + (64 << 20))));
    next.set(this.data!.subarray(0, this.size));
    this.data = next;
  }
}

function toAttr(info: StatResult): FsAttr {
  const mode = info.mode ?? 0;
  const type = info.isDir ? "dir" : (mode & 0o170000) === 0o120000 ? "symlink" : "file";
  const attr: FsAttr = {
    type,
    mode: info.mode !== undefined ? mode & 0o7777 : type === "dir" ? 0o755 : 0o644,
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

function versionOf(bytes: Uint8Array): number {
  return createHash("sha256").update(bytes).digest().readUInt32BE(0) || 1;
}
