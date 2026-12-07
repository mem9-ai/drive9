// Plumbing shared by the POSIX-style adapters (drive9/just-bash, drive9/unkernel):
// how a Drive9 failure becomes an errno, which paths and names are acceptable, and how
// an adapter path maps onto the remote tree. Internal: not exported from the package.

import type { Client } from "./client.js";
import { ConflictError, Drive9Error, StatusError } from "./error.js";

const STATUS_ERRNO: Record<number, string> = {
  400: "EINVAL", 401: "EACCES", 403: "EACCES", 404: "ENOENT", 409: "EEXIST",
  413: "EFBIG", 429: "EAGAIN", 501: "ENOTSUP", 507: "ENOSPC",
};

/** The errno name for an SDK failure (EIO when nothing more specific applies). */
export function errnoOf(error: unknown): string {
  if (error instanceof ConflictError && error.serverRevision !== undefined) return "EAGAIN";
  // 501 includes UnsupportedInLayerViewError: an operation a layer view cannot do.
  if (error instanceof StatusError) return STATUS_ERRNO[error.statusCode] ?? "EIO";
  // Client.stat's 404 carries no status code.
  if (error instanceof Drive9Error && error.message.startsWith("not found: ")) return "ENOENT";
  return "EIO";
}

/** NUL, backslash (the server rejects it) or a lone UTF-16 surrogate (not encodable as UTF-8). */
export function hasInvalidPathChars(path: string): boolean {
  return path.includes("\0") || path.includes("\\")
    || /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/u.test(path);
}

/** A directory listing's name that names exactly one entry inside that directory. */
export function isEntryName(name: string): boolean {
  return !!name && name !== "." && name !== ".." && !name.includes("/") && !hasInvalidPathChars(name);
}

export function isSymlink(info: { mode?: number }): boolean {
  return ((info.mode ?? 0) & 0o170000) === 0o120000;
}

/** `path` is strictly below `parent` (both normalized and absolute). */
export function within(parent: string, path: string): boolean {
  return parent === "/" ? path !== "/" : path.startsWith(parent + "/");
}

/** The remote path of an adapter path under `root`; directories get Drive9's trailing slash. */
export function remotePath(root: string, path: string, directory = false): string {
  const remote = root === "/" ? path : root + (path === "/" ? "" : path);
  return directory && remote !== "/" ? `${remote}/` : remote;
}

/** rmdir: false when the directory is not empty. `remote` ends in "/". */
export async function removeEmptyDir(client: Client, remote: string): Promise<boolean> {
  // The server refuses a non-empty directory too (409); the listing keeps that true
  // for layer views, whose gateway this package cannot vouch for.
  if ((await client.list(remote)).length) return false;
  try {
    await client.deleteDir(remote);
    return true;
  } catch (error) {
    if (error instanceof StatusError && error.statusCode === 409) return false;
    throw error;
  }
}
