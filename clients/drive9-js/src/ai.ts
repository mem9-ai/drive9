import { posix } from "node:path";
import { jsonSchema, tool, type ToolSet } from "ai";

import type { Client } from "./client.js";
import type { FileInfo, SearchResult } from "./models.js";

export const DEFAULT_MAX_READ_BYTES = 256 * 1024;
export const HARD_MAX_READ_BYTES = 4 * 1024 * 1024;
export const HARD_MAX_WRITE_BYTES = 4 * 1024 * 1024;

const DEFAULT_GREP_LIMIT = 20;
const MAX_GREP_LIMIT = 100;
const MAX_DESCRIPTION_RUNES = 200;

const utf8Encoder = new TextEncoder();
const utf8StrictDecoder = new TextDecoder("utf-8", { fatal: true });

export interface Drive9ToolsOptions {
  /**
   * Optional client-side root directory prefix exposed to the agent as "/".
   * Server-side symlinks are still resolved by the server; issue an fs_scoped
   * token for server-enforced workspace isolation.
   */
  root?: string;
  /** Omit mutating tools (write, append, mkdir, mv, rm) when true. */
  readOnly?: boolean;
  /** Default and hard maximum byte cap per drive9_read call (1..4194304). */
  maxReadBytes?: number;
  /** Hard maximum UTF-8 byte cap per drive9_write/drive9_append call (1..4194304). */
  maxWriteBytes?: number;
}

export interface Drive9ReadResult {
  path: string;
  content: string;
  bytes_read: number;
  truncated: boolean;
}

export interface Drive9ListResult {
  path: string;
  entries: FileInfo[];
}

export interface Drive9StatToolResult {
  path: string;
  is_dir: boolean;
  size: number;
  revision?: number;
  mtime?: number;
  content_type?: string;
  storage_type?: string;
  content_layout?: string;
  tags: Record<string, string>;
}

export interface Drive9SearchToolResult {
  path: string;
  query?: string;
  results: SearchResult[];
}

type Validator<T> = (value: unknown) => T;

function validatedSchema<T>(schema: Record<string, unknown>, parse: Validator<T>) {
  return jsonSchema<T>(schema, {
    validate: (value) => {
      try {
        return { success: true as const, value: parse(value) };
      } catch (err) {
        return {
          success: false as const,
          error: err instanceof Error ? err : new Error(String(err)),
        };
      }
    },
  });
}

function asPlainObject(value: unknown, allowedKeys: readonly string[]): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("arguments must be a JSON object");
  }
  const obj = value as Record<string, unknown>;
  const allowed = new Set(allowedKeys);
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      throw new Error(`unknown argument "${key}"`);
    }
  }
  return obj;
}

function requireString(obj: Record<string, unknown>, key: string): string {
  const val = obj[key];
  if (typeof val !== "string") {
    throw new Error(`${key} must be a string`);
  }
  return val;
}

function optionalString(obj: Record<string, unknown>, key: string): string | undefined {
  const val = obj[key];
  if (val === undefined) return undefined;
  if (typeof val !== "string") {
    throw new Error(`${key} must be a string`);
  }
  return val;
}

function optionalInt(obj: Record<string, unknown>, key: string): number | undefined {
  const val = obj[key];
  if (val === undefined) return undefined;
  if (typeof val !== "number" || !Number.isInteger(val)) {
    throw new Error(`${key} must be an integer`);
  }
  return val;
}

function optionalBool(obj: Record<string, unknown>, key: string): boolean | undefined {
  const val = obj[key];
  if (val === undefined) return undefined;
  if (typeof val !== "boolean") {
    throw new Error(`${key} must be a boolean`);
  }
  return val;
}

function optionalStringRecord(obj: Record<string, unknown>, key: string): Record<string, string> | undefined {
  const val = obj[key];
  if (val === undefined) return undefined;
  if (typeof val !== "object" || val === null || Array.isArray(val)) {
    throw new Error(`${key} must be an object mapping strings to strings`);
  }
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
    if (typeof v !== "string") {
      throw new Error(`${key}.${k} must be a string`);
    }
    out[k] = v;
  }
  return out;
}

/**
 * Create a Vercel AI SDK (v5+) compatible ToolSet backed by a Drive9 Client.
 *
 * Exposes filesystem and hybrid semantic search tools only — vault secrets,
 * admin endpoints, and raw SQL are never exposed.
 */
export function createDrive9Tools(client: Client, options: Drive9ToolsOptions = {}): ToolSet {
  if (!client) {
    throw new Error("drive9 client is required");
  }

  const rootPrefix = options.root === undefined || options.root === ""
    ? "/"
    : normalizeDrive9Path(options.root, true);
  const readOnly = options.readOnly ?? false;
  const maxReadBytes = options.maxReadBytes ?? DEFAULT_MAX_READ_BYTES;
  const maxWriteBytes = options.maxWriteBytes ?? HARD_MAX_WRITE_BYTES;

  if (!Number.isInteger(maxReadBytes) || maxReadBytes < 1 || maxReadBytes > HARD_MAX_READ_BYTES) {
    throw new Error(`maxReadBytes must be an integer between 1 and ${HARD_MAX_READ_BYTES}`);
  }
  if (!Number.isInteger(maxWriteBytes) || maxWriteBytes < 1 || maxWriteBytes > HARD_MAX_WRITE_BYTES) {
    throw new Error(`maxWriteBytes must be an integer between 1 and ${HARD_MAX_WRITE_BYTES}`);
  }

  const scopePath = (raw: string | undefined, isDir: boolean, allowEmpty: boolean): string => {
    if (raw === undefined || raw === "") {
      if (!allowEmpty) {
        throw new Error("path is required");
      }
      return rootPrefix;
    }
    const cleaned = normalizeDrive9Path(raw, isDir);
    if (rootPrefix === "/") {
      return cleaned;
    }
    if (cleaned === "/") {
      return isDir ? rootPrefix : rootPrefix.slice(0, -1);
    }
    const combined = `${rootPrefix.slice(0, -1)}${cleaned}`;
    return normalizeDrive9Path(combined, isDir);
  };

  const scopeFilePath = (raw: string): string => {
    const resolved = scopePath(raw, false, false);
    if (resolved === "/" || (rootPrefix !== "/" && resolved === rootPrefix.slice(0, -1))) {
      throw new Error("path cannot target the root directory");
    }
    return resolved;
  };

  const isWithinRoot = (fullPath: string): boolean => {
    if (rootPrefix === "/") return true;
    const noSlash = rootPrefix.slice(0, -1);
    return fullPath === noSlash || fullPath === rootPrefix || fullPath.startsWith(rootPrefix);
  };

  const stripRoot = (fullPath: string): string => {
    if (rootPrefix === "/") return fullPath;
    const noSlash = rootPrefix.slice(0, -1);
    if (fullPath === noSlash || fullPath === rootPrefix) return "/";
    if (fullPath.startsWith(rootPrefix)) return fullPath.slice(noSlash.length);
    return fullPath;
  };

  const redactError = (op: string, displayPath: string, err: unknown): Error => {
    const rawMsg = err instanceof Error ? err.message : String(err);
    const msg = redactRootFromMessage(rawMsg, rootPrefix);
    return new Error(`${op} ${displayPath}: ${msg}`);
  };

  const filterSearchResults = (results: SearchResult[]): SearchResult[] => {
    if (!Array.isArray(results) || results.length === 0) return [];
    if (rootPrefix === "/") return results;
    const out: SearchResult[] = [];
    for (const r of results) {
      if (!isWithinRoot(r.path)) continue;
      out.push({ ...r, path: stripRoot(r.path) });
    }
    return out;
  };

  const parseLs: Validator<{ path?: string }> = (raw) => {
    const obj = asPlainObject(raw, ["path"]);
    return { path: optionalString(obj, "path") };
  };

  const parseStat: Validator<{ path: string }> = (raw) => {
    const obj = asPlainObject(raw, ["path"]);
    const path = requireString(obj, "path");
    if (path === "") throw new Error("path is required");
    return { path };
  };

  const parseRead: Validator<{ path: string; max_bytes?: number }> = (raw) => {
    const obj = asPlainObject(raw, ["path", "max_bytes"]);
    const path = requireString(obj, "path");
    if (path === "") throw new Error("path is required");
    const max_bytes = optionalInt(obj, "max_bytes");
    if (max_bytes !== undefined && (max_bytes < 1 || max_bytes > maxReadBytes)) {
      throw new Error(`max_bytes must be an integer between 1 and ${maxReadBytes}`);
    }
    return { path, max_bytes };
  };

  const parseGrep: Validator<{ query: string; path?: string; limit?: number }> = (raw) => {
    const obj = asPlainObject(raw, ["query", "path", "limit"]);
    const query = requireString(obj, "query");
    if (query.trim() === "") throw new Error("query is required");
    const path = optionalString(obj, "path");
    const limit = optionalInt(obj, "limit");
    if (limit !== undefined && (limit < 1 || limit > MAX_GREP_LIMIT)) {
      throw new Error(`limit must be an integer between 1 and ${MAX_GREP_LIMIT}`);
    }
    return { query, path, limit };
  };

  const parseFind: Validator<{
    path?: string;
    name?: string;
    tag?: string;
    newer?: string;
    older?: string;
    min_size?: number;
    max_size?: number;
  }> = (raw) => {
    const obj = asPlainObject(raw, ["path", "name", "tag", "newer", "older", "min_size", "max_size"]);
    const min_size = optionalInt(obj, "min_size");
    if (min_size !== undefined && min_size < 0) {
      throw new Error("min_size must be a non-negative integer");
    }
    const max_size = optionalInt(obj, "max_size");
    if (max_size !== undefined && max_size < 0) {
      throw new Error("max_size must be a non-negative integer");
    }
    if (min_size !== undefined && max_size !== undefined && min_size > max_size) {
      throw new Error("min_size cannot exceed max_size");
    }
    return {
      path: optionalString(obj, "path"),
      name: optionalString(obj, "name"),
      tag: optionalString(obj, "tag"),
      newer: optionalString(obj, "newer"),
      older: optionalString(obj, "older"),
      min_size,
      max_size,
    };
  };

  const parseWrite: Validator<{
    path: string;
    content: string;
    tags?: Record<string, string>;
    description?: string;
  }> = (raw) => {
    const obj = asPlainObject(raw, ["path", "content", "tags", "description"]);
    const path = requireString(obj, "path");
    if (path === "") throw new Error("path is required");
    const content = requireString(obj, "content");
    const tags = optionalStringRecord(obj, "tags");
    const description = optionalString(obj, "description");
    if (description !== undefined) {
      if (description === "") {
        throw new Error("description must be non-empty when provided");
      }
      if (Array.from(description).length > MAX_DESCRIPTION_RUNES) {
        throw new Error(`description exceeds ${MAX_DESCRIPTION_RUNES} characters`);
      }
    }
    return { path, content, tags, description };
  };

  const parseAppend: Validator<{ path: string; content: string }> = (raw) => {
    const obj = asPlainObject(raw, ["path", "content"]);
    const path = requireString(obj, "path");
    if (path === "") throw new Error("path is required");
    const content = requireString(obj, "content");
    return { path, content };
  };

  const parseMkdir: Validator<{ path: string }> = (raw) => {
    const obj = asPlainObject(raw, ["path"]);
    const path = requireString(obj, "path");
    if (path === "") throw new Error("path is required");
    return { path };
  };

  const parseMv: Validator<{ src: string; dst: string }> = (raw) => {
    const obj = asPlainObject(raw, ["src", "dst"]);
    const src = requireString(obj, "src");
    const dst = requireString(obj, "dst");
    if (src === "" || dst === "") throw new Error("src and dst are required");
    return { src, dst };
  };

  const parseRm: Validator<{ path: string; recursive?: boolean }> = (raw) => {
    const obj = asPlainObject(raw, ["path", "recursive"]);
    const path = requireString(obj, "path");
    if (path === "") throw new Error("path is required");
    const recursive = optionalBool(obj, "recursive");
    return { path, recursive };
  };

  const tools: ToolSet = {
    drive9_ls: tool({
      description: "List files and subdirectories in a drive9 directory.",
      inputSchema: validatedSchema(
        {
          type: "object",
          properties: {
            path: { type: "string", description: "Directory path to list (default '/')." },
          },
          additionalProperties: false,
        },
        parseLs
      ),
      execute: async (rawArgs): Promise<Drive9ListResult> => {
        const { path } = parseLs(rawArgs);
        const target = scopePath(path, true, true);
        const displayPath = stripRoot(target);
        try {
          const entries = await client.list(target);
          return { path: displayPath, entries: entries ?? [] };
        } catch (err) {
          throw redactError("ls", displayPath, err);
        }
      },
    }),

    drive9_stat: tool({
      description: "Inspect metadata for a file or directory (size, revision, mtime, tags, storage layout).",
      inputSchema: validatedSchema(
        {
          type: "object",
          properties: {
            path: { type: "string", description: "Remote file or directory path." },
          },
          required: ["path"],
          additionalProperties: false,
        },
        parseStat
      ),
      execute: async (rawArgs): Promise<Drive9StatToolResult> => {
        const { path } = parseStat(rawArgs);
        const target = scopePath(path, false, false);
        const displayPath = stripRoot(target);
        try {
          const st = await client.statMetadataCompat(target);
          return {
            path: displayPath,
            is_dir: st.isdir,
            size: st.size,
            revision: st.revision,
            mtime: st.mtime,
            content_type: st.content_type,
            storage_type: st.storage_type,
            content_layout: st.content_layout,
            tags: st.tags ?? {},
          };
        } catch (err) {
          throw redactError("stat", displayPath, err);
        }
      },
    }),

    drive9_read: tool({
      description: `Read a UTF-8 text file from drive9 with a bounded byte limit (default and maximum ${maxReadBytes} bytes).`,
      inputSchema: validatedSchema(
        {
          type: "object",
          properties: {
            path: { type: "string", description: "Remote file path to read." },
            max_bytes: {
              type: "integer",
              description: `Optional byte cap (integer between 1 and ${maxReadBytes}).`,
            },
          },
          required: ["path"],
          additionalProperties: false,
        },
        parseRead
      ),
      execute: async (rawArgs): Promise<Drive9ReadResult> => {
        const { path, max_bytes } = parseRead(rawArgs);
        const cap = max_bytes ?? maxReadBytes;
        const target = scopeFilePath(path);
        const displayPath = stripRoot(target);
        let rawBytes: Uint8Array;
        let truncated = false;
        try {
          const stream = await client.readStream(target);
          const bounded = await readStreamBounded(stream, cap);
          rawBytes = bounded.bytes;
          truncated = bounded.truncated;
        } catch (err) {
          throw redactError("read", displayPath, err);
        }

        let finalBytes = rawBytes;
        if (truncated && !isValidUTF8(finalBytes)) {
          const trimmed = trimIncompleteUTF8Tail(finalBytes);
          if (trimmed !== null) {
            finalBytes = trimmed;
          }
          if (finalBytes.byteLength === 0) {
            throw new Error(`read ${displayPath}: max_bytes (${cap}) is smaller than the first UTF-8 character`);
          }
        }
        if (!isValidUTF8(finalBytes)) {
          throw new Error(`read ${displayPath}: file is not valid UTF-8 text; use drive9_stat or the drive9 CLI for binary files`);
        }
        return {
          path: displayPath,
          content: utf8StrictDecoder.decode(finalBytes),
          bytes_read: finalBytes.byteLength,
          truncated,
        };
      },
    }),

    drive9_grep: tool({
      description: "Search file contents in drive9 using hybrid semantic, BM25, and keyword matching.",
      inputSchema: validatedSchema(
        {
          type: "object",
          properties: {
            query: { type: "string", description: "Natural-language or keyword search query." },
            path: { type: "string", description: "Optional directory prefix to scope search (default '/')." },
            limit: {
              type: "integer",
              description: `Maximum number of matches (default ${DEFAULT_GREP_LIMIT}, max ${MAX_GREP_LIMIT}).`,
            },
          },
          required: ["query"],
          additionalProperties: false,
        },
        parseGrep
      ),
      execute: async (rawArgs): Promise<Drive9SearchToolResult> => {
        const { query, path, limit } = parseGrep(rawArgs);
        const maxResults = limit ?? DEFAULT_GREP_LIMIT;
        const prefix = scopePath(path, true, true);
        const displayPrefix = stripRoot(prefix);
        try {
          const results = await client.grep(query, prefix, maxResults);
          return {
            query,
            path: displayPrefix,
            results: filterSearchResults(results),
          };
        } catch (err) {
          throw redactError("grep", displayPrefix, err);
        }
      },
    }),

    drive9_find: tool({
      description: "Find files in drive9 by filename glob, tag, modification date, or byte size.",
      inputSchema: validatedSchema(
        {
          type: "object",
          properties: {
            path: { type: "string", description: "Optional directory prefix (default '/')." },
            name: { type: "string", description: "Optional filename glob pattern (for example '*.md')." },
            tag: { type: "string", description: "Optional tag filter ('key=value' or 'key')." },
            newer: { type: "string", description: "Optional lower bound date (YYYY-MM-DD)." },
            older: { type: "string", description: "Optional upper bound date (YYYY-MM-DD)." },
            min_size: { type: "integer", description: "Optional minimum file size in bytes." },
            max_size: { type: "integer", description: "Optional maximum file size in bytes." },
          },
          additionalProperties: false,
        },
        parseFind
      ),
      execute: async (rawArgs): Promise<Drive9SearchToolResult> => {
        const { path, name, tag, newer, older, min_size, max_size } = parseFind(rawArgs);
        const prefix = scopePath(path, true, true);
        const displayPrefix = stripRoot(prefix);
        const params: Record<string, string> = {};
        if (name) params.name = name;
        if (tag) params.tag = tag;
        if (newer) params.newer = newer;
        if (older) params.older = older;
        if (min_size !== undefined) params.minsize = String(min_size);
        if (max_size !== undefined) params.maxsize = String(max_size);
        try {
          const results = await client.find(prefix, params);
          return {
            path: displayPrefix,
            results: filterSearchResults(results),
          };
        } catch (err) {
          throw redactError("find", displayPrefix, err);
        }
      },
    }),
  };

  if (readOnly) {
    return tools;
  }

  tools.drive9_write = tool({
    description: "Create or overwrite a UTF-8 text file in drive9 (parent directories are created automatically).",
    inputSchema: validatedSchema(
      {
        type: "object",
        properties: {
          path: { type: "string", description: "Remote file path (must not be '/')." },
          content: { type: "string", description: "UTF-8 text content to write." },
          tags: {
            type: "object",
            description: "Optional key/value string tags.",
            additionalProperties: { type: "string" },
          },
          description: { type: "string", description: "Optional short non-empty file description." },
        },
        required: ["path", "content"],
        additionalProperties: false,
      },
      parseWrite
    ),
    execute: async (rawArgs) => {
      const { path, content, tags, description } = parseWrite(rawArgs);
      const data = utf8Encoder.encode(content);
      if (data.byteLength > maxWriteBytes) {
        throw new Error(`content exceeds maximum size of ${maxWriteBytes} bytes`);
      }
      const target = scopeFilePath(path);
      const displayPath = stripRoot(target);
      try {
        const writeOpts: { tags?: Record<string, string>; description?: string } = {};
        if (tags !== undefined) writeOpts.tags = tags;
        if (description !== undefined) writeOpts.description = description;
        await client.writeStream(target, data, data.byteLength, writeOpts);
        return { path: displayPath, bytes_written: data.byteLength };
      } catch (err) {
        throw redactError("write", displayPath, err);
      }
    },
  });

  tools.drive9_append = tool({
    description: "Append UTF-8 text to an existing drive9 file (creates the file if missing).",
    inputSchema: validatedSchema(
      {
        type: "object",
        properties: {
          path: { type: "string", description: "Remote file path to append to." },
          content: { type: "string", description: "UTF-8 text content to append." },
        },
        required: ["path", "content"],
        additionalProperties: false,
      },
      parseAppend
    ),
    execute: async (rawArgs) => {
      const { path, content } = parseAppend(rawArgs);
      const data = utf8Encoder.encode(content);
      if (data.byteLength > maxWriteBytes) {
        throw new Error(`content exceeds maximum size of ${maxWriteBytes} bytes`);
      }
      const target = scopeFilePath(path);
      const displayPath = stripRoot(target);
      try {
        await client.append(target, data);
        return { path: displayPath, bytes_appended: data.byteLength };
      } catch (err) {
        throw redactError("append", displayPath, err);
      }
    },
  });

  tools.drive9_mkdir = tool({
    description: "Create a directory in drive9 (parent directories are created automatically).",
    inputSchema: validatedSchema(
      {
        type: "object",
        properties: {
          path: { type: "string", description: "Directory path to create." },
        },
        required: ["path"],
        additionalProperties: false,
      },
      parseMkdir
    ),
    execute: async (rawArgs) => {
      const { path } = parseMkdir(rawArgs);
      const target = scopePath(path, true, false);
      const displayPath = stripRoot(target);
      try {
        await client.mkdir(target);
        return { path: displayPath };
      } catch (err) {
        throw redactError("mkdir", displayPath, err);
      }
    },
  });

  tools.drive9_mv = tool({
    description: "Move or rename a file or directory within drive9.",
    inputSchema: validatedSchema(
      {
        type: "object",
        properties: {
          src: { type: "string", description: "Existing source path." },
          dst: { type: "string", description: "Destination path." },
        },
        required: ["src", "dst"],
        additionalProperties: false,
      },
      parseMv
    ),
    execute: async (rawArgs) => {
      const { src, dst } = parseMv(rawArgs);
      const resolvedSrc = scopeFilePath(src);
      const resolvedDst = scopeFilePath(dst);
      const displaySrc = stripRoot(resolvedSrc);
      const displayDst = stripRoot(resolvedDst);
      try {
        await client.rename(resolvedSrc, resolvedDst);
        return { src: displaySrc, dst: displayDst };
      } catch (err) {
        throw redactError("mv", `${displaySrc} -> ${displayDst}`, err);
      }
    },
  });

  tools.drive9_rm = tool({
    description: "Remove a file (or a directory tree when recursive is true) in drive9.",
    inputSchema: validatedSchema(
      {
        type: "object",
        properties: {
          path: { type: "string", description: "Remote file or directory path to delete (root cannot be deleted)." },
          recursive: { type: "boolean", description: "Set true to recursively remove a directory tree (default false)." },
        },
        required: ["path"],
        additionalProperties: false,
      },
      parseRm
    ),
    execute: async (rawArgs) => {
      const { path, recursive = false } = parseRm(rawArgs);
      const target = scopeFilePath(path);
      const displayPath = stripRoot(target);
      try {
        if (recursive) {
          await client.removeAll(target);
        } else {
          await client.delete(target);
        }
        return { path: displayPath, recursive };
      } catch (err) {
        throw redactError("rm", displayPath, err);
      }
    },
  });

  return tools;
}

function normalizeDrive9Path(raw: string, isDir: boolean): string {
  let p = raw.startsWith(":") ? raw.slice(1) : raw;
  if (p === "" || p === "/") {
    return "/";
  }
  for (let i = 0; i < p.length; i++) {
    const code = p.charCodeAt(i);
    if (code === 0x00) {
      throw new Error("path contains NUL character");
    }
    if (code >= 0x01 && code <= 0x1f && code !== 0x09 && code !== 0x0a && code !== 0x0d) {
      throw new Error(`path contains control character 0x${code.toString(16).padStart(2, "0")}`);
    }
  }
  if (p.includes("\\")) {
    throw new Error("path contains backslash");
  }
  if (!p.startsWith("/")) {
    p = `/${p}`;
  }
  const trimmedSlashes = p.replace(/^\/+|\/+$/g, "");
  if (trimmedSlashes !== "") {
    for (const seg of trimmedSlashes.split("/")) {
      if (seg === "." || seg === "..") {
        throw new Error(`path contains "${seg}" segment`);
      }
    }
  }
  let cleaned = posix.normalize(p).normalize("NFC");
  if (cleaned === ".") cleaned = "/";
  if (cleaned.length > 1 && cleaned.endsWith("/")) {
    cleaned = cleaned.slice(0, -1);
  }
  if (isDir && cleaned !== "/") {
    cleaned += "/";
  }
  return cleaned;
}

async function readStreamBounded(
  stream: ReadableStream<Uint8Array>,
  maxBytes: number
): Promise<{ bytes: Uint8Array; truncated: boolean }> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let collected = 0;
  let truncated = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.byteLength === 0) continue;
      const remaining = maxBytes + 1 - collected;
      if (value.byteLength >= remaining) {
        chunks.push(value.subarray(0, remaining));
        collected += remaining;
        if (collected > maxBytes) {
          truncated = true;
          await reader.cancel();
          break;
        }
      } else {
        chunks.push(value);
        collected += value.byteLength;
      }
    }
  } finally {
    reader.releaseLock();
  }
  const total = truncated ? maxBytes : collected;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    const take = Math.min(chunk.byteLength, total - offset);
    if (take <= 0) break;
    out.set(chunk.subarray(0, take), offset);
    offset += take;
  }
  return { bytes: out, truncated };
}

function isValidUTF8(bytes: Uint8Array): boolean {
  try {
    utf8StrictDecoder.decode(bytes);
    return true;
  } catch {
    return false;
  }
}

function trimIncompleteUTF8Tail(bytes: Uint8Array): Uint8Array | null {
  const n = bytes.byteLength;
  for (let cut = 1; cut <= 3 && cut <= n; cut++) {
    const tail = bytes.subarray(n - cut);
    if (!isValidIncompleteUTF8Prefix(tail)) continue;
    const prefix = bytes.subarray(0, n - cut);
    if (isValidUTF8(prefix)) {
      return prefix;
    }
  }
  return null;
}

function isValidIncompleteUTF8Prefix(tail: Uint8Array): boolean {
  if (tail.byteLength === 0 || tail.byteLength > 3) return false;
  const lead = tail[0];
  let wantLen = 0;
  if (lead >= 0xc2 && lead <= 0xdf) wantLen = 2;
  else if (lead >= 0xe0 && lead <= 0xef) wantLen = 3;
  else if (lead >= 0xf0 && lead <= 0xf4) wantLen = 4;
  else return false;

  if (tail.byteLength >= wantLen) return false;

  if (tail.byteLength >= 2) {
    const b1 = tail[1];
    if (lead === 0xe0 && (b1 < 0xa0 || b1 > 0xbf)) return false;
    else if (lead === 0xed && (b1 < 0x80 || b1 > 0x9f)) return false;
    else if (lead === 0xf0 && (b1 < 0x90 || b1 > 0xbf)) return false;
    else if (lead === 0xf4 && (b1 < 0x80 || b1 > 0x8f)) return false;
    else if (b1 < 0x80 || b1 > 0xbf) return false;
  }
  for (let i = 2; i < tail.byteLength; i++) {
    if (tail[i] < 0x80 || tail[i] > 0xbf) return false;
  }
  return true;
}

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function redactRootFromMessage(msg: string, rootPrefix: string): string {
  if (rootPrefix === "/") return msg;
  const noSlash = rootPrefix.slice(0, -1);
  // Match rootPrefix or exact noSlash only at path/token boundaries so
  // unrelated paths like /api, /admin, or /workspace2/foo stay intact.
  const withSlashRe = new RegExp(`(?<![A-Za-z0-9_.-])${escapeRegExp(rootPrefix)}`, "g");
  const exactRe = new RegExp(`(?<![A-Za-z0-9_.-])${escapeRegExp(noSlash)}(?![A-Za-z0-9_.-])`, "g");
  return msg.replace(withSlashRe, "/").replace(exactRe, "/");
}
