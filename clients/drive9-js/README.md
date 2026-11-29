# drive9-js

TypeScript SDK for [drive9](https://github.com/mem9-ai/drive9) — an agent-native filesystem with semantic search.

For the full integration guide, see
[`docs/guides/typescript-sdk-integration.md`](../../docs/guides/typescript-sdk-integration.md).

## Installation

```bash
npm install drive9
```

## Quick start

```typescript
import { Client } from "drive9";

async function main() {
  const client = Client.defaultClient();
  // Or: const client = new Client("http://127.0.0.1:9009", "your-api-key");

  await client.write("/hello.txt", new TextEncoder().encode("hello world"));
  const data = await client.read("/hello.txt");
  console.log(new TextDecoder().decode(data));

  const info = await client.stat("/hello.txt");
  console.log(`size=${info.size} revision=${info.revision}`);
}

main().catch(console.error);
```

## Just Bash

`Drive9Fs` implements Just Bash's filesystem interface and persists shell file
operations through this SDK. Import it from the optional `drive9/just-bash`
entry point; the main SDK does not load Just Bash.

```typescript
import { Bash, InMemoryFs, MountableFs } from "just-bash";
import { Client } from "drive9";
import { Drive9Fs } from "drive9/just-bash";

const client = Client.defaultClient();
const fs = new MountableFs({ base: new InMemoryFs() });
// /agent-work/ must already exist on Drive9.
fs.mount("/workspace", new Drive9Fs(client, { root: "/agent-work" }));
const bash = new Bash({ fs, cwd: "/workspace" });

await bash.exec('echo "persistent notes" > notes.txt');
console.log((await bash.exec("cat notes.txt")).stdout);
```

Requires Node.js >=20.19 and Just Bash 3.6.x. From this checkout, run
`npm install` and `npm run example:just-bash -- --cleanup` with
`DRIVE9_SERVER` and `DRIVE9_API_KEY` set. The example creates a unique remote
directory, verifies persistence across fresh runtimes, and removes it with
`--cleanup`; omit that flag to retain the files.

See the [integration guide](../../docs/guides/just-bash-integration.md) for
capabilities, limitations, credentials, and test commands, and the
[runnable example](examples/just-bash.mjs).

## Config auto-loading

`Client.defaultClient()` reads `~/.drive9/config` automatically:

```typescript
const client = Client.defaultClient();
```

Expected config format:

```json
{
  "server": "http://127.0.0.1:9009",
  "current_context": "default",
  "contexts": {
    "default": { "api_key": "d9_..." }
  }
}
```

Environment variables `DRIVE9_SERVER` or `DRIVE9_BASE` and `DRIVE9_API_KEY` take priority over the config file.
`DRIVE9_CONFIG` can point to an alternate config file.

### Client lifecycle & tuning

| Operation | Method |
|-----------|--------|
| Default client (env/config) | `Client.defaultClient()` |
| Explicit constructor | `new Client(baseUrl?, apiKey?)` |
| Small-file threshold builder | `client.withSmallFileThreshold(n)` |
| Set `X-Dat9-Actor` header | `client.setActor(actor)` |
| Base URL | `client.baseURL()` |
| Auth + actor headers | `client.authHeaders(init?)` |
| Build `/v1/fs/<path>` URL | `client.fsUrl(path)` |
| Build `/v1/vault/<path>` URL | `client.vaultUrl(path)` |
| Prime status cache (best-effort) | `await client.warm()` |
| Tenant status | `await client.status()` |
| Max single-upload bytes | `await client.maxUploadBytes()` |
| Server inline threshold | `await client.smallFileThresholdValue()` |
| Cached inline threshold | `client.cachedSmallFileThreshold()` |
| Raw GET | `await client.rawGet(endpoint)` |
| Raw POST | `await client.rawPost(endpoint, body?)` |
| Raw DELETE | `await client.rawDelete(endpoint, body?)` |

## Supported operations

### Filesystem

| Operation | Method |
|-----------|--------|
| Write file | `await client.write(path, data, options?)` |
| Write returning revision | `await client.writeWithRevision(path, data, options?)` |
| Read file | `await client.read(path)` |
| Create empty file | `await client.createFile(path)` |
| List directory | `await client.list(path)` |
| Stat (HEAD) | `await client.stat(path)` |
| Enriched stat | `await client.statMetadata(path)` |
| Enriched stat with fallback | `await client.statMetadataCompat(path)` |
| Batch stat | `await client.batchStat(paths)` |
| Batch read-small | `await client.batchReadSmall(paths, maxBytes)` |
| Delete | `await client.delete(path)` |
| Delete file (kind hint) | `await client.deleteFile(path)` |
| Delete dir (kind hint) | `await client.deleteDir(path)` |
| Recursive delete | `await client.removeAll(path)` — automatically retries with backoff (honoring `Retry-After`, max 4 retries) when the server answers 503 for a large tree sweep still in progress |
| Copy | `await client.copy(src, dst)` |
| Rename | `await client.rename(old, new)` |
| Mkdir | `await client.mkdir(path, mode?)` |
| Chmod | `await client.chmod(path, mode)` |
| Symlink | `await client.symlink(target, linkPath)` |
| Hardlink | `await client.hardlink(src, dst)` |

### Search & SQL

| Operation | Method |
|-----------|--------|
| SQL query | `await client.sql(query)` |
| Grep | `await client.grep(query, prefix, limit)` |
| Find | `await client.find(prefix, params?)` |

### Remote exec

When the server enables it, `exec` runs a command in a sandbox with the
workspace mounted at `/workspace` and streams its output:

```typescript
import { Client, isRuntimeBusy, isRuntimeOutcomeUnknown } from "drive9";

const client = Client.defaultClient();
try {
  const result = await client.exec(
    { command: "npm ci && npm test", workspace: { root: "/repo" } },
    {
      onStdout: chunk => process.stdout.write(chunk),
      onStderr: chunk => process.stderr.write(chunk),
    },
  );
  process.exitCode = result.exitCode; // nonzero is a normal result
} catch (error) {
  if (isRuntimeBusy(error)) {
    // Nothing started; retry after error.retryAfterMs.
  } else if (isRuntimeOutcomeUnknown(error)) {
    // The command may have run. Check the workspace; do not resubmit blindly.
  }
  throw error;
}
```

- `command` runs through `/bin/sh -c`; use `argv` to skip the shell.
- The whole drive is at `/workspace`; the command starts in
  `/workspace/<workspace.root>` and `cwd` is relative to that. Only
  `/workspace` persists.
- Consecutive commands on the same workspace reuse a warm sandbox
  (`result.sandbox === "warm"`), so installed packages survive between them;
  processes do not. Pass `fresh: true` to start over in a new sandbox.
- Pass `signal` to cancel; a resolved cancel means the server confirmed the
  command stopped and the workspace drained.
- `runtimeCapabilities()` reports limits such as `max_timeout_ms` and
  `max_active_per_tenant`; it throws `RuntimeNotEnabledError` when the server
  does not offer remote exec.

### Streaming & multipart

| Operation | Method |
|-----------|--------|
| Stream upload | `await client.writeStream(path, stream, size, options?)` |
| Stream upload with summary | `await client.writeStreamWithSummary(path, stream, size, options?)` |
| Resume upload | `await client.resumeUpload(path, stream, totalSize)` |
| Read stream | `await client.readStream(path)` |
| Read range stream | `await client.readStreamRange(path, offset, length)` |
| Read range bytes | `await client.readAt(path, offset, length)` |
| Download to local file | `await client.downloadToFile(remotePath, localPath)` |
| Stream writer | `client.newStreamWriter(path, totalSize, options?, abortOnError?)` |
| Append bytes | `await client.append(path, data, options?)` |
| Append stream | `await client.appendStream(path, stream, size, options?)` |

`append` / `appendStream` use the native server append flow for existing S3-backed
files. When native append is unavailable, the SDK only uses a bounded small-file
rewrite and rejects large read/merge/write rewrites.

### Download a directory tree

```typescript
// Recursively download a remote directory to a local directory.
// Existing local destinations are never overwritten; a file source is rejected.
await client.downloadDir("/project", "./local-project");
```

### Archive (tar.gz / zip)

```typescript
// Stream a remote directory as a tar.gz (default) or zip archive.
const stream = await client.archive("/project", { format: "zip" });

// Or write the archive straight to a local file.
await client.archiveToFile("/project", "./project.tar.gz", {
  exclude: ["**/node_modules/**"],
  include: ["src/**"],
  flat: false,
  jobs: 16,
});
```

`ArchiveOptions` supports `format` (`"tar.gz"` | `"zip"`), `exclude`/`include`/`profile`
pattern filters (same three pattern forms as the Go CLI: `**/x/**`, `prefix/**`, name
glob like `*.log`), `flat` (strip directory hierarchy), `jobs` (concurrent downloads),
and `signal` (AbortSignal).

### Patch (partial update)

```typescript
await client.patchFile(path, newSize, dirtyParts, readPartFn, progressFn?, partSize?);
```

### Vault

| Operation | Method |
|-----------|--------|
| Create secret | `await client.createVaultSecret(name, fields)` |
| Update secret | `await client.updateVaultSecret(name, fields)` |
| Delete secret | `await client.deleteVaultSecret(name)` |
| List secrets | `await client.listVaultSecrets()` |
| Issue token | `await client.issueVaultToken(agentId, taskId, scope, ttlSeconds)` |
| Revoke token | `await client.revokeVaultToken(tokenId)` |
| Issue grant | `await client.issueVaultGrant(request)` |
| Revoke grant | `await client.revokeVaultGrant(grantId, request?)` |
| Query audit | `await client.queryVaultAudit(secretName?, limit?)` |
| List readable secrets | `await client.listReadableVaultSecrets()` |
| Read secret (scoped) | `await client.readVaultSecret(name)` |
| Read field (scoped) | `await client.readVaultSecretField(name, field)` |
| Owner read secret | `await client.readVaultSecretAsOwner(name)` |
| Owner read field | `await client.readVaultSecretFieldAsOwner(name, field)` |

### Scoped tokens

| Operation | Method |
|-----------|--------|
| Issue fs-scoped token | `await client.issueScopedToken(request)` |
| Revoke by token id | `await client.revokeScopedToken(tokenId)` |
| Revoke by API key | `await client.revokeScopedTokenByAPIKey(apiKey)` |

### Events (SSE)

| Operation | Method |
|-----------|--------|
| Watch change/reset events | `await client.watchEvents(actor, handler, options?)` |
| Watch with lifecycle | `await client.watchEventsWithLifecycle(actor, handler, lifecycle, options?)` |

`WatchEventsOptions` accepts `signal` (AbortSignal) to stop the watcher and
`initialSince` / `initialBackoffMs` for the reconnect loop. `EventLifecycle`
provides `onDisconnected(err)` and `onCurrent(seq)` callbacks.

### LayerFS

| Operation | Method |
|-----------|--------|
| Create layer | `await client.createLayer(request)` |
| List layers (paged) | `await client.listLayers({ limit?, after? })` |
| List all layers | `await client.listAllLayers()` |
| Get layer (`id`, `name`, `tag:...`) | `await client.getLayer(ref)` |
| Fork layer | `await client.forkLayer(parentRef, request?)` |
| Merge layer | `await client.mergeLayer(ref)` |
| Delete layer | `await client.deleteLayer(ref, { force? })` |
| Bind exclusive mount lease | `await client.bindLayerMount(layerId, request)` |
| Renew exclusive mount lease | `await client.renewLayerMount(layerId, request)` |
| Unbind mount lease | `await client.unbindLayerMount(layerId, request)` |
| Bind client to Layer view | `const viewClient = client.withView({ layerId, fence? })` |
| Managed atomic publish | `const res = await client.transaction(async tx => { ... }, options?)` |

#### Managed Layer transactions (`client.transaction`)

`client.transaction(fn, options?)` creates a finite-TTL CoW Layer (`ttlSeconds` defaults to `300`, range `1..3600`), runs `fn(tx)` once against an isolated view handle, verifies all operations on `tx` have settled, and publishes the staged delta to `main` in one atomic `POST /v1/layers/{id}/merge` server transaction:

```typescript
import {
  Client,
  isMergeConflict,
  isTransactionAborted,
  isTransactionOutcomeUnknown,
} from "drive9";

const client = Client.defaultClient();
try {
  const res = await client.transaction(
    async (tx) => {
      await tx.mkdir("/workspace/release");
      await tx.write("/workspace/release/manifest.json", new TextEncoder().encode('{"v":2}'));
      await tx.write("/workspace/release/README.md", new TextEncoder().encode("# v2\n"));
      return "published";
    },
    { baseRootPath: "/workspace", ttlSeconds: 300 }
  );
  console.log(res.value, res.appliedPaths);
} catch (err) {
  if (isTransactionOutcomeUnknown(err)) {
    // Merge was dispatched and hit a timeout/5xx/network split; inspect /workspace or err.layerId before retrying.
  } else if (isMergeConflict(err)) {
    // Concurrent main write conflicted with the staged write set (409 MERGE_CONFLICT).
  } else if (isTransactionAborted(err)) {
    // Definite pre-commit abort; deleteLayer cleanup was requested unless keepOnConflict preserved it.
  }
  throw err;
}
```

Important runtime trade-offs:
- **Cost model**: Creating and unpinning a Layer locks all 256 `main` gate shards for the tenant, and while any Layer is active, concurrent `main` writes incur Sidecar CoW Undo pre-image archiving. Do not wrap high-frequency single-file writes or slow external waits (LLM calls, human prompts) inside `transaction`; compute payloads outside, then stage and publish quickly.
- **Isolation (`Write-Set Snapshot Isolation`)**: `tx` reads a pinned `main` snapshot overlaid with its own staged writes. `mergeLayer` validates 3-way dentry/inode predicates only on modified paths and required parent directories (`409 MERGE_CONFLICT`), not on read-only paths (write skew is possible).
- **Supported vs. unsupported operations**: `tx` supports view-rewritten FS CRUD, metadata tags, batch stat/read-small/write, uploads, streams, and archives within server merge budgets (`<= 2,048` paths, `<= 48 MiB`). `grep`, `find`, `append`, `appendStream`, `sql`, `exec`, `watchEvents`, file `description`, and Vault/Git/Journal/Token routes fail with `501 UNSUPPORTED_IN_LAYER_VIEW`. When the server has `DRIVE9_ENABLE_LAYER_CREATE=false` (default), `transaction` fails before running `fn` with `503 LAYER_CREATE_DISABLED`.
- **Cooperative scope & `batchWrite`**: `fn` runs at most once; external side effects or writes made through an outer `main` `Client` are not rolled back. `tx.batchWrite(...)` resolves even when individual items fail (`item.status >= 400`); inspect per-item statuses and throw inside `fn` when all-or-nothing batch staging is required.
- **TTL & cleanup horizon**: `ttlSeconds` sets a crash-safety expiry lease reclaimed asynchronously by server maintenance. `cleanupError === undefined` confirms the server accepted `DELETE /v1/layers/{id}` (or answered `404 LAYER_NOT_FOUND`). Under `keepOnConflict: true` or `TransactionOutcomeUnknownError`, the Layer remains bounded by `ttlSeconds`.

### Git workspaces

| Operation | Method |
|-----------|--------|
| Upsert workspace | `await client.upsertGitWorkspace(request)` |
| Get by root path | `await client.getGitWorkspaceByRoot(rootPath)` |
| Get by id | `await client.getGitWorkspace(workspaceId)` |
| Delete workspace | `await client.deleteGitWorkspace(workspaceId)` |
| List workspaces | `await client.listGitWorkspaces()` |
| Replace tree | `await client.replaceGitTree(workspaceId, request)` |
| List tree | `await client.listGitTree(workspaceId, commitSHA)` |
| Upsert git state | `await client.upsertGitState(workspaceId, request)` |
| Get git state | `await client.getGitState(workspaceId)` |
| Put object pack | `await client.putGitObjectPack(workspaceId, request)` |
| List object packs | `await client.listGitObjectPacks(workspaceId)` |
| Get object pack | `await client.getGitObjectPack(workspaceId, packId)` |
| Put overlay entry | `await client.putGitOverlayEntry(workspaceId, request)` |
| Get overlay entry | `await client.getGitOverlayEntry(workspaceId, relPath)` |
| List overlay entries | `await client.listGitOverlayEntries(workspaceId)` |

### Journals

| Operation | Method |
|-----------|--------|
| Create journal | `await client.createJournal(request)` |
| Append entries | `await client.appendJournalEntries(journalId, appendId, entries)` |
| Read entries | `await client.readJournalEntries(journalId, afterSeq?, limit?)` |
| Search | `await client.searchJournal(request)` |
| Verify | `await client.verifyJournal(journalId)` |

### StreamWriter

`client.newStreamWriter(path, totalSize, options?, abortOnError?)` returns a
resumable v2 multipart writer:

```typescript
const sw = client.newStreamWriter("/big.bin", 16 * 1024 * 1024);
await sw.writePart(1, part1); // lazily initiates the upload
await sw.complete(finalPartNum, finalPartData);
// or: await sw.abort();
```

## Testing

```bash
npm run lint
npm test
npm run build
```

The integration suite (`tests/integration.test.ts`) runs against a live
`drive9-server` (or the simulator's built-in contract server) and is gated by the `DRIVE9_INTEGRATION` env var; run
`make sdk-integration-tests` (see [`tests/cases/drive9/api/sdk-integration.t`](../../tests/cases/drive9/api/sdk-integration.t))
for the cross-SDK runner.

## License

Apache-2.0
