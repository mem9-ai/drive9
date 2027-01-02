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

## Try a two-file release

What happens if an agent updates a manifest and fails before it writes the
release notes? After `npm install drive9`, check that `drive9 ctx show` lists
a **disposable workspace with LayerFS**. Run the example there without
copying the API key. It creates a unique directory, prints its path and
removes it on success.

```bash
node node_modules/drive9/examples/transaction.mjs --use-current-context
```

If your package lacks the example (including `drive9@0.5.0`), save
[transaction.mjs](https://github.com/mem9-ai/drive9/blob/main/clients/drive9-js/examples/transaction.mjs)
in your project and run `node transaction.mjs --use-current-context`.

The flag reads the active context from `~/.drive9/config` and rejects
environment overrides. To use a test workspace specified by
`DRIVE9_SERVER` and `DRIVE9_API_KEY`, omit the flag.

After the failure both files stay at `v1`. A successful retry publishes both
at `v2`. When another writer puts the manifest on hold, the final merge
fails and the notes stay at `v2`. See [the expected output](https://github.com/mem9-ai/drive9/blob/main/docs/guides/typescript-sdk-integration.md#try-a-failed-release).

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

Requires Node.js 20.19+ (20.x), 22.12+ (22.x), or 24+, and Just Bash 3.6.5+.
From this checkout, run `npm install` (or `npm install --legacy-peer-deps` with
npm 10) and `npm run example:just-bash -- --cleanup` with `DRIVE9_SERVER` and
`DRIVE9_API_KEY` set. The example creates a unique remote
directory, verifies persistence across fresh runtimes, and removes it with
`--cleanup`; omit that flag to retain the files.

See the [integration guide](../../docs/guides/just-bash-integration.md) for
capabilities, limitations, credentials, and test commands, and the
[runnable example](examples/just-bash.mjs).

## unkernel

`Drive9UnkernelFs` mounts a Drive9 directory into [unkernel](https://unkernel.dev/), a Linux kernel
compiled to WebAssembly: programs in the guest (Alpine, Debian) see it as an ordinary directory, over
9p. Import it from the optional `drive9/unkernel` entry point.

```typescript
import { createKernel, fetchDistro } from "unkernel";
import { Client } from "drive9";
import { Drive9UnkernelFs } from "drive9/unkernel";

const client = Client.defaultClient();
// /agent-work/ must already exist on Drive9.
const vm = await createKernel({
  distro: await fetchDistro("alpine"),
  mounts: { "/mnt/drive9": new Drive9UnkernelFs(client, { root: "/agent-work" }) },
});
await vm.exec("sh", ["-c", "echo hi > /mnt/drive9/hello.txt"]);
```

Give each sandbox its own copy-on-write view by passing a layer-bound client: the base directory
is unchanged until the layer is merged.

```typescript
const layer = await client.createLayer({ base_root_path: "/agent-work/", name: "attempt-1" });
const fs = new Drive9UnkernelFs(client.withView({ layerId: layer.layer_id, fence: layer.fence }), { root: "/agent-work" });
// ... run the VM ...
await client.mergeLayer(layer.layer_id);   // or client.deleteLayer(layer.layer_id) to discard
```

How it behaves:

- Reads go to the server by byte range. A listing answers the guest's attribute lookups for
  `attrCacheMs` (default 1000 ms), so `ls -l` costs one request.
- A file opened for writing is held in memory from its first change and uploaded whole when the
  guest program calls `fsync` or closes it (Drive9 stores whole files). Other clients see the change
  then. `maxBufferedBytes` (default 256 MiB) bounds one open file; truncating a larger file still
  works, since only the part that stays is read.
- Every handle open on a file (also through its hard links) shares one copy, so writes through one
  are seen by the others and none undoes another's. An open file keeps working after it is removed
  or replaced by a rename, from memory; its changes are then no longer uploaded. A removed file
  larger than `maxBufferedBytes` that was never written answers reads with `ESTALE`.
- Timestamps and owners cannot be set and are ignored, so `touch` and `cp -p` succeed. Creating a
  file with a mode other than 0644 needs `chmod`, which scoped tokens may not do: such a create fails
  (`EACCES`) and leaves no file behind.
- With `readOnly: true` every change, including through open files, answers `EROFS`.
- Node only for now (`node:crypto`, and Drive9 does not answer cross-origin requests from browsers).
  unkernel itself needs Node 24+.

`npm run build && node examples/unkernel.mjs --cleanup` with `DRIVE9_SERVER` and `DRIVE9_API_KEY`
set boots five VMs in turn: one writes, the next reads it back, one works on a layer while the base
stays unchanged, and the last sees the merged result. It checks each step and fails if one is wrong.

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

When enabled, `exec` runs a remote command and streams its output. The server
can use a lightweight executor or a sandbox with the drive at `/workspace`:

```typescript
import { Client, RuntimeStartError, isRuntimeBusy, isRuntimeOutcomeUnknown } from "drive9";

const client = Client.defaultClient();
try {
  const result = await client.exec(
    { command: "npm ci && npm test", workspace: { root: "/repo" } },
    {
      onStdout: chunk => { process.stdout.write(chunk); },
      onStderr: chunk => { process.stderr.write(chunk); },
    },
  );
  process.exitCode = result.exitCode; // nonzero is a normal result
} catch (error) {
  if (isRuntimeBusy(error)) {
    // Nothing started; retry after error.retryAfterMs.
  } else if (isRuntimeOutcomeUnknown(error)) {
    // The command may have run. Check the workspace; do not resubmit blindly.
  } else if (error instanceof RuntimeStartError && error.statusCode === 403) {
    // The server refused access before the command started.
    console.error(error.code, error.message);
  }
  throw error;
}
```

To use tools from a read-only Published FS, pass its ID on a Main client.
Only AgentCore supports dependencies. Omit `sandbox` to use the server default.
Omit `deps_fs_id` or set it to `undefined` to run without dependencies.

```typescript
await client.exec({
  command: "tmux -V",
  sandbox: "agentcore",
  workspace: { root: "/tidb-link/sessions/session-a", deps_fs_id: "tools-v1" },
  timeout_ms: 30000,
});
```

A Layer-bound client or `workspace.layer_id` conflicts with `deps_fs_id`.
Use an owner key for the consuming drive. Inspect `RuntimeStartError.code`
and `.message` for dependency refusals and MANIFEST diagnostics. The optional
`.statusCode` identifies HTTP rejections even when the server omits a code.
It is `undefined` for local validation and streamed errors. Only a confirmed
`PUBLISHED_FS_UNAVAILABLE` refusal on a dependency request makes a 503 a
start error. A generic 503 leaves the outcome unknown. The SDK never retries exec.

- `command` runs through `/bin/sh -c`; use `argv` to skip the shell.
- The whole drive is at `/workspace`; the command starts in
  `/workspace/<workspace.root>` and `cwd` is relative to that. Only
  `/workspace` persists.
- AgentCore creates a new session for each command. Pass the dependency ID
  on every call that needs it. On providers that support reuse, `"warm"`
  indicates a reused sandbox and `fresh: true` requests a new one.
- AgentCore's `onStarted` acknowledges its entrypoint. A matching
  `start_failed` terminal frame with no user output means the user process
  never started and cleanup succeeded. If output contradicts that frame or
  the server reports `outcome_unknown`, the SDK reports an unknown outcome.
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
| Stage and publish multiple files | `const value = await client.transaction(async tx => { ... }, options?)` |

#### Atomic multi-file staging (`client.transaction`)

Use `client.transaction(fn, options?)` to prepare multiple file and directory changes on an isolated view (`tx`) and publish them together when `fn` resolves. If `fn` throws, staged changes are discarded without modifying `main`.

```typescript
import {
  Client,
  isMergeConflict,
  isTransactionOutcomeUnknown,
} from "drive9";

const client = Client.defaultClient();
try {
  const version = await client.transaction(async (tx) => {
    await tx.mkdir("/workspace/release");
    await tx.write("/workspace/release/manifest.json", new TextEncoder().encode('{"v":2}'));
    await tx.write("/workspace/release/README.md", new TextEncoder().encode("# v2\n"));
    return "v2";
  });
  console.log(version);
} catch (err) {
  if (isMergeConflict(err)) {
    // Another writer modified one of the staged paths on main (409 MERGE_CONFLICT).
  } else if (isTransactionOutcomeUnknown(err)) {
    // Merge failed after dispatch (timeout, 5xx, or dropped socket).
    // Verify /workspace/release/manifest.json holds {"v":2} and expected contents (or reconcile err.layerId) before retrying.
  }
  throw err;
}
```

- `client.transaction` checks write-set conflicts on modified paths and required parent directories (`409 MERGE_CONFLICT`); it is not a serializable database transaction (read-only paths are not locked) and does not roll back external side effects or writes made through an outer `main` `Client`. Starting another `client.transaction` on an outer `main` `Client` inside `fn` is not part of the outer transaction: it creates an independent Layer off `main` that commits or aborts on its own.
- Transactions exceeding the server's single-transaction merge budget are rejected before commit with `413 MERGE_TOO_LARGE`; split oversized batches instead of retrying unchanged.
- `ttlSeconds` (default `300`, max `3600`) sets the server lease lifetime of the staging Layer rather than interrupting `fn` directly; if the Layer expires before merge, subsequent `tx` operations or merge fail with `404 LAYER_NOT_FOUND`. Pass `signal` (for example `AbortSignal.timeout(...)`) to enforce a client-side deadline across control requests and `tx` operations; individual `tx` operations share the transaction's `signal` rather than taking per-operation signals.
- Await every `tx` call, the final Promise of each direct chain, and any wrapping Promise combinator (`Promise.all`, `Promise.race`, `Promise.resolve`) before returning from `fn`.
- Returning with running `tx` I/O aborts with `TransactionPendingIOError`. Direct-chain rejections that are already settled and unobserved when `fn` returns abort before merge with their error. New errors from unawaited continuations that finish after `fn` returns are reported to the JavaScript runtime; they do not undo a merge that has already completed.
- `tx.batchWrite` reports per-item failures on each `BatchWriteResult` (`item.status >= 400`). Check each item and throw inside `fn` when every item must succeed.
- Prepare payloads outside `client.transaction` instead of holding it open across slow external calls. For streaming uploads, mount leases, or keeping conflicted Layers alive for inspection, use `createLayer`, `withView`, and `mergeLayer` directly.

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
