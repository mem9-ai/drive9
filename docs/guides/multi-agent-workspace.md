# Share a persistent Drive9 workspace across AI agent sandboxes

Two agents can mount the same Drive9 directory at different local paths.
For multi-agent collaboration, give each agent its own output file.
A reviewer in a new sandbox can read both results after the workers exit.

| What do the agents need to do? | Use |
| --- | --- |
| Hand off files without a mount | [Drive9 CLI](#hand-off-test-results-without-fuse) |
| Optimize a single writer | [Single FUSE mount](../../README.md#single-mount) |
| Keep two agents in sync | [Multiple FUSE mounts](#mount-one-directory-in-two-sandboxes) |
| Check the results in a fresh runtime | [Remote execution](#read-both-results-in-a-fresh-sandbox) |
| Try competing edits to the same file | [Separate LayerFS snapshots](#isolate-competing-edits-with-layerfs) |

## Set up one workspace

[Install the Drive9 CLI](https://drive9.ai/) in each environment. If you
need a workspace, run `drive9 create` **once**. This provisions a hosted
workspace and saves a local context. Creating a workspace in each sandbox
would put the agents on different drives.

For a first run, use one terminal and a test workspace. If you use a saved
context, start a shell without `DRIVE9_API_KEY` or `DRIVE9_VAULT_TOKEN` set.
These variables override the saved credentials.

If a context is already active, `drive9 create` leaves it selected. To use
the new workspace, run `drive9 ctx use NAME` with the name printed by
`drive9 create`. Check the active context with `drive9 ctx show` before
writing files.

For separate sandboxes, configure access to the same drive through your
runtime's secret manager. [Scope each agent's access](../../README.md#scoped-workspace-access)
to the paths and operations it needs. Keep credentials out of prompts.

Use an unused directory for each run. Replace `checks-42` throughout if
that directory already exists. Create it once on the coordinator.

```bash
drive9 fs mkdir :/checks-42
```

If the server reports that the workspace is still provisioning, wait a few
seconds and rerun `drive9 fs mkdir :/checks-42`.

## Hand off test results without FUSE

These commands use sample test results. Run the first line as the API agent
and the second as the web agent. The `:` prefix selects a remote path.

```bash
printf 'api: 12 passed\n' | drive9 fs cp - :/checks-42/api.txt
printf 'web: 1 failed (checkout)\n' | drive9 fs cp - :/checks-42/web.txt
```

After both uploads succeed, give the reviewer the path `:/checks-42`.
The reviewer can use a new terminal with access to the same drive.

```bash
drive9 fs cat :/checks-42/api.txt
drive9 fs cat :/checks-42/web.txt
```

The reviewer can now pick up the failed checkout test.

```text
api: 12 passed
web: 1 failed (checkout)
```

If your reviewer is a coding agent with the Drive9 CLI, give it this task.

> Read `:/checks-42/api.txt` and `:/checks-42/web.txt` with `drive9 fs cat`.
> Report the failing test and quote the line that identifies it. If a file
> is missing, report the missing path. Leave both files unchanged.

## Mount one directory in two sandboxes

Use this alternative when test runners write to local files. Use two Linux
sandboxes with FUSE support. If you ran the CLI example, create a new
directory and replace `checks-42` in the remaining commands.

Set `--exclusive=false` on **both FUSE mounts** whenever another mount,
API client or runtime can write. Omitting the flag can disable remote
change notifications on builds that default to single-writer mode.
WebDAV does not accept this flag. For a handoff without FUSE, use
[the CLI example](#hand-off-test-results-without-fuse).

In sandbox A, mount the directory and save the API result.

```bash
drive9 mount --mode=fuse --exclusive=false :/checks-42 ./api-work &&
printf 'api: 12 passed\n' > ./api-work/api.txt &&
drive9 mount drain ./api-work
```

Leave A mounted. In sandbox B, use a different mount point for the same
remote directory.

```bash
drive9 mount --mode=fuse --exclusive=false :/checks-42 ./web-work &&
printf 'web: 1 failed (checkout)\n' > ./web-work/web.txt &&
drive9 mount drain ./web-work
```

## How do changes reach another running agent?

On shared FUSE mounts, [server-sent events](sse-notifications.md) tell
other mounts which cached paths to invalidate. A drain waits for the
writer's pending changes. It does not wait for every reader to receive
an event. After both drains succeed, reopen the other agent's result
while both directories are still mounted.

```bash
# A should see "web: 1 failed (checkout)"
cat ./api-work/web.txt

# B should see "api: 12 passed"
cat ./web-work/api.txt
```

If a mount lags, check the remote file with `drive9 fs cat` and retry
the read after the mount reconnects. For repeated jobs, give every run a
new directory so stale results cannot pass for the latest run.

Stop the writers. Run `drive9 umount --require-drain ./api-work` in A and
`drive9 umount --require-drain ./web-work` in B. If either command fails,
keep that sandbox alive and check the error before retrying.

Use the two `drive9 fs cat` commands above to verify the files from a third
environment. Shared mounts do not merge concurrent edits to the same file.
Keep results outside local-only paths such as dependency caches.

## Read both results in a fresh sandbox

A fresh sandbox mounts the whole drive. A path-scoped token cannot start
one, even with `--read-only`. If you have a scoped token, use the
[two `drive9 fs cat` commands](#hand-off-test-results-without-fuse)
to read the files directly.

If your server enables [remote execution](runtime-exec.md), a trusted
coordinator with an owner API key can check the files after both uploads
or drains finish. First let Drive9 route the read automatically. Then
force a fresh sandbox through the same interface. Expect the same two
lines each time.

```bash
drive9 exec -v --read-only -w checks-42 -- cat api.txt web.txt
drive9 exec --fresh --read-only -w checks-42 -- cat api.txt web.txt
```

## Isolate competing edits with LayerFS

If both agents want to propose the next debugging step in `next.txt`,
give each one a writable layer. On a server with LayerFS, create the first
layer and fork it **before** either agent edits a file. Use new layer names
for each run. Run these commands in one shell. Stop if any command fails.

```bash
a=$(drive9 fs layer create --name checkout-a :/checks-42) &&
b=$(drive9 fs layer fork --name checkout-b "$a")
```

Try two different notes at the same path. Each agent can read its own copy.

```bash
printf 'Check the cart total\n' | drive9 fs cp --layer "$a" - :/checks-42/next.txt
printf 'Check the payment form\n' | drive9 fs cp --layer "$b" - :/checks-42/next.txt
drive9 fs cat --layer "$a" :/checks-42/next.txt
drive9 fs cat --layer "$b" :/checks-42/next.txt
```

The first read should mention the cart and the second should mention the
payment form. For tools that need a mounted directory, follow the
[LayerFS mount instructions](../../README.md#layerfs-attempts).

Unmount any writable layer before merging. If you choose A, run
`drive9 fs layer merge "$a"`. Verify the result with
`drive9 fs cat :/checks-42/next.txt`. If the merge reports a conflict,
inspect A with `drive9 fs layer inspect "$a"` before deciding what to keep.
Discard B with `drive9 fs layer rm "$b"` only when you no longer need it.
