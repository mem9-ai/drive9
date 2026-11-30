# Using Drive9 FUSE in InstaBox

Mount a Drive9 filesystem inside an InstaBox microVM so workspace files persist outside the VM lifecycle and can be accessed across sessions or from other clients.

## Prerequisites

1. A Drive9 server endpoint (`DRIVE9_SERVER`) and a filesystem token (`DRIVE9_API_KEY`) with read/write permission for the remote prefix you plan to mount (for example `:/workspace`, or `:/` for the full filesystem).
2. `fuse3` installed inside the InstaBox VM. Default InstaBox images expose `/dev/fuse` from the kernel, but may not include the userspace `fusermount3` helper needed for unprivileged FUSE mounts:

```bash
sudo apt-get update && sudo apt-get install -y fuse3
```

3. The `drive9` CLI installed in the VM:

```bash
curl -fsSL https://drive9.ai/install.sh | sh
drive9 --version
```

## Quick start

1. Export your Drive9 credentials at runtime (avoid baking static tokens into VM snapshots):

```bash
export DRIVE9_SERVER="https://<your-drive9-endpoint>"
export DRIVE9_API_KEY="<your-filesystem-token>"
```

2. Ensure the target remote directory exists (required when mounting a subdirectory prefix rather than `:/`):

```bash
drive9 fs mkdir :/workspace
```

3. Mount the prefix as a normal (non-root) user:

```bash
mkdir -p "$HOME/drive9"
drive9 mount --mode=fuse --durability=close-sync :/workspace "$HOME/drive9"
```

- `--durability=close-sync` commits writes remotely on both `close(2)` and `fsync(2)`, so files are immediately visible to remote readers once closed.
- `--durability=fsync` allows `close(2)` to return before background upload finishes and commits remotely on explicit `fsync(2)` (under `--durability=fsync`, run an explicit `fsync` or `drive9 umount --require-drain` before reading the file remotely).

4. Write a file through the mount and verify remote persistence:

```bash
printf 'hello from instabox\n' > "$HOME/drive9/hello.txt"
drive9 fs cat :/workspace/hello.txt
```

5. Cleanly drain pending writes and unmount when finished:

```bash
drive9 umount --require-drain "$HOME/drive9"
```

Confirm that `drive9 umount --require-drain` exits with status `0` before stopping the VM.

## Region and latency

InstaBox currently does not expose a VM region selector in its API. Because every remote sync and metadata call traverses the network between the VM and your Drive9 server, **cross-region network RTT directly affects FUSE read, write, and sync latency**.

For the best responsiveness, provision your Drive9 filesystem in the region closest to where your InstaBox VMs run.

## Suspend and resume

When InstaBox preserves VM memory across `suspend`/`resume` (`processesPreserved=true`), the existing FUSE mount process stays active and continues serving reads and writes without needing to remount.
