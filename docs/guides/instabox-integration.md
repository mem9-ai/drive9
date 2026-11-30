# Using Drive9 FUSE in InstaBox

Mount a Drive9 filesystem inside an InstaBox microVM so files persist outside the VM lifecycle and can be read from other clients through Drive9.

## Compatibility summary

Tested on an InstaBox Debian 13 VM (`agent-browser`, Linux kernel `6.18.60-instabox`, `/dev/fuse` built into the kernel):

- **Verified**:
  - Installing `fuse3` (`fusermount3`) and mounting Drive9 as an unprivileged user via `drive9 mount --mode=fuse`.
  - Basic file I/O under `--durability=fsync` and `--durability=close-sync` (create, write, rename, hardlink, 10 MiB upload, and independent remote readback).
  - Memory-preserving VM `suspend`/`resume` (`processesPreserved=true`): the FUSE process and mount remained active across resume.
- **Not yet verified end-to-end**:
  - Cold-boot resume (`processesPreserved=false`) and automatic remount via `systemd`.
  - VM `snapshot` and `fork` with an active or previously mounted write-back cache.
  - InstaBox Org Secrets MITM proxy TLS trust with Go's `crypto/x509` stack.
  - Sustained high-concurrency or long-running stress workloads.

## Prerequisites

1. A Drive9 server endpoint (`DRIVE9_SERVER`) and a scoped filesystem token (`DRIVE9_API_KEY`, scoped to the prefix you want the VM to access).
2. `fuse3` installed inside the InstaBox VM. Default InstaBox images expose `/dev/fuse` from the kernel, but may omit the userspace `fusermount3` helper needed for unprivileged mounts:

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

2. Mount a Drive9 prefix as a normal (non-root) user:

```bash
mkdir -p "$HOME/drive9"
drive9 mount --mode=fuse --durability=close-sync :/workspace "$HOME/drive9"
```

Use `--durability=fsync` if your workload requires remote durability on `fsync(2)` rather than `close(2)`.

3. Write a file through the mount and verify remote persistence independently:

```bash
printf 'hello from instabox\n' > "$HOME/drive9/hello.txt"
drive9 fs cat :/workspace/hello.txt
```

4. Cleanly drain and unmount when finished:

```bash
drive9 umount "$HOME/drive9"
```

## VM lifecycle notes

### Suspend and resume

- When InstaBox preserves VM memory (`processesPreserved=true`), the existing FUSE mount process stays alive across `suspend`/`resume` and continues serving reads and writes.
- InstaBox may fall back to a cold boot (`processesPreserved=false`) in some recovery cases. `drive9 mount systemd-unit` can generate a user service unit for supervision:

  ```bash
  drive9 mount systemd-unit --mode=fuse --durability=close-sync :/workspace "$HOME/drive9"
  ```

  Note that only unit generation has been checked on InstaBox so far; automatic remount across a cold boot has **not** yet been verified end-to-end.

### Snapshots and forks

Live VM `snapshot` and `fork` with a mounted Drive9 workspace have **not** yet been verified.

Before taking a snapshot or forking a VM, finish pending writes and cleanly unmount the filesystem with `drive9 umount "$HOME/drive9"`. Relocating `--cache-dir` (for example to `/tmp`) does **not** by itself guarantee snapshot or fork safety and does not replace flushing pending writes and unmounting cleanly, because cloned VMs must not reuse dirty local write-back state or active mount credentials.

## Known limitations

- **Region placement and latency**: InstaBox currently does not expose a VM region selector in its API. Cross-region network RTT between the VM and your Drive9 endpoint directly affects write and sync latency; pick the Drive9 region closest to your InstaBox VMs.
- **Org Secrets MITM proxy**: If your organization enables InstaBox Org Secrets proxy injection, verify that the proxy CA certificate is trusted by Go's TLS verifier in your VM image before relying on it in production (not yet tested).
- **Workload coverage**: Only basic functional I/O and memory-preserving suspend/resume have been verified. Validate heavy concurrent or long-running workloads before production rollout.
