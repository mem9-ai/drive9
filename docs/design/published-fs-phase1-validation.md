---
title: "Published FS Phase 1 client verification — 2026-12-20"
---

## X1 client rerun

The final Rex run on esp-emu-test used `/home/ubuntu/pfs-cli-1195-x1-1797767787462-final`.
All 1,300 selected local files matched the VM manifest
`b8a9f880cece0c9f4f03d18f4a8243159d3da59acf20969eb3f89e2bffac9345`.
The Linux binary SHA-256 was
`e52ca60f2efc4b3b2ceb9ef4c8e2db82b31bd2c667a333cb4244b58988f45551`.
The first compile exposed a stale MountOptions assignment. It was removed
before the full rerun. All four final Rex sessions exited zero.

| Evidence | Coverage |
|---|---|
| v7final, more3, wide, sdk | 89, 93, 173 and 133 passes. Matched all 458 distinct prior names after the binding and FS identity renames. |
| layer | 19 passes, 15 additional names. Includes Working Layer control, routing, renewal, fencing, unbind, pending writes and binding cleanup. |
| race022, race077, morerace | Seven prior failures passed twice under each mask. 17 further race cases passed. No skips or race reports. |
| mount | Real Linux mount, bind and unmount with the S4 fixture. Eight Extent bytes and three Inline files matched with one plan, one object GET and one batch. Ordered sibling batches through 128 and mounted samples passed. |
| fmtfinal, fmtmore, lintfinal, clilint | No formatting differences or lint issues. |
| Local SDK only | 101 selected Go race cases, two cookbook API coverage checks, SDK lint, TypeScript no-emit check and 147 JS unit tests passed. |

The five VM package selections covered 473 distinct top-level names.
The process probes below are from the earlier checkpoint. The X1 rerun
did not repeat them. The mounted fixture and request counts do not prove
performance parity or a full mixed-version upgrade and rollback.

## Pre-X1 result

All 89 V7extra top-level cases passed on Linux, including the original
seven failures. None were skipped. The seven also passed twice under
the race detector at each of two process masks, 022 and 077. The changes
since that failing snapshot are confined to six test files and this record.
The [pre-X1 client checkpoint](published-fs-phase1.md#7-revised-implementation-plan)
remains 567 production Net LoC. Replacement Single URL reuse is tracked in
[drive9 #1200](https://github.com/mem9-ai/drive9/issues/1200).

## Inputs and scope

The CLI branch starts at `5b9f0612` plus existing uncommitted work.
The final VM manifest matches all 1,300 local files selected for this run.
Its SHA-256 is `16330ec058c4fdf41e872de2fbb55b0c66f78d0443ab0e1a2e6fc2d41f7e08fb`.
The manifest covers Go sources, module files, the Makefile, the CLI update
verification key and client testdata. The Linux CLI SHA-256 is
`714db84967cc8fcad8c5812e5b7328844e3dc7d8e35854d3e5198455622b2783`.
JavaScript was checked separately. All FUSE tests, compiled CLI process
probes and real mounts ran on esp-emu-test in us-west-2 through Rex.
The run directory is `/home/ubuntu/pfs-cli-1195-v7-1797765920356`.

| V7extra failure | Contract and correction |
|---|---|
| BindingRejectsNonexclusiveCreateBeforeOpen | A proven path miss has both headers and returns ENOENT. A deleted source has no proof and returns EIO. Rejected creates must leave no inode, staged work or upload. |
| NegativeCacheTransitions | Two unproven misses must both reach the source and return EIO. Keep proven directory misses and version-switch controls. Use the matching test owner endpoint during rebind. |
| OverlayRetiresSharedHardlinkInode | Apply the intended 0640 explicitly to the overlay fixture after create. Check local owner and group access, denial for others and denial after clearing permissions. |
| BindingCredentialActivation | Check the actual mounted selection. A workspace with no binding makes no token probe. Restoring bindings requires verified owner credentials. First bind and same-ID revalidation also check the root. |
| BindingSwitchScopesAdmission and BindingChecksCleanupAtCommit | Supply the same revision on the file GET as the fixture advertises in lookup. Preserve stale-open, cancellation and unbind checks. |
| BindingInternalRead | Provide revision on reads and explicit proof on missing paths. Confirm no access to the concealed workspace. |

## Execution and evidence

Use Linux Go 1.26.11, the checkout's `GO_TAGS` and an isolated writable
cache directory with sufficient space. The original list of 89 names was
compared against the successful log. These commands reproduce the two
gates on the VM.

```bash
tags=$(sed -n 's/^GO_TAGS ?= //p' Makefile | head -1)
go test -mod=readonly -tags "$tags" -count=1 -timeout 150s -v \
  ./pkg/fuse ./pkg/mountsupervisor ./pkg/fusecomp/httperr ./pkg/extensions/core \
  -run '^Test(Published.*|MountWriteState.*|ShouldRestart.*|CircuitOpen|NextBackoffGrows|HTTPStatusOfFSReadOnly|MapErrPreservesReadOnlyStatusCause)$'
for mask in 022 077; do
  (umask "$mask"
   go test -race -count=2 -mod=readonly -tags "$tags" -timeout 150s -v ./pkg/fuse \
     -run '^TestPublished(BindingRejectsNonexclusiveCreateBeforeOpen|NegativeCacheTransitions|OverlayRetiresSharedHardlinkInode|BindingCredentialActivation|BindingInternalRead|BindingChecksCleanupAtCommit|BindingSwitchScopesAdmission)$')
done
```

| Evidence in the VM run directory | Verified result |
|---|---|
| `v7final.log`, `race022.log`, `race077.log` | 89/89, then 14 and 14 repeated race cases. |
| `more3.log`, `morerace.log` | 93 additional cases passed, including Admin, Exec, R5, switch and recovery. 17 race cases passed. |
| `wide.log` | 173 cases passed across writeback, sync modes, deferred unlink and Supervisor. Includes earlier coverage. |
| `sdk.log` | 133 selected Go SDK package cases passed with an isolated loopback TiDB. |
| `fmtfinal.log`, `lintfinal.log`, `clilint.log` | No format differences in the FUSE, Supervisor, writeback, HTTP error and core packages. Both lint groups returned zero issues. |
| `startup.log` | 14 status cases in both writable and read-only modes. All 28 returned the expected 5 or 6, made only status requests and preserved the seeded cache directory, inode and content evidence. |
| `super2.log` | One publishing exit 6 followed by three failed exits 5. Supervisor exited 3. Nine status probes, unchanged cache and no surviving mount. |
| `mount.log` | Real Linux mount and bind with the prior S4 fixture, private TiDB 8.5.6, Shared schema, injected owner and LocalS3 HTTP. Eight Extent bytes and three Inline files matched. One plan, one object GET and one batch on the first reads. Ordered 4 KiB batches of 2, 8, 16, 32 and 128 files passed, including reverse order and mounted samples. Unmounted after the check. |

The four regular Linux test selections contain 458 distinct top-level
names across the logs. Repeated race checks and overlapping selections
are excluded from this count. The separate local checks passed 101
Go SDK race cases using selected files, 147 JavaScript tests across six
files, TypeScript no-emit validation and SDK lint.

The root volume had about 7.5% free. The first two expanded runs failed
13 writeback tests because the normal 10% free-space guard fired.
The successful run used an isolated tmpfs directory for both Go build
temporaries and the test process. The guard stayed enabled. The first
Supervisor probe assumed too few status requests. The corrected check
uses the three permanent startup failures in `pkg/mountsupervisor/supervisor.go`
and checks each worker exit separately.

## Boundaries

The mounted fixture uses injected test identity. It does not prove real
control-plane authorization, cross-Pod lifecycle races, live AgentCore,
or RP01–RP10 performance parity. The isolated process probes exercise
startup and failure exits. They do not establish distributed commit
ordering. Keep those joint checks separate from this client result.
