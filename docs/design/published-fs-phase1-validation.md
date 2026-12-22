---
title: "Published FS Phase 1 client verification — 2026-12-20"
---

## Bound workspace root GetAttr

The control was 397b51ac. The candidate changed only the production
ancestor route in `pkg/fuse/published_bindings.go` (5 production Net LoC,
7 lines including comments). Both ran as real Linux FUSE mounts on
x86-64 kernel 7.0.0-1004-aws, Go 1.26.12, with a loopback HTTP fixture
for D and the bound source. No live AgentCore deployment was changed.

The control and candidate each ran 30 fresh mounts with write-sync,
zero flush debounce, allow-other, 1000:1000 owner, default coding-agent
and automatic LocalRoot. A private mount path replaced /workspace.
The original group A Bash workload used isolated home, socket and capture
paths, per-file links under the home directory and the same one-second
sleep. The historical ARM64 binary could not execute on this VM. Both
sides used native Ubuntu tmux 3.2a and matching native libraries with
the fixture configuration and terminfo. Pilot runs are excluded. All
60 formal sessions verified the marker, current directory, fixture,
terminal, window size, command exits and unmount. Server request counts
use command start and end timestamps. Times are median and nearest-rank
p95 in milliseconds, with control runs preceding the candidate.

| After sleep | Control p50 / p95 | Candidate p50 / p95 | D root HEAD per command | Extra Published requests |
|---|---|---|---|---|
| capture-pane | 14.874 / 36.695 | 12.594 / 13.435 | 11 → 0 | 0 → 0 |
| display-message | 13.255 / 33.109 | 12.422 / 13.599 | 11 → 0 | 0 → 0 |
| kill-server | 12.422 / 22.242 | 12.050 / 12.400 | 11 → 0 | 0 → 0 |

The historical AgentCore count was 9. Its exact count and latency remain
unverified on the new binary. The VM result proves elimination of 990
workspace HEADs over 90 measured invocations in this fixture. A separate
mounted check injected 401 and 403. Local root stat still worked, unrelated
remote stat and same-ID revalidation failed, unbind succeeded and cold
bind required fresh authorization. A successful bind still probed A.

Both new root tests initially failed against the old route. The final
selection passed 143 ordinary and 100 race tests, including delayed
GetAttr, fallback exclusions and whole-view transitions. Each skipped
TestPortGetAttrServesLatestWriterSize (fixture lacks writeback). The
separate opt-in TestViewRootFenceKernelDelayedSetAttr failed at line 74
on both builds in all three paired attempts. Its independent raw filesystem
observed the fence passing a held reply. This existing issue remains open.
Formatting and FUSE lint passed.

## Workspace SSE isolation on Linux

The pre-change tree was bb0596bd with the eight uncommitted inode files
listed by the §7.2 baseline in the [client plan](published-fs-phase1.md).
The final source and test diff against HEAD under pkg has SHA-256
`3511d267b5eaa19d515a64f23dc2ce99cd7d0b81a643c25f3a9008f8fcfac40a`.
For 1,302 VM inputs the sorted sha256sum manifest hashes are
`925be1924a72e75b398bdb345fd63955e4f574c1251d9dbfb64dad4ab32412a2`
before and `0629cfba0910c7766d015372ad5a25bc06ce33213c669d1800bd1e2ca93ffb1f`
after. Later test-only additions did not change the measured binary.

On esp-emu-test-ap-southeast-1 use Rex Remote Session, the existing G/D
fixture, read-only D, coding-agent, a fresh local overlay and cache, no
readdir prefetch, and G bound at /deps/bench. A temporary Go build overlay
timestamped reset delivery, attribute hits, pin reuse, block hits and HTTP
responses. Hold the first reset until before Bind or after the first
`go version`. Allow 300 ms after release, read go.env, and invoke the same
binary twice more. All returned `go version go1.25.4 linux/amd64`.
Other reason rows substitute the indicated reason in the handler. The
gap row calls disconnect and catch-up directly. The EOF row separately
closes the first response after a heartbeat and waits for a real second
connection and heartbeat (since=0). All mounts were released.

| Order | Reset relative to first completion, ms (before / after build) | Second ms, before → after | Third ms, before → after | Before second FS / 302 / object |
|---|---|---|---|---|
| Early 1 | −1236.7 / −1302.6 | 6.64 → 4.75 | 3.34 → 4.19 | 0 / 0 / 0 |
| Late initial 1 | +4.9 / +7.4 | 639.85 → 12.11 | 4.59 → 4.43 | 3 / 1 / 14 |
| Late initial 2 | +8.0 / +7.0 | 593.33 → 12.61 | 4.75 → 4.31 | 3 / 1 / 14 |
| Early 2 | −1201.4 / −1292.4 | 3.73 → 3.76 | 3.20 → 3.15 | 0 / 0 / 0 |
| seq_too_old | +9.3 / +4.0 | 591.61 → 11.87 | 3.52 → 4.37 | 3 / 1 / 14 |
| server_restart | +4.2 / +7.5 | 884.12 → 11.92 | 4.54 → 4.26 | 3 / 1 / 14 |
| structural_change | +7.0 / +8.0 | 599.69 → 12.09 | 4.63 → 4.41 | 3 / 1 / 14 |
| Gap | +9.8 / +0.4 | 197.26 → 4.01 | 4.28 → 3.18 | 3 / 1 / 0 |
| Real EOF | before Bind, drop after first | 710.37 → 14.31 | 4.50 → 5.08 | 3 / 1 / 14 |

The baseline repeated GET /go/bin (200), GET /go/bin/go (200 and 302)
and object range GETs (206). The 302 is included in the FS total.
Candidate second and third invocations issued zero such requests. Both
late initial runs had 12 attribute hits, one reused pin and 128 block
hits in the second invocation. Cold reads still used one redirect and 14
object GETs. A prior timing-only baseline also reproduced a 2244.91 ms
outlier with 26 redirects. These are individual observations. No full
build parity or attribution of the original historical outlier is implied.
An uninstrumented candidate mount returned matching output in 4.25 and
3.08 ms on the second and third calls. Request counts were not collected
for that run.

Using Go 1.26.11 and Makefile GO_TAGS, targeted regular and race runs
passed 180 and 103 distinct top-level names respectively. Both skipped
the existing TestPortDiskTierUnverifiedStatRevalidation (explicit skip).
Coverage included the workspace reset, reconnect, late lookup, directory,
batch and read cases, alias and permission fencing, mount recovery,
eviction, release and actual kernel disconnect tests. Race used an
isolated GCC sysroot and non-PIE external linking. Formatting, vet in
go test and golangci-lint v2.5.0 passed. No live credentials were revoked,
no drive was deleted or isolated, and no same-drive live self-bind was
performed. Error and isolation cases used fixtures. A cached hit does
not establish continuing server authorization.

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
