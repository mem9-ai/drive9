---
title: "Published FS Phase 1 — Drive9 CLI, FUSE and SDK technical specification"
status: proposed
updated: "2026-12-20"
---

**Design for joint review · Drive9 #1195 / FS #556.** Publish the committed
Main of a Shared Live drive A in place, let a consumer D read that exact
version through FUSE or AgentCore, and let the provider synchronously
create an independent Shared Live successor B, then edit and publish it.
The existing Worker copies asynchronously. Keep the client architecture,
startup admission, write refusal and read validation requirements below.

[Admin and retries](#2-c1-publish-and-create-a-successor) ·
[Mount lifecycle](#3-c2a-original-drive-new-mount-and-running-mount) ·
[Bind and reads](#4-c2b-consumer-bindings-and-reads) ·
[Exec](#5-e1-exec-and-agentcore-d6) ·
[Plan](#7-revised-implementation-plan) ·
[Acceptance](#8-joint-acceptance-and-release-evidence)

## 1. Scope and review baseline

The product authority is the 2026-12-20 FS checkout's
`claude-notes/drive9-published-fs-proposal.md` (A1–A13). The wire authority is
`.sisyphus/plans/drive9-published-fs-shared-contracts.md` (D0, D1–D7).
`.sisyphus/plans/drive9-published-fs-implementation-plan.md` §§2.2–2.3 and
5.1 assign the work and define the comparison. These are local FS documents.
The tables below specify what this client consumes and how to verify it.
Resolve any contract change jointly in D0 first.

Line references describe the reviewed `codex/1195-published-fs` working tree
at `5b9f0612` **including its uncommitted and untracked files**. References
prefixed `FS/` describe the server working tree based on `45e127d5`.
Neither commit alone identifies a candidate build. The previous document's
completion claim is withdrawn. The 2026-12-18 snapshot reported a build,
lint and selected Go/JS checks, FUSE compilation only, cache timing and
writeback disk-space failures, excluded macOS process probes and an
unfinished simulator build. Those results predate this contract.

| Decision | Change from the previous design | Acceptance boundary |
|---|---|---|
| N1 · mount admission | Before publishing, finish all writes, flush and unmount every writable mount of the source. FS checks existing mount leases once before freezing an eligible active drive. | V1-M distinguishes a mount conflict before freezing from a busy writer after freezing. Read-only mounts may stay connected. |
| V1-O · Pool isolation | The Orphan transaction includes `publishing` and leaves `published` intact. The first freeze and new remote access check the actual pool and Placement. | Isolation winning first leaves failed A. An earlier successful Publish remains idempotent. Isolation blocks new consumption and Clone. |
| B1 · visibility | Current organization and project rights govern queries and replays. `created_by` is audit data only. | Same key identifies one request across administrators. Loss of visibility cannot cause another allocation. |
| B2 · placement | Only `provider=tidb_cloud_native_shared` and `kind=live` can publish. Clone is Shared → Shared within the same region. | Reject Fork and non-Shared sources before freezing. Exercise same and different physical Shared databases, mixed inventory and no eligible placement. |
| B3 · late writes | Verify FS #591 and #593 in the integrated build. Local FS main has #592 and #595. The reviewed FS branch still needs M1 integration. | V1-B3 must show no admitted mutation changes visible Main after Publish. The client adds no wait, lock or workaround. |
| Mount startup C | Replace quarantine and delayed recovery with a bounded decision before touching the old ledger. | Temporary startup failure leaves the original directory intact. Running mounts remain usable. |
| P3-1 · atomic acceptance | FS prepares the physical Shared Pool and credential material before the transaction. B and R first become visible together with Placement and all tenant resources. | A waiting B already has Placement. A confirmed rollback leaves no new tenant, task, key or capacity charge. |
| D2 · Synchronous create (option B) | The original request and any authorized same-key retry wait for R. Internal acceptance does not end the POST. | Only the original request can receive 201 and the Owner key. A ready replay returns 200 without a key. Failure returns 409 on both paths. A timeout leaves accepted work intact. |
| P3-2 · deletion authority (option C) | Establish write safety, then check ownership and pool isolation under lock. A committed, authorized Delete Job survives later pool isolation. | Without a Namespace the existing Leader must recheck automatic authority through final commit. Missing Placement or a failed lookup never authorizes deletion. |
| V4-D · Retained target | Only a fresh authorized Admin request may dispose of retained B after old writes stop. | Recheck the actual DELETE caller under lock. Deny data-plane deletion even after earlier authentication. |
| V4-D · No Namespace | The Leader may resume or return only its own automatic obligation. | Verify both commit orders and restart. An explicit delete cannot leave a temporary mark that grants automatic authority. |
| Q2 · name release | The winning Clone failure transaction clears B's custom name, revokes access and records the disposition. | After confirmed failure a new UUID may reuse the name before cleanup under ordinary limits. The original request still identifies B. Resource accounting continues. |
| Consumption A | Provider deletion can interrupt reads. Preserve direct downloads, batching and caching. | Complete selected bytes or an observable failure, with no new read lease. Performance parity is required. |
| D6 · V8-E | Only a trusted, complete pre-admission 503 matching the dependency request and error contract proves a rejected start among 5xx responses. | Preserve other unknown outcomes, NDJSON and async job results. No automatic resubmission or new API. |

**Owners.** C1 owns the Admin CLI and Go client. C2a owns the original
drive's FUSE lifecycle and writeback. C2b owns local bindings and the Go
published read path. E1 owns client Exec selection and error decoding, with
FS responsible for admission, persistence and Guest execution. X1 retires
old distribution entry points and collects joint evidence. §7 records
**763 production Net LoC (Large)** through client X1, including the
567-line pre-X1 checkpoint.

**Exclusions.** No new schema, compatibility protocol, automatic rebind,
release registry, polling worker, read pin, ordinary write SQL or lock.
No writable-source clone, subtree publication, shared physical objects,
cross-org or cross-region distribution, or explicit reload. Writable Bind,
new overlay semantics and private dependencies belong to Phase 2. Keep
existing local overlay routing, ordinary Working Layer and Fork operations,
ordinary backup and restore, anonymous provisioning, top-level `drive9 create`,
`/v1/provision` and the active local context unchanged. Keep FUSE and WebDAV
lease protocols, registration, re-registration and heartbeats unchanged.
Full distributed locking, epoch fencing across services and a second Main
Gate status check are deferred to future shared infrastructure.

## 2. C1 Publish and create a successor

Use string Tenant IDs throughout. The binding receipt's `fs_id` and Exec's
`deps_fs_id` carry A, never the internal numeric `fs_registry.fs_id`.
Reject empty or repeated selections, whitespace, invalid types and invalid
IDs before sending. The server verifies resource type, placement and rights.
An ID's spelling cannot establish publication. Use existing Admin control-plane
credentials and region selection. A Drive Owner key or scoped token alone
cannot perform administrative operations.

### 2.1 Publish a committed Main

**Provider precondition for A and every successor.** Finish all writes,
flush and verify remote commit, then unmount **every writable mount** of
the drive on all hosts, including writable Working Layer mounts. Resolve
any drain failure before publishing. Read-only mounts and their open read
handles can stay connected. An expired or missing lease proves nothing
about local dirty data.

Include these steps in `drive9 admin tenant publish --help` and on stderr
before the POST. Ask the provider to check for hidden files and misplaced
credentials. Publishing all of Main is irreversible and distributes these
files even though Vault is excluded. Keep the operation noninteractive and
JSON stdout limited to the validated result. Publish itself preserves A's
ID, kind, internal file system ID, placement, object prefix, capacity and
charge. The regular drive list shows the new status.

```sh
# After completing all writes, flushing and unmounting every writable mount of A
drive9 admin tenant publish --tenant-id A --json
```

**FS admission order (N1, D1.3).** After authorization acquire the existing
Named Lock. On its connection, confirm an already `published` A under
lock and return the original success even if the backend cannot open.
A cached status alone cannot establish this result.

For the first freeze resolve the actual pool. In the short admission
transaction (Tx1) lock **Pool → A**, then recheck the numeric `fs_id`,
mapping, Shared Live identity, active Shared Placement and source pool
availability. Reuse F3a's check. A full readable pool needs no free slot.
On a mapping change roll back before resolving again. Check active A,
migration, uploads, reservations and unfinished Restore including pending.
Only then query `tenant_mount_leases` once in Tx1 with
`tenant_id = ? AND mode = 'read_write' AND expires_at > ?`.
Bind A and the current UTC time. Include all views of A without filtering
by Main, Working Layer, path or host. Exclude `read_only`, expired rows
and other tenants. A failed query is never an empty result.

| Request or result | FS check | CLI / Go behavior |
|---|---|---|
| `POST /v1/admin/tenants/A/publish` with empty body or `{}` | Check the current state in the order above. Unfinished Restore includes pending jobs. | Require HTTP 200, matching `tenant_id`, `kind=live` and `status=published`. There is no publish job. |
| 409 `TENANT_STATE_CONFLICT` | Fork, non-Shared, lifecycle conflict or confirmed Orphan before publication commits | Preserve the conflict. On confirmed isolation report unavailable A. Do not report writer contention, successful rollback or a writable drive. |
| 409 `PUBLISH_IN_PROGRESS`, `PUBLISH_ACTIVE_UPLOAD` or `PUBLISH_RESTORE_PENDING` | Competing owner, upload/reservation or unfinished restore | Preserve the exact code. Check A or finish the competing work before an explicit retry. |
| 409 `PUBLISH_ACTIVE_MOUNT` | An unexpired registered writable mount of A exists **before freeze**. A stays `active`. No state change, freeze notification, post-freeze check or thaw. | Explain that A is still active. Finish writeback, unmount all writable mounts and confirm lease release or expiry before manually retrying. Never force-delete leases or auto-retry. |
| 409 `PUBLISH_BUSY` | **After** committing `publishing` and its notification, the single fresh Write Lease check finds an effective writer. Return 409 only after confirming rollback to `active`. | Report ongoing write activity. Let the writer finish and retry manually later. No polling, lease removal or forced unmount. |
| 503 `PUBLISH_UNAVAILABLE` | A failed mount query exits before freeze. A failed lease check or unresolved publication or isolation outcome may also return 503. | Keep the code and check authoritative status. Never infer success, rollback or permission to delete A. |

On a lost response, check A using the existing status or detail endpoint.
`published` confirms historical success, `publishing` remains unresolved
and `active` indicates no completed publication. Isolation leaving
`failed` means unavailable. Do not retry Publish directly in that state.
Any eligible resubmission uses A.

**Best effort.** Registration does not serialize with publication. Unreported
mounts, expired leases and registrations racing after the check may escape
detection. The CLI performs no local mount census, remote unmount or extra
lease management. A mount conflict concerns a registered session even if
idle. Actual write isolation still relies on **Status + Write Lease**.

Commit the freeze and notification, release the row locks, then check
valid Write Leases once across Pods on the same session. Never hold a
pool row across transactions, acquire a writer lease for Publish, poll
writers or add a Main Gate lock. A zero result still requires upload,
reservation and eligibility rechecks. Only the owning session can
commit publication (Tx2) or abort its freeze. After session loss the
Leader must reacquire the Named Lock and reread A. All three transitions
require A still `publishing` and serialize with Orphan on A's tenant
row. If the conditional update misses, reread A. Never notify success
for a transition that did not take effect. Preserve Migration's drain
and snapshot/COW.

**Isolation order (V1-O).** Keep existing cluster-loss confirmation.
In `FS/pkg/meta/db_pool_orphan.go:85–135` include `publishing` in both
the locking selection and failure update, exclude `published` from
both, and align cache eviction with affected tenants. Preserve pool
identity checks, Placement transition to deleting, capacity reset and
retained records. No new Cloud probe or recovery loop.

| Winning commit | Later action and client result |
|---|---|
| Orphan first, while A is active or publishing | A becomes failed. A late freeze, Tx2, abort or Leader recovery cannot revive it. A confirmed conflict returns 409 `TENANT_STATE_CONFLICT` to an authorized caller. An uncertain result returns 503 `PUBLISH_UNAVAILABLE`. |
| Abort or recovery first | Only a confirmed return to active can justify a busy rollback. A subsequent Orphan may change active to failed. An old publisher cannot resume. |
| Tx2 first | Orphan leaves the published identity intact. Authorized repeat Publish returns 200. Apply §4.3 to new consumption and §2.4 to Clone. Continue tracking accepted tasks by their original association. |

### 2.2 Synchronous create, query and replay (D2.2–D2.3, option B)

The example uses a synthetic UUID for one creation intent. Generate a
fresh UUID for each **new** intent or let the CLI generate it. Protect
the first response as a credential. The POST waits for the Worker.
The second command independently checks progress or resolves a lost
response. A valid initial 201 already confirms activation.

```sh
drive9 admin tenant create --from-published A --request-id 12345678-1234-4234-a234-123456789abc --json
drive9 admin tenant restore-jobs --tenant-id A --restore-id rs_1234567812344234a234123456789abc --json
```

Only omission of `from_published` selects ordinary Admin Create. An explicit
empty, null, duplicate or malformed source must fail without provisioning.
Keep the original request, response and quota behavior for ordinary create.
Reject `--request-id` without a source. Do not add a second creation route.

For a sourced create, reuse `AdminCreateTenant` and its pointer-valued
`FromPublished`. Use a canonical lowercase UUID v4 K in `Idempotency-Key`.
Print the non-secret K to stderr **before** the POST. Keep K in the Go
response's non-wire `RequestID` and return only K alongside a post-send
error, even after malformed response data. The operator can derive the
restore ID R as `rs_` plus K without hyphens. Go exposes `RestoreIDForRequest`.
The Go caller must retain K for retries. Reconstructing a request with
an empty K asks for a new intent.

#### Waiting for the original task

| Boundary | Budget and responsibility |
|---|---|
| FS, original and same-key POST | Each request has **45 seconds from entry**, including authorization, pool preparation, acceptance, waiting, final checks and time to reply. On a committed acceptance or an authorized hit release all admission locks, including the organization quota lock, and end the transaction and release its connection before waiting. |
| FS waiter | Read R immediately, then every **500 ms** while nonterminal. Use a cancelable wait without a checked-out connection between reads. Reserve time to recheck current permissions and the original A/B/R before responding. A duplicate waits on that R under its own budget. |
| CLI and Go | Bound only the sourced POST to **55 seconds** including body reads. Honor earlier caller deadlines and cancellation. No client polling loop, extra wait flag, second allocation or automatic UUID replacement. GET remains an independent progress query. |
| Gateway | Before rollout verify **at least 60 seconds** for both time to first byte and completion at every real hop. The configured limits and observed timings are still unverified. |
| Existing Backup Worker | The Worker owns execution independently of the HTTP request. Set `DRIVE9_RESTORE_POLL_INTERVAL` to **1 second** for idle Restore claims. When unset, inherit `DRIVE9_BACKUP_POLL_INTERVAL` (default 30 seconds). Export keeps its cadence. Full slots and cold pools can exceed the request budget. |

P3-1 commits durable work before any success response. Cancellation,
disconnect, server crash or an expired request ends only that wait.
Never fail an accepted R, release P2 or capacity, revoke a key or clean
up B because the requester stopped waiting. Unknown commit results
require lookup under K. The time budget gives no completion guarantee.

#### Response checks and recovery

For `POST /v1/admin/tenants` with `{"from_published":"A"}` validate the
flat response before printing or returning it. Require exact
`from_published=A`, valid distinct `tenant_id=B`, `restore_id=R`
derived from K and B's current tenant `status`. Show B and R in text
and JSON. The GET below reports the **task** status separately.

| D2 exchange | Server evidence and response | CLI and Go behavior |
|---|---|---|
| Original success | Only the original request may deliver **201**, after verifying the same R is `ready`, B is `active`, authorization remains valid and the original Owner key is deliverable. | Require `status=active` and one nonempty `api_key`. Reject any other initial state. Never infer task success from B alone. |
| 409 `TENANT_STATE_CONFLICT` | A region conflict can precede acceptance. At first delivery, an authorized caller also gets this code if R is `ready` but B is gone or no longer `active`, or the original Owner key is confirmed unusable (revoked or disabled) even with active B. Preserve ready history. No key or automatic replacement. | Keep K and check A/R. The code alone proves neither existence nor success of R. Never declare `CLONE_FAILED` or recommend a new UUID from this code. A verified ready replay follows the 200 rule. |
| Authorized same A and K | Wait for a nonterminal R. Only a historical `ready` permits **200**, with the original IDs, current B status and **no `api_key` field**. | Replay never requires the original key. Match the association even after a rename. Omit the key on output. Report later changes such as `deleting` or `deleted` without promising present availability. Do not change configuration, credentials or quota. |
| `GET /v1/admin/tenants/A/restore-jobs/R` | Authorized query returns 200 for pending, running and terminal tasks, including failure. No `backup_id` or key. | Verify R, source A and a distinct target. Check B against the known association when available. Only `ready` establishes historical copy and activation. |
| 404 `RESTORE_NOT_FOUND` | Missing, hidden, unauthorized, mismatched or ordinary archive job, or both drives gone | Stop without disclosing existence. Check current rights and original A/R. Never treat K as free, bypass an A denial via B or automatically change K. |
| 409 `CLONE_FAILED` | Both original and replay return this for an authorized, matching R confirmed `failed` or `rolled_back`, regardless of B's current state. | Exit nonzero, preserve K and report confirmed failure. A deliberate new attempt uses a fresh UUID under §2.4. No automatic deletion. |
| 409 `CREATE_REQUEST_CONFLICT` | Authorized key reuse with another source or conflicting task | Stop and resolve the original intent. Never silently substitute a new key. |
| 409 `SOURCE_NOT_PUBLISHED` or definite preparation, placement, name or quota rejection | No acceptance from this attempt | Preserve the structured cause and K. Never retry as empty create or dedicated provisioning. |
| 503 `CREATE_OUTCOME_UNKNOWN` | Acceptance, completion, B's state or the original key's usability at first delivery is uncertain, or the request budget ran out and FS can still reply. | Exit nonzero. Query A/R or retry A/K. Neither this nor a backend lookup fault proves a miss or rollback. |
| Timeout, lost reply, broken body or protocol violation | No trustworthy delivery. A sourced **202 is invalid**, even with valid IDs and a key. | Discard any partial result or credential. Preserve K and use the same recovery path. Ordinary Admin Create can still return 202. |

Recognize `pending`, `provisioning`, `loading_rows`, `copying_objects`,
`verifying`, `ready`, `failed` and `rolled_back` on GET. Keep the
terminal classifier and sanitized `last_error`. Missing or unknown
status never establishes success. Keep keys out of queries, replays,
errors, logs and saved fixtures.

**Accepted delivery risk.** Keep the usual ciphertext and hash in
`tenant_api_keys`. Only the original request temporarily holds plaintext
for delivery. Never save another copy or decrypt a key for replay. B can
become active despite a lost reply. A concurrent 200 arriving first does
not establish loss and must never trigger revocation or replacement.

After confirming loss, verify R ready, B active and current management
rights on B. List B's keys and uniquely identify the lost key by
`token_id`. If identification is ambiguous, stop without guessing,
revoking or issuing a key. Revoke that ID and confirm revocation before
using Generate for a new Owner key on B
(`drive9 admin tenant generate-token --tenant-id B` without `--allow`).
Verify the old key no longer works and the replacement does. Never rotate
A's keys or perform these actions automatically.

### 2.3 B1 · Current authorization for both query and replay

FS authenticates first, locates the task by its original IDs, and verifies
the saved A/B/R association and current organization **and project** rights.
Apply ordinary Restore permissions. Another authorized administrator may
query and replay. A creator who lost access cannot. Neither K, display name
nor `created_by` grants access. Only a confirmed key miss can start a new
allocation. An authorized association conflict yields 409.

| A | B | Authority and result for both operations |
|---|---|---|
| Exists | Exists | Authorize against A. |
| Exists | Deleted | Authorize against A. A ready replay reports B's deletion status. A failed task still yields 409 on replay. |
| Confirmed deleted or cleaned up | Exists | FS may authorize against the B recorded on R. The client still sends the original A and R or A and K. |
| Deleted | Deleted | 404 `RESTORE_NOT_FOUND`. Retain the task for deduplication. |

A denial on A never permits a second authorization path. A being
`deleting` alone does not establish deletion. Missing ownership evidence
fails closed with 404. A backend lookup error yields retryable 503.
Recheck every query and replay, including a same-key concurrent loser.
Revalidate after waiting and before disclosure. A caller who loses rights
during the wait receives no key or protected result. Do not disclose a
conflict to an unauthorized caller.

### 2.4 B2 and P3 · Shared placement, failure and retry

#### P3-1 · One acceptance commit (D3.1–D3.3, V3, V3-B, U4)

1. **Resolve the original request first.** Authenticate and check K under
   §2.3. Only an authoritative miss permits first acceptance. Outside the
   transaction preflight A, name, effective tree size and quotas. Select or
   prepare an eligible physical Shared Pool in the same organization, cloud
   and region. Prepare B's ID, credential material and configuration. Normal,
   prewarmed physical and Emergency pools must respect their capacity limits.
   Never claim an existing tenant or fall back to a dedicated cluster.
   Pool creation, tagging and encryption stay outside transaction retries.
   Pool management owns physical resources and settles preparation failures.
2. **Validate under lock.** Follow D3.1. Take any applicable existing
   Named Lock before row locks. Lock the actual source and target
   `db_pool` rows in ascending numeric DB ID order, once for a shared
   DB, then the required tenants in ID order and the restore record.
   Recheck mappings, Shared role, org, cloud, region, source usability,
   published Shared Live A, current permissions, name and quota. Require
   allocatable capacity only on B's pool. A full readable source is valid.
   Hold the organization quota lock from counting through commit.
3. **Commit once in MetaDB.** Atomically create **B, its `fs_registry` mapping,
   Placement, the capacity charge, effective quota, `fts_only` configuration,
   Owner Key, pending R with empty `backup_id`, and notifications**. They
   commit or roll back together. No later allocation, separate B-specific
   configuration write, key issuance or failure callback may complete or
   overwrite this decision. An unexpectedly missing Placement during recovery
   is an anomaly. It never proves B is empty or safe to delete.
4. **Resolve races.** A deletion winning before commit prevents acceptance.
   Commit starts P2, so deleting A returns 409 `CLONE_IN_PROGRESS` from
   pending through every nonterminal state. After an initial miss on K,
   recheck K before returning a rejection for a vanished or changed A,
   a region or Placement conflict, a duplicate `restore_id`, or a name,
   quota or capacity conflict. End the attempt first, confirm no commit
   or a full rollback, release all locks and the connection, and discard
   the losing credential. On a hit,
   apply §2.3 with fresh permissions and the original association, then
   §2.2 within the remaining budget. Only a confirmed miss permits the
   original rejection or, after definite rollback, another pool attempt.
   A failed lookup or uncertain commit never establishes a miss. Resolve
   via K without speculative cleanup or a second allocation.
5. **Activate only after verification.** A ready pool puts B directly in
   `restoring`. A waiting pool requires an existing `cluster_id`. Internal
   `pending` and `provisioning` already have Placement. Direct and batch
   activation must honor unfinished R and enter `restoring`. The Worker
   claims R, renews its heartbeat and waits for restoring B. At Clone Start
   recheck both pools in the same order, actual mappings, A's usability,
   distinct tenant and internal IDs, active Shared placements, empty B,
   independent prefix and encryption. Never reserve a second slot. Win
   `StartRestoreTarget` before the first copy write. Failure before Start
   follows P3-2 using B's own pool and write evidence. A confirmed
   orphaned source blocks new acceptance and Clone Start, including
   after an idempotent Publish or a successful backend open. No new
   copy write may start. Consult K for existing work under §2.3.

W1/W2 copy committed reachable Main, including empty directories, modes,
times, tags, links, Inline null/empty semantics, Single objects, sparse and
truncated Extents and committed Append Log bytes. Preserve B's ability to
write. Exclude credentials, Vault, snapshots, Working Layers, Undo, unfinished
uploads and GC state. First commit B's quota baseline using main's
`rebuildRestoredTenantQuota()` (#511 in `pkg/backupworker/restore_quota.go:17`
on FS main). Preserve Extent references, LayerOwned, tier accounting and target
limit checks. Do not add a second 500-row scan. Then independently read
back B and verify content, references and quota. Only after those checks
may `CompleteRestore` atomically commit R ready and B active.
Apply §2.2's final response check separately. No partial target is usable.

#### P3-2 · Automatic deletion authority (D3.4, V4, V4-D, U5)

**First establish write safety.** Either termination under lock excludes
claim and late Start before any target writes, or the owning Worker has
stopped dispatch, joined all work and established every SQL, object and
multipart outcome. A partial copy or failed verification can qualify.
An empty tree, phase, timeout, cancellation or attempted abort cannot
prove this. Lost ownership after Start, uncertain writes, possible late
B-specific effects or lost proof require retention.

**Then decide authority.** Serialize with pool isolation in the failure
transaction. Lock the actual `db_pool` → B → R → Namespace → Delete Job
in D3.1 order, following the tenant ordering above where needed.
Revalidate the mapping, original task, target ownership, legal states and
pool status under lock. Only a safe outcome can authorize automatic deletion.
Only the winner commits failure, Q2 name release, revocation of B's
credentials even if never delivered, and durable disposition before
releasing P2. Keep R's job status separate from
B's tenant status and from the internal Delete Job. Failure never exposes
a writable empty drive. The CLI never grants cleanup authority.

| Evidence or order | FS responsibility | Client-visible consequence |
|---|---|---|
| Preparation failed before acceptance or acceptance definitely rolled back | No new B, R, Placement, credential, capacity charge or tenant configuration survives. The physical pool is managed independently. | A lost response alone cannot establish this case. |
| Write safety unknown, or the pool is already `orphaned` before authorized handoff | Record terminal failure, clear the name and revoke access. Keep B `failed`. Do not enqueue, wake or expedite a cleanup Job. Exclude retained B from automatic discovery and claims. | B stays inaccessible until an administrator confirms old writes have stopped and submits a fresh authorized Admin DELETE. Never delete by age. |
| Pool or Namespace lookup fails, Placement is unexpectedly missing, or ownership or mappings conflict | Withhold authorization, keep the evidence and retry verification. Never infer an empty drive, an absent Namespace or a valid handoff. Never change an unproven target. | No success, cleanup or quota-release claim from missing evidence. Recheck the original association. |
| Safe, permitted and B owns a Namespace | In one transaction commit R's failure, Q2 and revocation, B and its Namespace entering `deleting`, and handoff to a matching ordinary Delete Job. On enqueue failure roll back everything. Before retry, recheck terminal ownership, write safety and pool authority. Read back an uncertain commit first. | Only a committed valid handoff authorizes the Job. If the pool becomes orphaned later, the ordinary Job continues through timeout and restart. |
| Safe, permitted and Namespace absence confirmed | Commit R's failure, Q2 and revocation, and B `deleting` as pending responsibility only. Create no Job. The existing Leader resumes bounded, fair cleanup and checks the actual pool under `SharedTenantDeleteAutomatic` before cleanup and again in the final transaction. | If isolation wins before final commit, stop automatic reclamation and preserve B for authorized explicit disposition. A `deleting` status alone grants no authority. |

For an existing Job, verify the lawful handoff and matching tenant,
Placement and Namespace before reuse. Preserve schedule, claim and terminal
state. Neither Job existence nor B or Placement marked `deleting` proves
authorization. On uncertain commit reread the original records before
retrying. Never overwrite a winner, repeat a capacity decrement or turn an
automatic retry into an operator request. Cleanup touches only B's verified
`fs_id`, rows, prefix, parts, Placement and associated resources. Keep
cleanup responsibility durable and retryable through missing bindings,
resources or service permissions. Preserve neighbors and the physical
pool. No new poller, Worker lease, caller cloud credentials or broader
Admin Delete rights. Ordinary Restore retains its existing behavior.

**Retained B and DELETE (V4-D).** Authenticate each request as usual.
Invalid credentials fail without revealing B. Preserve the real entry
point through the shared delete handler, including data-plane DELETE
without Acquire (`FS/pkg/server/auth.go:902,1116–1119` and
`tenant_delete.go:102–149`). Before any destructive step use the
existing transaction and D3.1 lock order to reread B, R, Placement,
Namespace and Job and verify who owns the disposition. Key revocation,
cached authorization, delayed first delivery and `failed` alone are
insufficient. A previously authenticated data-plane DELETE arriving
after retention gets 409 `TENANT_STATE_CONFLICT`. It cannot purge,
enqueue or expedite a Job, roll back state or release quota or capacity.
Only a fresh Admin DELETE authorized on B after confirming old writes
stopped may dispose of it. Its first check must already find R terminal
(`failed` or `rolled_back`) and B retained. Recheck both and the caller's
authority under lock before commit. If Orphan marked B failed while R
was live, seeing the same B status after R fails cannot authorize the old
request. Never upgrade an earlier request or A's query rights. Preserve
ordinary deletion, successful copies and committed Jobs.

**No Namespace (V4-D).** Use Pool → B → R current reads to verify the
original failure, Placement and absence of a Namespace, pending binding
and Job. Perform necessary external cleanup outside the transaction.
Verify ownership and all absences again at final commit. Create no Job.

| Owner and order | Allowed action |
|---|---|
| Leader still owns automatic work | Apply `SharedTenantDeleteAutomatic` before cleanup and at final commit. If isolation wins, stop and return only the still-owned `deleting` B to retained `failed`. Preserve failure, name release and resource records. An Admin seeing automatic work cannot take it over or purge inline. A new request is required after return. |
| Fresh Admin starts from retained failed | Revalidate B-specific authorization and disposition under lock. For an isolated pool with confirmed physical absence, finish the verified metadata cleanup under `SharedTenantDeleteOperator` in one short transaction. Leave no separately committed temporary `deleting` mark. If explicit external cleanup is interrupted, the Leader cannot resume it. After restart require a newly authorized Admin request and recheck ownership. |
| Explicit disposal wins, a conditional update loses, the commit is uncertain or the process restarts | Reread authoritative state. A late Leader cannot restore failed or release resources twice. Never inherit Operator rights after restart. A stale snapshot, `deleting` or a missing Job alone grants no authority. Stop destructive work when proof is incomplete. |

**Q2 · Name release and retry.** For an accepted, verified Clone target,
the winner of a `failed` or `rolled_back` decision clears B's `display_name`
in the same MetaDB transaction as the disposition above, including the
no-Namespace case. Cover post-acceptance readiness failures,
Worker failures and stale scans. The effective name falls back to
B's Tenant ID immediately on commit. Keep R, the A/B association, audit
records and normal resource accounting. If the terminal transaction rolls
back, B keeps its previous name. If commit is uncertain, resolve the
original task first. Never issue a separate rename or let a late failure
clear a successful B's name. A, neighbors and ordinary Restore are unaffected.

| Provider intent | Request and expected result |
|---|---|
| Resolve the original request, including lost responses | Query A/R or replay A/K under §2.3. K still points to B/R after name release. An authorized POST waits if unfinished, returns 200 only for historical ready and 409 `CLONE_FAILED` for confirmed failure. Never issue another key or allocate on replay. |
| Start another copy after confirming `failed` or `rolled_back` | Deliberately use a new UUID. The original user-supplied name is reusable before physical cleanup in either disposition. No need to delete B first. A successful new acceptance has a distinct drive, job and key. |
| Another drive has claimed the name, or capacity or quota is insufficient | Surface the ordinary creation error. Check current rights, eligible Shared capacity, name uniqueness, drive count and applicable storage/file limits. Only the name is released at failure. B may still consume resources and quota. |

For example, send `{"from_published":"A","display_name":"deps-v2"}`
through Admin Create with K. Once R has definitively failed, send the
same body with a fresh UUID K2 for another copy. If still authorized,
GET A/R still shows the original failed task and replay of K still returns
409 `CLONE_FAILED` even if K2 has acquired `deps-v2`. Keep
`display_name` on the Admin API and Go request. The CLI keeps its
existing flags and can generate a new UUID when the operator deliberately
starts a new create.

Reuse the existing effective-name fallback and uniqueness check
(`FS/pkg/meta/meta.go:4702–4722`) and ordinary Shared quota accounting
(`FS/pkg/meta/tidbcloud_free_quota.go:63–94`). Verify both independently
under V3/V4.

### 2.5 C1 implementation points

- **B-CLI.** Keep `cmd/drive9/cli/admin.go:172–245,254–271` and
  `pkg/publishedfs/ids.go:16–105` for flags and correlation. Replace
  the unconditional hint at `admin.go:247–251` and the asynchronous
  creation description at `:867–901`. Explain the synchronous wait,
  same-key recovery and the manual key procedure in §2.2. On timeout
  or loss print K and the A/R query or exact same-key retry guidance to
  stderr. On a sourced `TENANT_STATE_CONFLICT` keep K and direct the
  operator to check A/R without claiming success. Keep stdout usable
  as JSON. Never recommend raising a spending limit or deleting B from
  a message substring
  (`admin_published.go:210–223`, `db.go:324–332`).
- Give `adminCreateTenantFromPublished` a 55-second child context for
  the request and body read. Preserve cancellation and shorter deadlines.
  The shared transport's response-header timeout (`pkg/client/client.go:226`)
  does not bound the body. Keep the common HTTP client, ordinary creation,
  job GET and archive Restore timeouts unchanged. Keep POST out of the
  pacing retry loop (`pkg/client/ratelimit.go:118–127`).
- Replace the sourced 202 check at `pkg/client/admin_tenants.go:198–229`
  with §2.2's 201/200 checks. Decode the sourced response locally so the
  client can distinguish an omitted key from a present empty or null field
  on replay. Preserve `requestIDOnly` on post-send failures. Keep the public
  result type and `omitempty` serialization (`:60–73`). Never return a
  partially decoded key. Use existing Generate (`cmd/drive9/cli/admin_tokens.go:293–316`)
  only after the operator has confirmed revocation.
- Update `cmd/drive9/cli/admin_published.go:52–95,157–205,226–265` for
  §2.1 help, pre-submit warning and precise job versus tenant output.
  In `adminPublishedAPIError` (`:210–223`), select the mount-specific and
  writer-specific guidance by HTTP 409 and exact error code. Preserve
  HTTP status, code and safe reason in the CLI and typed Go error. Use
  `pkg/client/admin_backup.go:196–254` to retain HTTP status, header
  credentials and redirect refusal. Tighten `pkg/client/admin_tenants.go:163–301`
  for exact statuses, IDs, kind and credential checks. Keep the ordinary
  branch at `:135–160` and the archive APIs intact.
- The reviewed FS snapshot compares creators at
  `FS/pkg/server/admin_tenant_clone.go:266–296` and
  `FS/pkg/server/admin_tenant_clone_job.go:50–59`. F3a replaces the split
  acceptance and provisioning at `FS/pkg/server/admin_tenant_clone.go:152–246`
  with §2.4's single commit. F3b owns terminal and stale decisions in
  `FS/pkg/meta/tenant_clone.go` and `FS/pkg/meta/backup_queue.go`. Keep the
  existing automatic versus operator distinction in
  `FS/pkg/meta/db_pool.go:1876–1896`. Use D0 D2–D3 for paired fixtures.
  These changes require no client placement selector, Job API or grant.

## 3. C2a Original drive, new mount and running mount

### 3.1 Startup C applies to every new remote FUSE worker

`pkg/fuse/mount.go:835–858` creates a client, calls `Warm` and then calls
`publishedMountWriteState`. The latter currently falls back to cached active
on a failed fresh read (`pkg/fuse/published_readonly.go:162–185`).
Replace that pair with a bounded startup decision returning the existing
typed mount error. Perform this **before `prepareMountView`**, which can
open the switch journal and process prior operations
(`pkg/fuse/mount_view_unix.go:52,86–128,177–182`).

1. Validate options and construct the worker's client for its original
   principal. Use a fresh `GET /v1/status` with the existing five-second
   budget. FS authenticates then reads the authoritative tenant row and
   derives status and capabilities from it. Failure must not yield cached
   active (`FS/pkg/server/server.go:3465–3488,3530–3541`).
2. Reuse the successful response to initialize the new client's capability
   cache once. Share the existing validation and cache population in
   `pkg/client/client.go:686–716` with the fresh fetch at `:719–745,788–797`.
   Keep `Warm` best effort for other callers. A heartbeat, reconnect or
   refusal always requires a fresh lifecycle read. Never authorize from
   cached lifecycle status. Preserve typed HTTP and transport errors.
3. Apply the table below before opening a journal, moving files, creating
   staging, compacting, binding a writable layer or starting uploads.
   For an admitted mount still validate the remote root and credential
   scope before the normal runtime build. Do not apply this new gate to
   object-store, Vault or WebDAV mounts.

| Observation | Worker decision | Effect on existing data |
|---|---|---|
| `active` | Start with original permissions and explicit `--read-only` ceiling. | Use the same ledger and original recovery ordering when writable. |
| `published` | Record permanent refusal and set effective read-only before constructing the view, mount options and lease. | Serve remote data without opening the historical writeback plane. Retain its files. |
| `publishing`, missing/unrecognized status, unavailable status route, invalid response, timeout, network error, 429 or 5xx | `ExitStartupTransientErr`, worker exit **6**, even for a requested read-only mount | No ready signal, switch journal changes, recovery, rename, quarantine, compaction or upload. |
| Explicit authentication/permission failure, confirmed failed, suspended, deleting or deleted tenant | Retain permanent startup rejection (5). | No writable start. |
| Pending, provisioning or restoring | Preserve retryable unavailability. | Never serve an incomplete target. |
| Migration `read_only` or `migration_state=migrated` | Preserve the migration read fence and existing rejection of a migrated source. Keep `A_READ_ONLY` distinct from `FS_READ_ONLY`. | Do not mark a migration as permanently published. Keep original migration and rollback semantics. |

Keep existing usage and Layer lease busy classifications (2 and 8).
`cmd/drive9/cli/mount.go:734–750,3121–3145` runs a separate migration probe
and may also probe profile capabilities. Count them separately in RP01/RP10.
Only the duplicate FUSE warm/fresh work is eligible for consolidation.

The worker returns `MountExitError` directly through the redaction paths
(`pkg/fuse/mount_exit.go:9–22,100–111`, `mount.go:715–735`,
`cmd/drive9/cli/mount.go:1093–1100`, `cmd/drive9/main.go:464–484`).
The supervisor records 6 and uses its normal backoff, restart window,
circuit breaker and stop token. Each respawn repeats admission, including
after an abnormal exit of a ready worker. Preserve the distinct permanent
failure count and lease recovery. A background launcher can report a
readiness timeout or circuit-open error separately from the worker's code.
Assert both boundaries (`pkg/mountsupervisor/supervisor.go:351–374,394–451,463–519,1052–1074,1110–1141` and `cmd/drive9/cli/mount.go:1315–1358`).
Do not start another retry loop.

An active observation cannot reserve future write permission. A freeze
after successful admission is a running-mount race. FS must still refuse
later writes. Preserve any accepted local work and apply §3.3.

### 3.2 Runtime rebuild and switch ordering

This is the existing Main / Working Layer view switch. A Published FS
binding update uses §4.1 and does not rebuild the workspace.

| Point | Required action | Failure boundary |
|---|---|---|
| Replay and preflight | Honor an existing operation ID, generation and receipt first. For a new writable target check fresh eligibility before acquiring a writable lease or stopping service. Check the explicit recovery path before discarding a revoked target. | A new switch with uncertain eligibility or a temporary freeze returns existing `BUSY` or `PREPARE_FAILED`. Keep the old runtime. Do not erase a pending decision. |
| Before `DecideWithLayerRef` | Refresh outside `pause.atIdle` when necessary. Inside the idle check revalidate refusal epoch, permanent block and the original switch preconditions. | Stop provisional renewal and use `rollbackPreDecision` including pending unbind cleanup. If persistence is uncertain, keep the pause and return `RECOVERING`. |
| After decision, before outgoing `stop` | In `finishPendingLocked` recheck lifecycle admission before stopping the old runtime. Keep Layer lease verification and lifecycle errors separate. | Preserve operation ID, generation, pause and pending receipt. Return `RECOVERING` on transient errors. Do not roll back a committed decision or classify a temporary refusal as target revocation. |
| After stop, before build or retry | Recheck before constructing a writable runtime. Honor `outgoingStopped`, `pendingTarget` and `pendingInstalled` on replay. Never use a stale writable configuration to recover historical data. | Stay in existing recovery while uncertain or freezing. On active continue the same decision. On permanent publication allow only a compatible read-only runtime. A genuinely revoked writable Layer lease follows the existing revoked-target procedure. |
| Initialization through completion | Check the shared refusal state at handoff, including a previously built target. Retain generation fencing, cache invalidation, `Complete` and idle resume. | Never report success before the installed view and durable receipt agree. An old observer cannot reopen a new runtime. |

Implementation anchors are `pkg/fuse/mount_switch_unix.go:407–518,543–614,642–751`,
`mount_switch_finish_unix.go:32–145,150–229,264–296`,
`mount_view_unix.go:329–349` and `mount_runtime.go:54–75,116–121,155–184`.
Use the existing switch and refresh serialization. Keep network and disk
work outside the write-state mutex. Do not wait on a callback while holding
a lock the callback needs.

### 3.3 Running mounts retain their descriptors and durability contracts

These protections cover existing read-only mounts and any running writer
missed by the best-effort check in §2.1. A pre-freeze `PUBLISH_ACTIVE_MOUNT`
does not trigger a local freeze or a recovery transition. Keep reporting
the existing mount mode and renewing the lease without adding a handshake
(`pkg/fuse/mount_lease.go:98–111,160,208,265–273` and
`pkg/client/mount_lease.go:43–73`). A `read_write` registration for D
does not block publishing A.

Keep `mountWriteState`, `originalReadOnly`, the atomic write gate,
`permanent`, `refusalEpoch`, `refreshMu` and the status observer
(`pkg/fuse/published_readonly.go:19–35,93–115,148–156,191–256`).
Refresh after registration, successful heartbeat/re-registration, reconnect
and an explicit 403 `FS_READ_ONLY` (`mount_lease.go:190–214`).
Publish a refusal immediately. Apply an active result only if its request
has not been superseded by a refusal and permanent publication was never
observed. Notify the current runtime outside the state mutex.

| Transition | Foreground | Existing work |
|---|---|---|
| Active → publishing or explicit `FS_READ_ONLY` | Reject new writes, writable opens, creates, truncation, attribute and namespace changes with `EROFS`. Keep reads, open read handles, identity, SSE and lease renewal. | Retain dirty bytes and pending ownership. A refusal alone cannot distinguish temporary and permanent. |
| Refusal → unavailable status | Stay mounted and blocked. | No repeated data submissions while waiting for authoritative status. |
| Active → unavailable status without refusal | Preserve existing ordinary offline behavior. | Keep prior retry, conditional write and conflict rules. |
| Publishing → fresh active | Restore only the mount's original rights. | Resume eligible work under its original generation and base revision. Never blindly overwrite newer content. |
| Publishing → published, then stale active | Permanent refusal wins through runtime rebuilds. | Stop retries of refused work, retain recoverable copies and diagnostics. No cross-drive visibility of local bytes. |

Keep the facade checks in `pkg/fuse/fuse.go:2181,2524,2707,3183,3508,3821,4873`
and the error cause through `pkg/extensions/core/errors.go:35` and
`pkg/fusecomp/httperr/httperr.go:63–67`. Do not broaden all 403s to `EROFS`.

- **Flush, fsync and release.** Preserve lock release, local durable staging
  and handle cleanup at `fuse.go:3889–3984`. Report the first reportable
  failed write boundary. Do not acknowledge a rejected remote commit as
  durable. Release cannot retroactively fail a successful write. Retain a
  recoverable image and identify pending work on drain. Exercise auto,
  interactive, fsync, close-sync, write-sync, O_SYNC and O_DSYNC.
- **Deferred unlink.** On active retry only an owned tombstone after the
  last descriptor closes. Recheck aliases and replacement inodes. On
  published discard refused tombstones and invalidate the parent listing,
  session misses and kernel entry so the remote name is visible again
  (`fuse.go:699–806`). Cover exclusive mode.
  - B1 protects deferred Main deletes from peer replacement. Capture the
    original ResourceID before detaching the name, including the identity
    echoed by create. Never recover it from a later HEAD. Last close, explicit
    drain, namespace flush and rollback use the same serialized conditional
    delete. Only publication refusals qualify for automatic retry on active.
  - Send DELETE with only `kind=file-if-match` and the required
    `X-Dat9-Expected-Resource`. Settle on 200 or 404 `PATH_NOT_FOUND`.
    On 409 `RESOURCE_MISMATCH`, retire only the old intent and invalidate
    the parent and kernel entry. Keep other failures pending, including a
    missing identity, old-server 400, unproven 404/409 and lost responses.
    Never fall back to path-only DELETE. Keep ordinary unlink, local-only
    cleanup, Working Layer and permanent publication behavior unchanged.
  - Plan (60–100 CLI production lines, Medium across both repos): first
    reproduce rollback and active EIO with a peer replacement, then wire
    identity through SDK, Core and extensions, then filter retries and
    invalidate stale negatives. Check same-object cleanup, new occupant
    visibility, stale retries, unsupported servers and concurrent drains.
    B1 distinguishes different resources only. Re-linking the same inode
    under the original name would require a separate dentry identity (B2).
  - The implementation totals 103 CLI production lines. The extra checks
    discard identity from a late legacy stat and return EAGAIN if an open
    extent would otherwise require a path-only sentinel rename. Retry that
    same-name operation after last close. Roll out FS support first.
  - Singapore Linux tests on the candidate used the FUSE facade, Core and
    loopback HTTP. Both peer replacements survived. An ordinary EIO needed
    explicit drain, while a publication refusal resumed on active. The SDK
    replayed the paired server handler responses. This does not establish
    a live kernel mount against the paired server.
- **Background commits.** The current `tenantPublishedReadOnly` collapses
  query failure and temporary states. `CommitQueue.commitOne` and
  `WriteBackUploader.uploadOne` schedule retries, and `WaitIdle` or path
  drains can force delayed entries early. Use the same authoritative
  mount decision for initial dispatch, timed/forced retries and batches.
  Reuse `OnReadOnly`, existing `BeforeUpload` checks, ownership and wakeup
  paths (`writeback.go:872–886,1015–1034`, `exclusive_namespace.go:84–89`).
  Keep temporarily blocked entries pending through the original queue/cache
  owner. A skipped attempt must neither consume a success callback nor
  lose its retry opportunity. Resume only after confirmed active. Preserve
  a terminal refusal without repeated PUTs or successful drain reports.
- **Partial results.** Preserve per-item `code` through
  `pkg/client/client.go:442–447` and `commit_queue.go:1542–1544`.
  A top-level refusal must not fan out into single writes. Settle successful
  items once. Retain only failed work, including a refused chmod after a
  successful content upload. Distinguish ordinary scoped chmod denial.
  Cover `commit_queue.go:609–625,1619–1706,2482–2500,2752–2807,3312–3335`,
  `uploader.go:370–380,860–871,1164–1189,1381–1394` and
  `async_namespace.go:815–847,895–915` in `pkg/extensions/writeback/`.

Before changing retry code, count status and data requests under a sustained
403 followed by 503, with and without WaitPath, WaitIdle and shutdown. Test
the uploader's early return on a failed prerequisite and its synchronous
fallback after stop. Prove that cancellation, replacement and repeated
active observations cannot lose ownership or submit a stale generation.
If the existing hooks cannot preserve ownership, bring the failing trace
to review before introducing a new interface, lock or worker.

### 3.4 Remove the superseded recovery path after protecting switches

| File | Remove | Keep |
|---|---|---|
| `pkg/fuse/published_readonly.go:25–27,43–49,67–97,121–137,162–185,205–214` | `statusUnknown`, accessors, `beforeActive`, hook installation/execution and cached fallback | Original permission ceiling, permanent state, refusal epoch, observer and serialized refresh |
| `pkg/fuse/mount_runtime.go:123–153,204–213,289–318,486,645–669` | `quarantineUnknownStatusWriteState`, directory moves, `deferWritebackRecovery`, gate and deferred callback | `mountRuntimeReadOnly`, original staging recovery and compaction, `OnReadOnly`, current observer |
| `pkg/extensions/writeback/writeback.go:172–177,326–330,1319–1358,2615–2626` | `RecoveryGate`, `ResumeRecovery`, `recoveryPending`, `recoveryMu`, strict resume branch and dispatch bypass | Original `Start` ordering, error handling and ledger/uploader ownership snapshot |
| `pkg/extensions/writeback/exclusive_namespace.go:74,326–329` | Pending-visibility shortcuts specific to deferred recovery | Normal pending probes, including Bind conflict checks |

The sole production call to `ResumeRecovery` is the hook at
`mount_runtime.go:653`. Its mutex does not serialize `Start` or `Stop`.
Delete the hook and lock together. Restore the active startup sequence from
`5b9f0612` (`mount_runtime.go:239–253`, `writeback.go:1301–1340`).
Leave existing `.status-unknown-*` directories untouched. Never merge or
delete them automatically.

**Separate ordinary writeback issues remain open.** Single pending
`.meta` read failures can still be skipped (`pkg/fusecomp/staging/pending_index.go:186–189`).
The cache also skips some reads (`writeback_meta.go:256–269,1450–1462`),
and recovery enqueue failure can be logged without propagation
(`commit_queue.go:508–525,701–718`). Startup C removes the deferred
recovery window. It does not fix these paths or authorize changes to
ordinary WAL replay, fences, corrupt metadata cleanup or queue capacity.

## 4. C2b Consumer bindings and reads

### 4.1 Local binding transaction (D5.2, V6/V8)

```sh
drive9 fs bind --mount /workspace --json A /.deps
drive9 fs binding --mount /workspace --json /.deps
drive9 fs unbind --mount /workspace --json --expected-fs-id A /.deps
```

Bind and query return `{"path":"/.deps","fs_id":"A","read_only":true}`.
Unbind returns `{"path":"/.deps","status":"unbound"}`. JSON mode writes
one object on success. Failures use stderr and a nonzero exit.

1. Resolve the local FUSE mount and validate a canonical absolute path
   relative to its root. Reject root, traversal, overlapping bindings and
   non-Main views. Keep the negotiated `fs-bindings` socket operation,
   `timeout_ms` and optional `fs_binding`. Validate `ok`, operation, mount
   identity and every `fs_bindings` entry against the requested change.
   Reject unknown operations, old sockets, malformed responses and untyped
   or nonempty legacy mappings. Keep the versioned `published_fs` file
   scoped by mount, remote root, endpoint and consumer identity.
2. Check whole-drive access and issue a fresh published-root HEAD for a
   bind, including same-ID probes. Enforce §4.3 even for a synthetic
   root. Release the switch mutex for the probe. Re-read the live mapping
   on return, including sibling updates. A same-ID probe that lost its
   mapping must fail and cannot recreate it. A different ID conflicts.
3. Pause affected paths, drain admitted operations, check outstanding writes,
   deferred deletes and writable aliases, and invalidate kernel entries.
   Recheck at commit. Persist before publishing the map, then retire stale
   paths, parent listings, misses, attributes, byte entries and aliases
   before resuming. On a pre-commit failure keep the old selection. After
   an ambiguous receipt query the live mapping. An old descriptor keeps
   its selected client and version even for its first cold read.
4. Query and unbind need only the local mount. When the expected ID is
   omitted, query first and send that ID on the update. Compare it in the
   mount process. Missing or changed bindings fail. Only explicit unbind
   restores D's original names. Bind B separately.

Reuse `cmd/drive9/cli/fs_binding.go:27–137`, `pkg/mountcontrol/control.go:206–254`,
`pkg/mountstate/fs_bindings.go:28–118`, `pkg/fuse/mount_view_unix.go:86–118`,
`mount_switch_unix.go:71–216`, `published_bindings.go:194–285` and
`binding_cache.go:40–153`. Verify rollback on invalidation and persistence
failure, concurrent unbind during HEAD, mount restart and expired sources.

### 4.2 Read routing and cache ownership

`WithPublishedFS` scopes a consumer client to `G=/v1/published-fs/A/v1/fs`.
Only allowed GET/HEAD and batch POST operations cross this boundary
(`pkg/client/view.go:80–102`, `view_download.go:21–50`). FS checks the
consumer Owner, actual same organization and region, source publication
and operation on each remote request. Original-drive scoped reads retain
their own permission limits. A local binding or permission hint never
authorizes a remote read.

| Path | Reuse and constraints |
|---|---|
| Routing | `pkg/fuse/published_bindings.go:29–189`, `fuse.go:4876–4916`. Match complete path segments, preserve local overlay ownership, project ancestors and shadow D. Deny routed mutations with `EROFS`, including cross-path targets. A failed source read cannot fall through to D. |
| Identity | `inodes.go:228–238,378–407`, `pkg/client/list.go:241–248`. Propagate explicit Published FS identity. Resource IDs are opaque and version-isolated by FS. Hardlinks share identity within a version. Scope caches to the consumer mount/client, selected version and resource, plus revision or local generation as applicable. |
| Lookup and access | `binding_lookup.go:28–113`, `binding_access.go:75–200`, `binding_head_miss.go:81–147`, `binding_overlay.go:32–65`. Recheck inode, epoch and overlay ownership when installing hints. Cache only a proven miss or an absence in a complete authorized directory. |
| Directory | `pkg/client/published_lookup.go:25–95`, `published_small_dir.go:17–135`, `pkg/fuse/binding_small_batch.go:82–160,183–303`. Continue the original first page. Reject cursor loops, repeated names and changed identities. Keep page-four positive checkpoints, a single same-cursor timeout retry, 128 entries/page, eight pages and 2 MiB per bounded walk. A prefix never satisfies a complete listing. |
| Small files | `binding_small_batch.go:305–432`, `pkg/client/published_small_dir.go:140–184`, `pkg/extensions/cache/prefetch_dirs.go:225–228`. Group eligible siblings on demand. Coalesce concurrent reads, filter overlay-owned rows, verify path/order, revision, size and data length before caching, including empty files. Keep ordered duplicate results for protocol batches even when internal candidates are unique. |
| Hot open and first bytes | `binding_hot_open.go:11–75`, `binding_read.go:29–138,163–235`, `pkg/extensions/cache/cache.go:840–889`. Reuse a verified small image or pinned selection. An OPEN range may seed verified bytes, a plan or a redirect. A hot selection alone does not imply cached bytes or a live URL. |
| Resources and cancellation | `mount_runtime.go:672–684`, `binding_extent_read.go:15–20,60–129`, `fuse.go:3759–3781,4185–4191`. Retain the 4096-entry hot-open limit, 8 MiB directory/miss budget, 4 MiB plan window, 1 MiB retained page and 8 MiB aggregate plan budget. Release charges on eviction/close. Keep bounded namespace operations and independently cancellable READs. A cancelled leader must not poison other waiters. |

**Fix ordinary LIST fallback.** The fallback at `published_bindings.go:145–150`
currently sends `/src/runtime?list=1`. FS requires `/src/runtime/?list=1`
for a non-root ordinary list (`FS/pkg/server/published_fs_read.go:331–336`).
Use `pathutil.CanonicalizeDir` only for this published ordinary LIST.
Preserve the exact lookup path and query mode on continuations. Never move
an `after` cursor between modes. Correct the mock at
`binding_large_runtime_test.go:41,106,320`. Cover interruption, budget
exhaustion, a mount without the optimization, and more than 1024 children.

**Bound batch failures.** Check the top-level version first, then check
each item's path and status/code (`pkg/client/client.go:382–417,1189–1307`).
Retain the per-item code where it would otherwise be lost. A partial
success may fall back for the requested unresolved file on the same
version. One global failure must not launch one request per sibling.
Measure repeated opens after 403/503 and eviction before changing grouping.
Do not store authorization failures as path misses.

### 4.3 D4 exchange and real-response fixtures

FS captures the exchanges below on the paired Shared build. CLI replays
the redacted responses against an isolated object endpoint, preserving
status, repeated headers, offsets, relative expiry and raw body boundaries.
Keep the request, selected identity, independent expected bytes or digest,
actual object requests and the position of each fault. Distinguish captured
responses from deliberately corrupted variants. Remove credentials and
signature values from saved artifacts. Use the fixture labels only in acceptance records.

**Availability after isolation (D4, V1-O).** At existing authorization
and final pre-delivery checks, FS verifies A's actual pool, active Shared
Placement and resource mapping. Combine with existing authoritative
metadata reads where possible. Apply to fresh Bind, Exec, remote reads,
signing, each Extent page and refresh even with a hot Backend, synthetic
root or caller cache hints. An authorized request for a still-published A
on an orphaned pool or with unconfirmed availability receives 503
`PUBLISHED_FS_UNAVAILABLE`. Keep hidden 404 for deletion, denial or an
invalid version. Never issue a new URL, usable plan, path-miss proof or
command on an availability failure. No negative caching, MANIFEST skip
or fallback to D. In-flight reads and already issued URLs keep the D4
rules. Local binding queries and conditional unbind still work. Count
availability checks in the RP comparison.

For every gateway 200, 206, 302, successful top-level batch and selected
416, first require exactly one matching `X-Drive9-Published-FS-ID: A`
(`pkg/client/client.go:849–871`, `published_fs.go:12–25`). Object responses
use the selected URL and byte checks without a Drive9 version header.

| Fixture | Request | Result or error | FS decision point | Consumer assertion |
|---|---|---|---|---|
| V6-root/stat | `HEAD G/`, `HEAD G/path`, `GET G/path?stat=1` | 200 with attributes or 403/404/503 | Authorize the actual request and target. | Match A and directory/file identity. Never infer publication from an ID prefix. |
| V1-O | Fresh root HEAD, GET, re-sign or plan continuation after isolation | 503 `PUBLISHED_FS_UNAVAILABLE` for authorized access | Check actual pool and Placement even for a cached Backend and synthetic root. | No new binding, URL, plan, proven miss or fallback. Exercise Exec separately under V8-E. |
| V6-lookup/list | `GET G/dir?list=1&lookup=1&limit=128`, then `after`. Ordinary list uses `G/dir/`. | Entry plus first page, entries and next, or invalid cursor 400 | Check version, consumer, path and mode on every page. | No duplicate first page during continuation. Preserve only verified positives on interruption. |
| V6-batch | `POST G:batch-stat` and `G:batch-read-small` | 200 ordered results or global error | Authorize once per batch. Use a bounded parent/path set for eligible Inline data. | Verify per-item proof, empty and duplicate paths, partial errors and bounded fallback. |
| V6-miss | HEAD/GET of missing file and unavailable version | 404 `PUBLISHED_PATH_NOT_FOUND` vs `PUBLISHED_FS_NOT_FOUND`, or 503 `PUBLISHED_FS_UNAVAILABLE` | Recheck availability before proving absence during deletion. | Only a matching version and unique `X-Drive9-Error-Code: PUBLISHED_PATH_NOT_FOUND` prove a single-path miss. Batch proof requires validated envelope plus matching item code. Otherwise no negative entry or skipped deployment. |
| V11-inline/append | GET and Range | 200/206 bytes, 412 on changed selection | Select the committed file or Append Log interval. | Verify body length and exact interval. Cache a valid first block only. |
| V11-single | GET and Range | 302, Location and `X-FS-URL-Expires-At` | Recheck after signing and before committing headers. | Verify initial URL reuse, bounded fallback on expiry or rejection, the original selection, object Range and credential isolation. |
| V11-plan | `Range: bytes=0-7` and `X-Dat9-Extent-Read-Plan: 1` | 206 `application/json`, extent layout, size 8, blocks and `url_expires_at` | Recheck the entire candidate page before sending. | Fetch the indicated block range from the object endpoint and get exactly `abcdefgh`. |
| V11-raw | Same Extent GET without the plan header, ranged and full | 206/200 `application/octet-stream` with extent layout | Validate each internal page, including sparse layout. | Same eight bytes. The layout header alone cannot select JSON. |
| V11-object/416 | Object GET with Range, out-of-bounds gateway request | Object 206 or valid full 200, expired 403, missing 404. Gateway 416 with `Content-Range: bytes */size` | Gateway selects the resource before reporting its bounds. | Verify legal EOF, exact span and no Drive credentials at the object endpoint. Object absence is never path proof. |
| V12-delete | Delete across Pods before/after final check, after URL delivery, mid-stream or before continuation/refresh | Before final check discard candidates and return version 404 or backend 503. After it an admitted read may complete or fail. | Reject new remote authorization from `deleting`. Each signed page has its own final check. | Exact selected interval or explicit error. No mixed bytes, fake holes, false misses, new authorization or workspace fallback. Local unbind still works. |

### 4.4 R1 · Validate each selected representation

**Selection.** Extend the existing published `readSelection` in
`pkg/client/read_context.go:17–64` with revision and known logical size
when established. Keep the version-bound client, relative path, Resource ID
and strong ETag. Reject missing, ambiguous or inconsistent identifiers.
Compare lookup attributes when available. Keep `If-Match` on continuations
and refreshes. Preserve `If-Range` and 412 behavior. Never append a full
replacement to a previously selected prefix. A changed selection fails.

**Byte integrity.** Use size bound to this selection, actual full-body
Content-Length, Content-Range total, or plan size as appropriate. Reject
contradictions. A caller's unverified hint, a 302 body length, a JSON body
length and a physical Extent object size cannot establish logical file size.
Do not parse ETag internals or add a default HEAD. Without a trusted boundary
do not report whole-file success. Preserve bounded reads and streaming.

- In `transfer.go:1803–1826,1886–1968,2017–2089,2128–2165` reuse
  `validateContentRange` and `cappedBody` (`extent_v2.go:498–518`).
  A limit alone cannot detect early EOF. For a requested 0–7, a 206 of
  0–3/8 must fail even with four well-formed bytes. A general SDK read may
  end at a verified EOF such as 0–3/4. A pinned in-file range must fill
  its known span. Check truncated chunked streams as well as fixed lengths.
- A 200 ignoring Range can be sliced only after validating the full
  representation and requested bounds. Accept a selected 416 as EOF only
  when the total and offset prove it, including the empty-file OPEN case.
  A 416 inside a known interval fails. Do not turn a malformed first
  response into a usable cache seed or switch to another representation.

**Single.** Reuse the redirect validator and scrubbed HTTP transport in
`view_download.go:97–147` and `pkg/viewprotocol/redirect.go:326–408,509`.
Send only required read headers to the validated object target. No bearer,
actor, cookies, control-plane credentials or Layer fence. Honor actual UTC
RFC3339 expiry with the existing five-second margin. Use the earliest
signature expiry for a plan. Never hard-code the former Layer TTL.
Keep main's behavior in `pkg/fuse/binding_extent_read.go:137–151`.
Reuse the initial signed URL while valid. On expiry or a qualifying
object rejection, fall back through the pinned read with the original
version, Resource ID, revision and strong ETag. Preserve If-Match, size
and exact-range checks, bounded reauthorization and deletion handling.
Keep network I/O outside `viewMu`.

Only storing the replacement Single URL for subsequent reads is deferred
to [drive9 #1200](https://github.com/mem9-ai/drive9/issues/1200).
Phase 1 adds no shared replacement cache or Go API change for this.
Extent plan refresh, initial Single reuse and performance parity remain
required.

**Extent.** Check opt-in, status, media type, layout and selection before
decoding. A plan request answered with raw extent bytes is a protocol
failure. Do not add compatibility with the unshipped proxy behavior.
Validate the contiguous requested window, positive lengths, bounded object
offset arithmetic, allowed URLs and advancing `next_offset` at the exact
first uncovered byte. Pin logical size and revision across pages and
refreshes. An 8-byte first page followed by a 6-byte total must fail even
if each page separately tiles its window. A preallocated tail cannot prove
delivery. Only explicit zero segments can create holes. A refreshed data
range cannot become a hole. Validate object ranges against physical offsets.

Preserve the page cache and first-range seed, per-handle concurrent FUSE
READs and SDK parallel block download. An individual FUSE read can process
blocks sequentially. Coalescing a plan request does not promise coalescing
all object GETs. Check `read_context.go:108–196,205–279`,
`extent_v2.go:161–257,295–421,454–518,1687–1765` and
`pkg/fuse/binding_extent_read.go:60–197`.

**F4 dependency.** The reviewed server still selects `StreamOnly`, bypasses
the plan, proxies Single and keys sibling batching on `PublishedRoot`
(`FS/pkg/server/server.go:3740,3787–3789,3929–3939,5129–5135`). It also
registers `leasePublishedRead` (`FS/pkg/server/published_fs_auth.go:164`).
S1–S3 must land together. Keep backend references, P2, archive, write and
maintenance protections. Ordinary reads require no DB read lease, grace
period or instant revocation of already issued URLs or local bytes. FS must
distinguish genuine holes from Shared cleanup removing `extent_chunks`
before the inode, including raw internal pagination. A client cannot deduce
that difference from an otherwise valid zero segment. S4 must batch actual
Shared data SQL. S5 is measurement-driven and cannot cache authorization
across requests.

### 4.5 Workspace root GetAttr for a bound Main mount

Eliminate D root HEAD requests for ordinary kernel stat of the real Main
root while a Published FS is bound. The target is zero D root HEADs and
zero new published requests for each warm tmux control command. Estimate
6–15 production Net LoC (Trivial), with tests and measurements separate.

A nonempty binding map is admitted only on Main with verified whole-drive
credentials. In the ancestor route after overlay handling and before Core,
require remote root and local path /, inode 1 and a plain kernel GetAttr
without a handle. Return the workspace synthetic directory (0755 fallback,
no explicit mode, epoch mtime, nlink 2, zero size, no identity). Leave owner,
local chown and time overrides, mode rollback, projection bookkeeping, view
admission and zero kernel root TTL to the existing facade.

This answer conveys no access rights. Key revocation may be noticed later
without this HEAD, as for ordinary cached reads. Keep remote authorization,
known 401/403 handling, binding checks, root probes and restore admission.
Preserve all other operations, including internal stat probes, submounts,
Layer, unbound roots and other ancestors. No new cache, protocol, server,
Guest or MANIFEST change.

## 5. E1 Exec and AgentCore (D6)

```sh
drive9 exec --sandbox agentcore --deps A -- tmux -V
```

The existing synchronous Go and JS clients send the same request shape
as the CLI. The server also accepts this shape at its async endpoint.

```json
{"sandbox":"agentcore","argv":["tmux","-V"],"workspace":{"root":"/","deps_fs_id":"A"}}
```

Keep `cmd/drive9/cli/exec.go:163–165,279–288,434–451,503–505`,
`pkg/client/runtime.go:40–62,184–192` and
`clients/drive9-js/src/runtime.ts:164–184,264–286`. Omission preserves
normal provider selection. Validate explicit empty, null, array, duplicate
or old `deps_layer_id` input at the applicable CLI, SDK and server boundaries.
Reject explicit or inherited non-Main workspaces before local upload or
submission. Use Go `DepsFSID` and JS `deps_fs_id`. FS independently
requires D's Owner and the selected AgentCore provider, bypasses lightweight
execution with dependencies and fixes the bind at `/workspace/.deps` even
when the working root changes.

| Real fixture | Request / stage | Server result and check | Consumer assertion |
|---|---|---|---|
| V8-admit | New `POST /v1/runtime/exec` or `/v1/runtime/executions` | Check the version, actual pool and Placement before admission and allocation. Hidden or invalid version gives 404 `PUBLISHED_FS_NOT_FOUND`. Isolation or failed availability checks give 503 `PUBLISHED_FS_UNAVAILABLE`. Wrong provider gives 400 `invalid_request` with `deps_fs_id unsupported`. | Verify no sandbox, new task or command on refusal. Keep version 404 distinct from an ordinary missing Exec endpoint. Classify 5xx under V8-E. |
| V8-E | New start carrying `workspace.deps_fs_id` before any stream or acceptance receipt | Trusted Drive9 HTTP 503 with `{"code":"PUBLISHED_FS_UNAVAILABLE","error":"published filesystem unavailable"}` | Return a start rejection with the actual code and safe reason. Submit once. |
| V8-E control | Same request forwarded by a gateway | Gateway 503 with `{"code":"upstream_error","error":"service unavailable"}` | Preserve outcome unknown. Never infer that the command did not run or submit again. |
| V8-replay | Existing async idempotency key | Include version in persisted request, replay comparison, audit and session isolation. | Same request cannot execute twice. A changed version cannot reuse a prior result. Exercise FS HTTP directly. |
| V9-prepare | Guest `prepare` with top-level `deps_fs_id` | Reauthorize, mount D, run D5.2 bind and check exact path, ID and `read_only=true`. Confirm `execution_id` on both success and failure. A deployment error carries only a safe reason, optional positive line and bounded path. | Only successful binding and deployment can acknowledge `mounted=true`. Never pass A's credential. Abort on malformed or conflicting receipt. |
| V9-stream | Failure after sync stream establishment | Emit the existing terminal NDJSON error frame with `error_code=start_failed` and safe `message` for Prepare failure. | Preserve the line and reason in Go, JS and nonzero CLI output. A broken stream without a terminal result retains unknown-outcome semantics. |
| V9-job | Failure after async acceptance | Original job failure response with `process_state=not_started` and `error.code` / `error.message` for Prepare failure | Verify by querying the FS job. No new client submission or query API. |
| V9-manifest | Valid, absent, empty, dangling, unreadable or malformed MANIFEST | Only proven absence permits skipping deployment. An empty valid manifest deploys no entries. For the invalid third line return a bounded reason and line 3. | Check both failure forms and an independent command marker. Failed Prepare must leave the marker absent. |

**Go and JS start failures (D6, V8-E).** Preserve whether the submitted
workspace selected a dependency. Pass that fact from the Go call at
`pkg/client/runtime.go:263–275` to `runtimeHTTPStartError`
(`:448–475`). In JS use the submitted selection in `exec`
(`clients/drive9-js/src/runtime.ts:164–201`). Decode a bounded error
body once using `readRuntimeHTTPError` (Go `:577–598`) or
`readRuntimeError` (JS `:546–559`). Check the structured version 404
before falling back to the existing runtime-disabled result.

For HTTP 503, check the following before generic 5xx handling. Return
`RuntimeStartError` only for a new dependency start with a complete,
trusted Drive9 response before acceptance. For this classification only,
require valid UTF-8 in the original bounded bytes and exact lowercase
JSON field names `code` and `error`. Require `code` equal to
`PUBLISHED_FS_UNAVAILABLE` and a nonempty string `error`. Preserve the
code and safe reason without matching the message text. Never confirm
rejection from case-insensitive field matching, replacement of invalid
bytes or synthesized fallback text. If any check fails, keep the outcome
unknown and do not resubmit.
The CLI reports the safe reason and exits nonzero via
`cmd/drive9/cli/exec.go:386–403`.

Keep the existing unknown-outcome result for a gateway 5xx, bare status,
untrusted, malformed, incomplete, truncated or oversized 503 body,
missing fields, disconnect or no reliable response. Ordinary Exec
without dependencies keeps its existing 5xx behavior. Never automatically
resubmit either class. Keep capabilities, cancellation and busy handling
unchanged. After acceptance use the existing stream or job protocol.

For a failed Prepare, replay both a sync terminal frame and an async
job result carrying `MANIFEST line 3: source not found "bin/tmux"`.
Verify the Guest uses `source|operation|directory`, `symlink` and
`symlink-last`, counts comments and blank lines, confines targets to
the application user's HOME, sets PATH and LD_LIBRARY_PATH and never
executes a deployment script from A. Reuse must not leak a previous
binding, link or environment. Test A → A → B → no deps → A.

## 6. X1 Retirement and ordinary paths

Keep the removal of `fs layer publish`, its bind/query/unbind commands,
old tool mount flags, hidden control operation, published-layer routes,
headers and Exec field. Reject stale state and old socket responses.
Never translate an old Layer ID into a version. Use current Tenant IDs
and opaque Resource IDs in positive fixtures, and real legacy selections
as negative cases. Test exact path boundaries, aliases, hardlinks, missing
ancestors, local overlays, xattrs, mutations, failed persistence and
unrelated workspace traffic.

Review CLI help, README, SDK examples, parity documentation and simulator
coverage together at implementation time. The current `tests/cases/drive9/cli/cli.t:226–242`
checks help and rejection only. Preserve ordinary Main, Layer
create/mount/fork/merge/delete, shared snapshot protection, Backup/Restore,
anonymous creation and context selection. Integrate Drive9 #1197's
retention and deletion confirmation behavior when separately authorized.
FS owns the inventory and safe disposition of old publishing records,
snapshot pins and references. No automatic cleanup of legacy client files
or server schema changes are part of this specification.

## 7. Revised implementation plan

The scope below counts production lines added or modified once against the
reviewed working tree. Exclude tests, fixtures, generated code, boilerplate,
documentation, pure removals, server work, FS #591/#593/#596 and separate
ordinary writeback fixes. The earlier roughly 1,470-line implementation
includes ports and rearrangements. Do not add it to these increments.

| Order and owner | Implementation scope | Measured production Net LoC | Independent exit criterion |
|---|---|---:|---|
| R0 · C2b / F4 | Freeze both builds and save real exchanges. Preserve the old failed 8-byte replay and per-file query trace. | 0 | Prove the Layer control can bind, batch, read directly and run Exec. Demonstrate candidate failures before fixes. |
| R1 · C2b | Apply §4.4 selection and stream checks across OPEN, SDK, object reads, page continuation, parallel downloads and safe same-selection fallback. Pair with F4 S1–S3. | 164 | RP06, V11 real-response replay plus V12 deletion races, including negative variants. No raw-byte compatibility path for a requested plan. |
| R2 · C2b | Fix the ordinary LIST boundary, item error propagation and measured batch retry amplification. Pair with S4. | 20 | V6 and RP02–RP05. Complete listing or explicit failure, bounded fallback, set-based Shared SQL. |
| C2a-1 | Implement §3.1 startup classification and capability initialization. | 33 | V7 new process and supervised restart with unchanged ledger on denial. |
| C2a-2 | Protect new switches and decided recovery at the §3.2 boundaries. | 41 | V7/V8 interleavings, idempotent receipt replay and valid lease ownership. |
| C2a-3 | Remove §3.4 quarantine and delayed recovery. Restore normal startup and pending probes. | 6 | No deferred machinery or new quarantine. Original active recovery and pending Bind conflict tests pass. |
| R5 · C2a | Fix refused foreground/background handoff, delayed and forced retries, partial batch and mode error propagation. | 173 | V7 preserves reads and data through refusal, outages, rollback and permanent publication. |
| R7 · C1 | Tighten source/target/status checks, publish help and warning. Distinguish mount and writer conflicts and explain same-name retries. Pair with F3a/F3b. | 42 | V1–V5, V1-M, V1-O and V4-D. Verify current permissions, both-deleted 404, placed waiting targets and replay before and after a deliberate same-name retry. |
| B-CLI · C1 | Go sourced response validation and CLI deadline, output and recovery guidance. Pair with B-FS. | 59 | V3-B and U4. Reject sourced 202, verify original 201 and ready replay 200, state conflict versus task failure, timeout recovery and key replacement. |
| R8 · E1 | Decode bounded start errors in Go and JS. Recognize only the trusted dependency 503 before generic 5xx. Check CLI output and async HTTP fixtures. | 29 | V8, V8-E and V9. Verify provider, rejection versus unknown outcome, one submission and no command after failed Prepare. |
| R9 · X1 | Retire any remaining reachable legacy behavior and reconcile help/examples. | 0 | V10, U1–U7 and V13 with independent records. |
| **Pre-X1 checkpoint** | **Large** | **567** | **All applicable gates below** |
| X1 client cleanup | Use FS identities in routing and caches. Remove test-only mount seeding, the unused refresh branch and the unshipped cached-status accessor. | 196 incremental | V7, V10, V11 and U7 client checks in the [verification record](published-fs-phase1-validation.md). |
| **Through client X1** | **Large** | **763** | **Joint gates remain separate** |

**X1 scope audit.** The cleanup touched 199 production code lines against
the preceding snapshot. Comparing the seven overlapping files against
their original pre-edit contents removes three double counts. Physical
production source shrank by 38 lines after pairing the routing file rename.
The earlier zero covered the retirement scan. This pass includes the
requested internal and fixture naming cleanup. It retains the binding
commit checks, rejects stale state, and preserves Working Layer routing,
read optimization and writeback. No new public interface or protocol.
The following accounting table is historical.

**Full client checkpoint (2026-12-20).** Compare each of 23 production
files with its own pre-edit contents, including earlier uncommitted work
on `5b9f0612`. Count added and changed code once per file. Of 595 added
or modified lines, 567 remain after excluding blanks and comment-only
lines. The earlier 540 plus 27 Extent safety lines gives the same total.
R1 and R2 account for 184. C2a-1 through C2a-3 account for 80. R7 and
B-CLI share files and contribute 101 in implementation order.

| Checkpoint scope | Basis | Production Net LoC |
|---|---|---:|
| CLI, FUSE and SDK (Large) | Measured at this checkpoint | 567 |
| FS (Large) | Plan retained | 915–1,640 |
| **Combined (Large)** | **Measured client plus planned FS** | **1,482–2,207** |

This mixed figure includes work already written. It excludes subsequent
defect fixes and #1200. It gives neither a remaining-work commitment nor a
final upper bound. Record any later deltas separately. Acceptance still
requires the verification in §§8–9.

**Scope audit.** Growth above the original client ceiling of 420 moves
the client from Medium to Large. R5 rose from 45–85 to 173. Of those,
49 cover shared refusal checks, 40 the commit queue, 70 the uploader and
14 worker wiring, namespace and batch results. Initial, forced and timed
dispatch must all preserve refused data. Also cover partial success,
shutdown, and refused chmod after successful upload. C2a-2 rose from
10–25 to 41 for checks before decision, stop, rebuild and handoff.
Both exceed 1.5 times their original upper bounds. B-CLI and R7 together
exceed 92 by 9 for response validation and recovery guidance. Keep
the original state, authority and recovery requirements and the separate
ordinary writeback exclusions. No new lock, task or recovery loop.

**Historical R1-only estimate** (Implementation Plan §2.3). The table
below replaced only R1 with its measured value while retaining estimates
for every other unit. The full checkpoint above supersedes these totals.

| Scope | Calculation | Production Net LoC |
|---|---|---:|
| R1 and R2 | 164 measured plus 12–28 estimated | 176–192 |
| CLI, FUSE and SDK (Medium) | Replace 65–110 with 164 in 220–420 | 319–474 |
| FS (Large) | Unchanged | 915–1,640 |
| **Both repositories (Large)** | **FS plus client** | **1,234–2,114** |

R1 totals **164**. The intermediate 137 comprised `read_context.go` 56,
`transfer.go` 58 and `extent_v2.go` 23. A further 27 lines in
`extent_v2.go` (6) and `binding_extent_read.go` (21) protect data
slices against substitution with holes and bound reauthorization when
a refreshed Extent splits. The 54 lines above the original upper bound
cover the approved read integrity and retry checks. The 35–55 line
proposal for #1200 was never separately budgeted and contributed zero
implemented lines. No deduction applies.

**Historical adjustment after option B.** The four earlier decisions
added 61–117 lines (Small–Medium). The following two tables explain that
earlier baseline. Do not add these increments again.

| Production Net LoC | Including option B | Four decisions | Prior subtotal |
|---|---:|---:|---:|
| FS (Large) | 860–1,535 | 55–105 | 915–1,640 |
| CLI, FUSE and SDK (Medium) | 214–408 | 6–12 | 220–420 |
| **Both repositories (Large)** | **1,074–1,943** | **61–117** | **1,135–2,060** |

| Unit | Increment | Work and verification |
|---|---:|---|
| FS F2 / F4 | 35–65 | F2 20–40 for both Orphan state sets, first-freeze pool checks and outcome handling. F4 15–25 for remote availability checks. Reuse F3a source eligibility. V1-O, V6, V8, V12 and U2. |
| FS F3b | 20–40 | Retained B DELETE entry and transaction checks 12–25, no-Namespace ownership and restart 8–15. F3b moves from 185–335 to **205–375**. V4-D and U5. |
| CLI R8 / E1 | 6–12 | Go and JS each add 3–6 for the dependency and trusted error checks. V8-E and U3. Already included in R8 above. |

**Scope review.** R8 grows from 8–18 to 14–30, exceeding 1.5 times
its prior estimate. Only the two SDK checks are incremental.
Reuse the bounded decoders, 404 handling and error presentation. No new
API, general retry behavior, schema, lock type or recovery loop. Exclude
deployment configuration. Count each change once. The baseline includes
B-FS (Restore polling 10–20, handler 35–60, lock release and credential
delivery 10–20, same-key wait 20–35 and errors/OpenAPI 10–20), B-CLI,
F3a/F3b, W1/W2 and the #511 quota integration.

Before option B, the pool review raised F3a from 130–210 to 145–235
(+15–25 for acceptance and Start) and F3b from 100–185 to 185–335
(+85–150 for Admin DELETE/PATCH, ordering, accounting and stale scans).
That earlier F3b increase also exceeded 1.5 times its baseline. Both
units remain Medium after this revision.
FS #596 owns ordinary delete-job claim protection (35–65 separately).
V4 still requires integrated takeover evidence with #596. R7 already counts N1's
4–7 client lines and the Q2 guidance. Count the mount check and its
OpenAPI only in F2. Keep B3 on FS and FUSE/WebDAV leases unchanged.
Exclude independent #591/#593, ordinary writeback
fixes, tests and generated code. Count approximately 110 startup C
removals separately. Re-estimate per actual diff. Review scope again if a
unit exceeds 1.5 times its baseline or changes class. Bring new interfaces,
locks, persistent contracts or workers back to design review.

R1/R2 and C2a may proceed independently once authorized. Protect runtime
rebuilds before removing old hooks. S1–S3 form one server delivery unit.
Require real-response replay before closing direct reads. For each step
capture the failing input, expected behavior, actual diff, applicable
format/lint and focused test results, then review correctness and scope.
Keep ordinary paths in the comparison. Run non-mount Go and JS checks
before Linux FUSE and AgentCore validation. Do not run FUSE on macOS.

### 7.1 Prior finding disposition

| Finding | Disposition and evidence needed |
|---|---|
| B01, B02, B08 | Separate, unresolved ordinary pending-index reads, write-cache reads and recovery queue capacity. See §3.4. Removing the deferred path does not close them. |
| B03 | R2 fixes the ordinary directory slash mismatch. Require actual FS routing. |
| B04 | F4 S3 and R1. Prior replay observed extent bytes decoded as JSON. Require the real plan and raw representations. |
| B05, B06 | R1. The short Range and changing page-size examples are static counterexamples to turn into regression cases. |
| B07 | R5. Count actual data retries under failed status requests, including forced dispatch. |
| B09 | Startup C removes the hook race. Keep switch/stop and stale-response interleavings as V7 gates. |
| B10 | Removing the visibility bypass eliminates the proposed delay window. Verify pending writes and aliases still reject first Bind. |
| B11 | R8. Go and JS currently classify the 404 before decoding its cause. Verify version 404 and V8-E separately. |

### 7.2 Workspace SSE resets and Published FS reuse

**Objective.** Keep verified immutable A data warm across D stream resets,
loss and catch-up, while preserving ordinary workspace invalidation. Estimate
125–195 production Net LoC (Medium), excluding tests and diagnosis.
Measured 63 (Small) against that dirty baseline. The implementation reuses
the existing event bus, view lock, client checks, memory LRU and kernel
notifications. See the [Linux results](published-fs-phase1-validation.md). The
baseline is bb0596bd with the eight-file inode fix (binary diff SHA-256
3c24ec8a52691639fa5a7261bd4cb28fdbd916c19878c802ab6e8d2eca3e67a2).

1. Mark only workspace SSE checkout and unverified events. Keep every
   reset reason, verification order, ordinary read and namespace fences,
   writeback and kernel notifications. An authorization rejection invalidates
   the full view. Unmarked checkout, replacement credentials or runtime,
   binding retirement and overlay takeover retain their full invalidations.
2. Separate immutable cache lifetime from the workspace operation generation.
   Keep existing locks, LRU and memory accounting. Key bytes by explicit FS
   identity and revision within the consumer context. Retain source attrs,
   open selections, raw directory pages, proven misses and batch bytes.
   Re-run overlay and permission checks. Discard merged directory snapshots
   on checkout and never reuse D parent or projection state as A evidence.
3. Under the existing view lock, check binding client, path epochs, generation
   and inode before publishing results. A stale callback cannot seed another
   version. Existing FDs keep their selection. Do not extend signatures or
   convert refusal, deletion or isolation to missing paths. No server, wire,
   kernel, wait-before-bind, new cache, lock or worker changes.
4. Validate first with controlled early and delayed initial sync on the
   baseline, then repeat with the candidate, other reasons and reconnect.
   Record HTTP and object requests plus second and third Go timings. Warm
   complete data should require zero remote reads. Eviction and uncached
   ranges must fetch normally. Repeat without probes. Exercise same-ID
   A/B/D, hardlinks, concurrent fills, stale FDs, parent and overlay changes,
   recovery, authorization and budget under Linux tests and race detection.

### 7.3 Workspace root implementation and verification

1. Freeze CLI 397b51ac as the control. Check the default coding-agent
   overlay path and the server root wire attributes. Test positive and
   excluded requests against the original code.
2. Special-case only the ancestor GetAttr in §4.5. Keep existing binding
   snapshots and kernel reply fences. Check first and warm reads, metadata,
   auth errors, SSE reset, bind/rebind/unbind, view switch and delayed
   callbacks. Run targeted Linux tests, race detector, formatting and lint.
3. Compare equal Linux FUSE mounts and tmux workloads, logging output,
   request paths, statuses and per-command latency after sleep. Report
   p50/p95 and actual request counts separately from historical AgentCore.
   Document any fixture differences and remaining validation gaps.

## 8. Joint acceptance and release evidence

### 8.1 Requirements and independent oracles

| Scenario | Product coverage | D0 vectors | Evidence required |
|---|---|---|---|
| U1 · Publish | A1, A4 | V1, V1-M, V7 | Finish all writes, flush and unmount all writable mounts. Keep a read-only mount and open read fd. Compare pre/post IDs, placement, prefix, count, usage and committed tree. Reject non-Shared Live and Fork before side effects. Verify Owner/Scoped reads, heartbeat, idempotence and restart. |
| U2 · Failure and races | A2, A3 | V1, V1-M, V1-O, V1-B3, V2, V7 | Separate mount rejection from confirmed writer rollback and isolation. Cover both Orphan orders, registration races, writers, maintenance, uploads, migration, deletion, repeated publish, lock loss, recovery and lost acknowledgment. Verify no late changes. |
| U3 · Consume | A5, A8, A9, A13 | V1-O, V6, V8, V8-E, V9, V11, V12, V13 | Same-org/region success. Check post-isolation refusal, dependency start versus unknown outcome, cross-org, cross-region, unknown ownership, wrong headers, expired URLs and partial batches. Verify actual object requests and local unbind on deletion. |
| U4 · Upgrade | A6, A7, A9 | V1-O, V3, V3-B, V5, V8, V13 | On same and different physical Shared DBs observe B, R and Placement together at first visibility. After 201 verify R ready by ID. Separately recover by K after timeout. Compare contents, metadata, links, credentials, quota, billing and encryption independently. Edit B, finish writes, flush and unmount its writable mounts before publishing B. Switch D to B and roll back to A. Verify independence. |
| U5 · Failure disposition | A7, A8, A12 | V3, V3-B, V4, V4-D, V12 | Verify atomic acceptance and P2. Distinguish an ended HTTP wait from confirmed failure. Race isolation against Job handoff or no-Namespace completion. Deny retained B data-plane DELETE. Verify fresh Admin and Leader ordering, restart, Q2 reuse, quota, revocation and co-tenant survival. |
| U6 · History | A11, A12 | V2, V5, V10 | Restore-first blocks Publish including pending. Freeze-first blocks new Backup and historical Restore. Use different v1 archive and v2 Main. Reject during deletion. After deletion restore only a valid v1 archive to a new ID. Reject expired v1 and Clone of deleted v2. |
| U7 · Regression | A7, A10, A12, A13 | V3, V3-B, V10, V13 | Ordinary and anonymous creation, archive digest checks, old Worker exclusion, no Clone archive lookup, Main and Working Layer, old protocol retirement and resource inventory. Measure Publish success, mount conflict and busy rejection separately from end-to-end sourced POST and Worker queue, provisioning, metadata, object and verification times. |

**V1-M · Mount admission.** Use a Shared Live A with no unrelated conflict.
Record the tenant state, matching lease query count, freeze and rollback
notifications, subsequent Write Lease check count and raw HTTP code.
Capture CLI stderr, JSON stdout and the Go status error for the same cases.

| Controlled case | Independent pass condition |
|---|---|
| Registered, unexpired `read_write` on A, separately Main and Working Layer, including an idle mount | One mount query, 409 `PUBLISH_ACTIVE_MOUNT`, still `active`. No freeze, notification, thaw or post-freeze check. CLI exits nonzero with manual unmount guidance and sends one Publish request. |
| Flush and unmount all writers, then confirm release or expiry and retry manually | A can publish with no other blocker. Keep a read-only fd open and verify continued reads and heartbeats. |
| Only `read_only`, an expired row, expiry equal to check time or another tenant's writable row | No mount conflict. Verify each independently and publish when otherwise eligible. |
| Mount lookup fails on active A | 503 `PUBLISH_UNAVAILABLE` before freeze. No status transition or notification. |
| Already published A with a matching row or a failing lookup stub | Idempotent 200 with original identity. Zero mount queries and no new freeze. |
| Unreported writer, expired but live writer, or registration after the admission check | Registration may be missed. Do not require it to block publication. After success verify new writes are refused, old reads and heartbeats continue, and dirty bytes remain recoverable per V7. |
| No matching mount, effective Write Lease held on another Pod | Commit `publishing`, check writers once, confirm rollback, return 409 `PUBLISH_BUSY` before releasing the writer. No mount-conflict advice. Unknown rollback yields 503. |

Extend the existing CLI and Go contract cases
(`cmd/drive9/cli/admin_published_test.go:191–266`,
`pkg/client/admin_published_test.go:20–71`). Check warning order, no
interactive prompt, no automatic retries, no lease deletion and no
credential leakage. For V1-B3 keep the mount gate clear so the tests
reach the actual writer checks.

**V1-O · Publication and isolation.** Use independent reads of A,
Placement, Pool, capacity, cache eviction and notifications. Verify the
actual transaction order across Pods with a healthy pool as control.

1. Isolate before Tx1, between Tx1 and Tx2, and before abort or Leader
   recovery, including session loss. Check both Orphan state sets,
   failed A, no revival, confirmed 409 versus uncertain 503 and absence
   of a false busy rollback. Reverse the order with abort or recovery
   first. Check later isolation leaves failed and the old owner loses.
2. Commit Tx2 first. Isolate, repeat Publish and verify the same 200
   identity. Probe a cached Backend, synthetic root, fresh Bind, remote
   GET, signing, Extent continuation and refresh, and new Exec across
   Pods. For authorized calls require §4.3's 503 with no new authorization,
   negative entry or execution. Repeat with availability lookup faults.
   Preserve hidden 404 and admitted reads. Check new Clone acceptance
   and Start are blocked and accepted R remains queryable under B1.
3. Exercise a full readable source, changed mapping and a healthy pool.
   Verify no new Cloud probe, cross-transaction pool lock, ordinary write
   SQL or regression in the RP controls.

**V1-B3 requires integration evidence.** The shared design records a
Shared MCP PUT that resumed after publication at simulated lease ages
36 and 61 minutes. HTTP admission timing is a separate audit finding.
Local FS main `5d06f86c` includes `36a5e446` (#592 for #591, lightweight
execution) and `5d06f86c` (#595 for #593, HTTP/MCP deadlines). Neither
is in the reviewed FS branch baseline `45e127d5`. M1 must integrate
them and record the effective revisions in the tested F2 build. For #591
exercise two mutations in one lightweight execution with publication
between them. The later mutation must fail. Only actual writes acquire
the lease, once for WRITE_COMMIT, with no extra lease for buffering, idle
time, reads or remote Sandbox execution.

For #593 require the ordinary HTTP and MCP child write deadline to start
before admission and retain an earlier parent deadline. Compare an
admitted, still-live write against an actually expired write. Cover ages
34, 36 and 61 minutes around the current 30-minute write budget, cleanup
after 35 minutes and 60-minute expiry. In timeout cases expire the
operation **before** advancing lease age. After successful publication
release the paused operation and independently reread directory entries,
content and revision. Lease age, cancellation and client errors alone
cannot prove that commit has stopped. Include delayed admission, early
cancellation, Worker and maintenance writes, upload completion, recursive
deletion and uncertain commits. Preserve Migration drain behavior.
Issue closure alone cannot close F2.

**V3 · P3-1 acceptance and replay.** Pair CLI/Go exchanges with the
following FS transaction evidence. Use independent reads at commit
boundaries. The eventual HTTP response alone cannot prove atomicity.

1. Exercise same and different physical Shared DBs, ready and eligible
   waiting pools, prewarmed physical capacity, mixed inventory, Emergency
   limits and exhaustion. Verify no precreated tenant claim or dedicated
   fallback. Reject a waiting pool without the required cluster ID.
2. Fail preparation, then inject faults at capacity, B, registry, Placement,
   quota, `fts_only`, Owner Key, R, notification and before commit. Compare
   all B-specific records and counts with the starting snapshot. Require
   all or none. Account for Pool-owned preparation independently.
   Crash immediately after commit and lose a commit reply separately.
   Pause claim to observe one placed B, one pending R and one capacity
   charge at first visibility. Recover the same association through K. Test direct
   and batch activation without early access.
3. Race the same K across pools and at the last quota slot, including name
   or capacity conflicts before the duplicate task is seen. Require one
   target, task, credential and charge. Let source deletion win before
   commit and verify rollback. After commit require 409 `CLONE_IN_PROGRESS`
   when deleting A from pending through all running phases.
4. Verify one lock for a shared pool and ascending DB IDs for opposing
   cross-DB attempts. Use a full readable source. Change a mapping, then
   isolate only A's pool before acceptance and separately before Start
   with an open backend. Require rollback before acceptance or no copy
   after acceptance if isolation wins. Check B's own disposition under
   P3-2. If Start wins first, require post-Start write evidence.
5. Run GET and same-key POST for all four A/B combinations in §2.3 with
   another authorized admin, a revoked creator, wrong project or org, and
   a failed authorization lookup. Count jobs, credentials and allocations
   before and after each request, including 404s. Require a key-free
   200 replay only for historical ready, even if B has since been deleted.
   Confirmed failure returns 409 while visible. Regress ordinary create
   and archive Restore separately.

**V3-B · Synchronous create and delivery.** Pair real FS responses with
Go and CLI assertions. Update the positive sourced-create samples in
`pkg/client/admin_published_test.go:72–145,196–209` and
`cmd/drive9/cli/admin_published_test.go:46–133`. Keep ordinary creation
and malformed response controls. Save only redacted fixtures.

| Boundary | Required observation |
|---|---|
| Fast and delayed activation | Observe internal pending, provisioning and restoring with Placement. No premature response. Require exactly one original 201 with active B, matching R ready and a key. Reject sourced 202, non-active 201, wrong IDs, missing credentials and credentials on replay. Ordinary creation can still return 202. |
| Concurrent same K, including another Pod | Hold R live across requests. Each authorized POST waits independently, with no admission locks or connection held between reads. Measure immediate then 500 ms reads. Require one B/R, charge and credential. Ready replays return 200 without a key. Revoke access while waiting and verify a hidden 404 before disclosure. |
| Conflict after an initial K miss | Pause one caller after its miss. Let the other finish the same K and delete A. Separately race source state, region and Placement changes. Verify no commit by the loser or full rollback, lock release, then a fresh K lookup and current authorization. With A confirmed gone, use B from R. Expect ready replay 200 without a key or hidden 404 on denial. Lookup faults never authorize a new allocation. |
| Same code before acceptance | With a confirmed K miss, force a region conflict before acceptance. Require 409 `TENANT_STATE_CONFLICT`, no B/R from the attempt, no key, preserved K and A/R query guidance. The CLI must not claim that a task exists or succeeded. |
| Ready before original delivery | Pause after R ready. Delete B or move B out of active. Separately keep B active and revoke or disable the original key. While authorized, require 409 `TENANT_STATE_CONFLICT`, no key, unchanged ready GET and key-free 200 replay with current B status. Fail B and key lookups separately for 503, revoke visibility for 404. No replacement, Q2 release or failure cleanup. |
| Terminal failure and uncertainty | Inject failed and rolled_back before either response. Both POST paths return 409 `CLONE_FAILED`. GET reports the actual failure. Race activation with the 45-second boundary. Unknown acceptance or exhausted budget yields 503 `CREATE_OUTCOME_UNKNOWN` when writable. No error contains a key or triggers a new UUID. |
| Transport and recovery | Measure 45 seconds from FS entry including preparation, 55 seconds through CLI body read, shorter parent deadlines and at least 60 seconds at every gateway hop. Drop the reply, cancel, disconnect and crash the handler after commit separately. The Worker can finish with no compensating action. |
| Lost key | Let a concurrent 200 precede the original reply. Verify no rotation. Check normal ciphertext and hash storage without replay decryption. After confirmed loss use K and A/R, verify ready and active B with current management rights. Require no action on ambiguous token identity. With a unique match revoke by `token_id`, confirm revocation, then Generate. Verify the old key fails, the replacement works and A is unchanged. |
| Worker and accounting | Exercise idle Restore at 1 second, unset fallback and unchanged Export, full slots and cold pools. Use real RDS, same and cross-DB, S3 and Extent cases, including target limits. Verify baseline commit, independent content, reference and quota readback, then activation in that order. A failed or uncertain baseline precludes 201. Record actual queue and HTTP durations. Copy-only timings cannot certify the end-to-end budget. |

**V4 · P3-2 disposition and restart.** At claim versus Start, first rows,
object and multipart completion, verification, stale sweep and terminal
commit, inject failures, worker loss and ambiguous outcomes. Require a
single winning disposition, no late activation and no automatic deletion
without positive evidence of both safe writes and authority.

| Interleaving or fault | Independent observation |
|---|---|
| Pool isolation wins before handoff | R terminal, B failed, name cleared, credentials revoked, no automatic enqueue or acceleration. Verify explicit deletion with existing rights and refusal without them. |
| Owned Namespace handoff commits before isolation | Observe R, B, Namespace and matching Job together. Orphan the pool, expire the claim and restart. Ordinary Job finishes, capacity released once. |
| Existing Job, enqueue error or lost handoff acknowledgment | Verify identity and prior authorization. Preserve valid scheduling, ownership and terminal fields. Reject conflicting evidence. Failed enqueue rolls back all changes, including name release. Recheck owner, write outcomes and pool state on retry. Resolve ambiguous commit first. |
| Confirmed no Namespace | No Job. Restart the existing Leader and check bounded progress with other pending targets. Inject isolation before cleanup and before final automatic commit separately. Stop automatic deletion if isolation wins and verify authorized explicit deletion remains possible. Otherwise finalize once. |
| Lookup failure, unexpected missing Placement, wrong mapping or uncertain Namespace | No automatic authority or speculative cleanup. Retain evidence and retry verification. |
| Concurrent Leader claims, blocked pages, missing permissions or crash | Advance past more than 100 blocked stale candidates including timestamp ties, retain ordinary #511 archive events, and separately exercise more than 25 blocked cleanup candidates. Verify wraparound and restart. |
| Admin DELETE, Job takeover and capacity | Pause a stale DELETE before binding, then commit handoff or retention. Check no rollback or acceleration during backoff. With #596 deliver late retry, cancellation and completion after takeover. Verify ordered release, retained Placement through object cleanup, Orphan reset and failed-pool count repair without double decrement. |

Verify stale callbacks and generic failed scans cannot reclaim a successful
or retained B. Check quotas and actual resource
release separately from name release. Verify the digest of A and a third
drive on the same DB. Cleanup must progress without another create or
caller cloud credentials.

**V4 · Q2 before cleanup.** Pause authorized deletion, cover the pending
no-Namespace path and separately retain B after isolation or uncertain
writes. In each case observe the committed failure, empty
stored `display_name`, effective name B, preserved IDs and audit, and
unchanged quota accounting at the failure boundary. While authorized,
query A/R and verify replay K returns 409 `CLONE_FAILED` without a key.
With capacity available, use K2 and the original name to create a distinct
target before deleting B. Repeat GET and replay K after K2 succeeds.
The failure and original IDs remain unchanged. Race both name-only and
name-plus-label PATCH across failure and K2 reuse, including a B already
failed by isolation. Reject stale patches in full. If PATCH wins first,
clear the latest name and preserve committed labels. Separately let a
competitor claim the name first and exhaust quota to verify ordinary
errors. Roll back the terminal transaction to prove no
early name release. Lose the commit reply and recheck R without renaming.
A late failure losing to `ready` cannot clear the successful target's
name. Verify A, a neighboring drive and ordinary Restore keep their names.

**V4-D · Retained B and no-Namespace recovery.** Bind each observation
to the original B/R. Compare job schedules, quota, Placement, capacity
and recorded failure before and after each competing operation.

| Case | Required observation |
|---|---|
| Expired, cached and delayed data-plane credentials | Reject invalid credentials at authentication without disclosing B. Pause an authenticated DELETE before disposition, fail and retain B, then resume through the shared path including no-Acquire. Require a locked recheck and 409 `TENANT_STATE_CONFLICT`. No purge, Job creation or acceleration, rollback, quota or capacity release. Regress successful clones and ordinary drives. |
| B stays failed across R's transition | Let Orphan mark B failed. Pause Admin DELETE after its first read sees B failed and R still running. Commit R failure with B retained, then resume the old request. Reject it without side effects even though B is still failed. Only a fresh authorized request after writers stop may proceed. |
| Leader owns automatic cleanup | Pause a stale Admin request and race a new one with the Leader. Neither takes over automatic work. In a healthy pool the Leader completes once. If isolation wins before final commit, return only the still-owned obligation to failed. The earlier Admin request remains ineligible. |
| Fresh explicit deletion wins | Start a newly authorized Admin request from retained failed after writes stop. With confirmed physical absence on an isolated pool, observe one metadata commit and no independent temporary deleting mark. Resume a delayed Leader. No return to failed, invented Job or second release. |
| Explicit external cleanup interrupted | Without a Namespace, interrupt an authorized external cleanup before final commit and restart. Run the Leader and verify it neither takes over nor releases capacity. Require fresh Admin authorization and locked rechecks before completion. Verify one release at most and no new Job. |
| Interrupted disposition | Inject lost conditional updates, missing ownership evidence, failed lookups, duplicate requests, lost commit replies and restart on both sides of finalization. Reread before acting. No Operator authority survives restart. Preserve R's terminal result, Q2 and neighbors. |

**V7/V8.** Seed shadow, pending metadata, WAL, write cache, a prior switch
journal and a preexisting isolation directory. Compare their paths,
identities and digests, and count opens, renames, compactions and uploads.
Test both a new worker and repeated supervised starts against every row
of §3.1, then allow active or published. For running writable mounts use
the missed-registration cases from V1-M. Exercise a refusal during an
older status GET, sustained 503, forced drain, ordinary offline operation,
dirty handles, deferred unlink with exclusive negative caching and every
§3.2 switch boundary. Verify read handles, heartbeat, durable local bytes,
conditional replay and zero repeated data submissions while blocked.
Replace quarantine and deferred-start expectations in
`pkg/fuse/published_readonly_test.go:495–985` and retire tests specific
to the deleted gate in `pkg/extensions/writeback/recovery_gate_test.go`.
Retain published-start, rollback, original read-only and deferred-unlink
coverage. Extend `mount_switch_recovery_unix_test.go:22–393` and
`fs_binding_control_unix_test.go:18–129` with true races.

**V8-E · One submission per start.** Capture the same trusted
pre-admission 503 on both FS HTTP paths. Replay the synchronous response
through Go, JS and the CLI. Cover async submission and job query over
HTTP only. Use the paired D6 bodies in §5 for the same request.

1. With dependencies, inject a verified source-pool refusal before
   allocation. Require the exact code and safe nonempty reason in both
   SDK start errors, nonzero CLI exit, no Sandbox, no new async job
   and no independent command marker. Vary the nonempty error text
   without changing the result. Use valid UTF-8 and lowercase `code`
   and `error` for this positive control.
2. Replay two raw 503 bodies in Go and JS with the same dependency
   request. In one, send only `Code` and `Error` with the valid values.
   In the other, keep both lowercase fields and replace one byte inside
   the quoted error text with `0xff`. Send the bytes without decoding
   or re-encoding. Both must remain unknown, with no claim of rejection
   and no retry.
3. Contrast the gateway control after forwarding, bare 503, gateway
   502/504, untrusted responses, wrong code, empty body, missing or
   empty fields, non-JSON, truncated or oversized bodies, disconnect
   and a lost reply after acceptance. Keep unknown outcome
   without claiming the command never ran. Replay the same 503 without
   dependencies and retain ordinary Exec behavior.
4. Check one submission for every case. Distinguish version 404 from
   missing Exec. Verify the existing NDJSON and async job terminal
   paths after acceptance, including failed Prepare with no command.

**V11/V12.** For Single, distinguish initial URL reuse from a later
request after fallback. Prove that fallback stays on the selected file,
a changed selection or second rejection fails, and no credentials reach
the object endpoint. A subsequent read may return to the gateway under
main's existing behavior. Keep the original performance thresholds.

Use §4.3 fixtures across Pods with same-DB and cross-DB
Shared reads. Include a hole immediately after the 512-distinct-object
plan boundary, missing objects, replacement validators, oversized plans,
expired signatures and deletion between pages. Inspect the candidate
before and after the final authorization check. Verify fresh remote
requests separately from local or previously signed hits. Accepted
Clone still blocks source deletion. Ordinary consumption writes no
persistent read lease and never substitutes D's same-named sentinel.

### 8.2 RP01–RP10 performance parity (V13, A13)

First demonstrate old Layer Bind, direct reads, batching and Exec with
FS #519 `3954eaecc6ee75de85c92e60bfd1155e3dbe009e` and CLI #1188
`f173b14198fbe4c419cb4a0c8a630b1a5fb93dbc`. CLI #1177 `2fce0094` is
the original mechanism reference. If the preferred pair cannot run,
identify and record a verified old pair before claiming parity. The
degraded proxy implementation cannot substitute for that control.

Freeze both server and client builds, uncommitted diffs, Guest images,
configuration and matching input manifests. Isolate deployments and
Worker queues. Match region, architecture, storage layout, topology,
concurrency, memory budgets and warmup. Collect expected path, mode, size,
link and per-file and seeded-range digests independently at publication.

Reproduce the Guest defaults from `FS/pkg/microvmagent/mount_linux.go:112–151`
and `agentcore_linux.go:39–72`. Run the foreground mount in its own
process. After readiness, bind with §4.1 or the baseline's `fs layer bind`.

```sh
drive9 mount --no-supervise --no-persist-credentials --mode=fuse --foreground \
  --durability=write-sync --flush-debounce=0 --allow-other --owner 1000:1000 \
  --direct-mount-strict :/ /workspace
```

The default coding-agent profile loads Core and Cache. Published on-demand
batching can run with generic readdir prefetch off. Keep the default
128 MiB read cache, 4 MiB file cap, 1 MiB blocks, 32 files per small
batch, 50,000 bytes per file and 1 MiB per batch. Linux `--allow-other`
enables kernel `default_permissions`. Measure userspace ACCESS separately.
Retain existing routing for local `node_modules`, `.venv` and ignored
`target` trees. Verify actual options, calls and hits, including workloads
that open individual files without listing the parent
(`cmd/drive9/cli/mount.go:197–220,238`, `profile.go:212–225,275–291`,
`pkg/fuse/mount.go:211–215,1514–1518`, `mount_runtime.go:672–684`).

| Case | Workload and mechanism check | Primary measurements |
|---|---|---|
| RP01 | Fresh mount, first bind, local query and same-ID confirmation. Verify root probe and zero DB read-lease writes. | Mount and bind latency, status/HTTP, authorization, MetaDB and tenant statements |
| RP02 | File and directory lookup, 0/1/127/128/129/417/1024/1025/10001 children and timed-out continuation. Check prefix and slash fallback with no per-child stat. | First entry and full listing latency, page requests |
| RP03 | Repeat present, proven absent, HEAD miss and permission probes. Inject 403, version 404 and 503 separately. | Hot latency and remote calls, no false negative hits |
| RP04 | 2/8/16/32/128 siblings of 4 KiB each. At 128 compare default four batches with one explicit `--readdir-prefetch-max-files=128` batch. Include duplicate, empty, oversized and partial failures. | Per actual batch latency, HTTP and eligible data SQL. Target 1–2 data statements, independent of item count within a batch and no higher than the old batch. Count authorization separately. |
| RP05 | Nested tmux bin/lib/resources and identical source cold build. Verify demand, coalescing, overlay and memory bounds. | First usable tool, cold build latency, calls and peak memory |
| RP06 | Large Single, full and seeded random reads, reopen, reuse within the initial validity window, expiry and early rejection with same-selection fallback. | First byte, useful throughput, gateway requests, redirects, object GETs and FS payload bytes. Compare with main under the original parity criteria. A hit on a newly signed URL on a later read is outside this gate. |
| RP07 | Multi-page Extent, unaligned cross-block ranges, holes, tail truncation, parallel download and expiry. Verify raw bytes and independent digests. | First byte, useful throughput, plans, object GETs and concurrency |
| RP08 | Repeated opens and concurrent reads of block zero, then evict. Distinguish attribute, pin, byte and plan hits. | Open to first block and remote request counts |
| RP09 | A/B/D sentinels with equal path, size and revision but different bytes. Hold an unread A fd, unbind, bind B, read both, page and refresh the old fd. Remount and roll back. | Switch to first correct read, inode and request identity |
| RP10 | Real same-region `drive9 exec --fresh --sandbox agentcore --deps A -- tmux -V` and a real named tmux session. Verify executable origin, reuse, failure markers and equal disk warmup. | End-to-end, allocation, Guest, Mount, Bind, Prepare, MANIFEST and command times |

Predeclare applicability and run at least 30 independent observations per
version, applicable case, size and cold/hot group in three equal interleaved
rounds. Isolate process and local cache for cold starts. Record residual
backend caches and separate warmup. Save raw samples, request traces,
classified SQL, object ranges, transfer bytes, peak cache use, retries,
timeouts and failures. Keep fault injection separate. For operations the
old version cannot express, use contract checks without fabricated numbers.

Check correctness and mechanism first. Any normal-case failure or data
mismatch fails. Compute nearest-rank percentiles over raw samples. Require
candidate p50/p95 latency no higher and p50/p05 useful throughput no lower
in each applicable group. At equal hit conditions, reused HTTP, data SQL,
plan and object counts must not increase. No regression on ordinary Main
GET/PUT, Working Layer or peak `tenant-capacity` under matched load.
Separate admission, accounting and FS forwarding costs. Report baseline,
candidate, difference, evidence location and verdict per row. Missing or
unstable evidence is unverified. Rerun both sides under fixed conditions.

## 9. Review and release boundaries

**Decisions and evidence.** The four decisions are settled. V1-O covers
Pool isolation and publication order. V4-D covers both retained B's
Admin-only disposal and the split between automatic and explicit
no-Namespace cleanup. V8-E covers the narrow pre-admission 503 rule.
All four await implementation and joint verification. No additional
client permission or public API is required.

Keep option B, manual replacement after confirmed key loss, D2.2's
delivery conflict and V3-B. Placement is mandatory from first visibility.
Unexpected absence blocks automatic deletion pending verification.
Implementation needs separate authorization. Require M1 and V1-B3
integration evidence, V1-M, V1-O, V3-B through the real gateway,
V3/V4/V4-D with U4/U5 and Q2, #596 takeover, real F4 exchanges, R5
ownership evidence, V8-E, Guest integration, retirement inventory and
measured parity before acceptance.

Upgrade status-aware FS servers, Backup Workers, Leader scanners,
management paths and every instance capable of committing Orphan
before enabling Publish or Clone. All Orphan writers must recognize
`publishing`. Coordinate Guest CLI, Prepare protocol and FS before
enabling dependency Exec. Block submissions
during incompatible mixed operation. For rollback stop new work, resolve
publishing and drain pending/running tasks. Finish authorized Job recovery
and apply the final automatic check for targets without a Namespace.
Preserve retained targets for authorized explicit disposition. Never
reactivate A or roll back to software that could reopen it or reclaim
an isolated target without authority.
