---
title: Publish and share a read-only filesystem
---

Use `drive9 admin tenant` to publish a Shared Live filesystem. Each command
takes effect immediately without a confirmation prompt. Both changes are
irreversible. Layer publication is a separate operation.

Use TiDB Cloud management credentials through `DRIVE9_PUBLIC_KEY` and
`DRIVE9_PRIVATE_KEY`. Select the target with `--server`, `--region-code`,
or your existing configuration. Verify the target and tenant ID before
running either command.

## Publish within your organization

Finish uploads and restores, stop writes, and flush and unmount all writable
mounts. Publishing keeps the same filesystem ID and permanently makes its
contents read-only.

```bash
drive9 admin tenant publish --tenant-id fs_001 --json
```

A new publication is available to eligible consumers in the same organization
and region. An authorized project owner can publish within their scope.
Repeating the command preserves existing visibility, including region access.
The publish response reports the ID, kind and status. Check visibility separately.

```bash
drive9 admin tenant get --tenant-id fs_001 --json
drive9 admin tenant list
```

For published filesystems, `publish_visibility` is `org` or `region`.
A dash in the table means the server omitted the field, as happens for
other states or older servers. JSON omits it too. Do not assume `org`
when the field is missing. List only shows tenants you can manage.

## Expand read access to the region

Only run this command if eligible authenticated consumers in **any organization
in the same region** may read the contents. You cannot change visibility back
to `org`. Deleting a filesystem cannot recall copies already read.

```bash
drive9 admin tenant set-visibility --tenant-id fs_001 --visibility region --json
```

The filesystem must already be published. Use organization-level credentials
from the authorized official organization that owns it (OpenAPI `org:owner`).
Project credentials are rejected. The only supported value is `region`.
The `--region-code` flag selects a server and does not expand access.

Authorized retries are idempotent. If the organization loses official status,
existing region access continues, but further attempts return HTTP 403.

## Consume a published filesystem

Give the filesystem ID to eligible consumers. Each consumer uses their own
credentials and an existing main mount. For example, on a supported Linux host
they can bind the read-only filesystem and list its contents.

```bash
drive9 mount bind --mount /mnt/drive9 --fs-id fs_001 --path /tools
drive9 mount status --json /mnt/drive9
ls /mnt/drive9/tools
drive9 mount unbind --mount /mnt/drive9 --path /tools --expected-fs-id fs_001
```

Use `drive9 mount status /mnt/drive9` for human-readable output. In JSON,
`view.binding` describes the Main or Layer view. Check the separate top-level
fields for the Published FS before acting on the result.

| Query result | JSON fields |
| --- | --- |
| Bound | `"fs_binding": {"bound": true, "path": "/tools", "fs_id": "fs_001", "read_only": true}` |
| Unbound | `"fs_binding": {"bound": false}` |
| Query failed or unsupported | `fs_binding_error` contains the diagnostic and `fs_binding` is absent |

A missing `fs_binding` means the binding is unknown. The JSON command can
succeed even when the binding query fails. Mount health is reported separately.

### Query symlink storage

On a Main v2 mount, each `mount status --path` names a proposed link location
inside the mount. The single `mount bind --path` sets the binding location.
Put all flags before the mountpoint. Changing the host mountpoint leaves
the paths inside the mount unchanged.

```bash
drive9 mount status --json --path /node_modules --path /src --path /node_modules /mnt/drive9
```

For a coding-agent mount with its default local overlay rules, the top-level
`paths` array alongside `mount_point` and `fs_binding` looks like this.

```json
[
  {"path": "/node_modules", "storage": "local-only"},
  {"path": "/src", "storage": "remote-persistent"},
  {"path": "/node_modules", "storage": "local-only"}
]
```

The array preserves order and duplicates even when querying a single path.
Text output lists each result on its own line. Without `--path`, status
omits `paths` and retains the binding diagnostics above.

| Storage | Current route for the link itself |
| --- | --- |
| `published` | Read-only binding root or descendant |
| `local-only` | Active overlay with an unconditional local rule |
| `local-conditional` | Local through a dynamic, inherited or transient rule |
| `remote-persistent` | Main storage, including remote-only overrides |

The query neither creates nor follows the leaf. It can be missing. Parents
must resolve to directories without traversing symlinks. Use canonical
absolute paths below the mount root, outside `/.drive9`. A route describes
the current view. Check permissions and conflicts separately. A concurrent
parent replacement can invalidate the result.

Explicit queries exit nonzero and omit the entire array on invalid input,
unresolved parents, an unknown binding or route, or an incompatible worker.
The encoded request including escapes and the final newline must fit in
64 KiB. The CLI sends one batch and never splits oversized requests.

Consumers pay for their reads. Region visibility grants no cross-region access,
cross-organization clone permission or write access.

## Resolve conflicts and uncertain results

- For an active mount, upload, restore or busy writer, resolve the reported
  conflict before retrying. If publication is in progress, check status later.
- HTTP 404 with `not_enabled` means new publications are disabled. For other
  404 responses, check the tenant ID, server and API version.
- After HTTP 503, a timeout or an incomplete response, the write may already
  have taken effect. Run `drive9 admin tenant get --tenant-id fs_001 --json`
  against the same server before retrying. Check `status` for `published`
  after publish and `publish_visibility` for `region` after set-visibility.
  A missing visibility field cannot confirm the outcome.
