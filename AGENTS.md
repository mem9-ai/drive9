---
title: AGENTS.md - drive9 development guide for AI coding agents
---

## Repository overview

drive9 is a Go agent-native filesystem — a network drive with semantic search built on top of
TiDB/MySQL (metadata), S3 (large files), and db9 (small files + embeddings).

Module: `github.com/mem9-ai/drive9`  
Go version: 1.26.12 (see `go.mod`)

---

## Development and test task descriptions

Use the following details when describing Drive9 development and test scenarios:

| Scenario | Required description |
| --- | --- |
| Failpoint / fault injection | Injection point, simulated error or pause condition, affected test objects, and cleanup method. |
| Cache bypass | Cache layer being skipped, triggering condition, and subsequent read source. |
| Cache poisoning / data corruption | Concrete incorrect state, such as reuse of an old revision or reading stale bytes after truncation. |
| Process termination / crash recovery | Specific test process, termination point, and data acceptance criteria after restart. |
| Network fault | Affected test connection, simulated disconnection or timeout, and restoration method. |
| Persistence / durability | Whether data reaches the local shadow, journal, or remote store, and completion boundaries for write, close, and fsync. |
| Authentication / tenant isolation | Test-created identities and resources, allowed and rejected operations, actual authorized scope, and expected status codes. |

1. Structure task descriptions, plans, command explanations, and test comments as
   `goal -> environment and objects -> operation mechanism -> acceptance criteria`.
2. Preserve accurate terminology and existing code identifiers. Clarify ambiguous
   descriptions with concrete objects and mechanisms. For actual security tests,
   accurately state the purpose and authorized scope.

For example:

> Simulate a connection timeout before the test client's remote commit completes.
> Verify that fsync returns an error, pending data is retained, and the data is
> successfully committed after the connection is restored.

These conventions clarify task intent; they do not exempt requests from platform safety checks.

---

## Build commands

```bash
make build              # build server + CLI → bin/drive9-server, bin/drive9
make build-server       # server only
make build-cli          # CLI only (supports VERSION= for ldflags)
make build-cli-release  # cross-compile for linux/amd64|arm64, darwin/amd64|arm64
```

Direct Go equivalents:

```bash
go build -o bin/drive9-server ./cmd/drive9-server
go build -o bin/drive9 ./cmd/drive9
```

All binaries are built with `CGO_ENABLED=0`.

---

## Test commands

```bash
# full suite
make test
# single package
make test TEST_PKGS='./pkg/datastore/...'
# single test
make test TEST_RUN='TestInsertAndGetNode' TEST_PKGS='./pkg/datastore/...'
```

TiDB-backed tests require a container runtime or an explicit DSN:

```bash
# Use an existing TiDB instance
DRIVE9_TEST_TIDB_DSN='root@tcp(127.0.0.1:4000)/drive9_test?parseTime=true' make test
```

If `DRIVE9_TEST_TIDB_DSN` is unset and `podman` is available, `make test` auto-configures
testcontainers via `scripts/test-podman.sh`. Otherwise a Docker-compatible runtime is used.

If a direct `go test` run fails with `rootless Docker not found`, retry with `make test`
so the project can use `scripts/test-podman.sh` to route testcontainers through Podman.

**Scenario & E2E tests** live in `tests/simulator/` (standalone single-binary Rust
scenario engine + built-in contract server + embedded `fstest` suites) and
`tests/cases/` (`suites.toml` + `drive9/{api,cli,fuse}`, `community`, `webdev`,
`juicefs`). Read `tests/simulator/case-spec.md` and
`tests/simulator/drive9-server-api-spec.md` first.

Common entry points:

```bash
make build-simulator
./tests/simulator/target/release/drive9-simulator validate tests/cases
./tests/simulator/target/release/drive9-simulator run --no-mount --bin ./bin/drive9 tests/cases/drive9/api/api.t
./tests/simulator/target/release/drive9-simulator run --no-mount --bin ./bin/drive9 tests/cases/drive9/cli/cli.t
make test-simulator SIMULATOR_TIER=pr-no-mount
make test-simulator SIMULATOR_TIER=pr
```

Pass `--server https://...` (and `--api-key <key>` or `--tidbcloud-public-key` /
`--tidbcloud-private-key`) to run the same `.t` scenarios against a local or
staging `drive9-server` deployment instead of the built-in contract server.

---

## Lint and format

```bash
make lint            # golangci-lint run (v2.14.0, installed to bin/)
make fmt             # golangci-lint run --fix
```

golangci-lint is auto-installed to `bin/golangci-lint` on first `make lint`. There is no
`.golangci.yml`; linter runs with default settings. CI (`code-ci.yml`) enforces lint before
tests on every PR to `main`.

## Secret scanning

```bash
make gitleaks                                  # the current branch
make gitleaks GITLEAKS_LOG_OPTS="--all"        # every ref
make gitleaks GITLEAKS_LOG_OPTS="main..HEAD"   # a commit range
```

gitleaks (`v8.30.1`, auto-installed to `bin/gitleaks`) is configured by
`.gitleaks.toml`. The allowlist there covers only verified non-secrets — the
loopback-only local-dev placeholder keys, a CLI test JWT fixture, and documentation
placeholders — and every entry is anchored (`^...$`) so it can only match a complete
detected secret. Never allowlist a real credential; rotate it and remove it from
history instead.

CI (`.github/workflows/gitleaks.yml`) scans a pull request's own commits
(`<base-sha>..<head-sha>`). It is declared with `pull_request_target`, so the workflow
definition comes from the default branch and cannot be weakened by the pull request it
inspects; the PR is checked out only for its git objects and nothing from it is ever
executed. The scanner version is pinned in the workflow and the allowlist is read from
the merge base, so an allowlist entry only takes effect once it is merged. Bootstrap: the
PR that first lands this file is not itself gated — every later PR is. Manual
`workflow_dispatch` runs scan the full history of the selected ref. It runs as its own
check; the workflow alone cannot block a merge, so add the `gitleaks` context to the
branch ruleset to turn the scan into a gate.

`make gitleaks` fails closed: it traverses the range with git before scanning, so an
unknown revision or a partial clone whose promisor remote is unreachable aborts instead of
reporting "no leaks found". The traversal also forces `--text` (a pull request must not
be able to hide a file behind a `.gitattributes` `-diff`/`binary` entry) and
`--diff-merges=remerge` (a credential introduced while resolving a conflict is scanned,
without re-reporting content merely inherited from the base branch; a range containing an
octopus merge, which remerge cannot diff, fails closed instead of reporting a pass).
Regressions:
`make test-gitleaks-fail-closed` and `make test-gitleaks-scan-coverage`, both run by
`code-ci.yml` — they cannot run inside the Secret Scan workflow, which never executes
code from the pull request.

---

## Local contract server

```bash
cargo build --release --manifest-path tests/simulator/Cargo.toml
./tests/simulator/target/release/drive9-simulator server --port 9009
```

`drive9-simulator server` runs the zero-dependency `[core]` HTTP + S3 + Extent v2
contract server locally (in-process SQLite metadata + filesystem-backed S3 under a
temp or `--dir` directory). Each `POST /v1/provision` creates an isolated tenant and
returns a `drive9_...` API key.

---

## Project layout

```
cmd/drive9/             CLI entrypoint (cp, cat, ls, mv, rm, mount, umount, ...)
cmd/drive9-server/      Server entrypoint
.github/ISSUE_TEMPLATE/ GitHub issue templates (bug report / enhancement / feature request)
pkg/
  backend/              AGFS FileSystem implementation (Drive9Backend)
  client/               Go SDK HTTP client
  datastore/            Core metadata store (TiDB/MySQL)
  embedding/            Embedding provider integration
  encrypt/              Encryption helpers
  fuse/                 FUSE mount (go-fuse/v2)
  objectfs/             Object-store (s3/cos/tos/oss/gs/az) I/O and FUSE via rclone VFS
  logger/               Structured logging (zap)
  meta/                 Metadata/search models
  metrics/              Metrics recording
  s3client/             S3 interface (AWS + local mock)
  server/               HTTP server (/v1/fs/{path} router)
  tenant/               Tenant schema management
  pathutil/             Path canonicalization and validation
  semantic/             Durable background task types
  traceid/              Trace ID helpers
internal/
  testtidb/             TiDB test helpers (shared across packages)
tests/simulator/        Scenario simulator engine + built-in contract server
tests/cases/            Scenario `.t` cases (`drive9/{api,cli,fuse}`, `community`, `webdev`, `juicefs`)
scripts/                Shell helpers for local dev and test
docs/                   Design documents
```

The frontend and CLI release assets live in a separate repository,
`github.com/mem9-ai/drive9-fe` (served under `site/` there); the release workflow
publishes CLI binaries into `drive9-fe`'s `site/releases/` directly.

When creating a new GitHub issue, follow the templates under `.github/ISSUE_TEMPLATE/`
to keep issue structure and required context consistent.

### CLI find tag semantics

- `drive9 fs find ... -tag key=value` is an exact key/value match.
- `drive9 fs find ... -tag key` means tag-key existence match.
- `-tag` does not support fuzzy, prefix, contains, or regex matching.

---

## Code style guidelines

### Package structure

- One package per directory; package name matches directory name.
- Package-level doc comment on the first file: `// Package foo provides ...`
- Each package has a focused responsibility — avoid cross-cutting concerns.

### Imports

Group imports in three blocks separated by blank lines:

```go
import (
    "context"         // stdlib
    "fmt"

    "go.uber.org/zap" // third-party

    "github.com/mem9-ai/drive9/pkg/logger" // internal
)
```

Use an import alias only when there is a naming collision:

```go
pathpkg "path"  // disambiguates from a local "path" variable
```

### Naming conventions

- Packages: short, lowercase, no underscores (`datastore`, `pathutil`, `s3client`).
- Exported types/functions/consts: PascalCase (`FileNode`, `StorageType`, `RRFMerge`).
- Unexported: camelCase (`smallFileThreshold`, `newBaseBackend`).
- Sentinel errors: `ErrFoo` pattern (`ErrNotFound`, `ErrPathConflict`).
- Constructor functions: `New(...)` or `NewWithConfig(cfg Config)`.
- Config structs: `type Config struct { ... }` passed to `NewWithConfig`.
- Test helpers: accept `*testing.T` as first arg, call `t.Helper()` at top.

### Types and constants

- Use typed string constants for domain enums:

```go
type StorageType string
const (
    StorageDB9 StorageType = "db9"
    StorageS3  StorageType = "s3"
)
```

- Prefer `*T` return from constructors; embed only when there is a strong behavioral reason.
- Struct fields that can be absent: use pointer (`*int64`, `*time.Time`).

### Error handling

- Return errors; do not panic in library code.
- Wrap with context: `fmt.Errorf("insert node %s: %w", path, err)`.
- Sentinel errors defined at package level with `errors.New(...)`.
- Check `errors.Is(err, datastore.ErrNotFound)` at call sites; do not compare strings.
- Ignore errors explicitly: `_ = s.Close()` (not silent discard).

### Logging

Use `go.uber.org/zap` exclusively. Never use `log` or `fmt.Print*` in library code.

```go
logger.With(zap.String("path", path)).Error("failed to insert node", zap.Error(err))
```

Obtain a logger from `pkg/logger` or accept `*zap.Logger` via `Config`.

### Testing

- Test files use `package foo` (same package, not `foo_test`) for white-box access.
- Shared TiDB setup via `internal/testtidb`; call `testtidb.ResetDB(t, db)` to clean state.
  Override with `DRIVE9_TEST_TIDB_DSN`.
- Test helper constructors (`newTestStore`, `newTestServer`) accept `*testing.T`, call
  `t.Helper()`, register cleanup with `t.Cleanup(func() { ... })`.
- Use `t.Fatal` / `t.Fatalf` for setup failures; use `t.Errorf` for assertion failures.
- No external assertion library — plain `if got != want { t.Fatalf(...) }`.
- `TestMain` in `testmain_test.go` wires up the shared DSN for each package.

### Failpoint testing

- Use failpoint only for high-value concurrency and failure-path boundaries (lease expiry,
  renew/stop races, panic cleanup, finalize ack/retry ownership checks), not as a blanket
  replacement for ordinary polling or simple mocks.
- Put failpoint-backed tests in `*_failpoint_test.go` files with `//go:build failpoint`.
- Prefer injection points at state-transition boundaries so tests can deterministically
  control ownership windows without production-only branching.
- Scope failpoint callbacks narrowly by task/resource/action so one test cannot accidentally
  perturb unrelated work in the same package.
- Always pair `failpoint.Enable(...)` / `failpoint.EnableCall(...)` with `t.Cleanup(...)`
  that disables the failpoint.
- Run failpoint tests through `python3 scripts/run_failpoint_tests.py` or `make test-failpoint`.
  Do not run them in parallel with ordinary `go test` commands or `make lint`:
  `failpoint-ctl enable/disable` rewrites source files during the run and can
  break concurrent non-failpoint builds and type-checking.
- Keep failpoint-off behavior identical to the non-instrumented code path.
- When a timing-sensitive test still needs synchronization, prefer channels plus failpoint
  gating over sleeps that guess at scheduler timing.

### Context

- All I/O and DB calls accept `context.Context` as their first parameter.
- Pass context through; do not store it in structs.

### Concurrency

- Protect shared mutable state with `sync.Mutex` (named `mu`); prefer fine-grained locking.
- Background goroutines use `sync.WaitGroup` + a cancel context for clean shutdown.

### HTTP server patterns

- Route on `*http.ServeMux`; handler methods on `*Server`.
- Response helpers write JSON with `encoding/json`; set `Content-Type: application/json`.
- Auth checked in a thin middleware layer (`pkg/server/auth.go`).

### Path conventions

- All drive9 paths are absolute, UTF-8, NFC-normalized, no backslashes, no `..` segments.
- Directories always end with `/`; files never do.
- Use `pkg/pathutil` for all path normalization — never manipulate raw strings directly.

### Schema synchronization

- `pkg/tenant/schema/tidb_auto.go`, `pkg/tenant/schema/tidb_app.go`, and `pkg/tenant/db9/schema.go`
  are the source of truth for tenant init schema SQL.
- If you change schema shape in those files — columns, indexes, generated columns, constraints,
  defaults, or table definitions — you must also update externally managed schema definitions using
  the exported SQL from:

```bash
drive9-server schema dump-init-sql --provider tidb_zero
drive9-server schema dump-init-sql --provider tidb_cloud_native
drive9-server schema dump-init-sql --provider db9
drive9-server schema dump-init-sql --provider local
```

- Do not maintain a second handwritten copy of those init SQL statements when a command can
  export the exact runtime source of truth.
