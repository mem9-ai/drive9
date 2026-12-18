# Drive9 x ZeroClick Control-Plane Gateway (Phase 0-Lite)

Standalone control-plane service connecting a [ZeroClick](https://zeroclick.ai) Stateful Seller storefront to an existing regional `drive9-server` (default `https://aws-us-east-1.drive9.ai`) with **zero modifications to `drive9-server`**.

## Architecture (Phase 0-Lite)

- **Control plane only — zero data-plane proxy hop**:
  - `POST /zeroclick/access` verifies ZeroClick signatures, enforces `ShouldApply` monotonic `stateVersion` idempotency, handles `zacc_verify_` probes without touching Drive9, persists `provision_state = pending`, and immediately returns `lifecycle: "provisioning"` (well within ZeroClick's 7s write timeout).
  - A background reconciler transitions `pending -> in_flight` durably before calling Drive9's `POST /v1/admin/tenants` with Drive9's managed House Org TiDB Cloud credentials and plan-mapped quotas, encrypts the returned tenant Owner Key at rest with AES-256-GCM (`GATEWAY_MASTER_KEY`), and polls `GET /v1/status` until `active`.
  - **Unknown-outcome safety**: Because Drive9's `POST /v1/admin/tenants` currently has no server-side idempotency key, any ambiguous timeout / 5xx / mid-flight crash promotes the account to `provision_state = unknown` and **halts automatic re-creation** to prevent orphan TiDB Cloud clusters. Operators inspect and recover via `GET /admin/accounts?provision_state=unknown` and `POST /admin/accounts/{accessId}/reconcile` (`retry` or `attach`).
  - `POST /zeroclick/access/{accessId}/keys` calls Drive9's `POST /v1/tokens` with `ttl_seconds` aligned to ZeroClick's `period.end` (or plan default for `free_trial`), returning a **native `drive9_...` `fs_scoped` token** (`read`, `list`, `search`, `write`, `delete` on `/`). Agents connect directly to `https://aws-us-east-1.drive9.ai` using the existing CLI/SDKs.
  - Key rotation (`RemintRotating`), `suspended`, and `closed` revoke the active scoped token via `DELETE /v1/tokens/{id}` with background retry until confirmed.
  - Plan upgrades automatically call `POST /v1/admin/tenants/{id}/quota`.

## Phase 0-Lite Trade-Offs (Intentional)

Because Phase 0-Lite makes zero changes to `drive9-server`:
- Minted keys are native `fs_scoped` tokens (`read`/`list`/`search`/`write`/`delete` on `/`) — owner-only operations (`chmod`, `vault`, sub-token management, journal permissions) are not enabled on ZeroClick-minted tokens.
- Renewals require the agent to fetch a fresh key via ZeroClick once the prior token's `ttl_seconds` expires (ZeroClick's buyer flow handles this automatically when `keyExpiresAt` is returned).
- Data-plane revocation/suspension converges within Drive9's `api_key_cache` TTL across pods (default 10s; verify against deployed `DRIVE9_META_AUTH_CACHE_TTL_MS`).

## Configuration

| Env Var | Required | Description |
| --- | --- | --- |
| `ZEROCLICK_SIGNING_SECRETS` | Yes | Comma-separated `kid:secret` pairs from ZeroClick |
| `GATEWAY_MASTER_KEY` | Yes | 32-byte AES-256-GCM key (base64 or hex) encrypting tenant owner keys at rest |
| `DRIVE9_HOUSE_TIDBCLOUD_PUBLIC_KEY` | Yes | Drive9 managed House Org TiDB Cloud public key |
| `DRIVE9_HOUSE_TIDBCLOUD_PRIVATE_KEY` | Yes | Drive9 managed House Org TiDB Cloud private key |
| `DRIVE9_SERVER` | No | Target regional Drive9 server (default `https://aws-us-east-1.drive9.ai`) |
| `DRIVE9_REGION_CODE` | No | Region label reported in `/healthz` and admin views (default `aws-us-east-1`) |
| `PLANS_CONFIG_FILE` | No | Path to JSON plan-to-quota mapping (see `plans.example.json`) |
| `STATE_FILE` | No | Path to `0600` durable state file on persistent volume (default `./state.json`) |
| `GATEWAY_ADMIN_TOKEN` | No | Bearer token enabling `/admin/accounts` & `/admin/accounts/{id}/reconcile` |
| `ENV_FILE` | No | Optional `0600` env file loaded at startup (default `./.zeroclick.env`) |
| `LISTEN_ADDR` | No | HTTP listen address (default `:8090`) |

## Test & Build

```bash
cd services/zeroclick-gateway
go test -v -race ./...
go build -o zeroclick-gateway .
```

See [LAUNCH_CHECKLIST.md](./LAUNCH_CHECKLIST.md) for production deployment, ZeroClick storefront onboarding (`custom_domain`, `agent_traffic`, `stripe_connect`), and operator recovery procedures.
