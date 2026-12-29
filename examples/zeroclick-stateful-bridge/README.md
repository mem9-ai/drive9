# Drive9 x ZeroClick Stateful Bridge Example (Go)

A standalone, zero-third-party-dependency Go bridge connecting [Drive9](https://drive9.ai) workspaces to a [ZeroClick](https://zeroclick.ai) agent storefront using the official ZeroClick Go SDK (`cdn.zeroclick.io/sdks/sellers-go v0.8.0`), without modifying Drive9's core server.

## What This Example Implements

1. **Stateful Seller Lane (`free_trial` $0 and paid plans)**
   - `POST /zeroclick/access` — verifies HMAC signatures via `stateful.HandleRequest`, enforces `ShouldApply` monotonic `stateVersion` idempotency, tracks `DeriveCreditDelta`, handles `zacc_verify_` / `zeroclick-verification` conformance probes without creating real Drive9 tenants, and provisions a Drive9 workspace via `POST /v1/provision` for active entitlements.
   - `POST /zeroclick/access/{accessId}/keys` — mints opaque bearer keys (`d9zc_...`) under `stateful.RemintRotating` (revoking the prior key on rotation) and stores only SHA-256 key hashes locally.
   - `/drive9/*` — reverse-proxies authenticated requests to `DRIVE9_SERVER`, checking `stateful.IsServiceable(status, period, now)` on every request so lapsed periods or suspended accounts are denied locally with `403`.
2. **Free Identify Lane (`POST /v1/zeroclick/provision`)**
   - Uses `seller.Identify()` to verify ZeroClick signatures and `zc-agent-id`, idempotently provisioning/reusing one free Drive9 workspace per agent (unidentified proxy probes receive ZeroClick's standard `402 Payment Required` challenge without creating a workspace).

## Local Unit & Integration Tests

```bash
cd examples/zeroclick-stateful-bridge
go test -v -race ./...
```

The test suite runs against an in-process mock Drive9 server and exercises:
- unsigned and bad-signature rejection,
- `zacc_verify_` probe handling (zero upstream Drive9 tenants created),
- idempotent `free_trial` entitlement provisioning,
- `RemintRotating` key rotation (old key `401`, new key `200`),
- local enforcement of expired periods and suspended accounts (`403`),
- `seller.Identify()` `402` probe + idempotent free provisioning,
- `0600` permission enforcement on `.zeroclick.env`.

## Connecting to a Live ZeroClick Storefront

All secrets stay on disk in a local `0600` `.zeroclick.env` file (ignored by `.gitignore`). `bootstrap_zeroclick.sh` never prints your org API key or signing secret to stdout/stderr, and the Go server refuses to start if `.zeroclick.env` has group/other permissions.

1. **Save your ZeroClick org API key** (from `https://dashboard.zeroclick.io`) into `.zeroclick.env` (`0600`, hidden input):
   ```bash
   ./bootstrap_zeroclick.sh set-key
   ```
2. **Expose the bridge on public HTTPS** (e.g., via a reverse proxy or temporary `cloudflared tunnel --url http://127.0.0.1:8090`).
3. **Create the Stateful Seller storefront, mint a signing secret into `.zeroclick.env`, and add a `$0 free_trial` plan** (defaults to `DRY_RUN=1`; pass `DRY_RUN=0` to execute):
   ```bash
   DRY_RUN=1 UPSTREAM_BASE_URL="https://your-public-bridge.example.com" ./bootstrap_zeroclick.sh init
   DRY_RUN=0 UPSTREAM_BASE_URL="https://your-public-bridge.example.com" ./bootstrap_zeroclick.sh init
   ```
4. **Start the bridge** (automatically loads `./.zeroclick.env`):
   ```bash
   go run .
   ```
5. **Run ZeroClick's official API setup conformance verifier**:
   ```bash
   DRY_RUN=0 ./bootstrap_zeroclick.sh verify
   ```

## Onboarding Notes (Live-Verified)

- `POST /v1/sellers/` accepts `"stateful": true` directly via the REST API, and `POST /v1/sellers/{id}/onboarding/verify/api-setup` verifies all 5 Stateful Seller conformance checks (unsigned write rejected, bad signature rejected, entitlement write applied, duplicate write tolerated, key minted & discarded).
- Before a ZeroClick storefront opens to live agent orders (otherwise `POST /plans/{id}/purchase` returns `409 not_accepting_orders`), ZeroClick's onboarding checklist also requires completing `custom_domain`, `agent_traffic`, and `stripe_connect` in the ZeroClick dashboard/API.
