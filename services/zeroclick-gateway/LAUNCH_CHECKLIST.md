# ZeroClick Phase 0-Lite Production Launch Checklist

Use this checklist to launch Drive9 on ZeroClick (single region: `aws-us-east-1`, zero changes to `drive9-server`) and run a 30-day validation before investing in Phase 1 multi-region routing.

## 1. Drive9 Managed House Org Setup

- [ ] Provision a dedicated Drive9-managed TiDB Cloud Organization ("House Org") strictly separated from internal/dev clusters.
- [ ] Generate a scoped TiDB Cloud Org API Key (`DRIVE9_HOUSE_TIDBCLOUD_PUBLIC_KEY` / `DRIVE9_HOUSE_TIDBCLOUD_PRIVATE_KEY`) and store it in your secret manager.
- [ ] Configure a small pre-warmed tenant pool on `https://aws-us-east-1.drive9.ai` for the House Org so `POST /v1/admin/tenants` claims sub-second tenants under normal load.
- [ ] Review `plans.example.json` quota caps (`max_storage_size` and `max_file_size` are in **MiB**, matching Drive9's `pkg/server/quota.go`; `tidbcloud_spending_limit` is forwarded directly to TiDB Cloud `spendingLimit.monthly` — `0` for free-tier cap, verify currency/cents unit for your House Org before enabling paid tiers).

## 2. Deploy `zeroclick-gateway`

- [ ] Generate a 32-byte `GATEWAY_MASTER_KEY` (`openssl rand -base64 32`) and a `GATEWAY_ADMIN_TOKEN` (`openssl rand -hex 32`); store both in your secret manager (never commit to git).
- [ ] Build and deploy `services/zeroclick-gateway/Dockerfile` behind HTTPS (e.g. `https://zc-gateway.drive9.ai`) with a persistent volume mounted at `/var/lib/zeroclick-gateway` (single replica for FileStore mode).
- [ ] Verify `GET https://zc-gateway.drive9.ai/healthz` returns `{"status":"ok","region_code":"aws-us-east-1","drive9_server":"https://aws-us-east-1.drive9.ai"}`.

## 3. ZeroClick Storefront Onboarding (All 7 Gates)

1. **`store_details` + `stateful: true`**
   - Create the production seller via `POST /v1/sellers/` with `"stateful": true`, `upstreamBaseUrl: "https://zc-gateway.drive9.ai"`, and `docsUrl: "https://drive9.ai/skill.md"`.
   - Set `accessEndpointUrl` via `PATCH /v1/sellers/{sellerId}/stateful-access` to `https://zc-gateway.drive9.ai/zeroclick/access`.
   - Mint a signing secret (`POST /v1/sellers/{sellerId}/signing-secrets` with `{"name":"prod-gateway"}`) and inject `ZEROCLICK_SIGNING_SECRETS="<kid>:<secret>"` into the gateway deployment.
2. **`services`**
   - Automatically marked `completed` (`notApplicable: "stateful"`).
3. **`pricing_plans`**
   - Create `drive9-free-trial` (`billingMode: "free_trial"`, `interval: "none"`, `basePriceUsd: "0"`, `verifiedEmailPolicy: "required"` to prevent free-account farming) and at least one paid tier (`drive9-pro`) matching `plans.json` slugs.
4. **`api_setup`**
   - Call `POST /v1/sellers/{sellerId}/onboarding/verify/api-setup` and confirm all 5 Stateful Seller conformance checks pass (`Unsigned write rejected`, `Bad signature rejected`, `Entitlement write applied`, `Duplicate write tolerated`, `Key minted`) with zero real Drive9 tenants created.
5. **`custom_domain`**
   - Bind `agents.drive9.ai` in ZeroClick Custom Domains and complete DNS verification (`POST /v1/sellers/{sellerId}/domains/{domainId}/verify`).
6. **`agent_traffic`**
   - Add ZeroClick's discovery pointers to `drive9.ai` (`<head>` alternate link + `agents.js`, top-of-`<body>` callout, `/llms.txt` block, and `Accept: text/markdown` response) pointing to `https://agents.drive9.ai`, then run `POST /v1/sellers/{sellerId}/onboarding/verify/agent-traffic`.
7. **`stripe_connect`**
   - Complete Stripe Connect onboarding in `https://dashboard.zeroclick.io` so ZeroClick lifts `409 not_accepting_orders`.

## 4. Pre-Launch Acceptance Checks

- [ ] **End-to-end live purchase**: Buy `drive9-free-trial` with a test agent -> confirm ZeroClick delivers a native `drive9_...` token -> verify `drive9 fs ls :/` and `drive9 fs cp` succeed directly against `https://aws-us-east-1.drive9.ai`.
- [ ] **Multi-pod revocation & suspension check**: Verify actual `DRIVE9_META_AUTH_CACHE_TTL_MS` in production on `aws-us-east-1.drive9.ai`; rotate a key and suspend a test entitlement, then verify both Drive9 server pods reject the revoked token within the expected TTL window.
- [ ] **Alerting**: Poll `GET /admin/accounts?provision_state=unknown` every 5 minutes and alert on any non-empty result.

## 5. Operator Runbook for `provision_state = unknown`

If Drive9's `POST /v1/admin/tenants` timed out or the gateway crashed mid-flight:
1. List affected accounts:
   ```bash
   curl -H "Authorization: Bearer $GATEWAY_ADMIN_TOKEN" \
     "https://zc-gateway.drive9.ai/admin/accounts?provision_state=unknown"
   ```
2. Check Drive9's House Org tenant list (`GET /v1/admin/tenants`) for a matching newly created orphan tenant around `provision_started_at`:
   - If **no tenant was created**, safely re-enqueue creation:
     ```bash
     curl -X POST -H "Authorization: Bearer $GATEWAY_ADMIN_TOKEN" \
       -H "Content-Type: application/json" \
       -d '{"action":"retry"}' \
       "https://zc-gateway.drive9.ai/admin/accounts/<accessId>/reconcile"
     ```
   - If a **tenant already exists** (or you provisioned one manually), attach it without creating a duplicate:
     ```bash
     curl -X POST -H "Authorization: Bearer $GATEWAY_ADMIN_TOKEN" \
       -H "Content-Type: application/json" \
       -d '{"action":"attach","tenant_id":"<tenant_id>","owner_api_key":"<owner_key>"}' \
       "https://zc-gateway.drive9.ai/admin/accounts/<accessId>/reconcile"
     ```

## 6. 30-Day Decision Gate (Phase 1 Trigger)

Measure after 30 days of live traffic:
- **Proceed to Phase 1 (multi-region lazy binding + `serviceable_until` server primitives)** only if ZeroClick generates sustained non-probe active/paid tenants AND >25% originate outside US-East (or show measurable cross-region latency complaints).
- **Hold / stop** if organic ZeroClick agent conversion stays negligible — keep Drive9 core server untouched.
