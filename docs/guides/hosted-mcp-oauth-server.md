# Hosted Streamable HTTP MCP & OAuth 2.1 on `drive9-server`

`drive9-server` natively serves stateless **Model Context Protocol (MCP) Streamable HTTP** (`2025-03-26` and `2025-06-18`) at `POST /mcp` (and `/v1/mcp`) directly in-process—without spawning a child `drive9 mcp` process per call—alongside **OAuth 2.1** authorization, dynamic client registration, PKCE (`S256`), refresh-token rotation, and grant-family revocation for web and desktop connectors (ChatGPT Web/App, Claude.ai / Claude Desktop Connectors, and Genspark).

## Endpoints

| Endpoint | Specification | Purpose |
| --- | --- | --- |
| `POST /mcp`, `POST /v1/mcp` | MCP `2025-03-26` / `2025-06-18` Streamable HTTP | Executes filesystem & search MCP tools in-process against the authenticated tenant scope |
| `GET /.well-known/oauth-protected-resource` (`.../mcp`, `.../v1/mcp`) | RFC 9728 | Advertises the protected MCP resource and authorization server issuer |
| `GET /.well-known/oauth-authorization-server` | RFC 8414 | Advertises authorization, token, revocation, and dynamic registration endpoints |
| `POST /oauth/register` | RFC 7591 | Registers public (`none`) or confidential (`client_secret_basic` / `client_secret_post`) MCP clients with HTTPS or loopback redirect URIs |
| `GET /oauth/authorize`, `POST /oauth/authorize` | OAuth 2.1 + PKCE (`S256`) | Renders the CSRF-protected workspace consent screen (existing API key binding and/or OIDC SSO managed provisioning) |
| `GET /oauth/oidc/login`, `GET /oauth/oidc/callback` | OpenID Connect Core 1.0 | Authenticates browser users via the configured upstream OIDC identity provider |
| `POST /oauth/token` | OAuth 2.1 + RFC 8707 | Exchanges single-use `S256` PKCE authorization codes and rotates refresh tokens (revoking the entire grant family on code replay or spent-refresh reuse) |
| `POST /oauth/revoke` | RFC 7009 | Revokes a grant family and all associated `fs_scoped` access tokens across all server pods |

## Environment Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `DRIVE9_PUBLIC_URL` | — | Canonical HTTPS public origin (e.g. `https://api.drive9.ai`) |
| `DRIVE9_MCP_OAUTH_ENABLED` | `false` | Enables `/.well-known/*` and `/oauth/*` endpoints plus RFC 9728 `WWW-Authenticate` discovery on `/mcp` (requires `DRIVE9_TOKEN_SIGNING_KEY` and `DRIVE9_META_DSN`) |
| `DRIVE9_MCP_OAUTH_ISSUER` | `DRIVE9_PUBLIC_URL` | Canonical HTTPS issuer origin (no path, query, or fragment) |
| `DRIVE9_MCP_OAUTH_TENANT_MODE` | `hybrid` | `hybrid` (connect existing filesystem key + OIDC managed workspace), `byo_only` (existing filesystem key only), or `managed_pool` (OIDC per-user managed workspace only) |
| `DRIVE9_MCP_OAUTH_LOGIN_MODE` | `oidc_and_key` | `oidc_and_key`, `apikey_only`, or `tidb_oidc` |
| `DRIVE9_MCP_OAUTH_ALLOW_DCR` | `false` | Opt-in enablement for `POST /oauth/register` Dynamic Client Registration |
| `DRIVE9_MCP_OAUTH_MAX_DCR_CLIENTS` | `1000` | Maximum dynamically registered OAuth clients retained in `mcp_oauth_clients` |
| `DRIVE9_MCP_OAUTH_DCR_PER_IP_PER_MINUTE` | `10` | Per-IP rate ceiling on `POST /oauth/register` |
| `DRIVE9_MCP_OAUTH_STATIC_CLIENTS_JSON` | — | Optional JSON array of pre-registered clients (`[{"ClientID":"...","ClientName":"...","ClientSecret":"...","TokenEndpointAuthMethod":"client_secret_basic","RedirectURIs":["https://..."]}]`) |
| `DRIVE9_MCP_ALLOWED_ORIGINS` | — | Comma-separated browser `Origin` allowlist for `/mcp` (e.g. `https://chatgpt.com,https://claude.ai`) |
| `DRIVE9_MCP_MAX_CONCURRENT_REQUESTS` | `64` | Per-pod concurrency ceiling for simultaneous in-flight `/mcp` HTTP requests |
| `DRIVE9_MCP_OIDC_ISSUER`, `DRIVE9_MCP_OIDC_AUTH_URL`, `DRIVE9_MCP_OIDC_TOKEN_URL`, `DRIVE9_MCP_OIDC_USERINFO_URL`, `DRIVE9_MCP_OIDC_CLIENT_ID`, `DRIVE9_MCP_OIDC_CLIENT_SECRET`, `DRIVE9_MCP_OIDC_TOKEN_AUTH_METHOD` | — | Optional HTTPS upstream OpenID Connect provider settings (`DRIVE9_MCP_OIDC_TOKEN_AUTH_METHOD` accepts `client_secret_post` or `client_secret_basic`) |

## Security & Resource Boundaries

- **Same security perimeter as `drive9 mcp`**: Only the 10 filesystem and search tools (`drive9_ls`, `drive9_stat`, `drive9_read`, `drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`, `drive9_grep`, `drive9_find`) are exposed. Delegated vault tokens (`vt_` / `vault_`), vault secret endpoints, and admin APIs are unreachable.
- **Native `fs_scoped` enforcement, MCP-only audience boundary & cluster-wide revocation**: Every OAuth `access_token` is persisted as a real `fs_scoped` `tenant_api_keys` credential (`issued_by_provider = "mcp_oauth"`), restricted exclusively to its bound `/mcp` or `/v1/mcp` resource (rejected on non-MCP `/v1/*` and `/v2/*` REST routes), inheriting tenant storage quotas, path-prefix authorization (`pkg/server/fs_authorization.go`), and cross-pod outbox cache invalidation (`TenantNotifyWorkAPIKeyCacheCleanup`) immediately upon refresh rotation, replay detection, `POST /oauth/revoke`, or `POST /v1/tokens/revoke` / `DELETE /v1/tokens/{id}` (which also revokes the owning OAuth grant family).
- **Privilege-escalation & lifetime-extension protection**: OAuth-minted access tokens cannot authorize nested OAuth grants. Authorizing with an existing `fs_scoped` or expiring API key enforces that the requested workspace prefix and read/write operations are a subset of the source key's permissions, caps derived `access_token` and `refresh_token` lifetimes to the source key's expiration, and cascades source-key revocation immediately to all derived OAuth codes, grants, and access tokens.
- **Fail-closed OIDC workspace provisioning & reconciliation**: Managed OIDC workspace creation reserves `tenant_external_bindings` before cluster provisioning, resumes connection-ready or `provisioning` workspaces in place, and reconciles failed or stale-pending bindings against upstream clusters (`ListManagedClusters` by `drive9.ai/tenant_id` label or local schema cleanup) before releasing a binding; whenever upstream creation outcome or deprovisioning cannot yet be verified, the binding is retained (`503`) so retries do not issue duplicate cluster creations.
