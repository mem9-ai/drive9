# TiDB Cloud Filesystem on Vercel Marketplace (private preview)

This provider implements the native Storage integration. Installing records the Vercel installation. Creating a resource provisions a separate TiDB Cloud Filesystem tenant under the provider's test organization. Connecting the resource to a project supplies `DRIVE9_SERVER` and a filesystem-scoped `DRIVE9_API_KEY` for read, list, search, write and delete. Keep these variables server-side. TiDB Cloud Filesystem's owner key and TiDB Cloud organization credentials stay with the provider.

## Run the provider

Use Python 3.11 or later and one persistent POSIX host with a writable SQLite volume. Run from this directory:

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -v
waitress-serve --listen=127.0.0.1:8080 --call provider:from_env
```

Supply these settings through the host's secret manager before starting:

| Setting | Value |
| --- | --- |
| VERCEL_INTEGRATION_ID | Integration ID from the Vercel integration console, used as the expected OIDC audience |
| MARKETPLACE_DATABASE | Absolute SQLite file path on a private persistent volume |
| MARKETPLACE_ENCRYPTION_KEY | Persistent Fernet key generated with `cryptography.fernet.Fernet.generate_key()` |
| DRIVE9_SERVER | Trusted HTTPS TiDB Cloud Filesystem API origin |
| DRIVE9_PUBLIC_KEY, DRIVE9_PRIVATE_KEY | Admin tenant API credentials for a dedicated, billing-enabled TiDB Cloud test organization |

Terminate HTTPS at a reverse proxy and route the Marketplace base URL to this process. Preserve the Authorization and Idempotency-Key headers. Store the encryption key separately from database backups. The service requires outbound HTTPS to Vercel's Marketplace JWKS and the configured TiDB Cloud Filesystem server.

## Install in a Vercel test team

Register a **private native integration**, configure its Marketplace API base URL, and add one **Storage** product with slug **drive9** and empty metadata schema (`{"type":"object","properties":{}}`). Enable resource-level plans. The provider advertises **free-test** at $0 with no payment method. It sends no invoices. Both resource creation and deletion use the TiDB Cloud Filesystem admin tenant API. Free TiDB Cloud provider organizations receive a setup error before allocation. A Vercel customer needs no TiDB Cloud account. Keep the preview private and use a dedicated test organization with provider-side quotas. The project token lasts 30 days, so use a fresh test resource for a later trial.

Install into the test team, create a TiDB Cloud Filesystem resource and connect a disposable project. Inspect the environment variable **names** in project settings. From server-side project code, write and read back a test file using the TiDB Cloud Filesystem SDK. Resource removal requests deletion of the corresponding tenant. Uninstall with existing resources requires explicit cascading deletion. A successful TiDB Cloud Filesystem deletion response can mean that background storage cleanup is still running.

The free plan sets the dedicated tenant spending-limit request to zero. Shared tenant backends may ignore this field. Provider infrastructure use can still incur costs. Public listing and paid plans require separate configuration and partner review.

## Retries and recovery

Per-installation file locks serialize mutations on the host. A concurrent mutation can receive a retryable 503. Other installations and read-only requests can continue during TiDB Cloud Filesystem calls. The SQLite ledger binds every resource to one installation and every installation to a signed Vercel account. A repeated create with the same idempotency key returns the same resource. Once a credential has been published, creating the same name without an idempotency key previously bound to that allocation returns 409. TiDB Cloud Filesystem allocates the tenant before it becomes ready; retrying the unfinished name after a 503 resumes scoped credential issuance, including when the UI supplies a new key. The installation must finish or remove this pending allocation before creating another name. Confirmed pre-allocation rejections such as an unsupported free provider organization release the reservation. Other 4xx responses can occur after allocation and retain the reservation for reconciliation.

If the provider loses the response to `POST /v1/admin/tenants`, it preserves the reservation and declines to allocate again. Before releasing such a reservation, an operator must reconcile the test organization's tenant inventory with the request, including cleaning up any orphaned tenant. Deletion uses the provider organization credentials and the recorded tenant ID. After a lost deletion response, retrying reconciles an accepted delete or TiDB Cloud Filesystem’s tenant-not-found response. Authorization failures and unrelated 404s retain the ledger entry. An empty free-plan installation returns finalized immediately. Back up state before manual reconciliation.

The tests use signed local JWTs and a loopback TLS TiDB Cloud Filesystem fixture. A Vercel private installation verifies the external callbacks, project variable injection, deployed filesystem access and provider permissions.

[Native integration setup](https://vercel.com/docs/integrations/create-integration/marketplace-product) · [Partner API reference](https://vercel.com/docs/integrations/create-integration/marketplace-api/reference/partner)

## Open the private preview dashboard

Configure `VERCEL_INTEGRATION_CLIENT_SECRET` through the service secret manager and set **Redirect Login URL** to the public HTTPS origin plus `/callback`. Use **Open in Provider** in Vercel. The server exchanges the authorization code with Vercel, verifies the user token and opens a read-only status page for administrators of the installed integration. Without this setting both browser routes return 503. Resource API callbacks continue to use their existing bearer authentication.

Only the callback accepts Vercel login codes. The browser receives an encrypted, authenticated dashboard cookie valid for at most ten minutes and bounded by the Vercel identity token's expiration. The provider discards the upstream tokens. Terminate TLS at the trusted proxy and configure every access log and tracing layer to omit callback query strings, cookies and token exchange payloads. Verify a real installation, a specific resource and isolation between installations before distributing the integration.
