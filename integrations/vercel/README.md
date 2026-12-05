# Drive9 on Vercel Marketplace (private preview)

This provider implements the native Storage integration. Installing records the Vercel installation. Creating a resource provisions a separate Drive9 tenant under the provider's test organization. Connecting the resource to a project supplies `DRIVE9_SERVER` and a filesystem-scoped `DRIVE9_API_KEY` for read, list, search, write and delete. Keep these variables server-side. Drive9's owner key and TiDB Cloud organization credentials stay with the provider.

## Run the provider

Use Python 3.11 or later and one persistent host with a writable SQLite volume. Run from this directory:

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
| DRIVE9_SERVER | Trusted HTTPS Drive9 API origin |
| DRIVE9_PUBLIC_KEY, DRIVE9_PRIVATE_KEY | Control-plane credentials for a dedicated provider-managed test organization |

Terminate HTTPS at a reverse proxy and route the Marketplace base URL to this process. Preserve the Authorization and Idempotency-Key headers. Store the encryption key separately from database backups. The service requires outbound HTTPS to Vercel's Marketplace JWKS and the configured Drive9 server.

## Install in a Vercel test team

Register a **private native integration**, configure its Marketplace API base URL, and add one **Storage** product with slug **drive9** and empty metadata schema (`{"type":"object","properties":{}}`). Enable resource-level plans. The provider advertises **free-test** at $0 with no payment method. It sends no invoices. Keep the preview private and use a dedicated test organization with provider-side quotas. The project token lasts 30 days, so use a fresh test resource for a later trial.

Install into the test team, create a Drive9 resource and connect a disposable project. Inspect the environment variable **names** in project settings. From server-side project code, write and read back a test file using the Drive9 SDK. Resource removal requests deletion of the corresponding tenant. Uninstall with existing resources requires explicit cascading deletion. A successful Drive9 deletion response can mean that background storage cleanup is still running.

The free plan sets the dedicated tenant spending-limit request to zero. Shared tenant backends may ignore this field. Provider infrastructure use can still incur costs. Public listing and paid plans require separate configuration and partner review.

## Retries and recovery

The SQLite ledger binds every resource to one installation and every installation to a signed Vercel account. A repeated create with the same idempotency key returns the same resource. Without the header, a live resource name identifies a retry. Drive9 allocates the tenant before it becomes ready; retrying the same request after a 503 resumes scoped credential issuance.

If the provider loses the response to `POST /v1/provision`, it preserves the reservation and declines to allocate again. Before releasing such a reservation, an operator must reconcile the test organization's tenant inventory with the request, including cleaning up any orphaned tenant. If Drive9 accepts deletion but its response is lost, retain the ledger entry until remote deletion has been confirmed. Back up state before manual reconciliation.

The tests use signed local JWTs and a loopback TLS Drive9 fixture. A Vercel private installation verifies the external callbacks, project variable injection, deployed filesystem access and provider permissions.

[Native integration setup](https://vercel.com/docs/integrations/create-integration/marketplace-product) · [Partner API reference](https://vercel.com/docs/integrations/create-integration/marketplace-api/reference/partner)
