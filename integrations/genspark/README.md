# Drive9 connector for a Genspark private pilot

Expose the existing Drive9 MCP list, read, write, remove and search tools at
`POST /mcp` over stateless Streamable HTTP. Every request requires HTTPS and a
connector access token. One authenticated user gets one provider-managed
tenant, shared across that user's grants. The tools operate under `/genspark`
with a Drive9 filesystem credential restricted to that prefix. Customers use
the provider login and consent screen; organization keys stay on the server.

## Pilot deployment

Use a private Apache HTTPS virtual host with **mod_wsgi and mod_auth_openidc**
(or an equivalent WSGI host which authenticates the browser in the server
and sets the WSGI environment directly). Protect **/authorize** with OIDC,
restrict access to pilot users, and set REMOTE_USER to a stable, issuer-bound
subject such as the OIDC plugin's sub@issuer. Email and display names can
change or be reassigned. Serve discovery, /token, /revoke and /mcp without an
interactive login challenge. Forward the Authorization header to mod_wsgi
(`WSGIPassAuthorization On`). The connector returns 401 for an absent
REMOTE_USER and never reads an HTTP identity header. Apache reverse proxy to
Waitress is unsupported. Keep the WSGI process inaccessible by other routes.
This deployment prerequisite must be verified with the actual identity provider.

Install `integrations/vercel/requirements.txt` in the WSGI virtual environment,
add the repository root to its Python path, and mount the WSGI script at the
origin root. The script entry point is:

```python
from integrations.genspark.connector import from_env

application = from_env()
```

Configure these process variables through the service's secret/config manager.

| Setting | Value |
| --- | --- |
| CONNECTOR_ORIGIN | Canonical external HTTPS origin, no trailing slash |
| GENSPARK_CLIENT_ID, GENSPARK_REDIRECT_URI | One pre-registered public MCP client and its exact HTTPS callback |
| DRIVE9_MCP_BINARY | Absolute path to the trusted MCP-enabled CLI built from PR 1153 |
| DRIVE9_SERVER | HTTPS Drive9 API supporting managed tenant creation |
| DRIVE9_PUBLIC_KEY, DRIVE9_PRIVATE_KEY | Provider credentials for a dedicated billing-enabled test organization |
| GENSPARK_DB | Durable SQLite file in a private directory on this host |
| GENSPARK_ENCRYPTION_KEY, GENSPARK_SESSION_SECRET | Persistent Fernet key and a separate high-entropy cookie signing secret |

Set a private process umask, protect the database and backups, and retain both
keys across restarts. Set provider-side quotas and bound WSGI concurrency.
Remote credential issuance runs outside SQLite write transactions. Concurrent
renewals compare and update the cached credential; only the winner is used.
The CLI child receives only its server URL, scoped key and isolated HOME;
arguments are fixed and file paths are JSON data. Each call has a 45-second
deadline and an 8 MiB output limit. The private pilot supports the CLI's
2025-03-26 and 2025-06-18 protocol revisions, one JSON response per request.

## Connect and disconnect

In an organization that enables custom MCP, configure the remote URL as
CONNECTOR_ORIGIN followed by /mcp. The client must support an explicitly
registered client ID, Authorization Code with S256 PKCE and HTTPS callbacks.
The connector advertises its protected resource and authorization metadata.
Confirm the client's actual redirect URI, resource discovery, consent and
refresh behavior before listing anything. Dynamic client registration and
Genspark-issued installation identity are outside this implementation.

On consent and code exchange the connector records a reservation before
calling the admin API. A known pre-allocation rejection allows retry. An
ambiguous outcome leaves the subject reserved and returns an error rather
than creating a second tenant. An operator must reconcile the upstream
allocation with the ledger before clearing an unresolved reservation.
Retrying after a known tenant allocation reuses its stored owner credential.

Access tokens last one hour. Refresh rotates both tokens atomically and the
previous pair becomes invalid. Reuse of a spent refresh token revokes its whole grant family. Separate consents remain valid. Upgrading from the earlier pilot ledger requires fresh consent and preserves tenants and files. A scoped Drive9 credential is replaced on
use after 29 days, ahead of the 30-day expiry. Idle refresh grants expire
after 30 days; a new consent for the same subject reuses the tenant.
POST /revoke with client_id and either current token revokes that grant.
Verify that disconnect in Genspark actually calls /revoke and that both
previous tokens are rejected. Simply dropping a token on the client leaves
the server grant active until expiry. If Genspark omits revocation, provide a
user-authenticated revocation flow before relying on its disconnect action.
A rotated Drive9 credential remains valid on Drive9 until its own expiry;
the connector keeps it server-side and switches to the replacement.
Other independent grants remain active. Revocation preserves all files.
No deletion, billing, public listing, or platform-specific uninstall callback
is implemented here.

## Verification

From the repository root run:

```sh
TEST_DRIVE9_MCP_BINARY=/absolute/path/to/drive9 python -m unittest integrations.genspark.test_connector -v
```

The suite exercises two authenticated fixture users, the HTTP transport and a
real MCP CLI against a loopback Drive9 API fixture. Before live use, test the
host's OIDC login and whether Genspark calls /token and /mcp server-side.
Requests with an Origin other than the connector origin receive 403. Test
two separate Genspark users, disconnect/revocation and a
second client reading the same file against an authorized test organization.
