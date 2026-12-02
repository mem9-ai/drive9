package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// fsClientWarmTimeout caps the synchronous /v1/status fetch issued by
// upload-bearing commands so a slow or unreachable server can't stall the
// CLI. On timeout the client just falls back to compiled defaults; one
// extra multipart RTT is preferable to hanging the CLI.
const fsClientWarmTimeout = 3 * time.Second

// NewFromEnv returns a tenant API-key client for the drive9 fs plane
// (drive9 fs cp/cat/ls/mv/rm/sh/grep/find/stat). Tenant API keys include
// legacy owner keys and workspace-zone fs_scoped keys; both travel through
// DRIVE9_API_KEY / owner contexts and are distinguished server-side.
//
// Delegated vault capability tokens (DRIVE9_VAULT_TOKEN) are not accepted on
// fs endpoints. If a vault token is the only resolvable credential, this
// returns a client whose API key is empty and the request fails server-side.
// Callers that need a clearer error should check Kind themselves before
// dispatch; retaining the lenient shape keeps parity with the pre-resolver
// behaviour (which also returned an empty key).
//
// Credential resolution goes through the unified resolver: env credentials
// override config credentials, while the active context's server URL wins
// over DRIVE9_SERVER. Resolver reads still use Unsetenv-after-read.
//
// NewFromEnv intentionally does NOT warm the /v1/status cache: read-only
// commands (ls/cat/stat/rm/grep/find) don't need the upload threshold and
// shouldn't pay an extra RTT (or wait on a slow server) before issuing
// their actual request. Upload-bearing commands should call
// NewFromEnvWithWarm.
func NewFromEnv() *client.Client {
	r := ResolveCredentials()
	apiKey := ""
	if r.Kind == CredentialOwner || r.Kind == CredentialFSScoped {
		apiKey = r.APIKey
	}
	return newPacingClient(r.Server, apiKey)
}

// newPacingClient builds a client for a one-shot command with the bounded pacing
// retry enabled. A command has no caller that can act on an admission refusal, so
// a brief 429/Retry-After on an idempotent request is waited out instead of
// failing the command; writes are never retried. The FUSE mount builds its own
// client and keeps retrying at its own layer.
func newPacingClient(server, apiKey string) *client.Client {
	c := client.New(server, apiKey)
	c.EnablePacingRetry()
	return c
}

// NewFromEnvWithWarm is NewFromEnv plus a synchronous /v1/status warm,
// bounded by fsClientWarmTimeout. Use this from commands that perform
// uploads (cp, secret put, anything that may hit the simple-PUT vs V2
// multipart split) so the very first upload picks up the server's
// configured inline_threshold instead of the local fallback.
//
// A failed warm leaves the client unflagged: subsequent client methods
// that themselves call Warm/MaxUploadBytes/SmallFileThreshold will retry,
// rather than caching the failure forever.
func NewFromEnvWithWarm() *client.Client {
	c := NewFromEnv()
	ctx, cancel := context.WithTimeout(context.Background(), fsClientWarmTimeout)
	defer cancel()
	c.Warm(ctx)
	return c
}

func newFSClientForContext(name string) (*client.Client, error) {
	r := ResolveCredentials()
	cfg := loadCredentialConfigSnapshot()
	ctx := cfg.Contexts[name]
	if ctx == nil {
		return nil, fmt.Errorf("context %q not found; run: drive9 ctx ls", name)
	}

	server := namedContextServer(ctx, r, cfg)

	switch ctx.Type {
	case PrincipalOwner, PrincipalFSScoped:
		if ctx.APIKey == "" {
			return nil, fmt.Errorf("context %q has no API key", name)
		}
		return newPacingClient(server, ctx.APIKey), nil
	case PrincipalDelegated:
		return nil, fmt.Errorf("context %q is delegated; fs commands require an owner or fs_scoped context", name)
	default:
		return nil, fmt.Errorf("context %q has unsupported type %q", name, ctx.Type)
	}
}

// namedContextServer resolves the server for a named context. It never falls back
// to the active context's server: the credential in play belongs to the named
// context, and sending it where the active context points would hand one
// context's secret to another context's deployment.
func namedContextServer(entry *Context, resolved ResolvedCredentials, cfg *Config) string {
	if entry != nil && entry.Server != "" {
		return entry.Server
	}
	if resolved.envServer != "" {
		return resolved.envServer
	}
	if cfg != nil && cfg.Server != "" {
		return cfg.Server
	}
	return defaultServerURL
}

func fsClientForRemoteArg(defaultClient *client.Client, raw string) (*client.Client, string, string, bool, error) {
	loc, err := Parse(raw)
	if err != nil {
		return nil, "", "", false, err
	}
	if loc.Kind == KindObject {
		return nil, "", "", true, objectSchemeError(loc)
	}
	if loc.Kind == KindStdin {
		return defaultClient, raw, "", false, nil
	}
	if loc.Kind == KindLocal {
		loc = promoteBareFSArg(loc)
		if loc.Kind == KindLocal {
			// relative / C:/ : same as legacy ParseRemote ok=false
			return defaultClient, raw, "", false, nil
		}
	}
	if loc.Context == "" {
		return defaultClient, loc.Path, "", true, nil
	}
	c, err := newFSClientForContext(loc.Context)
	if err != nil {
		return nil, "", "", true, err
	}
	return c, loc.Path, loc.Context, true, nil
}
