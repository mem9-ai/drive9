package cli

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// maxTokenRefreshGraceSeconds mirrors the server's rotation-grace ceiling (24h)
// so an over-limit value fails locally instead of costing a round-trip.
const maxTokenRefreshGraceSeconds int64 = 24 * 60 * 60

// refreshTokenTarget is the credential a rotation presents, plus the local
// context that should be rewritten with the replacement.
type refreshTokenTarget struct {
	Server string
	APIKey string
	// Type is the principal kind of APIKey, so a successful rotation only
	// rewrites the entry that still holds the credential it superseded.
	Type PrincipalType
	// ContextName names the local context to update on success. It is empty
	// when the credential came from the environment, where nothing local can be
	// rewritten and the caller has to export the new token itself.
	ContextName string
}

// TokenRefresh rotates the caller's own credential and stores the replacement
// in the local context that held the old one.
//
//	drive9 token refresh                      rotate the active credential
//	drive9 token refresh ci-deploy --grace 1h rotate a named context, keeping
//	                                          the old token alive for an hour
func TokenRefresh(args []string) error {
	var (
		name            string
		ttlRaw          string
		graceRaw        string
		graceSecondsRaw string
		asJSON          bool
		printOnly       bool
	)
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprint(os.Stdout, tokenRefreshUsage())
			return nil
		case "--ttl":
			if i+1 >= len(args) {
				return fmt.Errorf("--ttl requires a value")
			}
			i++
			ttlRaw = args[i]
		case "--grace":
			if i+1 >= len(args) {
				return fmt.Errorf("--grace requires a value")
			}
			i++
			graceRaw = args[i]
		case "--grace-seconds":
			if i+1 >= len(args) {
				return fmt.Errorf("--grace-seconds requires a value")
			}
			i++
			graceSecondsRaw = args[i]
		case "--json":
			asJSON = true
		case "--print", "--token-only":
			printOnly = true
		default:
			if strings.HasPrefix(args[i], "-") {
				return fmt.Errorf("unknown flag %q\n%s", args[i], tokenRefreshUsage())
			}
			if name != "" {
				return fmt.Errorf("unexpected argument %q\n%s", args[i], tokenRefreshUsage())
			}
			name = args[i]
		}
	}
	if asJSON && printOnly {
		return fmt.Errorf("--json and --print are mutually exclusive")
	}
	if graceRaw != "" && graceSecondsRaw != "" {
		return fmt.Errorf("use either --grace or --grace-seconds, not both")
	}
	var ttlSeconds int64
	if ttlRaw != "" {
		ttl, err := time.ParseDuration(ttlRaw)
		if err != nil {
			return fmt.Errorf("invalid --ttl %q: %w", ttlRaw, err)
		}
		if ttl < time.Second {
			return fmt.Errorf("--ttl must be at least 1s")
		}
		ttlSeconds = int64(ttl / time.Second)
	}
	graceSeconds, err := parseRefreshGraceSeconds(graceRaw, graceSecondsRaw)
	if err != nil {
		return err
	}
	target, err := resolveRefreshTokenTarget(name)
	if err != nil {
		return err
	}
	resp, err := client.New(target.Server, target.APIKey).RefreshToken(context.Background(), client.RefreshTokenRequest{
		TTLSeconds:   ttlSeconds,
		GraceSeconds: graceSeconds,
	})
	if err != nil {
		return fmt.Errorf("token refresh failed: %w", err)
	}
	if resp == nil {
		return fmt.Errorf("token refresh response is empty")
	}
	if resp.Token == "" {
		return fmt.Errorf("token refresh response carries no token")
	}
	// The server has already rotated, so the replacement has to reach the caller
	// even when the local context cannot be rewritten: store it, print the
	// response, and only then report a save failure.
	var saveErr error
	if target.ContextName != "" {
		saveErr = applyRefreshedToken(target, resp)
	}

	switch {
	case printOnly:
		_, _ = fmt.Fprintln(os.Stdout, resp.Token)
	case asJSON:
		if err := writeJSON(resp); err != nil {
			return err
		}
	default:
		_, _ = fmt.Fprintf(os.Stdout, "token=%s\n", resp.Token)
		if resp.ExpiresAt != nil {
			_, _ = fmt.Fprintf(os.Stdout, "expires_at=%s\n", resp.ExpiresAt.Format(time.RFC3339))
		}
		_, _ = fmt.Fprintf(os.Stdout, "grace_seconds=%d\n", resp.GraceSeconds)
		if resp.PreviousExpiresAt != nil {
			_, _ = fmt.Fprintf(os.Stdout, "previous_expires_at=%s\n", resp.PreviousExpiresAt.Format(time.RFC3339))
		}
		if target.ContextName != "" && saveErr == nil {
			_, _ = fmt.Fprintf(os.Stdout, "context=%s\n", target.ContextName)
		}
	}
	if target.ContextName == "" {
		_, _ = fmt.Fprintln(os.Stderr, "note: the credential came from the environment, so nothing local was updated; export the new token yourself")
	}
	if graceSeconds > 0 && resp.GraceSeconds == 0 {
		_, _ = fmt.Fprintln(os.Stderr, "note: the server granted no grace window; the previous token stopped working at the rotation")
	}
	if saveErr != nil {
		return fmt.Errorf("token refreshed but the local context %q could not be saved: %w; the new token was printed above, store it yourself", target.ContextName, saveErr)
	}
	return nil
}

// parseRefreshGraceSeconds validates the requested rotation grace, which the
// server bounds at 24h. A negative value is rejected here because the server
// would answer 400 for it anyway, and zero means "revoke the old token now".
func parseRefreshGraceSeconds(graceRaw, graceSecondsRaw string) (int64, error) {
	if graceSecondsRaw != "" {
		seconds, err := strconv.ParseInt(strings.TrimSpace(graceSecondsRaw), 10, 64)
		if err != nil || seconds < 0 {
			return 0, fmt.Errorf("--grace-seconds must be a non-negative integer")
		}
		if seconds > maxTokenRefreshGraceSeconds {
			return 0, fmt.Errorf("--grace-seconds must be at most %d", maxTokenRefreshGraceSeconds)
		}
		return seconds, nil
	}
	if graceRaw == "" {
		return 0, nil
	}
	grace, err := time.ParseDuration(graceRaw)
	if err != nil {
		return 0, fmt.Errorf("invalid --grace %q: %w", graceRaw, err)
	}
	if grace < 0 {
		return 0, fmt.Errorf("--grace must not be negative")
	}
	// A positive window that truncates to zero would ask the server for no grace
	// at all, which is the opposite of what the caller asked for.
	if grace > 0 && grace < time.Second {
		return 0, fmt.Errorf("--grace must be at least 1s")
	}
	if grace > time.Duration(maxTokenRefreshGraceSeconds)*time.Second {
		return 0, fmt.Errorf("--grace must be at most %s", time.Duration(maxTokenRefreshGraceSeconds)*time.Second)
	}
	return int64(grace / time.Second), nil
}

// resolveRefreshTokenTarget picks the credential to rotate: a named context when
// one is given, otherwise whatever the active credential resolver selects.
func resolveRefreshTokenTarget(name string) (refreshTokenTarget, error) {
	name = strings.TrimSpace(name)
	if name != "" {
		cfg := loadConfig()
		entry := cfg.Contexts[name]
		if entry == nil {
			return refreshTokenTarget{}, fmt.Errorf("context %q not found; run drive9 ctx list", name)
		}
		if entry.Type != PrincipalOwner && entry.Type != PrincipalFSScoped {
			return refreshTokenTarget{}, fmt.Errorf("context %q is %s; only owner and fs_scoped credentials can be refreshed", name, entry.Type)
		}
		if strings.TrimSpace(entry.APIKey) == "" {
			return refreshTokenTarget{}, fmt.Errorf("context %q has no API key", name)
		}
		server := entry.Server
		if server == "" {
			server = cfg.ResolveServer()
		}
		return refreshTokenTarget{Server: server, APIKey: entry.APIKey, Type: entry.Type, ContextName: name}, nil
	}
	resolved := ResolveCredentials()
	if resolved.Kind != CredentialOwner && resolved.Kind != CredentialFSScoped {
		return refreshTokenTarget{}, fmt.Errorf("token refresh needs an owner or fs_scoped credential; set %s or select a context with drive9 ctx use", EnvAPIKey)
	}
	target := refreshTokenTarget{Server: resolved.Server, APIKey: resolved.APIKey, Type: PrincipalOwner}
	if resolved.Kind == CredentialFSScoped {
		target.Type = PrincipalFSScoped
	}
	if contextName, ok := strings.CutPrefix(resolved.CredSource, "config:"); ok {
		target.ContextName = contextName
	}
	return target, nil
}

// applyRefreshedToken rewrites the local context that held the rotated
// credential. Scopes and the credential kind do not change across a rotation, so
// only the secret and its expiry move.
func applyRefreshedToken(target refreshTokenTarget, resp *client.RefreshTokenResponse) error {
	cfg := loadConfig()
	entry := cfg.Contexts[target.ContextName]
	if entry == nil {
		return fmt.Errorf("context %q is gone", target.ContextName)
	}
	// The context was resolved one round trip ago. Rewrite only the entry that
	// still holds the credential this rotation superseded, so a concurrent
	// remove-and-re-add of the same name cannot inherit a token minted for
	// another server or principal.
	if entry.APIKey != target.APIKey || entry.Type != target.Type {
		return fmt.Errorf("context %q changed while the token was being rotated", target.ContextName)
	}
	entry.APIKey = resp.Token
	entry.ExpiresAt = timeValue(resp.ExpiresAt)
	return saveConfig(cfg)
}

func tokenRefreshUsage() string {
	return `usage: drive9 token refresh [name] [flags]

rotate the caller's own token and print the replacement. The credential that
presented the request is superseded: it cannot refresh again, and it stops
authenticating when the grace window closes (immediately when no grace is
asked for). With [name], that locally saved context is rotated and updated;
without it, the active credential is used and a context that supplied it is
updated too.

flags:
  --ttl DURATION          lifetime of the new token, e.g. 24h (default: server policy)
  --grace DURATION        keep the superseded token usable for this long, max 24h
  --grace-seconds N       same window in whole seconds, 0..86400
  --json                  print the full JSON response
  --print                 print only the new bearer token
  --token-only            alias for --print

The grace window the server grants is echoed back and may be shorter than the
requested one: it is clamped to the replaced token's own remaining lifetime.

examples:
  drive9 token refresh --grace 1h
  drive9 token refresh ci-deploy --ttl 24h --grace 1h --json
  drive9 token refresh --print > /run/secrets/drive9-token`
}
