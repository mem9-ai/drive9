package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/tenant/token"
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
		name              string
		ttlRaw            string
		ttlGiven          bool
		graceRaw          string
		graceGiven        bool
		graceSecondsRaw   string
		graceSecondsGiven bool
		asJSON            bool
		printOnly         bool
	)
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprintln(os.Stdout, tokenRefreshUsage())
			return nil
		case "--ttl":
			if i+1 >= len(args) {
				return fmt.Errorf("--ttl requires a value")
			}
			i++
			ttlRaw = args[i]
			ttlGiven = true
		case "--grace":
			if i+1 >= len(args) {
				return fmt.Errorf("--grace requires a value")
			}
			i++
			graceRaw = args[i]
			graceGiven = true
		case "--grace-seconds":
			if i+1 >= len(args) {
				return fmt.Errorf("--grace-seconds requires a value")
			}
			i++
			graceSecondsRaw = args[i]
			graceSecondsGiven = true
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
			// The positional is a context name, never a secret. Refuse a bearer
			// here without echoing it, the same rule `token revoke` follows.
			if strings.HasPrefix(args[i], token.TokenPrefix) || strings.HasPrefix(args[i], token.LegacyTokenPrefix) {
				return fmt.Errorf("refusing a token secret in argv; pass a context name, or set %s", EnvAPIKey)
			}
			name = args[i]
		}
	}
	if asJSON && printOnly {
		return fmt.Errorf("--json and --print are mutually exclusive")
	}
	if graceGiven && graceSecondsGiven {
		return fmt.Errorf("use either --grace or --grace-seconds, not both")
	}
	// A flag that was set but empty is a script bug, not a request. Treating
	// --grace "" as omitted would rotate with no grace and revoke the live
	// credential immediately.
	if err := rejectEmptyOption("ttl", strings.TrimSpace(ttlRaw), ttlGiven); err != nil {
		return err
	}
	if err := rejectEmptyOption("grace", strings.TrimSpace(graceRaw), graceGiven); err != nil {
		return err
	}
	if err := rejectEmptyOption("grace-seconds", strings.TrimSpace(graceSecondsRaw), graceSecondsGiven); err != nil {
		return err
	}
	var ttlSeconds int64
	if ttlGiven {
		ttl, err := time.ParseDuration(ttlRaw)
		if err != nil {
			return fmt.Errorf("invalid --ttl %q: %w", ttlRaw, err)
		}
		if ttl < time.Second {
			return fmt.Errorf("--ttl must be at least 1s")
		}
		ttlSeconds = int64(ttl / time.Second)
	}
	graceSeconds, err := parseRefreshGraceSeconds(strings.TrimSpace(graceRaw), graceGiven, strings.TrimSpace(graceSecondsRaw), graceSecondsGiven)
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
	// even when the local context cannot be rewritten or stdout cannot be written:
	// persist, emit once, and report both failures afterwards.
	var saveErr error
	if target.ContextName != "" {
		saveErr = applyRefreshedToken(target, resp)
	}
	output, err := renderTokenRefreshOutput(resp, target, saveErr == nil, printOnly, asJSON)
	if err != nil {
		return err
	}
	_, writeErr := fmt.Fprint(os.Stdout, output)
	if target.ContextName == "" {
		_, _ = fmt.Fprintln(os.Stderr, "note: the credential came from the environment, so nothing local was updated; export the new token yourself")
	}
	if graceSeconds > 0 && resp.GraceSeconds == 0 {
		_, _ = fmt.Fprintln(os.Stderr, "note: the server granted no grace window; the previous token stopped working at the rotation")
	}
	if writeErr != nil || saveErr != nil {
		return tokenRefreshPersistError(target, writeErr, saveErr)
	}
	return nil
}

// renderTokenRefreshOutput builds the whole response body before anything is
// written, so a write failure is one error and a half-written token cannot be
// mistaken for a complete one.
func renderTokenRefreshOutput(resp *client.RefreshTokenResponse, target refreshTokenTarget, saved bool, printOnly, asJSON bool) (string, error) {
	var out strings.Builder
	switch {
	case printOnly:
		out.WriteString(resp.Token)
		out.WriteString("\n")
	case asJSON:
		data, err := json.MarshalIndent(resp, "", "  ")
		if err != nil {
			return "", fmt.Errorf("encode token refresh response: %w", err)
		}
		out.Write(data)
		out.WriteString("\n")
	default:
		fmt.Fprintf(&out, "token=%s\n", resp.Token)
		if resp.ExpiresAt != nil {
			fmt.Fprintf(&out, "expires_at=%s\n", resp.ExpiresAt.Format(time.RFC3339))
		}
		fmt.Fprintf(&out, "grace_seconds=%d\n", resp.GraceSeconds)
		if resp.PreviousExpiresAt != nil {
			fmt.Fprintf(&out, "previous_expires_at=%s\n", resp.PreviousExpiresAt.Format(time.RFC3339))
		}
		if target.ContextName != "" && saved {
			fmt.Fprintf(&out, "context=%s\n", target.ContextName)
		}
	}
	return out.String(), nil
}

// tokenRefreshPersistError reports the two ways a committed rotation can fail to
// reach the caller. Neither is retryable: the server has rotated the credential,
// and the superseded token can never refresh again, so the message says what is
// committed rather than suggesting a rerun.
func tokenRefreshPersistError(target refreshTokenTarget, writeErr, saveErr error) error {
	var problems []string
	if writeErr != nil {
		problems = append(problems, fmt.Sprintf("writing the replacement token to stdout failed: %v", writeErr))
	}
	if saveErr != nil {
		problems = append(problems, fmt.Sprintf("the local context %q could not be saved: %v", target.ContextName, saveErr))
	}
	return fmt.Errorf("token refreshed, but %s; the server-side rotation is committed", strings.Join(problems, " and "))
}

// parseRefreshGraceSeconds validates the requested rotation grace, which the
// server bounds at 24h. A negative value is rejected here because the server
// would answer 400 for it anyway, and zero means "revoke the old token now". The
// caller has already rejected an empty flag value, so presence is explicit.
func parseRefreshGraceSeconds(graceRaw string, graceGiven bool, graceSecondsRaw string, graceSecondsGiven bool) (int64, error) {
	if graceSecondsGiven {
		seconds, err := strconv.ParseInt(graceSecondsRaw, 10, 64)
		if err != nil || seconds < 0 {
			return 0, fmt.Errorf("--grace-seconds must be a non-negative integer")
		}
		if seconds > maxTokenRefreshGraceSeconds {
			return 0, fmt.Errorf("--grace-seconds must be at most %d", maxTokenRefreshGraceSeconds)
		}
		return seconds, nil
	}
	if !graceGiven {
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
	// Resolve the environment fallbacks up front: the scrub has to run on every
	// path, and a named context may inherit its server from DRIVE9_SERVER.
	resolved := ResolveCredentials()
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
		return refreshTokenTarget{
			Server:      namedContextServer(entry, resolved, cfg),
			APIKey:      entry.APIKey,
			Type:        entry.Type,
			ContextName: name,
		}, nil
	}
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
