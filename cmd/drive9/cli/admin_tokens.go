package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

const adminGenerateTokenTimeout = 30 * time.Second

func nextAdminTokenFlagValue(flagName string, args []string, i int) (string, error) {
	if i+1 >= len(args) {
		return "", fmt.Errorf("%s requires an argument", flagName)
	}
	val := args[i+1]
	if strings.HasPrefix(val, "--") || val == "-h" || val == "-help" {
		return "", fmt.Errorf("%s requires a value, got flag %q", flagName, val)
	}
	return val, nil
}

func rejectEmptyOption(name, val string, given bool) error {
	if given && val == "" {
		return fmt.Errorf("--%s must not be empty", name)
	}
	return nil
}

// parseRFC3339Flag parses one RFC3339 CLI time bound. time.Parse accepts
// numeric offsets RFC3339 forbids (hour > 23 or minute > 59), which would
// silently shift the instant once the client converts it to UTC; reject those
// here so every admin flag that takes a time bound shares the same strict
// contract.
func parseRFC3339Flag(name, raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	invalid := func() (time.Time, error) {
		return time.Time{}, fmt.Errorf("--%s must be an RFC3339 timestamp such as 2026-01-02T03:04:05Z", name)
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return invalid()
	}
	if strings.HasSuffix(raw, "Z") {
		return t, nil
	}
	if len(raw) < len("-07:00") {
		return invalid()
	}
	hours, _ := strconv.Atoi(raw[len(raw)-5 : len(raw)-3])
	minutes, _ := strconv.Atoi(raw[len(raw)-2:])
	if hours > 23 || minutes > 59 {
		return invalid()
	}
	return t, nil
}

func adminTenantGenerateToken(args []string) error {
	var (
		serverFlag      string
		serverGiven     bool
		regionCodeFlag  string
		regionCodeGiven bool
		publicKeyFlag   string
		publicKeyGiven  bool
		privateKeyFlag  string
		privateKeyGiven bool
		tenantID        string
		tenantIDGiven   bool
		keyName         string
		keyNameGiven    bool
		ttlRaw          string
		ttlGiven        bool
		scopes          []client.FSScopeGrant
		asJSON          bool
		tokenOnly       bool
		tokenOnlyFlag   string
	)
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help":
			_, _ = fmt.Fprintln(os.Stdout, adminTenantGenerateTokenUsage())
			return nil
		case "help":
			if i == 0 {
				_, _ = fmt.Fprintln(os.Stdout, adminTenantGenerateTokenUsage())
				return nil
			}
			return fmt.Errorf("unknown flag %q\n%s", args[i], adminTenantGenerateTokenUsage())
		case "--server":
			val, err := nextAdminTokenFlagValue("--server", args, i)
			if err != nil {
				return err
			}
			i++
			serverFlag = val
			serverGiven = true
		case "--region-code":
			val, err := nextAdminTokenFlagValue("--region-code", args, i)
			if err != nil {
				return err
			}
			i++
			regionCodeFlag = val
			regionCodeGiven = true
		case "--tidbcloud-public-key":
			val, err := nextAdminTokenFlagValue("--tidbcloud-public-key", args, i)
			if err != nil {
				return err
			}
			i++
			publicKeyFlag = val
			publicKeyGiven = true
		case "--tidbcloud-private-key":
			val, err := nextAdminTokenFlagValue("--tidbcloud-private-key", args, i)
			if err != nil {
				return err
			}
			i++
			privateKeyFlag = val
			privateKeyGiven = true
		case "--tenant-id":
			val, err := nextAdminTokenFlagValue("--tenant-id", args, i)
			if err != nil {
				return err
			}
			i++
			tenantID = val
			tenantIDGiven = true
		case "--key-name":
			val, err := nextAdminTokenFlagValue("--key-name", args, i)
			if err != nil {
				return err
			}
			i++
			keyName = val
			keyNameGiven = true
		case "--ttl":
			val, err := nextAdminTokenFlagValue("--ttl", args, i)
			if err != nil {
				return err
			}
			i++
			ttlRaw = val
			ttlGiven = true
		case "--allow":
			val, err := nextAdminTokenFlagValue("--allow", args, i)
			if err != nil {
				return err
			}
			i++
			scope, err := parseTokenAllow(val)
			if err != nil {
				return fmt.Errorf("invalid --allow %q: %w", val, err)
			}
			scopes = append(scopes, scope)
		case "--json":
			asJSON = true
		case "--print", "--token-only":
			tokenOnly = true
			tokenOnlyFlag = args[i]
		default:
			if attached, ok := strings.CutPrefix(args[i], "--key-name="); ok {
				keyName = attached
				keyNameGiven = true
				continue
			}
			return fmt.Errorf("unknown flag %q\n%s", args[i], adminTenantGenerateTokenUsage())
		}
	}

	if err := rejectEmptyOption("server", strings.TrimSpace(serverFlag), serverGiven); err != nil {
		return err
	}
	if err := rejectEmptyOption("region-code", strings.TrimSpace(regionCodeFlag), regionCodeGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("tidbcloud-public-key", strings.TrimSpace(publicKeyFlag), publicKeyGiven); err != nil {
		return err
	}
	if err := rejectEmptyFlag("tidbcloud-private-key", strings.TrimSpace(privateKeyFlag), privateKeyGiven); err != nil {
		return err
	}
	if err := rejectEmptyOption("tenant-id", strings.TrimSpace(tenantID), tenantIDGiven); err != nil {
		return err
	}
	if err := rejectEmptyOption("key-name", strings.TrimSpace(keyName), keyNameGiven); err != nil {
		return err
	}
	if err := rejectEmptyOption("ttl", strings.TrimSpace(ttlRaw), ttlGiven); err != nil {
		return err
	}
	if asJSON && tokenOnly {
		return fmt.Errorf("--json and %s are mutually exclusive", tokenOnlyFlag)
	}

	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return fmt.Errorf("--tenant-id is required\n%s", adminTenantGenerateTokenUsage())
	}
	if strings.ContainsAny(tenantID, " \t\r\n/?#\\") {
		return fmt.Errorf("tenant id %q contains an unsupported character", tenantID)
	}
	keyName = strings.TrimSpace(keyName)
	if len(keyName) > 64 {
		return fmt.Errorf("--key-name must be at most 64 bytes")
	}

	var ttlSeconds *int64
	if ttlGiven {
		ttl, err := time.ParseDuration(strings.TrimSpace(ttlRaw))
		if err != nil {
			return fmt.Errorf("invalid --ttl %q: %w", ttlRaw, err)
		}
		if ttl < time.Second {
			return fmt.Errorf("--ttl must be at least 1s")
		}
		if ttl > 8760*time.Hour {
			return fmt.Errorf("--ttl must be at most 8760h")
		}
		sec := int64(ttl / time.Second)
		ttlSeconds = &sec
	} else if len(scopes) > 0 {
		return fmt.Errorf("--ttl is required when --allow is specified")
	}

	target, err := resolveAdminTenantTarget(serverFlag, regionCodeFlag, tenantID, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return err
	}
	if target.Server == "" {
		return fmt.Errorf("server URL is required; pass --server or set %s", EnvServer)
	}

	ctx, cancel := context.WithTimeout(context.Background(), adminGenerateTokenTimeout)
	defer cancel()
	out, err := client.New(target.Server, "").AdminGenerateToken(ctx, client.AdminGenerateTokenRequest{
		TenantID:   target.TenantID,
		KeyName:    keyName,
		TTLSeconds: ttlSeconds,
		Scopes:     scopes,
		PublicKey:  target.PublicKey,
		PrivateKey: target.PrivateKey,
	})
	if err != nil {
		return quotaAPIError("generate tenant token", err)
	}

	var writeErr error
	switch {
	case tokenOnly:
		_, writeErr = fmt.Fprintln(os.Stdout, out.Token)
	case asJSON:
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		writeErr = enc.Encode(out)
	default:
		writeErr = printAdminGenerateTokenResponse(out)
	}
	if writeErr != nil {
		return fmt.Errorf("token %s was minted, but writing output failed: %w", emptyAsDash(out.TokenID), writeErr)
	}
	return nil
}

func printAdminGenerateTokenResponse(out *client.AdminGenerateTokenResponse) error {
	if out == nil {
		return fmt.Errorf("admin generate token response is empty")
	}
	expiresAt := "-"
	if out.ExpiresAt != nil && !out.ExpiresAt.IsZero() {
		expiresAt = out.ExpiresAt.UTC().Format(time.RFC3339)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "TENANT_ID\tTOKEN_ID\tKEY_NAME\tSCOPE_KIND\tEXPIRES_AT\tTOKEN")
	_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n",
		emptyAsDash(out.TenantID),
		emptyAsDash(out.TokenID),
		emptyAsDash(out.KeyName),
		emptyAsDash(out.ScopeKind),
		expiresAt,
		out.Token,
	)
	return w.Flush()
}

func adminTenantGenerateTokenUsage() string {
	return `usage: drive9 admin tenant generate-token --tenant-id ID [flags]

generate an owner or fs_scoped API key for an active TiDB Cloud Mode tenant using
TiDB Cloud organization credentials (POST /v1/tokens/generate; for example, on
the target region after a migration reaches "switched"). Requires the hosted
TiDB Cloud Mode control plane; the single-node local dev server does not serve
this endpoint.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   drive9 tenant id
  --key-name NAME                  optional key label (default: "default", max 64 bytes)
  --ttl DURATION                   optional owner-key lifetime or required scoped-key lifetime (up to 8760h)
  --allow PREFIX:OPS               repeatable scoped grant; omit for an owner key
  --token-only                     print only the raw bearer token
  --print                          alias for --token-only
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON

examples:
  drive9 admin tenant generate-token --tenant-id tnt_xxx \
    --server https://target.example.com \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant generate-token --tenant-id tnt_xxx --token-only \
    --ttl 24h --allow /workspace:read,list,write \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}
