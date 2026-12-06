package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mcp"
)

const mcpUsageText = `usage: drive9 mcp [flags]

Run a stdio Model Context Protocol (MCP) server exposing TiDB Cloud Filesystem file
and semantic search tools (ls, stat, read, write, append, mkdir, mv, rm, grep, find).
Vault secrets and admin endpoints are never exposed.

flags:
  --context <name>         use a named owner or fs_scoped context from ~/.drive9/config
                           (use --context=<name> for names starting with --)
  --root <dir>             client-side path prefix for MCP file operations (default /);
                           use an fs_scoped token for server-enforced workspace isolation
                           (use --root=<dir> for directory names starting with --)
  --read-only              expose only read-only tools (ls, stat, read, grep, find)
  --max-read-bytes <n>     default and maximum byte cap for drive9_read (1..4194304, default 262144)
  -h, --help               show this help
`

type mcpOptions struct {
	ContextName  string
	ContextSet   bool
	RootPrefix   string
	ReadOnly     bool
	MaxReadBytes int64
	ShowHelp     bool
}

func isMCPFlagToken(s string) bool {
	return s == "-h" || s == "-help" || s == "--" || strings.HasPrefix(s, "--")
}

func parseMCPArgs(args []string) (mcpOptions, error) {
	var opts mcpOptions
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case IsHelpArg(arg):
			opts.ShowHelp = true
			return opts, nil
		case arg == "--read-only":
			opts.ReadOnly = true
		case arg == "--context":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("--context requires argument")
			}
			next := args[i+1]
			if strings.TrimSpace(next) == "" {
				return opts, fmt.Errorf("--context requires a non-empty context name")
			}
			if isMCPFlagToken(next) {
				return opts, fmt.Errorf("--context requires a context name, got option %q", next)
			}
			i++
			opts.ContextName = next
			opts.ContextSet = true
		case strings.HasPrefix(arg, "--context="):
			val := strings.TrimPrefix(arg, "--context=")
			if strings.TrimSpace(val) == "" {
				return opts, fmt.Errorf("--context requires a non-empty context name")
			}
			opts.ContextName = val
			opts.ContextSet = true
		case arg == "--root":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("--root requires argument")
			}
			next := args[i+1]
			if strings.TrimSpace(next) == "" {
				return opts, fmt.Errorf("--root requires a non-empty directory path")
			}
			if isMCPFlagToken(next) {
				return opts, fmt.Errorf("--root requires a directory path, got option %q", next)
			}
			i++
			opts.RootPrefix = next
		case strings.HasPrefix(arg, "--root="):
			val := strings.TrimPrefix(arg, "--root=")
			if strings.TrimSpace(val) == "" {
				return opts, fmt.Errorf("--root requires a non-empty directory path")
			}
			opts.RootPrefix = val
		case arg == "--max-read-bytes":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("--max-read-bytes requires argument")
			}
			next := args[i+1]
			if isMCPFlagToken(next) {
				return opts, fmt.Errorf("--max-read-bytes requires an integer argument, got option %q", next)
			}
			i++
			n, err := parsePositiveInt64(next, "--max-read-bytes")
			if err != nil {
				return opts, err
			}
			opts.MaxReadBytes = n
		case strings.HasPrefix(arg, "--max-read-bytes="):
			n, err := parsePositiveInt64(strings.TrimPrefix(arg, "--max-read-bytes="), "--max-read-bytes")
			if err != nil {
				return opts, err
			}
			opts.MaxReadBytes = n
		default:
			return opts, fmt.Errorf("unknown argument %q\n\n%s", arg, mcpUsageText)
		}
	}
	return opts, nil
}

func parsePositiveInt64(raw, flagName string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 1 || n > mcp.HardMaxReadBytes {
		return 0, fmt.Errorf("%s must be an integer between 1 and %d", flagName, mcp.HardMaxReadBytes)
	}
	return n, nil
}

func validateMCPServerURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid drive9 server URL %q (expected http:// or https:// host)", raw)
	}
	return nil
}

func resolveMCPClient(contextName string, contextSet bool) (*client.Client, error) {
	if contextSet || contextName != "" {
		if strings.TrimSpace(contextName) == "" {
			return nil, fmt.Errorf("--context requires a non-empty context name")
		}
		c, err := newFSClientForContext(contextName)
		if err != nil {
			return nil, err
		}
		if err := validateMCPServerURL(c.BaseURL()); err != nil {
			return nil, err
		}
		return c, nil
	}
	r := ResolveCredentials()
	switch r.Kind {
	case CredentialOwner, CredentialFSScoped:
		if r.APIKey == "" {
			return nil, fmt.Errorf("no drive9 API key configured; run 'drive9 create' or set DRIVE9_API_KEY")
		}
		if err := validateMCPServerURL(r.Server); err != nil {
			return nil, err
		}
		return newPacingClient(r.Server, r.APIKey), nil
	case CredentialDelegated:
		return nil, fmt.Errorf("mcp requires an owner or fs_scoped context (delegated vault tokens are not supported)")
	default:
		return nil, fmt.Errorf("no drive9 credentials configured; run 'drive9 create' or set DRIVE9_API_KEY")
	}
}

// MCP serves the drive9 stdio MCP server using os.Stdin and os.Stdout.
func MCP(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := runMCP(ctx, args, os.Stdin, os.Stdout, os.Stderr)
	if err != nil && ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func runMCP(ctx context.Context, args []string, in io.Reader, out io.Writer, errOut io.Writer) error {
	opts, err := parseMCPArgs(args)
	if err != nil {
		return err
	}
	if opts.ShowHelp {
		_, _ = io.WriteString(errOut, mcpUsageText)
		return nil
	}

	c, err := resolveMCPClient(opts.ContextName, opts.ContextSet)
	if err != nil {
		return err
	}
	if !opts.ReadOnly {
		warmCtx, cancel := context.WithTimeout(ctx, fsClientWarmTimeout)
		c.Warm(warmCtx)
		cancel()
	}
	be, err := mcp.NewClientBackend(c)
	if err != nil {
		return err
	}
	srv, err := mcp.NewWithConfig(mcp.Config{
		Backend:      be,
		RootPrefix:   opts.RootPrefix,
		ReadOnly:     opts.ReadOnly,
		MaxReadBytes: opts.MaxReadBytes,
	})
	if err != nil {
		return err
	}
	return srv.Serve(ctx, in, out)
}
