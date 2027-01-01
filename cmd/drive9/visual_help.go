package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"unicode/utf8"

	"golang.org/x/term"
)

type visualHelpOptions struct {
	showUsage bool
	plain     bool
	noPager   bool
	colorMode string
}

type visualHelpCommand struct {
	Name     string
	Args     string
	Summary  string
	Badge    string
	Details  []string
	Flags    []visualHelpFlag
	Sections []visualHelpSection
	Examples []visualHelpExample
}

type visualHelpSection struct {
	Title string
	Flags []visualHelpFlag
}

type visualHelpFlag struct {
	Name string
	Desc string
}

type visualHelpExample struct {
	Command string
	Desc    string
}

type helpStyle struct {
	reset   string
	bold    string
	dim     string
	cmd     string
	arg     string
	flag    string
	meta    string
	accent  string
	badge   string
	tree    string
	comment string
}

func runHelp(args []string) error {
	opts, err := parseVisualHelpOptions(args)
	if err != nil {
		return err
	}
	if opts.showUsage {
		_, _ = fmt.Fprintln(os.Stdout, visualHelpUsage())
		exitWithCode(0)
		return nil
	}
	if opts.plain {
		usage(0)
		return nil
	}

	stdoutIsTerminal := term.IsTerminal(int(os.Stdout.Fd()))
	useColor := shouldColorVisualHelp(opts.colorMode, stdoutIsTerminal)
	rendered := renderDrive9VisualHelp(useColor)
	if !opts.noPager && shouldPageVisualHelp(rendered, stdoutIsTerminal) {
		if err := pageVisualHelp(rendered); err == nil {
			exitWithCode(0)
			return nil
		}
	}

	_, _ = fmt.Fprint(os.Stdout, rendered)
	exitWithCode(0)
	return nil
}

func parseVisualHelpOptions(args []string) (visualHelpOptions, error) {
	opts := visualHelpOptions{colorMode: "auto"}
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "-h" || arg == "-help" || arg == "--help":
			opts.showUsage = true
		case arg == "-t" || arg == "--tree":
			// Visual tree help is the default for `drive9 help`.
		case arg == "--plain":
			opts.plain = true
		case arg == "--no-pager":
			opts.noPager = true
		case arg == "--color":
			if i+1 >= len(args) {
				return opts, fmt.Errorf("--color requires auto, always, or never\n%s", visualHelpUsage())
			}
			i++
			opts.colorMode = args[i]
		case strings.HasPrefix(arg, "--color="):
			opts.colorMode = strings.TrimPrefix(arg, "--color=")
		default:
			return opts, fmt.Errorf("unknown help option %q\n%s", arg, visualHelpUsage())
		}
	}
	switch opts.colorMode {
	case "auto", "always", "never":
	default:
		return opts, fmt.Errorf("invalid --color value %q; use auto, always, or never\n%s", opts.colorMode, visualHelpUsage())
	}
	return opts, nil
}

func visualHelpUsage() string {
	return `usage: drive9 help [--plain] [--no-pager] [--color=auto|always|never]

flags:
  --plain          show the classic plain usage block
  --no-pager       print directly instead of opening less
  --color MODE     color mode: auto, always, or never`
}

func shouldColorVisualHelp(mode string, isTerminal bool) bool {
	switch mode {
	case "always":
		return true
	case "never":
		return false
	default:
		if !isTerminal {
			return false
		}
		if os.Getenv("NO_COLOR") != "" || os.Getenv("TERM") == "dumb" {
			return false
		}
		return true
	}
}

func shouldPageVisualHelp(rendered string, isTerminal bool) bool {
	if !isTerminal {
		return false
	}
	if _, err := exec.LookPath("less"); err != nil {
		return false
	}
	width, height, err := term.GetSize(int(os.Stdout.Fd()))
	if err != nil || width <= 0 || height <= 0 {
		return false
	}
	lines := strings.Split(strings.TrimSuffix(rendered, "\n"), "\n")
	if len(lines) > height-1 {
		return true
	}
	for _, line := range lines {
		if printableLen(line) > width {
			return true
		}
	}
	return false
}

func pageVisualHelp(rendered string) error {
	cmd := exec.Command("less", "-R", "-S", "-F", "-X")
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		_ = in.Close()
		return err
	}
	_, writeErr := io.WriteString(in, rendered)
	closeErr := in.Close()
	waitErr := cmd.Wait()
	if writeErr != nil && !isPagerClosedPipe(writeErr) {
		return writeErr
	}
	if closeErr != nil && !isPagerClosedPipe(closeErr) {
		return closeErr
	}
	return waitErr
}

func isPagerClosedPipe(err error) bool {
	return errors.Is(err, io.ErrClosedPipe) || errors.Is(err, syscall.EPIPE)
}

func printableLen(s string) int {
	n := 0
	for i := 0; i < len(s); {
		if s[i] == '\x1b' && i+1 < len(s) && s[i+1] == '[' {
			i += 2
			for i < len(s) {
				b := s[i]
				i++
				if b >= '@' && b <= '~' {
					break
				}
			}
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		if size == 0 {
			break
		}
		n++
		i += size
	}
	return n
}

func renderDrive9VisualHelp(color bool) string {
	style := newHelpStyle(color)
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s %s\n", style.command("drive9"), style.argText("<command>"), style.argText("[args] [flags]"))
	fmt.Fprintf(&b, "%s\n", style.treeText("│"))

	commands := drive9VisualHelpCommands()
	for i, cmd := range commands {
		renderVisualHelpCommand(&b, style, cmd, i == len(commands)-1)
	}

	fmt.Fprintf(&b, "\n%s\n", style.section("Help controls:"))
	fmt.Fprintf(&b, "  %s %s %s\n", padStyled(style.exampleCommand("drive9 help --no-pager"), 36), style.commentText("#"), style.commentText("print without less"))
	fmt.Fprintf(&b, "  %s %s %s\n", padStyled(style.exampleCommand("drive9 help --color=always"), 36), style.commentText("#"), style.commentText("force ANSI color"))
	fmt.Fprintf(&b, "  %s %s %s\n", padStyled(style.exampleCommand("drive9 help --plain"), 36), style.commentText("#"), style.commentText("classic script-friendly usage"))
	fmt.Fprintf(&b, "  %s %s %s\n", padStyled(style.flagText("less -R -S"), 36), style.commentText("#"), style.commentText("color-preserving vertical and horizontal scrolling"))
	return b.String()
}

func renderVisualHelpCommand(b *strings.Builder, style helpStyle, cmd visualHelpCommand, last bool) {
	const flagWidth = 42
	const descWidth = 72
	const exampleWidth = 52

	rootBranch := "├─"
	childPrefix := "│  "
	afterPrefix := "│"
	if last {
		rootBranch = "└─"
		childPrefix = "   "
		afterPrefix = " "
	}

	line := style.treeText(rootBranch) + " " + style.command("drive9 "+cmd.Name)
	if cmd.Args != "" {
		line += " " + style.argText(cmd.Args)
	}
	line += " " + style.arrow() + " " + style.commentText(cmd.Summary)
	if cmd.Badge != "" {
		line += " " + style.badgeText(cmd.Badge)
	}
	fmt.Fprintln(b, line)

	rows := make([]func(bool), 0, len(cmd.Details)+len(cmd.Flags)+len(cmd.Sections)+1)
	for _, detail := range cmd.Details {
		detail := detail
		rows = append(rows, func(lastChild bool) {
			renderWrappedTextRow(b, style, childPrefix, detail, lastChild, descWidth+flagWidth)
		})
	}
	for _, flag := range cmd.Flags {
		flag := flag
		rows = append(rows, func(lastChild bool) {
			renderFlagRow(b, style, childPrefix, flag, lastChild, flagWidth, descWidth)
		})
	}
	for _, section := range cmd.Sections {
		section := section
		rows = append(rows, func(lastChild bool) {
			sectionPrefix := childPrefix + style.treeText(childBranch(lastChild)) + " "
			fmt.Fprintf(b, "%s%s\n", sectionPrefix, style.section(section.Title+":"))
			nestedPrefix := childPrefix
			if lastChild {
				nestedPrefix += "   "
			} else {
				nestedPrefix += "│  "
			}
			for i, flag := range section.Flags {
				renderFlagRow(b, style, nestedPrefix, flag, i == len(section.Flags)-1, flagWidth, descWidth)
			}
		})
	}
	if len(cmd.Examples) > 0 {
		examples := cmd.Examples
		rows = append(rows, func(lastChild bool) {
			examplePrefix := childPrefix + style.treeText(childBranch(lastChild)) + " "
			fmt.Fprintf(b, "%s%s\n", examplePrefix, style.section("Examples:"))
			nestedPrefix := childPrefix
			if lastChild {
				nestedPrefix += "   "
			} else {
				nestedPrefix += "│  "
			}
			for i, ex := range examples {
				branch := childBranch(i == len(examples)-1)
				renderExampleRow(b, style, nestedPrefix, branch, ex, i == len(examples)-1, exampleWidth, descWidth)
			}
		})
	}
	for i, row := range rows {
		row(i == len(rows)-1)
	}
	if !last {
		fmt.Fprintln(b, style.treeText(afterPrefix))
	}
}

func childBranch(last bool) string {
	if last {
		return "└─"
	}
	return "├─"
}

func padStyled(v string, width int) string {
	padding := width - printableLen(v)
	if padding <= 0 {
		return v
	}
	return v + strings.Repeat(" ", padding)
}

func renderWrappedTextRow(b *strings.Builder, style helpStyle, prefix, text string, last bool, width int) {
	branch := childBranch(last)
	cont := "│ "
	if last {
		cont = "  "
	}
	lines := wrapPlainText(text, width)
	for i, line := range lines {
		if i == 0 {
			fmt.Fprintf(b, "%s%s %s\n", prefix, style.treeText(branch), style.commentText(line))
			continue
		}
		fmt.Fprintf(b, "%s%s %s\n", prefix, style.treeText(cont), style.commentText(line))
	}
}

func renderFlagRow(b *strings.Builder, style helpStyle, prefix string, flag visualHelpFlag, last bool, flagWidth, descWidth int) {
	branch := childBranch(last)
	cont := "│ "
	if last {
		cont = "  "
	}
	lines := wrapPlainText(flag.Desc, descWidth)
	for i, line := range lines {
		if i == 0 {
			fmt.Fprintf(b, "%s%s %s %s\n", prefix, style.treeText(branch), padStyled(style.flagText(flag.Name), flagWidth), style.commentText(line))
			continue
		}
		fmt.Fprintf(b, "%s%s %s %s\n", prefix, style.treeText(cont), strings.Repeat(" ", flagWidth), style.commentText(line))
	}
}

func renderExampleRow(b *strings.Builder, style helpStyle, prefix, branch string, ex visualHelpExample, last bool, commandWidth, descWidth int) {
	cont := "│ "
	if last {
		cont = "  "
	}
	cmd := style.exampleCommand(ex.Command)
	descLines := wrapPlainText(ex.Desc, descWidth)
	if printableLen(cmd) > commandWidth {
		fmt.Fprintf(b, "%s%s %s\n", prefix, style.treeText(branch), cmd)
		for i, line := range descLines {
			marker := "#"
			if i > 0 {
				marker = " "
			}
			fmt.Fprintf(b, "%s%s %s %s\n", prefix, style.treeText(cont), style.commentText(marker), style.commentText(line))
		}
		return
	}
	for i, line := range descLines {
		if i == 0 {
			fmt.Fprintf(b, "%s%s %s %s %s\n", prefix, style.treeText(branch), padStyled(cmd, commandWidth), style.commentText("#"), style.commentText(line))
			continue
		}
		fmt.Fprintf(b, "%s%s %s %s\n", prefix, style.treeText(cont), strings.Repeat(" ", commandWidth), style.commentText(line))
	}
}

func wrapPlainText(text string, width int) []string {
	if width <= 0 || printableLen(text) <= width {
		return []string{text}
	}
	words := strings.Fields(text)
	if len(words) == 0 {
		return []string{""}
	}
	var lines []string
	var line string
	for _, word := range words {
		if line == "" {
			line = word
			continue
		}
		if printableLen(line)+1+printableLen(word) <= width {
			line += " " + word
			continue
		}
		lines = append(lines, line)
		line = word
	}
	if line != "" {
		lines = append(lines, line)
	}
	return lines
}

func drive9VisualHelpCommands() []visualHelpCommand {
	return []visualHelpCommand{
		{
			Name:    "create",
			Args:    "[flags]",
			Summary: "provision a new tenant and save an owner context",
			Details: []string{
				"no TiDB Cloud keys -> Anonymous mode; TiDB Cloud keys -> TiDBCloud Mode",
				"Anonymous mode is a quick-start workspace hosted by TiDB so you can try drive9 without TiDB Cloud credentials; files are tenant-isolated and encrypted in transit. For a workspace tied to your own TiDB Cloud account, run drive9 create with your TiDB Cloud keys. Details: drive9.ai/security",
			},
			Flags: []visualHelpFlag{
				{Name: "--name NAME", Desc: "context name; defaults to an auto-generated 7-character name"},
				{Name: "--region-code CODE", Desc: "provisioning region code; use drive9 region list to see available regions"},
				{Name: "--server URL", Desc: "override server URL and bypass region manifest lookup"},
				{Name: "--tidbcloud-public-key KEY", Desc: "TiDB Cloud public key; required for TiDBCloud Mode"},
				{Name: "--tidbcloud-private-key KEY", Desc: "TiDB Cloud private key; required for TiDBCloud Mode"},
				{Name: "--tidbcloud-spending-limit N", Desc: "TiDB Cloud Cluster Spending Limit; must be non-negative (default: 0 in TiDBCloud Mode)"},
				{Name: "--json", Desc: "output result as JSON"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 create", Desc: "provision an Anonymous tenant using the default region"},
				{Command: "drive9 create --region-code aws-ap-southeast-1 --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key> --tidbcloud-spending-limit 10000", Desc: "provision a TiDBCloud tenant with a spending limit"},
				{Command: "drive9 create --server http://127.0.0.1:9009", Desc: "provision directly against a known server"},
				{Command: "drive9 region list", Desc: "list available regions"},
			},
		},
		{
			Name:    "delete",
			Args:    "[flags]",
			Summary: "delete the current tenant, cluster, database, and API keys",
			Badge:   "DANGER",
			Details: []string{
				"TiDBCloud Mode requires TiDB Cloud credentials for tenant deletion",
			},
			Flags: []visualHelpFlag{
				{Name: "--server URL", Desc: "server URL; defaults to active context server"},
				{Name: "--api-key KEY", Desc: "owner API key; defaults to active context API key"},
				{Name: "--tidbcloud-public-key KEY", Desc: "TiDB Cloud public key; required for TiDBCloud Mode"},
				{Name: "--tidbcloud-private-key KEY", Desc: "TiDB Cloud private key; required for TiDBCloud Mode"},
				{Name: "--json", Desc: "output result as JSON"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 delete", Desc: "delete the active context's tenant"},
				{Command: "drive9 delete --server https://api.drive9.ai --api-key drive9_xxx --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "delete a TiDBCloud tenant with explicit credentials"},
			},
		},
		{
			Name:    "admin",
			Args:    "<tenant|pool> <command> [arguments]",
			Summary: "manage TiDBCloud Mode tenants, pools, and quota",
			Details: []string{
				"requires TiDB Cloud keys; Drive9 API keys are not accepted",
				"tenant list/get is read-authorized through TiDB Cloud managed cluster listing",
				"tenant delete and tenant set-quota require TiDB Cloud cluster label patch permission",
				"pool commands manage pre-created free tenants for faster admin tenant create",
			},
			Flags: []visualHelpFlag{
				{Name: "--server URL", Desc: "server URL; defaults to active context server"},
				{Name: "--region-code CODE", Desc: "TiDBCloud Mode region code; ignored when --server is set"},
				{Name: "--tenant-id ID", Desc: "drive9 tenant id for tenant get/delete/publish/set-visibility/set-quota/generate-token"},
				{Name: "--visibility region", Desc: "set-visibility: irreversibly allow eligible consumers across organizations in this region to read a published filesystem"},
				{Name: "--key-name NAME", Desc: "generate-token: optional key label (default: default)"},
				{Name: "--ttl DURATION", Desc: "generate-token: optional owner-key lifetime or required scoped-key lifetime"},
				{Name: "--allow PREFIX:OPS", Desc: "generate-token: repeatable scoped grant; omit for an owner key"},
				{Name: "--token-only", Desc: "generate-token: print only the raw bearer token (--print alias)"},
				{Name: "--pool-size N", Desc: "pool create/update target free tenant count"},
				{Name: "--tidbcloud-public-key KEY", Desc: "TiDB Cloud public key"},
				{Name: "--tidbcloud-private-key KEY", Desc: "TiDB Cloud private key"},
				{Name: "--max-storage-size Mi", Desc: "set-quota: max confirmed+reserved storage size in Mi"},
				{Name: "--max-file-size Mi", Desc: "set-quota: max single file size in Mi"},
				{Name: "--max-file-count N", Desc: "set-quota: max confirmed file count; 0 means unlimited"},
				{Name: "--max-media-llm-files N", Desc: "set-quota: max media LLM extract files; non-negative; 0 means unlimited; omit to keep current; requires media extract config"},
				{Name: "--max-video-llm-files N", Desc: "set-quota: max video LLM extract files; non-negative; 0 means unlimited; omit to keep current; requires video extract config"},
				{Name: "--tidbcloud-spending-limit N", Desc: "tenant create/set-quota TiDB Cloud Cluster Spending Limit"},
				{Name: "--type EVENT", Desc: "events: repeatable or comma-joined event type; omit for all"},
				{Name: "--status STATUS", Desc: "events: started, succeeded, failed, cancelled, skipped"},
				{Name: "--author AUTHOR", Desc: "events: exact recorded author, e.g. user@example.com"},
				{Name: "--author-contains TEXT", Desc: "events: case-insensitive substring of the author"},
				{Name: "--start-time TIME", Desc: "events: include events at or after this RFC3339 time"},
				{Name: "--end-time TIME", Desc: "events: include events at or before this RFC3339 time"},
				{Name: "--before-id ID", Desc: "events: read the page older than this event id"},
				{Name: "--all", Desc: "events: follow next_before_id and print the whole log"},
				{Name: "--json", Desc: "output result as JSON"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 admin tenant create --region-code aws-ap-southeast-1 --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "create a TiDBCloud Mode tenant"},
				{Command: "drive9 admin tenant list --region-code aws-ap-southeast-1 --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key> --json", Desc: "list managed TiDBCloud Mode tenants"},
				{Command: "drive9 admin tenant get --region-code aws-ap-southeast-1 --tenant-id tnt_xxx --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "query TiDBCloud Mode tenant info and quota"},
				{Command: "drive9 admin tenant publish --tenant-id tnt_xxx", Desc: "permanently publish a Shared Live filesystem as read-only within its organization by default"},
				{Command: "drive9 admin tenant set-visibility --tenant-id tnt_xxx --visibility region", Desc: "irreversibly expand read access to the region (authorized official organization only)"},
				{Command: "drive9 admin tenant set-quota --region-code aws-ap-southeast-1 --tenant-id tnt_xxx --max-storage-size 102400 --tidbcloud-spending-limit 10000 --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "set TiDBCloud Mode tenant quota"},
				{Command: "drive9 admin tenant generate-token --region-code aws-ap-southeast-1 --tenant-id tnt_xxx --token-only --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "mint a TiDBCloud Mode tenant owner token"},
				{Command: "drive9 admin tenant events --tenant-id tnt_xxx --all --status failed --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "read a filesystem's change event log, failures only"},
				{Command: "drive9 admin tenant backup create --tenant-id tnt_xxx --wait --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "back up a tenant and wait for the archive"},
				{Command: "drive9 admin tenant backup restore --tenant-id tnt_xxx --backup-id bk_xxx --display-name restored-workspace --wait --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "create a file system from a backup and restore into it"},
				{Command: "drive9 admin pool create --region-code aws-ap-southeast-1 --pool-size 10 --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "create a TiDBCloud Mode tenant pool"},
				{Command: "drive9 admin pool get --region-code aws-ap-southeast-1 --tidbcloud-public-key <public-key> --tidbcloud-private-key <private-key>", Desc: "show tenant pool free size"},
			},
		},
		{
			Name:    "ctx",
			Args:    "<show|add|import|fork|ls|use|rm>",
			Summary: "manage local drive9 contexts",
			Details: []string{
				"show -> inspect active context; ls -> scan saved contexts",
				"add/import -> save owner or delegated keys",
				"fork -> create a copy-on-write context; rm -> remove local credentials",
			},
			Flags: []visualHelpFlag{
				{Name: "--json", Desc: "available on show, fork, and ls"},
				{Name: "--reveal", Desc: "show sensitive fields on ctx show"},
				{Name: "--type <kind>|--scoped", Desc: "filter ctx ls results"},
				{Name: "--tidbcloud-public-key KEY", Desc: "TiDB Cloud public key for ctx fork in TiDBCloud Mode"},
				{Name: "--tidbcloud-private-key KEY", Desc: "TiDB Cloud private key for ctx fork in TiDBCloud Mode"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 ctx show", Desc: "show active context"},
				{Command: "drive9 ctx add --api-key drive9_xxx --name dev", Desc: "save a context"},
				{Command: "drive9 ctx use dev", Desc: "activate context"},
			},
		},
		{
			Name:    "fs",
			Args:    "<command> [arguments]",
			Summary: "filesystem operations over drive9 paths",
			Details: []string{
				"paths are absolute remote paths; directories end with /",
			},
			Sections: []visualHelpSection{
				{Title: "Read/write", Flags: []visualHelpFlag{
					{Name: "cp [-r] [--resume] <src> <dst>", Desc: "copy local, remote, stdin, and stdout paths"},
					{Name: "cp --append <src> <dst>", Desc: "append local or stdin input to a remote file"},
					{Name: "cp --layout extent|single", Desc: "override upload content layout (default: preserve target layout or auto by size)"},
					{Name: "cp --tag key=value", Desc: "set upload tags; repeatable; re-upload with tags replaces existing tag set"},
					{Name: "cp --description TEXT", Desc: "set file description on local/stdin upload"},
					{Name: "cat <path>", Desc: "read a remote file to stdout"},
					{Name: "ls [-l] [path]", Desc: "list a remote directory"},
					{Name: "stat [-o text|json] <path>", Desc: "show file metadata; images, audio and video also report probe details"},
					{Name: "tasks [-o text|json] <path>", Desc: "show extract/embed task status for a file"},
				}},
				{Title: "Namespace", Flags: []visualHelpFlag{
					{Name: "mv <old> <new>", Desc: "rename or move a path"},
					{Name: "mkdir <path>", Desc: "create a directory; parents are auto-created"},
					{Name: "chmod <mode> <path>", Desc: "change permissions with octal mode, e.g. 644"},
					{Name: "setmeta [flags] <path>", Desc: "update tags/description without re-uploading (--tag k=v, --clear-tags, --description, --clear-description)"},
					{Name: "symlink <target> <link>", Desc: "create a symbolic link"},
					{Name: "hardlink <target> <link>", Desc: "create a hard link"},
					{Name: "rm [-r|--recursive] <path>", Desc: "remove a file or directory tree"},
				}},
				{Title: "Search", Flags: []visualHelpFlag{
					{Name: "grep [--json] <pattern> [dir]", Desc: "search file contents"},
					{Name: "find [dir] -name GLOB", Desc: "match filename glob"},
					{Name: "find [dir] -tag key=value", Desc: "exact tag key/value match"},
					{Name: "find [dir] -tag key", Desc: "tag-key existence match"},
					{Name: "find [dir] -newer YYYY-MM-DD", Desc: "modified after date"},
					{Name: "find [dir] -older YYYY-MM-DD", Desc: "modified before date"},
					{Name: "find [dir] -size +N|-N", Desc: "size filter in bytes"},
				}},
				{Title: "Archive (download tree)", Flags: []visualHelpFlag{
					{Name: "archive <remote:/dir> [<out>]", Desc: "download tree as tar.gz (default) or zip"},
					{Name: "archive --format zip", Desc: "emit a zip archive instead of tar.gz"},
					{Name: "archive --exclude <pattern>", Desc: "skip paths matching pattern (repeatable)"},
					{Name: "archive --include <pattern>", Desc: "keep only paths matching pattern (repeatable)"},
					{Name: "archive --profile <name>", Desc: "apply profile [local]/[remote] rules"},
					{Name: "archive --stdout", Desc: "stream archive to stdout for piping"},
					{Name: "archive --flat", Desc: "strip directory hierarchy; archive basenames only"},
				}},
				{Title: "Layers", Flags: []visualHelpFlag{
					{Name: "layer create [flags] <base-root>", Desc: "create writable fs layer"},
					{Name: "layer ls [--after ID] [--limit N] [--json]", Desc: "list active layers"},
					{Name: "layer inspect [--json] <layer>", Desc: "inspect layer metadata and lease"},
					{Name: "layer fork [flags] <parent-layer>", Desc: "fork a child layer from an active parent"},
					{Name: "layer publish [--json] <layer-id>", Desc: "publish a working layer as an immutable version"},
					{Name: "layer bind --mount <mountpoint> [--expected-layer-id ID] [--json] <layer-id> <path>", Desc: "bind a published layer or switch from the expected version"},
					{Name: "layer binding --mount <mountpoint> [--json] <path>", Desc: "show the published layer selected by this mount"},
					{Name: "layer unbind --mount <mountpoint> --expected-layer-id ID [--json] <path>", Desc: "remove the expected layer from this mount"},
					{Name: "layer merge [--json] <layer>", Desc: "merge layer changes into main"},
					{Name: "layer rm [--force] [--json] <layer>", Desc: "delete a layer"},
				}},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 fs ls -l :/", Desc: "list root"},
				{Command: "drive9 fs cp ./notes.md :/team/notes.md", Desc: "upload a file"},
				{Command: "drive9 fs tasks :/team/report.pdf", Desc: "check extract/embed status and token usage"},
				{Command: "drive9 fs stat :/media/clip.mp4", Desc: "inspect video/audio/image probe metadata"},
				{Command: "drive9 fs find :/team -tag owner=agent", Desc: "find by exact tag"},
				{Command: "drive9 fs archive :/proj ./proj.tar.gz --profile coding-agent", Desc: "download tree, skip node_modules/target"},
				{Command: "drive9 fs archive :/proj --stdout | tar -tzf -", Desc: "list archive contents via pipe"},
			},
		},
		{
			Name:    "token",
			Args:    "<issue|refresh|revoke>",
			Summary: "issue, rotate and revoke workspace-zone scoped filesystem tokens",
			Badge:   "SCOPED",
			Flags: []visualHelpFlag{
				{Name: "issue --subject NAME", Desc: "token subject"},
				{Name: "issue --zone PATH", Desc: "workspace zone root"},
				{Name: "refresh --grace DURATION", Desc: "rotate the caller's token, keeping the old one usable for the grace window (max 24h)"},
				{Name: "refresh --ttl DURATION", Desc: "lifetime of the replacement token"},
				{Name: "revoke <name|->", Desc: "revoke by name or stdin"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 token issue --subject vm0 --zone :/work", Desc: "create scoped token"},
				{Command: "drive9 token refresh --grace 1h", Desc: "rotate the active token without breaking a live mount"},
				{Command: "drive9 token revoke vm0", Desc: "revoke token"},
			},
		},
		{
			Name:    "vault",
			Args:    "<set|get|put|with|ls|rm|grant|revoke|audit>",
			Summary: "manage encrypted vault secrets",
			Details: []string{
				"put imports local secret directories; with runs a command with mounted secrets",
				"grant/revoke/audit manage secret access and audit trails",
			},
			Examples: []visualHelpExample{
				{Command: "drive9 vault ls", Desc: "list secrets"},
				{Command: "drive9 vault put /n/vault/app --from ./secrets", Desc: "import a secret directory"},
				{Command: "drive9 mount vault ./vault", Desc: "read-only vault mount"},
			},
		},
		{
			Name:    "journal",
			Args:    "<new|append|cat|find|verify>",
			Summary: "append-only agent/workflow journal operations",
			Flags: []visualHelpFlag{
				{Name: "--type TYPE", Desc: "journal or entry type"},
				{Name: "--label key=value", Desc: "repeatable metadata label"},
				{Name: "--json", Desc: "machine-readable output"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 journal new --type run", Desc: "create journal"},
				{Command: "drive9 journal append :/journal/run.md --label phase=plan", Desc: "append entry"},
			},
		},
		{
			Name:    "git",
			Args:    "<setup|clone|worktree|hydrate>",
			Summary: "configure workspace Git access or manage fast clones",
			Badge:   "FAST",
			Sections: []visualHelpSection{
				{Title: "setup", Flags: []visualHelpFlag{{Name: "setup [--json]", Desc: "configure workspace HTTPS credentials and print the remote prefix"}}},
				{Title: "clone", Flags: []visualHelpFlag{
					{Name: "clone --fast <repo-url> <path>", Desc: "clone and register a git workspace"},
					{Name: "--blobless", Desc: "use a partial local .git; clean blobs lazy-fetch from remote"},
					{Name: "--hydrate=auto|background|sync|off", Desc: "clean-tree hydration strategy for blobless clones"},
				}},
				{Title: "worktree", Flags: []visualHelpFlag{
					{Name: "worktree add --fast <base> <path>", Desc: "create and register a linked worktree"},
					{Name: "-b <branch>", Desc: "create a new branch for the worktree"},
					{Name: "--detach", Desc: "detach HEAD in the new worktree"},
					{Name: "--blobless", Desc: "require a blobless base workspace"},
					{Name: "--hydrate=auto|background|sync|off", Desc: "clean-tree hydration strategy"},
					{Name: "worktree remove --fast [--force]", Desc: "remove a registered worktree"},
				}},
				{Title: "hydrate", Flags: []visualHelpFlag{
					{Name: "hydrate [--timeout=30m] <path>", Desc: "materialize a blobless clean tree into the local cache"},
				}},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 git setup --json", Desc: "get the workspace remote prefix"},
				{Command: "drive9 git clone --fast https://repo.git ./repo", Desc: "fast clone into mount"},
				{Command: "drive9 git clone --fast --blobless --hydrate=sync https://repo.git ./repo", Desc: "blobless fast clone"},
				{Command: "drive9 git hydrate ./repo", Desc: "materialize clean blobs"},
			},
		},
		{
			Name:    "region",
			Args:    "list [--json] [--manifest-url URL]",
			Summary: "list provisioning regions from the drive9 manifest",
			Flags: []visualHelpFlag{
				{Name: "--json", Desc: "output region manifest entries as JSON"},
				{Name: "--manifest-url URL", Desc: "override the region manifest URL"},
			},
			Details: []string{
				"text output columns: REGION CODE, CLOUD PROVIDER, REGION, MODE, SERVER",
				"Anonymous regions print a tenant-isolation and encryption note on stderr",
			},
			Examples: []visualHelpExample{
				{Command: "drive9 region list", Desc: "human-readable regions"},
				{Command: "drive9 region list --json", Desc: "scriptable regions"},
				{Command: "drive9 region list --manifest-url http://127.0.0.1:9009/regions.json", Desc: "use a custom manifest during local testing"},
			},
		},
		{
			Name:    "pack",
			Args:    "[flags] [archive] [path...]",
			Summary: "archive local overlay paths to drive9/S3",
			Flags: []visualHelpFlag{
				{Name: "--local-root DIR", Desc: "profile local overlay root"},
				{Name: "--remote-root PATH", Desc: "remote root used to resolve relative pack paths"},
				{Name: "--profile NAME", Desc: "profile defaults when no paths are provided"},
				{Name: "--mount PATH", Desc: "mounted path whose metadata provides local-root, remote-root, and profile"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 pack --profile coding-agent", Desc: "pack configured overlay paths"},
				{Command: "drive9 pack :/packs/work.tar.gz .git dist", Desc: "explicit archive and paths"},
				{Command: "drive9 pack --mount ./mnt", Desc: "pack using mount metadata"},
			},
		},
		{
			Name:    "unpack",
			Args:    "[flags] [archive]",
			Summary: "restore a drive9 pack archive to a local overlay",
			Flags: []visualHelpFlag{
				{Name: "--local-root DIR", Desc: "profile local overlay root"},
				{Name: "--remote-root PATH", Desc: "remote root used to resolve default profile pack archive"},
				{Name: "--profile NAME", Desc: "profile defaults when no archive is provided"},
				{Name: "--mount PATH", Desc: "mounted path whose metadata provides local-root"},
				{Name: "--no-replace", Desc: "do not remove archived root paths before extracting"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 unpack --profile coding-agent", Desc: "restore default pack"},
				{Command: "drive9 unpack :/packs/work.tar.gz", Desc: "restore explicit archive"},
				{Command: "drive9 unpack --mount ./mnt --no-replace", Desc: "restore into mount local-root without deleting existing roots"},
			},
		},
		{
			Name:    "profile",
			Args:    "show [profile]",
			Summary: "print mount profile configuration",
			Examples: []visualHelpExample{
				{Command: "drive9 profile show coding-agent", Desc: "inspect a profile"},
			},
		},
		{
			Name:    "exec",
			Args:    "[flags] [--] command [arg...] | 'shell line'",
			Summary: "run a command remotely with your drive at /workspace",
			Flags: []visualHelpFlag{
				{Name: "-w, --workspace PATH", Desc: "Drive9 directory to run in; default: where you are in a local mount, else the drive root"},
				{Name: "-C, --cwd DIR", Desc: "subdirectory of the workspace to run in"},
				{Name: "-e, --env KEY[=VALUE]", Desc: "set a variable; KEY alone copies it from here; repeatable"},
				{Name: "-t, --timeout DURATION", Desc: "stop the command after DURATION"},
				{Name: "--fresh", Desc: "start in a new sandbox instead of reusing the warm one"},
				{Name: "--sandbox PROVIDER", Desc: "select a sandbox provider (e.g. agentcore)"},
				{Name: "--deps ID", Desc: "use a read-only Published FS (Main, AgentCore only)"},
				{Name: "--layer REF", Desc: "use a LayerFS layer view (layer ID, name, or tag:key=value)"},
				{Name: "--read-only", Desc: "mount the workspace read-only"},
				{Name: "-v, --verbose", Desc: "show sandbox, working directory, and duration"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 exec --sandbox agentcore --deps tools-v1 -- tmux -V", Desc: "use tools from a Published FS"},
				{Command: "cd ~/drive9/repo && drive9 exec npm test", Desc: "inside a mount: uploads local changes, runs in the same directory"},
				{Command: "drive9 exec -w repo 'npm ci && npm test'", Desc: "a single quoted argument runs through sh -c"},
			},
		},
		{
			Name:    "mount",
			Args:    "[flags] [:/remote|s3://bucket/prefix/|gs://bucket/prefix/|az://container/prefix/] <mountpoint>",
			Summary: "mount drive9 or an object prefix (background FUSE supervised by default on Linux/macOS)",
			Sections: []visualHelpSection{
				{Title: "Connection", Flags: []visualHelpFlag{
					{Name: "--server URL", Desc: "drive9 server URL; overrides DRIVE9_SERVER and config"},
					{Name: "--api-key KEY", Desc: "owner API key; overrides DRIVE9_API_KEY and config"},
					{Name: "--mode auto|fuse|webdav", Desc: "mount mode; auto selects the best supported mode"},
					{Name: "--foreground", Desc: "run in foreground and block until unmounted"},
					{Name: "--no-persist-credentials", Desc: "omit credentials from FUSE process state; requires --foreground or --no-supervise"},
					{Name: "--owner UID:GID", Desc: "owner to report for files without a stored owner; default: the mounting user"},
					{Name: "--direct-mount-strict", Desc: "Linux only; use mount(2) without fallback to fusermount"},
					{Name: "--gvisor-compat", Desc: "enable gVisor-specific FUSE compatibility behavior; env DRIVE9_MOUNT_GVISOR_COMPAT"},
					{Name: "--legacy-interruptible-mutations", Desc: "let FUSE interrupts cancel in-flight remote commits: namespace mutations AND synchronous write/flush/fsync/release data commits (legacy EAGAIN behavior); no effect with --gvisor-compat; env DRIVE9_MOUNT_LEGACY_INTERRUPTIBLE_MUTATIONS"},
				}},
				{Title: "Published FS", Flags: []visualHelpFlag{
					{Name: "bind --mount <mountpoint> --fs-id ID --path <path> [--json]", Desc: "bind one read-only Published FS into a main FUSE mount"},
					{Name: "unbind --mount <mountpoint> --path <path> [--expected-fs-id ID] [--json]", Desc: "remove a Published FS binding from a main FUSE mount"},
				}},
				{Title: "Supervision", Flags: []visualHelpFlag{
					{Name: "--supervise-foreground", Desc: "run this process as the supervisor and block until stop"},
					{Name: "--no-supervise", Desc: "legacy fire-and-forget background mount without supervisor"},
					{Name: "--max-restarts N", Desc: "supervisor max restarts within the restart window; default 5"},
					{Name: "--restart-window DURATION", Desc: "sliding window for restart budget; default 10m"},
					{Name: "--health-interval DURATION", Desc: "supervisor FUSE health probe interval; default 10s"},
					{Name: "--health-timeout DURATION", Desc: "supervisor health probe timeout; default 5s"},
					{Name: "--health-failures N", Desc: "consecutive health failures before worker restart; default 3"},
					{Name: "--stop-timeout DURATION", Desc: "SIGTERM to SIGKILL grace for worker stop; default 60s"},
					{Name: "--restart-backoff-max DURATION", Desc: "maximum restart backoff; default 30s"},
					{Name: "--alert-webhook URL", Desc: "optional webhook for restart / give-up / healthkill events"},
					{Name: "--alert-file PATH", Desc: "optional append-only file for mount alert events"},
					{Name: "--supervised", Desc: "internal: worker managed by the supervisor; set by the supervisor itself"},
				}},
				{Title: "Read cache", Flags: []visualHelpFlag{
					{Name: "--cache-dir DIR", Desc: "write-back cache directory; default ~/.cache/drive9"},
					{Name: "--cache-size MB", Desc: "memory read cache size"},
					{Name: "--read-cache-max-file-mb MB", Desc: "maximum single file admitted to read cache"},
					{Name: "--read-cache-ttl DURATION", Desc: "read cache TTL; 0 disables time-based expiry"},
					{Name: "--disk-read-cache-size-mb MB", Desc: "disk-backed read cache size"},
					{Name: "--disk-read-cache-free-ratio FLOAT", Desc: "minimum filesystem free-space ratio before disk cache evicts"},
					{Name: "--dir-ttl DURATION", Desc: "directory cache TTL"},
					{Name: "--dir-cache-max-entries N", Desc: "maximum entries per directory in the namespace cache before complete marking is disabled"},
					{Name: "--attr-ttl DURATION", Desc: "kernel attr cache TTL; default 60s, coding-agent 30s, interactive 1s"},
					{Name: "--entry-ttl DURATION", Desc: "kernel entry cache TTL"},
				}},
				{Title: "FUSE read path", Flags: []visualHelpFlag{
					{Name: "--lookup-retry-count N", Desc: "detached retries after transient Lookup/GetAttr stat failures; 0 disables"},
					{Name: "--lookup-retry-timeout DURATION", Desc: "timeout per detached Lookup/GetAttr stat retry"},
					{Name: "--read-ahead-kb N", Desc: "Linux FUSE read-ahead in KiB for files opened after tuning (page-size multiple, 0 disables, omit to inherit, best effort)"},
					{Name: "--read-concurrency N", Desc: "maximum concurrent backend reads issued by FUSE"},
					{Name: "--parallel-read-concurrency N", Desc: "maximum concurrent block reads for one large FUSE read"},
					{Name: "--parallel-read-block-size-mb MB", Desc: "block size for parallel large-file reads"},
					{Name: "--fuse-sync-read", Desc: "disable kernel async read dispatch"},
					{Name: "--legacy-dir-stat-fallback", Desc: "list parent on Lookup stat 404 for legacy servers without directory stat"},
					{Name: "--trust-process-local-events", Desc: "allow revision-bound dir-cache hits using process-local SSE freshness"},
					{Name: "--exclusive", Desc: "single-mount sole-writer mode (default true; pass --exclusive=false for shared multi-mount mode): long TTLs, no SSE, readdir prefetch, async metadata"},
				}},
				{Title: "Prefetch", Flags: []visualHelpFlag{
					{Name: "--readdir-prefetch", Desc: "prefetch small files after directory reads into read cache"},
					{Name: "--readdir-prefetch-max-files N", Desc: "maximum small files prefetched per directory read"},
					{Name: "--readdir-prefetch-max-file-bytes N", Desc: "maximum individual file size for readdir prefetch"},
					{Name: "--readdir-prefetch-max-bytes N", Desc: "maximum aggregate bytes prefetched per directory read"},
					{Name: "--readdir-prefetch-timeout DURATION", Desc: "timeout for one readdir prefetch batch"},
				}},
				{Title: "Overlay profiles", Flags: []visualHelpFlag{
					{Name: "--profile NAME", Desc: "mount profile: coding-agent, portable, none, extent, interactive, or a custom profile file"},
					{Name: "--local-root DIR", Desc: "local-only overlay storage root; auto-generated for overlay profiles"},
					{Name: "--local-only PATTERN", Desc: "add a local-only rule; repeatable; env DRIVE9_MOUNT_LOCAL_ONLY_PATTERNS is newline-delimited"},
					{Name: "--local-only-gitignore-aware PATTERN", Desc: "overlay matching paths only when the repository also ignores them; repeatable; adds a [local-gitignore-aware] rule"},
					{Name: "--remote-only PATTERN", Desc: "force remote-persistent routing over local rules; repeatable; env DRIVE9_MOUNT_REMOTE_ONLY_PATTERNS is newline-delimited"},
					{Name: "--extent PATTERN", Desc: "create matching files with content_layout=extent (JuiceFS data plane); repeatable; env DRIVE9_MOUNT_EXTENT_PATTERNS is newline-delimited"},
					{Name: "--unpack :/archive.tar.gz", Desc: "restore a drive9 pack archive into local-root before mounting; repeatable"},
					{Name: "--no-auto-unpack", Desc: "disable automatic profile pack restore before mounting"},
				}},
				{Title: "Layers and writes", Flags: []visualHelpFlag{
					{Name: "--layer REF", Desc: "mount through fs layer view by id, name, or tag ref"},
					{Name: "--published-tools", Desc: "enable mount-local published tools on a main view"},
					{Name: "--published-tool PATH=LAYER_ID", Desc: "seed an initial read-only tool mapping (repeatable)"},
					{Name: "--durability MODE", Desc: "write durability: auto, interactive, fsync, close-sync, or write-sync"},
					{Name: "--flush-debounce DURATION", Desc: "debounce window for small-file flush coalescing; 0 disables"},
					{Name: "--upload-concurrency N", Desc: "maximum concurrent background uploads issued by FUSE"},
					{Name: "--commit-queue-max-pending N", Desc: "maximum pending entries in the commit queue before backpressure"},
					{Name: "--write-cache-size-mb MB", Desc: "current-process shadow data quota in MiB; 0 disables; writes exceeding it return ENOSPC"},
					{Name: "--write-cache-free-ratio FLOAT", Desc: "minimum filesystem free-space ratio before write-back refuses writes with ENOSPC; 0 disables"},
					{Name: "--memory-budget-mb MB", Desc: "process-wide in-memory budget covering read cache, write-back data cache, write buffers and inode table; 0 derives 60% of the cgroup limit, -1 disables"},
					{Name: "--memory-budget-mode MODE", Desc: "over-budget behavior: enforce (refuse allocations, caches degrade, writes fail with ENOMEM) or warn"},
					{Name: "--localize-quota-mb MB", Desc: "byte quota for the local-only overlay on the host disk; local writes past it fail with ENOSPC; 0 disables"},
					{Name: "--localize-free-ratio FLOAT", Desc: "minimum host free-space ratio for the local-only overlay before local writes fail with ENOSPC; 0 disables"},
					{Name: "--writeback-batch-window DURATION", Desc: "writeback-only small-file batch window; 0 disables"},
					{Name: "--writeback-batch-max-files N", Desc: "maximum files in one writeback batch when enabled"},
					{Name: "--writeback-batch-max-bytes BYTES", Desc: "maximum bytes in one writeback batch when enabled"},
				}},
				{Title: "Access and debug", Flags: []visualHelpFlag{
					{Name: "--allow-other", Desc: "allow other users to access mount"},
					{Name: "--read-only", Desc: "mount as read-only"},
					{Name: "--debug", Desc: "enable FUSE debug logging"},
				}},
				{Title: "Profiling", Flags: []visualHelpFlag{
					{Name: "--perf-dir DIR", Desc: "enable standard FUSE profiling outputs in this directory"},
					{Name: "--perf-interval DURATION", Desc: "continuous performance sample interval"},
					{Name: "--perf-max-samples N", Desc: "maximum samples per continuous perf JSONL segment"},
					{Name: "--perf-max-sample-files N", Desc: "maximum retained continuous perf sample files"},
					{Name: "--perf-max-profile-files N", Desc: "maximum retained CPU and heap profile files per type"},
					{Name: "--perf-cpu-duration DURATION", Desc: "CPU profile capture window duration"},
					{Name: "--perf-cpu-interval DURATION", Desc: "periodically capture CPU profiles at this interval"},
					{Name: "--perf-heap-interval DURATION", Desc: "periodically write heap profiles at this interval"},
					{Name: "--perf-addr ADDR", Desc: "serve live pprof, e.g. 127.0.0.1:6060"},
				}},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mount :/ ./mnt", Desc: "supervised background mount (default)"},
				{Command: "drive9 mount --supervise-foreground :/ ./mnt", Desc: "block as supervisor (sandbox entrypoint)"},
				{Command: "drive9 mount --profile coding-agent :/workspace ./mnt", Desc: "profile mount"},
				{Command: "DRIVE9_MOUNT_REMOTE_ONLY_PATTERNS='**/tmp/**' drive9 mount :/workspace ./mnt", Desc: "keep tmp paths remote-persistent"},
				{Command: "drive9 mount --extent '*.db' :/data ./mnt", Desc: "store matching files as content_layout=extent"},
				{Command: "drive9 mount --layer tag:task=auth ./mnt", Desc: "mount a layer view (defaults to its base_root_path)"},
				{Command: "drive9 mount --perf-dir ./perf --foreground :/ ./mnt", Desc: "foreground worker only with profiling outputs"},
			},
		},
		{
			Name:    "mount status",
			Args:    "[--json] [--path PATH ...] <mountpoint>",
			Summary: "show mount health, process state, view and Published FS binding",
			Flags: []visualHelpFlag{
				{Name: "--json", Desc: "emit machine-readable status JSON"},
				{Name: "--path PATH", Desc: "check unconditional local policy from the mount root (repeatable)"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mount status ./mnt", Desc: "human status: healthy, pids, restarts"},
				{Command: "drive9 mount status --json ./mnt", Desc: "JSON for scripts and platforms"},
				{Command: "drive9 mount status --json --path /node_modules --path /target ./mnt", Desc: "check two paths without looking them up"},
			},
		},
		{
			Name:    "mount health",
			Args:    "<mountpoint>",
			Summary: "exit 0 if the mount is healthy, else 1",
			Examples: []visualHelpExample{
				{Command: "drive9 mount health ./mnt", Desc: "probe process + FUSE path readiness"},
			},
		},
		{
			Name:    "mount ensure",
			Args:    "[--reset] [--restart] <mountpoint>",
			Summary: "idempotently repair or start a supervised mount",
			Flags: []visualHelpFlag{
				{Name: "--reset", Desc: "clear circuit-breaker state before ensure"},
				{Name: "--restart", Desc: "force restart even if currently healthy"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mount ensure ./mnt", Desc: "heal stale/dead mounts from stored args"},
				{Command: "drive9 mount ensure --reset ./mnt", Desc: "reset restart budget then ensure"},
			},
		},
		{
			Name:    "mount drain",
			Args:    "[--timeout duration] [--json] <mountpoint>",
			Summary: "drain pending writes for a live FUSE mount",
			Flags: []visualHelpFlag{
				{Name: "--timeout DURATION", Desc: "maximum time to wait for pending writes to drain; default 30s"},
				{Name: "--json", Desc: "print structured drain result with phase timings and pending queue depths"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mount drain ./mnt --timeout=30s", Desc: "wait until a mounted filesystem is pause-ready"},
				{Command: "drive9 mount drain ./mnt --json", Desc: "inspect queue depth, failed path, and phase timings"},
			},
		},
		{
			Name:    "mount systemd-unit",
			Args:    "[--install] [--name name] [mount flags] <mountpoint>",
			Summary: "print or install a systemd unit for a supervised mount",
			Flags: []visualHelpFlag{
				{Name: "--install", Desc: "write unit to ~/.config/systemd/user/"},
				{Name: "--name NAME", Desc: "unit name without .service suffix; default drive9-mount"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mount systemd-unit --mode=fuse :/ ./mnt", Desc: "print unit with ExecStart/ExecStop"},
				{Command: "drive9 mount systemd-unit --install --name work :/work ./mnt", Desc: "install a user unit"},
			},
		},
		{
			Name:    "mount vault",
			Args:    "[flags] <mountpoint>",
			Summary: "mount vault secrets read-only",
			Badge:   "READONLY",
			Flags: []visualHelpFlag{
				{Name: "--server URL", Desc: "drive9 server URL; overrides DRIVE9_SERVER and config"},
				{Name: "--api-key KEY", Desc: "owner API key; overrides DRIVE9_API_KEY and config"},
				{Name: "--foreground", Desc: "run in foreground and block until unmounted"},
				{Name: "--dir-ttl DURATION", Desc: "vault list / field cache TTL"},
				{Name: "--allow-other", Desc: "allow other users to access mount"},
				{Name: "--debug", Desc: "enable FUSE debug logging"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mount vault ./vault", Desc: "browse vault secrets locally"},
			},
		},
		{
			Name:    "umount",
			Args:    "[flags] <mountpoint>",
			Summary: "unmount a drive9 mount and optionally pack overlay state",
			Details: []string{
				"for supervised mounts, writes a stop token and SIGTERM the supervisor so the mount does not restart",
			},
			Flags: []visualHelpFlag{
				{Name: "--timeout DURATION", Desc: "wait for flush/unmount"},
				{Name: "--drain / --drain=false", Desc: "drain pending writes before stopping the mount (default on)"},
				{Name: "--require-drain", Desc: "abort the unmount when the pre-unmount drain cannot finish"},
				{Name: "--drain-timeout DURATION", Desc: "maximum time to wait for the pre-unmount drain"},
				{Name: "--pack :/archive.tar.gz", Desc: "write pack archive before unmount"},
				{Name: "--pack-path PATH", Desc: "include a local overlay path in the automatic/default pack; repeatable"},
				{Name: "--no-auto-pack", Desc: "skip configured auto-pack"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 umount ./mnt", Desc: "clean unmount (no supervisor restart)"},
				{Command: "drive9 umount --pack :/packs/work.tar.gz ./mnt", Desc: "pack on unmount"},
			},
		},
		{
			Name:    "mcp",
			Args:    "[--context NAME] [--root DIR] [--read-only] [--max-read-bytes N]",
			Summary: "run a stdio Model Context Protocol (MCP) server for AI agents",
			Badge:   "STDIO",
			Flags: []visualHelpFlag{
				{Name: "--context NAME", Desc: "use a named owner or fs_scoped context"},
				{Name: "--root DIR", Desc: "scope all MCP file operations under a directory prefix"},
				{Name: "--read-only", Desc: "expose only read-only tools (ls, stat, read, grep, find)"},
				{Name: "--max-read-bytes N", Desc: "default and maximum byte cap for drive9_read (default 262144)"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 mcp", Desc: "start stdio MCP server on active context"},
				{Command: "drive9 mcp --root /workspace --read-only", Desc: "read-only MCP server scoped to /workspace"},
			},
		},
		{
			Name:    "doctor",
			Args:    "fuse",
			Summary: "diagnose local runtime prerequisites",
			Flags: []visualHelpFlag{
				{Name: "--mountpoint PATH", Desc: "mountpoint path to inspect (includes supervision/stale checks)"},
				{Name: "--cache-dir DIR", Desc: "cache directory to inspect"},
				{Name: "--server URL", Desc: "drive9 server URL to check"},
				{Name: "--timeout DURATION", Desc: "server connectivity timeout"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 doctor fuse", Desc: "check FUSE support"},
				{Command: "drive9 doctor fuse --mountpoint ./mnt --server http://127.0.0.1:9009", Desc: "check a local dev mount target and server"},
			},
		},
		{
			Name:    "update",
			Args:    "[--check] [--force] [--base-url URL]",
			Summary: "update the drive9 CLI binary in place",
			Badge:   "HTTPS",
			Flags: []visualHelpFlag{
				{Name: "--check", Desc: "report available update without installing"},
				{Name: "--force", Desc: "reinstall current or older release"},
				{Name: "--base-url URL", Desc: "release root; HTTPS required by default"},
			},
			Examples: []visualHelpExample{
				{Command: "drive9 update --check", Desc: "check latest release"},
				{Command: "drive9 update", Desc: "install newer release"},
			},
		},
	}
}

func newHelpStyle(color bool) helpStyle {
	if !color {
		return helpStyle{}
	}
	return helpStyle{
		reset:   "\x1b[0m",
		bold:    "\x1b[1m",
		dim:     "\x1b[2m",
		cmd:     "\x1b[1;36m",
		arg:     "\x1b[3;32m",
		flag:    "\x1b[33m",
		meta:    "\x1b[35m",
		accent:  "\x1b[36m",
		badge:   "\x1b[1;38;5;213m",
		tree:    "\x1b[90m",
		comment: "\x1b[2;37m",
	}
}

func (s helpStyle) command(v string) string {
	return s.wrap(s.cmd, v)
}

func (s helpStyle) argText(v string) string {
	return s.wrap(s.arg, v)
}

func (s helpStyle) flagText(v string) string {
	return colorFlagMetavars(s, v)
}

func (s helpStyle) commentText(v string) string {
	return s.wrap(s.comment, v)
}

func (s helpStyle) treeText(v string) string {
	return s.wrap(s.tree, v)
}

func (s helpStyle) section(v string) string {
	return s.wrap(s.bold, v)
}

func (s helpStyle) badgeText(v string) string {
	return s.wrap(s.badge, "["+v+"]")
}

func (s helpStyle) arrow() string {
	return s.wrap(s.accent, "→")
}

func (s helpStyle) exampleCommand(v string) string {
	fields := strings.Fields(v)
	for i, field := range fields {
		switch {
		case i == 0 || (i == 1 && field != "help"):
			fields[i] = s.command(field)
		case strings.HasPrefix(field, "-"):
			fields[i] = s.flagText(field)
		case strings.HasPrefix(field, ":/") || strings.HasPrefix(field, "./") || strings.HasPrefix(field, "https://"):
			fields[i] = s.argText(field)
		}
	}
	return strings.Join(fields, " ")
}

func (s helpStyle) wrap(code, v string) string {
	if code == "" {
		return v
	}
	return code + v + s.reset
}

func colorFlagMetavars(s helpStyle, v string) string {
	if s.flag == "" {
		return v
	}
	fields := strings.Fields(v)
	for i, field := range fields {
		if strings.HasPrefix(field, "-") {
			fields[i] = s.wrap(s.flag, field)
			continue
		}
		allMeta := true
		for _, r := range field {
			if r < 'A' || r > 'Z' {
				allMeta = false
				break
			}
		}
		if allMeta || strings.HasPrefix(field, "<") || strings.HasPrefix(field, "[") {
			fields[i] = s.wrap(s.meta, field)
		}
	}
	return strings.Join(fields, " ")
}
