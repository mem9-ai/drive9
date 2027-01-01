package cli

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func gitSetup(args []string) error {
	f := flag.NewFlagSet("git setup", flag.ContinueOnError)
	js := f.Bool("json", false, "print space ID and HTTPS remote prefix as JSON")
	var space string
	f.Func("space", "select a space by ID or workspace alias", func(value string) error {
		if space != "" || !gitSpaceSelector.MatchString(value) {
			return errors.New("specify one valid space name or ID")
		}
		space = value
		return nil
	})
	f.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: drive9 git setup [--space <name-or-id>] [--json]\nConfigure Git credentials for this workspace without changing remotes or branches.")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: drive9 git setup [--space <name-or-id>] [--json]")
	}
	g, err := newGitAccess(ResolveCredentials())
	if err != nil {
		return err
	}
	d, err := g.discover(space)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if err = installGitHelper(d, exe); err != nil {
		return err
	}
	if *js {
		return json.NewEncoder(os.Stdout).Encode(d)
	}
	fmt.Printf("Workspace Git ready: %s\nRemote prefix: %s\n\nWith an existing commit, replace shop with your repository name:\n  git remote add drive9 %sshop.git\n  git push drive9 HEAD\n\nUse origin instead only if that name is unused. To set upstream tracking, add -u to the push command.\n", d.Space, d.Prefix, d.Prefix)
	return nil
}

// An empty helper resets inherited helpers only for this URL. Install the
// complete section as one include so Git never sees a half-written helper.
func installGitHelper(d gitDiscovery, exe string) error {
	dir := configDir()
	if dir == "" || !filepath.IsAbs(dir) || !filepath.IsAbs(exe) || strings.ContainsAny(exe+dir, "\r\n") {
		return errors.New("Git setup requires an absolute home and executable path")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file := filepath.Join(dir, fmt.Sprintf("git-%x.inc", sha256.Sum256([]byte(d.Prefix))))
	tmp, err := os.CreateTemp(dir, ".git-install-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	helper := gitHelperCommand(exe, d.Prefix)
	_, err = fmt.Fprintf(tmp, "[credential %q]\n\tuseHttpPath = true\n\thelper =\n\tusername = drive9\n\thelper = %q\n", d.Prefix, helper)
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(tmp.Name(), file); err != nil {
		return err
	}
	// --fixed-value makes re-running setup idempotent, leaving other includes intact.
	path := filepath.ToSlash(file)
	if err = exec.Command("git", "config", "--global", "--fixed-value", "--replace-all", "include.path", path, path).Run(); err != nil {
		return errors.New("could not configure the workspace helper; check Git >= 2.30 and writable global Git config")
	}
	if err := moveGitIncludeLast(path); err != nil {
		return err
	}
	// Check workspace-wide overrides here. The helper checks the specific
	// repository again before requesting credentials.
	return checkGitHelperChain(d.Prefix, "", exe)
}

// --replace-all preserves the old position, even when another credential
// store was added after setup. Move only our include, under Git's lock, so
// a failed update never leaves an existing workspace without its reset.
func moveGitIncludeLast(path string) error {
	origin, err := exec.Command("git", "config", "--global", "--no-includes", "--null", "--show-origin", "--fixed-value", "--get-all", "include.path", path).Output()
	if err != nil {
		return errors.New("cannot locate global Git config")
	}
	src, _, ok := strings.Cut(string(origin), "\x00")
	if !ok || !strings.HasPrefix(src, "file:") {
		return errors.New("expected file-backed global Git config")
	}
	file, err := filepath.EvalSymlinks(strings.TrimPrefix(src, "file:"))
	if err != nil {
		return err
	}
	lock := file + ".lock"
	f, err := os.OpenFile(lock, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(lock)
		}
	}()
	info, err := os.Stat(file)
	if err != nil {
		_ = f.Close()
		return err
	}
	original, err := os.ReadFile(file)
	if err == nil {
		_, err = f.Write(original)
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = exec.Command("git", "config", "--file", lock, "--no-includes", "--fixed-value", "--unset-all", "include.path", path).Run(); err != nil {
		return errors.New("cannot move workspace Git include")
	}
	rest, err := os.ReadFile(lock)
	if err != nil {
		return err
	}
	if len(rest) > 0 && rest[len(rest)-1] != '\n' {
		rest = append(rest, '\n')
	}
	rest = fmt.Appendf(rest, "[include]\n\tpath = %q\n", path)
	if err = os.WriteFile(lock, rest, 0600); err != nil {
		return err
	}
	if err = os.Chmod(lock, info.Mode().Perm()); err != nil {
		return err
	}
	if err = os.Rename(lock, file); err != nil {
		return err
	}
	committed = true
	return nil
}

func gitHelperCommand(exe, prefix string) string {
	return "!'" + strings.ReplaceAll(filepath.ToSlash(exe), "'", "'\\''") + "' git credential " + prefix
}

// Git sends "store" to every helper in the effective chain after a successful
// request, including helpers added by repository config after our reset.
// Refuse to issue a ticket if we cannot prove our helper ends the chain.
func checkGitHelperChain(prefix, repo, exe string) error {
	invalid := errors.New("cannot isolate the Drive9 credential helper; check credential.username, credential.helper and credential.useHttpPath in this checkout and rerun drive9 git setup")
	data, err := exec.Command("git", "config", "--includes", "--null", "--get-regexp", `^credential(\..*)?\.(helper|usehttppath|username)$`).Output()
	if err != nil {
		return invalid
	}
	remote := prefix
	if repo != "" {
		remote += repo + ".git"
	}
	// A reset scoped to drive9@ applies to store but not to the initial
	// username-less lookup. Both chains must isolate the installed helper.
	entries := bytes.Split(data, []byte{0})
	storeURL := strings.Replace(remote, "https://", "https://drive9@", 1)
	if !gitChainIsolated(entries, prefix, remote, exe, false) ||
		!gitChainIsolated(entries, prefix, storeURL, exe, true) {
		return invalid
	}
	return nil
}

func gitChainIsolated(entries [][]byte, prefix, target, exe string, store bool) bool {
	// Native Git applies matching entries in file order. A reset clears
	// helpers only. Username and useHttpPath retain their last matching value.
	ownKey := "credential." + prefix + ".helper"
	ownHelper := gitHelperCommand(exe, prefix)
	started, found, conflict := false, false, false
	username := ""
	if store {
		username = "drive9"
	}
	pathEnabled := false
	matches, err := gitScopeMatches(entries, target)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		k, v, explicit := strings.Cut(string(entry), "\n")
		if k == "" {
			continue
		}
		if k == ownKey && v == "" && explicit {
			started = true
		}
		if !started && explicit && strings.HasSuffix(k, ".helper") {
			continue
		}
		dot := strings.LastIndexByte(k, '.')
		if dot < 0 {
			return false
		}
		section, field := k[:dot], k[dot+1:]
		if store && field != "helper" {
			continue
		}
		if section != "credential" {
			match := matches[strings.TrimPrefix(section, "credential.")]
			if !match.full && (match.partial == nil || !partialGitScopeMatches(match.partial, target, username)) {
				continue
			}
		}
		switch field {
		case "username":
			// Git rejects a bare username before applying later overrides.
			if !explicit {
				return false
			}
			username = v
		case "usehttppath":
			if !explicit {
				return false
			}
			pathEnabled, err = parseGitPathFlag(v)
			if err != nil {
				return false
			}
		case "helper":
			switch {
			case !explicit:
				return false
			case v == "":
				found, conflict = false, false
			case k == ownKey && v == ownHelper:
				found = true
			default:
				conflict = true
			}
		}
	}
	return found && !conflict && (store || gitUsernameAllowed(username) && pathEnabled)
}

func gitUsernameAllowed(username string) bool { return username == "" || username == "drive9" }

func parseGitPathFlag(value string) (bool, error) {
	switch value {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	// Delegate numeric values and Git's other boolean spellings to Git.
	out, err := exec.Command("git", "config", "--file", "-", "--no-includes", "--type=bool", "--default="+value, "--get", "credential.usehttppath").Output()
	return string(out) == "true\n", err
}

type gitScopeMatch struct {
	full    bool
	partial *url.URL
}

// Give each full URL a separate marker so overlapping patterns all survive
// Git's most-specific-key selection. Never copy helper commands into stdin.
func gitScopeMatches(entries [][]byte, target string) (map[string]gitScopeMatch, error) {
	matches := make(map[string]gitScopeMatch)
	markers := make(map[string]string)
	var config strings.Builder
	config.WriteString("[credential]\nbase = yes\n")
	for _, entry := range entries {
		key, _, _ := strings.Cut(string(entry), "\n")
		key = strings.TrimPrefix(key, "credential.")
		dot := strings.LastIndexByte(key, '.')
		if dot < 0 {
			continue
		}
		scope := key[:dot]
		if _, seen := matches[scope]; seen {
			continue
		}
		if strings.ContainsAny(scope, "\r\n\t") {
			return nil, errors.New("invalid credential scope")
		}
		hasScheme := strings.Contains(scope, "://")
		raw := scope
		if !hasScheme {
			raw = "https://" + scope
		}
		u, err := url.Parse(raw)
		if err != nil || u.Scheme == "" || u.Opaque != "" || strings.ContainsAny(u.Path+u.User.Username(), "\x00\r\n") {
			return nil, errors.New("invalid credential scope")
		}
		if !hasScheme || u.Host == "" {
			matches[scope] = gitScopeMatch{partial: u}
			continue
		}
		matches[scope] = gitScopeMatch{}
		marker := fmt.Sprintf("m%d", len(markers))
		markers["credential."+marker] = scope
		fmt.Fprintf(&config, "[credential %q]\n%s = yes\n", scope, marker)
	}
	if len(markers) == 0 {
		return matches, nil
	}
	cmd := exec.Command("git", "config", "--file", "-", "--no-includes", "--get-urlmatch", "credential", target)
	cmd.Stdin = strings.NewReader(config.String())
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	for _, line := range strings.Split(string(out), "\n") {
		key, _, _ := strings.Cut(line, " ")
		if scope, ok := markers[key]; ok {
			matches[scope] = gitScopeMatch{full: true}
		}
	}
	return matches, nil
}

// git credential falls back to exact component comparison for partial
// scopes, unlike --get-urlmatch's prefix matching for complete URLs.
// Missing fields are wildcards. Only HTTPS and username drive9 are issued.
func partialGitScopeMatches(scope *url.URL, remote, username string) bool {
	remote = strings.Replace(remote, "https://drive9@", "https://", 1)
	host, path, _ := strings.Cut(strings.TrimPrefix(remote, "https://"), "/")
	if scope.Scheme != "https" || (scope.Host != "" && scope.Host != host) {
		return false
	}
	if scope.User != nil && scope.User.Username() != username {
		return false
	}
	if scope.RawQuery != "" || scope.Fragment != "" {
		return true
	}
	// Strip leading separators before decoding, trailing separators after.
	raw := strings.TrimLeft(scope.EscapedPath(), "/")
	if raw == "" {
		return true
	}
	decoded, err := url.PathUnescape(raw)
	return err != nil || strings.TrimRight(decoded, "/") == path
}

func gitCredential(args []string) error {
	if len(args) != 2 {
		return errors.New("run drive9 git setup to configure Git")
	}
	switch args[1] {
	case "store", "erase":
		return nil
	case "get":
	default:
		return errors.New("unknown Git credential action")
	}
	g, err := newGitAccess(ResolveCredentials())
	if err == nil {
		err = g.fill(args[0], os.Stdin, os.Stdout, func(prefix, repo string) error {
			exe, err := os.Executable()
			if err != nil {
				return err
			}
			return checkGitHelperChain(prefix, repo, exe)
		})
	}
	if err != nil {
		_, _ = fmt.Fprint(os.Stdout, "quit=true\n\n")
	}
	return err
}

func (g gitAccess) fill(prefix string, r io.Reader, w io.Writer, check func(string, string) error) error {
	invalid := errors.New("Git credential request does not match this workspace; select the correct Drive9 context and run drive9 git setup")
	space := strings.TrimSuffix(strings.TrimPrefix(prefix, g.origin+"/git/"), "/")
	if !gitSpaceName.MatchString(space) || prefix != g.origin+"/git/"+space+"/" {
		return invalid
	}
	fields := map[string]string{}
	scanner := bufio.NewScanner(io.LimitReader(r, 16385))
	size := 0
	for scanner.Scan() {
		line := scanner.Text()
		size += len(line) + 1
		if size > 16384 || strings.ContainsAny(line, "\x00\r") {
			return invalid
		}
		if line == "" {
			break
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return invalid
		}
		switch k {
		case "protocol", "host", "path", "username":
			if _, dup := fields[k]; dup {
				return invalid
			}
			fields[k] = v
		case "wwwauth[]", "capability[]", "state[]":
		default:
			return invalid
		}
	}
	if scanner.Err() != nil || fields["protocol"] != "https" || "https://"+fields["host"] != g.origin || !gitUsernameAllowed(fields["username"]) {
		return invalid
	}
	path := fields["path"]
	base := "git/" + space + "/"
	repo := strings.TrimSuffix(strings.TrimPrefix(path, base), ".git")
	if strings.HasSuffix(repo, ".wiki") {
		return errors.New("wiki repositories are unsupported in Workspace Git")
	}
	if path != base+repo+".git" || !gitRepoName.MatchString(repo) || strings.Contains(repo, "..") || strings.HasSuffix(repo, ".") || strings.HasSuffix(repo, ".git") {
		return invalid
	}
	if err := check(prefix, repo); err != nil {
		return err
	}
	a, err := g.grant(gitDiscovery{Space: space, Prefix: prefix}, repo)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "username=drive9\npassword=%s\npassword_expiry_utc=%d\n\n", a.Token, a.Expires.Unix())
	return err
}
