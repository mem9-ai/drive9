package cli

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func gitSetup(args []string) error {
	f := flag.NewFlagSet("git setup", flag.ContinueOnError)
	js := f.Bool("json", false, "print workspace ID and HTTPS remote prefix as JSON")
	f.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: drive9 git setup [--json]\nConfigure Git credentials for this workspace without changing remotes or branches.")
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: drive9 git setup [--json]")
	}
	g, err := newGitAccess(ResolveCredentials())
	if err != nil {
		return err
	}
	d, err := g.discover()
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
	fmt.Printf("Workspace Git ready: %s\nRemote prefix: %s\n\nWith an existing commit, replace shop with your repository name:\n  git remote add drive9 %sshop.git\n  git push drive9 HEAD\n\nIf you have no upstream, use origin instead and run git push -u origin HEAD.\n", d.Space, d.Prefix, d.Prefix)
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
	defer os.Remove(tmp.Name())
	helper := "!'" + strings.ReplaceAll(filepath.ToSlash(exe), "'", "'\\''") + "' git credential " + d.Prefix
	_, err = fmt.Fprintf(tmp, "[credential %q]\n\tuseHttpPath = true\n\thelper =\n\thelper = %q\n", d.Prefix, helper)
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
	return nil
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
		err = g.fill(args[0], os.Stdin, os.Stdout)
	}
	if err != nil {
		fmt.Fprint(os.Stdout, "quit=true\n\n")
	}
	return err
}

func (g gitAccess) fill(prefix string, r io.Reader, w io.Writer) error {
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
	if scanner.Err() != nil || fields["protocol"] != "https" || "https://"+fields["host"] != g.origin || (fields["username"] != "" && fields["username"] != "drive9") {
		return invalid
	}
	path := fields["path"]
	base := "git/" + space + "/"
	repo := strings.TrimSuffix(strings.TrimPrefix(path, base), ".git")
	if path != base+repo+".git" || !gitRepoName.MatchString(repo) || strings.Contains(repo, "..") || strings.HasSuffix(repo, ".") || strings.HasSuffix(repo, ".git") || strings.HasSuffix(repo, ".wiki") {
		return invalid
	}
	a, err := g.grant(gitDiscovery{Space: space, Prefix: prefix}, repo)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "username=drive9\npassword=%s\npassword_expiry_utc=%d\n\n", a.Token, a.Expires.Unix())
	return err
}
