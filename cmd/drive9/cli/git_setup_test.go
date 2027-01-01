package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func fixtureGitChain(string, string) error { return nil }

func TestGitAccessExchange(t *testing.T) {
	var origin string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req gitAccessRequest
		if r.Method != "POST" || r.URL.RequestURI() != "/v1/git/access" || r.Header.Get("Authorization") != "Bearer synthetic-parent" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("unexpected access request")
			w.WriteHeader(400)
			return
		}
		prefix := origin + "/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/"
		switch req {
		case gitAccessRequest{Operation: "discover"}:
			if _, err := fmt.Fprintf(w, `{"space":"gaaaaaaaaaaaaaaaaaaaaaaaaaa","remote_prefix":%q}`, prefix); err != nil {
				t.Error(err)
			}
		case gitAccessRequest{Operation: "grant", Space: "gaaaaaaaaaaaaaaaaaaaaaaaaaa", Repo: "shop"}:
			if _, err := fmt.Fprintf(w, `{"space":"gaaaaaaaaaaaaaaaaaaaaaaaaaa","repo":"shop","token":"d9git_test-ticket","remote_url":%q,"actions":["read"],"expires_at":%q}`, prefix+"shop.git", time.Now().Add(time.Minute).UTC().Format(time.RFC3339)); err != nil {
				t.Error(err)
			}
		default:
			t.Error("unexpected access body")
			w.WriteHeader(403)
		}
	}))
	defer srv.Close()
	origin = srv.URL
	g, err := newGitAccess(ResolvedCredentials{Kind: CredentialOwner, APIKey: "synthetic-parent", Server: origin + "/"})
	if err != nil {
		t.Fatal(err)
	}
	g.transport = srv.Client().Transport
	d, err := g.discover("")
	if err != nil {
		t.Fatal(err)
	}
	input := "protocol=https\nhost=" + strings.TrimPrefix(origin, "https://") + "\npath=git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/shop.git\nusername=drive9\n\n"
	var buf bytes.Buffer
	if err := g.fill(d.Prefix, strings.NewReader(input), &buf, fixtureGitChain); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(buf.String(), "username=drive9\npassword=d9git_test-ticket\npassword_expiry_utc=") || strings.Contains(buf.String(), g.key) {
		t.Fatal("invalid helper response")
	}
}

func TestGitAccessCanonicalHost(t *testing.T) {
	g, err := newGitAccess(ResolvedCredentials{Kind: CredentialOwner, APIKey: "fake", Server: "https://EXAMPLE.invalid:8443/"})
	if err != nil || g.origin != "https://example.invalid:8443" {
		t.Errorf("unexpected normalized origin %q: %v", g.origin, err)
	}
}

func TestGitAccessRejectsUnboundRequests(t *testing.T) {
	for _, server := range []string{"http://example.org", "https://u@example.org", "https://example.org/?q", "https://example.org/#", "https://example.org/path", "https://*.example.org"} {
		if _, err := newGitAccess(ResolvedCredentials{Kind: CredentialOwner, APIKey: "fake", Server: server}); err == nil {
			t.Errorf("accepted %s", server)
		}
	}
	g := gitAccess{origin: "https://example.invalid", key: "fake", transport: gitUnexpectedRequest{t}}
	prefix := g.origin + "/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/"
	base := "protocol=https\nhost=example.invalid\npath=git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/shop.git\n"
	for _, in := range []string{strings.Replace(base, "https", "http", 1), strings.Replace(base, "invalid", "invalid:444", 1), strings.Replace(base, "gaaaaaaaaaaaaaaaaaaaaaaaaaa", "gabbbbbbbbbbbbb", 1), base + "host=example.invalid\n", base + "username=other\n", base + "url=https://elsewhere\n", base + strings.Repeat("x", 17000)} {
		var out bytes.Buffer
		if err := g.fill(prefix, strings.NewReader(in), &out, fixtureGitChain); err == nil || out.Len() != 0 {
			t.Error("accepted invalid input")
		}
	}
	for _, repo := range []string{"", "Shop", "a/b", "%2f", "../other", "a..b", "x.git", "x.wiki", "x.wiki.wiki", "x.git.wiki", strings.Repeat("a", 64), "x?", "x#", "x.", "a\nhost=bad"} {
		if err := g.fill(prefix, strings.NewReader(strings.Replace(base, "shop", repo, 1)), &bytes.Buffer{}, fixtureGitChain); err == nil {
			t.Errorf("accepted %q", repo)
		}
	}
	if err := g.fill("https://other.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/", strings.NewReader(base), &bytes.Buffer{}, fixtureGitChain); err == nil {
		t.Error("accepted wrong binding")
	}
}

type gitUnexpectedRequest struct{ t *testing.T }

func (g gitUnexpectedRequest) RoundTrip(*http.Request) (*http.Response, error) {
	g.t.Fatal("unbound request reached network")
	return nil, nil
}

func TestGitAccessRejectsUnsafeResponses(t *testing.T) {
	for _, code := range []int{200, 307, 401, 403, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/git/access" {
					t.Error("followed redirect")
				}
				w.Header().Set("Location", "/unexpected")
				w.WriteHeader(code)
				if _, err := fmt.Fprint(w, `{"space":"gaaaaaaaaaaaaaaaaaaaaaaaaaa","remote_prefix":"https://other.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/","token":"hidden-example","remote_url":"https://other.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/shop.git","actions":["read"],"expires_at":"2099-01-01T00:00:00Z"}`); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			g := gitAccess{origin: srv.URL, key: "fake", transport: srv.Client().Transport}
			_, err := g.discover("")
			if err == nil || strings.Contains(err.Error(), "hidden-example") {
				t.Fatal("unsafe discovery")
			}
			_, err = g.grant(gitDiscovery{Space: "gaaaaaaaaaaaaaaaaaaaaaaaaaa", Prefix: g.origin + "/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/"}, "shop")
			if err == nil || strings.Contains(err.Error(), "hidden-example") {
				t.Fatal("unsafe grant")
			}
		})
	}
}

func TestGitSetupScopedConfig(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell fixture")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("requires git")
	}
	home := t.TempDir()
	// Git can pass directory and config overrides to subprocesses, e.g. in hooks.
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "GIT_") {
			t.Setenv(key, "")
			if err := os.Unsetenv(key); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Chdir(home)
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(home))
	t.Setenv("HOME", home)
	t.Setenv("GIT_CONFIG_GLOBAL", filepath.Join(home, ".gitconfig"))
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
	t.Setenv("GIT_CONFIG_COUNT", "0")
	t.Setenv("GIT_ASKPASS", "false")
	exe := filepath.Join(home, "agent's cli")
	err := os.WriteFile(exe, []byte(`#!/bin/sh
[ "$1 $2 $3 $4" = "git credential https://example.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/ get" ] || exit 1
input=$(cat)
printf "%s\n" "$input" | grep -Eq '^username=(drive9)?$' || exit 1
printf "%s\n" "$input" | grep -qx 'path=git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/shop.git' || exit 1
printf 'username=drive9\npassword=fake\n\n'
`), 0700)
	if err != nil {
		t.Fatal(err)
	}
	run := func(input string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = home
		cmd.Stdin = strings.NewReader(input)
		data, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatal(err, string(data))
		}
		return string(data)
	}
	run("", "config", "--global", "credential.username", "alice")
	run("", "config", "--global", "credential.helper", "store")
	d := gitDiscovery{Space: "gaaaaaaaaaaaaaaaaaaaaaaaaaa", Prefix: "https://example.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/"}
	for i := 0; i < 2; i++ {
		if err := installGitHelper(d, exe); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(run("", "config", "--global", "--get-all", "include.path"), "\n"); n != 1 {
		t.Fatalf("got %d includes", n)
	}
	in := "url=" + d.Prefix + "shop.git\n\n"
	// Native Git rejects a matching bare helper even before a later reset.
	global := os.Getenv("GIT_CONFIG_GLOBAL")
	original, err := os.ReadFile(global)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		prefix string
		valid  bool
	}{
		{"[credential]\nhelper\n", false},
		{"[credential]\nhelper =\n", true},
		{"[credential \"https://elsewhere.invalid\"]\nhelper\n", true},
	} {
		if err := os.WriteFile(global, append([]byte(tc.prefix), original...), 0600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("git", "credential", "fill")
		cmd.Stdin = strings.NewReader(in)
		if err := cmd.Run(); (err == nil) != tc.valid {
			t.Errorf("native Git: %q: %v", tc.prefix, err)
		}
		if err := checkGitHelperChain(d.Prefix, "shop", exe); (err == nil) != tc.valid {
			t.Errorf("checker: %q: %v", tc.prefix, err)
		}
	}
	if err := os.WriteFile(global, original, 0600); err != nil {
		t.Fatal(err)
	}
	data := run(in, "credential", "fill")
	if !strings.Contains(data, "password=fake") {
		t.Fatal("helper not called")
	}
	run(data, "credential", "approve")
	if _, err := os.Stat(filepath.Join(home, ".git-credentials")); !os.IsNotExist(err) {
		t.Error("inherited store received ticket")
	}
	for _, u := range []string{"https://example.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa2/shop.git", "https://elsewhere.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/shop.git", "http://example.invalid/git/gaaaaaaaaaaaaaaaaaaaaaaaaaa/shop.git"} {
		if got := run("", "config", "--get-urlmatch", "credential.username", u); got != "alice\n" {
			t.Errorf("unrelated username changed: %q", got)
		}
		if got := run("", "config", "--get-urlmatch", "credential.helper", u); got != "store\n" {
			t.Errorf("changed unrelated helper %q", got)
		}
	}
	for key, value := range map[string]string{"username": "alice", "useHttpPath": "false"} {
		setting := "credential." + d.Prefix + "shop.git." + key
		run("", "config", "--global", setting, value)
		if err := installGitHelper(d, exe); err != nil {
			t.Fatal(err)
		}
		if err := checkGitHelperChain(d.Prefix, "shop", exe); err != nil {
			t.Fatalf("earlier %s is overridden by the installed include: %v", key, err)
		}
		if got := run(in, "credential", "fill"); !strings.Contains(got, "password=fake") {
			t.Fatalf("native Git failed to override earlier %s", key)
		}
		if err := checkGitHelperChain(d.Prefix, "other", exe); err != nil {
			t.Fatal(err)
		}
		run("", "config", "--global", "--unset", setting)
	}
	run("", "init", "-q")
	run("", "config", "--local", "credential.username", "alice")
	if checkGitHelperChain(d.Prefix, "shop", exe) == nil {
		t.Fatal("local username override accepted")
	}
	run("", "config", "--local", "--unset", "credential.username")
	if err := checkGitHelperChain(d.Prefix, "shop", exe); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		field, first, last, override string
		valid                        bool
	}{
		{"username", "alice", "drive9", d.Prefix, true},
		{"username", "drive9", "alice", d.Prefix, false},
		{"username", "alice", "drive9", "https://elsewhere.invalid/", false},
		{"username", "", "", "", true},
		{"useHttpPath", "false", "true", d.Prefix, true},
		{"useHttpPath", "true", "false", d.Prefix, false},
		{"useHttpPath", "false", "true", "https://elsewhere.invalid/", false},
		{"useHttpPath", "2", "", "", true},
		{"useHttpPath", "0", "", "", false},
	} {
		key := "credential." + tc.field
		scoped := "credential." + tc.override + "." + tc.field
		run("", "config", "--local", key, tc.first)
		if tc.override != "" {
			run("", "config", "--local", scoped, tc.last)
		}
		if err := checkGitHelperChain(d.Prefix, "shop", exe); (err == nil) != tc.valid {
			t.Errorf("config %+v: %v", tc, err)
		}
		if tc.valid && !strings.Contains(run(in, "credential", "fill"), "password=fake") {
			t.Errorf("native Git disagreed: %+v", tc)
		}
		if tc.override != "" {
			run("", "config", "--local", "--unset", scoped)
		}
		run("", "config", "--local", "--unset", key)
	}
	{
		config := filepath.Join(home, "missing-value")
		run("", "config", "--local", "include.path", config)

		for _, later := range []string{"", "username = drive9\n"} {
			if err := os.WriteFile(config, []byte("[credential]\nusername\n"+later), 0600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("git", "credential", "fill")
			cmd.Stdin = strings.NewReader(in)
			if err := cmd.Run(); err == nil {
				t.Errorf("native Git accepted missing username value before %q", later)
			}
			if checkGitHelperChain(d.Prefix, "shop", exe) == nil {
				t.Errorf("accepted missing username value before %q", later)
			}
		}
		run("", "config", "--local", "--unset", "include.path")
	}
	{
		config := filepath.Join(home, "path-settings")
		run("", "config", "--local", "include.path", config)
		for _, tc := range []struct {
			config string
			valid  bool
		}{
			{`[credential "drive9@example.invalid"]
useHttpPath=false`, false},
			{`[credential "https://drive9@example.invalid"]
useHttpPath=false`, true},
			{`[credential]
useHttpPath`, false},
			{`[credential]
useHttpPath=invalid
useHttpPath=true`, false},
			{`[credential]
useHttpPath=false
useHttpPath=true`, true},
			{`[credential "drive9@example.invalid"]
useHttpPath=true
[credential]
username=alice
[credential "drive9@example.invalid"]
useHttpPath=false
[credential]
username=drive9`, true},
			{`[credential "elsewhere.invalid"]
useHttpPath=invalid`, true},
		} {
			if err := os.WriteFile(config, []byte(tc.config+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("git", "credential", "fill")
			cmd.Stdin = strings.NewReader(in)
			if err := cmd.Run(); (err == nil) != tc.valid {
				t.Errorf("native Git: %q: %v", tc.config, err)
			}
			if err := checkGitHelperChain(d.Prefix, "shop", exe); (err == nil) != tc.valid {
				t.Errorf("checker: %q: %v", tc.config, err)
			}
		}
		run("", "config", "--local", "--unset", "include.path")
	}
	for field, bad := range map[string]string{"username": "alice", "useHttpPath": "false"} {
		scoped := "credential." + d.Prefix + "." + field
		key := "credential." + field
		good := "true"
		if field == "username" {
			good = "drive9"
		}
		run("", "config", "--local", scoped, good)
		run("", "config", "--local", key, bad)
		if checkGitHelperChain(d.Prefix, "shop", exe) == nil {
			t.Errorf("later default ignored for %s", field)
		}
		run("", "config", "--local", "--unset", scoped)
		run("", "config", "--local", "--unset", key)
	}
	// A username-specific reset applies only after Git knows the username.
	run("", "config", "--local", "credential.helper", "store")
	resetKey := "credential.https://drive9@example.invalid.helper"
	run("", "config", "--local", resetKey, "")
	run("", "config", "--local", "--add", "credential."+d.Prefix+".helper", gitHelperCommand(exe, d.Prefix))
	if checkGitHelperChain(d.Prefix, "shop", exe) == nil {
		t.Fatal("username-specific reset hid a helper in the initial lookup")
	}
	run("", "config", "--local", "--unset", resetKey)
	run("", "config", "--local", "--unset-all", "credential."+d.Prefix+".helper")
	run("", "config", "--local", "--add", "credential.helper", "")
	run("", "config", "--local", "--add", "credential."+d.Prefix+".helper", gitHelperCommand(exe, d.Prefix))
	if err := checkGitHelperChain(d.Prefix, "shop", exe); err != nil {
		t.Errorf("reset should discard store: %v", err)
	}
	run("", "config", "--local", "--unset-all", "credential.helper")
	run("", "config", "--local", "--unset-all", "credential."+d.Prefix+".helper")
	other := gitDiscovery{Space: "gabbbbbbbbbbbbb", Prefix: "https://example.invalid/git/gabbbbbbbbbbbbb/"}
	if err := installGitHelper(other, exe); err != nil {
		t.Fatal(err)
	}
	if err := checkGitHelperChain(d.Prefix, "shop", exe); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		scope    string
		conflict bool
	}{
		{"github.com", false}, {"example.invalid", true},
		{"github.com/team", false},
		{"example.invalid/git", false},
		{"example.invalid/git/" + d.Space + "/pay.git", false},
		{"example.invalid/git/" + d.Space + "/shop.git", true},
		{"example.invalid/git%2F" + d.Space + "/shop.git/", true},
		{"/git/" + d.Space + "/shop.git", true},
		{"drive9@example.invalid/git/" + d.Space + "/shop.git", true},
		{"other@example.invalid", false},
		{"https://", true}, {"http://", false},
		{"http://example.invalid", false},
		{"https://example.invalid:8443", false},
		{"https://example.invalid/team", false},
		{d.Prefix + "pay.git", false},
		{d.Prefix + "shop.git", true},
		{"https://example.invalid:443", true},
		{"https://drive9@example.invalid", true},
		{"https://example.invalid/git", true},
	} {
		key := "credential." + tc.scope + ".helper"
		run("", "config", "--local", key, "store")
		if err := checkGitHelperChain(d.Prefix, "shop", exe); (err != nil) != tc.conflict {
			t.Errorf("scope %q: got %v, want conflict=%v", tc.scope, err, tc.conflict)
		}
		if !strings.Contains(tc.scope, "://") || strings.HasSuffix(tc.scope, "://") {
			// Exercise credential's partial URL fallback, not just config --get-urlmatch.
			run(data, "credential", "approve")
			store := filepath.Join(home, ".git-credentials")
			_, err := os.Stat(store)
			if (err == nil) != tc.conflict {
				t.Errorf("native Git approve disagrees for %q", tc.scope)
			}
			if err == nil {
				if e := os.Remove(store); e != nil {
					t.Fatal(e)
				}
			}
		}
		run("", "config", "--local", "--unset", key)
	}
	// Git normally appends a new helper to its existing section. Make
	// the section explicitly later to reproduce an intervening setup tool.
	config := os.Getenv("GIT_CONFIG_GLOBAL")
	file, err := os.OpenFile(config, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fmt.Fprintln(file, "[credential]\n helper = store"); err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	if err = checkGitHelperChain(d.Prefix, "shop", exe); err == nil {
		t.Fatal("late store ignored")
	}
	if err = os.Chmod(config, 0640); err != nil {
		t.Fatal(err)
	}
	var first []byte
	for i := 0; i < 2; i++ {
		if err = installGitHelper(d, exe); err != nil {
			t.Fatal(err)
		}
		if err = checkGitHelperChain(d.Prefix, "shop", exe); err != nil {
			t.Errorf("setup failed to recover: %v", err)
		}
		if fi, e := os.Stat(config); e != nil || fi.Mode().Perm() != 0640 {
			t.Fatal("global configuration mode changed")
		}
		now, e := os.ReadFile(config)
		if e != nil {
			t.Fatal(e)
		}
		if i == 1 && !bytes.Equal(now, first) {
			t.Fatal("repeated setup changed global configuration")
		}
		first = now
	}
	if n := strings.Count(run("", "config", "--global", "--get-all", "include.path"), "\n"); n != 2 {
		t.Fatalf("expected both workspace includes exactly once, got %d", n)
	}
	run(data, "credential", "approve")
	if _, err = os.Stat(filepath.Join(home, ".git-credentials")); !os.IsNotExist(err) {
		t.Error("later store received ticket after setup")
	}
	for _, tc := range []struct {
		key, value string
		conflict   bool
	}{
		{"credential.helper", "", true},
		{"credential.useHttpPath", "false", true},
		{"credential." + d.Prefix + ".useHttpPath", "off", true},
		{"credential.useHttpPath", "true", false},
		{"credential.https://elsewhere.invalid.useHttpPath", "false", false},
		{"credential." + other.Prefix + ".helper", "", false},
	} {
		run("", "config", "--local", tc.key, tc.value)
		if err := installGitHelper(d, exe); (err != nil) != tc.conflict {
			t.Errorf("install with %s=%q: %v, want conflict=%v", tc.key, tc.value, err, tc.conflict)
		}
		run("", "config", "--local", "--unset", tc.key)
	}
	run("", "config", "--local", "credential.helper", "store")
	if err := checkGitHelperChain(d.Prefix, "shop", exe); err == nil {
		t.Fatal("repository store would receive short-lived credential")
	}

}

func TestGitAccessWikiAndGrantBinding(t *testing.T) {
	const space = "gaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, tc := range []struct{ repo, change string }{
		{strings.Repeat("a", 63), ""},

		{"shop", "space"}, {"shop", "repo"}, {"shop", "expired"}, {"shop", "action"}, {"shop", "token"}, {"shop", "remote"},
	} {
		t.Run(tc.repo+"-"+tc.change, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var in gitAccessRequest
				if json.NewDecoder(r.Body).Decode(&in) != nil || in.Space != space || in.Repo != tc.repo {
					t.Error("unexpected repository")
					w.WriteHeader(403)
					return
				}
				a := gitGrant{Space: space, Repo: tc.repo, Remote: "https://" + r.Host + "/git/" + space + "/" + tc.repo + ".git", Actions: []string{"read"}, Token: "d9git_example", Expires: time.Now().Add(time.Minute)}
				switch tc.change {
				case "space":
					a.Space = "gabbbbbbbbbbbbb"
				case "repo":
					a.Repo = "other"
				case "expired":
					a.Expires = time.Now().Add(-time.Minute)
				case "action":
					a.Actions = []string{"admin"}
				case "token":
					a.Token += "\nusername=bad"
				case "remote":
					a.Remote += "?other"
				}
				if err := json.NewEncoder(w).Encode(a); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			g := gitAccess{origin: srv.URL, key: "fake", transport: srv.Client().Transport}
			input := "protocol=https\nhost=" + strings.TrimPrefix(srv.URL, "https://") + "\npath=git/" + space + "/" + tc.repo + ".git\n\n"
			var out bytes.Buffer
			err := g.fill(srv.URL+"/git/"+space+"/", strings.NewReader(input), &out, fixtureGitChain)
			if tc.change == "" {
				if err != nil || !strings.Contains(out.String(), "password=d9git_example") {
					t.Fatal("valid grant rejected", err)
				}
			} else if err == nil || out.Len() != 0 {
				t.Fatal("invalid grant accepted")
			}
		})
	}
}

func TestGitSpaceDiscovery(t *testing.T) {
	id := "gs" + strings.Repeat("b", 24)
	for _, tc := range []struct {
		input, name string
		ok          bool
	}{
		{"team-a", "team-a", true}, {"team-a", "", false}, {"team-a", "different", false},
		{id, "", true}, {"gs" + strings.Repeat("c", 24), "", false},
	} {
		t.Run(tc.input+"-"+tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req gitAccessRequest
				if json.NewDecoder(r.Body).Decode(&req) != nil || req != (gitAccessRequest{Operation: "discover", Space: tc.input}) {
					t.Error("unexpected selector")
				}
				if err := json.NewEncoder(w).Encode(map[string]string{"space": id, "space_name": tc.name, "remote_prefix": "https://" + r.Host + "/git/" + id + "/"}); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			g := gitAccess{origin: srv.URL, key: "fixture", transport: srv.Client().Transport}
			d, err := g.discover(tc.input)
			if (err == nil) != tc.ok || tc.ok && d.Space != id {
				t.Fatalf("discovery = %v, %v", d, err)
			}
		})
	}
}

func TestGitSetupRejectsInvalidSpace(t *testing.T) {
	for _, arg := range []string{"", "../x", "/x", "a/b", "A", strings.Repeat("a", 64)} {
		if err := gitSetup([]string{"--space", arg}); err == nil || !strings.Contains(err.Error(), "valid space") {
			t.Fatalf("selector %q: %v", arg, err)
		}
	}
}

func TestGitLayerDenial(t *testing.T) {
	for _, code := range []string{"git_layer_unsupported", "UNSUPPORTED_IN_LAYER_VIEW", "other"} {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if code == "UNSUPPORTED_IN_LAYER_VIEW" {
				w.WriteHeader(501)
			} else {
				w.WriteHeader(403)
			}
			if err := json.NewEncoder(w).Encode(map[string]string{"code": code, "error": "private-body"}); err != nil {
				t.Error(err)
			}
		}))
		g := gitAccess{origin: srv.URL, key: "fixture", transport: srv.Client().Transport}
		_, err := g.discover("")
		srv.Close()
		if err == nil || strings.Contains(err.Error(), "private-body") || strings.Contains(err.Error(), "main filesystem") != (code != "other") {
			t.Fatalf("code %s: %v", code, err)
		}
	}
}

func TestGitBatchScopeMatches(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("requires git")
	}
	target := "https://example.invalid/git/team/shop.git"
	var entries [][]byte
	for i := 0; i < 30; i++ {
		entries = append(entries, []byte(fmt.Sprintf("credential.https://example.invalid/git/team%d/.helper\nignored", i)))
	}
	for _, scope := range []string{"https://example.invalid:443", "https://example.invalid/git/", target} {
		entries = append(entries, []byte("credential."+scope+".helper\nignored"))
	}
	matches, err := gitScopeMatches(entries, target)
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 33 {
		t.Fatalf("got %d scopes", len(matches))
	}
	for scope, match := range matches {
		want := scope == "https://example.invalid:443" || scope == "https://example.invalid/git/" || scope == target
		if match.full != want {
			t.Errorf("scope %q matched=%v", scope, match.full)
		}
	}
}
