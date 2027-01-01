package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

type gitAccessRequest struct {
	Operation string `json:"operation"`
	Space     string `json:"space,omitempty"`
	Repo      string `json:"repo,omitempty"`
}

type gitDiscovery struct {
	Space  string `json:"space"`
	Prefix string `json:"remote_prefix"`
}

type gitGrant struct {
	Space   string    `json:"space"`
	Repo    string    `json:"repo"`
	Token   string    `json:"token"`
	Expires time.Time `json:"expires_at"`
	Actions []string  `json:"actions"`
	Remote  string    `json:"remote_url"`
}

var gitSpaceSelector = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
var gitSpaceName = regexp.MustCompile(`^g([a-z2-7]{26}|a[a-z2-7]{13}|s[a-z2-7]{24})$`)
var gitRepoName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
var gitHost = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.-]*(:[0-9]{1,5})?$`)

type gitAccess struct {
	origin    string
	key       string
	transport http.RoundTripper
}

func newGitAccess(r ResolvedCredentials) (gitAccess, error) {
	if (r.Kind != CredentialOwner && r.Kind != CredentialFSScoped) || r.APIKey == "" {
		return gitAccess{}, errors.New("select a Drive9 workspace with drive9 ctx use or set DRIVE9_API_KEY")
	}
	u, err := url.Parse(r.Server)
	if err != nil || u.Scheme != "https" || !gitHost.MatchString(u.Host) || strings.TrimSuffix(r.Server, "/") != "https://"+u.Host {
		return gitAccess{}, errors.New("select a Drive9 workspace with an HTTPS server origin")
	}
	return gitAccess{origin: "https://" + strings.ToLower(u.Host), key: r.APIKey}, nil
}

// Only send the parent credential to the resolved Drive9 origin. Never follow
// redirects or include the response body (which may contain secrets) in errors.
func (g gitAccess) exchange(in gitAccessRequest, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, g.origin+"/v1/git/access", bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid Drive9 Git access endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+g.key)
	req.Header.Set("Content-Type", "application/json")
	c := http.Client{Transport: g.transport, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := c.Do(req)
	if err != nil {
		return errors.New("cannot reach Drive9 Git access endpoint; check server and TLS configuration")
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized:
		return errors.New("Drive9 authorization expired or invalid; refresh the workspace credential")
	case http.StatusForbidden, http.StatusNotImplemented:
		var failure struct {
			Code string `json:"code"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&failure) == nil && (failure.Code == "git_layer_unsupported" || failure.Code == "UNSUPPORTED_IN_LAYER_VIEW") {
			return errors.New("workspace Git requires the main filesystem view; switch to the main workspace and retry")
		}
		if resp.StatusCode == http.StatusNotImplemented {
			return fmt.Errorf("Drive9 Git access failed (HTTP %d)", resp.StatusCode)
		}
		return errors.New("Git access denied; check workspace and repository permissions")
	case http.StatusNotFound:
		return errors.New("Git access unavailable; check the selected Drive9 region and workspace")
	default:
		return fmt.Errorf("Drive9 Git access failed (HTTP %d)", resp.StatusCode)
	}
	const max = 65536
	data, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	if err != nil || len(data) > max || json.Unmarshal(data, out) != nil {
		return errors.New("invalid Drive9 Git access response")
	}
	return nil
}

func (g gitAccess) discover(space string) (gitDiscovery, error) {
	var d struct {
		gitDiscovery
		Name string `json:"space_name"`
	}
	if err := g.exchange(gitAccessRequest{Operation: "discover", Space: space}, &d); err != nil {
		return gitDiscovery{}, err
	}
	if !gitSpaceName.MatchString(d.Space) || d.Prefix != g.origin+"/git/"+d.Space+"/" {
		return gitDiscovery{}, errors.New("unexpected workspace or Git remote prefix; check the Drive9 server")
	}
	if space != "" {
		matched := d.Name == space
		if gitSpaceName.MatchString(space) {
			matched = d.Space == space
		}
		if !matched {
			return gitDiscovery{}, errors.New("Git discovery did not confirm the requested space")
		}
	}
	return d.gitDiscovery, nil
}

func (g gitAccess) grant(d gitDiscovery, repo string) (gitGrant, error) {
	var a gitGrant
	if err := g.exchange(gitAccessRequest{Operation: "grant", Space: d.Space, Repo: repo}, &a); err != nil {
		return gitGrant{}, err
	}
	if a.Space != d.Space || a.Repo != repo || a.Remote != d.Prefix+repo+".git" {
		return gitGrant{}, errors.New("Git grant does not match the requested repository")
	}
	for _, action := range a.Actions {
		switch action {
		case "read", "write", "create":
		default:
			return gitGrant{}, errors.New("unknown Git grant action")
		}
	}
	if len(a.Actions) == 0 || !a.Expires.After(time.Now()) || !strings.HasPrefix(a.Token, "d9git_") || len(a.Token) <= len("d9git_") || a.Token == g.key || strings.IndexFunc(a.Token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return gitGrant{}, errors.New("invalid or expired Git grant; check workspace authorization and clock")
	}
	return a, nil
}
