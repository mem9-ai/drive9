package localize

import (
	"strings"

	"github.com/mem9-ai/drive9/pkg/pathfilter"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

/* Routing Policy */

// Layer names the storage plane a view path routes to.
type Layer uint8

const (
	// LayerRemotePersistent routes the path to the inner remote filesystem.
	LayerRemotePersistent Layer = iota
	// LayerLocalOnly routes the path to the mount-local overlay, shadowing any
	// remote copy at the same path while the overlay owns it.
	LayerLocalOnly
)

// GitIgnoreOracle reports whether repository ignore rules cover viewPath, and
// whether a repository could be consulted at all. When verified is false (no
// repository found above viewPath), gated rules stay local. dirHint indicates
// whether viewPath denotes a directory for directory-anchored ignore rules.
type GitIgnoreOracle func(viewPath string, dirHint bool) (confirmed, verified bool)

// Policy classifies paths between the local overlay and remote storage.
// RemoteOnlyPatterns take highest precedence, followed by unconditional
// LocalOnlyPatterns, and finally LocalGitignoreAwarePatterns (demoted to remote
// only when the oracle verifies the repository does not ignore the path).
type Policy struct {
	enabled             bool
	localOnly           []pathfilter.Pattern
	localGitignoreAware []pathfilter.Pattern
	remoteOnly          []pathfilter.Pattern
}

// NewPolicy compiles a routing policy matching pkg/extensions/localize
// semantics. When applyBuiltinDefaults is true, built-in local-only defaults
// for "coding-agent", "coding-agent-extent", and "portable" are prepended.
func NewPolicy(profile string, localOnly, localGitignoreAware, remoteOnly []string, applyBuiltinDefaults bool) *Policy {
	p := &Policy{}
	if !profileAllowsLocalPolicy(profile) &&
		len(localOnly) == 0 && len(localGitignoreAware) == 0 && len(remoteOnly) == 0 {
		return p
	}
	localPatterns := localOnly
	gatedPatterns := localGitignoreAware
	if applyBuiltinDefaults {
		localPatterns = append(append([]string{}, builtinLocalOnlyPatterns(profile)...), localOnly...)
		gatedPatterns = append(append([]string{}, builtinGitignoreAwarePatterns(profile)...), localGitignoreAware...)
	}
	if len(localPatterns) == 0 && len(gatedPatterns) == 0 && len(remoteOnly) == 0 {
		return p
	}
	p.enabled = true
	p.localOnly = pathfilter.CompileAll(localPatterns)
	p.localGitignoreAware = pathfilter.CompileAll(gatedPatterns)
	p.remoteOnly = pathfilter.CompileAll(remoteOnly)
	return p
}

func profileAllowsLocalPolicy(profile string) bool {
	profile = strings.TrimSpace(profile)
	return profile != "" && profile != "interactive" && profile != "none" && profile != "extent"
}

func hasCodingAgentBuiltinDefaults(profile string) bool {
	switch strings.TrimSpace(profile) {
	case "coding-agent", "coding-agent-extent", "portable":
		return true
	default:
		return false
	}
}

func builtinLocalOnlyPatterns(profile string) []string {
	if !hasCodingAgentBuiltinDefaults(profile) {
		return nil
	}
	return []string{
		"**/node_modules/**",
		"**/.venv/**",
	}
}

func builtinGitignoreAwarePatterns(profile string) []string {
	if !hasCodingAgentBuiltinDefaults(profile) {
		return nil
	}
	return []string{
		"**/target/**",
	}
}

// Enabled reports whether any routing pattern list is active.
func (p *Policy) Enabled() bool { return p != nil && p.enabled }

// HasRemoteOnly reports whether remote-only carve-out patterns are configured.
func (p *Policy) HasRemoteOnly() bool { return p != nil && len(p.remoteOnly) > 0 }

// MightMatchLocal performs a pure in-memory check (no I/O, no gitignore
// oracle) reporting whether viewPath matches any localOnly or
// localGitignoreAware rule without being excluded by remoteOnly.
func (p *Policy) MightMatchLocal(viewPath string) bool {
	if !p.Enabled() {
		return false
	}
	cleaned, err := canonicalPolicyPath(viewPath)
	if err != nil {
		return false
	}
	for _, pat := range p.remoteOnly {
		if pat.MatchCanonical(cleaned) {
			return false
		}
	}
	for _, pat := range p.localOnly {
		if pat.MatchCanonical(cleaned) {
			return true
		}
	}
	for _, pat := range p.localGitignoreAware {
		if pat.MatchCanonical(cleaned) {
			return true
		}
	}
	return false
}

// UnconditionallyLocal checks the mounted overlay's static rules without resolving any names.
func (l *FS) UnconditionallyLocal(viewPath string) bool {
	if l == nil || l.overlay == nil || reservedViewPath(viewPath) {
		return false
	}
	// A verified miss excludes all gitignore-dependent matches.
	miss := func(string, bool) (bool, bool) { return false, true }
	return l.policy.Classify(viewPath, miss, false) == LayerLocalOnly
}

// Classify routes one path. Remote-only patterns win first, then unconditional
// local patterns, then gitignore-gated local patterns.
func (p *Policy) Classify(viewPath string, gitIgnore GitIgnoreOracle, dirHint bool) Layer {
	if !p.Enabled() {
		return LayerRemotePersistent
	}
	cleaned, err := canonicalPolicyPath(viewPath)
	if err != nil {
		return LayerRemotePersistent
	}
	for _, pat := range p.remoteOnly {
		if pat.MatchCanonical(cleaned) {
			return LayerRemotePersistent
		}
	}
	for _, pat := range p.localOnly {
		if pat.MatchCanonical(cleaned) {
			return LayerLocalOnly
		}
	}
	for _, pat := range p.localGitignoreAware {
		if pat.MatchCanonical(cleaned) {
			if gitIgnore != nil {
				if confirmed, verified := gitIgnore(viewPath, dirHint); verified && !confirmed {
					return LayerRemotePersistent
				}
			}
			return LayerLocalOnly
		}
	}
	return LayerRemotePersistent
}

// canonicalPolicyPath preserves significant surrounding whitespace at runtime
// while canonicalizing path separators and NFC normalization.
func canonicalPolicyPath(value string) (string, error) {
	cleaned, err := pathutil.Canonicalize(value)
	if err != nil {
		return "", err
	}
	return strings.TrimPrefix(cleaned, "/"), nil
}
