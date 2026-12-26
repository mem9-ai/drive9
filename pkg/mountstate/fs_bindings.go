package mountstate

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/mem9-ai/drive9/pkg/viewprotocol"
)

const (
	fsBindingStateVersion = 1
	fsBindingStateKind    = "published_fs"
)

// FSBinding is the single Published FS binding persisted for one Main mount.
type FSBinding struct {
	Path string `json:"path"`
	FSID string `json:"fs_id"`
}

type fsBindingFile struct {
	Version int        `json:"version"`
	Kind    string     `json:"kind"`
	Binding *FSBinding `json:"binding"`
}

// ValidateFSBindingPath requires an already-canonical, non-root absolute path
// whose components fit the POSIX name limit.
func ValidateFSBindingPath(raw string) (string, error) {
	if raw == "" || raw == "/" || strings.HasSuffix(raw, "/") || !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("invalid fs binding path %q", raw)
	}
	canon, err := viewprotocol.CanonicalizeViewPath(raw)
	if err != nil || canon != raw || canon == "/" {
		return "", fmt.Errorf("invalid fs binding path %q: must be canonical and below /", raw)
	}
	for _, part := range strings.Split(strings.TrimPrefix(canon, "/"), "/") {
		if part == "" || len(part) > 255 {
			return "", fmt.Errorf("invalid fs binding path %q: each component must be 1-255 bytes", raw)
		}
	}
	return canon, nil
}

// ValidatePublishedFSID mirrors the FS server's published drive_id contract:
// 1-64 ASCII bytes, starting alphanumeric, then alphanumeric, '_' or '-'.
func ValidatePublishedFSID(id string) error {
	if len(id) == 0 || len(id) > 64 {
		return fmt.Errorf("invalid fs_id %q: must be 1-64 ASCII bytes", id)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		alnum := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
		if i == 0 {
			if !alnum {
				return fmt.Errorf("invalid fs_id %q: first character must be alphanumeric", id)
			}
			continue
		}
		if !alnum && c != '_' && c != '-' {
			return fmt.Errorf("invalid fs_id %q: only ASCII letters, digits, '_' and '-' are allowed", id)
		}
	}
	return nil
}

// ReadFSBinding strictly decodes the single persisted binding for scope. It
// returns (nil, nil) when no binding file exists.
func ReadFSBinding(scope string) (*FSBinding, error) {
	path, err := fsBindingsPath(scope)
	if err != nil {
		return nil, err
	}
	data, err := readTrustedFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var file fsBindingFile
	if err := dec.Decode(&file); err != nil {
		return nil, fmt.Errorf("invalid fs binding state: %w", err)
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		return nil, fmt.Errorf("invalid fs binding state trailing data: %w", err)
	}
	if file.Version != fsBindingStateVersion {
		return nil, fmt.Errorf("invalid fs binding state version %d", file.Version)
	}
	if file.Kind != fsBindingStateKind {
		return nil, fmt.Errorf("invalid fs binding state kind %q", file.Kind)
	}
	if file.Binding == nil {
		return nil, errors.New("invalid fs binding state: missing binding")
	}
	pathValue, err := ValidateFSBindingPath(file.Binding.Path)
	if err != nil {
		return nil, err
	}
	if err := ValidatePublishedFSID(file.Binding.FSID); err != nil {
		return nil, err
	}
	return &FSBinding{Path: pathValue, FSID: file.Binding.FSID}, nil
}

// WriteFSBinding atomically replaces the single persisted binding for scope.
func WriteFSBinding(scope string, binding FSBinding) error {
	path, err := fsBindingsPath(scope)
	if err != nil {
		return err
	}
	canon, err := ValidateFSBindingPath(binding.Path)
	if err != nil {
		return err
	}
	if err := ValidatePublishedFSID(binding.FSID); err != nil {
		return err
	}
	if err := ensureStateDir(); err != nil {
		return err
	}
	data, err := json.Marshal(fsBindingFile{
		Version: fsBindingStateVersion,
		Kind:    fsBindingStateKind,
		Binding: &FSBinding{Path: canon, FSID: binding.FSID},
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(data, '\n'), 0o600)
}

// RemoveFSBinding deletes the persisted binding file for scope.
func RemoveFSBinding(scope string) error {
	path, err := fsBindingsPath(scope)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func fsBindingsPath(scope string) (string, error) {
	if len(scope) != 64 {
		return "", errors.New("invalid fs binding scope")
	}
	if _, err := hex.DecodeString(scope); err != nil {
		return "", err
	}
	return filepath.Join(stateDir(), "drive9-fs-bindings-"+scope+".json"), nil
}
