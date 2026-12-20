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

	"github.com/mem9-ai/drive9/pkg/pathutil"
	"github.com/mem9-ai/drive9/pkg/publishedfs"
)

const (
	publishedFSBindingsVersion = 1
	publishedFSBindingsKind    = "published_fs"
)

type publishedFSBindingsDocument struct {
	Version  int               `json:"version"`
	Kind     string            `json:"kind"`
	Bindings map[string]string `json:"bindings"`
}

// ReadPublishedFSBindings loads the typed local mapping for one mount scope.
// Legacy Layer binding files are never interpreted as Published FS bindings.
func ReadPublishedFSBindings(scope string) (map[string]string, error) {
	if err := rejectLegacyPublishedLayerBindings(scope); err != nil {
		return nil, err
	}
	path, err := publishedFSBindingsPath(scope)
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
	var doc publishedFSBindingsDocument
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&doc); err != nil {
		return nil, fmt.Errorf("read published FS bindings: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("read published FS bindings: trailing JSON data")
	}
	if doc.Version != publishedFSBindingsVersion || doc.Kind != publishedFSBindingsKind || doc.Bindings == nil {
		return nil, errors.New("invalid published FS binding state")
	}
	if err := validatePublishedFSBindings(doc.Bindings); err != nil {
		return nil, err
	}
	return doc.Bindings, nil
}

func WritePublishedFSBindings(scope string, bindings map[string]string) error {
	if bindings == nil {
		bindings = map[string]string{}
	}
	if err := validatePublishedFSBindings(bindings); err != nil {
		return err
	}
	path, err := publishedFSBindingsPath(scope)
	if err != nil {
		return err
	}
	if err := ensureStateDir(); err != nil {
		return err
	}
	data, err := json.Marshal(publishedFSBindingsDocument{
		Version: publishedFSBindingsVersion, Kind: publishedFSBindingsKind, Bindings: bindings,
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, 0o600)
}

func validatePublishedFSBindings(bindings map[string]string) error {
	for path, fsID := range bindings {
		if canonical, err := pathutil.Canonicalize(path); err != nil || canonical != path || path == "/" {
			return fmt.Errorf("invalid published FS binding path %q", path)
		}
		if err := publishedfs.ValidateID(fsID); err != nil {
			return fmt.Errorf("invalid published FS binding %q: %w", path, err)
		}
	}
	return nil
}

func rejectLegacyPublishedLayerBindings(scope string) error {
	path, err := legacyToolMountsPath(scope)
	if err != nil {
		return err
	}
	data, err := readTrustedFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("legacy published layer binding state: %w", err)
	}
	var legacy map[string]string
	if err := json.Unmarshal(data, &legacy); err != nil {
		return fmt.Errorf("invalid legacy published layer binding state: %w", err)
	}
	if len(legacy) > 0 {
		return fmt.Errorf("legacy published layer bindings are no longer supported; unmount and remove %s before retrying", path)
	}
	return nil
}

func publishedFSBindingsPath(scope string) (string, error) {
	if len(scope) != 64 {
		return "", errors.New("invalid published FS binding scope")
	}
	if _, err := hex.DecodeString(scope); err != nil {
		return "", err
	}
	return filepath.Join(stateDir(), "drive9-fs-bindings-"+scope+".json"), nil
}

func legacyToolMountsPath(scope string) (string, error) {
	if len(scope) != 64 {
		return "", errors.New("invalid published FS binding scope")
	}
	if _, err := hex.DecodeString(scope); err != nil {
		return "", err
	}
	return filepath.Join(stateDir(), "drive9-tools-"+scope+".json"), nil
}
