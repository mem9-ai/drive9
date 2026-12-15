package mountstate

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

func ReadToolMounts(scope string) (map[string]string, error) {
	path, err := toolMountsPath(scope)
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
	var tools map[string]string
	err = json.Unmarshal(data, &tools)
	if err == nil && tools == nil {
		return nil, errors.New("invalid null tool mount configuration")
	}
	return tools, err
}

func WriteToolMounts(scope string, tools map[string]string) error {
	path, err := toolMountsPath(scope)
	if err != nil {
		return err
	}
	if err := ensureStateDir(); err != nil {
		return err
	}
	if tools == nil {
		tools = map[string]string{}
	}
	data, err := json.Marshal(tools)
	if err != nil {
		return err
	}
	return writeFileAtomic(path, data, 0o600)
}

func toolMountsPath(scope string) (string, error) {
	if len(scope) != 64 {
		return "", errors.New("invalid tool mount scope")
	}
	if _, err := hex.DecodeString(scope); err != nil {
		return "", err
	}
	return filepath.Join(stateDir(), "drive9-tools-"+scope+".json"), nil
}
