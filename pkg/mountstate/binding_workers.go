package mountstate

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/mem9-ai/drive9/pkg/mountpath"
)

// StagingPublishedOpenEnv opts in both the worker and binding writers on fs 494e0706.
const StagingPublishedOpenEnv = "DRIVE9_FUSE_STAGING_PUBLISHED_READ_494E0706"

// The binding worker registry must be discoverable across TMPDIR and XDG_RUNTIME_DIR.
func bindingWorkerDir() string {
	return filepath.Join("/tmp", "drive9-"+currentUID(), "binding-workers")
}

type bindingWorker struct {
	PID          int    `json:"pid"`
	CreationTime uint64 `json:"creation_time"`
	MountPoint   string `json:"mount_point"`
	RemoteRoot   string `json:"remote_root"`
	Socket       string `json:"control_socket"`
	Endpoint     string `json:"endpoint"`
}

func (w bindingWorker) validate() error {
	root, err := mountpath.NormalizeRoot(w.RemoteRoot)
	digest, digestErr := hex.DecodeString(w.Endpoint)
	if w.PID <= 0 || !filepath.IsAbs(w.MountPoint) || !filepath.IsAbs(w.Socket) ||
		err != nil || root != w.RemoteRoot || digestErr != nil || len(digest) != 32 || strings.ToLower(w.Endpoint) != w.Endpoint {
		return errors.New("invalid binding worker registration")
	}
	return nil
}

func (w bindingWorker) filename() string {
	return fmt.Sprintf("worker-%s-%d-%d.pid", hash8(w.MountPoint), w.PID, w.CreationTime)
}

// WriteBindingWorker records the worker before it serves FUSE. The caller removes
// the returned file after serving stops. Only scope and process identity are saved.
func WriteBindingWorker(state ProcessState, endpoint string) (string, error) {
	worker := bindingWorker{
		PID: state.PID, CreationTime: state.CreationTime, MountPoint: state.MountPoint,
		RemoteRoot: state.RemoteRoot, Socket: state.ControlSocket, Endpoint: endpoint,
	}
	if err := worker.validate(); err != nil {
		return "", err
	}
	dir := bindingWorkerDir()
	for _, path := range []string{filepath.Dir(dir), dir} {
		if err := os.Mkdir(path, 0o700); err != nil && !os.IsExist(err) {
			return "", err
		}
		if err := validateStateDir(path); err != nil {
			return "", err
		}
	}
	data, err := json.Marshal(worker)
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, worker.filename())
	if err := writeFileAtomic(path, data, 0o600); err != nil {
		return "", err
	}
	return path, nil
}

// ListBindingWorkers returns records from the fixed, UID-private registry.
func ListBindingWorkers() ([]LiveMountProcess, error) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		return nil, nil
	}
	return listBindingWorkers(bindingWorkerDir())
}

func listBindingWorkers(dir string) ([]LiveMountProcess, error) {
	for _, path := range []string{filepath.Dir(dir), dir} {
		if err := checkControlSocketDir(path); err != nil {
			if os.IsNotExist(err) {
				return nil, nil
			}
			return nil, err
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var workers []LiveMountProcess
	var readErr error
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "worker-") || !strings.HasSuffix(entry.Name(), ".pid") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		data, err := readTrustedFile(path)
		if os.IsNotExist(err) {
			// A worker removes its record after it stops serving.
			continue
		}
		var worker bindingWorker
		if err == nil {
			err = json.Unmarshal(data, &worker)
		}
		if err == nil {
			err = worker.validate()
		}
		if err == nil && worker.filename() != entry.Name() {
			err = errors.New("binding worker identity differs from filename")
		}
		if err != nil {
			readErr = errors.Join(readErr, fmt.Errorf("read binding worker registration %q: %w", path, err))
			continue
		}
		state := LiveMountProcess{
			ProcessState: ProcessState{
				PID: worker.PID, CreationTime: worker.CreationTime, MountKind: MountKindFUSE,
				MountPoint: worker.MountPoint, RemoteRoot: worker.RemoteRoot, ControlSocket: worker.Socket,
				Role: RoleWorker, CredentialKind: CredentialKindAPIKey,
			},
			WorkerProcessID: worker.PID, WorkerStarted: worker.CreationTime, BindingEndpoint: worker.Endpoint,
		}
		workers = append(workers, state)
	}
	return workers, readErr
}

// WorkerLiveness distinguishes a dead or replaced worker from an inspection failure.
func (s LiveMountProcess) WorkerLiveness() (bool, error) {
	started, err := ProcessCreationTime(s.WorkerProcessID)
	if err == nil {
		return started == s.WorkerStarted, nil
	}
	p, findErr := os.FindProcess(s.WorkerProcessID)
	if findErr == nil {
		defer func() { _ = p.Release() }()
		findErr = p.Signal(syscall.Signal(0))
	}
	if errors.Is(findErr, os.ErrProcessDone) || errors.Is(findErr, syscall.ESRCH) {
		return false, nil
	}
	return false, errors.Join(err, findErr)
}
