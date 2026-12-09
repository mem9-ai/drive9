//go:build !windows

package mountstate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBindingWorkerRegistryRedactsCredentials(t *testing.T) {
	start, err := ProcessCreationTime(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	state := ProcessState{
		PID: os.Getpid(), CreationTime: start, MountPoint: filepath.Join(dir, "mnt"),
		RemoteRoot: "/deps", ControlSocket: filepath.Join(dir, "mount.sock"),
		Server: "secret-server", APIKey: "secret-api-key", Token: "secret-token",
	}
	endpoint := strings.Repeat("a", 64)
	path, err := WriteBindingWorker(state, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "secret-") {
		t.Fatal("binding worker registration persisted credentials")
	}
	if filepath.Dir(path) != bindingWorkerDir() {
		t.Fatalf("binding worker directory = %q", filepath.Dir(path))
	}
	workers, err := ListBindingWorkers()
	if err != nil {
		t.Fatal(err)
	}
	for _, worker := range workers {
		if worker.MountPoint != state.MountPoint {
			continue
		}
		if worker.WorkerProcessID != state.PID || worker.WorkerStarted != start ||
			worker.RemoteRoot != state.RemoteRoot || worker.ControlSocket != state.ControlSocket ||
			worker.BindingEndpoint != endpoint {
			t.Fatalf("binding worker = %+v", worker)
		}
		if live, err := worker.WorkerLiveness(); !live || err != nil {
			t.Fatalf("worker liveness = %v, %v", live, err)
		}
		worker.WorkerStarted++
		if live, err := worker.WorkerLiveness(); live || err != nil {
			t.Fatalf("changed worker identity liveness = %v, %v", live, err)
		}
		return
	}
	t.Fatal("worker registration missing")
}

func TestBindingWorkerRegistryReportsMalformedRecord(t *testing.T) {
	parent := t.TempDir()
	if err := os.Chmod(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(parent, "binding-workers")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "worker-unreadable.pid")
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if workers, err := listBindingWorkers(dir); len(workers) != 0 || err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("binding workers = %v, %v", workers, err)
	}
}
