//go:build !windows

// Package mountsupervisor provides in-binary supervision for drive9 FUSE mounts.
package mountsupervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	drive9fuse "github.com/mem9-ai/drive9/pkg/fuse"
	"github.com/mem9-ai/drive9/pkg/mountstate"
)

const workerReadyTimeout = 30 * time.Second
const layerLeaseRetryInterval = 5 * time.Second

// Config configures a mount supervisor.
type Config struct {
	MountPoint     string
	Executable     string
	WorkerArgs     []string // args after executable (e.g. mount --foreground --supervised ...)
	Env            []string
	LogPath        string
	Stdout         io.Writer
	Stderr         io.Writer
	MaxRestarts    int           // default 5
	RestartWindow  time.Duration // default 10m
	StableReset    time.Duration // default 10m
	HealthInterval time.Duration // default 10s
	HealthTimeout  time.Duration // default 5s
	HealthFailures int           // default 3
	StopTimeout    time.Duration // default 60s
	BackoffMax     time.Duration // default 30s
	AlertWebhook   string
	AlertFile      string
	// SanitizedArgs stored for ensure (no secrets).
	SanitizedArgs     []string
	Server            string
	LayerID           string
	LayerReadOnly     bool
	RecoverLayerLease bool
	RemoteRoot        string
	Profile           string
	MountKind         string
	LocalRoot         string
	PackPaths         []string
	// Adopt-by-monitor: poll an existing worker without waitpid (orphan recovery).
	Adopt               bool
	AdoptWorkerPID      int
	AdoptWorkerCreation uint64
	// ReadyNotify is closed once the first worker is ready (optional).
	ReadyNotify chan<- struct{}
	ReadyPipe   *os.File
	// Now/Sleep allow tests to inject clocks.
	Now   func() time.Time
	Sleep func(time.Duration)
}

// Run blocks as the supervisor until intentional stop or permanent failure.
func Run(cfg Config) error {
	s, err := newSupervisor(cfg)
	if err != nil {
		return err
	}
	defer s.unlock()
	return s.loop()
}

type supervisor struct {
	cfg        Config
	probeReady func(string) error

	mu                sync.Mutex
	state             mountstate.SupervisorState
	stopErr           error // retained across idempotent stopWorker/shutdownClean calls
	stopRequested     bool
	workerCmd         *exec.Cmd
	workerWait        chan exitResult
	readyPID          <-chan int
	restarts          []time.Time
	permanentFails    int
	backoff           time.Duration
	lockFile          *os.File
	adopted           bool
	autoAdopted       bool // adopted without an explicit Adopt request (prior supervisor died)
	adoptHealthKilled bool // the adopted worker was stopped because it failed health checks
	startedAt         time.Time

	healthFails   int
	lastHealth    string
	lastHealthErr string
	workerReady   bool // true after the first successful ready transition
}

type exitResult struct {
	err  error
	code int
}

func newSupervisor(cfg Config) (*supervisor, error) {
	cfg = applyDefaults(cfg)
	if strings.TrimSpace(cfg.MountPoint) == "" {
		return nil, fmt.Errorf("mountsupervisor: mountpoint required")
	}
	if strings.TrimSpace(cfg.Executable) == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("mountsupervisor: locate executable: %w", err)
		}
		cfg.Executable = exe
	}
	if len(cfg.WorkerArgs) == 0 {
		return nil, fmt.Errorf("mountsupervisor: worker args required")
	}
	if cfg.Adopt && (cfg.AdoptWorkerPID <= 0 || cfg.AdoptWorkerCreation == 0) {
		return nil, fmt.Errorf("mountsupervisor: adopt requires worker pid and creation identity")
	}
	startedAt := cfg.Now()
	if startedAt.IsZero() {
		startedAt = time.Now()
	}
	lock, err := acquireLock(cfg.MountPoint)
	if err != nil {
		return nil, err
	}
	// Only after exclusive lock: clear stop tokens that predate this process
	// (sticky tokens from SIGKILL-path umount). A token newer than startedAt
	// is a concurrent intentional stop — honor it, do not clear.
	clearStaleStopToken(cfg.MountPoint, startedAt)
	// A previous supervisor may have died while its worker kept serving the
	// FUSE endpoint. The worker still owns that endpoint, so this run must take
	// it over instead of persisting a worker-less state: persisting first would
	// erase the only evidence of the live owner, and the pre-start clean would
	// then force-unmount a healthy mount while a second process shares its
	// staging directory.
	explicitAdopt := cfg.Adopt
	recorded := recordedMountIdentity(cfg.MountPoint)
	if recorded.live() {
		if !recorded.viewKnown {
			// The worker's view comes from its pidfile. Without it the layer and
			// read-only mode are unknowable, and treating them as the default
			// view would republish a view the worker may not serve.
			_ = lock.Close()
			return nil, fmt.Errorf("mountsupervisor: view metadata for worker %d is unavailable; run drive9 umount first", recorded.pid)
		}
		// A live worker keeps serving the endpoint it was started with, so this
		// run may only take it over when it would describe that same endpoint.
		// Anything else must fail closed: falling through to the clean path
		// would persist a worker-less state, and the pre-start clean would then
		// force-unmount the survivor.
		if !recorded.sameMount(cfg) {
			_ = lock.Close()
			return nil, fmt.Errorf("mountsupervisor: worker %d still serves %s; a different mount cannot reuse it: run drive9 umount first",
				recorded.pid, recorded.describe())
		}
		if explicitAdopt {
			if recorded.pid != cfg.AdoptWorkerPID || recorded.creation != cfg.AdoptWorkerCreation {
				_ = lock.Close()
				return nil, fmt.Errorf("mountsupervisor: recorded worker %d (%s) is not the worker requested for adoption: run drive9 umount first",
					recorded.pid, recorded.describe())
			}
		} else {
			cfg.Adopt = true
			cfg.AdoptWorkerPID = recorded.pid
			cfg.AdoptWorkerCreation = recorded.creation
		}
	}
	creation, _ := mountstate.ProcessCreationTime(os.Getpid())
	now := cfg.Now()
	s := &supervisor{
		cfg:         cfg,
		probeReady:  drive9fuse.ProbeMountPointReady,
		lockFile:    lock,
		backoff:     time.Second,
		startedAt:   startedAt,
		adopted:     cfg.Adopt && cfg.AdoptWorkerPID > 0,
		autoAdopted: !explicitAdopt && cfg.Adopt && cfg.AdoptWorkerPID > 0,
		state: mountstate.SupervisorState{
			PID:          os.Getpid(),
			CreationTime: creation,
			MountPoint:   cfg.MountPoint,
			State:        mountstate.SupervisorStateStarting,
			StartedAt:    now,
			LogPath:      cfg.LogPath,
			Args:         append([]string(nil), cfg.SanitizedArgs...),
			Server:       cfg.Server,
			RemoteRoot:   cfg.RemoteRoot,
			Profile:      cfg.Profile,
		},
	}
	if s.adopted {
		s.state.WorkerPID = cfg.AdoptWorkerPID
		s.state.WorkerCreation = cfg.AdoptWorkerCreation
	}
	// Initial persist is the trust root for ready/ensure identity; fail closed
	// so a squatted state dir cannot leave a locked supervisor with no state.
	if err := s.persist(); err != nil {
		s.unlock()
		return nil, fmt.Errorf("mountsupervisor: persist initial state: %w", err)
	}
	return s, nil
}

func applyDefaults(cfg Config) Config {
	if cfg.MaxRestarts <= 0 {
		cfg.MaxRestarts = 5
	}
	if cfg.RestartWindow <= 0 {
		cfg.RestartWindow = 10 * time.Minute
	}
	if cfg.StableReset <= 0 {
		cfg.StableReset = 10 * time.Minute
	}
	if cfg.HealthInterval <= 0 {
		cfg.HealthInterval = 10 * time.Second
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = 5 * time.Second
	}
	if cfg.HealthFailures <= 0 {
		cfg.HealthFailures = 3
	}
	if cfg.StopTimeout <= 0 {
		cfg.StopTimeout = 60 * time.Second
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = 30 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = time.Sleep
	}
	if cfg.Stdout == nil {
		cfg.Stdout = os.Stdout
	}
	if cfg.Stderr == nil {
		cfg.Stderr = os.Stderr
	}
	return cfg
}

func (s *supervisor) unlock() {
	if s.lockFile != nil {
		// Only close the fd to release the flock. Do not unlink the lock path:
		// removing it lets a new process create a different inode and take a
		// "lock" while this process still held the old one (or races shutdown).
		_ = s.lockFile.Close()
		s.lockFile = nil
	}
}

func (s *supervisor) loop() error {
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	// Fresh stop token written after we acquired the lock (concurrent umount).
	if mountstate.StopTokenPresent(s.cfg.MountPoint) {
		if ts, ok := mountstate.ReadStopTokenTime(s.cfg.MountPoint); ok && !ts.IsZero() && !ts.Before(s.startedAt) {
			s.requestStop("stop token present at start")
			return s.shutdownClean()
		}
	}

	readyOnce := sync.Once{}
	notifyReady := func() {
		readyOnce.Do(func() {
			if s.cfg.ReadyNotify != nil {
				close(s.cfg.ReadyNotify)
			}
			s.mu.Lock()
			pid := s.state.WorkerPID
			s.mu.Unlock()
			mountstate.NotifyReady(s.cfg.ReadyPipe, pid)
		})
	}

	recoverLayerLease := s.adopted || (s.cfg.RecoverLayerLease && s.cfg.LayerID != "" && !s.cfg.LayerReadOnly)
	var leaseDeadline time.Time
	// Adopt-by-monitor: do not force-clean a live healthy orphan worker.
	if s.adopted {
		if !processAlive(s.state.WorkerPID, s.state.WorkerCreation) {
			s.logf("adopt: worker pid %d not alive; falling back to spawn", s.state.WorkerPID)
			s.adopted = false
		} else {
			if s.autoAdopted {
				s.logf("adopt: taking over live worker pid=%d left by a previous supervisor", s.state.WorkerPID)
			} else {
				s.logf("adopt: monitoring existing worker pid=%d", s.state.WorkerPID)
			}
			// The previous supervisor may have died while its worker was still
			// mounting, so readiness is only published after the same probe a
			// spawned worker must pass.
			switch s.waitAdoptedReady(sigCh) {
			case adoptedReadyStopped:
				return s.shutdownClean()
			case adoptedReadyFailed:
				s.adopted = false
				s.clearWorker()
				if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
					return s.shutdownClean()
				}
				// Fall through to the restart path; the adopted worker is gone.
			case adoptedReadyMigrated:
				// Leave the orphan and its ownership record intact. A rejected
				// adoption does not authorize stopping or detaching it.
				s.recordExit(mountstate.ExitTenantMigrated, mountstate.ErrTenantMigrated.Error())
				return s.rejectMigratedSource()
			case adoptedReadyOK:
				_ = s.writeAuthoritativeProcessState()
				s.setState(mountstate.SupervisorStateRunning)
				notifyReady()
				// Poll-based supervise (no waitpid on non-child).
				res, stop := s.superviseAdopted(sigCh)
				if stop {
					return s.shutdownClean()
				}
				s.adopted = false
				s.clearWorker()
				code, reason := s.classifyExit(res.err)
				s.recordExit(code, reason)
				if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
					return s.shutdownClean()
				}
				// A worker we stopped for failing health checks is recoverable, and
				// an inconclusive probe (error or timeout) does not prove the mount
				// is gone: both stay on the restart path. Only a successful probe
				// reporting an inactive mount takes the clean stop.
				if !s.adoptHealthKilled {
					if active, probeErr := drive9fuse.ActiveMountPointBounded(s.cfg.MountPoint); probeErr == nil && !active {
						s.logf("adopt: worker gone and mount inactive; stopping")
						return s.shutdownClean()
					}
				}
				// Fall through into normal restart/spawn path below.
			}
		}
	}

	// Best-effort clean before first spawn (not when adopting a live worker).
	if _, err := drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint); err != nil {
		s.logf("pre-start clean: %v", err)
	}

	for {
		if s.isStopRequested() {
			return s.shutdownClean()
		}
		if mountstate.StopTokenPresent(s.cfg.MountPoint) {
			s.requestStop("stop token present")
			return s.shutdownClean()
		}

		if s.circuitOpen() {
			// Enter circuit-open once: clean, persist, alert — then idle.
			s.mu.Lock()
			alreadyOpen := s.state.State == mountstate.SupervisorStateCircuitOpen
			s.mu.Unlock()
			if !alreadyOpen {
				s.setState(mountstate.SupervisorStateCircuitOpen)
				_, _ = drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint)
				s.alert("mount_circuit_open", "restart budget exhausted")
			}
			// Wait for stop signal or stop token (no per-tick webhook/probe spam).
			select {
			case <-sigCh:
				s.requestStop("signal while circuit open")
				return s.shutdownClean()
			case <-time.After(2 * time.Second):
				if mountstate.StopTokenPresent(s.cfg.MountPoint) {
					s.requestStop("stop token while circuit open")
					return s.shutdownClean()
				}
			}
			continue
		}

		if err := s.spawnWorker(); err != nil {
			s.permanentFails++
			s.logf("spawn worker failed: %v", err)
			if s.permanentFails >= 3 {
				s.setState(mountstate.SupervisorStateFailed)
				s.alert("mount_gave_up", err.Error())
				_, _ = drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint)
				return giveUpError(fmt.Sprintf("spawn failed permanently: %v", err))
			}
			s.cfg.Sleep(s.nextBackoff())
			continue
		}

		// Wait until worker ready or dies.
		if err := s.waitWorkerReady(sigCh); err != nil {
			if s.isStopRequested() {
				return s.shutdownClean()
			}
			code, reason := s.classifyExit(err)
			s.recordExit(code, reason)
			if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
				return s.shutdownClean()
			}
			if code == drive9fuse.ExitOK {
				return s.shutdownClean()
			}
			if code == mountstate.ExitTenantMigrated {
				return s.rejectMigratedSource()
			}
			if code == drive9fuse.ExitLayerLeaseBusy {
				if recoverLayerLease && leaseDeadline.IsZero() {
					leaseDeadline = s.cfg.Now().Add(drive9fuse.LayerMountLeaseTTL + layerLeaseRetryInterval)
					s.mu.Lock()
					s.state.LayerLeaseRecoveryUntil = leaseDeadline
					s.mu.Unlock()
					_ = s.persist()
				}
				if !recoverLayerLease || !s.cfg.Now().Before(leaseDeadline) {
					reason = "layer already has an active exclusive mount lease"
					s.setState(mountstate.SupervisorStateFailed)
					s.alert("mount_gave_up", reason)
					_, _ = drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint)
					return giveUpError(reason)
				}
				// A dying worker can finish a renewal after the supervisor
				// observes its exit. Only the server can confirm expiry.
				s.logf("layer lease still active; retrying until %s", leaseDeadline)
				if !s.waitForLayerLease(sigCh, min(s.nextBackoff(), layerLeaseRetryInterval, leaseDeadline.Sub(s.cfg.Now()))) {
					return s.shutdownClean()
				}
				continue
			}
			if code == drive9fuse.ExitStartupPermanent || code == drive9fuse.ExitUsage {
				s.permanentFails++
				if s.permanentFails >= 3 {
					s.setState(mountstate.SupervisorStateFailed)
					s.alert("mount_gave_up", reason)
					_, _ = drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint)
					return giveUpError(reason)
				}
				s.noteRestart(reason)
				s.alert("mount_restart", reason)
				_, _ = drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint)
				s.cfg.Sleep(s.nextBackoff())
				continue
			}
			// A worker may have bound the layer before it became ready.
			recoverLayerLease = true
			// Transient / abnormal / unknown (including bare exit 1) → restart.
			s.noteRestart(reason)
			s.alert("mount_restart", reason)
			s.cleanMountBeforeRestart(reason)
			s.cfg.Sleep(s.nextBackoff())
			continue
		}

		s.permanentFails = 0
		s.backoff = time.Second
		s.healthFails = 0
		s.workerReady = true
		leaseDeadline = time.Time{}
		recoverLayerLease = true
		s.setState(mountstate.SupervisorStateRunning)
		notifyReady()
		s.logf("worker ready pid=%d", s.state.WorkerPID)

		// Running loop: wait for worker exit, stop signal, or health failure.
		workerExit, stop := s.superviseRunning(sigCh)
		if stop {
			return s.shutdownClean()
		}
		code, reason := s.classifyExit(workerExit)
		s.recordExit(code, reason)

		// Intent-first: if we are stopping, never restart.
		if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
			return s.shutdownClean()
		}

		if code == mountstate.ExitTenantMigrated {
			return s.rejectMigratedSource()
		}

		// Exit 0 while still RUNNING: verify mount inactive; if still active
		// or transport-broken (ENOTCONN), treat as abnormal so we restart/clean.
		if code == 0 {
			active, activeErr := drive9fuse.ActiveMountPointBounded(s.cfg.MountPoint)
			if active || drive9fuse.IsTransportBroken(activeErr) {
				if probeErr := drive9fuse.ProbeMountPointReady(s.cfg.MountPoint); probeErr != nil {
					code = drive9fuse.ExitServeAbnormal
					reason = "worker exit 0 but mount broken: " + probeErr.Error()
				} else if drive9fuse.IsTransportBroken(activeErr) {
					code = drive9fuse.ExitServeAbnormal
					reason = "worker exit 0 but mount transport broken: " + activeErr.Error()
				} else {
					// Live healthy mount with dead worker is unexpected — restart.
					code = drive9fuse.ExitServeAbnormal
					reason = "worker exit 0 but mount still active"
				}
			} else if !s.shouldRestart(code) {
				return s.shutdownClean()
			}
		}

		if code == drive9fuse.ExitOK && !s.shouldRestart(code) {
			return s.shutdownClean()
		}
		if code == drive9fuse.ExitStartupPermanent || code == drive9fuse.ExitUsage {
			s.permanentFails++
			if s.permanentFails >= 3 {
				s.setState(mountstate.SupervisorStateFailed)
				s.alert("mount_gave_up", reason)
				_, _ = drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint)
				return giveUpError(reason)
			}
		} else if !s.shouldRestart(code) {
			return s.shutdownClean()
		}

		s.noteRestart(reason)
		// Always lazy-detach before respawn: after SIGKILL the kernel keeps a
		// dead FUSE superblock; fusermount remount then fails with EACCES
		// ("Permission denied") if we only conditional-clean.
		s.cleanMountBeforeRestart(reason)
		s.alert("mount_restart", reason)
		s.cfg.Sleep(s.nextBackoff())
	}
}

// cleanMountBeforeRestart force-clears a stale FUSE endpoint after worker death.
// Always lazy-detach first: after SIGKILL the kernel keeps a dead FUSE
// superblock and fusermount remount fails with EACCES ("Permission denied")
// unless the endpoint is detached before the next spawn.
func (s *supervisor) cleanMountBeforeRestart(reason string) {
	// Drop recorded worker identity so EnsureClean does not treat a dead PID
	// (or a recycled one) as a live owner via stale supervise.json / pidfile.
	s.mu.Lock()
	s.state.WorkerPID = 0
	s.state.WorkerCreation = 0
	s.mu.Unlock()
	_ = s.persist()
	// Also clear worker identity in the pidfile used by ownerAlive fallback.
	if base, _, err := mountstate.ReadProcessState(s.cfg.MountPoint); err == nil {
		base.WorkerPID = 0
		_, _ = mountstate.WriteProcessState(s.cfg.MountPoint, base)
	}
	drive9fuse.ForceUnmountLazy(s.cfg.MountPoint)
	if cleaned, err := drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint); err != nil {
		s.logf("restart clean after %s: %v", reason, err)
		// Second pass — some kernels need two lazy detaches for ENOTCONN/EACCES.
		drive9fuse.ForceUnmountLazy(s.cfg.MountPoint)
	} else if cleaned {
		s.logf("restart clean after %s: force-unmounted stale mount", reason)
	}
}

func (s *supervisor) superviseRunning(sigCh <-chan os.Signal) (error, bool) {
	healthTicker := time.NewTicker(s.cfg.HealthInterval)
	defer healthTicker.Stop()
	started := s.cfg.Now()

	for {
		select {
		case sig := <-sigCh:
			s.logf("received signal %v", sig)
			s.requestStop("signal")
			s.stopWorker()
			return nil, true
		case res := <-s.workerWait:
			if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
				s.mu.Lock()
				pid, creation := s.state.WorkerPID, s.state.WorkerCreation
				s.mu.Unlock()
				s.recordStopFailure(pid, creation, res)
			}
			s.clearWorker()
			// Stable reset if long uptime.
			if s.cfg.Now().Sub(started) >= s.cfg.StableReset {
				s.mu.Lock()
				s.restarts = nil
				s.state.RestartCount = 0
				s.mu.Unlock()
			}
			return res.err, false
		case <-healthTicker.C:
			if s.isStopRequested() {
				s.stopWorker()
				return nil, true
			}
			if mountstate.StopTokenPresent(s.cfg.MountPoint) {
				s.requestStop("stop token")
				s.stopWorker()
				return nil, true
			}
			if !s.healthOK() {
				s.healthFails++
				s.setHealth("fail", s.lastHealthErr)
				if s.healthFails >= s.cfg.HealthFailures {
					s.logf("health failed %d times; restarting worker: %s", s.healthFails, s.lastHealthErr)
					s.alert("mount_unhealthy", s.lastHealthErr)
					// Kill worker without setting stopRequested so we restart.
					s.killWorkerForHealth()
					// Wait for exit.
					select {
					case res := <-s.workerWait:
						s.clearWorker()
						if res.err == nil {
							res.err = drive9fuse.ExitUnhealthyErr(s.lastHealthErr)
						}
						return res.err, false
					case <-time.After(s.cfg.StopTimeout + 5*time.Second):
						s.clearWorker()
						return drive9fuse.ExitUnhealthyErr("health kill timeout"), false
					}
				}
			} else {
				s.healthFails = 0
				s.setHealth("ok", "")
			}
		}
	}
}

// superviseAdopted polls an existing worker (not our child) until death or stop.
func (s *supervisor) superviseAdopted(sigCh <-chan os.Signal) (exitResult, bool) {
	healthTicker := time.NewTicker(s.cfg.HealthInterval)
	defer healthTicker.Stop()
	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	s.workerWait = make(chan exitResult, 1)
	for {
		select {
		case sig := <-sigCh:
			s.requestStop(fmt.Sprintf("signal %v", sig))
			s.stopAdoptedWorker()
			return exitResult{}, true
		case <-poll.C:
			if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
				s.requestStop("stop during adopt")
				s.stopAdoptedWorker()
				return exitResult{}, true
			}
			s.mu.Lock()
			pid, creation := s.state.WorkerPID, s.state.WorkerCreation
			s.mu.Unlock()
			if !processAlive(pid, creation) {
				s.logf("adopt: worker pid %d died", pid)
				return exitResult{err: drive9fuse.ExitUnhealthyErr("adopted worker died")}, false
			}
		case <-healthTicker.C:
			if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
				s.requestStop("stop during adopt health")
				s.stopAdoptedWorker()
				return exitResult{}, true
			}
			if !s.healthOK() {
				s.healthFails++
				s.setHealth("fail", s.lastHealthErr)
				if s.healthFails >= s.cfg.HealthFailures {
					s.logf("adopt: health failed %d times; stopping worker: %s", s.healthFails, s.lastHealthErr)
					s.alert("mount_unhealthy", s.lastHealthErr)
					s.adoptHealthKilled = true
					s.stopAdoptedWorker()
					return exitResult{err: drive9fuse.ExitUnhealthyErr(s.lastHealthErr)}, false
				}
			} else {
				s.healthFails = 0
				s.setHealth("ok", "")
			}
		}
	}
}

func (s *supervisor) stopAdoptedWorker() {
	s.mu.Lock()
	pid, creation := s.state.WorkerPID, s.state.WorkerCreation
	s.mu.Unlock()
	if pid <= 0 || !processAlive(pid, creation) {
		return
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return
	}
	_ = proc.Signal(syscall.SIGTERM)
	deadline := s.cfg.Now().Add(s.cfg.StopTimeout)
	for s.cfg.Now().Before(deadline) {
		if !processAlive(pid, creation) {
			return
		}
		s.cfg.Sleep(100 * time.Millisecond)
	}
	s.recordStopFailure(pid, creation, exitResult{code: drive9fuse.ExitForceQuit, err: fmt.Errorf("adopted worker shutdown exceeded %s; forced termination", s.cfg.StopTimeout)})
	_ = proc.Kill()
}

func (s *supervisor) healthOK() bool {
	s.mu.Lock()
	pid := s.state.WorkerPID
	creation := s.state.WorkerCreation
	s.mu.Unlock()
	if pid <= 0 || !processAlive(pid, creation) {
		s.lastHealthErr = "worker process not alive"
		return false
	}
	// Local-only health for kill decisions: never readdir/remote List.
	// Backend outage while mounted is degraded status, not FUSE death.
	done := make(chan error, 1)
	go func() {
		done <- drive9fuse.ProbeMountLocalHealth(s.cfg.MountPoint)
	}()
	select {
	case err := <-done:
		if err != nil {
			s.lastHealthErr = err.Error()
			return false
		}
		return true
	case <-time.After(s.cfg.HealthTimeout):
		s.lastHealthErr = fmt.Sprintf("health probe timed out after %s", s.cfg.HealthTimeout)
		return false
	}
}

func (s *supervisor) spawnWorker() error {
	s.setState(mountstate.SupervisorStateStarting)
	cmd := exec.Command(s.cfg.Executable, s.cfg.WorkerArgs...)
	cmd.Env = s.cfg.Env
	if cmd.Env == nil {
		cmd.Env = os.Environ()
	}
	// Tag supervisor pid for worker / umount.
	cmd.Env = append(cmd.Env, fmt.Sprintf("DRIVE9_MOUNT_SUPERVISOR_PID=%d", os.Getpid()))
	cmd.Stdout = s.cfg.Stdout
	cmd.Stderr = s.cfg.Stderr
	cmd.Stdin = nil
	// Worker must NOT setsid — remain child of supervisor.
	readyPID, err := mountstate.StartWithReady(cmd, s.cfg.ReadyPipe != nil)
	if err != nil {
		return err
	}
	waitCh := make(chan exitResult, 1)
	go func() {
		err := cmd.Wait()
		code := 0
		if err != nil {
			var ee *exec.ExitError
			if errors.As(err, &ee) {
				code = ee.ExitCode()
			} else {
				code = 1
			}
		}
		waitCh <- exitResult{err: err, code: code}
	}()
	creation, _ := mountstate.ProcessCreationTime(cmd.Process.Pid)
	s.mu.Lock()
	s.workerCmd = cmd
	s.workerWait = waitCh
	s.readyPID = readyPID
	s.state.WorkerPID = cmd.Process.Pid
	s.state.WorkerCreation = creation
	if s.cfg.LayerID != "" && !s.cfg.LayerReadOnly && !s.workerReady && s.state.LayerWorkerStartupUntil.IsZero() {
		// The first worker can acquire the lease before FUSE reports ready.
		s.state.LayerWorkerStartupUntil = s.cfg.Now().Add(workerReadyTimeout + s.cfg.StopTimeout + layerLeaseRetryInterval)
	}
	s.mu.Unlock()
	_ = s.persist()
	_ = s.writeAuthoritativeProcessState()
	return nil
}

func (s *supervisor) waitForLayerLease(sigCh <-chan os.Signal, delay time.Duration) bool {
	deadline := s.cfg.Now().Add(delay)
	for {
		select {
		case <-sigCh:
			s.requestStop("signal during layer lease recovery")
			return false
		default:
		}
		if mountstate.StopTokenPresent(s.cfg.MountPoint) || s.isStopRequested() {
			return false
		}
		remaining := deadline.Sub(s.cfg.Now())
		if remaining <= 0 {
			return true
		}
		s.cfg.Sleep(min(remaining, time.Second))
	}
}

func (s *supervisor) waitWorkerReady(sigCh <-chan os.Signal) error {
	deadline := s.cfg.Now().Add(workerReadyTimeout)
	s.mu.Lock()
	ready, workerPID := s.readyPID, s.state.WorkerPID
	s.mu.Unlock()
	canProbe := ready == nil
	for s.cfg.Now().Before(deadline) {
		select {
		case <-sigCh:
			s.requestStop("signal during ready")
			s.stopWorker()
			return errors.New("stop during ready")
		case res := <-s.workerWait:
			s.clearWorker()
			if res.err == nil {
				return errors.New("worker exited before ready")
			}
			return res.err
		default:
		}
		if mountstate.StopTokenPresent(s.cfg.MountPoint) {
			s.requestStop("stop token during ready")
			s.stopWorker()
			return errors.New("stop during ready")
		}
		if !canProbe {
			// Keep processing stops and exits even if no worker ever signals.
			select {
			case pid := <-ready:
				ready = nil
				canProbe = pid > 0 && pid == workerPID
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		if err := s.probeReady(s.cfg.MountPoint); err == nil {
			// Probe passed: publish supervisor-owned process state and treat as ready.
			_ = s.writeAuthoritativeProcessState()
			return nil
		}
		s.cfg.Sleep(200 * time.Millisecond)
	}
	// Timeout — kill worker.
	s.killWorkerForHealth()
	select {
	case res := <-s.workerWait:
		s.clearWorker()
		if res.err != nil {
			return res.err
		}
		return fmt.Errorf("worker ready timeout")
	case <-time.After(5 * time.Second):
		s.clearWorker()
		return fmt.Errorf("worker ready timeout")
	}
}

func (s *supervisor) writeAuthoritativeProcessState() error {
	s.mu.Lock()
	st := s.state
	s.mu.Unlock()
	// Prefer reading worker-written state for control socket / secrets when the
	// worker wrote them. On remount after a killed supervisor the pidfile can
	// still hold STALE tenant metadata — always overwrite identity fields from
	// the current supervisor config so status/pack/repair never republish the
	// previous mount's server/remote-root/credentials.
	base, _, err := mountstate.ReadProcessState(s.cfg.MountPoint)
	if err != nil {
		base = mountstate.ProcessState{}
	}
	creation, _ := mountstate.ProcessCreationTime(os.Getpid())
	base.PID = os.Getpid()
	base.CreationTime = creation
	base.Role = mountstate.RoleSupervisor
	base.Supervise = true
	base.SupervisorPID = os.Getpid()
	base.SupervisorCreationTime = creation
	base.WorkerPID = st.WorkerPID
	base.MountPoint = s.cfg.MountPoint
	base.LogPath = s.cfg.LogPath
	base.StatusPath = mountstate.SupervisorStatePath(s.cfg.MountPoint)
	base.StopTokenPath = mountstate.StopTokenPath(s.cfg.MountPoint)
	base.Args = append([]string(nil), s.cfg.SanitizedArgs...)
	// Current config wins for mount identity (remount-safe). Always assign so
	// empty current values clear stale pidfile metadata from a prior mount.
	base.Server = s.cfg.Server
	base.RemoteRoot = s.cfg.RemoteRoot
	base.LayerID = s.cfg.LayerID
	base.LayerReadOnly = s.cfg.LayerReadOnly
	base.Profile = s.cfg.Profile
	base.LocalRoot = s.cfg.LocalRoot
	base.PackPaths = append([]string(nil), s.cfg.PackPaths...)
	// Credentials: always derive from the current env snapshot; never keep
	// stale secrets from a previous mount's pidfile.
	envAPIKey, envToken, envKind := requestedCredential(s.cfg)
	base.APIKey, base.Token, base.CredentialKind = envAPIKey, envToken, envKind
	// Component / kind always reflect this supervisor (never keep stale vault/webdav).
	base.Component = "drive9-fuse-supervisor"
	if s.cfg.MountKind != "" {
		base.MountKind = s.cfg.MountKind
	} else {
		base.MountKind = mountstate.MountKindFUSE
	}
	if base.StartedAt == "" {
		base.StartedAt = s.cfg.Now().UTC().Format(time.RFC3339Nano)
	}
	// Control socket path is deterministic; always record it so drain/status work
	// when the supervised worker skips writing process state.
	if base.ControlSocket == "" {
		base.ControlSocket = mountstate.ControlSocketPath(s.cfg.MountPoint)
	}
	st.ControlSocket = base.ControlSocket
	s.mu.Lock()
	s.state.ControlSocket = base.ControlSocket
	s.mu.Unlock()
	_, err = mountstate.WriteProcessState(s.cfg.MountPoint, base)
	return err
}

// recordStopFailure preserves shutdown failures after the worker and supervisor
// state files disappear. The unmount caller can match this record to its worker.
func (s *supervisor) recordStopFailure(pid int, creation uint64, res exitResult) {
	if res.err == nil && res.code == 0 {
		return
	}
	code := res.code
	if code <= 0 {
		code = drive9fuse.ExitForceQuit
	}
	err := fmt.Errorf("mount worker pid %d failed during shutdown (exit %d): %v", pid, code, res.err)
	s.mu.Lock()
	s.stopErr = errors.Join(s.stopErr, err)
	s.mu.Unlock()
	// Preserve the worker's more specific diagnosis when available.
	if rec, _, readErr := mountstate.ReadExitReason(s.cfg.MountPoint); readErr == nil && rec.PID == pid && rec.Code != 0 && rec.CreationTime == creation && creation != 0 {
		return
	}
	_ = mountstate.WriteExitReason(s.cfg.MountPoint, mountstate.ExitReason{
		PID: pid, CreationTime: creation, Code: code, Reason: "shutdown_failed", Detail: err.Error(), At: s.cfg.Now(),
	})
}

func (s *supervisor) stopWorker() {
	s.mu.Lock()
	cmd := s.workerCmd
	waitCh := s.workerWait
	adopted := s.adopted
	pid, creation := s.state.WorkerPID, s.state.WorkerCreation
	// Take ownership of wait channel so a second stopWorker/shutdownClean
	// cannot re-drain the same channel for StopTimeout.
	s.workerWait = nil
	s.workerCmd = nil
	s.state.WorkerPID = 0
	s.state.WorkerCreation = 0
	s.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		if adopted && pid > 0 {
			// Restore identity temporarily for stopAdoptedWorker.
			s.mu.Lock()
			s.state.WorkerPID, s.state.WorkerCreation = pid, creation
			s.mu.Unlock()
			s.stopAdoptedWorker()
			s.mu.Lock()
			s.state.WorkerPID, s.state.WorkerCreation = 0, 0
			s.mu.Unlock()
		}
		return
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	if waitCh == nil {
		return
	}
	select {
	case res := <-waitCh:
		s.recordStopFailure(pid, creation, res)
		return
	case <-time.After(s.cfg.StopTimeout):
		s.recordStopFailure(pid, creation, exitResult{code: drive9fuse.ExitForceQuit, err: fmt.Errorf("worker shutdown exceeded %s; forced termination", s.cfg.StopTimeout)})
		_ = cmd.Process.Kill()
		select {
		case <-waitCh:
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *supervisor) killWorkerForHealth() {
	s.mu.Lock()
	cmd := s.workerCmd
	waitCh := s.workerWait
	s.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	if waitCh == nil {
		return
	}
	// Same pattern as stopWorker: wait for exit, only escalate after grace.
	// Re-queue the result so the caller can still read workerWait to classify.
	select {
	case res := <-waitCh:
		select {
		case waitCh <- res:
		default:
		}
	case <-time.After(s.cfg.StopTimeout):
		_ = cmd.Process.Kill()
	}
}

func (s *supervisor) clearWorker() {
	s.mu.Lock()
	s.workerCmd = nil
	s.workerWait = nil
	s.state.WorkerPID = 0
	s.state.WorkerCreation = 0
	s.mu.Unlock()
}

func (s *supervisor) shutdownClean() error {
	s.setState(mountstate.SupervisorStateStopping)
	// stopWorker is idempotent: takes ownership of waitCh and reaps once.
	s.stopWorker()
	// Force clean mount on stop, including transport-broken (ENOTCONN) endpoints
	// that ActiveMountPoint reports as (false, err).
	if _, err := drive9fuse.EnsureCleanMountpoint(s.cfg.MountPoint); err != nil {
		// Best-effort fallback if ensure-clean itself fails. Use bounded probe
		// so shutdown cannot hang on a wedged endpoint.
		if active, aerr := drive9fuse.ActiveMountPointBounded(s.cfg.MountPoint); aerr == nil && active {
			drive9fuse.ForceUnmountLazy(s.cfg.MountPoint)
		} else if aerr != nil {
			// Timeout / transport-broken / other: always try lazy detach.
			drive9fuse.ForceUnmountLazy(s.cfg.MountPoint)
		}
	}
	_ = mountstate.ClearStopToken(s.cfg.MountPoint)
	s.setState(mountstate.SupervisorStateStopped)
	_ = mountstate.ClearSupervisorState(s.cfg.MountPoint)
	// Remove pid file we own.
	_ = os.Remove(mountstate.PIDFilePath(s.cfg.MountPoint))
	s.alert("mount_stopped", "intentional stop")
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopErr
}

func (s *supervisor) requestStop(reason string) {
	s.mu.Lock()
	s.stopRequested = true
	s.state.StopRequested = true
	s.mu.Unlock()
	_ = mountstate.WriteStopToken(s.cfg.MountPoint, reason)
	_ = s.persist()
	s.logf("stop requested: %s", reason)
}

func (s *supervisor) isStopRequested() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopRequested
}

func (s *supervisor) shouldRestart(code int) bool {
	if s.isStopRequested() || mountstate.StopTokenPresent(s.cfg.MountPoint) {
		return false
	}
	// Intent-first: only clean intentional stop, usage, and permanent config
	// failures suppress restart. Bare exit 1 (legacy force-quit / unclassified)
	// is restartable when no stop token is present so transient startup
	// failures cannot silently kill supervision.
	switch code {
	case drive9fuse.ExitOK, drive9fuse.ExitStartupPermanent, mountstate.ExitTenantMigrated:
		return false
	case drive9fuse.ExitUsage:
		// Exit 2 is usage only during startup. After ready it is Go's panic
		// runtime exit (recover only covers the Mount() goroutine).
		return s.workerReady
	default:
		return true
	}
}

func (s *supervisor) classifyExit(err error) (int, string) {
	if err == nil {
		return 0, "clean exit"
	}
	var me *drive9fuse.MountExitError
	if errors.As(err, &me) {
		return me.ExitCode(), me.Error()
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		code := ee.ExitCode()
		// Signal deaths often appear as 128+sig or negative on some systems.
		if status, ok := ee.Sys().(syscall.WaitStatus); ok {
			if status.Signaled() {
				return 128 + int(status.Signal()), fmt.Sprintf("signal: %s", status.Signal())
			}
		}
		if code < 0 {
			return 1, err.Error()
		}
		if code == mountstate.ExitTenantMigrated {
			return code, mountstate.ErrTenantMigrated.Error()
		}
		return code, fmt.Sprintf("exit code %d", code)
	}
	return 1, err.Error()
}

func (s *supervisor) rejectMigratedSource() error {
	s.setState(mountstate.SupervisorStateFailed)
	return &SupervisorExitError{Code: mountstate.ExitTenantMigrated, Detail: mountstate.ErrTenantMigrated.Error()}
}

func (s *supervisor) recordExit(code int, reason string) {
	s.mu.Lock()
	s.state.LastExitCode = code
	s.state.LastExitReason = reason
	s.mu.Unlock()
	_ = s.persist()
	s.logf("worker exit code=%d reason=%s", code, reason)
}

func (s *supervisor) noteRestart(reason string) {
	now := s.cfg.Now()
	s.mu.Lock()
	s.restarts = append(s.restarts, now)
	// Drop old entries outside window.
	cut := now.Add(-s.cfg.RestartWindow)
	n := 0
	for _, t := range s.restarts {
		if t.After(cut) {
			s.restarts[n] = t
			n++
		}
	}
	s.restarts = s.restarts[:n]
	s.state.RestartCount = len(s.restarts)
	s.state.LastRestartAt = now
	s.state.WindowStart = cut
	s.state.State = mountstate.SupervisorStateRestarting
	count := len(s.restarts)
	s.mu.Unlock()
	_ = s.persist()
	s.logf("scheduling restart (%d in window) reason=%s", count, reason)
}

func (s *supervisor) circuitOpen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.cfg.Now()
	cut := now.Add(-s.cfg.RestartWindow)
	n := 0
	for _, t := range s.restarts {
		if t.After(cut) {
			n++
		}
	}
	return n >= s.cfg.MaxRestarts
}

func (s *supervisor) nextBackoff() time.Duration {
	s.mu.Lock()
	b := s.backoff
	if s.backoff < s.cfg.BackoffMax {
		s.backoff *= 2
		if s.backoff > s.cfg.BackoffMax {
			s.backoff = s.cfg.BackoffMax
		}
	}
	s.mu.Unlock()
	// jitter ±20%
	j := 1.0 + (rand.Float64()*0.4 - 0.2)
	d := time.Duration(float64(b) * j)
	if d < time.Second {
		d = time.Second
	}
	return d
}

func (s *supervisor) setState(state string) {
	s.mu.Lock()
	s.state.State = state
	switch state {
	case mountstate.SupervisorStateRunning, mountstate.SupervisorStateFailed, mountstate.SupervisorStateCircuitOpen:
		s.state.LayerLeaseRecoveryUntil = time.Time{}
		s.state.LayerWorkerStartupUntil = time.Time{}
	}
	s.mu.Unlock()
	_ = s.persist()
}

func (s *supervisor) setHealth(status, errMsg string) {
	s.mu.Lock()
	s.state.LastHealth = status
	s.state.LastHealthAt = s.cfg.Now().UTC()
	s.state.LastHealthError = errMsg
	s.lastHealth = status
	s.mu.Unlock()
	_ = s.persist()
}

func (s *supervisor) persist() error {
	s.mu.Lock()
	st := s.state
	s.mu.Unlock()
	return mountstate.WriteSupervisorState(s.cfg.MountPoint, st)
}

func (s *supervisor) logf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	_, _ = fmt.Fprintf(s.cfg.Stderr, "drive9: supervisor: %s\n", msg)
}

func (s *supervisor) alert(event, detail string) {
	payload := map[string]any{
		"event":      event,
		"mountpoint": s.cfg.MountPoint,
		"detail":     detail,
		"ts":         s.cfg.Now().UTC().Format(time.RFC3339Nano),
		"pid":        os.Getpid(),
	}
	data, _ := json.Marshal(payload)
	if path := strings.TrimSpace(s.cfg.AlertFile); path != "" {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			_, _ = f.Write(append(data, '\n'))
			_ = f.Close()
		}
	}
	url := strings.TrimSpace(s.cfg.AlertWebhook)
	if url == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(string(data)))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

// requestedCredential returns the credential this run would publish, derived from
// the same environment snapshot writeAuthoritativeProcessState uses.
func requestedCredential(cfg Config) (apiKey, token, kind string) {
	for _, kv := range cfg.Env {
		if after, ok := strings.CutPrefix(kv, "DRIVE9_API_KEY="); ok && after != "" {
			apiKey = after
		}
		if after, ok := strings.CutPrefix(kv, "DRIVE9_VAULT_TOKEN="); ok && after != "" {
			token = after
		}
		if after, ok := strings.CutPrefix(kv, "DRIVE9_TOKEN="); ok && after != "" && token == "" {
			token = after
		}
	}
	if token != "" {
		return "", token, mountstate.CredentialKindToken
	}
	if apiKey != "" {
		return apiKey, "", mountstate.CredentialKindAPIKey
	}
	return "", "", ""
}

// recordedMount is the mount identity published for a live (or stale) worker.
// It is read before this run persists its own state, because the persisted
// state is the only record that a worker owns the FUSE endpoint.
type recordedMount struct {
	pid           int
	creation      uint64
	server        string
	remoteRoot    string
	profile       string
	layer         string
	layerReadOnly bool
	mountKind     string
	localRoot     string
	apiKey        string
	token         string
	credential    string
	viewKnown     bool
}

// live reports whether the recorded worker is running with the identity it was
// recorded under. A pid without a creation time is never trusted: it may have
// been reused by an unrelated process.
func (m recordedMount) live() bool {
	return m.pid > 0 && m.creation > 0 && processAlive(m.pid, m.creation)
}

// sameMount reports whether an adopted worker serves the endpoint this run was
// asked to mount. An adopted worker is never respawned, so adopting one whose
// published identity differs would republish the requested server, remote root
// or view for a worker that serves another one.
func (m recordedMount) sameMount(cfg Config) bool {
	if !sameMountField(m.server, cfg.Server) {
		return false
	}
	if !sameMountField(m.remoteRoot, normalizeRemoteRoot(cfg.RemoteRoot)) {
		return false
	}
	// The layer is the view the worker serves, and an empty value is the default
	// view rather than an unspecified identity, so it must match exactly.
	if strings.TrimSpace(m.layer) != strings.TrimSpace(cfg.LayerID) {
		return false
	}
	if m.layerReadOnly != cfg.LayerReadOnly {
		return false
	}
	// Two tenants normally share the server URL, the default root and no layer,
	// so the credential is what distinguishes them: adopting across a different
	// tenant or a narrower/wider authorization would serve the survivor's data
	// while publishing the requested credential.
	if !m.sameCredential(cfg) {
		return false
	}
	if m.profile != cfg.Profile {
		return false
	}
	if m.localRoot != cfg.LocalRoot {
		return false
	}
	// An empty requested kind is the FUSE default, not "unspecified".
	requestedKind := cfg.MountKind
	if requestedKind == "" {
		requestedKind = mountstate.MountKindFUSE
	}
	if m.mountKind != "" && !sameMountField(m.mountKind, requestedKind) {
		return false
	}
	return true
}

// sameCredential reports whether this run would publish the same credential the
// worker is authenticated with. Secrets are compared verbatim and never logged.
func (m recordedMount) sameCredential(cfg Config) bool {
	apiKey, token, kind := requestedCredential(cfg)
	return m.apiKey == apiKey && m.token == token && m.credential == kind
}

// describe renders the endpoint a recorded worker serves for error messages.
func (m recordedMount) describe() string {
	if !m.viewKnown {
		return fmt.Sprintf("server %q, remote root %q, view unknown, kind %q, credential %q",
			m.server, m.remoteRoot, m.mountKind, m.credential)
	}
	return fmt.Sprintf("server %q, remote root %q, view %q (read-only %t), kind %q, credential %q",
		m.server, m.remoteRoot, m.layer, m.layerReadOnly, m.mountKind, m.credential)
}

// sameMountField compares two identity fields, treating an empty value as
// "unspecified" so older records that never published the field still match.
func sameMountField(recorded, requested string) bool {
	recorded = strings.TrimSpace(recorded)
	requested = strings.TrimSpace(requested)
	if recorded == "" || requested == "" {
		return true
	}
	return recorded == requested
}

func normalizeRemoteRoot(root string) string {
	if strings.TrimSpace(root) == "" {
		return "/"
	}
	return strings.TrimSpace(root)
}

// recordedMountIdentity reads the published mount identity for mountPoint from
// the supervisor state (worker pid/creation, server, remote root) and the
// process state (mount kind, layer). Both files may be missing or stale.
func recordedMountIdentity(mountPoint string) recordedMount {
	var m recordedMount
	if st, _, err := mountstate.ReadSupervisorState(mountPoint); err == nil && st.WorkerPID > 0 {
		m.pid, m.creation = st.WorkerPID, st.WorkerCreation
		m.server, m.remoteRoot, m.profile = st.Server, st.RemoteRoot, st.Profile
	}
	ps, _, err := mountstate.ReadProcessState(mountPoint)
	if err != nil {
		return m
	}
	if m.pid == 0 && ps.WorkerPID > 0 {
		// Process state records the worker pid but not its creation identity, so
		// this identity can never be adopted (see live()).
		m.pid = ps.WorkerPID
	}
	if m.pid == 0 && ps.PID > 0 && ps.Role != mountstate.RoleSupervisor && !ps.Supervise {
		m.pid, m.creation = ps.PID, ps.CreationTime
	}
	if m.pid > 0 && !pidfileDescribesWorker(ps, m.pid, m.creation) {
		// The worker pid and the view/credentials are persisted in separate
		// steps, so a supervisor that stopped between them leaves this run's
		// worker pid beside the previous run's pidfile. Those fields then do not
		// describe the live worker, and adopting it would publish a view and a
		// credential the survivor does not serve. Leave the view unknown so
		// newSupervisor fails closed.
		return m
	}
	m.layer = ps.LayerID
	m.layerReadOnly = ps.LayerReadOnly
	m.mountKind = ps.MountKind
	m.localRoot = ps.LocalRoot
	m.apiKey, m.token, m.credential = ps.APIKey, ps.Token, ps.CredentialKind
	m.viewKnown = true
	if m.server == "" {
		m.server = ps.Server
	}
	if m.remoteRoot == "" {
		m.remoteRoot = ps.RemoteRoot
	}
	if m.profile == "" {
		m.profile = ps.Profile
	}
	return m
}

// pidfileDescribesWorker reports whether ps was written for the recorded
// worker. A supervisor-written pidfile names the worker it recorded, while a
// worker-written one describes its own process: matching only on the pid would
// accept an unrelated process that reused it, so the creation time must agree
// whenever both records carry one.
func pidfileDescribesWorker(ps mountstate.ProcessState, workerPID int, workerCreation uint64) bool {
	if ps.WorkerPID > 0 {
		return ps.WorkerPID == workerPID
	}
	if ps.PID != workerPID {
		return false
	}
	return workerCreation == 0 || ps.CreationTime == workerCreation
}

func processAlive(pid int, creation uint64) bool {
	if pid <= 0 {
		return false
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	if err := proc.Signal(syscall.Signal(0)); err != nil {
		if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
			return false
		}
		// EPERM means process exists.
		if errors.Is(err, syscall.EPERM) {
			// fall through to creation check
		} else {
			return false
		}
	}
	if creation == 0 {
		return true
	}
	got, err := mountstate.ProcessCreationTime(pid)
	if err != nil {
		return false
	}
	return got == creation
}

// processIdentityAlive is the ownership check for supervised mounts.
// When requireCreation is true (ensure/status ownership decisions), missing
// creation metadata is fail-closed (not alive) so PID reuse cannot skip adopt.
func processIdentityAlive(pid int, creation uint64, requireCreation bool) bool {
	if pid <= 0 {
		return false
	}
	if requireCreation && creation == 0 {
		return false
	}
	return processAlive(pid, creation)
}

// clearStaleStopToken removes a stop token only after exclusive flock ownership
// and only when the token predates this supervisor start (or has no timestamp).
// Concurrent umount tokens written after startedAt are preserved.
func clearStaleStopToken(mountPoint string, startedAt time.Time) {
	ts, ok := mountstate.ReadStopTokenTime(mountPoint)
	if !ok {
		return
	}
	if ts.IsZero() || ts.Before(startedAt) {
		// CAS: only remove the token we just observed (not a successor token).
		if ts.IsZero() {
			_ = mountstate.ClearStopToken(mountPoint)
			return
		}
		_ = mountstate.ClearStopTokenIf(mountPoint, ts)
	}
}

// ResetCircuit clears an unowned circuit-open record. A live supervisor
// owns its restart budget in memory. Ensure remounts it with a fresh budget.
func ResetCircuit(mountPoint string) error {
	// Take the same lock as newSupervisor before reading, so a successor
	// cannot publish a new generation between the read and replacement.
	_, err := TryExclusive(mountPoint, func() error {
		st, _, err := mountstate.ReadSupervisorState(mountPoint)
		if err != nil || st.State != mountstate.SupervisorStateCircuitOpen {
			return err
		}
		st.RestartCount = 0
		st.LastExitReason = ""
		return mountstate.WriteSupervisorState(mountPoint, st)
	})
	return err
}

// StatusSnapshot merges supervisor + process + probe for mount status.
type StatusSnapshot struct {
	MountPoint         string `json:"mount_point"`
	State              string `json:"state"`
	Healthy            bool   `json:"healthy"`
	SupervisorPID      int    `json:"supervisor_pid,omitempty"`
	SupervisorCreation uint64 `json:"supervisor_creation_time,omitempty"`
	WorkerPID          int    `json:"worker_pid,omitempty"`
	WorkerCreation     uint64 `json:"worker_creation_time,omitempty"`
	Restarts           int    `json:"restarts"`
	LastExitCode       int    `json:"last_exit_code,omitempty"`
	LastExitReason     string `json:"last_exit_reason,omitempty"`
	LastHealth         string `json:"last_health,omitempty"`
	LastHealthErr      string `json:"last_health_error,omitempty"`
	LogPath            string `json:"log_path,omitempty"`
	ProbeError         string `json:"probe_error,omitempty"`
	StopRequested      bool   `json:"stop_requested,omitempty"`
	Supervised         bool   `json:"supervised"`
}

// SupervisorIdentityAlive reports whether the recorded supervisor process is
// still the same process (PID+creation). Missing creation on supervised mounts
// is fail-closed.
func SupervisorIdentityAlive(snap StatusSnapshot) bool {
	return processIdentityAlive(snap.SupervisorPID, snap.SupervisorCreation, true)
}

// WorkerIdentityAlive reports whether the recorded worker process is still the
// same process (PID+creation). Missing creation is fail-closed.
func WorkerIdentityAlive(snap StatusSnapshot) bool {
	return processIdentityAlive(snap.WorkerPID, snap.WorkerCreation, true)
}

// EnsureAction is the pure decision for `drive9 mount ensure` (testable).
type EnsureAction string

const (
	EnsureAlreadyHealthy EnsureAction = "already_healthy"
	EnsureWait           EnsureAction = "wait"
	EnsureAdopt          EnsureAction = "adopt"
	EnsureRemount        EnsureAction = "remount"
)

// DecideEnsureAction chooses whether to wait, adopt, remount or return success.
// Identity is always PID+creation; missing creation fails closed so a reused
// PID cannot skip adopt after supervisor death.
func DecideEnsureAction(snap StatusSnapshot, restart bool) EnsureAction {
	if restart {
		return EnsureRemount
	}
	// The adopter can exit while CollectStatus probes the local mount.
	// Read the result of that generation before considering another adoption.
	if snap.SupervisorPID > 0 && snap.SupervisorCreation != 0 {
		if snap.LastExitCode == mountstate.ExitTenantMigrated {
			// CollectStatus may have merged an older worker exit. Verify it
			// against the actual supervisor record in WaitForEnsure.
			return EnsureWait
		}
		switch snap.State {
		case mountstate.SupervisorStateStarting, mountstate.SupervisorStateRestarting, mountstate.SupervisorStateFailed:
			return EnsureWait
		}
	}
	if SupervisorIdentityAlive(snap) {
		if snap.State == mountstate.SupervisorStateRunning && snap.Healthy {
			return EnsureAlreadyHealthy
		}
		return EnsureWait
	}
	return ensureWithoutSupervisor(snap)
}

func ensureWithoutSupervisor(snap StatusSnapshot) EnsureAction {
	if snap.Healthy && WorkerIdentityAlive(snap) {
		return EnsureAdopt
	}
	return EnsureRemount
}

// WaitForEnsure resolves EnsureWait for the observed supervisor generation.
// It refreshes the worker identity and health in snap for the caller's next action.
func WaitForEnsure(snap *StatusSnapshot, timeout time.Duration) (EnsureAction, error) {
	return waitForEnsure(snap, timeout, drive9fuse.ProbeMountLocalHealth)
}

func readEnsureState(snap *StatusSnapshot) (mountstate.SupervisorState, error) {
	st, _, err := mountstate.ReadSupervisorState(snap.MountPoint)
	if err != nil {
		return st, fmt.Errorf("read supervisor state: %w", err)
	}
	if st.PID != snap.SupervisorPID || st.CreationTime != snap.SupervisorCreation {
		return st, fmt.Errorf("supervisor changed while waiting for readiness")
	}
	// recordExit persists this terminal code before rejectMigratedSource
	// publishes failed. The supervisor may die between the two writes.
	if st.LastExitCode == mountstate.ExitTenantMigrated {
		return st, mountstate.ErrTenantMigrated
	}
	if st.StopRequested || st.State == mountstate.SupervisorStateStopped || st.State == mountstate.SupervisorStateStopping {
		return st, fmt.Errorf("supervisor stopped before becoming ready")
	}
	return st, nil
}

func waitForEnsure(snap *StatusSnapshot, timeout time.Duration, probeLocal func(string) error) (EnsureAction, error) {
	deadline := time.Now().Add(timeout)
	for {
		alive := SupervisorIdentityAlive(*snap)
		st, err := readEnsureState(snap)
		if err != nil {
			return "", err
		}
		if !alive || st.State == mountstate.SupervisorStateRunning {
			// The initial snapshot can predate worker startup. Probe again,
			// then verify ownership after the potentially blocking probe.
			probeErr := probeLocal(snap.MountPoint)
			alive = alive && SupervisorIdentityAlive(*snap)
			latest, err := readEnsureState(snap)
			if err != nil {
				return "", err
			}
			if latest.WorkerPID != st.WorkerPID || latest.WorkerCreation != st.WorkerCreation {
				if time.Now().Before(deadline) {
					continue
				}
				return "", fmt.Errorf("worker changed while checking readiness")
			}
			st = latest
			snap.WorkerPID, snap.WorkerCreation = st.WorkerPID, st.WorkerCreation
			snap.State = st.State
			snap.setLocalHealth(probeErr)
			if !alive {
				return ensureWithoutSupervisor(*snap), nil
			}
			if st.State == mountstate.SupervisorStateRunning && snap.Healthy {
				return EnsureAlreadyHealthy, nil
			}
		}
		if st.State == mountstate.SupervisorStateFailed || st.State == mountstate.SupervisorStateCircuitOpen {
			return EnsureRemount, nil
		}
		if remaining := time.Until(deadline); remaining > 0 {
			time.Sleep(min(remaining, 200*time.Millisecond))
			continue
		}
		if st.State == mountstate.SupervisorStateStarting {
			return "", fmt.Errorf("timed out waiting for supervisor startup")
		}
		return EnsureRemount, nil
	}
}

func (snap *StatusSnapshot) setLocalHealth(err error) {
	snap.Healthy = err == nil
	snap.ProbeError = ""
	if err != nil {
		snap.ProbeError = err.Error()
	}
}

func CollectStatus(mountPoint string) StatusSnapshot {
	snap := StatusSnapshot{MountPoint: mountPoint}
	if st, _, err := mountstate.ReadSupervisorState(mountPoint); err == nil {
		snap.Supervised = true
		snap.State = st.State
		snap.SupervisorPID = st.PID
		snap.SupervisorCreation = st.CreationTime
		snap.WorkerPID = st.WorkerPID
		snap.WorkerCreation = st.WorkerCreation
		snap.Restarts = st.RestartCount
		snap.LastExitCode = st.LastExitCode
		snap.LastExitReason = st.LastExitReason
		snap.LastHealth = st.LastHealth
		snap.LastHealthErr = st.LastHealthError
		snap.LogPath = st.LogPath
		snap.StopRequested = st.StopRequested
	}
	if ps, _, err := mountstate.ReadProcessState(mountPoint); err == nil {
		if snap.SupervisorPID == 0 && ps.SupervisorPID > 0 {
			snap.SupervisorPID = ps.SupervisorPID
			snap.SupervisorCreation = ps.SupervisorCreationTime
		} else if snap.SupervisorPID > 0 && snap.SupervisorCreation == 0 {
			if ps.SupervisorPID == snap.SupervisorPID && ps.SupervisorCreationTime > 0 {
				snap.SupervisorCreation = ps.SupervisorCreationTime
			} else if ps.Role == mountstate.RoleSupervisor && ps.PID == snap.SupervisorPID {
				snap.SupervisorCreation = ps.CreationTime
			}
		}
		if snap.WorkerPID == 0 {
			if ps.WorkerPID > 0 {
				snap.WorkerPID = ps.WorkerPID
			} else if ps.Role != mountstate.RoleSupervisor {
				snap.WorkerPID = ps.PID
				if snap.WorkerCreation == 0 {
					snap.WorkerCreation = ps.CreationTime
				}
			}
		}
		if snap.LogPath == "" {
			snap.LogPath = ps.LogPath
		}
		if ps.Supervise {
			snap.Supervised = true
		}
	}
	// Surface last worker exit reason even after the process is gone.
	if snap.LastExitReason == "" {
		if er, _, err := mountstate.ReadExitReason(mountPoint); err == nil {
			snap.LastExitCode = er.Code
			snap.LastExitReason = er.Reason
			if er.Detail != "" {
				if snap.LastExitReason != "" {
					snap.LastExitReason = snap.LastExitReason + ": " + er.Detail
				} else {
					snap.LastExitReason = er.Detail
				}
			}
		}
	}
	// Local health only — never readdir/List here. A full IO probe can block
	// for seconds on a slow backend and made `drive9 mount health` exceed the
	// e2e with_timeout budget even when the mount was fine (last_fail=mount_health
	// while status.healthy was true under a longer wait).
	snap.setLocalHealth(drive9fuse.ProbeMountLocalHealth(mountPoint))
	if snap.State == "" {
		snap.State = "unhealthy"
		if snap.Healthy {
			snap.State = mountstate.SupervisorStateRunning
		}
	}
	// Dead/reused supervisor with healthy local endpoint is not fully supervised.
	// Use PID+creation (fail closed when creation missing).
	if snap.SupervisorPID > 0 && !processIdentityAlive(snap.SupervisorPID, snap.SupervisorCreation, true) {
		if snap.State == "running" || snap.State == mountstate.SupervisorStateRunning {
			snap.State = "orphan_worker"
		}
	}
	return snap
}

// EnsureClean is a thin wrapper for CLI.
func EnsureClean(mountPoint string) (bool, error) {
	return drive9fuse.EnsureCleanMountpoint(mountPoint)
}

// WorkerArgsFromSanitized rebuilds worker argv for ensure when supervisor is dead.
func WorkerArgsFromSanitized(sanitized []string) []string {
	out := append([]string(nil), sanitized...)
	// Ensure --foreground and --supervised present.
	hasFG, hasSup := false, false
	for _, a := range out {
		if a == "--foreground" {
			hasFG = true
		}
		if a == "--supervised" {
			hasSup = true
		}
	}
	if !hasFG {
		out = append([]string{"--foreground"}, out...)
	}
	if !hasSup {
		out = append(out, "--supervised")
	}
	return out
}

// adoptedReadyState is the outcome of waiting for an adopted mount to become
// ready.
type adoptedReadyState int

const (
	adoptedReadyOK adoptedReadyState = iota
	adoptedReadyStopped
	adoptedReadyMigrated
	adoptedReadyFailed
)

// waitAdoptedReady blocks until the adopted mount passes the readiness probe a
// spawned worker must pass, or the worker dies, or a stop is requested. On
// timeout the worker is stopped and the restart path takes over, mirroring
// waitWorkerReady.
func (s *supervisor) waitAdoptedReady(sigCh <-chan os.Signal) adoptedReadyState {
	deadline := s.cfg.Now().Add(workerReadyTimeout)
	for s.cfg.Now().Before(deadline) {
		ready := s.probeReady(s.cfg.MountPoint) == nil
		// An adopted worker never runs the new mount's bootstrap. Recheck
		// the source using the credentials matched during adoption.
		migrated := false
		if ready && (s.cfg.MountKind == "" || s.cfg.MountKind == mountstate.MountKindFUSE) {
			key, token, _ := requestedCredential(s.cfg)
			migrated = client.MountSourceMigrated(context.Background(), s.cfg.Server, key, token)
		}
		// Honor a stop received during the status request before deciding
		// whether migration alone should leave the worker attached.
		select {
		case sig := <-sigCh:
			s.requestStop(fmt.Sprintf("signal %v during adopted ready", sig))
			s.stopAdoptedWorker()
			return adoptedReadyStopped
		default:
		}
		if mountstate.StopTokenPresent(s.cfg.MountPoint) {
			s.requestStop("stop token during adopted ready")
			s.stopAdoptedWorker()
			return adoptedReadyStopped
		}
		if migrated {
			return adoptedReadyMigrated
		}
		s.mu.Lock()
		pid, creation := s.state.WorkerPID, s.state.WorkerCreation
		s.mu.Unlock()
		if !processAlive(pid, creation) {
			s.logf("adopt: worker pid %d died before the mount became ready", pid)
			return adoptedReadyFailed
		}
		if ready {
			return adoptedReadyOK
		}
		s.cfg.Sleep(200 * time.Millisecond)
	}
	s.logf("adopt: mount did not become ready in time; restarting")
	s.adoptHealthKilled = true
	s.stopAdoptedWorker()
	return adoptedReadyFailed
}
