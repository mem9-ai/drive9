//go:build !windows

package mountcontrol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestBindingRefreshRejectsLegacyWireEvenWithControlLock(t *testing.T) {
	socket := filepath.Join(shortUnixSocketDir(t), "legacy.sock")
	lock, err := os.OpenFile(socket+".lock", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Close() }()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer func() { _ = conn.Close() }()
		var legacy struct {
			TimeoutMS int64 `json:"timeout_ms"`
		}
		var mismatch *json.UnmarshalTypeError
		if err := json.NewDecoder(conn).Decode(&legacy); !errors.As(err, &mismatch) || mismatch.Field != "timeout_ms" {
			done <- fmt.Errorf("legacy daemon would drain: %+v, %v", legacy, err)
			return
		}
		done <- json.NewEncoder(conn).Encode(DrainResponse{ErrorKind: "bad_request"})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := RequestBindingRefresh(ctx, socket, BindingRefreshScope{Endpoint: BindingRefreshEndpoint("https://fs.example"), Path: "/deps/go"}, func() (string, error) {
		t.Error("looked up target identity before the peer confirmed support")
		return "consumer", nil
	})
	if result.Matched || err == nil {
		t.Fatalf("legacy peer result = %+v, err = %v", result, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestBindingRefreshStaysOnNegotiatedConnectionAfterSocketReplacement(t *testing.T) {
	socket := filepath.Join(shortUnixSocketDir(t), "mount.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	scope := BindingRefreshScope{Endpoint: BindingRefreshEndpoint("https://fs.example"), Path: "/deps/go"}
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			conn, err := listener.Accept()
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close() }()
			decoder, encoder := json.NewDecoder(conn), json.NewEncoder(conn)
			var probe BindingRefreshProbe
			if err := decoder.Decode(&probe); err != nil || probe.Version != BindingRefreshV1 || probe.BindingRefreshScope != scope {
				return fmt.Errorf("invalid capability probe: %+v, %v", probe, err)
			}
			if err := listener.Close(); err != nil {
				return err
			}
			replacement, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
			if err != nil {
				return err
			}
			defer func() { _ = replacement.Close() }()

			if err := encoder.Encode(BindingRefreshCapability{Version: BindingRefreshV1, TenantID: "consumer"}); err != nil {
				return err
			}
			var req struct {
				DrainRequest
				BindingRefreshRequest
			}
			if err := decoder.Decode(&req); err != nil || req.Op != OpBindingRefresh || req.BindingRefreshScope != scope || req.TenantID != "consumer" {
				return fmt.Errorf("refresh did not arrive on the negotiated connection: %+v, %v", req, err)
			}
			if err := encoder.Encode(StatusResponse{OK: true}); err != nil {
				return err
			}
			if err := replacement.SetDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
				return err
			}
			if unexpected, err := replacement.AcceptUnix(); err == nil {
				_ = unexpected.Close()
				return errors.New("replacement socket received a connection")
			} else if !errors.Is(err, os.ErrDeadlineExceeded) {
				return err
			}
			return nil
		}()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := RequestBindingRefresh(ctx, socket, scope, func() (string, error) { return "consumer", nil })
	if !result.Matched || err != nil {
		t.Fatalf("negotiated refresh = %+v, err = %v", result, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
