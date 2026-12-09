package mountcontrol

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
)

const (
	OpBindingRefresh = "binding-refresh"
	BindingRefreshV1 = "drive9-binding-refresh-v1"
)

// BindingRefreshScope identifies an endpoint and the changed path on it.
type BindingRefreshScope struct {
	Endpoint string `json:"endpoint"`
	Path     string `json:"path"`
}

// BindingRefreshEndpoint identifies an HTTP endpoint without exposing its URL.
func BindingRefreshEndpoint(server string) string {
	endpoint := strings.TrimRight(server, "/")
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") {
		_, port, err := net.SplitHostPort(u.Host)
		if err == nil && ((u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443")) {
			u.Host = strings.TrimSuffix(u.Host, ":"+port)
		}
		host, zone, hasZone := strings.Cut(u.Host, "%")
		u.Host = strings.ToLower(host)
		if hasZone {
			u.Host += "%" + zone
		}
		endpoint = u.String()
	}
	digest := sha256.Sum256([]byte(endpoint))
	return hex.EncodeToString(digest[:])
}

type BindingRefreshRequest struct {
	BindingRefreshScope
	TenantID string `json:"tenant_id"`
}

// BindingRefreshProbe uses a string in an integer field so legacy daemons
// reject it during decoding, before an unknown operation could become drain.
type BindingRefreshProbe struct {
	BindingRefreshScope
	Version string `json:"timeout_ms"`
}

type BindingRefreshCapability struct {
	Version  string `json:"binding_refresh"`
	TenantID string `json:"tenant_id,omitempty"`
	// Error reports a worker identity lookup failure after endpoint and path match.
	Error string `json:"error,omitempty"`
}

type BindingRefreshResult struct {
	Matched   bool
	Connected bool
	PeerPID   int
	Legacy    bool
	// TenantUnconfirmed marks a scoped, compatible peer whose filesystem
	// could not be compared because a tenant lookup failed on either side.
	TenantUnconfirmed bool
}

// RequestBindingRefresh sends a refresh only after the peer confirms support
// and scope on the same connection. Matched attributes any subsequent error
// to that filesystem. PeerPID can tie an earlier failure to a registration.
func RequestBindingRefresh(ctx context.Context, socket string, scope BindingRefreshScope, tenantID func() (string, error), registeredPIDs ...int) (result BindingRefreshResult, err error) {
	ctx, cancel := context.WithTimeout(ctx, DefaultDrainTimeout)
	defer cancel()
	defer func() {
		if err != nil {
			err = fmt.Errorf("refresh binding via %s: %w", socket, err)
		}
	}()

	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return result, err
	}
	result.Connected = true
	result.PeerPID = controlPeerPID(conn.(*net.UnixConn))
	defer func() { _ = conn.Close() }()
	if len(registeredPIDs) != 0 && !slices.Contains(registeredPIDs, result.PeerPID) {
		return result, errors.New("control socket reached a different worker")
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return result, err
	}
	encoder := json.NewEncoder(conn)
	reader := bufio.NewReaderSize(conn, 64<<10)
	probe := BindingRefreshProbe{BindingRefreshScope: scope, Version: BindingRefreshV1}
	if err := encoder.Encode(probe); err != nil {
		return result, err
	}
	frame, err := reader.ReadSlice('\n')
	if err != nil {
		return result, err
	}
	var capability BindingRefreshCapability
	if err := json.Unmarshal(frame, &capability); err != nil {
		return result, err
	}
	if capability.Version != BindingRefreshV1 {
		var legacy DrainResponse
		result.Legacy = json.Unmarshal(frame, &legacy) == nil && legacy.ErrorKind == "bad_request"
		return result, errors.New("mount did not negotiate binding refresh")
	}
	if capability.Error != "" {
		result.TenantUnconfirmed = true
		return result, errors.New(capability.Error)
	}
	if capability.TenantID == "" {
		return result, nil
	}
	target, err := tenantID()
	if err != nil {
		result.TenantUnconfirmed = true
		return result, err
	}
	if target != capability.TenantID {
		return result, nil
	}
	result.Matched = true
	request := struct {
		DrainRequest
		BindingRefreshRequest
	}{
		DrainRequest:          DrainRequest{Op: OpBindingRefresh},
		BindingRefreshRequest: BindingRefreshRequest{BindingRefreshScope: scope, TenantID: target},
	}
	if err := encoder.Encode(request); err != nil {
		return result, err
	}
	frame, err = reader.ReadSlice('\n')
	if err != nil {
		return result, err
	}
	var ack StatusResponse
	if err := json.Unmarshal(frame, &ack); err != nil {
		return result, err
	}
	if !ack.OK {
		if ack.Error != "" {
			return result, errors.New(ack.Error)
		}
		return result, errors.New("mount did not confirm binding refresh")
	}
	return result, nil
}

func controlPeerPID(conn *net.UnixConn) int {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0
	}
	var pid int
	if err := raw.Control(func(fd uintptr) { pid = unixPeerPID(int(fd)) }); err != nil {
		return 0
	}
	return pid
}
