package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync/atomic"
	"testing"
)

type capturedSmallBatch struct {
	Method, Path string
	Request      smallDirBatchRequest
	Status       int
	Headers      http.Header
	Body         string
}

func loadCapturedSmallBatch(t *testing.T, name string) capturedSmallBatch {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var wire capturedSmallBatch
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Status != 200 || wire.Headers.Get("X-Drive9-Published-FS-ID") != "version-a" {
		t.Fatal("unexpected published batch envelope")
	}
	return wire
}

// The raw handler fixture intentionally includes /../a. The public SDK
// must reject the entire request before transport, even for a replay.
func TestPublishedBatchCapturedInvalidPaths(t *testing.T) {
	wire := loadCapturedSmallBatch(t, "fs-batch")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid batch reached the network")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer s.Close()
	c := publishedClientForTest(t, s.URL, "consumer", "version-a")
	if _, err := c.BatchReadSmallCtx(t.Context(), wire.Request.Paths, wire.Request.MaxBytes); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("batch path validation: %v", err)
	}
	var body struct{ Results []BatchReadSmallResult }
	if err := json.Unmarshal([]byte(wire.Body), &body); err != nil {
		t.Fatal(err)
	}
	want := []int{200, 200, 404, 200, 413, 413, 200, 400, 503, 400, 400, 400, 400}
	if len(body.Results) != len(want) || len(wire.Request.Paths) != len(want) {
		t.Fatal("incomplete batch capture")
	}
	for i, item := range body.Results {
		if item.Path != wire.Request.Paths[i] || item.Status != want[i] || item.OK() != (want[i] == 200) {
			t.Fatalf("unexpected result at %d: %+v", i, item)
		}
	}
	checkCapturedSmallBatch(t, body.Results[:9])
}

func checkCapturedSmallBatch(t *testing.T, rows []BatchReadSmallResult) {
	t.Helper()
	if len(rows) != 9 || string(rows[0].Data) != "abcd" || string(rows[3].Data) != "abcd" ||
		!rows[1].OK() || rows[1].Size != 0 || len(rows[1].Data) != 0 || rows[1].Revision != 1 ||
		rows[2].Status != 404 || rows[2].Code != "PUBLISHED_PATH_NOT_FOUND" ||
		rows[4].Status != 413 || rows[5].Status != 413 || string(rows[6].Data) != "sub" ||
		rows[7].Status != 400 || rows[8].Status != 503 || rows[8].Code != "PUBLISHED_FS_UNAVAILABLE" {
		t.Fatalf("invalid inline results: %+v", rows)
	}
}

func TestPublishedBatchGatewayReplay(t *testing.T) {
	wire := loadCapturedSmallBatch(t, "fs-batch-valid")
	for _, status := range []int{200, 403, 503} {
		var calls atomic.Int32
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			var req smallDirBatchRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || r.Method != wire.Method || r.URL.RequestURI() != wire.Path ||
				!slices.Equal(req.Paths, wire.Request.Paths) || req.MaxBytes != 4 || r.Header.Get("Authorization") != "Bearer consumer" {
				t.Errorf("batch request mismatch: %s %s, %+v", r.Method, r.URL, req)
			}
			if status != http.StatusOK {
				w.WriteHeader(status)
				return
			}
			for k, values := range wire.Headers.Clone() {
				w.Header()[k] = values
			}
			w.WriteHeader(wire.Status)
			_, _ = w.Write([]byte(wire.Body))
		}))
		c := publishedClientForTest(t, s.URL, "consumer", "version-a")
		rows, err := c.BatchReadSmallCtx(t.Context(), wire.Request.Paths, wire.Request.MaxBytes)
		s.Close()
		if calls.Load() != 1 {
			t.Fatalf("HTTP %d caused %d requests", status, calls.Load())
		}
		if status == http.StatusOK {
			if err != nil {
				t.Fatal(err)
			}
			checkCapturedSmallBatch(t, rows)
		} else {
			var failure *StatusError
			if !errors.As(err, &failure) || failure.StatusCode != status || rows != nil {
				t.Fatalf("HTTP %d: rows=%v err=%v", status, rows, err)
			}
		}
	}
}
