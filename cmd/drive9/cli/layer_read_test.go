package cli

import (
	"bytes"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestPublishedCatAndSingleFileCopyKeepSelectedObject(t *testing.T) {
	const (
		path   = "/deps/go/bin/go"
		header = "X-Drive9-Read-Context"
		l1     = "old tool content"
		l2     = "new tool content"
	)
	for _, command := range []string{"cat", "cat range", "cp"} {
		t.Run(command, func(t *testing.T) {
			var initial, renewed atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/fs" + path:
					if r.Header.Get("Authorization") != "Bearer C" {
						t.Errorf("ordinary path used the wrong credentials")
					}
					if r.Method == http.MethodHead {
						w.Header().Set("Content-Length", strconv.Itoa(len(l1)))
						w.Header().Set("X-Dat9-IsDir", "false")
						return
					}
					w.Header().Set("X-Dat9-Revision", "9")
					switch r.Header.Get(header) {
					case "new":
						if initial.Add(1) == 1 {
							w.Header().Set(header, "C-1")
							w.Header().Set("X-Dat9-Resource-ID", "bound_1")
							w.Header().Set("Location", "http://"+r.Host+"/expired")
						} else {
							w.Header().Set(header, "C-2")
							w.Header().Set("X-Dat9-Resource-ID", "bound_2")
							w.Header().Set("Location", "http://"+r.Host+"/new")
						}
					case "C-1":
						renewed.Add(1)
						w.Header().Set(header, "C-1-reissued")
						w.Header().Set("X-Dat9-Resource-ID", "bound_1")
						w.Header().Set("Location", "http://"+r.Host+"/old")
					default:
						t.Errorf("unexpected read context %q", r.Header.Get(header))
						w.WriteHeader(http.StatusPreconditionFailed)
						return
					}
					w.WriteHeader(http.StatusFound)
				case "/expired", "/old", "/new":
					if r.Header.Get("Authorization") != "" || r.Header.Get(header) != "" {
						t.Errorf("Drive9 credentials or context reached object storage")
					}
					if command == "cat range" && r.Header.Get("Range") != "bytes=4-7" {
						t.Errorf("object range was %q", r.Header.Get("Range"))
					}
					if r.URL.Path == "/expired" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					data := l1
					if r.URL.Path == "/new" {
						data = l2
					}
					http.ServeContent(w, r, "go", time.Time{}, strings.NewReader(data))
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer s.Close()
			c := client.New(s.URL, "C")
			var got []byte
			want := l1
			switch command {
			case "cat", "cat range":
				var buf bytes.Buffer
				args := []string{":" + path}
				if command == "cat range" {
					args = append([]string{"--offset", "4", "--length", "4"}, args...)
					want = l1[4:8]
				}
				if err := catWithWriter(c, args, &buf); err != nil {
					t.Fatal(err)
				}
				got = buf.Bytes()
			case "cp":
				dest := filepath.Join(t.TempDir(), "go")
				if err := Cp(c, []string{":" + path, dest}); err != nil {
					t.Fatal(err)
				}
				var err error
				got, err = os.ReadFile(dest)
				if err != nil {
					t.Fatal(err)
				}
			}
			if sha256.Sum256(got) != sha256.Sum256([]byte(want)) || initial.Load() != 1 || renewed.Load() != 1 {
				t.Fatalf("download = %q, selected %d times, renewed %d times", got, initial.Load(), renewed.Load())
			}
		})
	}
}
