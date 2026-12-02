package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mem9-ai/drive9/pkg/client"
)

func TestStatDefaultOutputIncludesMetadataFields(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/meta.txt" || !r.URL.Query().Has("stat") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"size":          12,
			"isdir":         false,
			"resource_id":   "file-meta",
			"revision":      3,
			"mtime":         1700000000,
			"content_type":  "text/plain",
			"semantic_text": "hello world",
			"tags": map[string]string{
				"topic": "memo",
				"owner": "alice",
			},
		})
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	out, err := captureStdoutE(t, func() error { return Stat(c, []string{":/meta.txt"}) })
	if err != nil {
		t.Fatalf("Stat(default): %v", err)
	}
	if !strings.Contains(out, "size: 12\n") {
		t.Fatalf("output missing size: %q", out)
	}
	if !strings.Contains(out, "semantic_text: hello world\n") {
		t.Fatalf("output missing semantic_text: %q", out)
	}
	if !strings.Contains(out, "resource_id: file-meta\n") {
		t.Fatalf("output missing resource_id: %q", out)
	}
	if !strings.Contains(out, "mtime: 2023-11-14T22:13:20Z\n") {
		t.Fatalf("output missing RFC3339 mtime: %q", out)
	}
	ownerIdx := strings.Index(out, "tags.owner: alice\n")
	topicIdx := strings.Index(out, "tags.topic: memo\n")
	if ownerIdx < 0 || topicIdx < 0 {
		t.Fatalf("output missing tags: %q", out)
	}
	if ownerIdx > topicIdx {
		t.Fatalf("tags are not sorted by key: %q", out)
	}
}

func TestStatJSONOutput(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/doc.txt" || !r.URL.Query().Has("stat") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"size":          5,
			"isdir":         false,
			"resource_id":   "file-doc",
			"revision":      1,
			"content_type":  "text/plain",
			"semantic_text": "hello",
			"tags": map[string]string{
				"k": "v",
			},
		})
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	out, err := captureStdoutE(t, func() error { return Stat(c, []string{"-o", "json", "/doc.txt"}) })
	if err != nil {
		t.Fatalf("Stat(-o json): %v", err)
	}
	var got client.StatMetadataResult
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("json.Unmarshal output: %v\noutput=%q", err, out)
	}
	if got.Size != 5 || got.ResourceID != "file-doc" || got.Revision != 1 || got.Tags["k"] != "v" {
		t.Fatalf("unexpected json output: %+v", got)
	}
}

func TestStatJSONOutputLongFlag(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/doc.txt" || !r.URL.Query().Has("stat") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"size":          5,
			"isdir":         false,
			"revision":      1,
			"content_type":  "text/plain",
			"semantic_text": "hello",
			"tags":          map[string]string{"k": "v"},
		})
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	out, err := captureStdoutE(t, func() error { return Stat(c, []string{"--output", "json", "/doc.txt"}) })
	if err != nil {
		t.Fatalf("Stat(--output json): %v", err)
	}
	var got client.StatMetadataResult
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("json.Unmarshal output: %v\noutput=%q", err, out)
	}
	if got.Size != 5 || got.Revision != 1 || got.Tags["k"] != "v" {
		t.Fatalf("unexpected json output: %+v", got)
	}
}

func TestStatFallsBackToLegacyHead(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/fs/legacy.txt" && r.URL.Query().Has("stat"):
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte("legacy stat body"))
		case r.Method == http.MethodHead && r.URL.Path == "/v1/fs/legacy.txt":
			w.Header().Set("Content-Length", "9")
			w.Header().Set("X-Dat9-IsDir", "false")
			w.Header().Set("X-Dat9-Revision", "11")
			w.Header().Set("X-Dat9-Mtime", "1700000123")
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := client.New(srv.URL, "")
	out, err := captureStdoutE(t, func() error { return Stat(c, []string{"/legacy.txt"}) })
	if err != nil {
		t.Fatalf("Stat(fallback): %v", err)
	}
	if !strings.Contains(out, "size: 9\n") {
		t.Fatalf("fallback output missing size: %q", out)
	}
	if !strings.Contains(out, "revision: 11\n") {
		t.Fatalf("fallback output missing revision: %q", out)
	}
	if !strings.Contains(out, "mtime: 2023-11-14T22:15:23Z\n") {
		t.Fatalf("fallback output missing RFC3339 mtime: %q", out)
	}
	if !strings.Contains(out, "degraded: true\n") {
		t.Fatalf("fallback output missing degraded marker: %q", out)
	}
}

func TestStatRejectsUnknownFlag(t *testing.T) {
	c := client.New("http://example.invalid", "")
	err := Stat(c, []string{"--verbose", "/x.txt"})
	if err == nil {
		t.Fatal("expected usage error")
	}
	if !strings.Contains(err.Error(), "usage: drive9 fs stat [-o text|json] [--auth=local|server] <path>") {
		t.Fatalf("error = %q, want usage", err)
	}
}

func TestStatRejectsUnsupportedOutputFormat(t *testing.T) {
	c := client.New("http://example.invalid", "")
	err := Stat(c, []string{"--output", "yaml", "/x.txt"})
	if err == nil {
		t.Fatal("expected output format error")
	}
	if !strings.Contains(err.Error(), `unsupported output format "yaml"`) {
		t.Fatalf("error = %q, want output format rejection", err)
	}
}

// statMediaPayload is the stat metadata a media-probing server returns for a
// video file: a coarse file type plus the ffprobe-derived media object.
const statMediaPayload = `{
	"size": 4096,
	"isdir": false,
	"revision": 2,
	"mtime": 1700000000,
	"btime": 1690000000,
	"content_type": "video/mp4",
	"file_type": "video",
	"semantic_text": "",
	"media": {
		"file_type": "video",
		"container": "mov,mp4,m4a,3gp,3g2,mj2",
		"format": "QuickTime / MOV",
		"duration_seconds": 2.5,
		"start_seconds": 0,
		"end_seconds": 2.5,
		"width": 320,
		"height": 240,
		"resolution": "320x240",
		"aspect_ratio": "4:3",
		"frame_rate": 29.97002997002997,
		"bit_rate": 128000,
		"has_video": true,
		"has_audio": true,
		"streams": [
			{"index": 0, "type": "video", "codec": "h264", "profile": "Main", "width": 320, "height": 240, "resolution": "320x240", "aspect_ratio": "4:3", "frame_rate": 29.97002997002997, "bit_rate": 100000},
			{"index": 1, "type": "audio", "codec": "aac", "language": "eng", "sample_rate": 44100, "channels": 2}
		]
	},
	"tags": {}
}`

func TestStatPrintsMediaMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/clip.mp4" || !r.URL.Query().Has("stat") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(statMediaPayload))
	}))
	defer srv.Close()

	out, err := captureStdoutE(t, func() error { return Stat(client.New(srv.URL, ""), []string{":/clip.mp4"}) })
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	for _, want := range []string{
		"file_type: video\n",
		"btime: 2023-07-22T04:26:40Z\n",
		"media.container: mov,mp4,m4a,3gp,3g2,mj2\n",
		"media.format: QuickTime / MOV\n",
		"media.duration_seconds: 2.5\n",
		"media.start_seconds: 0\n",
		"media.end_seconds: 2.5\n",
		"media.resolution: 320x240\n",
		"media.aspect_ratio: 4:3\n",
		"media.frame_rate: 29.97\n",
		"media.bit_rate: 128000\n",
		"media.has_video: true\n",
		"media.has_audio: true\n",
		"media.stream[0]: type=video codec=h264 profile=Main resolution=320x240 aspect_ratio=4:3 frame_rate=29.97 bit_rate=100000\n",
		"media.stream[1]: type=audio codec=aac language=eng sample_rate=44100 channels=2\n",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q:\n%s", want, out)
		}
	}
}

func TestStatJSONIncludesMediaMetadata(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/clip.mp4" || !r.URL.Query().Has("stat") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(statMediaPayload))
	}))
	defer srv.Close()

	out, err := captureStdoutE(t, func() error { return Stat(client.New(srv.URL, ""), []string{"-o", "json", "/clip.mp4"}) })
	if err != nil {
		t.Fatalf("Stat(-o json): %v", err)
	}
	var got client.StatMetadataResult
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("json.Unmarshal output: %v\noutput=%q", err, out)
	}
	if got.FileType != client.FileTypeVideo {
		t.Fatalf("file_type = %q, want video", got.FileType)
	}
	if got.Btime == nil || *got.Btime != 1690000000 {
		t.Fatalf("btime = %v", got.Btime)
	}
	if got.Media == nil {
		t.Fatalf("media metadata missing: %+v", got)
	}
	if got.Media.Container != "mov,mp4,m4a,3gp,3g2,mj2" || got.Media.Width == nil || *got.Media.Width != 320 {
		t.Fatalf("media = %+v", got.Media)
	}
	if got.Media.DurationSeconds == nil || *got.Media.DurationSeconds != 2.5 {
		t.Fatalf("duration = %v", got.Media.DurationSeconds)
	}
	if len(got.Media.Streams) != 2 {
		t.Fatalf("streams = %+v", got.Media.Streams)
	}
	audio := got.Media.Streams[1]
	if audio.Type != "audio" || audio.Codec != "aac" || audio.SampleRate == nil || *audio.SampleRate != 44100 || audio.Channels == nil || *audio.Channels != 2 {
		t.Fatalf("audio stream = %+v", audio)
	}
}

func TestStatPrintsAProbeClassificationThatDiffersFromFileType(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// An MP4 stored under video/mp4 that the probe found to be audio only.
		_, _ = w.Write([]byte(`{"size":8,"isdir":false,"revision":1,"content_type":"video/mp4","file_type":"video","semantic_text":"","media":{"file_type":"audio","container":"mov,mp4,m4a,3gp,3g2,mj2","has_audio":true},"tags":{}}`))
	}))
	defer srv.Close()

	out, err := captureStdoutE(t, func() error { return Stat(client.New(srv.URL, ""), []string{":/audio-track.mp4"}) })
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if !strings.Contains(out, "file_type: video\n") {
		t.Fatalf("output missing the content-type classification: %q", out)
	}
	if !strings.Contains(out, "media.file_type: audio\n") {
		t.Fatalf("output missing the probe classification: %q", out)
	}
}

func TestStatQuotesStreamValuesAndFoldsNegativeZero(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// A profile with a space and a tiny negative container start time.
		_, _ = w.Write([]byte(`{"size":8,"isdir":false,"revision":1,"content_type":"video/mp4","file_type":"video","semantic_text":"","media":{"file_type":"video","start_seconds":-0.0001,"container":"mp4","streams":[{"index":0,"type":"video","codec":"h264","profile":"Constrained Baseline","resolution":"320x240"}]},"tags":{}}`))
	}))
	defer srv.Close()

	out, err := captureStdoutE(t, func() error { return Stat(client.New(srv.URL, ""), []string{":/clip.mp4"}) })
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if !strings.Contains(out, `profile="Constrained Baseline"`) {
		t.Fatalf("output = %q, want the quoted profile so the key=value line stays parseable", out)
	}
	if !strings.Contains(out, "media.start_seconds: 0\n") {
		t.Fatalf("output = %q, want -0 folded to 0", out)
	}
}

func TestStatOmitsMediaForNonMediaFile(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/fs/note.txt" || !r.URL.Query().Has("stat") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"size":3,"isdir":false,"revision":1,"content_type":"text/plain","file_type":"document","semantic_text":"hi","tags":{}}`))
	}))
	defer srv.Close()

	out, err := captureStdoutE(t, func() error { return Stat(client.New(srv.URL, ""), []string{":/note.txt"}) })
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if !strings.Contains(out, "file_type: document\n") {
		t.Fatalf("output missing file_type: %q", out)
	}
	if strings.Contains(out, "media.") {
		t.Fatalf("non-media file reported media metadata: %q", out)
	}
}

func TestStatKeepsLegacyOutputWithoutFileType(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"size":3,"isdir":false,"revision":1,"content_type":"text/plain","semantic_text":"hi","tags":{}}`))
	}))
	defer srv.Close()

	out, err := captureStdoutE(t, func() error { return Stat(client.New(srv.URL, ""), []string{":/note.txt"}) })
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if strings.Contains(out, "file_type:") || strings.Contains(out, "btime:") || strings.Contains(out, "media.") {
		t.Fatalf("server without classification fields produced them anyway: %q", out)
	}
}
