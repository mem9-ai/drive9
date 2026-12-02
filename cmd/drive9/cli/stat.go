package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// Stat shows metadata for a remote path.
//
//	drive9 fs stat /path/to/file
//	drive9 fs stat -o json /path/to/file
//	drive9 fs stat :/path/to/file
func Stat(c *client.Client, args []string) error {
	authLocal, args, err := peelObjectAuth(args)
	if err != nil {
		return err
	}
	defer withObjectAuthLocal(authLocal)()
	layerRef, fence, args, err := ParseLayerViewFlags(args)
	if err != nil {
		return err
	}
	outputFormat, path, err := parseOutputFormatAndPath(args, "drive9 fs stat [-o text|json] [--auth=local|server] <path>")
	if err != nil {
		return err
	}
	h, err := fsHandleForLayerArg(c, path, layerRef, fence)
	if err != nil {
		return err
	}
	if h.Loc.Kind == KindObject {
		ctx, cancel := withObjectOpTimeout(context.Background())
		defer cancel()
		info, err := h.Backend.Stat(ctx, h.Loc)
		if err != nil {
			return err
		}
		if outputFormat == "json" {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(info)
		}
		kind := "file"
		if info.IsDir {
			kind = "dir"
		}
		fmt.Printf("path:\t%s\nkind:\t%s\nsize:\t%d\n", h.Loc.Raw, kind, info.Size)
		if !info.Mtime.IsZero() {
			fmt.Printf("mtime:\t%s\n", info.Mtime.Format(time.RFC3339))
		}
		if info.ETag != "" {
			fmt.Printf("etag:\t%s\n", info.ETag)
		}
		if info.ContentType != "" {
			fmt.Printf("content-type:\t%s\n", info.ContentType)
		}
		return nil
	}
	c, path = h.Client, h.Path
	m, err := c.StatMetadataCompat(path)
	if err != nil {
		return err
	}
	if outputFormat == "json" {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(m)
	}

	fmt.Printf("size: %d\n", m.Size)
	fmt.Printf("isdir: %v\n", m.IsDir)
	if m.ResourceID != "" {
		fmt.Printf("resource_id: %s\n", m.ResourceID)
	}
	if m.Nlink > 0 {
		fmt.Printf("nlink: %d\n", m.Nlink)
	}
	fmt.Printf("revision: %d\n", m.Revision)
	if m.Mtime != nil {
		fmt.Printf("mtime: %s\n", time.Unix(*m.Mtime, 0).UTC().Format(time.RFC3339))
	}
	if m.Btime != nil {
		fmt.Printf("btime: %s\n", time.Unix(*m.Btime, 0).UTC().Format(time.RFC3339))
	}
	fmt.Printf("content_type: %s\n", m.ContentType)
	if m.FileType != "" {
		fmt.Printf("file_type: %s\n", m.FileType)
	}
	if m.ContentLayout != "" {
		fmt.Printf("content_layout: %s\n", m.ContentLayout)
	}
	fmt.Printf("semantic_text: %s\n", m.SemanticText)
	if m.Description != "" {
		fmt.Printf("description: %s\n", m.Description)
	}
	if m.Degraded {
		fmt.Printf("degraded: true\n")
	}
	if m.Media != nil {
		printStatMediaMetadata(m.FileType, m.Media)
	}

	keys := make([]string, 0, len(m.Tags))
	for k := range m.Tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("tags.%s: %s\n", k, m.Tags[k])
	}
	return nil
}

// printStatMediaMetadata renders the technical metadata a server probes for an
// image, audio or video file: the container summary on media.* keys, then one
// line per container track.
func printStatMediaMetadata(fileType client.FileType, m *client.MediaMetadata) {
	// The server copies the probe's verdict into the top-level file_type, so the
	// media one is printed only when a server reports a different classification
	// (an MP4 stored as video/mp4 that carries audio only, for instance).
	if m.FileType != "" && m.FileType != fileType {
		fmt.Printf("media.file_type: %s\n", m.FileType)
	}
	if m.Container != "" {
		fmt.Printf("media.container: %s\n", m.Container)
	}
	if m.Format != "" {
		fmt.Printf("media.format: %s\n", m.Format)
	}
	if m.DurationSeconds != nil {
		fmt.Printf("media.duration_seconds: %s\n", formatMediaNumber(*m.DurationSeconds))
	}
	if m.StartSeconds != nil {
		fmt.Printf("media.start_seconds: %s\n", formatMediaNumber(*m.StartSeconds))
	}
	if m.EndSeconds != nil {
		fmt.Printf("media.end_seconds: %s\n", formatMediaNumber(*m.EndSeconds))
	}
	if m.Resolution != "" {
		fmt.Printf("media.resolution: %s\n", m.Resolution)
	}
	if m.AspectRatio != "" {
		fmt.Printf("media.aspect_ratio: %s\n", m.AspectRatio)
	}
	if m.FrameRate != nil {
		fmt.Printf("media.frame_rate: %s\n", formatMediaNumber(*m.FrameRate))
	}
	if m.BitRate != nil {
		fmt.Printf("media.bit_rate: %d\n", *m.BitRate)
	}
	if m.HasVideo {
		fmt.Printf("media.has_video: true\n")
	}
	if m.HasAudio {
		fmt.Printf("media.has_audio: true\n")
	}
	for _, stream := range m.Streams {
		fmt.Printf("media.stream[%d]: %s\n", stream.Index, formatMediaStream(stream))
	}
}

// formatMediaStream renders one track as space-separated key=value pairs,
// omitting what the container did not report.
func formatMediaStream(stream client.MediaStream) string {
	parts := []string{"type=" + stream.Type}
	addString := func(key, value string) {
		if value != "" {
			parts = append(parts, key+"="+mediaStreamValue(value))
		}
	}
	addNumber := func(key string, value *float64) {
		if value != nil {
			parts = append(parts, key+"="+formatMediaNumber(*value))
		}
	}
	addInt := func(key string, value *int) {
		if value != nil {
			parts = append(parts, key+"="+strconv.Itoa(*value))
		}
	}
	addInt64 := func(key string, value *int64) {
		if value != nil {
			parts = append(parts, key+"="+strconv.FormatInt(*value, 10))
		}
	}
	addString("codec", stream.Codec)
	addString("profile", stream.Profile)
	addString("language", stream.Language)
	addString("resolution", stream.Resolution)
	addString("aspect_ratio", stream.AspectRatio)
	addNumber("frame_rate", stream.FrameRate)
	addInt("sample_rate", stream.SampleRate)
	addInt("channels", stream.Channels)
	addInt64("bit_rate", stream.BitRate)
	addNumber("duration_seconds", stream.DurationSeconds)
	addNumber("start_seconds", stream.StartSeconds)
	addNumber("end_seconds", stream.EndSeconds)
	addInt64("frames", stream.Frames)
	return strings.Join(parts, " ")
}

// mediaStreamValue quotes a value that contains whitespace or a quote, so the
// space-separated key=value line stays unambiguous for `awk` and for a reader.
func mediaStreamValue(value string) string {
	if strings.ContainsAny(value, " \t\"") {
		return strconv.Quote(value)
	}
	return value
}

// formatMediaNumber keeps a probed float readable: frame rates arrive as exact
// ratios (29.97002997002997), and three decimals is more precision than any of
// these fields is measured to.
func formatMediaNumber(v float64) string {
	rounded := math.Round(v*1000) / 1000
	if rounded == 0 {
		// Fold IEEE-754 -0 so a tiny negative start time does not print "-0".
		rounded = 0
	}
	return strconv.FormatFloat(rounded, 'f', -1, 64)
}
