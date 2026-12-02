package client

// FileType is the coarse kind of a file as reported by the stat metadata API.
// The media kinds are the ones the server can probe; document, archive and
// other cover the rest so callers get one stable field for every file.
type FileType string

const (
	FileTypeImage    FileType = "image"
	FileTypeAudio    FileType = "audio"
	FileTypeVideo    FileType = "video"
	FileTypeDocument FileType = "document"
	FileTypeArchive  FileType = "archive"
	FileTypeOther    FileType = "other"
)

// MediaMetadata is the technical metadata the server reports for an image,
// audio or video file on GET /v1/fs/{path}?stat=1. Measured values are pointers
// so "the container did not report it" stays distinguishable from a real zero;
// the derived flags are plain bools, and the server omits them when false.
type MediaMetadata struct {
	// FileType is the kind the probe itself concluded, which can differ from
	// the content type the file was stored with: an audio-only MP4 served as
	// video/mp4 reports audio.
	FileType        FileType      `json:"file_type"`
	Container       string        `json:"container,omitempty"`
	Format          string        `json:"format,omitempty"`
	StartSeconds    *float64      `json:"start_seconds,omitempty"`
	EndSeconds      *float64      `json:"end_seconds,omitempty"`
	DurationSeconds *float64      `json:"duration_seconds,omitempty"`
	Width           *int          `json:"width,omitempty"`
	Height          *int          `json:"height,omitempty"`
	Resolution      string        `json:"resolution,omitempty"`
	AspectRatio     string        `json:"aspect_ratio,omitempty"`
	FrameRate       *float64      `json:"frame_rate,omitempty"`
	BitRate         *int64        `json:"bit_rate,omitempty"`
	HasVideo        bool          `json:"has_video,omitempty"`
	HasAudio        bool          `json:"has_audio,omitempty"`
	Streams         []MediaStream `json:"streams,omitempty"`
}

// MediaStream is one container track (video, audio, subtitle or data).
type MediaStream struct {
	Index           int      `json:"index"`
	Type            string   `json:"type"`
	Codec           string   `json:"codec,omitempty"`
	Profile         string   `json:"profile,omitempty"`
	Language        string   `json:"language,omitempty"`
	StartSeconds    *float64 `json:"start_seconds,omitempty"`
	EndSeconds      *float64 `json:"end_seconds,omitempty"`
	DurationSeconds *float64 `json:"duration_seconds,omitempty"`
	Width           *int     `json:"width,omitempty"`
	Height          *int     `json:"height,omitempty"`
	Resolution      string   `json:"resolution,omitempty"`
	AspectRatio     string   `json:"aspect_ratio,omitempty"`
	FrameRate       *float64 `json:"frame_rate,omitempty"`
	SampleRate      *int     `json:"sample_rate,omitempty"`
	Channels        *int     `json:"channels,omitempty"`
	BitRate         *int64   `json:"bit_rate,omitempty"`
	Frames          *int64   `json:"frames,omitempty"`
}
