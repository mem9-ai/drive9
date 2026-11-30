package cli

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/mountcontrol"
	"github.com/mem9-ai/drive9/pkg/mountpath"
	"github.com/mem9-ai/drive9/pkg/mountstate"
	"github.com/mem9-ai/drive9/pkg/pathutil"
)

const (
	// packArchiveFormat is the archive magic. It stays v1 across format
	// versions on purpose: the manifest's version field, not the magic, selects
	// the reader behaviour, and changing the magic would make every existing
	// archive unreadable.
	packArchiveFormat      = "drive9.pack.v1"
	packManifestEntryName  = ".drive9-pack-manifest.json"
	packChecksumEntryName  = ".drive9-pack-checksums.json"
	packArchiveEntryPrefix = "entries/"
	defaultPackRoot        = "/.drive9/packs"

	// packFormatVersion is the version this binary writes. Version 2 adds the
	// trailing checksum entry, which lets an unpack verify file count and
	// content before it installs anything. Version 1 archives (and archives
	// written before the version field existed, which decode as 0) still
	// unpack, they are only not checksum-verified.
	packFormatVersion = 2
	// packMinFormatVersion is the oldest version this binary can read.
	packMinFormatVersion = 1
	// maxPackChecksumBytes bounds the trailing checksum entry a reader will
	// decode. It is archive-controlled, so it must not be unbounded; 100000
	// entries need about 10 MiB, and this leaves headroom without letting a
	// hostile archive allocate an arbitrary map.
	maxPackChecksumBytes = 64 << 20
)

type packManifest struct {
	Format       string              `json:"format"`
	Version      int                 `json:"version"`
	CreatedAt    time.Time           `json:"created_at"`
	Profile      string              `json:"profile,omitempty"`
	RemoteRoot   string              `json:"remote_root,omitempty"`
	Paths        []string            `json:"paths"`
	ReplacePaths []string            `json:"replace_paths,omitempty"`
	Entries      []packManifestEntry `json:"entries"`
}

type packManifestEntry struct {
	Path       string `json:"path"`
	RemotePath string `json:"remote_path,omitempty"`
	Type       string `json:"type"`
	Mode       uint32 `json:"mode,omitempty"`
	Size       int64  `json:"size,omitempty"`
	Linkname   string `json:"linkname,omitempty"`
	ModTime    int64  `json:"mtime,omitempty"`
}

// packChecksums is the trailing archive entry written by format version 2 and
// newer: the size and SHA-256 of every regular file entry, keyed by the
// manifest path so a reader can verify the staged tree before installing it.
type packChecksums struct {
	Format  string                  `json:"format"`
	Version int                     `json:"version"`
	Entries map[string]packChecksum `json:"entries"`
}

type packChecksum struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

type packOptions struct {
	LocalRoot            string
	RemoteRoot           string
	LocalPrefix          string
	Profile              string
	Paths                []string
	ProfilePackPaths     []string
	SkipMissing          bool
	PreviousReplacePaths []string
}

type unpackOptions struct {
	LocalRoot string
	Replace   bool
}

type packSource struct {
	ArchivePath string
	RemotePath  string
	LocalPath   string
}

type packItem struct {
	ArchivePath string
	RemotePath  string
	LocalPath   string
	Info        fs.FileInfo
	Linkname    string
	Type        string
}

type mountedPackTarget struct {
	LayerID       string
	LayerReadOnly bool
	Server        string
	MountPoint    string
	MountRel      string
	RemoteRoot    string
	Profile       string
	LocalRoot     string
	PackPaths     []string
}

func (target mountedPackTarget) viewClient(c *client.Client) (*client.Client, error) {
	if target.LayerID == "" {
		if c.ViewBinding().LayerID != "" {
			return nil, fmt.Errorf("selected mount and client refer to different views")
		}
		return c, nil
	}
	if c == nil || strings.TrimRight(c.BaseURL(), "/") != strings.TrimRight(target.Server, "/") {
		return nil, fmt.Errorf("selected layer mount and client refer to different servers")
	}
	if current := c.ViewBinding().LayerID; current != "" {
		if current != target.LayerID {
			return nil, fmt.Errorf("selected mount and client refer to different layers")
		}
		return c, nil
	}
	return c.WithView(client.ViewBinding{LayerID: target.LayerID})
}

// PackCommand is the top-level `drive9 pack` entry point.
func PackCommand(args []string) error {
	return Pack(NewFromEnvWithWarm(), args)
}

// UnpackCommand is the top-level `drive9 unpack` entry point.
func UnpackCommand(args []string) error {
	return Unpack(NewFromEnv(), args)
}

// Pack writes a tar.gz snapshot of selected local overlay paths
// to a Drive9 remote file.
func Pack(c *client.Client, args []string) error {
	fs := flag.NewFlagSet("pack", flag.ContinueOnError)
	localRoot := fs.String("local-root", "", "profile local overlay root")
	remoteRoot := fs.String("remote-root", "/", "remote root used to resolve relative pack paths")
	profile := fs.String("profile", "", "profile defaults to use when no paths are provided (coding-agent)")
	mountTarget := fs.String("mount", "", "mounted path whose drive9 mount metadata provides local-root, remote-root, and profile")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: drive9 pack [flags] [remote-archive] [path...]\n\nflags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}

	archiveArg := ""
	paths := append([]string(nil), fs.Args()...)
	if fs.NArg() > 0 {
		if loc, err := Parse(fs.Arg(0)); err == nil && loc.Kind == KindDrive9 {
			archiveArg = fs.Arg(0)
			paths = append([]string(nil), fs.Args()[1:]...)
		}
	}
	localPrefix := ""

	if strings.TrimSpace(*mountTarget) != "" {
		resolved, err := resolveMountedPackTarget(*mountTarget)
		if err != nil {
			return err
		}
		if resolved.LayerReadOnly {
			return fmt.Errorf("drive9 pack: selected layer mount is read-only")
		}
		c, err = resolved.viewClient(c)
		if err != nil {
			return err
		}
		if resolved.LayerID != "" && c.ViewBinding().Fence == 0 {
			return fmt.Errorf("drive9 pack: writing through a mounted Layer requires the worker's active fence. Use drive9 umount --pack to archive the overlay")
		}
		if strings.TrimSpace(*localRoot) == "" {
			*localRoot = resolved.LocalRoot
		}
		if !flagProvided(fs, "remote-root") {
			*remoteRoot = resolved.RemoteRoot
		}
		if strings.TrimSpace(*profile) == "" {
			*profile = resolved.Profile
		}
		profilePackPaths := append([]string(nil), resolved.PackPaths...)
		if flagProvided(fs, "profile") {
			profileCfg, err := loadProfileConfig(*profile)
			if err != nil {
				return err
			}
			*profile = profileCfg.Name
			profilePackPaths = append([]string(nil), profileCfg.PackPaths...)
		}
		localPrefix = filepath.ToSlash(resolved.MountRel)
		if localPrefix == "." {
			localPrefix = ""
		}
		archiveClient, archivePath, err := clientForPackArchiveArg(c, archiveArg, *remoteRoot, *profile)
		if err != nil {
			return err
		}
		return packRemoteArchive(context.Background(), archiveClient, archivePath, packOptions{
			LocalRoot:        *localRoot,
			RemoteRoot:       *remoteRoot,
			LocalPrefix:      localPrefix,
			Profile:          *profile,
			Paths:            paths,
			ProfilePackPaths: profilePackPaths,
		})
	}

	profileCfg, err := loadProfileConfig(*profile)
	if err != nil {
		return err
	}
	*profile = profileCfg.Name
	archiveClient, archivePath, err := clientForPackArchiveArg(c, archiveArg, *remoteRoot, *profile)
	if err != nil {
		return err
	}
	return packRemoteArchive(context.Background(), archiveClient, archivePath, packOptions{
		LocalRoot:        *localRoot,
		RemoteRoot:       *remoteRoot,
		LocalPrefix:      localPrefix,
		Profile:          *profile,
		Paths:            paths,
		ProfilePackPaths: profileCfg.PackPaths,
	})
}

// Unpack restores a Drive9 pack archive into a local overlay.
func Unpack(c *client.Client, args []string) error {
	fs := flag.NewFlagSet("unpack", flag.ContinueOnError)
	localRoot := fs.String("local-root", "", "profile local overlay root")
	remoteRoot := fs.String("remote-root", "/", "remote root used to resolve the default profile pack archive")
	profile := fs.String("profile", "", "profile defaults to use when no archive is provided (coding-agent)")
	mountTarget := fs.String("mount", "", "mounted path whose drive9 mount metadata provides local-root")
	noReplace := fs.Bool("no-replace", false, "do not remove archived root paths before extracting")
	fs.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: drive9 unpack [flags] [remote-archive]\n\nflags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 1 {
		fs.Usage()
		return fmt.Errorf("usage: drive9 unpack [flags] [remote-archive]")
	}
	if strings.TrimSpace(*mountTarget) != "" {
		resolved, err := resolveMountedPackTarget(*mountTarget)
		if err != nil {
			return err
		}
		c, err = resolved.viewClient(c)
		if err != nil {
			return err
		}
		if strings.TrimSpace(*localRoot) == "" {
			*localRoot = resolved.LocalRoot
		}
		if !flagProvided(fs, "remote-root") {
			*remoteRoot = resolved.RemoteRoot
		}
		if strings.TrimSpace(*profile) == "" {
			*profile = resolved.Profile
		}
	}

	archiveArg := ""
	if fs.NArg() == 1 {
		archiveArg = fs.Arg(0)
	}
	if strings.TrimSpace(*profile) == "" {
		profileCfg, err := loadProfileConfig(*profile)
		if err != nil {
			return err
		}
		*profile = profileCfg.Name
	}
	archiveClient, archivePath, err := clientForPackArchiveArg(c, archiveArg, *remoteRoot, *profile)
	if err != nil {
		return err
	}
	return unpackRemoteArchive(context.Background(), archiveClient, archivePath, unpackOptions{
		LocalRoot: *localRoot,
		Replace:   !*noReplace,
	})
}

func packRemoteArchive(ctx context.Context, c *client.Client, archivePath string, opts packOptions) error {
	if c == nil {
		return fmt.Errorf("drive9 pack: client is required")
	}
	if strings.HasSuffix(archivePath, "/") {
		return fmt.Errorf("drive9 pack: remote archive path must be a file, got %q", archivePath)
	}
	previousReplacePaths, err := readExistingPackReplacePaths(ctx, c, archivePath, opts)
	if err != nil {
		return err
	}
	opts.PreviousReplacePaths = previousReplacePaths
	tmp, err := os.CreateTemp("", "drive9-pack-*.tar.gz")
	if err != nil {
		return fmt.Errorf("create temporary pack archive: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	manifest, err := writePackArchive(ctx, tmp, opts)
	if closeErr := tmp.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}

	f, err := os.Open(tmpPath)
	if err != nil {
		return fmt.Errorf("open temporary pack archive: %w", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat temporary pack archive: %w", err)
	}
	summary, err := c.WriteStreamWithSummary(ctx, archivePath, f, info.Size(), printProgress, client.WithTags(packArchiveTags(opts.Profile)))
	if err != nil {
		return err
	}
	emitUploadSummary(ctx, summary, tmpPath)
	fmt.Fprintf(os.Stderr, "drive9: packed %d paths (%d entries, %s) to :%s\n",
		len(manifest.Paths), len(manifest.Entries), humanizePackBytes(info.Size()), archivePath)
	return nil
}

func unpackRemoteArchiveIfExists(ctx context.Context, c *client.Client, archivePath string, opts unpackOptions) (bool, error) {
	err := unpackRemoteArchive(ctx, c, archivePath, opts)
	if err != nil {
		if client.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func unpackRemoteArchive(ctx context.Context, c *client.Client, archivePath string, opts unpackOptions) error {
	if c == nil {
		return fmt.Errorf("drive9 unpack: client is required")
	}
	rc, err := c.ReadStream(ctx, archivePath)
	if err != nil {
		return err
	}
	defer func() { _ = rc.Close() }()
	manifest, err := extractPackArchive(ctx, rc, opts)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "drive9: unpacked %d paths (%d entries) from :%s\n",
		len(manifest.Paths), len(manifest.Entries), archivePath)
	return nil
}

func readExistingPackReplacePaths(ctx context.Context, c *client.Client, archivePath string, opts packOptions) ([]string, error) {
	if strings.TrimSpace(opts.Profile) == noneMountProfile || len(opts.ProfilePackPaths) == 0 {
		return nil, nil
	}
	rc, err := c.ReadStream(ctx, archivePath)
	if err != nil {
		if client.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read existing pack archive :%s: %w", archivePath, err)
	}
	defer func() { _ = rc.Close() }()
	manifest, err := readPackArchiveManifest(ctx, rc)
	if err != nil {
		return nil, fmt.Errorf("read existing pack manifest :%s: %w", archivePath, err)
	}
	return manifestReplacePaths(*manifest), nil
}

// validatePackFormatVersion accepts every version this binary can read and
// rejects the rest with an actionable message. Version 0 means the archive
// predates the version field, which is version 1 by definition.
func validatePackFormatVersion(version int) (int, error) {
	switch {
	case version == 0:
		return packMinFormatVersion, nil
	case version >= packMinFormatVersion && version <= packFormatVersion:
		return version, nil
	case version > packFormatVersion:
		return 0, fmt.Errorf(
			"unsupported pack archive version %d: this drive9 reads versions %d through %d, so upgrade drive9 before unpacking this archive",
			version, packMinFormatVersion, packFormatVersion)
	default:
		return 0, fmt.Errorf("invalid pack archive version %d", version)
	}
}

func readPackArchiveManifest(ctx context.Context, r io.Reader) (*packManifest, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("open pack gzip stream: %w", err)
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	hdr, err := tr.Next()
	if errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("invalid pack archive: missing %s", packManifestEntryName)
	}
	if err != nil {
		return nil, fmt.Errorf("read pack manifest entry: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if hdr.Name != packManifestEntryName {
		return nil, fmt.Errorf("invalid pack archive: missing leading %s", packManifestEntryName)
	}
	var manifest packManifest
	if err := json.NewDecoder(tr).Decode(&manifest); err != nil {
		return nil, fmt.Errorf("decode pack manifest: %w", err)
	}
	if manifest.Format != packArchiveFormat {
		return nil, fmt.Errorf("unsupported pack format %q", manifest.Format)
	}
	version, err := validatePackFormatVersion(manifest.Version)
	if err != nil {
		return nil, err
	}
	manifest.Version = version
	return &manifest, nil
}

func packArchiveTags(profile string) map[string]string {
	tags := map[string]string{"drive9.pack.format": packArchiveFormat}
	if profile = strings.TrimSpace(profile); profile != "" {
		tags["drive9.pack.profile"] = profile
	}
	return tags
}

func writePackArchive(ctx context.Context, w io.Writer, opts packOptions) (*packManifest, error) {
	if strings.TrimSpace(opts.LocalRoot) == "" {
		return nil, fmt.Errorf("drive9 pack: --local-root is required")
	}
	if !filepath.IsAbs(opts.LocalRoot) {
		return nil, fmt.Errorf("drive9 pack: --local-root must be an absolute path")
	}
	if len(opts.Paths) == 0 && len(opts.ProfilePackPaths) == 0 {
		return nil, fmt.Errorf("drive9 pack: path arguments are required unless the profile config has [pack] paths")
	}
	remoteRoot, err := mountpath.NormalizeRoot(strings.TrimSpace(opts.RemoteRoot))
	if err != nil {
		return nil, fmt.Errorf("drive9 pack: %w", err)
	}
	opts.RemoteRoot = remoteRoot
	sources, err := resolvePackSources(opts)
	if err != nil {
		return nil, err
	}
	items, err := collectPackItems(ctx, sources)
	if err != nil {
		return nil, err
	}
	paths := packSourcePaths(sources)
	manifest := packManifest{
		Format:       packArchiveFormat,
		Version:      packFormatVersion,
		CreatedAt:    time.Now().UTC(),
		Profile:      strings.TrimSpace(opts.Profile),
		RemoteRoot:   remoteRoot,
		Paths:        paths,
		ReplacePaths: packReplacePaths(opts, paths),
		Entries:      packManifestEntries(items),
	}

	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	if err := writePackManifest(tw, manifest); err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return nil, err
	}
	sums := make(map[string]packChecksum, len(items))
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return nil, err
		}
		sum, err := writePackItem(tw, item)
		if err != nil {
			_ = tw.Close()
			_ = gz.Close()
			return nil, err
		}
		if sum.SHA256 != "" {
			sums[item.ArchivePath] = sum
		}
	}
	if err := writePackChecksums(tw, packChecksums{
		Format:  packArchiveFormat,
		Version: packFormatVersion,
		Entries: sums,
	}); err != nil {
		_ = tw.Close()
		_ = gz.Close()
		return nil, err
	}
	if err := tw.Close(); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return &manifest, nil
}

func extractPackArchive(ctx context.Context, r io.Reader, opts unpackOptions) (*packManifest, error) {
	if strings.TrimSpace(opts.LocalRoot) == "" {
		return nil, fmt.Errorf("drive9 unpack: --local-root is required")
	}
	if !filepath.IsAbs(opts.LocalRoot) {
		return nil, fmt.Errorf("drive9 unpack: --local-root must be an absolute path")
	}
	localParent := filepath.Dir(filepath.Clean(opts.LocalRoot))
	if err := os.MkdirAll(localParent, 0o755); err != nil {
		return nil, fmt.Errorf("prepare local root parent: %w", err)
	}
	stageRoot, err := os.MkdirTemp(localParent, ".drive9-unpack-")
	if err != nil {
		return nil, fmt.Errorf("create staged unpack root: %w", err)
	}
	defer func() { _ = os.RemoveAll(stageRoot) }()
	if err := os.MkdirAll(filepath.Join(stageRoot, "overlay"), 0o755); err != nil {
		return nil, fmt.Errorf("prepare staged overlay root: %w", err)
	}

	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("open pack gzip stream: %w", err)
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	manifest := packManifest{Format: packArchiveFormat, Version: packMinFormatVersion}
	var sums *packChecksums
	sawManifest := false
	var dirTimes []packDirTime
	var stagedModes []packStagedMode
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read pack entry: %w", err)
		}
		if hdr.Name == packManifestEntryName {
			if sawManifest {
				return nil, fmt.Errorf("invalid pack archive: duplicate %s", packManifestEntryName)
			}
			sawManifest = true
			if err := json.NewDecoder(tr).Decode(&manifest); err != nil {
				return nil, fmt.Errorf("decode pack manifest: %w", err)
			}
			if manifest.Format != packArchiveFormat {
				return nil, fmt.Errorf("unsupported pack format %q", manifest.Format)
			}
			version, err := validatePackFormatVersion(manifest.Version)
			if err != nil {
				return nil, err
			}
			manifest.Version = version
			continue
		}
		if hdr.Name == packChecksumEntryName {
			if !sawManifest {
				return nil, fmt.Errorf("invalid pack archive: %s must follow the manifest", packChecksumEntryName)
			}
			if sums != nil {
				return nil, fmt.Errorf("invalid pack archive: duplicate %s", packChecksumEntryName)
			}
			decoded := packChecksums{}
			if err := json.NewDecoder(io.LimitReader(tr, maxPackChecksumBytes)).Decode(&decoded); err != nil {
				return nil, fmt.Errorf("decode pack checksums: %w", err)
			}
			sums = &decoded
			continue
		}
		if !sawManifest {
			return nil, fmt.Errorf("invalid pack archive: missing leading %s", packManifestEntryName)
		}
		if err := extractPackEntry(stageRoot, hdr, tr, &dirTimes, &stagedModes); err != nil {
			return nil, err
		}
	}
	if !sawManifest {
		return nil, fmt.Errorf("invalid pack archive: missing %s", packManifestEntryName)
	}
	if manifest.Version >= 2 {
		if err := verifyPackChecksums(stageRoot, &manifest, sums); err != nil {
			return nil, err
		}
	}
	for _, staged := range stagedModes {
		// Verification already read the staged bytes; discard the readability
		// this staging added so the installed file keeps its declared mode.
		if err := os.Chmod(staged.Path, staged.Mode); err != nil {
			return nil, fmt.Errorf("restore unpack mode %s: %w", staged.Path, err)
		}
	}
	for i := len(dirTimes) - 1; i >= 0; i-- {
		_ = os.Chtimes(dirTimes[i].Path, dirTimes[i].ModTime, dirTimes[i].ModTime)
	}
	// Per-entry checks are lexical; a link graph can still compose into an escape
	// ("a -> s/../outside" with "s -> .." cleans to overlay/outside but resolves
	// one level above the overlay once "s" is followed). Validate the whole staged
	// tree with the links materialized before anything is installed.
	if err := validatePackSymlinkGraph(filepath.Join(stageRoot, "overlay")); err != nil {
		return nil, err
	}
	installed := &packInstallRecord{}
	installErr := installStagedPack(opts.LocalRoot, stageRoot, manifest, opts.Replace, installed)
	// Validate the overlay that actually remains, not the staged tree and not
	// just this archive's own links. Three cases need it: an archive link can
	// compose with a link the destination already keeps; an archive entry can
	// change the meaning of a retained link the archive never names (replacing
	// a directory with "s -> .." turns a retained "a -> s/../outside" into an
	// escape); and a failed installation has already written part of the
	// archive. The audit removes every offending link it owns, so a rejected
	// unpack never leaves a live escape behind, and it leaves unrelated local
	// links alone.
	offenders, sweepErr := auditPackLinks(filepath.Join(opts.LocalRoot, "overlay"), installed.written)
	if err := errors.Join(installErr, sweepErr, escapingPackLinksError(offenders)); err != nil {
		return nil, err
	}
	return &manifest, nil
}

func writePackManifest(tw *tar.Writer, manifest packManifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	hdr := &tar.Header{
		Name:    packManifestEntryName,
		Mode:    0o644,
		Size:    int64(len(data)),
		ModTime: manifest.CreatedAt,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err = tw.Write(data)
	return err
}

// writePackItem appends one entry and returns its content checksum for regular
// files. Non-file entries return the zero checksum.
func writePackItem(tw *tar.Writer, item packItem) (packChecksum, error) {
	hdr, err := tar.FileInfoHeader(item.Info, item.Linkname)
	if err != nil {
		return packChecksum{}, fmt.Errorf("pack header %s: %w", item.ArchivePath, err)
	}
	hdr.Name = packArchiveEntryPrefix + strings.TrimPrefix(item.ArchivePath, "/")
	if item.Type == "file" {
		hdr.Size = item.Info.Size()
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return packChecksum{}, fmt.Errorf("write pack header %s: %w", item.ArchivePath, err)
	}
	if item.Type != "file" {
		return packChecksum{}, nil
	}
	f, err := os.Open(item.LocalPath)
	if err != nil {
		return packChecksum{}, fmt.Errorf("open pack source %s: %w", item.LocalPath, err)
	}
	defer func() { _ = f.Close() }()
	// The archive header already promised the walked size and mtime. A file that
	// changed in between can keep its byte count, so compare the identity the
	// walk recorded with the file actually being read.
	opened, err := f.Stat()
	if err != nil {
		return packChecksum{}, fmt.Errorf("stat pack source %s: %w", item.LocalPath, err)
	}
	if !opened.Mode().IsRegular() {
		return packChecksum{}, fmt.Errorf("pack content %s changed while packing: walked a regular file, opened %s", item.ArchivePath, opened.Mode().Type())
	}
	if !os.SameFile(item.Info, opened) {
		return packChecksum{}, fmt.Errorf("pack content %s changed while packing: the path now names a different file", item.ArchivePath)
	}
	if opened.Size() != item.Info.Size() || !opened.ModTime().Equal(item.Info.ModTime()) {
		return packChecksum{}, fmt.Errorf("pack content %s changed while packing: walked %d bytes at %s, opened %d bytes at %s",
			item.ArchivePath, item.Info.Size(), item.Info.ModTime().UTC().Format(time.RFC3339Nano),
			opened.Size(), opened.ModTime().UTC().Format(time.RFC3339Nano))
	}
	sum := sha256.New()
	written, err := io.Copy(io.MultiWriter(tw, sum), f)
	if err != nil {
		return packChecksum{}, fmt.Errorf("write pack content %s: %w", item.ArchivePath, err)
	}
	if written != item.Info.Size() {
		// The archive header already promised item.Info.Size() bytes; a file that
		// changed between the walk and the read would otherwise produce a
		// truncated but checksum-consistent entry.
		return packChecksum{}, fmt.Errorf("pack content %s changed while packing: read %d bytes, expected %d", item.ArchivePath, written, item.Info.Size())
	}
	return packChecksum{SHA256: hex.EncodeToString(sum.Sum(nil)), Size: written}, nil
}

func writePackChecksums(tw *tar.Writer, sums packChecksums) error {
	data, err := json.MarshalIndent(sums, "", "  ")
	if err != nil {
		return fmt.Errorf("encode pack checksums: %w", err)
	}
	data = append(data, '\n')
	if int64(len(data)) > maxPackChecksumBytes {
		return fmt.Errorf("pack checksum metadata is %d bytes, over the %d-byte limit this format can read; split the pack into smaller roots", len(data), maxPackChecksumBytes)
	}
	hdr := &tar.Header{
		Name:    packChecksumEntryName,
		Mode:    0o644,
		Size:    int64(len(data)),
		ModTime: time.Now().UTC(),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return fmt.Errorf("write pack checksum header: %w", err)
	}
	if _, err := tw.Write(data); err != nil {
		return fmt.Errorf("write pack checksums: %w", err)
	}
	return nil
}

func resolvePackSources(opts packOptions) ([]packSource, error) {
	var out []packSource
	if len(opts.ProfilePackPaths) > 0 {
		sources, err := resolveProfilePackSources(opts)
		if err != nil {
			return nil, err
		}
		out = append(out, sources...)
	}
	if len(opts.Paths) > 0 {
		sources, err := resolveExplicitPackSources(opts, opts.Paths, false)
		if err != nil {
			return nil, err
		}
		out = append(out, sources...)
	}
	return normalizePackSources(out), nil
}

func resolveExplicitPackSources(opts packOptions, paths []string, skipMissing bool) ([]packSource, error) {
	out := make([]packSource, 0, len(opts.Paths))
	for _, raw := range paths {
		archivePath, remotePath, err := resolvePackPath(opts.RemoteRoot, opts.LocalPrefix, raw)
		if err != nil {
			return nil, err
		}
		localPath, err := overlayPathForArchivePath(opts.LocalRoot, archivePath)
		if err != nil {
			return nil, err
		}
		if _, err := os.Lstat(localPath); err != nil {
			if (opts.SkipMissing || skipMissing) && errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat pack path %s (%s): %w", remotePath, localPath, err)
		}
		out = append(out, packSource{ArchivePath: archivePath, RemotePath: remotePath, LocalPath: localPath})
	}
	return normalizePackSources(out), nil
}

func resolveProfilePackSources(opts packOptions) ([]packSource, error) {
	if len(opts.ProfilePackPaths) == 0 {
		return nil, nil
	}
	names, explicit, allLocal := splitProfilePackPaths(opts.ProfilePackPaths)
	var out []packSource
	if allLocal {
		sources, err := discoverAllLocalPackSources(opts.LocalRoot, opts.RemoteRoot, opts.LocalPrefix)
		if err != nil {
			return nil, err
		}
		out = append(out, sources...)
	}
	if len(names) > 0 {
		sources, err := discoverNamedPackSources(opts.LocalRoot, opts.RemoteRoot, opts.LocalPrefix, names)
		if err != nil {
			return nil, err
		}
		out = append(out, sources...)
	}
	if len(explicit) > 0 {
		sources, err := resolveExplicitPackSources(opts, explicit, true)
		if err != nil {
			return nil, err
		}
		out = append(out, sources...)
	}
	return normalizePackSources(out), nil
}

func splitProfilePackPaths(paths []string) (names []string, explicit []string, allLocal bool) {
	seenNames := map[string]struct{}{}
	for _, raw := range paths {
		if profilePackAllLocal(raw) {
			allLocal = true
			continue
		}
		if name, ok := profilePackRootName(raw); ok {
			if _, seen := seenNames[name]; !seen {
				seenNames[name] = struct{}{}
				names = append(names, name)
			}
			continue
		}
		if strings.TrimSpace(raw) != "" {
			explicit = append(explicit, raw)
		}
	}
	sort.Strings(names)
	return names, explicit, allLocal
}

func profilePackAllLocal(raw string) bool {
	value := strings.TrimSpace(raw)
	value = strings.TrimSuffix(value, "/")
	return value == "" || value == "."
}

func profilePackRootName(raw string) (string, bool) {
	value := strings.TrimSpace(raw)
	value = strings.TrimSuffix(value, "/")
	if value == "" || value == "." || value == ".." {
		return "", false
	}
	if strings.ContainsAny(value, `/\*?[`) {
		return "", false
	}
	return value, true
}

func discoverAllLocalPackSources(localRoot, remoteRoot string, localPrefix string) ([]packSource, error) {
	prefixPath, err := canonicalArchivePath(localPrefix)
	if err != nil {
		return nil, err
	}
	root, err := overlayPathForArchivePath(localRoot, prefixPath)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat profile pack root %s: %w", root, err)
	}
	if !info.IsDir() {
		remotePath := mountpath.ToRemote(remoteRoot, prefixPath)
		return []packSource{{ArchivePath: prefixPath, RemotePath: remotePath, LocalPath: root}}, nil
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("read profile pack root %s: %w", root, err)
	}
	out := make([]packSource, 0, len(entries))
	for _, entry := range entries {
		localPath := filepath.Join(root, entry.Name())
		archivePath, err := archivePathForOverlay(localRoot, localPath)
		if err != nil {
			return nil, err
		}
		remotePath := mountpath.ToRemote(remoteRoot, archivePath)
		out = append(out, packSource{ArchivePath: archivePath, RemotePath: remotePath, LocalPath: localPath})
	}
	return normalizePackSources(out), nil
}

func discoverNamedPackSources(localRoot, remoteRoot string, localPrefix string, packNames []string) ([]packSource, error) {
	prefixPath, err := canonicalArchivePath(localPrefix)
	if err != nil {
		return nil, err
	}
	root, err := overlayPathForArchivePath(localRoot, prefixPath)
	if err != nil {
		return nil, err
	}
	if _, err := os.Lstat(root); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat profile pack root %s: %w", root, err)
	}
	names := map[string]struct{}{}
	for _, name := range packNames {
		names[name] = struct{}{}
	}
	var out []packSource
	err = filepath.WalkDir(root, func(localPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if localPath == root {
			return nil
		}
		if _, ok := names[d.Name()]; !ok {
			return nil
		}
		archivePath, err := archivePathForOverlay(localRoot, localPath)
		if err != nil {
			return err
		}
		remotePath := mountpath.ToRemote(remoteRoot, archivePath)
		out = append(out, packSource{ArchivePath: archivePath, RemotePath: remotePath, LocalPath: localPath})
		if d.IsDir() {
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("discover profile pack paths: %w", err)
	}
	return normalizePackSources(out), nil
}

func normalizePackSources(in []packSource) []packSource {
	sort.Slice(in, func(i, j int) bool {
		if len(in[i].ArchivePath) == len(in[j].ArchivePath) {
			return in[i].ArchivePath < in[j].ArchivePath
		}
		return len(in[i].ArchivePath) < len(in[j].ArchivePath)
	})
	out := make([]packSource, 0, len(in))
	seen := map[string]struct{}{}
	for _, source := range in {
		if _, ok := seen[source.ArchivePath]; ok {
			continue
		}
		skip := false
		for _, existing := range out {
			if source.ArchivePath != existing.ArchivePath && strings.HasPrefix(source.ArchivePath, strings.TrimSuffix(existing.ArchivePath, "/")+"/") {
				skip = true
				break
			}
		}
		if skip {
			continue
		}
		seen[source.ArchivePath] = struct{}{}
		out = append(out, source)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ArchivePath < out[j].ArchivePath })
	return out
}

func collectPackItems(ctx context.Context, sources []packSource) ([]packItem, error) {
	var items []packItem
	seen := map[string]struct{}{}
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		info, err := os.Lstat(source.LocalPath)
		if err != nil {
			return nil, fmt.Errorf("stat pack source %s: %w", source.LocalPath, err)
		}
		if !info.IsDir() {
			item, err := newPackItem(source.ArchivePath, source.RemotePath, source.LocalPath, info)
			if err != nil {
				return nil, err
			}
			if _, ok := seen[item.ArchivePath]; !ok {
				items = append(items, item)
				seen[item.ArchivePath] = struct{}{}
			}
			continue
		}
		err = filepath.WalkDir(source.LocalPath, func(localPath string, d fs.DirEntry, walkErr error) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(source.LocalPath, localPath)
			if err != nil {
				return err
			}
			archivePath := source.ArchivePath
			if rel != "." {
				archivePath = path.Join(source.ArchivePath, filepath.ToSlash(rel))
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			remotePath := mountpath.ToRemote(source.RemotePath, strings.TrimPrefix(strings.TrimPrefix(archivePath, source.ArchivePath), "/"))
			if archivePath == source.ArchivePath {
				remotePath = source.RemotePath
			}
			item, err := newPackItem(archivePath, remotePath, localPath, info)
			if err != nil {
				return err
			}
			if _, ok := seen[item.ArchivePath]; ok {
				return nil
			}
			items = append(items, item)
			seen[item.ArchivePath] = struct{}{}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk pack source %s: %w", source.LocalPath, err)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if strings.Count(items[i].ArchivePath, "/") == strings.Count(items[j].ArchivePath, "/") {
			return items[i].ArchivePath < items[j].ArchivePath
		}
		return strings.Count(items[i].ArchivePath, "/") < strings.Count(items[j].ArchivePath, "/")
	})
	return items, nil
}

func newPackItem(archivePath, remotePath, localPath string, info fs.FileInfo) (packItem, error) {
	item := packItem{ArchivePath: archivePath, RemotePath: remotePath, LocalPath: localPath, Info: info}
	switch {
	case info.IsDir():
		item.Type = "dir"
	case info.Mode()&os.ModeSymlink != 0:
		linkname, err := os.Readlink(localPath)
		if err != nil {
			return packItem{}, fmt.Errorf("read symlink %s: %w", localPath, err)
		}
		item.Type = "symlink"
		item.Linkname = linkname
	case info.Mode().IsRegular():
		item.Type = "file"
	default:
		return packItem{}, fmt.Errorf("unsupported pack source type %s (%s)", localPath, info.Mode())
	}
	return item, nil
}

func packSourcePaths(sources []packSource) []string {
	out := make([]string, len(sources))
	for i, source := range sources {
		out[i] = source.ArchivePath
	}
	return out
}

func packReplacePaths(opts packOptions, paths []string) []string {
	if strings.TrimSpace(opts.Profile) == noneMountProfile {
		return nil
	}
	packNames, explicitPaths, allLocal := splitProfilePackPaths(opts.ProfilePackPaths)
	explicitPaths = append(explicitPaths, opts.Paths...)
	parents := map[string]struct{}{}
	for _, archivePath := range paths {
		parents[path.Dir(archivePath)] = struct{}{}
	}
	if len(parents) == 0 {
		prefix, err := canonicalArchivePath(opts.LocalPrefix)
		if err == nil && prefix != "/" {
			parents[prefix] = struct{}{}
		}
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(opts.PreviousReplacePaths)+len(explicitPaths)+len(parents)*len(packNames))
	for _, archivePath := range opts.PreviousReplacePaths {
		archivePath, err := canonicalArchivePath(archivePath)
		if err != nil || archivePath == "/" {
			continue
		}
		if _, ok := seen[archivePath]; ok {
			continue
		}
		seen[archivePath] = struct{}{}
		out = append(out, archivePath)
	}
	if allLocal {
		for _, archivePath := range paths {
			archivePath, err := canonicalArchivePath(archivePath)
			if err != nil || archivePath == "/" {
				continue
			}
			if _, ok := seen[archivePath]; ok {
				continue
			}
			seen[archivePath] = struct{}{}
			out = append(out, archivePath)
		}
	}
	for _, raw := range explicitPaths {
		archivePath, _, err := resolvePackPath(opts.RemoteRoot, opts.LocalPrefix, raw)
		if err != nil || archivePath == "/" {
			continue
		}
		if _, ok := seen[archivePath]; ok {
			continue
		}
		seen[archivePath] = struct{}{}
		out = append(out, archivePath)
	}
	for parent := range parents {
		for _, name := range packNames {
			archivePath := path.Join(parent, name)
			if !strings.HasPrefix(archivePath, "/") {
				archivePath = "/" + archivePath
			}
			if _, ok := seen[archivePath]; ok {
				continue
			}
			seen[archivePath] = struct{}{}
			out = append(out, archivePath)
		}
	}
	sort.Strings(out)
	return out
}

func packManifestEntries(items []packItem) []packManifestEntry {
	out := make([]packManifestEntry, len(items))
	for i, item := range items {
		mode := uint32(item.Info.Mode().Perm())
		if item.Type == "symlink" {
			mode = 0o777
		}
		out[i] = packManifestEntry{
			Path:       item.ArchivePath,
			RemotePath: item.RemotePath,
			Type:       item.Type,
			Mode:       mode,
			Size:       item.Info.Size(),
			Linkname:   item.Linkname,
			ModTime:    item.Info.ModTime().Unix(),
		}
	}
	return out
}

func resolvePackPath(remoteRoot, localPrefix, raw string) (archivePath, remotePath string, err error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", "", fmt.Errorf("drive9 pack: empty pack path")
	}
	prefix, err := canonicalArchivePath(localPrefix)
	if err != nil {
		return "", "", err
	}
	if strings.HasPrefix(raw, "/") {
		// Absolute paths that fall under the mounted remote root are treated
		// as Drive9 remote paths. Other absolute slash paths are treated as
		// mount-local paths, which is useful when the remote root is non-root.
		if local, ok := mountpath.ToLocal(remoteRoot, raw); ok {
			archivePath, err = canonicalArchivePath(local)
			if err != nil {
				return "", "", err
			}
			remotePath, err = pathutil.Canonicalize(raw)
			if err != nil {
				return "", "", err
			}
			return archivePath, remotePath, nil
		}
		archivePath, err = canonicalArchivePath(raw)
		if err != nil {
			return "", "", err
		}
		remotePath, err = pathutil.Canonicalize(mountpath.ToRemote(remoteRoot, archivePath))
		if err != nil {
			return "", "", err
		}
		return archivePath, remotePath, nil
	}
	archivePath, err = joinArchivePath(prefix, raw)
	if err != nil {
		return "", "", err
	}
	remotePath, err = pathutil.Canonicalize(mountpath.ToRemote(remoteRoot, archivePath))
	if err != nil {
		return "", "", err
	}
	return archivePath, remotePath, nil
}

func overlayPathForArchivePath(localRoot, archivePath string) (string, error) {
	archivePath, err := canonicalArchivePath(archivePath)
	if err != nil {
		return "", err
	}
	rel := strings.TrimPrefix(archivePath, "/")
	root := filepath.Join(localRoot, "overlay")
	if rel == "" {
		return root, nil
	}
	return filepath.Join(root, filepath.FromSlash(rel)), nil
}

func archivePathForOverlay(localRoot, localPath string) (string, error) {
	root := filepath.Join(localRoot, "overlay")
	rel, err := filepath.Rel(root, localPath)
	if err != nil {
		return "", err
	}
	if rel == "." {
		return "/", nil
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("local path %s is outside overlay root %s", localPath, root)
	}
	return pathutil.Canonicalize("/" + filepath.ToSlash(rel))
}

func canonicalArchivePath(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || value == "." {
		return "/", nil
	}
	if !strings.HasPrefix(value, "/") {
		value = "/" + value
	}
	return pathutil.Canonicalize(value)
}

func joinArchivePath(base, rel string) (string, error) {
	base, err := canonicalArchivePath(base)
	if err != nil {
		return "", err
	}
	rel = strings.TrimSpace(rel)
	if rel == "" {
		return "", fmt.Errorf("drive9 pack: empty pack path")
	}
	if strings.Contains(rel, "\\") {
		return "", fmt.Errorf("drive9 pack: pack path contains backslash: %q", rel)
	}
	if strings.HasPrefix(rel, "/") {
		return canonicalArchivePath(rel)
	}
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("drive9 pack: invalid relative pack path %q", rel)
		}
	}
	if base == "/" {
		return canonicalArchivePath("/" + filepath.ToSlash(rel))
	}
	return canonicalArchivePath(strings.TrimSuffix(base, "/") + "/" + filepath.ToSlash(rel))
}

type packDirTime struct {
	Path    string
	ModTime time.Time
}

// packStagedMode is a regular file whose archive mode would keep the unpacker
// from reading it back. Verification reopens every staged file to hash it, so a
// file archived with mode 0o000 (or any mode a privileged packer could record)
// is staged owner-readable and given its declared mode back before installation.
type packStagedMode struct {
	Path string
	Mode fs.FileMode
}

// verifyPackChecksums compares the staged tree against the archive's trailing
// checksum entry before anything is installed. It walks what was actually
// extracted instead of trusting the manifest: an entry the manifest does not
// name is as much a corruption as a file whose bytes changed, and a manifest
// entry that never arrived must not pass because its checksum was never read.
func verifyPackChecksums(stageRoot string, manifest *packManifest, sums *packChecksums) error {
	if sums == nil {
		return fmt.Errorf("invalid pack archive: version %d archive is missing %s", manifest.Version, packChecksumEntryName)
	}
	if sums.Format != packArchiveFormat {
		return fmt.Errorf("unsupported pack checksum format %q", sums.Format)
	}
	if _, err := validatePackFormatVersion(sums.Version); err != nil {
		return err
	}
	if sums.Version != manifest.Version {
		return fmt.Errorf("invalid pack archive: checksum entry declares version %d but the manifest declares %d", sums.Version, manifest.Version)
	}
	overlay := filepath.Join(stageRoot, "overlay")
	staged := make(map[string]int64, len(sums.Entries))
	walkErr := filepath.WalkDir(overlay, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(overlay, path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		staged["/"+filepath.ToSlash(rel)] = info.Size()
		return nil
	})
	if walkErr != nil {
		return fmt.Errorf("scan staged pack tree: %w", walkErr)
	}
	// Both directions matter, and each is checked on its own: a manifest entry
	// that never arrived must not install a root missing a declared file, and a
	// file that arrived without a manifest entry must not be installed merely
	// because its checksum agrees with itself. installStagedPack moves whole
	// directory roots, so an undeclared child would otherwise ride along.
	declared := make(map[string]struct{}, len(manifest.Entries))
	for _, entry := range manifest.Entries {
		if entry.Type != "file" {
			continue
		}
		rel := strings.TrimSuffix(strings.TrimPrefix(entry.Path, "/"), "/")
		declared["/"+rel] = struct{}{}
		if _, ok := sums.Entries[entry.Path]; !ok {
			return fmt.Errorf("invalid pack archive: manifest declares %q but %s does not cover it", entry.Path, packChecksumEntryName)
		}
		size, ok := staged["/"+rel]
		if !ok {
			return fmt.Errorf("invalid pack archive: manifest declares %q but it was not extracted", entry.Path)
		}
		if size != entry.Size {
			return fmt.Errorf("pack content mismatch for %q: manifest declares %d bytes, staged copy is %d bytes", entry.Path, entry.Size, size)
		}
	}
	for path, size := range staged {
		if _, ok := declared[path]; !ok {
			return fmt.Errorf("invalid pack archive: staged file %q is not declared by the manifest", path)
		}
		want, ok := sums.Entries[path]
		if !ok {
			return fmt.Errorf("invalid pack archive: staged file %q is not covered by %s", path, packChecksumEntryName)
		}
		gotSum, gotSize, err := regularFileSHA256(filepath.Join(overlay, strings.TrimPrefix(path, "/")))
		if err != nil {
			return fmt.Errorf("checksum staged %q: %w", path, err)
		}
		if gotSize != want.Size || size != want.Size || gotSum != want.SHA256 {
			return fmt.Errorf(
				"pack content mismatch for %q: archive declares %d bytes sha256 %s, staged copy is %d bytes sha256 %s",
				path, want.Size, want.SHA256, gotSize, gotSum)
		}
	}
	for path := range sums.Entries {
		if _, ok := staged[path]; !ok {
			return fmt.Errorf("invalid pack archive: %q is declared with a checksum but was not extracted", path)
		}
	}
	return nil
}

// regularFileSHA256 hashes a staged file that WalkDir already classified as a
// regular file. Lstat re-checks the type so a link swapped in after the walk is
// reported instead of being followed out of the overlay.
func regularFileSHA256(path string) (string, int64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return "", 0, err
	}
	if !info.Mode().IsRegular() {
		return "", 0, fmt.Errorf("staged object is not a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	sum := sha256.New()
	n, err := io.Copy(sum, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(sum.Sum(nil)), n, nil
}

func extractPackEntry(localRoot string, hdr *tar.Header, r io.Reader, dirTimes *[]packDirTime, stagedModes *[]packStagedMode) error {
	rel, err := packEntryRel(hdr.Name)
	if err != nil {
		return err
	}
	target, err := safeOverlayTarget(localRoot, rel)
	if err != nil {
		return err
	}
	mode := fs.FileMode(hdr.Mode & 0o777)
	switch hdr.Typeflag {
	case tar.TypeDir:
		if err := ensureNoSymlinkPath(localRoot, target, true); err != nil {
			return err
		}
		if err := os.MkdirAll(target, mode); err != nil {
			return fmt.Errorf("mkdir unpack target %s: %w", target, err)
		}
		*dirTimes = append(*dirTimes, packDirTime{Path: target, ModTime: hdr.ModTime})
	case tar.TypeReg, 0:
		if err := ensureNoSymlinkPath(localRoot, filepath.Dir(target), true); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("mkdir unpack parent %s: %w", filepath.Dir(target), err)
		}
		if err := ensureNoSymlinkPath(localRoot, filepath.Dir(target), true); err != nil {
			return err
		}
		if err := os.RemoveAll(target); err != nil {
			return fmt.Errorf("replace unpack target %s: %w", target, err)
		}
		// Stage owner-readable even when the declared mode forbids it: checksum
		// verification hashes the staged copy, and the declared mode is restored
		// once verification has finished.
		stageMode := mode | 0o600
		f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, stageMode)
		if err != nil {
			return fmt.Errorf("create unpack target %s: %w", target, err)
		}
		if stageMode != mode {
			*stagedModes = append(*stagedModes, packStagedMode{Path: target, Mode: mode})
		}
		_, copyErr := io.Copy(f, r)
		closeErr := f.Close()
		if copyErr != nil {
			return fmt.Errorf("write unpack target %s: %w", target, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close unpack target %s: %w", target, closeErr)
		}
		_ = os.Chtimes(target, hdr.ModTime, hdr.ModTime)
	case tar.TypeSymlink:
		if err := validatePackSymlinkTarget(localRoot, target, hdr.Linkname); err != nil {
			return err
		}
		if err := ensureNoSymlinkPath(localRoot, filepath.Dir(target), true); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("mkdir unpack parent %s: %w", filepath.Dir(target), err)
		}
		if err := ensureNoSymlinkPath(localRoot, filepath.Dir(target), true); err != nil {
			return err
		}
		if err := os.RemoveAll(target); err != nil {
			return fmt.Errorf("replace unpack symlink %s: %w", target, err)
		}
		if err := os.Symlink(hdr.Linkname, target); err != nil {
			return fmt.Errorf("create unpack symlink %s: %w", target, err)
		}
	default:
		return fmt.Errorf("unsupported pack entry type %d for %s", hdr.Typeflag, hdr.Name)
	}
	return nil
}

// validatePackSymlinkTarget rejects a symlink whose target would leave the
// unpacked overlay. The target is resolved relative to the link's own directory,
// so an absolute target and a "../.." chain that climbs out of the overlay are
// both refused while a nested relative target stays available. The archive is
// tenant-writable input: materializing a link to /etc/passwd or to the user's
// home would hand that content to every later local tool that follows it.
func validatePackSymlinkTarget(localRoot, linkPath, linkname string) error {
	if linkname == "" || strings.ContainsRune(linkname, '\x00') || strings.Contains(linkname, "\\") {
		return fmt.Errorf("unsafe pack symlink target %q", linkname)
	}
	if filepath.IsAbs(linkname) {
		return fmt.Errorf("pack symlink %s has an absolute target %q", linkPath, linkname)
	}
	overlayRoot := filepath.Clean(filepath.Join(localRoot, "overlay"))
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkPath), filepath.FromSlash(linkname)))
	rel, err := filepath.Rel(overlayRoot, resolved)
	if err != nil {
		return fmt.Errorf("resolve pack symlink target %q: %w", linkname, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("pack symlink %s target %q escapes local overlay root", linkPath, linkname)
	}
	return nil
}

// maxPackSymlinkDepth bounds link-chain resolution so a crafted archive of
// mutually referencing links cannot spin the validator.
const maxPackSymlinkDepth = 40

// packInstallRecord collects the overlay paths an unpack actually wrote. That is
// narrower than the manifest: a merge of /repo into an existing directory writes
// only the archive's own entries, and the directory root itself is untouched.
type packInstallRecord struct {
	written []string
}

func (r *packInstallRecord) add(path string) {
	if r == nil {
		return
	}
	r.written = append(r.written, filepath.Clean(path))
}

// samePackPath reports whether two spellings name the same filesystem object.
//
// Comparing spelling literally is wrong on a case-insensitive destination: an
// archive path /repo/a can be installed as overlay/Repo/a when overlay/Repo
// already exists, and WalkDir then reports the stored spelling. Lstat keeps the
// final component (so two different symlinks never compare equal) while still
// identifying the same directory entry behind both spellings.
func samePackPath(a, b string) bool {
	if a == b {
		return true
	}
	aInfo, aErr := os.Lstat(a)
	bInfo, bErr := os.Lstat(b)
	if aErr != nil || bErr != nil {
		return false
	}
	return os.SameFile(aInfo, bInfo)
}

// packPathWithin reports whether p is one of the scope roots or lives under one,
// under the destination filesystem's own name semantics.
func packPathWithin(p string, scope []string) bool {
	for _, root := range scope {
		if samePackPath(p, root) || packPathUnder(p, root) {
			return true
		}
	}
	return false
}

// packPathUnder reports whether p is a descendant of root. The prefix test
// handles the common case; the ancestor walk handles a differently-cased parent
// on a case-insensitive filesystem.
func packPathUnder(p, root string) bool {
	if strings.HasPrefix(p, root+string(filepath.Separator)) {
		return true
	}
	for dir := filepath.Dir(p); ; dir = filepath.Dir(dir) {
		if samePackPath(dir, root) {
			return true
		}
		if parent := filepath.Dir(dir); parent == dir {
			return false
		}
	}
}

// auditPackLinks resolves every symlink under overlayRoot and removes the ones
// that leave it, but only when resolving them passes through a path this unpack
// wrote (scope).
//
// Post-install resolution is the only check that sees the real graph. Staging
// validates the archive's own links against each other, but installation also
// preserves links the destination already had, and replacing a directory with a
// link re-targets every retained link that passes through that path. Walking the
// whole overlay is therefore the backstop. Two rules keep it honest:
//
//   - Scope. Links the archive neither installs nor changes are local state, so
//     an unrelated pre-existing link that already pointed outside is left alone
//     instead of being deleted by an otherwise valid unpack.
//   - No early abort. A traversal or removal error is collected, not returned:
//     returning it would stop the walk and leave escapes installed later in it
//     live, which is the failure this audit exists to prevent.
func auditPackLinks(overlayRoot string, scope []string) ([]error, error) {
	overlayRoot = filepath.Clean(overlayRoot)
	var offenders []error
	var failures error
	walkErr := filepath.WalkDir(overlayRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			// Keep walking: an unreadable subtree must not hide the rest.
			failures = errors.Join(failures, fmt.Errorf("scan overlay path %s: %w", p, err))
			return nil
		}
		if d.IsDir() || d.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		_, visited, resolveErr := resolvePackSymlinkTracked(overlayRoot, p)
		if resolveErr == nil || !packPathInScope(visited, scope) {
			return nil
		}
		offenders = append(offenders, resolveErr)
		if removeErr := os.Remove(p); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			failures = errors.Join(failures, fmt.Errorf("remove escaping pack symlink %s: %w", p, removeErr))
		}
		return nil
	})
	if walkErr != nil {
		failures = errors.Join(failures, walkErr)
	}
	return offenders, failures
}

// packPathInScope reports whether the resolution of a link examined any path this
// unpack wrote.
func packPathInScope(visited, scope []string) bool {
	for _, p := range visited {
		if packPathWithin(p, scope) {
			return true
		}
	}
	return false
}

// escapingPackLinksError turns the sweep's offenders into one rejection error.
func escapingPackLinksError(offenders []error) error {
	if len(offenders) == 0 {
		return nil
	}
	return fmt.Errorf("pack archive left %d symlink(s) that escape the local overlay root; they were removed: %w",
		len(offenders), errors.Join(offenders...))
}

// validatePackSymlinkGraph resolves every symlink under root through the links
// already materialized there and rejects any that leaves root. It runs after
// extraction and before installation, so both staged installation paths inherit
// the same guarantee.
func validatePackSymlinkGraph(root string) error {
	root = filepath.Clean(root)
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() || d.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		if _, err := resolvePackSymlink(root, p); err != nil {
			return err
		}
		return nil
	})
}

// resolvePackSymlink returns the final absolute path a staged symlink points at,
// following the links on disk component by component the way the kernel will.
func resolvePackSymlink(root, linkPath string) (string, error) {
	resolved, _, err := resolvePackSymlinkTracked(root, linkPath)
	return resolved, err
}

// resolvePackSymlinkTracked also reports every path the resolution examined,
// starting with the link itself, so a caller can tell which links a change to a
// given path can affect.
func resolvePackSymlinkTracked(root, linkPath string) (string, []string, error) {
	visited := []string{filepath.Clean(linkPath)}
	resolved, err := resolvePackSymlinkInto(root, linkPath, &visited)
	if err != nil {
		return "", visited, err
	}
	return resolved, visited, nil
}

func resolvePackSymlinkInto(root, linkPath string, visited *[]string) (string, error) {
	target, err := os.Readlink(linkPath)
	if err != nil {
		return "", fmt.Errorf("read pack symlink %s: %w", linkPath, err)
	}
	if filepath.IsAbs(target) {
		return "", fmt.Errorf("pack symlink %s has an absolute target %q", linkPath, target)
	}
	cur := filepath.Dir(linkPath)
	pending := strings.Split(filepath.ToSlash(target), "/")
	depth := 0
	for len(pending) > 0 {
		comp := pending[0]
		pending = pending[1:]
		switch comp {
		case "", ".":
			continue
		case "..":
			cur = filepath.Dir(cur)
		default:
			next := filepath.Join(cur, comp)
			*visited = append(*visited, next)
			if info, statErr := os.Lstat(next); statErr == nil && info.Mode()&fs.ModeSymlink != 0 {
				depth++
				if depth > maxPackSymlinkDepth {
					return "", fmt.Errorf("pack symlink %s exceeds %d hops", linkPath, maxPackSymlinkDepth)
				}
				nested, readErr := os.Readlink(next)
				if readErr != nil {
					return "", fmt.Errorf("read pack symlink %s: %w", next, readErr)
				}
				if filepath.IsAbs(nested) {
					return "", fmt.Errorf("pack symlink %s has an absolute target %q", next, nested)
				}
				cur = filepath.Dir(next)
				pending = append(strings.Split(filepath.ToSlash(nested), "/"), pending...)
				continue
			}
			cur = next
		}
		rel, relErr := filepath.Rel(root, filepath.Clean(cur))
		if relErr != nil {
			return "", fmt.Errorf("resolve pack symlink %s: %w", linkPath, relErr)
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			return "", fmt.Errorf("pack symlink %s resolves outside the local overlay root", linkPath)
		}
	}
	return filepath.Clean(cur), nil
}

func ensureNoSymlinkPath(localRoot, target string, includeTarget bool) error {
	overlayRoot := filepath.Clean(filepath.Join(localRoot, "overlay"))
	cleanTarget := filepath.Clean(target)
	if cleanTarget != overlayRoot && !strings.HasPrefix(cleanTarget, overlayRoot+string(filepath.Separator)) {
		return fmt.Errorf("pack target %q escapes local overlay root", target)
	}
	if info, err := os.Lstat(overlayRoot); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat unpack path %s: %w", overlayRoot, err)
		}
	} else if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing to unpack through symlink %s", overlayRoot)
	}
	rel, err := filepath.Rel(overlayRoot, cleanTarget)
	if err != nil {
		return err
	}
	if rel == "." {
		return nil
	}
	parts := strings.Split(rel, string(filepath.Separator))
	limit := len(parts)
	if !includeTarget {
		limit--
	}
	cur := overlayRoot
	for i := 0; i < limit; i++ {
		cur = filepath.Join(cur, parts[i])
		info, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("stat unpack path %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to unpack through symlink %s", cur)
		}
	}
	return nil
}

func removeManifestPaths(localRoot string, paths []string) error {
	for _, archivePath := range paths {
		rel, err := manifestPathRel(archivePath)
		if err != nil {
			return err
		}
		target, err := safeOverlayTarget(localRoot, rel)
		if err != nil {
			return err
		}
		if err := ensureNoSymlinkPath(localRoot, target, false); err != nil {
			return err
		}
		if err := os.RemoveAll(target); err != nil {
			return fmt.Errorf("replace unpack root %s: %w", target, err)
		}
	}
	return nil
}

func installStagedPack(localRoot, stageRoot string, manifest packManifest, replace bool, installed *packInstallRecord) error {
	paths := manifest.Paths
	if replace {
		paths = manifestReplacePaths(manifest)
		if err := removeManifestPaths(localRoot, paths); err != nil {
			return err
		}
	}
	for _, archivePath := range paths {
		rel, err := manifestPathRel(archivePath)
		if err != nil {
			return err
		}
		src, err := safeOverlayTarget(stageRoot, rel)
		if err != nil {
			return err
		}
		if _, err := os.Lstat(src); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("stat staged unpack path %s: %w", src, err)
		}
		dst, err := safeOverlayTarget(localRoot, rel)
		if err != nil {
			return err
		}
		if replace {
			if err := moveStagedPath(localRoot, src, dst, installed); err != nil {
				return err
			}
			continue
		}
		if err := mergeStagedPath(localRoot, src, dst, installed); err != nil {
			return err
		}
	}
	return nil
}

func manifestReplacePaths(manifest packManifest) []string {
	if len(manifest.ReplacePaths) > 0 {
		return manifest.ReplacePaths
	}
	return manifest.Paths
}

func manifestPathRel(archivePath string) (string, error) {
	canonical, err := canonicalArchivePath(archivePath)
	if err != nil {
		return "", fmt.Errorf("invalid manifest path %q: %w", archivePath, err)
	}
	rel := strings.TrimPrefix(canonical, "/")
	if rel == "" {
		return "", fmt.Errorf("refusing to replace local overlay root from pack manifest")
	}
	return rel, nil
}

func moveStagedPath(localRoot, src, dst string, installed *packInstallRecord) error {
	if err := ensureNoSymlinkPath(localRoot, filepath.Dir(dst), true); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("mkdir unpack parent %s: %w", filepath.Dir(dst), err)
	}
	if err := ensureNoSymlinkPath(localRoot, filepath.Dir(dst), true); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err != nil {
		return fmt.Errorf("install unpack path %s: %w", dst, err)
	}
	installed.add(dst)
	return nil
}

func mergeStagedPath(localRoot, src, dst string, installed *packInstallRecord) error {
	info, err := os.Lstat(src)
	if err != nil {
		return fmt.Errorf("stat staged unpack path %s: %w", src, err)
	}
	if info.IsDir() {
		if err := ensureNoSymlinkPath(localRoot, dst, true); err != nil {
			return err
		}
		// Only a directory this merge creates is part of the write set; merging
		// into an existing one leaves every retained child untouched.
		_, statErr := os.Lstat(dst)
		created := errors.Is(statErr, os.ErrNotExist)
		if err := os.MkdirAll(dst, info.Mode().Perm()); err != nil {
			return fmt.Errorf("mkdir unpack target %s: %w", dst, err)
		}
		if created {
			installed.add(dst)
		}
		if err := ensureNoSymlinkPath(localRoot, dst, true); err != nil {
			return err
		}
		entries, err := os.ReadDir(src)
		if err != nil {
			return fmt.Errorf("read staged unpack dir %s: %w", src, err)
		}
		for _, entry := range entries {
			if err := mergeStagedPath(localRoot, filepath.Join(src, entry.Name()), filepath.Join(dst, entry.Name()), installed); err != nil {
				return err
			}
		}
		_ = os.Chtimes(dst, info.ModTime(), info.ModTime())
		return nil
	}
	if err := ensureNoSymlinkPath(localRoot, filepath.Dir(dst), true); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("mkdir unpack parent %s: %w", filepath.Dir(dst), err)
	}
	if err := ensureNoSymlinkPath(localRoot, filepath.Dir(dst), true); err != nil {
		return err
	}
	if err := os.RemoveAll(dst); err != nil {
		return fmt.Errorf("replace unpack target %s: %w", dst, err)
	}
	if err := os.Rename(src, dst); err != nil {
		return fmt.Errorf("install unpack path %s: %w", dst, err)
	}
	installed.add(dst)
	return nil
}

func packEntryRel(name string) (string, error) {
	if !strings.HasPrefix(name, packArchiveEntryPrefix) {
		return "", fmt.Errorf("unsupported pack entry name %q", name)
	}
	rel := strings.TrimPrefix(name, packArchiveEntryPrefix)
	if rel == "" {
		return "", fmt.Errorf("empty pack entry path")
	}
	if strings.ContainsRune(rel, '\x00') || strings.Contains(rel, "\\") || strings.HasPrefix(rel, "/") {
		return "", fmt.Errorf("unsafe pack entry path %q", rel)
	}
	cleaned := path.Clean(rel)
	if cleaned == "." || cleaned != rel {
		return "", fmt.Errorf("unclean pack entry path %q", rel)
	}
	for _, part := range strings.Split(rel, "/") {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("unsafe pack entry path %q", rel)
		}
	}
	return rel, nil
}

func safeOverlayTarget(localRoot, rel string) (string, error) {
	overlayRoot := filepath.Join(localRoot, "overlay")
	target := filepath.Join(overlayRoot, filepath.FromSlash(rel))
	cleanRoot := filepath.Clean(overlayRoot)
	cleanTarget := filepath.Clean(target)
	if cleanTarget != cleanRoot && !strings.HasPrefix(cleanTarget, cleanRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("pack entry %q escapes local overlay root", rel)
	}
	return cleanTarget, nil
}

func clientForRemoteArchiveArg(defaultClient *client.Client, raw string) (*client.Client, string, error) {
	loc, err := Parse(raw)
	if err != nil {
		return nil, "", err
	}
	if loc.Kind == KindObject {
		return nil, "", fmt.Errorf("pack: object-store URIs are not supported")
	}
	if loc.Kind != KindDrive9 {
		return nil, "", fmt.Errorf("remote archive path required (use :/path/to/archive.tar.gz)")
	}
	rp := RemotePath{Context: loc.Context, Path: loc.Path}
	if rp.Path == "/" || strings.HasSuffix(rp.Path, "/") {
		return nil, "", fmt.Errorf("remote archive path must be a file, got %q", raw)
	}
	if err := requireNoLayerWithRemoteContext("", defaultClient, rp, raw); err != nil {
		return nil, "", err
	}
	c := defaultClient
	if rp.Context != "" {
		var err error
		c, err = newFSClientForContext(rp.Context)
		if err != nil {
			return nil, "", err
		}
	}
	return c, rp.Path, nil
}

func clientForPackArchiveArg(defaultClient *client.Client, raw string, remoteRoot string, profile string) (*client.Client, string, error) {
	if strings.TrimSpace(raw) != "" {
		return clientForRemoteArchiveArg(defaultClient, raw)
	}
	if strings.TrimSpace(profile) == noneMountProfile {
		return nil, "", fmt.Errorf("default pack archive requires an overlay profile or an explicit remote archive path")
	}
	archivePath, err := mountPackArchivePath(remoteRoot, profile, defaultClient.ViewBinding().LayerID)
	if err != nil {
		return nil, "", err
	}
	return defaultClient, archivePath, nil
}

func mountPackArchivePath(remoteRoot, profile, layerID string) (string, error) {
	archive, err := defaultPackArchivePath(remoteRoot, profile)
	if err != nil || layerID == "" {
		return archive, err
	}
	return mountpath.ToRemote(remoteRoot, archive), nil
}

func defaultPackArchivePath(remoteRoot string, profile string) (string, error) {
	remoteRoot, err := mountpath.NormalizeRoot(strings.TrimSpace(remoteRoot))
	if err != nil {
		return "", fmt.Errorf("drive9 pack: %w", err)
	}
	profile = strings.TrimSpace(profile)
	if profile == "" {
		profile = defaultMountProfile
	}
	if err := validateProfileName(profile); err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(profile + "\x00" + remoteRoot))
	hash := hex.EncodeToString(sum[:8])
	label := path.Base(remoteRoot)
	if label == "." || label == "/" || label == "" {
		label = "root"
	}
	label = safePackArchiveLabel(label)
	return fmt.Sprintf("%s/%s-%s.tar.gz", defaultPackRoot, label, hash), nil
}

func safePackArchiveLabel(label string) string {
	var b strings.Builder
	for _, r := range label {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), ".-")
	if out == "" {
		return "root"
	}
	return out
}

func resolveMountedPackTarget(target string) (mountedPackTarget, error) {
	absTarget, err := filepath.Abs(target)
	if err != nil {
		return mountedPackTarget{}, fmt.Errorf("resolve mount target: %w", err)
	}
	candidate := filepath.Clean(absTarget)
	for {
		state, _, err := mountstate.ReadProcessState(candidate)
		if err == nil {
			if runtime.GOOS != "windows" {
				if err := refreshMountedView(&state, mountcontrol.RequestStatus, time.Second); err != nil {
					return mountedPackTarget{}, err
				}
			}
			if strings.TrimSpace(state.LocalRoot) == "" {
				return mountedPackTarget{}, fmt.Errorf("drive9 mount metadata for %q does not include local_root; remount with an overlay profile", candidate)
			}
			if strings.TrimSpace(state.RemoteRoot) == "" {
				return mountedPackTarget{}, fmt.Errorf("drive9 mount metadata for %q does not include remote_root; remount with a newer drive9 CLI", candidate)
			}
			absMount, rel, ok, err := relToMountedTarget(absTarget, state.MountPoint)
			if err != nil {
				return mountedPackTarget{}, err
			}
			if !ok {
				absMount, rel, ok, err = relToMountedTarget(absTarget, candidate)
				if err != nil {
					return mountedPackTarget{}, err
				}
			}
			if !ok {
				return mountedPackTarget{}, fmt.Errorf("target %q is outside drive9 mount %q", target, candidate)
			}
			remoteRoot, err := mountpath.NormalizeRoot(state.RemoteRoot)
			if err != nil {
				return mountedPackTarget{}, err
			}
			localRoot, err := mountstate.LayerLocalRoot(state.LocalRoot, state.LayerID)
			if err != nil {
				return mountedPackTarget{}, err
			}
			return mountedPackTarget{
				LayerID:       state.LayerID,
				LayerReadOnly: state.LayerReadOnly,
				Server:        state.Server,
				MountPoint:    absMount,
				MountRel:      rel,
				RemoteRoot:    remoteRoot,
				Profile:       state.Profile,
				LocalRoot:     localRoot,
				PackPaths:     append([]string(nil), state.PackPaths...),
			}, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return mountedPackTarget{}, err
		}
		parent := filepath.Dir(candidate)
		if parent == candidate {
			break
		}
		candidate = parent
	}
	return mountedPackTarget{}, fmt.Errorf("target %q is not inside a drive9 mount with readable mount metadata", target)
}

func humanizePackBytes(b int64) string {
	if b < 0 {
		b = 0
	}
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}
