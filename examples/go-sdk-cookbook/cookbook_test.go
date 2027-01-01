package go_sdk_cookbook_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	drive9 "github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/journal"
)

func ExampleClient_constructionStatusAndRawRequests() {
	ctx := context.Background()

	c := drive9.New("https://drive9.example.com", "owner-or-fs-scoped-api-key")
	_ = drive9.NewWithToken("https://drive9.example.com", "delegated-vault-jwt")

	c.SetActor("agent-a")
	_ = c.BaseURL()
	_ = c.APIKey()

	// A one-shot command opts into the bounded pacing retry: an idempotent
	// request the server refused with 429 (or a 503 that states Retry-After) is
	// retried after the advertised delay, while writes never are. The SDK default
	// stays off so a caller (a FUSE mount, say) keeps deciding for itself.
	c.EnablePacingRetry()

	c.Warm(ctx)
	_ = c.MaxUploadBytes(ctx)
	_ = c.SmallFileThreshold(ctx)
	_ = c.CachedSmallFileThreshold()
	c.SetSmallFileThresholdForTests(50_000)

	// GetTenantStatus fetches the current lifecycle state even after Warm.
	status, err := c.GetTenantStatus(ctx)
	if err != nil {
		return
	}
	fmt.Println(status)

	resp, err := c.RawPost("/v1/custom/action", strings.NewReader(`{"ok":true}`))
	if err == nil {
		_ = resp.Body.Close()
	}
	resp, err = c.RawDelete("/v1/custom/resource", strings.NewReader(`{"reason":"cleanup"}`))
	if err == nil {
		_ = resp.Body.Close()
	}
	resp, err = c.RawGet("/v1/status")
	if err == nil {
		_ = resp.Body.Close()
	}
}

func ExampleClient_mountBootstrap() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "owner-api-key")

	// Read the main root and check for a Git workspace index before mounting.
	boot, err := c.MountBootstrap(ctx, true)
	if errors.Is(err, drive9.ErrMountBootstrapUnsupported) {
		// Older servers require separate status, capabilities and root calls.
		state, err := c.WarmMountStatus(ctx)
		if err != nil || state == "migrated" {
			return
		}
		fmt.Println("continue with individual startup checks")
		return
	}
	if err != nil || boot.Tenant.MigrationState == "migrated" {
		return
	}
	// A continuation cursor means this is only the first page.
	fmt.Println(boot.Tenant.Status, boot.Root.NodeID, len(boot.Page.Entries), boot.Page.NextCursor)
}

func ExampleClient_filesystemCRUDAndMetadata() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "api-key")
	desc := "updated description"

	_ = c.Mkdir("/workspace")
	_ = c.MkdirCtx(ctx, "/workspace/", 0o755)

	_ = c.Write("/workspace/a.txt", []byte("a"))
	_ = c.WriteCtx(ctx, "/workspace/b.txt", []byte("b"))
	_ = c.WriteCtxConditional(ctx, "/workspace/state.json", []byte("{}"), -1)
	_ = c.WriteCtxConditionalWithTags(ctx, "/workspace/tagged.txt", []byte("tagged"), -1, map[string]string{"kind": "note"})
	_ = c.WriteCtxConditionalWithDescription(ctx, "/workspace/described.txt", []byte("body"), -1, "short description")
	_, _ = c.WriteCtxConditionalWithRevision(ctx, "/workspace/revision.txt", []byte("body"), -1)
	batchItems := []drive9.BatchWriteItem{
		{Path: "/workspace/batch-a.txt", ExpectedRevision: 0, Data: []byte("a")},
		{Path: "/workspace/batch-b.txt", ExpectedRevision: -1, Data: []byte("b")},
	}
	// Warm caches server capabilities. This check performs no I/O and is false
	// until a server advertises batch_write_mode_v1. Explicit modes still
	// require an owner key; the capability does not grant permission.
	c.Warm(ctx)
	if c.CachedBatchWriteModeSupported() {
		batchItems[0].Mode = 0o644
		batchItems[0].HasMode = true
	}
	batchResults, _ := c.BatchWriteCtx(ctx, batchItems)
	for _, result := range batchResults {
		_ = result.OK()
	}

	_, _ = c.CreateFile("/workspace/empty.txt")
	_, _ = c.CreateFileCtx(ctx, "/workspace/empty-ctx.txt")
	if err := c.CheckCreateModeSupport(ctx); err != nil {
		return
	}
	mode := uint32(0o600)
	created, err := c.CreateFileWithModeCtx(ctx, "/workspace/private.txt", drive9.ContentLayoutSingle, &mode)
	if err != nil {
		return
	}
	if !created.ModeApplied(mode) {
		// This main-view server needs inode-bound setattr before any data write.
		if created.ResourceID == "" || created.Revision <= 0 {
			return
		}
		if _, err := c.V2MetaSetAttr(ctx, drive9.V2MetaSetAttrRequest{
			NodeID: created.ResourceID, ExpectedRevision: created.Revision, Mode: &mode,
		}); err != nil {
			return
		}
	}
	// The identity echo is optional: a server that reports it lets a caller
	// bind later writes to the object THIS create produced.
	_, _, _ = c.CreateFileCreatedCtx(ctx, "/workspace/empty-created.txt")
	// The completion-identity contract is negotiated up front: a caller that
	// must bind later writes to the published object decides BEFORE publishing.
	_ = c.CachedCompletionIdentitySupported()
	_ = c.WarmCompletionIdentity(ctx)

	_, _ = c.Read("/workspace/a.txt")
	_, _ = c.ReadCtx(ctx, "/workspace/b.txt")
	_, _ = c.ReadAt("/workspace/big.bin", 0, 1024)
	_, _ = c.ReadAtCtx(ctx, "/workspace/big.bin", 1024, 2048)

	_, _ = c.List("/workspace/")
	_, _ = c.ListCtx(ctx, "/workspace/")
	listResult, _ := c.ListWithOptionsCtx(ctx, "/workspace/", drive9.ListOptions{MaxResponseBytes: 1 << 20})
	_ = listResult.ResponseBytes
	_, _ = c.BatchStatCtx(ctx, []string{"/workspace/a.txt", "/workspace/b.txt"})
	_, _ = c.BatchReadSmallCtx(ctx, []string{"/workspace/a.txt"}, 1<<20)

	_, _ = c.Stat("/workspace/a.txt")
	_, _ = c.StatCtx(ctx, "/workspace/a.txt")
	_, _ = c.StatMetadata("/workspace/a.txt")
	_, _ = c.StatMetadataCtx(ctx, "/workspace/a.txt")
	_, _ = c.StatMetadataCompat("/workspace/a.txt")
	_, _ = c.StatMetadataCompatCtx(ctx, "/workspace/a.txt")
	_, _ = c.FileTasks("/workspace/a.txt")
	_, _ = c.FileTasksCtx(ctx, "/workspace/a.txt")

	_ = c.Copy("/workspace/a.txt", "/workspace/a-copy.txt")
	_ = c.CopyCtx(ctx, "/workspace/a.txt", "/workspace/a-copy-ctx.txt")
	_ = c.Rename("/workspace/a-copy.txt", "/workspace/a-renamed.txt")
	_ = c.RenameCtx(ctx, "/workspace/a-copy-ctx.txt", "/workspace/a-renamed-ctx.txt")
	_ = c.Symlink("a.txt", "/workspace/a-link")
	_ = c.SymlinkCtx(ctx, "a.txt", "/workspace/a-link-ctx")
	_ = c.Hardlink("/workspace/a.txt", "/workspace/a-hardlink.txt")
	_ = c.HardlinkCtx(ctx, "/workspace/a.txt", "/workspace/a-hardlink-ctx.txt")
	_ = c.Chmod("/workspace/a.txt", 0o640)
	_ = c.ChmodCtx(ctx, "/workspace/a.txt", 0o644)
	_ = c.SetMetadata("/workspace/a.txt", drive9.SetMetadataOptions{Tags: map[string]string{"owner": "alice"}})
	_ = c.SetMetadataCtx(ctx, "/workspace/a.txt", drive9.SetMetadataOptions{Description: &desc})

	_, _ = c.SQL("select path, size_bytes from files limit 10")
	_, _ = c.Grep("deployment checklist", "/workspace/", 20)
	_, _ = c.GrepCtx(ctx, "deployment checklist", "/workspace/", 20)

	params := url.Values{}
	params.Set("name", "*.md")
	params.Set("tag", "kind=note")
	_, _ = c.Find("/workspace/", params)
	_, _ = c.FindCtx(ctx, "/workspace/", params)

	_ = c.Delete("/workspace/a-renamed.txt")
	_ = c.DeleteCtx(ctx, "/workspace/a-renamed-ctx.txt")
	_ = c.DeleteFileCtx(ctx, "/workspace/a.txt")
	_ = c.DeleteDirCtx(ctx, "/workspace/empty-dir/")
	_ = c.RemoveAll("/workspace/tmp/")
	_ = c.RemoveAllCtx(ctx, "/workspace/tmp-ctx/")
}

func ExampleClient_transfersAppendPatchAndStreaming() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "api-key")
	body := []byte("payload")
	reader := bytes.NewReader(body)

	// Warm negotiates server capabilities once.
	c.Warm(ctx)

	_ = c.WriteStream(ctx, "/uploads/payload.bin", bytes.NewReader(body), int64(len(body)), nil)
	_ = c.WriteStreamWithTags(ctx, "/uploads/tagged.bin", bytes.NewReader(body), int64(len(body)), nil, map[string]string{"kind": "artifact"})
	_, _ = c.WriteStreamWithSummary(
		ctx,
		"/uploads/summary.bin",
		bytes.NewReader(body),
		int64(len(body)),
		nil,
		drive9.WithTags(map[string]string{"kind": "summary"}),
		drive9.WithDescription("summary upload"),
		drive9.WithContentLayout(drive9.ContentLayoutExtent),
	)
	_, _ = c.WriteStreamWithSummary(
		ctx,
		"/uploads/existing-extent.bin",
		bytes.NewReader(body),
		int64(len(body)),
		nil,
		drive9.WithTargetLayout(drive9.ContentLayoutExtent),
	)
	_, _ = c.WriteStreamWithSummaryAndTags(ctx, "/uploads/tag-summary.bin", bytes.NewReader(body), int64(len(body)), nil, map[string]string{"kind": "summary"})
	_, _ = c.WriteStreamWithSummaryAndDescription(ctx, "/uploads/desc-summary.bin", bytes.NewReader(body), int64(len(body)), nil, "description")
	_ = c.WriteStreamConditional(ctx, "/uploads/cas.bin", bytes.NewReader(body), int64(len(body)), nil, 12)
	_ = c.WriteStreamConditionalWithOptions(ctx, "/uploads/create-only.bin", bytes.NewReader(body), int64(len(body)), nil, 0, drive9.WithMultipartOnly())
	_ = c.WriteMultipartStreamConditional(ctx, "/uploads/forced-multipart.bin", reader, int64(len(body)), nil, 12)

	rc, err := c.ReadStream(ctx, "/uploads/payload.bin")
	if err == nil {
		_ = rc.Close()
	}
	target, err := c.ResolveReadTarget(ctx, "/uploads/large.bin")
	if err == nil {
		rc, err = c.ReadObjectRange(ctx, target, 0, 1<<20)
		if err == nil {
			_ = rc.Close()
		}
	}
	rc, err = c.ReadStreamRange(ctx, "/uploads/large.bin", 0, 1<<20)
	if err == nil {
		_ = rc.Close()
	}
	_ = c.DownloadToFile(ctx, "/uploads/large.bin", "./large.bin", 10<<20)
	_, _ = c.DownloadToFileWithSummary(ctx, "/uploads/large.bin", "./large.bin", 10<<20)
	_ = c.DownloadDir("/uploads", "./downloads")
	_ = c.DownloadDirCtx(ctx, "/uploads", "./downloads-ctx")

	_ = c.ResumeUpload(ctx, "/uploads/resume.bin", bytes.NewReader(body), int64(len(body)), nil)
	_ = c.ResumeUploadWithTags(ctx, "/uploads/resume-tags.bin", bytes.NewReader(body), int64(len(body)), nil, map[string]string{"kind": "resume"})
	_, _ = c.ResumeUploadWithSummary(ctx, "/uploads/resume-summary.bin", bytes.NewReader(body), int64(len(body)), nil)
	_, _ = c.ResumeUploadWithSummaryAndTags(ctx, "/uploads/resume-summary-tags.bin", bytes.NewReader(body), int64(len(body)), nil, map[string]string{"kind": "resume"})

	_ = c.AppendStream(ctx, "/logs/events.log", strings.NewReader("line\n"), int64(len("line\n")), nil)
	_ = c.PatchFile(
		ctx,
		"/uploads/large.bin",
		20<<20,
		[]int{1, 3},
		func(partNumber int, partSize int64, origData []byte) ([]byte, error) {
			return bytes.Repeat([]byte{byte(partNumber)}, int(partSize)), nil
		},
		nil,
		drive9.WithPartSize(8<<20),
		drive9.WithExpectedRevision(12),
	)

	sw := c.NewStreamWriter(ctx, "/streams/object.bin", int64(len(body)))
	_ = sw.Started()
	_ = sw.WritePart(ctx, 1, body)
	_ = sw.Complete(ctx, 0, nil)
	_ = sw.Abort(ctx)

	conditional := c.NewStreamWriterConditional(ctx, "/streams/cas.bin", int64(len(body)), 12)
	_ = conditional.Abort(ctx)
	described := c.NewStreamWriterWithDescription(ctx, "/streams/desc.bin", int64(len(body)), "stream upload")
	_ = described.Abort(ctx)
}

func ExampleClient_migrationContract() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "owner-api-key")

	tenantID, err := c.GetMigrationTenantID(ctx)
	if err != nil || tenantID == "" {
		return
	}

	capabilities, err := c.GetMigrationCapabilities(ctx)
	if err != nil ||
		!capabilities.ChecksumRead ||
		!capabilities.ChecksumComplete ||
		!capabilities.ConditionalCreate ||
		!capabilities.ConditionalUpdate {
		return
	}

	stats, err := c.BatchStatWithOptionsCtx(ctx, []string{"/migration/existing.bin"}, drive9.BatchStatOptions{
		IncludeChecksum: true,
	})
	if err != nil {
		return
	}
	_ = stats

	body := []byte("payload")
	checksum := sha256.Sum256(body)
	checksumSHA256 := hex.EncodeToString(checksum[:])
	_, _ = c.WriteStreamConditionalWithChecksum(
		ctx, "/migration/new.bin", bytes.NewReader(body), int64(len(body)), nil, 0, checksumSHA256,
	)

	readSourceVersionToken := func() (string, error) {
		// Build this token from a fresh lstat of the source entry.
		return "device:inode:type:size:mtime:ctime:mode", nil
	}
	sourceVersionToken, err := readSourceVersionToken()
	if err != nil {
		return
	}
	verifySourceUnchanged := func() error {
		currentToken, err := readSourceVersionToken()
		if err != nil {
			return err
		}
		if currentToken != sourceVersionToken {
			return errors.New("source changed during upload")
		}
		return nil
	}
	_, _ = c.WriteStreamConditionalWithChecksumAndPreCompleteCheck(
		ctx, "/migration/existing.bin", bytes.NewReader(body), int64(len(body)), nil, 12, checksumSHA256, verifySourceUnchanged,
	)

	if !capabilities.EventIngest {
		return
	}
	_ = c.PostMigrationEvent(ctx, drive9.MigrationEvent{
		EventID:            "repair-01",
		EmittedAt:          time.Now().UTC().Format(time.RFC3339Nano),
		Phase:              "DUAL_WRITE_REPAIRING",
		JobID:              "volume-01",
		SourcePath:         "/mnt/ebs/existing.bin",
		TargetPath:         "/migration/existing.bin",
		SourceVersionToken: sourceVersionToken,
		ExpectedRevision:   12,
		Operation:          "update",
		Result:             "repaired",
	})
}

func ExampleClient_exec() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "owner-api-key")

	// Command runs through /bin/sh -c in /workspace, which is the Drive9
	// directory Workspace.Root. Use Argv instead to skip the shell.
	var stdout, stderr bytes.Buffer
	result, err := c.Exec(ctx, drive9.ExecRequest{
		Command:   "go test ./...",
		Workspace: drive9.RuntimeWorkspace{Root: "/projects/example"},
		TimeoutMS: int64((15 * time.Minute) / time.Millisecond),
	}, drive9.ExecOptions{Stdout: &stdout, Stderr: &stderr})
	switch {
	case drive9.IsRuntimeBusy(err):
		// Too many commands are running; nothing started, retry later.
		return
	case drive9.IsRuntimeOutcomeUnknown(err):
		// The command may have run. Reconcile instead of resubmitting.
		return
	case err != nil:
		return
	}
	_ = result.ExitCode // A nonzero exit code is a normal result.
	_ = result.Sandbox  // "warm" when the previous command's sandbox was reused.
}

func ExampleClient_cancelRuntimeExecution() {
	c := drive9.New("https://drive9.example.com", "workspace-scoped-api-key")
	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Use the ID reported by ExecOptions.OnStarted for an execution that is
	// still active. A nil error confirms both stop and workspace cleanup.
	_ = c.CancelRuntimeExecution(cancelCtx, "rex_12345678")
}

// ExampleClient_archive demonstrates downloading a remote directory tree as a
// streaming tar.gz (or zip) archive with profile-based filtering. The archive
// is streamed directly into the provided io.Writer — pipe it to a file, stdout,
// or an HTTP response body. The walk + bounded download + tar/zip writing all
// happen client-side; the server stays file-level.
func ExampleClient_archive() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "api-key")
	var out = io.Discard // replace with os.Stdout or *os.File

	// Default: tar.gz, no filtering.
	_ = c.ArchiveDir(ctx, "/proj", out, drive9.ArchiveOptions{})

	// Zip format.
	_ = c.ArchiveDir(ctx, "/proj", out, drive9.ArchiveOptions{
		Format: drive9.ArchiveFormatZip,
	})

	// Exclude node_modules and .git from the archive.
	_ = c.ArchiveDir(ctx, "/proj", out, drive9.ArchiveOptions{
		Exclude: []string{"**/node_modules/**", "**/.git/**"},
	})

	// Include only Go source files under src/ plus go.mod at the root.
	_ = c.ArchiveDir(ctx, "/proj", out, drive9.ArchiveOptions{
		Include: []string{"src/**", "go.mod"},
	})

	// Flat mode: strip the directory hierarchy, archive basenames only.
	_ = c.ArchiveDir(ctx, "/proj", out, drive9.ArchiveOptions{Flat: true})

	// Override restores a path that an exclude would drop (the override list
	// is typically populated from a profile's [remote] rules; callers can pass
	// it directly when not using --profile).
	_ = c.ArchiveDir(ctx, "/proj", out, drive9.ArchiveOptions{
		Exclude:  []string{"**/node_modules/**"},
		Override: []string{"proj/node_modules/.package-lock.json"},
	})
}

func ExampleClient_tokensAndVault() {
	ctx := context.Background()
	owner := drive9.New("https://drive9.example.com", "owner-api-key")

	issued, err := owner.IssueScopedToken(ctx, drive9.IssueScopedTokenRequest{
		Subject:    "agent-a",
		TTLSeconds: int64((30 * time.Minute).Seconds()),
		Scopes: []drive9.FSScopeGrant{
			{Prefix: "/workspace/run-42/", Ops: []string{"read", "write"}},
		},
	})
	if err == nil {
		_ = owner.RevokeScopedToken(ctx, issued.TokenID)
		_ = owner.RevokeScopedTokenByAPIKey(ctx, issued.Token)
	}

	// Rotate the caller's own credential. GraceSeconds keeps the superseded
	// token authenticating for that long (0..86400) so a live mount survives the
	// rotation; the response echoes the window actually granted, which the server
	// clamps to the replaced token's own remaining lifetime.
	rotated, refreshErr := owner.RefreshToken(ctx, drive9.RefreshTokenRequest{
		TTLSeconds:   int64((24 * time.Hour).Seconds()),
		GraceSeconds: 3600,
	})
	if refreshErr == nil {
		_ = rotated.ExpiresAt
		_ = rotated.GraceSeconds
		_ = rotated.PreviousExpiresAt
		// The replacement is the credential to keep using; the superseded one
		// only authenticates for the granted grace window.
		owner = drive9.New("https://drive9.example.com", rotated.Token)
	}

	_, _ = owner.CreateVaultSecret(ctx, "prod-db", map[string]string{"DB_URL": "postgres://..."})
	_, _ = owner.UpdateVaultSecret(ctx, "prod-db", map[string]string{"DB_URL": "postgres://rotated"})
	_, _ = owner.ListVaultSecrets(ctx)
	_, _ = owner.ReadVaultSecretAsOwner(ctx, "prod-db")
	_, _ = owner.ReadVaultSecretFieldAsOwner(ctx, "prod-db", "DB_URL")
	_, _ = owner.IssueVaultToken(ctx, "agent-a", "task-1", []string{"prod-db/DB_URL"}, time.Hour)
	_ = owner.RevokeVaultToken(ctx, "token-id")
	grant, err := owner.IssueVaultGrant(ctx, drive9.VaultGrantIssueRequest{
		Agent:      "agent-a",
		Scope:      []string{"prod-db/DB_URL"},
		Perm:       "read",
		TTLSeconds: 3600,
		LabelHint:  "prod-db-url",
	})
	if err == nil {
		_ = owner.RevokeVaultGrant(ctx, grant.GrantID, "owner", "done")
	}
	_, _ = owner.QueryVaultAudit(ctx, "prod-db", 100)

	delegated := drive9.NewWithToken("https://drive9.example.com", "delegated-vault-jwt")
	_, _ = delegated.ListReadableVaultSecrets(ctx)
	_, _ = delegated.ReadVaultSecret(ctx, "prod-db")
	_, _ = delegated.ReadVaultSecretField(ctx, "prod-db", "DB_URL")
	_ = owner.DeleteVaultSecret(ctx, "prod-db")
}

func ExampleClient_publishTenant() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := drive9.New("https://drive9.example.com", "")
	// Finish writes and unmount writable mounts before permanently publishing.
	fs, err := c.AdminPublishTenant(ctx, "fs_001", "tidbcloud-public-key", "tidbcloud-private-key")
	if err != nil {
		if errors.Is(err, drive9.ErrPublishOutcomeUnknown) {
			fmt.Println("Check tenant status before retrying")
		}
		return
	}
	fmt.Println(fs.TenantID, fs.Status)
}

func ExampleClient_setPublishVisibility() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := drive9.New("https://drive9.example.com", "")
	// Only an authorized official organization can irreversibly expand access.
	fs, err := c.AdminSetPublishVisibility(ctx, "fs_001", "region", "tidbcloud-public-key", "tidbcloud-private-key")
	if err != nil {
		if errors.Is(err, drive9.ErrPublishOutcomeUnknown) {
			fmt.Println("Check publish_visibility before retrying")
		}
		return
	}
	fmt.Println(fs.TenantID, *fs.PublishVisibility)
}

func ExampleClient_quota() {
	ctx := context.Background()
	serverURL := "https://drive9.example.com"

	tidbCloudPublicKey := "tidbcloud-public-key"
	tidbCloudPrivateKey := "tidbcloud-private-key"
	tenantID := "tnt_abc123"
	credentialClient := drive9.New(serverURL, "")

	tenant, err := credentialClient.AdminGetTenant(ctx, drive9.QuotaRequest{
		TenantID:   tenantID,
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
	})
	if err == nil && tenant.Quota != nil {
		quota := tenant.Quota
		_ = quota.Config.MaxStorageSize
		_ = quota.Config.MaxFileSize
		_ = quota.Config.MaxFileCount
		_ = quota.Config.MaxMediaLLMFiles
		_ = quota.Config.MaxVideoLLMFiles
		_ = quota.Config.TiDBCloudSpendingLimit
		_ = quota.Usage.FileCount
		_ = quota.Usage.MediaFileCount
		_ = quota.Usage.VideoFileCount
	}

	storageSize := int64(100 * 1024) // Mi
	fileSize := int64(1024)          // Mi
	fileCount := int64(100000)
	mediaLLMFiles := int64(400)
	videoLLMFiles := int64(50)
	spendingLimit := int64(10000)
	enabled := true
	prompt := "extract structured attributes"
	_, _ = credentialClient.AdminGetTenantExtractConfig(ctx, drive9.AdminTenantExtractConfigGetRequest{
		TenantID: tenantID, MediaType: drive9.ExtractMediaTypeImage,
		PublicKey: tidbCloudPublicKey, PrivateKey: tidbCloudPrivateKey,
	})
	for _, mediaType := range []drive9.ExtractMediaType{drive9.ExtractMediaTypeImage, drive9.ExtractMediaTypeVideo} {
		_, _ = credentialClient.AdminSetTenantExtractConfig(ctx, drive9.AdminTenantExtractConfigSetRequest{
			TenantID: tenantID, MediaType: mediaType,
			PublicKey: tidbCloudPublicKey, PrivateKey: tidbCloudPrivateKey,
			Enabled: &enabled, Prompt: &prompt,
		})
	}
	_, _ = credentialClient.AdminGetTenantEmbeddingConfig(ctx, drive9.AdminTenantEmbeddingConfigGetRequest{
		TenantID: tenantID, PublicKey: tidbCloudPublicKey, PrivateKey: tidbCloudPrivateKey,
	})
	embedAPIBase := "https://embedding.example.com/v1"
	embedAPIKey := "embedding-provider-key"
	embedModel := "embedding-model"
	_, _ = credentialClient.AdminSetTenantEmbeddingConfig(ctx, drive9.AdminTenantEmbeddingConfigSetRequest{
		TenantID: tenantID, PublicKey: tidbCloudPublicKey, PrivateKey: tidbCloudPrivateKey,
		Enabled: true, APIBase: &embedAPIBase, APIKey: &embedAPIKey, Model: &embedModel,
	})
	_, _ = credentialClient.AdminSetTenantQuota(ctx, drive9.QuotaSetRequest{
		TenantID:               tenantID,
		PublicKey:              tidbCloudPublicKey,
		PrivateKey:             tidbCloudPrivateKey,
		MaxStorageSize:         &storageSize,
		MaxFileSize:            &fileSize,
		MaxFileCount:           &fileCount,
		MaxMediaLLMFiles:       &mediaLLMFiles,
		MaxVideoLLMFiles:       &videoLLMFiles,
		TiDBCloudSpendingLimit: &spendingLimit,
	})
	issued, issueErr := credentialClient.AdminGenerateToken(ctx, drive9.AdminGenerateTokenRequest{
		TenantID:   tenantID,
		KeyName:    "cutover",
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
	})
	if issueErr == nil {
		_ = drive9.New(serverURL, issued.Token)
	}

	// Tenant logs: the server fills the environment, organization and tenant
	// filters; the caller only chooses the keyword and the window.
	logs, logErr := credentialClient.AdminGetTenantLogs(ctx, drive9.AdminTenantLogsRequest{
		TenantID:   tenantID,
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
		Keyword:    "connection timed out",
		TimeRange:  "20m",
		Limit:      100,
	})
	if logErr == nil {
		for _, entry := range logs.Entries {
			_ = entry.Timestamp
			_ = entry.Line
		}
	}

	// Tenant events: the filesystem's change log, newest first. Filters combine
	// and never widen the read beyond the tenant in the path; page with the
	// previous page's NextBeforeID and read total as the whole matching log.
	startTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	endTime := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	events, eventsErr := credentialClient.AdminListTenantEvents(ctx, drive9.AdminTenantEventsRequest{
		TenantID:   tenantID,
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
		Types:      []string{"EventGenerateFilesystemToken", "EventRevokeFilesystemToken"},
		Status:     "succeeded",
		StartTime:  &startTime,
		EndTime:    &endTime,
		Limit:      50,
	})
	if eventsErr == nil {
		for _, event := range events.Events {
			_ = event.Type
			_ = event.Status
			_ = event.Summary
			_ = event.Resource
			_ = event.Detail
		}
		_ = events.Total
		_ = events.NextBeforeID
	}

	poolSize := 10
	_, _ = credentialClient.AdminCreateTenantPool(ctx, drive9.AdminTenantPoolRequest{
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
		PoolSize:   &poolSize,
	})
	pool, err := credentialClient.AdminGetTenantPool(ctx, drive9.AdminTenantPoolRequest{
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
	})
	if err == nil {
		_ = pool.PoolID
		_ = pool.FreeSize
	}
	updatedPoolSize := 20
	_, _ = credentialClient.AdminUpdateTenantPool(ctx, drive9.AdminTenantPoolRequest{
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
		PoolSize:   &updatedPoolSize,
	})
	_, _ = credentialClient.AdminDeleteTenantPool(ctx, drive9.AdminTenantPoolRequest{
		PublicKey:  tidbCloudPublicKey,
		PrivateKey: tidbCloudPrivateKey,
	})

	_, _ = credentialClient.AdminListObjectBackends(ctx, tidbCloudPublicKey, tidbCloudPrivateKey)
	created, err := credentialClient.AdminCreateObjectBackend(ctx, drive9.AdminObjectBackendCreateRequest{
		PublicKey:      tidbCloudPublicKey,
		PrivateKey:     tidbCloudPrivateKey,
		Scheme:         "s3",
		Bucket:         "example",
		CredentialKind: "role",
		RoleARN:        "arn:aws:iam::123:role/drive9-object",
		STSEndpoint:    "https://sts.amazonaws.com",
		MaxSessionTTL:  3600,
	})
	if err == nil && created != nil {
		_ = created.ID
		_, _ = credentialClient.AdminGetObjectBackend(ctx, created.ID, tidbCloudPublicKey, tidbCloudPrivateKey)
		region := "us-west-2"
		secret := "rotated-secret"
		_, _ = credentialClient.AdminUpdateObjectBackend(ctx, created.ID, drive9.AdminObjectBackendUpdateRequest{
			PublicKey: tidbCloudPublicKey, PrivateKey: tidbCloudPrivateKey, Region: &region, SecretAccessKey: &secret,
		})
		_ = credentialClient.AdminDeleteObjectBackend(ctx, created.ID, tidbCloudPublicKey, tidbCloudPrivateKey)
	}
	// Backups are metadata snapshots with a pinned object set; a restore creates a new
	// file system from one and returns its one-time owner token. Both need TiDB Cloud
	// control-plane credentials.
	backup, backupErr := credentialClient.AdminCreateBackup(ctx, tenantID, tidbCloudPublicKey, tidbCloudPrivateKey)
	if backupErr == nil && backup != nil {
		_ = backup.BackupID
		_ = backup.Status
		_ = backup.RowCount
		_ = backup.ObjectCount
		_ = backup.ObjectBytes
		if backup.ExpiresAt != nil {
			_ = *backup.ExpiresAt
		}
		if done, ok := drive9.AdminBackupDone(backup.Status); done {
			_ = ok
		}
		_, _ = credentialClient.AdminListBackups(ctx, tenantID, tidbCloudPublicKey, tidbCloudPrivateKey, 10, time.Time{})
		_, _ = credentialClient.AdminGetBackup(ctx, tenantID, backup.BackupID, tidbCloudPublicKey, tidbCloudPrivateKey)
		restore, restoreErr := credentialClient.AdminCreateRestore(ctx, tenantID, backup.BackupID, drive9.AdminRestoreCreateRequest{DisplayName: "restored-workspace"}, tidbCloudPublicKey, tidbCloudPrivateKey)
		if restoreErr == nil && restore != nil {
			_ = restore.RestoreID
			_ = restore.Status
			_ = restore.Source.TenantID
			_ = restore.Target.TenantID
			_ = restore.Target.DisplayName
			_ = restore.Target.APIKey
			if done, ok := drive9.AdminRestoreDone(restore.Status); done {
				_ = ok
			}
			_, _ = credentialClient.AdminListRestores(ctx, tenantID, backup.BackupID, tidbCloudPublicKey, tidbCloudPrivateKey)
			_, _ = credentialClient.AdminGetRestore(ctx, tenantID, backup.BackupID, restore.RestoreID, tidbCloudPublicKey, tidbCloudPrivateKey)
		}
		_ = credentialClient.AdminDeleteBackup(ctx, tenantID, backup.BackupID, tidbCloudPublicKey, tidbCloudPrivateKey)
	}
	setting, settingErr := credentialClient.AdminGetBackupSetting(ctx, tenantID, tidbCloudPublicKey, tidbCloudPrivateKey)
	if settingErr == nil && setting != nil {
		_ = setting.Retention.Days
	}
	_, _ = credentialClient.AdminSetBackupRetention(ctx, tenantID, 30, tidbCloudPublicKey, tidbCloudPrivateKey)

	_, _ = credentialClient.AdminGetObjectNamespace(ctx, tenantID, tidbCloudPublicKey, tidbCloudPrivateKey)
	_, _ = credentialClient.AdminSetObjectNamespace(ctx, tenantID, "customer-prefix", tidbCloudPublicKey, tidbCloudPrivateKey)
	_ = credentialClient.AdminClearObjectNamespace(ctx, tenantID, tidbCloudPublicKey, tidbCloudPrivateKey)

	fsClient := drive9.New(serverURL, "api-key")
	_, _ = fsClient.MintObjectCredentials(ctx, "s3://example/customer-prefix/a.txt", false)
}

func ExampleClient_AdminCreateBackupWithOptions() {
	c := drive9.New("https://drive9.example.com", "")
	// Override retention for this snapshot only, leaving the tenant setting intact.
	backup, err := c.AdminCreateBackupWithOptions(context.Background(), "tnt_abc123", drive9.AdminBackupCreateRequest{
		BackupName: "before-upgrade",
		Retention:  &drive9.AdminBackupRetention{Days: 14},
	}, "tidbcloud-public-key", "tidbcloud-private-key")
	if err != nil {
		return
	}
	fmt.Println(backup.BackupID, backup.BackupName)
}

func ExampleClient_eventsLayersGitAndJournal() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := drive9.New("https://drive9.example.com", "api-key")

	go c.WatchEvents(ctx, "agent-a", func(change *drive9.ChangeEvent, reset *drive9.ResetEvent) {})
	go c.WatchEventsWithLifecycle(ctx, "agent-a", func(change *drive9.ChangeEvent, reset *drive9.ResetEvent) {}, drive9.EventLifecycle{
		OnCurrent:      func(seq uint64) {},
		OnDisconnected: func(err error) {},
	})

	layer, err := c.CreateLayer(ctx, drive9.LayerCreateRequest{
		BaseRootPath: "/workspace/",
		Name:         "agent-a-work",
		ActorID:      "agent-a",
	})
	if err == nil {
		_, _ = c.ListLayers(ctx, drive9.LayerListOptions{Limit: 50})
		_, _ = c.ListAllLayers(ctx)
		_, _ = c.GetLayer(ctx, layer.LayerID)
		if published, verr := c.WithPublishedLayer(layer.LayerID); verr == nil {
			_, _ = published.StatCtx(ctx, "/") // Read with the consumer's credentials after publication.
		}
		if viewClient, verr := c.WithView(drive9.ViewBinding{LayerID: layer.LayerID}); verr == nil {
			_ = viewClient.ViewBinding()
			_ = viewClient.WriteCtx(ctx, "/workspace/note.txt", []byte("draft"))
			_, _ = viewClient.ReadCtx(ctx, "/workspace/note.txt")
		}
		if child, ferr := c.ForkLayer(ctx, layer.LayerID, drive9.LayerForkRequest{Name: "agent-a-child"}); ferr == nil {
			if lease, berr := c.BindLayerMount(ctx, child.LayerID, drive9.LayerMountBindRequest{
				MountID:       "mnt-1",
				OperationID:   "op-1",
				ExpectedFence: child.Fence,
			}); berr == nil {
				_, _ = c.RenewLayerMount(ctx, child.LayerID, drive9.LayerMountRenewRequest{
					MountID: "mnt-1",
					Fence:   lease.Fence,
				})
				_, _ = c.UnbindLayerMount(ctx, child.LayerID, drive9.LayerMountUnbindRequest{
					MountID: "mnt-1",
					Kind:    "fence",
					Fence:   lease.Fence,
				})
			}
			_, _ = c.DeleteLayer(ctx, child.LayerID, true)
		}
		_, _ = c.MergeLayer(ctx, layer.LayerID)
	}

	ws, err := c.UpsertGitWorkspace(ctx, drive9.GitWorkspaceRequest{
		RootPath:   "/repo/",
		RepoURL:    "https://github.com/mem9-ai/drive9.git",
		RemoteName: "origin",
		BranchName: "main",
	})
	if err == nil {
		_, _ = c.GetGitWorkspaceByRoot(ctx, "/repo/")
		_, _ = c.GetGitWorkspace(ctx, ws.WorkspaceID)
		_, _ = c.ListGitWorkspaces(ctx)
		// Existence-only index used by FUSE on-demand arming (not runtime content).
		_ = c.UpsertGitWorkspaceIndexEntry(ctx, drive9.GitWorkspaceIndexEntry{
			WorkspaceID:   ws.WorkspaceID,
			RootPath:      "/repo/",
			WorkspaceKind: "main",
		})
		_, _, _, _ = c.StatGitWorkspaceIndex(ctx)
		_, _, _ = c.ReadGitWorkspaceIndex(ctx)
		_ = c.ReplaceGitTree(ctx, ws.WorkspaceID, drive9.GitTreeReplaceRequest{
			CommitSHA: "abc123",
			Nodes: []drive9.GitTreeNode{{
				Path:      "README.md",
				Name:      "README.md",
				Kind:      "blob",
				Mode:      "100644",
				ObjectSHA: "blob-sha",
				SizeBytes: 9,
			}},
		})
		_, _ = c.ListGitTree(ctx, ws.WorkspaceID, "abc123")
		_, _ = c.UpsertGitState(ctx, ws.WorkspaceID, drive9.GitStateRequest{
			CheckpointCommit: "abc123",
			Content:          []byte("git state"),
		})
		_, _ = c.GetGitState(ctx, ws.WorkspaceID)
		pack, err := c.PutGitObjectPack(ctx, ws.WorkspaceID, drive9.GitObjectPackRequest{Content: []byte("pack")})
		if err == nil {
			_, _ = c.GetGitObjectPack(ctx, ws.WorkspaceID, pack.PackID)
		}
		_, _ = c.ListGitObjectPacks(ctx, ws.WorkspaceID)
		_, _ = c.PutGitOverlayEntry(ctx, ws.WorkspaceID, drive9.GitOverlayEntryRequest{
			Path:          "README.md",
			Op:            "upsert",
			Kind:          "blob",
			Content:       []byte("overlay"),
			SizeBytes:     7,
			BaseObjectSHA: "blob-sha",
		})
		_, _ = c.GetGitOverlayEntry(ctx, ws.WorkspaceID, "README.md")
		_, _ = c.ListGitOverlayEntries(ctx, ws.WorkspaceID)
		_, _ = c.RenameGitOverlayEntry(ctx, ws.WorkspaceID, drive9.GitOverlayRenameRequest{
			OpID:    "rn-cookbook-1",
			SrcPath: "README.md",
			DstPath: "README-renamed.md",
			DstEntry: drive9.GitOverlayEntryRequest{
				Path:    "README-renamed.md",
				Op:      "upsert",
				Kind:    "file",
				Mode:    "100644",
				Content: []byte("overlay"),
			},
		})
		_, _ = c.GetGitOverlayRenameStatus(ctx, ws.WorkspaceID, "rn-cookbook-1", "README.md", "README-renamed.md")
		_, _ = c.AbortGitOverlayRename(ctx, ws.WorkspaceID, drive9.GitOverlayRenameAbortRequest{
			OpID:    "rn-cookbook-1",
			SrcPath: "README.md",
			DstPath: "README-renamed.md",
			ExpectedSrc: &drive9.GitOverlayPrecondition{
				Exists:    true,
				Op:        "upsert",
				UpdatedAt: time.Now().UTC().Format(time.RFC3339Nano),
			},
		})
		// Prefer index removal before workspace delete so FUSE does not arm on a
		// stale existence signal. Examples intentionally ignore network errors.
		if err := c.RemoveGitWorkspaceIndexEntry(ctx, ws.WorkspaceID); err == nil {
			_ = c.DeleteGitWorkspace(ctx, ws.WorkspaceID)
		}
	}

	j, err := c.CreateJournal(ctx, journal.CreateRequest{
		Kind:  "agent",
		Title: "run-42",
		Actor: journal.Actor{Type: "agent", ID: "agent-a"},
	})
	if err == nil {
		_, _ = c.AppendJournalEntries(ctx, j.JournalID, "append-1", []journal.EntryInput{{
			Type:     "note",
			Status:   "done",
			Actor:    journal.Actor{Type: "agent", ID: "agent-a"},
			Subjects: []string{"run-42"},
			Summary:  json.RawMessage(`{"text":"completed step"}`),
		}})
		_, _ = c.ReadJournalEntries(ctx, j.JournalID, 0, 100)
		_, _ = c.SearchJournal(ctx, journal.SearchRequest{
			Type:     "note",
			Subjects: []string{"run-42"},
			Limit:    20,
		})
		_, _ = c.VerifyJournal(ctx, j.JournalID)
	}
}

func ExampleClient_publishAndReadTools() {
	ctx := context.Background()
	producer := drive9.New("https://drive9.example.com", "producer-api-key")
	consumer := drive9.New("https://drive9.example.com", "consumer-api-key")

	publication, err := producer.PublishLayer(ctx, "layer_01arz3ndektsv4rrffq69g5fav")
	if err != nil {
		return
	}
	frozen, err := consumer.WithPublishedLayer(publication.LayerID)
	if err == nil {
		_, _ = frozen.ListPublishedSmallDir(ctx, "/")
	}
}

func ExampleClient_listPublishedTools() {
	ctx := context.Background()
	c, err := drive9.New("https://drive9.example.com", "consumer-api-key").WithPublishedLayer("layer_01arz3ndektsv4rrffq69g5fav")
	if err != nil {
		return
	}
	const dir = "/src"
	page, err := c.LookupPublished(ctx, dir)
	if err != nil || !page.Entry.IsDir {
		return
	}
	listing, err := c.CompletePublishedLookup(ctx, dir, page)
	if err != nil {
		return
	}
	for _, entry := range listing.Entries {
		if entry.Name != "go.mod" || entry.IsDir || entry.Size > 50_000 {
			continue
		}
		files, err := c.ReadPublishedSmallBatch(ctx, listing.LayerID, dir, []drive9.FileInfo{entry}, 50_000, 50_000)
		if err != nil {
			return
		}
		for _, file := range files {
			if file.Complete {
				fmt.Print(string(file.Data))
			}
		}
		break
	}
}

func ExampleClient_openPublishedFile() {
	ctx := context.Background()
	c, err := drive9.New("https://drive9.example.com", "consumer-api-key").WithPublishedLayer("layer_01arz3ndektsv4rrffq69g5fav")
	if err != nil {
		return
	}
	const path = "/VERSION"

	info, err := c.StatCtx(ctx, path)
	if err != nil {
		return
	}
	if read, err := c.OpenPublishedRead(ctx, path, info.ResourceID); err == nil {
		buf := make([]byte, 4096)
		_, _ = read.ReadAt(ctx, buf, 0)
	}
	// OpenPublishedReadRange also retains any verified initial data the response supplies.
	if _, seed, err := c.OpenPublishedReadRange(ctx, path, info.ResourceID, info.Size, 4096); err == nil && len(seed.Inline) > 0 {
		fmt.Print(string(seed.Inline))
	}
}

func Example_errorHelpers() {
	var err error = &drive9.StatusError{StatusCode: http.StatusNotFound, Message: "not found"}
	_ = drive9.IsNotFound(err)

	err = &drive9.StatusError{StatusCode: http.StatusConflict, Message: "conflict"}
	_ = errors.Is(err, drive9.ErrConflict)

	_ = drive9.IsPresignExpired(err)
	_ = drive9.IsReadTargetNoRedirect(err)
}

func Example_localFileTransferShape() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "api-key")

	f, err := os.Open("artifact.bin")
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return
	}
	_, _ = c.WriteStreamWithSummary(ctx, "/artifacts/artifact.bin", f, info.Size(), func(part, total int, bytesUploaded int64) {})

	rc, err := c.ReadStream(ctx, "/artifacts/artifact.bin")
	if err != nil {
		return
	}
	defer func() { _ = rc.Close() }()
	_, _ = io.Copy(io.Discard, rc)
}

// Extent content layout v2: the server owns the block layout; reads fetch a
// block read plan (presigned GETs) and writes declare dirty 4 MiB blocks.
func ExampleClient_extentBlockDataPlane() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "api-key")

	// Read: a ranged GET returns the plan covering [start, end] (end < 0 is
	// open-ended). Non-extent files fail with ErrExtentNotServed.
	plan, err := c.GetExtentReadPlan(ctx, "/workspace/large.bin", 0, -1)
	if err == nil {
		for _, block := range plan.Blocks {
			if block.Zero {
				continue // hole
			}
			body, berr := c.FetchExtentBlockRange(ctx, block.URL, block.BlockOffset, block.Length)
			if berr == nil {
				_ = body.Close()
			}
		}
		if pinned, perr := c.ReadExtentPinned(ctx, "/workspace/large.bin", plan.ResourceID, plan.Revision, plan.Size); perr == nil {
			_ = pinned.Close()
		}
	}

	// Patch: declare one dirty block, upload it, and commit in one call.
	// The block's checksum is the sha256 of its bytes.
	buf := make([]byte, drive9.ExtentBlockSize)
	sum := sha256.Sum256(buf)
	chunk, off, _ := drive9.ChunkOffset(0)
	writePlan, err := c.InitiateExtentPatch(ctx, "/workspace/large.bin", int64(len(buf)),
		[]drive9.ExtentDirtyBlock{{Chunk: chunk, Off: off, Size: int64(len(buf)), Checksum: hex.EncodeToString(sum[:])}},
		-1)
	if err == nil && writePlan != nil {
		_ = writePlan.UploadID
	}
	_ = c.CommitExtentPatch(ctx, "/workspace/large.bin", int64(len(buf)),
		[]drive9.ExtentBlockWrite{{Chunk: chunk, Off: off, Data: buf}}, -1)

	// Fresh large extent file: one-call streaming upload with the same
	// revision contract as the classic write plane.
	data := bytes.NewReader(bytes.Repeat([]byte("z"), 9<<20))
	_ = c.WriteExtentStreamConditional(ctx, "/workspace/new.bin", data, int64(data.Len()), nil, -1)

	// Identity-bound variants: the publication also carries the expected
	// resource, so a same-revision replacement at the path cannot receive
	// the bytes (the server refuses with a conflict when it enforces the
	// header).
	bound := drive9.WithExpectedResource(ctx, "resource-id-of-large.bin")
	_ = c.WriteStreamConditionalExpectedResource(bound, "/workspace/large.bin",
		bytes.NewReader(buf), int64(len(buf)), nil, -1, "resource-id-of-large.bin")
	_, _ = c.InitiateExtentPatchExpectedResource(bound, "/workspace/large.bin", int64(len(buf)),
		[]drive9.ExtentDirtyBlock{{Chunk: chunk, Off: off, Size: int64(len(buf)), Checksum: hex.EncodeToString(sum[:])}},
		-1, "resource-id-of-large.bin")
	_ = c.CommitExtentPatchExpectedResource(bound, "/workspace/large.bin", int64(len(buf)),
		[]drive9.ExtentBlockWrite{{Chunk: chunk, Off: off, Data: buf}}, -1, "resource-id-of-large.bin")

	// Identity-only stat: the resource ID of whatever currently occupies
	// the path (cheap fencing check before a bound publication).
	_, _ = c.StatResourceID(ctx, "/workspace/large.bin")

	// Zero-byte extent creation, metadata-only / RMW extent resize, and
	// revision/resource-bound file deletion.
	rev, resID, _, _ := c.CreateExtentFileCreatedCtx(ctx, "/workspace/empty-extent.bin")
	_, _ = c.TruncateExtentConditional(ctx, "/workspace/empty-extent.bin", &drive9.StatResult{Revision: rev, ResourceID: resID}, 0)
	_ = c.DeleteFileConditionalCtx(ctx, "/workspace/empty-extent.bin", rev, resID)
	_ = c.DeleteFileIfMatchRevisionCtx(ctx, "/workspace/empty-extent.bin", rev, resID)
}

func ExampleClient_layerTransaction() {
	ctx := context.Background()
	c := drive9.New("https://drive9.example.com", "owner-api-key")

	err := c.Transaction(ctx, func(ctx context.Context, tx *drive9.Tx) error {
		if err := tx.Write(ctx, "/workspace/a.txt", []byte("staged-a")); err != nil {
			return err
		}
		return tx.Write(ctx, "/workspace/b.txt", []byte("staged-b"))
	})
	if err != nil {
		if drive9.IsMergeConflict(err) {
			fmt.Printf("merge conflict; re-read main and retry: %v\n", err)
			return
		}
		if drive9.IsTransactionOutcomeUnknown(err) {
			fmt.Printf("commit outcome unknown; inspect main before retrying: %v\n", err)
			return
		}
		fmt.Printf("transaction failed: %v\n", err)
		return
	}

	if err := c.TransactionWithOptions(ctx, drive9.TransactionOptions{
		BaseRootPath: "/workspace",
		TTLSeconds:   300,
	}, func(ctx context.Context, tx *drive9.Tx) error {
		return tx.Write(ctx, "/workspace/c.txt", []byte("staged-c"))
	}); err != nil {
		fmt.Printf("transaction with options failed: %v\n", err)
	}
}

func ExampleClient_adminMigration() {
	ctx := context.Background()
	targetAdmin := drive9.New("https://target.drive9.example.com", "")
	_, _ = targetAdmin.AdminAcceptMigrationPlan(ctx, drive9.AdminMigrationAcceptRequest{
		Credentials: drive9.AdminMigrationCredentials{
			PublicKey:  "target-tidbcloud-public-key",
			PrivateKey: "target-tidbcloud-private-key",
		},
		PlanID:       "plan-1",
		SourceRegion: "ap-beijing",
	})
}

func ExampleClient_v2Meta() {
	ctx := context.Background()
	c := drive9.New("https://api.drive9.example.com", "d9_example_key")
	view := drive9.V2MetaView{Kind: drive9.V2MetaViewMain}
	_, _ = c.V2MetaCapabilities(ctx, view)
	_, _ = c.V2MetaLookup(ctx, drive9.V2MetaLookupRequest{
		View:     view,
		ParentID: "root",
		Name:     "hello.txt",
	})
}

var coveredClientMethods = map[string]bool{
	"AbortGitOverlayRename":                  true,
	"AdminCreateBackup":                      true,
	"AdminCreateBackupWithOptions":           true,
	"AdminListBackups":                       true,
	"AdminGetBackup":                         true,
	"AdminDeleteBackup":                      true,
	"AdminCreateRestore":                     true,
	"AdminListRestores":                      true,
	"AdminGetRestore":                        true,
	"AdminGetBackupSetting":                  true,
	"AdminSetBackupRetention":                true,
	"AdminCreateTenant":                      true,
	"AdminCreateTenantPool":                  true,
	"AdminDeleteTenant":                      true,
	"AdminDeleteTenantPool":                  true,
	"AdminGetTenant":                         true,
	"AdminGetTenantEmbeddingConfig":          true,
	"AdminGetTenantLogs":                     true,
	"AdminListTenantEvents":                  true,
	"AdminGetTenantPool":                     true,
	"AdminPublishTenant":                     true,
	"AdminSetPublishVisibility":              true,
	"AdminListTenants":                       true,
	"AdminSetTenantQuota":                    true,
	"AdminGetTenantExtractConfig":            true,
	"AdminSetTenantExtractConfig":            true,
	"AdminSetTenantEmbeddingConfig":          true,
	"AdminClearObjectNamespace":              true,
	"AdminCreateObjectBackend":               true,
	"AdminDeleteObjectBackend":               true,
	"AdminGetObjectBackend":                  true,
	"AdminGetObjectNamespace":                true,
	"AdminListObjectBackends":                true,
	"AdminUpdateObjectBackend":               true,
	"AdminSetObjectNamespace":                true,
	"AdminUpdateTenantPool":                  true,
	"AppendJournalEntries":                   true,
	"AppendStream":                           true,
	"APIKey":                                 true,
	"ArchiveDir":                             true,
	"BaseURL":                                true,
	"BatchReadSmallCtx":                      true,
	"BatchStatCtx":                           true,
	"BatchWriteCtx":                          true,
	"BindLayerMount":                         true,
	"CachedBatchWriteModeSupported":          true,
	"CachedSmallFileThreshold":               true,
	"CancelRuntimeExecution":                 true,
	"CheckCreateModeSupport":                 true,
	"Chmod":                                  true,
	"ChmodCtx":                               true,
	"Copy":                                   true,
	"CopyCtx":                                true,
	"CreateFile":                             true,
	"CreateFileCtx":                          true,
	"CreateFileCreatedCtx":                   true,
	"CreateFileWithModeCtx":                  true,
	"CachedCompletionIdentitySupported":      true,
	"WarmCompletionIdentity":                 true,
	"CreateLayer":                            true,
	"DeleteLayer":                            true,
	"CreateJournal":                          true,
	"CreateExtentFileCreatedCtx":             true,
	"CreateVaultSecret":                      true,
	"Delete":                                 true,
	"DeleteCtx":                              true,
	"DeleteDirCtx":                           true,
	"DeleteFileConditionalCtx":               true,
	"DeleteFileIfMatchRevisionCtx":           true,
	"DeleteFileCtx":                          true,
	"DeleteGitWorkspace":                     true,
	"DeleteVaultSecret":                      true,
	"CommitExtentPatch":                      true,
	"CommitExtentPatchExpectedResource":      true,
	"InitiateExtentPatchExpectedResource":    true,
	"WriteStreamConditionalExpectedResource": true,
	"StatResourceID":                         true,
	"Exec":                                   true,
	"FetchExtentBlockRange":                  true,
	"ForkLayer":                              true,
	"DownloadDir":                            true,
	"DownloadDirCtx":                         true,
	"DownloadToFile":                         true,
	"DownloadToFileWithSummary":              true,
	"Find":                                   true,
	"FileTasks":                              true,
	"FileTasksCtx":                           true,
	"GetLayer":                               true,
	"GetExtentReadPlan":                      true,
	"GetGitObjectPack":                       true,
	"GetGitOverlayEntry":                     true,
	"GetGitOverlayRenameStatus":              true,
	"GetGitState":                            true,
	"GetGitWorkspace":                        true,
	"GetGitWorkspaceByRoot":                  true,
	"GetQuota":                               true,
	"GetRuntimeCapabilities":                 true,
	"GetTenantStatus":                        true,
	"Grep":                                   true,
	"Hardlink":                               true,
	"HardlinkCtx":                            true,
	"EnablePacingRetry":                      true,
	"IssueScopedToken":                       true,
	"IssueVaultGrant":                        true,
	"IssueVaultToken":                        true,
	"List":                                   true,
	"ListCtx":                                true,
	"ListWithOptionsCtx":                     true,
	"ListAllLayers":                          true,
	"ListLayers":                             true,
	"ListGitObjectPacks":                     true,
	"ListGitOverlayEntries":                  true,
	"ListGitTree":                            true,
	"ListGitWorkspaces":                      true,
	"ListReadableVaultSecrets":               true,
	"ListVaultSecrets":                       true,
	"MaxUploadBytes":                         true,
	"MergeLayer":                             true,
	"MintObjectCredentials":                  true,
	"Mkdir":                                  true,
	"MkdirCtx":                               true,
	"NewStreamWriter":                        true,
	"NewStreamWriterConditional":             true,
	"NewStreamWriterWithDescription":         true,
	"PatchFile":                              true,
	"PutGitObjectPack":                       true,
	"PutGitOverlayEntry":                     true,
	"QueryVaultAudit":                        true,
	"RawDelete":                              true,
	"RawGet":                                 true,
	"RawPost":                                true,
	"ReadExtentPinned":                       true,
	"ReadGitWorkspaceIndex":                  true,
	"Read":                                   true,
	"ReadAt":                                 true,
	"ReadAtCtx":                              true,
	"ReadCtx":                                true,
	"ReadJournalEntries":                     true,
	"ReadObjectRange":                        true,
	"ReadStream":                             true,
	"ReadStreamRange":                        true,
	"ReadVaultSecret":                        true,
	"ReadVaultSecretAsOwner":                 true,
	"ReadVaultSecretField":                   true,
	"ReadVaultSecretFieldAsOwner":            true,
	"RenewLayerMount":                        true,
	"ReplaceGitTree":                         true,
	"RemoveAll":                              true,
	"RemoveAllCtx":                           true,
	"RemoveGitWorkspaceIndexEntry":           true,
	"Rename":                                 true,
	"RenameCtx":                              true,
	"RenameGitOverlayEntry":                  true,
	"ResolveReadTarget":                      true,
	"ResumeUpload":                           true,
	"ResumeUploadWithSummary":                true,
	"ResumeUploadWithSummaryAndTags":         true,
	"ResumeUploadWithTags":                   true,
	"RefreshToken":                           true,
	"RevokeScopedToken":                      true,
	"RevokeScopedTokenByAPIKey":              true,
	"RevokeVaultGrant":                       true,
	"RevokeVaultToken":                       true,
	"SQL":                                    true,
	"SearchJournal":                          true,
	"SetActor":                               true,
	"SetMetadata":                            true,
	"SetMetadataCtx":                         true,
	"SetQuota":                               true,
	"SetSmallFileThresholdForTests":          true,
	"SmallFileThreshold":                     true,
	"Stat":                                   true,
	"StatCtx":                                true,
	"StatGitWorkspaceIndex":                  true,
	"StatMetadata":                           true,
	"StatMetadataCompat":                     true,
	"StatMetadataCompatCtx":                  true,
	"StatMetadataCtx":                        true,
	"Symlink":                                true,
	"SymlinkCtx":                             true,
	"Transaction":                            true,
	"TransactionWithOptions":                 true,
	"TruncateExtentConditional":              true,
	"UnbindLayerMount":                       true,
	"UpdateVaultSecret":                      true,
	"UpsertGitState":                         true,
	"UpsertGitWorkspace":                     true,
	"UpsertGitWorkspaceIndexEntry":           true,
	"VerifyJournal":                          true,
	"ViewBinding":                            true,
	"Warm":                                   true,
	"WatchEvents":                            true,
	"WatchEventsWithLifecycle":               true,
	"WithPublishedLayer":                     true,
	"WithView":                               true,
	"Write":                                  true,
	"WriteCtx":                               true,
	"WriteCtxConditional":                    true,
	"WriteCtxConditionalWithDescription":     true,
	"WriteCtxConditionalWithRevision":        true,
	"WriteCtxConditionalWithTags":            true,
	"WriteMultipartStreamConditional":        true,
	"WriteStream":                            true,
	"WriteStreamConditional":                 true,
	"WriteStreamConditionalWithOptions":      true,
	"WriteStreamWithSummary":                 true,
	"WriteStreamWithSummaryAndDescription":   true,
	"WriteStreamWithSummaryAndTags":          true,
	"WriteStreamWithTags":                    true,
	"InitiateExtentPatch":                    true,
	"WriteExtentStreamConditional":           true,

	// Migration V1 client contract.
	"BatchStatWithOptionsCtx":                               true,
	"AdminAcceptMigrationPlan":                              true,
	"AdminCreateMigrationBatch":                             true,
	"AdminGenerateToken":                                    true,
	"AdminGetMigrationBatch":                                true,
	"AdminGetMigrationTenant":                               true,
	"AdminGetMigrationTenantState":                          true,
	"AdminListMigrationTenants":                             true,
	"AdminPauseMigration":                                   true,
	"AdminResumeMigration":                                  true,
	"AdminRollbackMigration":                                true,
	"AdminStartMigration":                                   true,
	"DeleteMountLease":                                      true,
	"GetMigrationCapabilities":                              true,
	"GetMigrationState":                                     true,
	"GetMigrationTenantID":                                  true,
	"HeartbeatMountLease":                                   true,
	"MountBootstrap":                                        true,
	"PostMigrationEvent":                                    true,
	"RegisterMountLease":                                    true,
	"WarmMountStatus":                                       true,
	"WatchAdminMigrationEvents":                             true,
	"WriteStreamConditionalWithChecksum":                    true,
	"WriteStreamConditionalWithChecksumAndPreCompleteCheck": true,
	"FindCtx": true,
	"GrepCtx": true,

	"CompletePublishedLookup": true,

	"ListPublishedSmallDir":  true,
	"LookupPublished":        true,
	"OpenPublishedRead":      true,
	"OpenPublishedReadRange": true,
	"PublishLayer":           true,

	"ReadPublishedSmallBatch": true,

	// V2 inode-based metadata and data plane client contract.
	"V2MetaAllocWrite":          true,
	"V2MetaAllocWriteRefresh":   true,
	"V2MetaAppend":              true,
	"V2MetaBatchCreate":         true,
	"V2MetaBatchRead":           true,
	"V2MetaPublishedBatchRead":  true,
	"V2MetaCapabilities":        true,
	"V2MetaCommitWrite":         true,
	"V2MetaCopyRange":           true,
	"V2MetaCreate":              true,
	"V2MetaFetchPresignedRange": true,
	"V2MetaGetAttr":             true,
	"V2MetaLink":                true,
	"V2MetaLookup":              true,
	"V2MetaMkdir":               true,
	"V2MetaPutPresignedBlock":   true,
	"V2MetaReadDir":             true,
	"V2MetaReadLink":            true,
	"V2MetaReadPlan":            true,
	"V2MetaRenameDir":           true,
	"V2MetaRenameFile":          true,
	"V2MetaRmdir":               true,
	"V2MetaSetAttr":             true,
	"V2MetaSymlink":             true,
	"V2MetaUnlink":              true,
}

func TestClientMethodExampleCoverage(t *testing.T) {
	clientType := reflect.TypeOf((*drive9.Client)(nil))
	var missing []string
	for i := 0; i < clientType.NumMethod(); i++ {
		method := clientType.Method(i)
		if method.PkgPath != "" {
			continue
		}
		if !coveredClientMethods[method.Name] {
			missing = append(missing, method.Name)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("SDK cookbook missing Client method examples: %s", strings.Join(missing, ", "))
	}
}

func TestStreamWriterMethodExampleCoverage(t *testing.T) {
	covered := map[string]bool{
		"Abort":     true,
		"Complete":  true,
		"Started":   true,
		"WritePart": true,
	}
	streamType := reflect.TypeOf((*drive9.StreamWriter)(nil))
	var missing []string
	for i := 0; i < streamType.NumMethod(); i++ {
		method := streamType.Method(i)
		if method.PkgPath != "" {
			continue
		}
		if !covered[method.Name] {
			missing = append(missing, method.Name)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Fatalf("SDK cookbook missing StreamWriter method examples: %s", strings.Join(missing, ", "))
	}
}
