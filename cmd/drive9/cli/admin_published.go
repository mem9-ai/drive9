package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/mem9-ai/drive9/pkg/client"
	"github.com/mem9-ai/drive9/pkg/publishedfs"
)

type adminTenantCreateLegacyJSON struct {
	TenantID      string `json:"tenant_id"`
	APIKey        string `json:"api_key"`
	Status        string `json:"status"`
	CloudProvider string `json:"cloud_provider,omitempty"`
	Region        string `json:"region,omitempty"`
}

func adminPublishedFlag(fs *flag.FlagSet, seen map[string]bool, name string, dst *string) {
	fs.Func(name, "", func(value string) error {
		if seen[name] {
			return fmt.Errorf("--%s specified multiple times", name)
		}
		seen[name] = true
		*dst = value
		return nil
	})
}

func adminPublishedCommonFlags(fs *flag.FlagSet, seen map[string]bool, server, region, publicKey, privateKey *string) {
	adminPublishedFlag(fs, seen, "server", server)
	adminPublishedFlag(fs, seen, "region-code", region)
	adminPublishedFlag(fs, seen, "tidbcloud-public-key", publicKey)
	adminPublishedFlag(fs, seen, "tidbcloud-private-key", privateKey)
}

func adminPublishedHelp(err error, usage string) (bool, error) {
	if !errors.Is(err, flag.ErrHelp) {
		return false, err
	}
	_, _ = fmt.Fprint(os.Stdout, usage)
	return true, nil
}

func adminTenantPublish(args []string) error {
	fs := flag.NewFlagSet("admin tenant publish", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var tenantID, server, region, publicKey, privateKey string
	var asJSON bool
	seen := map[string]bool{}
	adminPublishedFlag(fs, seen, "tenant-id", &tenantID)
	adminPublishedCommonFlags(fs, seen, &server, &region, &publicKey, &privateKey)
	fs.BoolVar(&asJSON, "json", false, "")
	if err := fs.Parse(normalizeHelpFlags(args, fs)); err != nil {
		if help, herr := adminPublishedHelp(err, adminTenantPublishUsage()); help || herr != nil {
			return herr
		}
	}
	if fs.NArg() != 0 {
		return errors.New("usage: drive9 admin tenant publish --tenant-id ID [flags]")
	}
	if err := rejectEmptyFlag("tenant-id", tenantID, flagProvided(fs, "tenant-id")); err != nil {
		return err
	}
	for _, check := range []struct {
		name  string
		value string
	}{{"server", server}, {"region-code", region}, {"tidbcloud-public-key", publicKey}, {"tidbcloud-private-key", privateKey}} {
		if err := rejectEmptyFlag(check.name, check.value, flagProvided(fs, check.name)); err != nil {
			return err
		}
	}
	if err := publishedfs.ValidateID(tenantID); err != nil {
		return fmt.Errorf("--tenant-id: %w", err)
	}
	target, err := resolveAdminTenantTarget(server, region, tenantID, publicKey, privateKey)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintln(os.Stderr, publishWarning)
	out, err := client.New(target.Server, "").AdminPublishTenant(context.Background(),
		target.TenantID, target.PublicKey, target.PrivateKey)
	if err != nil {
		return adminPublishedAPIError("publish admin tenant", err)
	}
	if asJSON {
		return writeAdminJSON(out)
	}
	return printAdminTenantPublishResponse(out)
}

func adminTenantRestoreJobs(args []string) error {
	fs := flag.NewFlagSet("admin tenant restore-jobs", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var tenantID, restoreID, server, region, publicKey, privateKey string
	var asJSON bool
	seen := map[string]bool{}
	adminPublishedFlag(fs, seen, "tenant-id", &tenantID)
	adminPublishedFlag(fs, seen, "restore-id", &restoreID)
	adminPublishedCommonFlags(fs, seen, &server, &region, &publicKey, &privateKey)
	fs.BoolVar(&asJSON, "json", false, "")
	if err := fs.Parse(normalizeHelpFlags(args, fs)); err != nil {
		if help, herr := adminPublishedHelp(err, adminTenantRestoreJobsUsage()); help || herr != nil {
			return herr
		}
	}
	if fs.NArg() != 0 {
		return errors.New("usage: drive9 admin tenant restore-jobs --tenant-id SOURCE --restore-id ID [flags]")
	}
	if err := rejectEmptyFlag("tenant-id", tenantID, flagProvided(fs, "tenant-id")); err != nil {
		return err
	}
	if err := rejectEmptyFlag("restore-id", restoreID, flagProvided(fs, "restore-id")); err != nil {
		return err
	}
	for _, check := range []struct {
		name  string
		value string
	}{{"server", server}, {"region-code", region}, {"tidbcloud-public-key", publicKey}, {"tidbcloud-private-key", privateKey}} {
		if err := rejectEmptyFlag(check.name, check.value, flagProvided(fs, check.name)); err != nil {
			return err
		}
	}
	if err := publishedfs.ValidateID(tenantID); err != nil {
		return fmt.Errorf("--tenant-id: %w", err)
	}
	if err := publishedfs.ValidateRestoreID(restoreID); err != nil {
		return fmt.Errorf("--restore-id: %w", err)
	}
	target, err := resolveAdminTenantTarget(server, region, tenantID, publicKey, privateKey)
	if err != nil {
		return err
	}
	out, err := client.New(target.Server, "").AdminGetTenantRestoreJob(context.Background(),
		target.TenantID, restoreID, target.PublicKey, target.PrivateKey)
	if err != nil {
		return adminPublishedAPIError("get admin tenant restore job", err)
	}
	if asJSON {
		return writeAdminJSON(out)
	}
	return printAdminTenantRestoreJob(out)
}

func writeAdminJSON(value any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(value)
}

func printAdminTenantCreateFromPublishedResponse(out *client.AdminTenantCreateResponse) error {
	if out == nil {
		return errors.New("admin tenant create response is empty")
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "TENANT_ID\tDISPLAY_NAME\tTENANT_STATUS\tFROM_PUBLISHED\tRESTORE_ID\tAPI_KEY")
	apiKey := out.APIKey
	if apiKey == "" {
		apiKey = "(not returned on replay)"
	}
	_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", out.TenantID, emptyAsDash(out.DisplayName),
		out.Status, out.FromPublished, out.RestoreID, apiKey)
	if err := w.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprintf(os.Stdout,
		"target %s tenant status=%s; job status is reported separately by: drive9 admin tenant restore-jobs --tenant-id %s --restore-id %s\n",
		out.TenantID, out.Status, out.FromPublished, out.RestoreID)
	return err
}

func printAdminTenantPublishResponse(out *client.AdminTenant) error {
	if out == nil {
		return errors.New("admin publish response is empty")
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "TENANT_ID\tSTATUS\tKIND")
	_, _ = fmt.Fprintf(w, "%s\t%s\t%s\n", out.TenantID, out.Status, out.Kind)
	if err := w.Flush(); err != nil {
		return err
	}
	_, err := fmt.Fprintln(os.Stdout,
		"Publication is permanent: the entire Drive Main is read-only and existing keys and mounts retain only their authorized reads.")
	return err
}

func printAdminTenantRestoreJob(out *client.AdminRestore) error {
	if out == nil {
		return errors.New("admin restore job response is empty")
	}
	_, _ = fmt.Fprintf(os.Stdout, "restore job %s status=%s\n", out.RestoreID, out.Status)
	if err := printAdminRestoreRows([]client.AdminRestore{*out}); err != nil {
		return err
	}
	if out.Phase != "" {
		_, _ = fmt.Fprintf(os.Stdout, "phase: %s\n", out.Phase)
	}
	if out.LastError != "" {
		_, _ = fmt.Fprintf(os.Stdout, "last_error: %s\n", out.LastError)
	}
	return nil
}

func sourcedCreateError(source, requestID string, err error) error {
	cause := adminPublishedAPIError("create admin tenant", err)
	restoreID, _ := publishedfs.RestoreIDForRequest(requestID) // Validated before submission.
	query := fmt.Sprintf("drive9 admin tenant restore-jobs --tenant-id %s --restore-id %s", source, restoreID)
	var status *client.StatusError
	hint := "check " + query + " or retry with the same request ID (--request-id " + requestID + ")"
	if errors.As(err, &status) {
		switch {
		case status.StatusCode == 409 && status.Code == "CLONE_FAILED":
			hint = "clone failed. For a new attempt use a new request ID. The name can be reused subject to availability and quota"
		case status.StatusCode == 409 && status.Code == "TENANT_STATE_CONFLICT":
			hint = "verify the outcome with " + query
		case status.StatusCode == 404:
			hint = "check current permissions and the original request with " + query
		case status.StatusCode < 500 && status.StatusCode != 408:
			hint = "check the original request before changing it"
		}
	}
	return fmt.Errorf("%w (request_id=%s) — %s", cause, requestID, hint)
}

func adminPublishedAPIError(action string, err error) error {
	var statusErr *client.StatusError
	if errors.As(err, &statusErr) {
		msg := strings.TrimSpace(statusErr.Message)
		if msg == "" {
			msg = statusErr.Error()
		}
		if statusErr.StatusCode == 409 {
			switch statusErr.Code {
			case "PUBLISH_ACTIVE_MOUNT":
				msg += ". Drive remains active. Finish writes, flush and unmount every writable mount, then retry manually after lease release or expiry"
			case "PUBLISH_BUSY":
				msg += ". The freeze was rolled back. Retry manually after in-flight writes finish"
			case "TENANT_STATE_CONFLICT":
				msg += ". Check the current drive status"
			}
		}
		if statusErr.Code != "" {
			return fmt.Errorf("%s failed (HTTP %d, code %s): %s", action, statusErr.StatusCode, statusErr.Code, msg)
		}
		return fmt.Errorf("%s failed (HTTP %d): %s", action, statusErr.StatusCode, msg)
	}
	return fmt.Errorf("%s failed: %w", action, err)
}

const publishWarning = "Publishing the entire Main is irreversible. Check hidden files and credentials. Finish all writes, flush and unmount every writable mount first."

func adminTenantPublishUsage() string {
	return `usage: drive9 admin tenant publish --tenant-id ID [flags]

` + publishWarning + `
Read-only mounts can stay connected. The same Tenant ID remains read-only.
Use "admin tenant create --from-published" for a writable successor.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   Drive to publish
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON

example:
  drive9 admin tenant publish --tenant-id A --region-code aws-ap-southeast-1 --json`
}

func adminTenantRestoreJobsUsage() string {
	return `usage: drive9 admin tenant restore-jobs --tenant-id SOURCE --restore-id ID [flags]

Show one sourced Admin Create ("--from-published") job. SOURCE is the published
Drive ID A. The job status is separate from the target Tenant status: ready
means copying and target activation committed.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   source Drive (A)
  --restore-id ID                  restore job ID (rs_...)
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --json                           output result as JSON

example:
  drive9 admin tenant restore-jobs --tenant-id A \
    --restore-id rs_1234567812344234a234123456789abc \
    --region-code aws-ap-southeast-1 --json`
}
