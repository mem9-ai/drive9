package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

const publicationFlags = `
flags:
  --tenant-id ID                Shared Live filesystem ID
  --server URL                  server URL (default: active context server)
  --region-code CODE            select server region, ignored when --server is set
  --tidbcloud-public-key KEY    TiDB Cloud public key
  --tidbcloud-private-key KEY   TiDB Cloud private key
  --json                        output result as JSON`

const publishUsage = `usage: drive9 admin tenant publish --tenant-id ID [flags]

Publishing a Shared Live filesystem is irreversible. It keeps its ID and
becomes permanently read-only. Finish uploads and restores, stop writes,
and flush and unmount all writable mounts first.

New publications are visible within the owning organization. Repeating
publish preserves the current visibility. Use set-visibility separately
to expand access across organizations.

Example: drive9 admin tenant publish --tenant-id fs_001 --json
` + publicationFlags

const setVisibilityUsage = `usage: drive9 admin tenant set-visibility --tenant-id ID --visibility region [flags]

Only --visibility region is supported. The change from org to region is
irreversible. It cannot be reverted to org. The filesystem must already
be published and remains read-only. This command never runs publish.

Requires authorized organization-level credentials from the owning official
organization (OpenAPI: org:owner). Project credentials are not accepted.
Eligible authenticated consumers in any organization in this region can
bind and read the filesystem using its ID. Consumers pay for their reads.

Example: drive9 admin tenant set-visibility --tenant-id fs_001 --visibility region --json
` + publicationFlags

// Bound the body read as well as the wait for response headers.
var adminPublicationTimeout = time.Minute

func adminTenantPublication(action string, args []string) error {
	// Reject inline keys before a missing flag value can consume one as a URL.
	for _, arg := range args {
		name, _, inline := strings.Cut(arg, "=")
		if inline && (name == "--tidbcloud-private-key" || name == "--tidbcloud-public-key") {
			return fmt.Errorf("use %s KEY with a separate argument", name)
		}
	}
	usage := publishUsage
	if action == "set-visibility" {
		usage = setVisibilityUsage
	}
	id, server, pub, priv, asJSON, err := parseAdminTenantIDCommand(args, usage, action)
	if errors.Is(err, errHelpRequested{}) {
		return nil
	}
	if err != nil {
		return err
	}
	c := client.New(server, "")
	ctx, cancel := context.WithTimeout(context.Background(), adminPublicationTimeout)
	defer cancel()
	var out *client.AdminTenant
	if action == "publish" {
		out, err = c.AdminPublishTenant(ctx, id, pub, priv)
	} else {
		out, err = c.AdminSetPublishVisibility(ctx, id, "region", pub, priv)
	}
	if err != nil {
		return publicationError(action, id, server, err)
	}
	if asJSON {
		return writeJSON(out)
	}
	if action == "set-visibility" {
		return printAdminTenantTable([]client.AdminTenant{*out}, false)
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintf(w, "TENANT_ID\tSTATUS\tKIND\n%s\t%s\t%s\n", out.TenantID, out.Status, out.Kind)
	return w.Flush()
}

func publicationError(action, id, server string, err error) error {
	getCommand := fmt.Sprintf("drive9 admin tenant get --tenant-id %s --server '%s' --json", id, strings.ReplaceAll(server, "'", "'\\''"))
	detail := strings.TrimPrefix(err.Error(), client.ErrPublishOutcomeUnknown.Error()+": ")
	var status *client.StatusError
	if errors.As(err, &status) {
		detail = fmt.Sprintf("HTTP %d %s: %s", status.StatusCode, status.Code, status.Message)
		switch status.StatusCode {
		case http.StatusUnauthorized:
			detail += ". Check TiDB Cloud credentials"
		case http.StatusForbidden:
			if action == "set-visibility" {
				detail += ". Requires organization-level access in the authorized official organization"
			} else {
				detail += ". Check tenant management permissions"
			}
		case http.StatusNotFound:
			if status.Code == "not_enabled" {
				detail += ". New publications are disabled on this server"
			} else {
				detail += ". Check the tenant ID, server and API support"
			}
		case http.StatusConflict:
			if action == "set-visibility" {
				detail += ". Only a published Shared Live filesystem is eligible"
			} else if status.Code == "PUBLISH_IN_PROGRESS" || status.Code == "TENANT_STATE_CONFLICT" {
				if status.Code == "TENANT_STATE_CONFLICT" {
					detail += ". Check that this is an eligible Shared Live filesystem"
				}
				detail += ". Check status before retrying: " + getCommand
			}
		}
	}
	if errors.Is(err, client.ErrPublishOutcomeUnknown) {
		field := "status"
		if action == "set-visibility" {
			field = "publish_visibility"
		}
		return fmt.Errorf("%s outcome unknown: %s\nCheck %s before retrying: %s", action, detail, field, getCommand)
	}
	return fmt.Errorf("%s: %s", action, detail)
}
