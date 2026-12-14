package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mem9-ai/drive9/pkg/client"
)

// adminTenantEventMaxLimit mirrors the server's page cap so an over-limit flag
// fails locally instead of being silently clamped by the server.
const adminTenantEventMaxLimit = 200

// adminTenantEventStatuses is the outcome vocabulary the server accepts for
// --status, in lifecycle order. The CLI validates it locally because a typo
// would otherwise cost a round-trip, and the server's 400 lists nothing.
var adminTenantEventStatuses = []string{"started", "succeeded", "failed", "cancelled", "skipped"}

// adminTenantEventTypes documents the event types the server records. The CLI
// deliberately does not validate --type against it: a newer server may record a
// type this build does not know, and the server already rejects an unknown one
// with a 400.
var adminTenantEventTypes = []string{
	"EventCreateFilesystem",
	"EventDeleteFilesystem",
	"EventUpdateFilesystem",
	"EventUpdateFilesystemQuota",
	"EventUpdateFilesystemProject",
	"EventUpdateFilesystemExtractConfig",
	"EventUpdateFilesystemEmbeddingConfig",
	"EventUpdateFilesystemObjectNamespace",
	"EventDeleteFilesystemObjectNamespace",
	"EventGenerateFilesystemToken",
	"EventRevokeFilesystemToken",
	"EventActivateFilesystemToken",
	"EventDeactivateFilesystemToken",
	"EventUpdateMigrationFilesystemState",
}

// adminTenantEventsOptions is one parsed `drive9 admin tenant events` call.
type adminTenantEventsOptions struct {
	Request client.AdminTenantEventsRequest
	Server  string
	// All follows next_before_id until the log is drained and prints one merged
	// response instead of a single page.
	All    bool
	AsJSON bool
}

// adminTenantEvents implements `drive9 admin tenant events`, which reads one
// filesystem's change log through the admin API.
func adminTenantEvents(args []string) error {
	opts, err := parseAdminTenantEventsCommand(args)
	if err != nil {
		if errors.Is(err, errHelpRequested{}) {
			return nil
		}
		return err
	}
	resp, err := runAdminTenantEventWalk(client.New(opts.Server, ""), opts)
	if err != nil {
		return err
	}
	if opts.AsJSON {
		return writeJSON(resp)
	}
	return printAdminTenantEvents(resp)
}

// runAdminTenantEventWalk reads the log, following the cursor when --all is set.
// One loop serves both modes so the single-page and the walk paths share the same
// request, error and cursor-progression checks.
func runAdminTenantEventWalk(c *client.Client, opts adminTenantEventsOptions) (*client.AdminTenantEventsResponse, error) {
	request := opts.Request
	if opts.All && request.Limit == 0 {
		// The walk's cost is the number of pages, so ask for the largest page the
		// server serves when the caller did not choose one.
		request.Limit = adminTenantEventMaxLimit
	}
	cursor := request.BeforeID
	var merged *client.AdminTenantEventsResponse
	for {
		query := request
		query.BeforeID = cursor
		page, err := c.AdminListTenantEvents(context.Background(), query)
		if err != nil {
			return nil, quotaAPIError("list tenant events", err)
		}
		if page == nil {
			return nil, fmt.Errorf("admin tenant events response is empty")
		}
		if merged == nil {
			merged = page
		} else {
			merged.Events = append(merged.Events, page.Events...)
		}
		if !opts.All || page.NextBeforeID == 0 {
			break
		}
		// A cursor that does not move would append the same page twice and then
		// report a partial walk as the whole log, so it is an error rather than a
		// quiet stop.
		if cursor > 0 && page.NextBeforeID >= cursor {
			return nil, fmt.Errorf("event log pagination did not advance: next cursor %d after %d", page.NextBeforeID, cursor)
		}
		cursor = page.NextBeforeID
	}
	if opts.All {
		// The merged page is the whole matching log, so there is no page to follow.
		merged.NextBeforeID = 0
	}
	return merged, nil
}

func parseAdminTenantEventsCommand(args []string) (adminTenantEventsOptions, error) {
	usage := adminTenantEventsUsage()
	var (
		serverFlag          string
		serverGiven         bool
		regionCodeFlag      string
		regionCodeGiven     bool
		publicKeyFlag       string
		publicKeyGiven      bool
		privateKeyFlag      string
		privateKeyGiven     bool
		tenantID            string
		tenantGiven         bool
		types               []string
		typeGiven           bool
		status              string
		statusGiven         bool
		author              string
		authorGiven         bool
		authorContains      string
		authorContainsGiven bool
		startTimeRaw        string
		startTimeGiven      bool
		endTimeRaw          string
		endTimeGiven        bool
		limit               int
		beforeID            uint64
		all                 bool
		asJSON              bool
	)
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "-h", "-help", "--help", "help":
			_, _ = fmt.Fprintln(os.Stdout, usage)
			return adminTenantEventsOptions{}, errHelpRequested{}
		case "--server":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--server requires an argument")
			}
			i++
			serverFlag = args[i]
			serverGiven = true
		case "--region-code":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--region-code requires an argument")
			}
			i++
			regionCodeFlag = args[i]
			regionCodeGiven = true
		case "--tenant-id":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--tenant-id requires an argument")
			}
			i++
			tenantID = args[i]
			tenantGiven = true
		case "--tidbcloud-public-key":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--tidbcloud-public-key requires an argument")
			}
			i++
			publicKeyFlag = args[i]
			publicKeyGiven = true
		case "--tidbcloud-private-key":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--tidbcloud-private-key requires an argument")
			}
			i++
			privateKeyFlag = args[i]
			privateKeyGiven = true
		case "--type":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--type requires an argument")
			}
			i++
			typeGiven = true
			// Both spellings the server accepts: a repeated flag and one
			// comma-joined value.
			for _, part := range strings.Split(args[i], ",") {
				if part = strings.TrimSpace(part); part != "" {
					types = append(types, part)
				}
			}
		case "--status":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--status requires an argument")
			}
			i++
			status = strings.TrimSpace(args[i])
			statusGiven = true
		case "--author":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--author requires an argument")
			}
			i++
			author = strings.TrimSpace(args[i])
			authorGiven = true
		case "--author-contains":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--author-contains requires an argument")
			}
			i++
			authorContains = strings.TrimSpace(args[i])
			authorContainsGiven = true
		case "--start-time":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--start-time requires an argument")
			}
			i++
			startTimeRaw = strings.TrimSpace(args[i])
			startTimeGiven = true
		case "--end-time":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--end-time requires an argument")
			}
			i++
			endTimeRaw = strings.TrimSpace(args[i])
			endTimeGiven = true
		case "--limit":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--limit requires an argument")
			}
			i++
			v, err := strconv.Atoi(strings.TrimSpace(args[i]))
			if err != nil || v <= 0 {
				return adminTenantEventsOptions{}, fmt.Errorf("--limit must be a positive integer")
			}
			if v > adminTenantEventMaxLimit {
				return adminTenantEventsOptions{}, fmt.Errorf("--limit must be at most %d", adminTenantEventMaxLimit)
			}
			limit = v
		case "--before-id":
			if i+1 >= len(args) {
				return adminTenantEventsOptions{}, fmt.Errorf("--before-id requires an argument")
			}
			i++
			v, err := strconv.ParseUint(strings.TrimSpace(args[i]), 10, 64)
			if err != nil || v == 0 {
				return adminTenantEventsOptions{}, fmt.Errorf("--before-id must be a positive integer")
			}
			beforeID = v
		case "--all":
			all = true
		case "--json":
			asJSON = true
		default:
			return adminTenantEventsOptions{}, fmt.Errorf("unknown flag %q\n%s", args[i], usage)
		}
	}
	// A flag set to an empty value is a shell bug, not "no filter": treating it as
	// omitted would return the whole unfiltered log to a script that asked for a
	// dialed-down view.
	for _, empty := range []struct {
		name  string
		given bool
	}{
		{name: "type", given: typeGiven && len(types) == 0},
		{name: "status", given: statusGiven && status == ""},
		{name: "author", given: authorGiven && author == ""},
		{name: "author-contains", given: authorContainsGiven && authorContains == ""},
		{name: "start-time", given: startTimeGiven && startTimeRaw == ""},
		{name: "end-time", given: endTimeGiven && endTimeRaw == ""},
	} {
		if err := rejectEmptyOption(empty.name, "", empty.given); err != nil {
			return adminTenantEventsOptions{}, err
		}
	}
	if status != "" && !adminTenantEventStatusKnown(status) {
		return adminTenantEventsOptions{}, fmt.Errorf("--status must be one of %s", strings.Join(adminTenantEventStatuses, ", "))
	}
	var startTime, endTime *time.Time
	if startTimeRaw != "" {
		parsed, ok := parseAdminTenantEventTime(startTimeRaw)
		if !ok {
			return adminTenantEventsOptions{}, fmt.Errorf("--start-time must be an RFC3339 timestamp such as 2026-01-02T03:04:05Z")
		}
		startTime = &parsed
	}
	if endTimeRaw != "" {
		parsed, ok := parseAdminTenantEventTime(endTimeRaw)
		if !ok {
			return adminTenantEventsOptions{}, fmt.Errorf("--end-time must be an RFC3339 timestamp such as 2026-01-02T03:04:05Z")
		}
		endTime = &parsed
	}
	if startTime != nil && endTime != nil && startTime.After(*endTime) {
		return adminTenantEventsOptions{}, fmt.Errorf("--start-time must not be after --end-time")
	}
	if err := rejectEmptyFlag("server", strings.TrimSpace(serverFlag), serverGiven); err != nil {
		return adminTenantEventsOptions{}, err
	}
	if err := rejectEmptyFlag("region-code", strings.TrimSpace(regionCodeFlag), regionCodeGiven); err != nil {
		return adminTenantEventsOptions{}, err
	}
	if err := rejectEmptyFlag("tenant-id", strings.TrimSpace(tenantID), tenantGiven); err != nil {
		return adminTenantEventsOptions{}, err
	}
	if err := rejectEmptyFlag("tidbcloud-public-key", strings.TrimSpace(publicKeyFlag), publicKeyGiven); err != nil {
		return adminTenantEventsOptions{}, err
	}
	if err := rejectEmptyFlag("tidbcloud-private-key", strings.TrimSpace(privateKeyFlag), privateKeyGiven); err != nil {
		return adminTenantEventsOptions{}, err
	}
	target, err := resolveAdminTenantTarget(serverFlag, regionCodeFlag, tenantID, publicKeyFlag, privateKeyFlag)
	if err != nil {
		return adminTenantEventsOptions{}, err
	}
	return adminTenantEventsOptions{
		Request: client.AdminTenantEventsRequest{
			TenantID:       target.TenantID,
			PublicKey:      target.PublicKey,
			PrivateKey:     target.PrivateKey,
			Types:          types,
			Status:         status,
			Author:         author,
			AuthorContains: authorContains,
			StartTime:      startTime,
			EndTime:        endTime,
			Limit:          limit,
			BeforeID:       beforeID,
		},
		Server: target.Server,
		All:    all,
		AsJSON: asJSON,
	}, nil
}

// parseAdminTenantEventTime parses an RFC3339 event-log bound. time.Parse
// accepts numeric offsets RFC3339 forbids (hour > 23 or minute > 59), which
// would silently shift the window once the SDK converts it to UTC; reject them
// here so the CLI only forwards a well-formed instant.
func parseAdminTenantEventTime(raw string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	if !strings.HasSuffix(raw, "Z") {
		sign := strings.LastIndexAny(raw, "+-")
		if sign < 0 || sign+6 != len(raw) {
			return time.Time{}, false
		}
		hours, errHours := strconv.Atoi(raw[sign+1 : sign+3])
		minutes, errMinutes := strconv.Atoi(raw[sign+4 : sign+6])
		if errHours != nil || errMinutes != nil || hours > 23 || minutes > 59 {
			return time.Time{}, false
		}
	}
	return t, true
}

func adminTenantEventStatusKnown(status string) bool {
	for _, known := range adminTenantEventStatuses {
		if status == known {
			return true
		}
	}
	return false
}

func printAdminTenantEvents(resp *client.AdminTenantEventsResponse) error {
	if len(resp.Events) == 0 {
		_, _ = fmt.Fprintln(os.Stderr, "no events match this query")
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tTIME\tTYPE\tSTATUS\tAUTHOR\tSUMMARY")
	for _, event := range resp.Events {
		_, _ = fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\t%s\n",
			event.ID,
			event.CreatedAt.UTC().Format(time.RFC3339),
			event.Type,
			event.Status,
			emptyAsDash(event.Author),
			event.Summary,
		)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	// An event recorded between the page read and its count can make the count
	// smaller than the page; never print "shown 5 of 4".
	total := resp.Total
	if int64(len(resp.Events)) > total {
		total = int64(len(resp.Events))
	}
	_, _ = fmt.Fprintf(os.Stderr, "shown %d of %d events (newest first)\n", len(resp.Events), total)
	if resp.NextBeforeID > 0 {
		_, _ = fmt.Fprintf(os.Stderr, "next page: --before-id %d, or pass --all to walk the log\n", resp.NextBeforeID)
	}
	return nil
}

func adminTenantEventsUsage() string {
	return `usage: drive9 admin tenant events --tenant-id ID [flags]

read one filesystem's change log, newest first. The log records state changes
only: reads never produce an event, and neither does a request refused before it
started one. Each operation appears as a "started" row plus exactly one terminal
row (succeeded, failed, cancelled or skipped), so a pair shares detail.operation_id.

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   drive9 tenant id
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --type EVENT                     repeatable or comma-joined event type; omit for all
  --status STATUS                  started, succeeded, failed, cancelled, skipped
  --author AUTHOR                  exact recorded author, e.g. user@example.com
  --author-contains TEXT           case-insensitive substring of the author
  --start-time TIME                include events at or after this RFC3339 time
  --end-time TIME                  include events at or before this RFC3339 time
  --limit N                        page size (default 50, max 200)
  --before-id ID                   read the page older than this event id
  --all                            follow next_before_id and print the whole log
  --json                           output the raw response as JSON

event types:
  ` + strings.Join(adminTenantEventTypes, "\n  ") + `

examples:
  drive9 admin tenant events --tenant-id <tenant-id> \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>

  drive9 admin tenant events --tenant-id <tenant-id> --all \
    --type EventGenerateFilesystemToken,EventRevokeFilesystemToken \
    --status succeeded \
    --tidbcloud-public-key <public-key> \
    --tidbcloud-private-key <private-key>`
}
