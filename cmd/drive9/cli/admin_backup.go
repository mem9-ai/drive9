package cli

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/mem9-ai/drive9/pkg/client"
)

// adminBackupMaxLimit mirrors the server's page cap so an over-limit flag fails
// locally instead of being clamped into an answer the caller did not ask for.
const adminBackupMaxLimit = 100

// adminBackupWaitPoll is a variable so a test can shorten the loop without a
// five-second sleep; production never changes it.
var adminBackupWaitPoll = 5 * time.Second

const (
	adminBackupWaitDefault  = 30 * time.Minute
	adminRestoreWaitDefault = time.Hour
)

// adminBackupRequestTimeout bounds a single submission or read so a server that
// stops reading the request body cannot block the command forever; the wait
// itself has its own deadline from --timeout. It is a variable so tests can
// shorten it.
var adminBackupRequestTimeout = time.Minute

// adminBackupOptions is one parsed `drive9 admin tenant backup ...` call.
type adminBackupOptions struct {
	Command   string
	Tenant    adminTenantTarget
	Create    client.AdminBackupCreateRequest
	BackupID  string
	RestoreID string
	// ProjectID, DisplayName and Labels describe the restore target.
	ProjectID   *uint64
	DisplayName string
	Labels      map[string]string
	Limit       int
	Before      time.Time
	Days        int
	Wait        bool
	Timeout     time.Duration
	Yes         bool
	AsJSON      bool
	Setting     string
}

func adminTenantBackup(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("%s", adminTenantBackupUsage())
	}
	switch args[0] {
	case "-h", "-help", "--help", "help":
		_, _ = fmt.Fprintln(os.Stdout, adminTenantBackupUsage())
		return nil
	case "create", "list", "get", "delete", "restore", "restore-jobs", "setting":
		opts, err := parseAdminBackupCommand(args[0], args[1:])
		if err != nil {
			if errors.Is(err, errHelpRequested{}) {
				return nil
			}
			return err
		}
		return runAdminBackup(opts)
	default:
		return fmt.Errorf("unknown admin tenant backup command %q\n%s", args[0], adminTenantBackupUsage())
	}
}

// parseAdminBackupCommand parses one backup subcommand and refuses every flag the
// selected subcommand does not use: silently ignoring `--limit` on `get` or
// `--timeout` without `--wait` would tell the caller the option took effect.
func parseAdminBackupCommand(command string, args []string) (adminBackupOptions, error) {
	usage := adminTenantBackupUsage()
	opts := adminBackupOptions{Command: command, Setting: "get"}
	values := map[string]string{}
	given := map[string]bool{}
	settingVerb := ""
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "-h" || arg == "-help" || arg == "--help" || arg == "help" {
			_, _ = fmt.Fprintln(os.Stdout, usage)
			return adminBackupOptions{}, errHelpRequested{}
		}
		switch arg {
		case "get", "set":
			if command != "setting" {
				return adminBackupOptions{}, fmt.Errorf("unexpected argument %q\n%s", arg, usage)
			}
			if settingVerb != "" {
				return adminBackupOptions{}, fmt.Errorf("setting takes one verb, got %q and %q", settingVerb, arg)
			}
			settingVerb = arg
			opts.Setting = arg
		case "--wait":
			opts.Wait, given["wait"] = true, true
		case "-y", "--yes":
			opts.Yes, given["yes"] = true, true
		case "--json":
			opts.AsJSON = true
		case "--server", "--region-code", "--tenant-id", "--tidbcloud-public-key",
			"--tidbcloud-private-key", "--backup-id", "--restore-id", "--display-name",
			"--backup-name", "--retention-days", "--project-id", "--limit", "--before", "--days", "--timeout":
			if i+1 >= len(args) {
				return adminBackupOptions{}, fmt.Errorf("%s requires an argument", arg)
			}
			i++
			name := strings.TrimPrefix(arg, "--")
			values[name], given[name] = args[i], true
		case "--label":
			if i+1 >= len(args) {
				return adminBackupOptions{}, fmt.Errorf("--label requires key=value")
			}
			i++
			key, value, ok := strings.Cut(args[i], "=")
			key = strings.TrimSpace(key)
			if !ok || key == "" {
				return adminBackupOptions{}, fmt.Errorf("--label must be key=value")
			}
			if opts.Labels == nil {
				opts.Labels = map[string]string{}
			}
			if _, duplicate := opts.Labels[key]; duplicate {
				return adminBackupOptions{}, fmt.Errorf("--label %q is given more than once", key)
			}
			opts.Labels[key] = value
			given["label"] = true
		default:
			return adminBackupOptions{}, fmt.Errorf("unknown flag %q\n%s", arg, usage)
		}
	}
	for name, value := range values {
		if name != "backup-name" && strings.TrimSpace(value) == "" {
			return adminBackupOptions{}, fmt.Errorf("--%s must not be empty", name)
		}
	}
	opts.Create.BackupName = strings.TrimSpace(values["backup-name"])
	if utf8.RuneCountInString(opts.Create.BackupName) > 128 || strings.IndexFunc(opts.Create.BackupName, unicode.IsControl) >= 0 {
		return adminBackupOptions{}, fmt.Errorf("--backup-name must contain at most 128 characters and no control characters")
	}
	if given["project-id"] {
		id, err := strconv.ParseUint(strings.TrimSpace(values["project-id"]), 10, 64)
		if err != nil {
			return adminBackupOptions{}, fmt.Errorf("--project-id must be an unsigned decimal integer")
		}
		opts.ProjectID = &id
	}
	opts.BackupID = strings.TrimSpace(values["backup-id"])
	opts.RestoreID = strings.TrimSpace(values["restore-id"])
	opts.DisplayName = strings.TrimSpace(values["display-name"])
	if raw := values["limit"]; raw != "" {
		n, err := strconv.Atoi(strings.TrimSpace(raw))
		if err != nil || n <= 0 || n > adminBackupMaxLimit {
			return adminBackupOptions{}, fmt.Errorf("--limit must be an integer from 1 to %d", adminBackupMaxLimit)
		}
		opts.Limit = n
	}
	if raw := values["before"]; raw != "" {
		parsed, err := parseRFC3339Flag("before", raw)
		if err != nil {
			return adminBackupOptions{}, err
		}
		opts.Before = parsed
	}
	for _, flag := range []string{"days", "retention-days"} {
		if !given[flag] {
			continue
		}
		n, err := strconv.Atoi(strings.TrimSpace(values[flag]))
		if err != nil || n < 1 || n > 30 {
			return adminBackupOptions{}, fmt.Errorf("--%s must be between 1 and 30", flag)
		}
		if flag == "days" {
			opts.Days = n
		} else {
			opts.Create.Retention = &client.AdminBackupRetention{Days: n}
		}
	}
	if raw := values["timeout"]; raw != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return adminBackupOptions{}, fmt.Errorf("--timeout must be a positive duration such as 30m")
		}
		opts.Timeout = d
	}
	if err := validateAdminBackupFlags(command, opts, given); err != nil {
		return adminBackupOptions{}, err
	}
	if opts.Timeout == 0 {
		if command == "restore" {
			opts.Timeout = adminRestoreWaitDefault
		} else {
			opts.Timeout = adminBackupWaitDefault
		}
	}
	target, err := resolveAdminTenantTarget(values["server"], values["region-code"], values["tenant-id"],
		values["tidbcloud-public-key"], values["tidbcloud-private-key"])
	if err != nil {
		return adminBackupOptions{}, err
	}
	opts.Tenant = target
	return opts, nil
}

// validateAdminBackupFlags applies each subcommand's option set. The rules are
// explicit per flag so a new subcommand cannot inherit an option by accident.
func validateAdminBackupFlags(command string, opts adminBackupOptions, given map[string]bool) error {
	onlyFor := func(flag string, commands ...string) error {
		if !given[flag] {
			return nil
		}
		for _, c := range commands {
			if command == c {
				return nil
			}
		}
		return fmt.Errorf("--%s is only valid for backup %s", flag, strings.Join(commands, ", "))
	}
	for _, rule := range []struct {
		flag     string
		commands []string
	}{
		{"backup-name", []string{"create"}},
		{"retention-days", []string{"create"}},
		{"project-id", []string{"restore"}},
		{"backup-id", []string{"get", "delete", "restore", "restore-jobs"}},
		{"restore-id", []string{"restore-jobs"}},
		{"display-name", []string{"restore"}},
		{"label", []string{"restore"}},
		{"limit", []string{"list"}},
		{"before", []string{"list"}},
		{"wait", []string{"create", "restore"}},
		{"timeout", []string{"create", "restore"}},
		{"yes", []string{"delete"}},
	} {
		if err := onlyFor(rule.flag, rule.commands...); err != nil {
			return err
		}
	}
	if given["days"] && (command != "setting" || opts.Setting != "set") {
		return fmt.Errorf("--days is only valid with setting set")
	}
	switch command {
	case "get", "delete", "restore", "restore-jobs":
		if opts.BackupID == "" {
			return fmt.Errorf("admin tenant backup %s requires --backup-id", command)
		}

	case "setting":
		if opts.Setting == "set" && !given["days"] {
			return fmt.Errorf("admin tenant backup setting set requires --days")
		}
	}
	if given["timeout"] && !opts.Wait {
		return fmt.Errorf("--timeout is only meaningful with --wait")
	}
	return nil
}

func runAdminBackup(opts adminBackupOptions) error {
	// Confirm before installing the signal handler and starting the request
	// timer: Ctrl-C at the prompt must abort immediately, and a delayed answer
	// must still get a fresh request deadline rather than inheriting time spent
	// waiting for the user.
	if opts.Command == "delete" {
		if err := confirmDestructiveAction(opts.Yes,
			fmt.Sprintf("WARNING: this will permanently delete backup %s,", opts.BackupID),
			"The archive is deleted and this backup's object pins are released. A deleted archive cannot be recovered."); err != nil {
			return err
		}
	}
	// Ctrl-C must cancel the wait before printing: a restore's one-time target
	// token exists only in this process until the terminal row is printed, so an
	// abrupt exit would lose it (and the target id its cleanup needs).
	baseCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	requestCtx, cancelRequest := context.WithTimeout(baseCtx, adminBackupRequestTimeout)
	defer cancelRequest()
	c := newPacingClient(opts.Tenant.Server, "")
	switch opts.Command {
	case "create":
		backup, err := c.AdminCreateBackupWithOptions(requestCtx, opts.Tenant.TenantID, opts.Create, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
		if err != nil {
			return quotaAPIError("create backup", err)
		}
		if opts.Wait {
			waited, waitErr := waitAdminBackup(baseCtx, c, opts, backup.BackupID)
			if waitErr != nil {
				// The polled row carries the terminal state; the accepted POST row is
				// only the fallback when the first poll failed. Either way it is
				// printed, and its id stays in the error, so get/delete can follow up.
				if waited != nil {
					backup = waited
				}
				if printErr := printAdminBackupOne(backup, opts.AsJSON); printErr != nil {
					return fmt.Errorf("backup %s: %w (output error: %v)", backup.BackupID, waitErr, printErr)
				}
				return fmt.Errorf("backup %s: %w", backup.BackupID, waitErr)
			}
			backup = waited
		}
		return printAdminBackupOne(backup, opts.AsJSON)
	case "list":
		page, err := c.AdminListBackups(requestCtx, opts.Tenant.TenantID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey, opts.Limit, opts.Before)
		if err != nil {
			return quotaAPIError("list backups", err)
		}
		if opts.AsJSON {
			return writeJSON(page)
		}
		if err := printAdminBackupRows(page.Items); err != nil {
			return err
		}
		if page.NextBefore != nil {
			_, _ = fmt.Fprintf(os.Stdout, "next_before: %s\n", page.NextBefore.UTC().Format(time.RFC3339Nano))
		}
		return nil
	case "get":
		backup, err := c.AdminGetBackup(requestCtx, opts.Tenant.TenantID, opts.BackupID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
		if err != nil {
			return quotaAPIError("get backup", err)
		}
		return printAdminBackupOne(backup, opts.AsJSON)
	case "delete":
		if err := c.AdminDeleteBackup(requestCtx, opts.Tenant.TenantID, opts.BackupID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey); err != nil {
			return quotaAPIError("delete backup", err)
		}
		if opts.AsJSON {
			return writeJSON(map[string]any{"backup_id": opts.BackupID, "deleted": true})
		}
		_, _ = fmt.Fprintf(os.Stdout, "deleted backup %s\n", opts.BackupID)
		return nil
	case "restore":
		created, err := c.AdminCreateRestore(requestCtx, opts.Tenant.TenantID, opts.BackupID,
			client.AdminRestoreCreateRequest{ProjectID: opts.ProjectID, DisplayName: opts.DisplayName, Label: opts.Labels},
			opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
		if err != nil {
			return quotaAPIError("create restore", err)
		}
		restore := created
		if opts.Wait {
			waited, waitErr := waitAdminRestore(baseCtx, c, opts, created.RestoreID)
			if waitErr != nil {
				restore = preserveAdminRestoreCreateFields(waited, created)
				// The printed row is the caller's only handle on the target and its
				// one-time token, so a failed write must not be hidden by the wait
				// error.
				if printErr := printAdminRestoreOne(restore, opts.AsJSON); printErr != nil {
					return fmt.Errorf("restore %s: %w (output error: %v)", restore.RestoreID, waitErr, printErr)
				}
				return fmt.Errorf("restore %s: %w", restore.RestoreID, waitErr)
			}
			restore = preserveAdminRestoreCreateFields(waited, created)
		}
		return printAdminRestoreOne(restore, opts.AsJSON)
	case "restore-jobs":
		if opts.RestoreID != "" {
			restore, err := c.AdminGetRestore(requestCtx, opts.Tenant.TenantID, opts.BackupID, opts.RestoreID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
			if err != nil {
				return quotaAPIError("get restore", err)
			}
			return printAdminRestoreOne(restore, opts.AsJSON)
		}
		list, err := c.AdminListRestores(requestCtx, opts.Tenant.TenantID, opts.BackupID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
		if err != nil {
			return quotaAPIError("list restore jobs", err)
		}
		if opts.AsJSON {
			return writeJSON(list)
		}
		return printAdminRestoreRows(list.Items)
	case "setting":
		switch opts.Setting {
		case "get":
			setting, err := c.AdminGetBackupSetting(requestCtx, opts.Tenant.TenantID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
			if err != nil {
				return quotaAPIError("get backup setting", err)
			}
			return printAdminRetention(setting, opts.AsJSON)
		case "set":
			setting, err := c.AdminSetBackupRetention(requestCtx, opts.Tenant.TenantID, opts.Days, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
			if err != nil {
				return quotaAPIError("set backup retention", err)
			}
			return printAdminRetention(setting, opts.AsJSON)
		default:
			return fmt.Errorf("unknown admin tenant backup setting verb %q", opts.Setting)
		}
	}
	return fmt.Errorf("unknown admin tenant backup command %q", opts.Command)
}

// preserveAdminRestoreCreateFields keeps the target ref from the create
// response, which is the only one carrying the one-time owner token, when a poll
// replaces the accepted job. Without it a successful --wait would print no token,
// and that token can never be read again.
func preserveAdminRestoreCreateFields(polled, created *client.AdminRestore) *client.AdminRestore {
	if polled == nil {
		return created
	}
	if polled.Target.TenantID == "" {
		polled.Target.TenantID = created.Target.TenantID
	}
	if polled.Target.DisplayName == "" {
		polled.Target.DisplayName = created.Target.DisplayName
	}
	if polled.Target.APIKey == "" {
		polled.Target.APIKey = created.Target.APIKey
	}
	return polled
}

// adminJobOutcome is one poll's evaluation: whether the job is terminal, whether
// it succeeded, and the status/detail used to explain a failure or a timeout.
type adminJobOutcome struct {
	done   bool
	ok     bool
	status string
	detail string
}

// waitAdminJob is the single wait loop behind backups and restores. The deadline
// covers the requests and the sleeps: the context carries it into every GET, so a
// stalled response cannot outlive --timeout, a sleep never overshoots it, and
// transient poll errors (429, 5xx, transport) are retried until it expires.
func waitAdminJob[T any](ctx context.Context, opts adminBackupOptions,
	fetch func(context.Context) (T, error), evaluate func(T) adminJobOutcome) (T, error) {
	deadline := time.Now().Add(opts.Timeout)
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var last T
	lastStatus := "unknown"
	var lastErr error
	for {
		// Each poll gets its own bound so a response that stalls mid-body cannot
		// hold the wait open until the whole --timeout expires.
		row, err := func() (T, error) {
			fetchCtx, cancelFetch := context.WithTimeout(waitCtx, adminBackupRequestTimeout)
			defer cancelFetch()
			return fetch(fetchCtx)
		}()
		switch {
		case err != nil && adminBackupPermanent(err):
			// A permanent poll error wins over the deadline: it explains the wait
			// better than "timed out" and must not be hidden by it.
			return last, err
		case err != nil:
			// Cancellation is not a timeout: the caller interrupted us, and the
			// terminal row (with the create-only target token) still has to be
			// printed by the caller's failure path.
			if errors.Is(waitCtx.Err(), context.Canceled) {
				return last, waitCtx.Err()
			}
			// A deadline that cut this poll off is not worth reporting over an
			// earlier concrete transient error; keep that error when there is one.
			if waitCtx.Err() == nil || !errors.Is(err, context.DeadlineExceeded) || (lastErr == nil && lastStatus == "unknown") {
				lastErr = err
			}
			if waitCtx.Err() != nil {
				return last, adminBackupTimeoutError(opts.Timeout, lastStatus, lastErr)
			}
		default:
			last = row
			lastErr = nil
			outcome := evaluate(row)
			lastStatus = outcome.status
			if outcome.done {
				if !outcome.ok {
					return last, fmt.Errorf("status %s: %s", outcome.status, adminBackupErrorMessage(outcome.detail))
				}
				return last, nil
			}
		}
		if err := adminBackupSleep(waitCtx, deadline); err != nil {
			if errors.Is(err, context.Canceled) {
				return last, err
			}
			return last, adminBackupTimeoutError(opts.Timeout, lastStatus, lastErr)
		}
	}
}

// adminBackupTimeoutError is the one timeout shape, including the last transient
// poll error when there was one: "timed out (status unknown)" alone hides whether
// the worker or the network was at fault.
func adminBackupTimeoutError(timeout time.Duration, status string, lastErr error) error {
	if lastErr != nil {
		return fmt.Errorf("timed out after %s (status %s; last error: %w)", timeout, status, lastErr)
	}
	return fmt.Errorf("timed out after %s (status %s)", timeout, status)
}

// adminBackupPermanent reports whether a poll error cannot be fixed by retrying.
// The classification is inverted at the boundary, like the migration client does:
// only the closed set of answers this program can prove is permanent is listed,
// and everything else is a wire failure worth another poll — RST_STREAM, GOAWAY,
// a refused or dropped connection, a timeout, a truncated body. Enumerating
// transport types would leak: the stdlib answers GOAWAY with an unexported type
// that implements neither As, Unwrap nor net.Error.
func adminBackupPermanent(err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, context.Canceled):
		// The caller gave up, or the CLI was interrupted.
		return true
	case errors.Is(err, client.ErrAdminBackupResponse):
		return true
	}
	var status *client.StatusError
	if errors.As(err, &status) {
		// 429 and 5xx are pacing or server-side failures; every other status is the
		// server's final answer, refused redirects (http.ErrUseLastResponse)
		// included.
		return status.StatusCode != http.StatusTooManyRequests && status.StatusCode < 500
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return true
	}
	var recordErr tls.RecordHeaderError
	if errors.As(err, &recordErr) {
		return true
	}
	var alertErr tls.AlertError
	return errors.As(err, &alertErr)
}

func waitAdminBackup(ctx context.Context, c *client.Client, opts adminBackupOptions, backupID string) (*client.AdminBackup, error) {
	return waitAdminJob(ctx, opts,
		func(ctx context.Context) (*client.AdminBackup, error) {
			return c.AdminGetBackup(ctx, opts.Tenant.TenantID, backupID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
		},
		func(backup *client.AdminBackup) adminJobOutcome {
			done, ok := client.AdminBackupDone(backup.Status)
			return adminJobOutcome{done: done, ok: ok, status: backup.Status, detail: backup.LastError}
		})
}

func waitAdminRestore(ctx context.Context, c *client.Client, opts adminBackupOptions, restoreID string) (*client.AdminRestore, error) {
	return waitAdminJob(ctx, opts,
		func(ctx context.Context) (*client.AdminRestore, error) {
			return c.AdminGetRestore(ctx, opts.Tenant.TenantID, opts.BackupID, restoreID, opts.Tenant.PublicKey, opts.Tenant.PrivateKey)
		},
		func(restore *client.AdminRestore) adminJobOutcome {
			done, ok := client.AdminRestoreDone(restore.Status)
			return adminJobOutcome{done: done, ok: ok, status: restore.Status, detail: restore.LastError}
		})
}

// adminBackupSleep waits one poll interval, capped by the remaining deadline, and
// reports the deadline as an error instead of sleeping past it.
func adminBackupSleep(ctx context.Context, deadline time.Time) error {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.DeadlineExceeded
	}
	sleep := adminBackupWaitPoll
	if remaining < sleep {
		sleep = remaining
	}
	timer := time.NewTimer(sleep)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func adminBackupErrorMessage(msg string) string {
	if strings.TrimSpace(msg) == "" {
		return "no error reported"
	}
	return msg
}

func printAdminBackupOne(backup *client.AdminBackup, asJSON bool) error {
	if asJSON {
		return writeJSON(backup)
	}
	_, _ = fmt.Fprintf(os.Stdout, "backup %s %s\n", backup.BackupID, backup.Status)
	return printAdminBackupRows([]client.AdminBackup{*backup})
}

func printAdminBackupRows(items []client.AdminBackup) error {
	if len(items) == 0 {
		_, _ = fmt.Fprintln(os.Stderr, "no backups")
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tNAME\tSTATUS\tPHASE\tROWS\tOBJECTS\tBYTES\tCREATED\tEXPIRES")
	for _, b := range items {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%s\t%s\n",
			b.BackupID, emptyAsDash(b.BackupName), b.Status, emptyAsDash(b.Phase), b.RowCount, b.ObjectCount, b.ObjectBytes,
			b.CreatedAt.UTC().Format(time.RFC3339), formatAdminBackupTime(b.ExpiresAt))
	}
	return w.Flush()
}

func printAdminRestoreOne(restore *client.AdminRestore, asJSON bool) error {
	if asJSON {
		return writeJSON(restore)
	}
	_, _ = fmt.Fprintf(os.Stdout, "restore %s %s\n", restore.RestoreID, restore.Status)
	if err := printAdminRestoreRows([]client.AdminRestore{*restore}); err != nil {
		return err
	}
	if restore.Target.DisplayName != "" {
		if _, err := fmt.Fprintf(os.Stdout, "target file system: %s (%s)\n", restore.Target.TenantID, restore.Target.DisplayName); err != nil {
			return fmt.Errorf("write restore target: %w", err)
		}
	}
	if restore.Target.APIKey != "" {
		// This is the only copy of the created file system's owner token: a failed
		// write must fail the command instead of reporting a restore the caller
		// cannot use.
		if _, err := fmt.Fprintf(os.Stdout, "target api key: %s\n", restore.Target.APIKey); err != nil {
			return fmt.Errorf("write restore target token: %w", err)
		}
	}
	return nil
}

func adminRestoreFileSystem(ref client.AdminRestoreFileSystem) string {
	cell := emptyAsDash(ref.TenantID)
	if ref.DisplayName != "" {
		cell += " (" + ref.DisplayName + ")"
	}
	return cell
}

func printAdminRestoreRows(items []client.AdminRestore) error {
	if len(items) == 0 {
		_, _ = fmt.Fprintln(os.Stderr, "no restore jobs")
		return nil
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tSTATUS\tPHASE\tSOURCE\tTARGET\tCREATED\tCOMPLETED")
	for _, r := range items {
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			r.RestoreID, r.Status, emptyAsDash(r.Phase),
			adminRestoreFileSystem(r.Source), adminRestoreFileSystem(r.Target),
			r.CreatedAt.UTC().Format(time.RFC3339), formatAdminBackupTime(r.CompletedAt))
	}
	return w.Flush()
}

func printAdminRetention(setting *client.AdminBackupSetting, asJSON bool) error {
	if asJSON {
		return writeJSON(setting)
	}
	_, _ = fmt.Fprintf(os.Stdout, "%d days\n", setting.Retention.Days)
	return nil
}

func formatAdminBackupTime(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

func adminTenantBackupUsage() string {
	return `usage: drive9 admin tenant backup <command> [arguments]

commands:
  create --tenant-id ID [--backup-name NAME] [--retention-days N] [--wait]
                                          queue a backup; --wait polls until ready or failed
  list --tenant-id ID [--limit N] [--before RFC3339]
                                          list a tenant's backups, newest first
  get --tenant-id ID --backup-id ID       show one backup
  delete --tenant-id ID --backup-id ID [-y]  delete the archive and release this backup's object pins
  restore --tenant-id ID --backup-id ID [--project-id ID] [--display-name NAME] [--label k=v]... [--wait]
                                          create a file system from the backup and restore into it;
                                          do not use the returned target key until the restore job is ready
  restore-jobs --tenant-id ID --backup-id ID [--restore-id ID]
                                          list a backup's restore jobs, or show one
  setting [get|set] --tenant-id ID [--days N]
                                          read or set (1-30 days) the tenant's backup setting

flags:
  --server URL                     server URL (default: active context server)
  --region-code CODE               TiDBCloud Mode region code; ignored when --server is set
  --tenant-id ID                   source tenant for every backup command
  --tidbcloud-public-key KEY       TiDB Cloud public key
  --tidbcloud-private-key KEY      TiDB Cloud private key
  --backup-name NAME               create: name up to 128 characters (default: backup-<UTC timestamp>)
  --retention-days N               create: keep this backup for 1-30 days (default: tenant setting)
  --project-id ID                  restore: target project in the same organization (default: caller's scope)
  --backup-id ID                   backup id (bk_...)
  --restore-id ID                  restore id (rs_...) with restore-jobs
  --display-name NAME              restore: display name for the created file system
  --label KEY=VALUE                restore: label for the created file system; repeatable
  --limit N                        backups: page size (default 20, max 100)
  --before RFC3339                 backups: page older than this created_at cursor
  --days N                         setting set: the tenant's retention window, 1-30 days
  --wait                           create/restore: poll until the job finishes
  --timeout DURATION               with --wait: deadline (default 30m create, 1h restore)
  -y, --yes                        delete: skip the interactive confirmation prompt
  --json                           print the API response as JSON`
}
