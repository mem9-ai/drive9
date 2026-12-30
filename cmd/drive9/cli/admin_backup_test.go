package cli

import (
	"os"
	"strings"
	"testing"
)

// TestAdminBackupCommandValidation pins the refusals that exist so a bad command
// line fails before a request is made. The server would reject the same calls,
// but a flag that is only meaningful for another subcommand silently doing
// nothing is worse than an error: the caller believes it took effect.
func TestAdminBackupCommandValidation(t *testing.T) {
	base := []string{
		"--server", "http://127.0.0.1:1",
		"--tenant-id", "tnt_1",
		"--tidbcloud-public-key", "pub",
		"--tidbcloud-private-key", "priv",
	}
	with := func(extra ...string) []string {
		out := append([]string{}, base...)
		return append(out, extra...)
	}
	tests := []struct {
		name    string
		command string
		args    []string
		want    string
	}{
		{name: "get needs backup id", command: "get", args: with(), want: "--backup-id"},
		{name: "delete needs backup id", command: "delete", args: with(), want: "--backup-id"},
		{name: "restore-jobs needs backup id", command: "restore-jobs", args: with(), want: "--backup-id"},
		{name: "restore needs backup id", command: "restore", args: with("--display-name", "restored"), want: "--backup-id"},
		{name: "display name only for restore", command: "create", args: with("--display-name", "restored"), want: "only valid for backup restore"},
		{name: "label only for restore", command: "list", args: with("--label", "team=ai"), want: "only valid for backup restore"},
		{name: "label needs key=value", command: "restore", args: with("--backup-id", "bk_1", "--label", "team"), want: "must be key=value"},
		{name: "label rejects an empty key", command: "restore", args: with("--backup-id", "bk_1", "--label", "=ai"), want: "must be key=value"},
		{name: "label rejects a duplicate key", command: "restore", args: with("--backup-id", "bk_1", "--label", "team=ai", "--label", "team=ml"), want: "given more than once"},
		{name: "wait only for create and restore", command: "list", args: with("--wait"), want: "--wait is only valid"},
		{name: "backup id not valid on list", command: "list", args: with("--backup-id", "bk_1"), want: "--backup-id is only valid for"},

		{name: "restore id only for restore-jobs", command: "get", args: with("--backup-id", "bk_1", "--restore-id", "rs_1"), want: "--restore-id is only valid for"},
		{name: "limit range", command: "list", args: with("--limit", "0"), want: "--limit must be"},
		{name: "limit only for list", command: "get", args: with("--backup-id", "bk_1", "--limit", "5"), want: "--limit is only valid"},
		{name: "before only for list", command: "create", args: with("--before", "2026-01-02T03:04:05Z"), want: "--before is only valid"},
		{name: "timeout needs wait", command: "create", args: with("--timeout", "1s"), want: "--timeout is only meaningful with --wait"},
		{name: "yes only for delete", command: "get", args: with("--backup-id", "bk_1", "-y"), want: "--yes is only valid for backup delete"},
		{name: "name on list", command: "list", args: with("--backup-name", "x"), want: "--backup-name"},
		{name: "long name", command: "create", args: with("--backup-name", strings.Repeat("备", 129)), want: "--backup-name"},
		{name: "control in name", command: "create", args: with("--backup-name", "a\nb"), want: "--backup-name"},
		{name: "zero retention", command: "create", args: with("--retention-days", "0"), want: "--retention-days"},
		{name: "long retention", command: "create", args: with("--retention-days", "31"), want: "--retention-days"},
		{name: "retention on setting", command: "setting", args: with("set", "--retention-days", "7"), want: "--retention-days"},
		{name: "project on create", command: "create", args: with("--project-id", "1"), want: "--project-id"},
		{name: "negative project", command: "restore", args: with("--backup-id", "bk_1", "--project-id", "-1"), want: "--project-id"},
		{name: "project overflow", command: "restore", args: with("--backup-id", "bk_1", "--project-id", "18446744073709551616"), want: "--project-id"},
		{name: "days on create", command: "create", args: with("--days", "30"), want: "only valid with setting set"},
		{name: "limit cap", command: "list", args: with("--limit", "101"), want: "--limit must be"},
		{name: "before format", command: "list", args: with("--before", "yesterday"), want: "--before must be an RFC3339"},
		{name: "before offset hour", command: "list", args: with("--before", "2026-01-02T03:04:05+24:00"), want: "--before must be an RFC3339"},
		{name: "setting set needs days", command: "setting", args: with("set"), want: "--days"},
		{name: "setting set rejects zero days", command: "setting", args: with("set", "--days", "0"), want: "--days must be between 1 and 30"},
		{name: "setting set rejects 31 days", command: "setting", args: with("set", "--days", "31"), want: "--days must be between 1 and 30"},
		{name: "setting takes one verb", command: "setting", args: with("set", "get", "--days", "30"), want: "setting takes one verb"},
		{name: "setting clear was removed", command: "setting", args: with("clear"), want: "unknown flag"},
		{name: "days only with setting set", command: "setting", args: with("--days", "30"), want: "only valid with setting set"},
		{name: "empty tenant id", command: "create", args: with("--tenant-id", ""), want: "--tenant-id must not be empty"},
		{name: "whitespace backup id", command: "get", args: with("--backup-id", "  "), want: "--backup-id must not be empty"},
		{name: "timeout needs wait on restore", command: "restore", args: with("--backup-id", "bk_1", "--timeout", "5m"), want: "--timeout is only meaningful with --wait"},
		{name: "unknown flag", command: "create", args: with("--backup", "x"), want: "unknown flag"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseAdminBackupCommand(tt.command, tt.args)
			if err == nil {
				t.Fatalf("parse accepted %v", tt.args)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %q, want it to mention %q", err, tt.want)
			}
		})
	}
}

// TestAdminBackupCommandParsesValidCall pins the options a well-formed call
// produces, including the defaults a script relies on: the backup wait deadline
// (30m), the restore deadline (1h) and the setting subcommand default (get).
func TestAdminBackupCommandParsesValidCall(t *testing.T) {
	common := []string{
		"--server", "http://127.0.0.1:1",
		"--tidbcloud-public-key", "pub",
		"--tidbcloud-private-key", "priv",
		"--tenant-id", "tnt_1",
	}
	create, err := parseAdminBackupCommand("create", append(append([]string{}, common...), "--wait", "--json"))
	if err != nil {
		t.Fatal(err)
	}
	if create.Tenant.TenantID != "tnt_1" || !create.Wait || !create.AsJSON {
		t.Fatalf("create opts = %+v", create)
	}
	if create.Timeout != adminBackupWaitDefault {
		t.Fatalf("create timeout = %s, want %s", create.Timeout, adminBackupWaitDefault)
	}

	restore, err := parseAdminBackupCommand("restore", append(append([]string{}, common...),
		"--backup-id", "bk_1", "--display-name", "restored-workspace", "--label", "team=ai", "--label", "environment=test", "--wait", "--timeout", "5m"))
	if err != nil {
		t.Fatal(err)
	}
	if restore.BackupID != "bk_1" || restore.DisplayName != "restored-workspace" || restore.Labels["team"] != "ai" || restore.Labels["environment"] != "test" || restore.Timeout.String() != "5m0s" {
		t.Fatalf("restore opts = %+v", restore)
	}
	defaultRestore, err := parseAdminBackupCommand("restore", append(append([]string{}, common...),
		"--backup-id", "bk_1", "--wait"))
	if err != nil {
		t.Fatal(err)
	}
	if defaultRestore.ProjectID != nil {
		t.Fatal("restore unexpectedly overrides the project")
	}
	zero, err := parseAdminBackupCommand("restore", append(append([]string{}, common...), "--backup-id", "bk_1", "--project-id", "0"))
	if err != nil || zero.ProjectID == nil || *zero.ProjectID != 0 {
		t.Fatalf("explicit zero project = %v, err = %v", zero.ProjectID, err)
	}
	if defaultRestore.Timeout != adminRestoreWaitDefault {
		t.Fatalf("restore default timeout = %s, want %s", defaultRestore.Timeout, adminRestoreWaitDefault)
	}

	setting, err := parseAdminBackupCommand("setting", append(append([]string{}, common...), "set", "--days", "30"))
	if err != nil {
		t.Fatal(err)
	}
	if setting.Setting != "set" || setting.Days != 30 {
		t.Fatalf("setting opts = %+v", setting)
	}
	defaultSetting, err := parseAdminBackupCommand("setting", append([]string{}, common...))
	if err != nil {
		t.Fatal(err)
	}
	if defaultSetting.Setting != "get" {
		t.Fatalf("setting default = %q, want get", defaultSetting.Setting)
	}
	deleted, err := parseAdminBackupCommand("delete", append(append([]string{}, common...),
		"--backup-id", "bk_1", "-y"))
	if err != nil {
		t.Fatal(err)
	}
	if deleted.BackupID != "bk_1" || !deleted.Yes {
		t.Fatalf("delete opts = %+v", deleted)
	}
}

// TestAdminBackupDeleteRequiresConfirmationInNonInteractiveMode pins the local
// confirmation gate: without -y/--yes a piped invocation fails before any HTTP
// request is attempted.
func TestAdminBackupDeleteRequiresConfirmationInNonInteractiveMode(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "stdin")
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	f, err = os.Open(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	oldStdin := os.Stdin
	os.Stdin = f
	t.Cleanup(func() { os.Stdin = oldStdin })
	opts, err := parseAdminBackupCommand("delete", []string{
		"--server", "http://127.0.0.1:1",
		"--tenant-id", "tnt_1",
		"--tidbcloud-public-key", "pub",
		"--tidbcloud-private-key", "priv",
		"--backup-id", "bk_1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := runAdminBackup(opts); err == nil || !strings.Contains(err.Error(), "pass -y to confirm") {
		t.Fatalf("delete without confirmation = %v, want refusal mentioning -y", err)
	}
}
