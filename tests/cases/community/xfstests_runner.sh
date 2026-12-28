#!/usr/bin/env bash
# Helper runner for tests/cases/community/xfstests.t.
#
# Installs isolated MOUNT_PROG / DF_PROG / UMOUNT_PROG wrappers and a mount
# helper under $RUN_DIR/bin (never mutating host /sbin), configures xfstests
# via HOST_OPTIONS, runs ./check, emits $RUN_DIR/xfstests-summary.json, and
# unmounts cleanly on EXIT.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

: "${CLI:?CLI must point to the drive9 binary}"
: "${SERVER:?SERVER must be set}"
: "${API_KEY:?API_KEY must be set}"
: "${RUN_DIR:?RUN_DIR must be set}"

XFSTESTS_DURABILITY="${XFSTESTS_DURABILITY:-fsync}"
XFSTESTS_PROFILE="${XFSTESTS_PROFILE:-none}"
XFSTESTS_MOUNT_OPTS="${XFSTESTS_MOUNT_OPTS:-}"
EXCLUDE_FILE="${XFSTESTS_EXCLUDE_FILE:-$SCRIPT_DIR/xfstests.exclude}"

detect_xfstests_dir() {
    local d
    for d in "${XFSTESTS_DIR:-}" /opt/xfstests /var/lib/xfstests /usr/local/xfstests; do
        if [ -n "$d" ] && [ -x "$d/check" ]; then
            printf '%s\n' "$d"
            return 0
        fi
    done
    return 1
}

XFSTESTS_DIR="$(detect_xfstests_dir)" || {
    echo "xfstests_runner: could not locate xfstests ./check" >&2
    exit 1
}

if [ ! -e /dev/fuse ]; then
    echo "xfstests_runner: /dev/fuse not available" >&2
    exit 1
fi

WORK_DIR="$RUN_DIR/xfstests-work"
BIN_DIR="$RUN_DIR/bin"
STATE_DIR="$WORK_DIR/state"
CACHE_ROOT="${XFSTESTS_CACHE_DIR:-${TMPDIR:-/tmp}/drive9-xfstests-cache-$$}"
TEST_DIR="$RUN_DIR/mnt-test"
SCRATCH_MNT="$RUN_DIR/mnt-scratch"
RESULT_BASE="$RUN_DIR/xfstests-results"
XFSTESTS_CONFIG="$RUN_DIR/xfstests.config"
SUMMARY_JSON="$RUN_DIR/xfstests-summary.json"
CHECK_LOG="$WORK_DIR/check.out"
SCRATCH_STATE="$WORK_DIR/scratch-tenant.json"
HELPER_ENV="$WORK_DIR/mount-helper.env"

mkdir -p "$WORK_DIR" "$BIN_DIR" "$STATE_DIR" "$TEST_DIR" "$SCRATCH_MNT" "$RESULT_BASE"

MOUNT_HELPER="$BIN_DIR/mount.fuse.drive9"
PROVISIONED_SCRATCH=0
SCRATCH_API_KEY="${SCRATCH_API_KEY:-}"

REAL_MOUNT="$(command -v mount)"
REAL_DF="$(command -v df)"
REAL_UMOUNT="$(command -v umount)"

sh_quote() {
    printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"
}

is_mounted() {
    local mnt="$1"
    local canon
    canon="$(readlink -f "$mnt" 2>/dev/null || printf '%s' "$mnt")"
    canon="${canon%/}"
    [ -n "$canon" ] || canon="/"
    if command -v mountpoint >/dev/null 2>&1 && mountpoint -q "$mnt" 2>/dev/null; then
        return 0
    fi
    awk -v m="$canon" '$2 == m { found=1 } END { exit !found }' /proc/mounts 2>/dev/null
}

wait_pid_exit() {
    local pid="$1"
    local max_wait="${2:-15}"
    local i=0
    local limit=$(( max_wait * 5 ))
    while [ "$i" -lt "$limit" ] && kill -0 "$pid" 2>/dev/null; do
        sleep 0.2
        i=$(( i + 1 ))
    done
    ! kill -0 "$pid" 2>/dev/null
}

unmount_one() {
    local mnt="$1"
    local tag="$2"
    local pid_file="$STATE_DIR/mount-${tag}.pid"
    local mpid=""

    if [ -f "$pid_file" ]; then
        mpid="$(cat "$pid_file" 2>/dev/null || true)"
    fi

    if is_mounted "$mnt"; then
        "$REAL_UMOUNT" "$mnt" >/dev/null 2>&1 \
            || fusermount3 -u "$mnt" >/dev/null 2>&1 \
            || fusermount -u "$mnt" >/dev/null 2>&1 \
            || "$REAL_UMOUNT" -l "$mnt" >/dev/null 2>&1 \
            || fusermount3 -uz "$mnt" >/dev/null 2>&1 \
            || fusermount -uz "$mnt" >/dev/null 2>&1 \
            || true
    fi

    if [ -n "$mpid" ] && kill -0 "$mpid" 2>/dev/null; then
        if ! wait_pid_exit "$mpid" 10; then
            kill -TERM "$mpid" 2>/dev/null || true
            if ! wait_pid_exit "$mpid" 5; then
                kill -KILL "$mpid" 2>/dev/null || true
            fi
        fi
    fi
    rm -f "$pid_file"
}

delete_scratch_tenant() {
    if [ "$PROVISIONED_SCRATCH" != "1" ] || [ -z "$SCRATCH_API_KEY" ]; then
        return 0
    fi
    if command -v d9-http >/dev/null 2>&1; then
        d9-http -X DELETE -H "Authorization: Bearer $SCRATCH_API_KEY" /v1/tenant >/dev/null 2>&1 || true
    elif command -v curl >/dev/null 2>&1; then
        curl -sS -X DELETE -H "Authorization: Bearer $SCRATCH_API_KEY" "${SERVER%/}/v1/tenant" >/dev/null 2>&1 || true
    elif command -v python3 >/dev/null 2>&1; then
        python3 - "${SERVER%/}/v1/tenant" "$SCRATCH_API_KEY" <<'PY' >/dev/null 2>&1 || true
import sys, urllib.request
req = urllib.request.Request(sys.argv[1], method="DELETE", headers={"Authorization": f"Bearer {sys.argv[2]}"})
urllib.request.urlopen(req, timeout=15).read()
PY
    fi
}

cleanup() {
    local rc=$?
    set +e
    unmount_one "$SCRATCH_MNT" "scratch"
    unmount_one "$TEST_DIR" "test"

    delete_scratch_tenant
    if [ -z "${XFSTESTS_CACHE_DIR:-}" ] && [ -n "${CACHE_ROOT:-}" ]; then
        rm -rf "$CACHE_ROOT"
    fi
    return "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Provision an isolated scratch tenant when SCRATCH_API_KEY is unset and we are
# not pinned to a single pre-provisioned tenant (EXISTING_TENANT=1).
provision_scratch_tenant() {
    if [ -n "$SCRATCH_API_KEY" ] || [ "${EXISTING_TENANT:-0}" = "1" ]; then
        return 0
    fi

    local ok=0
    if command -v d9-http >/dev/null 2>&1; then
        if d9-http -X POST -H "Content-Type: application/json" -d "{}" \
            -o "$SCRATCH_STATE" --expect 200,201,202 /v1/provision >/dev/null 2>&1; then
            ok=1
        fi
    elif command -v curl >/dev/null 2>&1; then
        local code
        code="$(curl -sS -o "$SCRATCH_STATE" -w '%{http_code}' -X POST \
            -H "Content-Type: application/json" -d "{}" "${SERVER%/}/v1/provision" 2>/dev/null || echo "000")"
        case "$code" in
            200|201|202) ok=1 ;;
        esac
    elif command -v python3 >/dev/null 2>&1; then
        if python3 - "${SERVER%/}/v1/provision" "$SCRATCH_STATE" <<'PY' >/dev/null 2>&1; then
import sys, urllib.request
req = urllib.request.Request(sys.argv[1], data=b"{}", method="POST", headers={"Content-Type": "application/json"})
with urllib.request.urlopen(req, timeout=30) as resp:
    if resp.status not in (200, 201, 202):
        raise SystemExit(1)
    with open(sys.argv[2], "wb") as out:
        out.write(resp.read())
PY
            ok=1
        fi
    fi

    if [ "$ok" != "1" ] || [ ! -s "$SCRATCH_STATE" ]; then
        echo "xfstests_runner: scratch tenant provisioning unavailable; running TEST_DEV-only" >&2
        return 0
    fi

    local key=""
    if command -v python3 >/dev/null 2>&1; then
        key="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("api_key",""))' "$SCRATCH_STATE" 2>/dev/null || true)"
    else
        key="$(sed -n 's/.*"api_key"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$SCRATCH_STATE" | head -n 1)"
    fi

    if [ -z "$key" ]; then
        echo "xfstests_runner: /v1/provision response omitted api_key; running TEST_DEV-only" >&2
        return 0
    fi

    # Register the provisioned tenant immediately before status polling so
    # SIGINT/SIGTERM during polling still triggers delete_scratch_tenant.
    SCRATCH_API_KEY="$key"
    PROVISIONED_SCRATCH=1

    # Wait briefly for the scratch tenant to become active if /v1/status exists.
    local deadline=$(( $(date +%s) + 60 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        local st=""
        if command -v d9-http >/dev/null 2>&1; then
            st="$(d9-http -H "Authorization: Bearer $key" /v1/status 2>/dev/null || true)"
        elif command -v curl >/dev/null 2>&1; then
            st="$(curl -sS -H "Authorization: Bearer $key" "${SERVER%/}/v1/status" 2>/dev/null || true)"
        elif command -v python3 >/dev/null 2>&1; then
            st="$(python3 - "${SERVER%/}/v1/status" "$key" <<'PY' 2>/dev/null || true
import sys, urllib.request
req = urllib.request.Request(sys.argv[1], headers={"Authorization": f"Bearer {sys.argv[2]}"})
with urllib.request.urlopen(req, timeout=10) as resp:
    print(resp.read().decode("utf-8", "replace"))
PY
)"
        fi
        if [ -z "$st" ] || printf '%s' "$st" | grep -q '"status"[[:space:]]*:[[:space:]]*"active"'; then
            break
        fi
        sleep 1
    done
}

provision_scratch_tenant

# Write mount-helper configuration file sourced by $BIN_DIR/mount.fuse.drive9.
{
    printf 'CLI=%s\n' "$(sh_quote "$CLI")"
    printf 'SERVER=%s\n' "$(sh_quote "$SERVER")"
    printf 'TEST_API_KEY=%s\n' "$(sh_quote "$API_KEY")"
    printf 'SCRATCH_API_KEY=%s\n' "$(sh_quote "$SCRATCH_API_KEY")"
    printf 'TEST_DIR=%s\n' "$(sh_quote "$TEST_DIR")"
    printf 'SCRATCH_MNT=%s\n' "$(sh_quote "$SCRATCH_MNT")"
    printf 'STATE_DIR=%s\n' "$(sh_quote "$STATE_DIR")"
    printf 'CACHE_ROOT=%s\n' "$(sh_quote "$CACHE_ROOT")"
    printf 'REAL_UMOUNT=%s\n' "$(sh_quote "$REAL_UMOUNT")"
    printf 'XFSTESTS_DURABILITY=%s\n' "$(sh_quote "$XFSTESTS_DURABILITY")"
    printf 'XFSTESTS_PROFILE=%s\n' "$(sh_quote "$XFSTESTS_PROFILE")"
    printf 'XFSTESTS_MOUNT_OPTS=%s\n' "$(sh_quote "$XFSTESTS_MOUNT_OPTS")"
} > "$HELPER_ENV"
chmod 0600 "$HELPER_ENV"

HELPER_TMP="$WORK_DIR/mount.fuse.drive9.tmp"
cat > "$HELPER_TMP" <<EOF
#!/usr/bin/env bash
set -euo pipefail
source $(sh_quote "$HELPER_ENV")
EOF
cat >> "$HELPER_TMP" <<'EOF'

dev=""
mnt=""
read_only=0
remount=0

parse_opts() {
    local opts="$1"
    local IFS=','
    local opt
    for opt in $opts; do
        case "$opt" in
            ro) read_only=1 ;;
            rw) read_only=0 ;;
            remount) remount=1 ;;
        esac
    done
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        -o)
            shift
            if [ "$#" -gt 0 ]; then
                parse_opts "$1"
            fi
            ;;
        -o*)
            parse_opts "${1#-o}"
            ;;
        -r)
            read_only=1
            ;;
        -w)
            read_only=0
            ;;
        -t)
            shift || true
            ;;
        -n|-v|-s|-f)
            ;;
        --)
            shift
            break
            ;;
        -*)
            ;;
        *)
            if [ -z "$dev" ]; then
                dev="$1"
            elif [ -z "$mnt" ]; then
                mnt="$1"
            fi
            ;;
    esac
    shift || true
done

for rest in "$@"; do
    if [ -z "$dev" ]; then
        dev="$rest"
    elif [ -z "$mnt" ]; then
        mnt="$rest"
    fi
done

if [ -z "$mnt" ]; then
    echo "mount.fuse.drive9: missing mountpoint (dev=$dev)" >&2
    exit 1
fi

canon_mnt="$(readlink -f "$mnt" 2>/dev/null || printf '%s' "$mnt")"
canon_mnt="${canon_mnt%/}"
[ -n "$canon_mnt" ] || canon_mnt="/"

canon_scratch="$(readlink -f "$SCRATCH_MNT" 2>/dev/null || printf '%s' "$SCRATCH_MNT")"
canon_scratch="${canon_scratch%/}"

tag="test"
key="$TEST_API_KEY"
if [ "$dev" = "drive9-scratch" ] || [ "$canon_mnt" = "$canon_scratch" ]; then
    tag="scratch"
    key="$SCRATCH_API_KEY"
fi

if [ -z "$key" ]; then
    echo "mount.fuse.drive9: missing API key for $dev ($mnt)" >&2
    exit 1
fi

is_mounted_here() {
    if command -v mountpoint >/dev/null 2>&1 && mountpoint -q "$mnt" 2>/dev/null; then
        return 0
    fi
    awk -v m="$canon_mnt" '$2 == m { found=1 } END { exit !found }' /proc/mounts 2>/dev/null
}

pid_file="$STATE_DIR/mount-${tag}.pid"
log_file="$STATE_DIR/mount-${tag}.log"
cache_dir="$CACHE_ROOT/cache-${tag}"

if [ "$remount" = "1" ] && is_mounted_here; then
    "$REAL_UMOUNT" "$mnt" >/dev/null 2>&1 \
        || fusermount3 -u "$mnt" >/dev/null 2>&1 \
        || fusermount -u "$mnt" >/dev/null 2>&1 \
        || true
    if [ -f "$pid_file" ]; then
        old_pid="$(cat "$pid_file" 2>/dev/null || true)"
        if [ -n "$old_pid" ]; then
            for _ in $(seq 1 50); do
                kill -0 "$old_pid" 2>/dev/null || break
                sleep 0.2
            done
        fi
    fi
fi

mkdir -p "$mnt" "$cache_dir"

cmd=(
    "$CLI" mount
    --foreground
    --mode=fuse
    --server "$SERVER"
    --api-key "$key"
    --durability "$XFSTESTS_DURABILITY"
    --profile "$XFSTESTS_PROFILE"
    --cache-dir "$cache_dir"
    --allow-other
)
if [ "$read_only" = "1" ]; then
    cmd+=(--read-only)
fi
if [ -n "$XFSTESTS_MOUNT_OPTS" ]; then
    # shellcheck disable=SC2206
    extra_opts=( $XFSTESTS_MOUNT_OPTS )
    cmd+=("${extra_opts[@]}")
fi
cmd+=(":/" "$mnt")

nohup "${cmd[@]}" >>"$log_file" 2>&1 </dev/null &
mpid=$!
echo "$mpid" > "$pid_file"

ready=0
for _ in $(seq 1 150); do
    if ! kill -0 "$mpid" 2>/dev/null; then
        echo "mount.fuse.drive9: drive9 mount exited prematurely for $mnt" >&2
        tail -n 50 "$log_file" >&2 || true
        exit 1
    fi
    if is_mounted_here && stat "$mnt" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 0.2
done

if [ "$ready" != "1" ]; then
    echo "mount.fuse.drive9: timed out waiting for $mnt" >&2
    kill -TERM "$mpid" 2>/dev/null || true
    tail -n 50 "$log_file" >&2 || true
    exit 1
fi
exit 0
EOF

chmod 0755 "$HELPER_TMP"
mv -f "$HELPER_TMP" "$MOUNT_HELPER"

# Install isolated MOUNT_PROG wrapper under $BIN_DIR so xfstests mounts
# `-t fuse.drive9` via $MOUNT_HELPER without ever mutating host /sbin.
MOUNT_WRAPPER="$BIN_DIR/mount-drive9"
cat > "$MOUNT_WRAPPER" <<EOF
#!/usr/bin/env bash
set -euo pipefail
REAL_MOUNT=$(sh_quote "$REAL_MOUNT")
MOUNT_HELPER=$(sh_quote "$MOUNT_HELPER")
EOF
cat >> "$MOUNT_WRAPPER" <<'EOF'
is_drive9=0
helper_args=()
orig_args=("$@")
while [ "$#" -gt 0 ]; do
    case "$1" in
        -t|--types)
            if [ "$#" -ge 2 ] && [ "$2" = "fuse.drive9" ]; then
                is_drive9=1
                shift 2
                continue
            fi
            helper_args+=("$1")
            if [ "$#" -ge 2 ]; then
                helper_args+=("$2")
                shift 2
            else
                shift
            fi
            ;;
        -tfuse.drive9|--types=fuse.drive9)
            is_drive9=1
            shift
            ;;
        *)
            helper_args+=("$1")
            shift
            ;;
    esac
done
if [ "$is_drive9" = "1" ]; then
    exec "$MOUNT_HELPER" "${helper_args[@]}"
fi
exec "$REAL_MOUNT" "${orig_args[@]}"
EOF
chmod 0755 "$MOUNT_WRAPPER"
ln -sf "$MOUNT_WRAPPER" "$BIN_DIR/mount"

# Install DF_PROG wrapper rewriting fuse.drive9 -> fuse for xfstests FSTYP=fuse checks.
DF_WRAPPER="$BIN_DIR/df-drive9"
cat > "$DF_WRAPPER" <<EOF
#!/usr/bin/env bash
set -euo pipefail
$(sh_quote "$REAL_DF") "\$@" | sed 's/fuse\.drive9/fuse/g'
EOF
chmod 0755 "$DF_WRAPPER"

# Install UMOUNT_PROG wrapper translating TEST_DEV/SCRATCH_DEV -> mountpoint and
# waiting for the foreground drive9 worker to finish draining/exiting.
UMOUNT_WRAPPER="$BIN_DIR/umount-drive9"
cat > "$UMOUNT_WRAPPER" <<EOF
#!/usr/bin/env bash
set -euo pipefail
REAL_UMOUNT=$(sh_quote "$REAL_UMOUNT")
TEST_DIR=$(sh_quote "$TEST_DIR")
SCRATCH_MNT=$(sh_quote "$SCRATCH_MNT")
STATE_DIR=$(sh_quote "$STATE_DIR")
EOF
cat >> "$UMOUNT_WRAPPER" <<'EOF'

args=()
target_tag=""
for a in "$@"; do
    case "$a" in
        drive9)
            args+=("$TEST_DIR")
            target_tag="test"
            ;;
        drive9-scratch)
            args+=("$SCRATCH_MNT")
            target_tag="scratch"
            ;;
        "$TEST_DIR"|"$TEST_DIR"/)
            args+=("$a")
            target_tag="test"
            ;;
        "$SCRATCH_MNT"|"$SCRATCH_MNT"/)
            args+=("$a")
            target_tag="scratch"
            ;;
        *)
            args+=("$a")
            ;;
    esac
done

"$REAL_UMOUNT" "${args[@]}"

if [ -n "$target_tag" ] && [ -f "$STATE_DIR/mount-${target_tag}.pid" ]; then
    mpid="$(cat "$STATE_DIR/mount-${target_tag}.pid" 2>/dev/null || true)"
    if [ -n "$mpid" ]; then
        for _ in $(seq 1 75); do
            kill -0 "$mpid" 2>/dev/null || break
            sleep 0.2
        done
    fi
    rm -f "$STATE_DIR/mount-${target_tag}.pid"
fi
EOF
chmod 0755 "$UMOUNT_WRAPPER"

# Generate xfstests config passed via HOST_OPTIONS (never mutates $XFSTESTS_DIR).
{
    printf 'export FSTYP=fuse\n'
    printf 'export FUSE_SUBTYP=.drive9\n'
    printf 'export TEST_DEV=drive9\n'
    printf 'export TEST_DIR=%s\n' "$(sh_quote "$TEST_DIR")"
    if [ -n "$SCRATCH_API_KEY" ]; then
        printf 'export SCRATCH_DEV=drive9-scratch\n'
        printf 'export SCRATCH_MNT=%s\n' "$(sh_quote "$SCRATCH_MNT")"
    fi
    printf 'export RESULT_BASE=%s\n' "$(sh_quote "$RESULT_BASE")"
    printf 'export MOUNT_PROG=%s\n' "$(sh_quote "$MOUNT_WRAPPER")"
    printf 'export DF_PROG=%s\n' "$(sh_quote "$DF_WRAPPER -T -P")"
    printf 'export UMOUNT_PROG=%s\n' "$(sh_quote "$UMOUNT_WRAPPER")"
} > "$XFSTESTS_CONFIG"

export PATH="$BIN_DIR:$PATH"
export HOST_OPTIONS="$XFSTESTS_CONFIG"
export MOUNT_PROG="$MOUNT_WRAPPER"
export DF_PROG="$DF_WRAPPER -T -P"
export UMOUNT_PROG="$UMOUNT_WRAPPER"
export RESULT_BASE

check_args=()
if [ -n "${XFSTESTS_TESTS:-}" ]; then
    # shellcheck disable=SC2206
    check_args=( $XFSTESTS_TESTS )
else
    if [ -f "$EXCLUDE_FILE" ]; then
        check_args+=(-E "$EXCLUDE_FILE")
    fi
    default_args="${XFSTESTS_ARGS:--g quick}"
    # shellcheck disable=SC2206
    extra_check_args=( $default_args )
    check_args+=("${extra_check_args[@]}")
fi

echo "xfstests_runner: running ./check ${check_args[*]} in $XFSTESTS_DIR (scratch=$([ -n "$SCRATCH_API_KEY" ] && echo yes || echo no))"

set +e
(
    cd "$XFSTESTS_DIR"
    ./check "${check_args[@]}"
) 2>&1 | tee "$CHECK_LOG"
check_rc=${PIPESTATUS[0]}
set -e

has_scratch_flag="false"
if [ -n "$SCRATCH_API_KEY" ]; then
    has_scratch_flag="true"
fi

# Parse xfstests output and emit a concise structured summary JSON.
failed_count=0
passed_count=0
ran_count=0
notrun_count=0
if command -v python3 >/dev/null 2>&1; then
    summary_counts="$(python3 - "$CHECK_LOG" "$SUMMARY_JSON" "$check_rc" "$XFSTESTS_DIR" \
        "$XFSTESTS_DURABILITY" "$XFSTESTS_PROFILE" "$has_scratch_flag" "$RESULT_BASE" <<'PY'
import json
import sys

(
    log_path,
    out_path,
    check_rc_s,
    xfstests_dir,
    durability,
    profile,
    has_scratch_s,
    result_base,
) = sys.argv[1:9]

check_rc = int(check_rc_s)
has_scratch = has_scratch_s == "true"

ran = []
notrun = []
failed = []

with open(log_path, "r", encoding="utf-8", errors="replace") as fh:
    for raw in fh:
        line = raw.strip()
        if line.startswith("Ran:"):
            ran.extend(line[len("Ran:"):].split())
        elif line.startswith("Not run:"):
            notrun.extend(line[len("Not run:"):].split())
        elif line.startswith("Failures:"):
            failed.extend(line[len("Failures:"):].split())

# Deduplicate while preserving order.
def uniq(items):
    seen = set()
    out = []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out

ran = uniq(ran)
notrun = uniq(notrun)
failed = uniq(failed)
notrun_set = set(notrun)
failed_set = set(failed)
passed = [t for t in ran if t not in notrun_set and t not in failed_set]

if check_rc != 0 or len(failed) > 0:
    status = "failed"
elif len(passed) == 0:
    status = "no_tests_executed"
else:
    status = "passed"

summary = {
    "status": status,
    "exit_code": check_rc,
    "xfstests_dir": xfstests_dir,
    "durability": durability,
    "profile": profile,
    "has_scratch": has_scratch,
    "ran": ran,
    "passed": passed,
    "notrun": notrun,
    "failed": failed,
    "ran_count": len(ran),
    "passed_count": len(passed),
    "notrun_count": len(notrun),
    "failed_count": len(failed),
    "result_base": result_base,
}

with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(summary, fh, indent=2)
    fh.write("\n")

print(len(ran), len(passed), len(notrun), len(failed))
PY
)" || {
        echo "xfstests_runner: failed to generate summary JSON at $SUMMARY_JSON" >&2
        exit 1
    }
    read -r ran_count passed_count notrun_count failed_count <<<"$summary_counts"
else
    ran_words="$(grep '^Ran:' "$CHECK_LOG" | sed 's/^Ran://' | tr ' ' '\n' | awk 'NF && !seen[$0]++' || true)"
    notrun_words="$(grep '^Not run:' "$CHECK_LOG" | sed 's/^Not run://' | tr ' ' '\n' | awk 'NF && !seen[$0]++' || true)"
    failed_words="$(grep '^Failures:' "$CHECK_LOG" | sed 's/^Failures://' | tr ' ' '\n' | awk 'NF && !seen[$0]++' || true)"
    ran_count="$(printf '%s\n' "$ran_words" | awk 'NF' | wc -l | tr -d ' ')"
    notrun_count="$(printf '%s\n' "$notrun_words" | awk 'NF' | wc -l | tr -d ' ')"
    failed_count="$(printf '%s\n' "$failed_words" | awk 'NF' | wc -l | tr -d ' ')"
    passed_count="$(awk '
        NR==FNR { skip[$0]=1; next }
        FILENAME==ARGV[2] { skip[$0]=1; next }
        NF && !($0 in skip) { c++ }
        END { print c+0 }
    ' <(printf '%s\n' "$notrun_words") <(printf '%s\n' "$failed_words") <(printf '%s\n' "$ran_words"))"
    status="passed"
    if [ "$check_rc" -ne 0 ] || [ "$failed_count" -ne 0 ]; then
        status="failed"
    elif [ "$passed_count" -eq 0 ]; then
        status="no_tests_executed"
    fi
    cat > "$SUMMARY_JSON" <<EOF
{
  "status": "$status",
  "exit_code": $check_rc,
  "xfstests_dir": "$XFSTESTS_DIR",
  "durability": "$XFSTESTS_DURABILITY",
  "profile": "$XFSTESTS_PROFILE",
  "has_scratch": $has_scratch_flag,
  "ran_count": $ran_count,
  "passed_count": $passed_count,
  "notrun_count": $notrun_count,
  "failed_count": $failed_count,
  "result_base": "$RESULT_BASE"
}
EOF
fi

if ! [[ "$ran_count" =~ ^[0-9]+$ && "$passed_count" =~ ^[0-9]+$ && "$notrun_count" =~ ^[0-9]+$ && "$failed_count" =~ ^[0-9]+$ ]]; then
    echo "xfstests_runner: invalid parsed counts (ran='$ran_count' passed='$passed_count' notrun='$notrun_count' failed='$failed_count')" >&2
    exit 1
fi

if [ "$check_rc" -ne 0 ] || [ "$failed_count" -ne 0 ]; then
    echo "xfstests_runner: xfstests failed (exit_code=$check_rc failed_count=$failed_count); summary at $SUMMARY_JSON" >&2
    exit 1
fi

if [ "$passed_count" -eq 0 ] && [ "${XFSTESTS_ALLOW_NO_PASSED:-0}" != "1" ]; then
    echo "xfstests_runner: no tests executed/passed (ran=$ran_count notrun=$notrun_count); refusing to report success; summary at $SUMMARY_JSON" >&2
    exit 1
fi

echo "xfstests_runner: xfstests passed ($passed_count passed, $notrun_count not run, 0 failed); summary at $SUMMARY_JSON"
exit 0
