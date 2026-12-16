#!/usr/bin/env bash
# Automates ZeroClick storefront setup & verification via the official ZeroClick
# REST API (https://api.zeroclick.io/openapi.json) once a human has created an
# org API key at https://dashboard.zeroclick.io.
#
# Security guarantees:
# - Never prints ZEROCLICK_API_KEY or signing secret plaintext to stdout/stderr.
# - Writes generated signing secrets directly to a local 0600 env file
#   (default: ./.zeroclick.env, ignored by .gitignore).
# - Defaults to DRY_RUN=1 for init/verify so nothing mutates accidentally.
#
# Usage:
#   ./bootstrap_zeroclick.sh set-key                 # human-only: save ZEROCLICK_API_KEY into 0600 .zeroclick.env
#   DRY_RUN=1 ./bootstrap_zeroclick.sh init          # preview storefront + signing secret + $0 free_trial setup
#   DRY_RUN=0 UPSTREAM_BASE_URL="https://..." ./bootstrap_zeroclick.sh init
#   DRY_RUN=0 ./bootstrap_zeroclick.sh verify        # run ZeroClick official api-setup & onboarding checks
set -euo pipefail
umask 077

CMD="${1:-init}"
ENV_FILE="${ENV_FILE:-./.zeroclick.env}"
API_BASE="${ZEROCLICK_API_BASE:-https://api.zeroclick.io}"
DRY_RUN="${DRY_RUN:-1}"
SELLER_NAME="${SELLER_NAME:-Drive9 Workspace}"
SELLER_SLUG="${SELLER_SLUG:-drive9-demo}"
PLAN_SLUG="${PLAN_SLUG:-drive9-free-trial}"
STATEFUL_SELLER="${STATEFUL_SELLER:-true}"
VERIFIED_EMAIL_POLICY="${VERIFIED_EMAIL_POLICY:-required}"
SIGNING_SECRET_NAME="${SIGNING_SECRET_NAME:-drive9-bridge-key}"

# Preserve explicit caller overrides before loading ENV_FILE.
CALLER_API_KEY="${ZEROCLICK_API_KEY:-}"
CALLER_SELLER_ID="${ZEROCLICK_SELLER_ID:-}"
CALLER_UPSTREAM="${UPSTREAM_BASE_URL:-}"
CALLER_SLUG="${ZEROCLICK_SERVICE_SLUG:-}"

load_env_file() {
  if [[ ! -f "$ENV_FILE" ]]; then
    return 0
  fi
  python3 - "$ENV_FILE" <<'PY' >/dev/null
import os, stat, sys
p = sys.argv[1]
mode = stat.S_IMODE(os.stat(p).st_mode)
if mode & 0o077:
    sys.stderr.write(f"ERROR: refusing to read {p} with permissions {oct(mode)}; run chmod 600 {p}\n")
    sys.exit(1)
PY
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" =~ ^[[:space:]]*# ]] && continue
    line="${line#export }"
    key="${line%%=*}"
    val="${line#*=}"
    val="${val%\"}"
    val="${val#\"}"
    val="${val%\'}"
    val="${val#\'}"
    case "$key" in
      ZEROCLICK_API_KEY|ZEROCLICK_SELLER_ID|ZEROCLICK_SERVICE_SLUG|UPSTREAM_BASE_URL|DRIVE9_SERVER)
        export "$key=$val"
        ;;
    esac
  done < "$ENV_FILE"
  if [[ -n "$CALLER_API_KEY" ]]; then export ZEROCLICK_API_KEY="$CALLER_API_KEY"; fi
  if [[ -n "$CALLER_SELLER_ID" ]]; then export ZEROCLICK_SELLER_ID="$CALLER_SELLER_ID"; fi
  if [[ -n "$CALLER_UPSTREAM" ]]; then export UPSTREAM_BASE_URL="$CALLER_UPSTREAM"; fi
  if [[ -n "$CALLER_SLUG" ]]; then export ZEROCLICK_SERVICE_SLUG="$CALLER_SLUG"; fi
}

upsert_env_kv() {
  # Reads key=value pairs from stdin (one per line) and atomically merges them
  # into ENV_FILE with permissions 0600, without exposing values in argv.
  python3 -c '
import os, sys, tempfile

env_path = sys.argv[1]
updates = {}
for raw in sys.stdin:
    raw = raw.rstrip("\r\n")
    if not raw or "=" not in raw:
        continue
    k, v = raw.split("=", 1)
    updates[k] = v

lines = []
seen = set()
if os.path.exists(env_path):
    with open(env_path, "r", encoding="utf-8") as f:
        for line in f:
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and "=" in stripped:
                k = stripped.split("=", 1)[0].removeprefix("export ").strip()
                if k in updates:
                    lines.append("%s=%s\n" % (k, updates[k]))
                    seen.add(k)
                    continue
            lines.append(line)

for k, v in updates.items():
    if k not in seen:
        lines.append("%s=%s\n" % (k, v))

parent = os.path.dirname(os.path.abspath(env_path))
os.makedirs(parent, mode=0o700, exist_ok=True)
fd, tmp_path = tempfile.mkstemp(prefix=".zeroclick.env.", dir=parent)
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        out.writelines(lines)
    os.chmod(tmp_path, 0o600)
    os.replace(tmp_path, env_path)
    os.chmod(env_path, 0o600)
except Exception:
    if os.path.exists(tmp_path):
        os.unlink(tmp_path)
    raise
' "$ENV_FILE"
}

call_api() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  if [[ "$DRY_RUN" != "0" ]]; then
    echo "[DRY-RUN] $method $API_BASE$path" >&2
    [[ -n "$body" ]] && echo "  body: $body" >&2
    return 0
  fi
  if [[ -z "${ZEROCLICK_API_KEY:-}" ]]; then
    echo "ERROR: ZEROCLICK_API_KEY is not set. Run './bootstrap_zeroclick.sh set-key' first." >&2
    exit 1
  fi
  local tmp_cfg
  tmp_cfg="$(mktemp)"
  chmod 0600 "$tmp_cfg"
  # Pass Authorization header via 0600 curl config file so the key never appears in ps/argv.
  printf 'header = "Authorization: Bearer %s"\n' "$ZEROCLICK_API_KEY" > "$tmp_cfg"
  local rc=0
  if [[ -n "$body" ]]; then
    curl -fsS -K "$tmp_cfg" -X "$method" "$API_BASE$path" \
      -H "Content-Type: application/json" \
      -d "$body" || rc=$?
  else
    curl -fsS -K "$tmp_cfg" -X "$method" "$API_BASE$path" \
      -H "Content-Type: application/json" || rc=$?
  fi
  rm -f "$tmp_cfg"
  return "$rc"
}

case "$CMD" in
  set-key)
    echo "Paste your ZeroClick org API key from https://dashboard.zeroclick.io (input hidden):"
    IFS= read -rs api_key
    echo
    if [[ -z "$api_key" ]]; then
      echo "ERROR: empty API key" >&2
      exit 1
    fi
    printf 'ZEROCLICK_API_KEY=%s\n' "$api_key" | upsert_env_kv
    unset api_key
    echo "Saved ZEROCLICK_API_KEY to $ENV_FILE (mode 0600)."
    ;;

  init)
    load_env_file
    UPSTREAM_BASE_URL="${UPSTREAM_BASE_URL:-https://your-public-bridge.example.com}"
    SERVICE_SLUG="${ZEROCLICK_SERVICE_SLUG:-$SELLER_SLUG}"

    echo "== Step 1: Create (or reuse) Seller Storefront =="
    if [[ -n "${ZEROCLICK_SELLER_ID:-}" ]]; then
      SELLER_ID="$ZEROCLICK_SELLER_ID"
      echo "Reusing existing ZEROCLICK_SELLER_ID=$SELLER_ID"
    else
      CREATE_BODY="$(python3 - "$SELLER_NAME" "$SELLER_SLUG" "$UPSTREAM_BASE_URL" "$STATEFUL_SELLER" <<'PY'
import json, sys
body = {
    "name": sys.argv[1],
    "slug": sys.argv[2],
    "upstreamBaseUrl": sys.argv[3],
    "tagline": "Persistent versioned workspace for AI agents",
    "docsUrl": "https://drive9.ai/skill.md",
}
if sys.argv[4].lower() == "true":
    body["stateful"] = True
print(json.dumps(body))
PY
)"
      if [[ "$DRY_RUN" != "0" ]]; then
        call_api POST /v1/sellers/ "$CREATE_BODY"
        SELLER_ID="<SELLER_ID>"
      else
        SELLER_JSON="$(call_api POST /v1/sellers/ "$CREATE_BODY")"
        SELLER_ID="$(printf '%s' "$SELLER_JSON" | python3 -c '
import json, sys
d = json.load(sys.stdin)
s = d.get("seller", d)
sid = s.get("id", "")
print(sid)
sys.stderr.write("Created seller: id=%s slug=%s stateful=%s\n" % (sid, s.get("slug"), s.get("stateful")))
')"
        if [[ -z "$SELLER_ID" ]]; then
          echo "ERROR: failed to extract seller id from response" >&2
          exit 1
        fi
      fi
    fi

    echo "== Step 2: Mint Signing Secret -> save directly to $ENV_FILE (0600, secret NOT printed) =="
    SECRET_REQ="$(python3 - "$SIGNING_SECRET_NAME" <<'PY'
import json, sys
print(json.dumps({"name": sys.argv[1]}))
PY
)"
    if [[ "$DRY_RUN" != "0" ]]; then
      call_api POST "/v1/sellers/$SELLER_ID/signing-secrets" "$SECRET_REQ"
      echo "[DRY-RUN] Would write ZEROCLICK_SELLER_ID, ZEROCLICK_SERVICE_SLUG, UPSTREAM_BASE_URL, ZEROCLICK_SIGNING_SECRETS=<kid>:<secret> into $ENV_FILE (mode 0600) without printing secret."
    else
      call_api POST "/v1/sellers/$SELLER_ID/signing-secrets" "$SECRET_REQ" | \
        python3 -c '
import json, os, sys, tempfile

env_path, seller_id, service_slug, upstream = sys.argv[1:5]
data = json.load(sys.stdin)
sig = data.get("signingSecret") or {}
kid = sig.get("kid") or data.get("kid") or ""
secret = data.get("secret") or ""
if not kid or not secret:
    sys.stderr.write("ERROR: signing-secrets response missing kid or secret\n")
    sys.exit(1)

updates = {
    "ZEROCLICK_SELLER_ID": seller_id,
    "ZEROCLICK_SERVICE_SLUG": service_slug,
    "UPSTREAM_BASE_URL": upstream,
    "ZEROCLICK_SIGNING_SECRETS": "%s:%s" % (kid, secret),
}

lines = []
seen = set()
if os.path.exists(env_path):
    with open(env_path, "r", encoding="utf-8") as f:
        for line in f:
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and "=" in stripped:
                k = stripped.split("=", 1)[0].removeprefix("export ").strip()
                if k in updates:
                    lines.append("%s=%s\n" % (k, updates[k]))
                    seen.add(k)
                    continue
            lines.append(line)

for k, v in updates.items():
    if k not in seen:
        lines.append("%s=%s\n" % (k, v))

parent = os.path.dirname(os.path.abspath(env_path))
os.makedirs(parent, mode=0o700, exist_ok=True)
fd, tmp_path = tempfile.mkstemp(prefix=".zeroclick.env.", dir=parent)
try:
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        out.writelines(lines)
    os.chmod(tmp_path, 0o600)
    os.replace(tmp_path, env_path)
    os.chmod(env_path, 0o600)
except Exception:
    if os.path.exists(tmp_path):
        os.unlink(tmp_path)
    raise

print("Saved signing secret (kid=%s) to %s (mode 0600). Secret value is intentionally not printed." % (kid, env_path))
' "$ENV_FILE" "$SELLER_ID" "$SERVICE_SLUG" "$UPSTREAM_BASE_URL"
    fi

    echo "== Step 3: Create \$0 free_trial Plan =="
    PLAN_REQ="$(python3 - "$SELLER_ID" "$PLAN_SLUG" "$VERIFIED_EMAIL_POLICY" <<'PY'
import json, sys
print(json.dumps({
    "sellerId": sys.argv[1],
    "name": "Drive9 Free Trial",
    "slug": sys.argv[2],
    "billingMode": "free_trial",
    "interval": "none",
    "basePriceUsd": "0",
    "verifiedEmailPolicy": sys.argv[3],
}))
PY
)"
    if [[ "$DRY_RUN" != "0" ]]; then
      call_api POST /v1/plans/ "$PLAN_REQ"
    else
      call_api POST /v1/plans/ "$PLAN_REQ" | python3 -c '
import json, sys
d = json.load(sys.stdin)
p = d.get("plan", d)
print("Created plan: id=%s slug=%s billingMode=%s verifiedEmailPolicy=%s" % (p.get("id"), p.get("slug"), p.get("billingMode"), p.get("verifiedEmailPolicy")))
'
    fi

    echo "== Step 4: Inspect Stateful Access Status =="
    if [[ "$DRY_RUN" != "0" ]]; then
      call_api GET "/v1/sellers/$SELLER_ID/stateful-access"
      echo "[DRY-RUN] If stateful=true, would PATCH /v1/sellers/$SELLER_ID/stateful-access with accessEndpointUrl=$UPSTREAM_BASE_URL/zeroclick/access"
    else
      SA_JSON="$(call_api GET "/v1/sellers/$SELLER_ID/stateful-access")"
      STATEFUL_NOW="$(printf '%s' "$SA_JSON" | python3 -c '
import json, sys
d = json.load(sys.stdin)
print("true" if d.get("stateful") else "false")
sys.stderr.write("Stateful access: stateful=%s accessEndpointUrl=%s\n" % (d.get("stateful"), d.get("accessEndpointUrl")))
')"
      if [[ "$STATEFUL_NOW" == "true" ]]; then
        PATCH_REQ="$(python3 - "$UPSTREAM_BASE_URL" <<'PY'
import json, sys
print(json.dumps({"accessEndpointUrl": sys.argv[1].rstrip("/") + "/zeroclick/access"}))
PY
)"
        call_api PATCH "/v1/sellers/$SELLER_ID/stateful-access" "$PATCH_REQ" | python3 -c '
import json, sys
d = json.load(sys.stdin)
print("Configured stateful accessEndpointUrl=%s" % (d.get("accessEndpointUrl"),))
'
      else
        echo "Note: stateful=false. Lane 2 (Identify free provision) works now; email help@zeroclick.ai to enable Lane 1 (Stateful Seller)."
      fi
    fi

    echo "== Next: start the Go bridge (it auto-loads $ENV_FILE), then run: DRY_RUN=0 ./bootstrap_zeroclick.sh verify =="
    ;;

  verify)
    load_env_file
    SELLER_ID="${ZEROCLICK_SELLER_ID:-<SELLER_ID>}"
    UPSTREAM_BASE_URL="${UPSTREAM_BASE_URL:-https://your-public-bridge.example.com}"

    echo "== Step 1: Check Bridge /healthz at $UPSTREAM_BASE_URL/healthz =="
    if [[ "$DRY_RUN" != "0" ]]; then
      echo "[DRY-RUN] GET $UPSTREAM_BASE_URL/healthz"
    else
      curl -fsS "$UPSTREAM_BASE_URL/healthz"
      echo
    fi

    echo "== Step 2: Run ZeroClick Official API Setup Verification =="
    VERIFY_REQ='{"endpoints":[{"method":"post","path":"/v1/zeroclick/provision"}]}'
    if [[ "$DRY_RUN" != "0" ]]; then
      call_api POST "/v1/sellers/$SELLER_ID/onboarding/verify/api-setup" "$VERIFY_REQ"
      call_api GET "/v1/sellers/$SELLER_ID/onboarding"
    else
      if [[ -z "${ZEROCLICK_SELLER_ID:-}" ]]; then
        echo "ERROR: ZEROCLICK_SELLER_ID is missing. Run 'init' first or check $ENV_FILE." >&2
        exit 1
      fi
      call_api POST "/v1/sellers/$SELLER_ID/onboarding/verify/api-setup" "$VERIFY_REQ" | python3 -c '
import json, sys
d = json.load(sys.stdin)
st = (d.get("step") or {}).get("status")
print("verify/api-setup completed=%s step_status=%s" % (d.get("completed"), st))
for chk in d.get("checks", []):
    print("  - endpoint=%s ok=%s status=%s note=%s" % (chk.get("endpoint"), chk.get("ok"), chk.get("status"), chk.get("note")))
'
      echo "== Step 3: Read Onboarding Progress =="
      call_api GET "/v1/sellers/$SELLER_ID/onboarding" | python3 -c '
import json, sys
d = json.load(sys.stdin)
steps = d.get("steps") or (d.get("onboarding") or {}).get("steps") or []
for st in steps:
    print("  - %s: %s" % (st.get("step"), st.get("status")))
'
    fi
    ;;

  *)
    echo "Usage: $0 [set-key|init|verify]" >&2
    exit 2
    ;;
esac
