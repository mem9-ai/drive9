// /v1/git-workspaces — Git workspace index & fast/blobless sub-resources
// per drive9-server-api-spec.md.
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::RawQuery;
use axum::http::{HeaderMap, Method, Uri};
use axum::response::Response;
use base64::Engine;
use rusqlite::Connection;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::store::{canonicalize, now_secs, StoreError, TenantDb};
use super::{auth, body_json, err_resp, json_resp, parse_query, percent_decode, random_hex, AppState};

const GIT_OVERLAY_PAGE_SIZE: usize = 200;
const GIT_OVERLAY_MAX_PAGE_SIZE: usize = 1000;
const RENAME_OP_PREFIX: &str = "rename-op:";
const RENAME_DST_OP_PREFIX: &str = "rename-dst-op:";
const RENAME_ABORT_OP_PREFIX: &str = "rename-abort-op:";
const MAX_RENAME_OP_ID_LEN: usize = 128;

fn now_rfc3339_millis() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn millis_to_rfc3339(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(now_rfc3339_millis)
}

fn parse_updated_at_ms(row: Option<&Value>) -> Option<i64> {
    row.and_then(|r| r["updated_at"].as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.timestamp_millis())
}

fn next_monotonic_millis(prevs: &[Option<&Value>]) -> String {
    let mut next_ms = chrono::Utc::now().timestamp_millis();
    for prev in prevs {
        if let Some(prev_ms) = parse_updated_at_ms(*prev) {
            next_ms = next_ms.max(prev_ms.saturating_add(1));
        }
    }
    millis_to_rfc3339(next_ms)
}

fn validate_overlay_path(raw: &str) -> Result<String, &'static str> {
    if raw.is_empty() {
        return Err("path is required");
    }
    if raw.len() > 1024 {
        return Err("path exceeds 1024 bytes");
    }
    if raw.starts_with('/') {
        return Err("path must be relative");
    }
    if raw.ends_with('/') {
        return Err("path must not end with slash");
    }
    if raw.contains('\0') {
        return Err("path contains NUL");
    }
    if raw.contains('\\') {
        return Err("path contains backslash");
    }
    for seg in raw.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err("path contains invalid segment");
        }
        if seg.len() > 255 {
            return Err("path segment exceeds 255 bytes");
        }
    }
    Ok(raw.to_string())
}

fn validate_rename_op_id(op_id: &str) -> Result<(), &'static str> {
    if op_id.len() > MAX_RENAME_OP_ID_LEN {
        return Err("op_id exceeds 128 bytes");
    }
    if op_id
        .chars()
        .any(|c| c.is_whitespace() || c == '\0' || c == ':')
    {
        return Err("op_id contains forbidden characters");
    }
    Ok(())
}

fn is_internal_storage_ref(storage_type: &str, storage_ref: &str) -> bool {
    storage_type.is_empty()
        && (storage_ref.starts_with(RENAME_OP_PREFIX)
            || storage_ref.starts_with(RENAME_DST_OP_PREFIX)
            || storage_ref.starts_with(RENAME_ABORT_OP_PREFIX))
}

fn sanitize_storage_ref<'a>(storage_type: &str, storage_ref: &'a str) -> &'a str {
    if is_internal_storage_ref(storage_type, storage_ref) {
        ""
    } else {
        storage_ref
    }
}

fn parse_rename_marker(row: &Value) -> Option<(&str, &str)> {
    if row["op"].as_str() != Some("whiteout") {
        return None;
    }
    if !row["storage_type"].as_str().unwrap_or("").is_empty() {
        return None;
    }
    let sref = row["storage_ref"].as_str()?;
    let rest = sref.strip_prefix(RENAME_OP_PREFIX)?;
    let (op_id, fp) = rest.split_once(':')?;
    if op_id.is_empty() || fp.is_empty() {
        return None;
    }
    Some((op_id, fp))
}

fn parse_rename_dst_marker(row: &Value) -> Option<(&str, &str)> {
    if row["op"].as_str() == Some("whiteout") {
        return None;
    }
    if !row["storage_type"].as_str().unwrap_or("").is_empty() {
        return None;
    }
    let sref = row["storage_ref"].as_str()?;
    let rest = sref.strip_prefix(RENAME_DST_OP_PREFIX)?;
    let (op_id, fp) = rest.split_once(':')?;
    if op_id.is_empty() || fp.is_empty() {
        return None;
    }
    Some((op_id, fp))
}

fn parse_rename_abort_marker(row: &Value) -> Option<&str> {
    if !row["storage_type"].as_str().unwrap_or("").is_empty() {
        return None;
    }
    let sref = row["storage_ref"].as_str()?;
    let op_id = sref.strip_prefix(RENAME_ABORT_OP_PREFIX)?;
    if op_id.is_empty() {
        return None;
    }
    Some(op_id)
}

fn sanitize_overlay_entry(mut v: Value) -> Value {
    let st = v["storage_type"].as_str().unwrap_or("");
    let sr = v["storage_ref"].as_str().unwrap_or("");
    if is_internal_storage_ref(st, sr) {
        v["storage_ref"] = json!("");
    }
    v
}

fn sanitized_storage_ref(row: &Value) -> &str {
    let st = row["storage_type"].as_str().unwrap_or("");
    let sr = row["storage_ref"].as_str().unwrap_or("");
    sanitize_storage_ref(st, sr)
}

fn effective_checksum(row: &Value) -> String {
    let cs = row["checksum_sha256"].as_str().unwrap_or("").trim();
    if !cs.is_empty() {
        return cs.to_ascii_lowercase();
    }
    let op = row["op"].as_str().unwrap_or("");
    let st = row["storage_type"].as_str().unwrap_or("");
    if op == "whiteout" || !st.is_empty() {
        return String::new();
    }
    let size_bytes = row["size_bytes"].as_i64().unwrap_or(0);
    let raw = row
        .get("content")
        .and_then(Value::as_str)
        .and_then(|b64| base64::engine::general_purpose::STANDARD.decode(b64).ok())
        .unwrap_or_default();
    if size_bytes == raw.len() as i64 {
        hex::encode(Sha256::digest(&raw))
    } else {
        String::new()
    }
}

#[allow(clippy::too_many_arguments)]
fn compute_rename_fingerprint(
    src_path: &str,
    dst_path: &str,
    dst_op: &str,
    dst_kind: &str,
    dst_mode: &str,
    dst_storage_type: &str,
    dst_storage_ref: &str,
    dst_storage_ref_hash: &str,
    dst_checksum: &str,
    dst_size_bytes: i64,
    dst_base_object_sha: &str,
    content_sha256: &str,
    src_whiteout_kind: &str,
) -> String {
    let canonical = json!([
        src_path,
        dst_path,
        dst_op,
        dst_kind,
        dst_mode,
        dst_storage_type,
        dst_storage_ref,
        dst_storage_ref_hash,
        dst_checksum,
        dst_size_bytes,
        dst_base_object_sha,
        content_sha256,
        src_whiteout_kind,
    ])
    .to_string();
    hex::encode(Sha256::digest(canonical.as_bytes()))
}

fn validate_precondition(p: &Value) -> Result<(), &'static str> {
    if !p.is_object() {
        return Err("precondition must be an object");
    }
    if let Some(u) = p.get("updated_at")
        && !u.is_null()
    {
        let Some(s) = u.as_str() else {
            return Err("precondition updated_at must be a string");
        };
        if !s.is_empty() && chrono::DateTime::parse_from_rfc3339(s).is_err() {
            return Err("invalid precondition updated_at");
        }
    }
    if let Some(sz) = p.get("size_bytes")
        && !sz.is_null()
        && sz.as_i64().is_none()
    {
        return Err("invalid precondition size_bytes");
    }
    Ok(())
}

fn check_precondition(expected: &Value, actual: Option<&Value>) -> bool {
    let exists = expected["exists"].as_bool().unwrap_or(false);
    if !exists {
        return actual.is_none();
    }
    let Some(row) = actual else {
        return false;
    };
    if let Some(op) = expected["op"].as_str().filter(|s| !s.is_empty())
        && row["op"].as_str().unwrap_or("") != op
    {
        return false;
    }
    if let Some(mode) = expected["mode"].as_str().filter(|s| !s.is_empty())
        && row["mode"].as_str().unwrap_or("") != mode
    {
        return false;
    }
    if let Some(st) = expected["storage_type"].as_str().filter(|s| !s.is_empty())
        && row["storage_type"].as_str().unwrap_or("") != st
    {
        return false;
    }
    if let Some(sr) = expected["storage_ref"].as_str().filter(|s| !s.is_empty())
        && sanitized_storage_ref(row) != sr
    {
        return false;
    }
    if let Some(cs) = expected["checksum_sha256"].as_str().filter(|s| !s.is_empty())
        && !effective_checksum(row).eq_ignore_ascii_case(cs)
    {
        return false;
    }
    if let Some(sz) = expected.get("size_bytes").and_then(Value::as_i64)
        && row["size_bytes"].as_i64().unwrap_or(0) != sz
    {
        return false;
    }
    if let Some(ts) = expected["updated_at"].as_str().filter(|s| !s.is_empty()) {
        let Ok(exp_dt) = chrono::DateTime::parse_from_rfc3339(ts) else {
            return false;
        };
        let row_ts = row["updated_at"].as_str().unwrap_or("");
        let Ok(row_dt) = chrono::DateTime::parse_from_rfc3339(row_ts) else {
            return false;
        };
        if exp_dt.timestamp_millis() != row_dt.timestamp_millis() {
            return false;
        }
    }
    true
}

fn is_valid_overlay_kind(kind: &str) -> bool {
    matches!(kind, "file" | "dir" | "symlink" | "submodule")
}

fn query_overlay_row(conn: &Connection, ws_id: &str, path: &str) -> Option<Value> {
    conn.query_row(
        "SELECT payload_json FROM git_ws_overlays WHERE workspace_id = ?1 AND path = ?2",
        rusqlite::params![ws_id, path],
        |r| r.get::<_, String>(0),
    )
    .ok()
    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
}

fn query_param(raw: Option<&str>, key: &str) -> Option<String> {
    raw?.split('&').filter(|s| !s.is_empty()).find_map(|kv| {
        let (k, v) = match kv.split_once('=') {
            Some((k, v)) => (k, v),
            None => (kv, ""),
        };
        let dec = |s: &str| percent_decode(&s.replace('+', " "));
        if dec(k) == key {
            Some(dec(v))
        } else {
            None
        }
    })
}

fn rfc3339_secs(secs: i64) -> String {
    chrono::DateTime::from_timestamp(secs, 0)
        .map(|d| d.to_rfc3339())
        .unwrap_or_default()
}

struct GitWorkspaceRow {
    workspace_id: String,
    root_path: String,
    repo_url: String,
    remote_name: String,
    branch_name: String,
    base_commit: String,
    head_commit: String,
    mode: String,
    workspace_kind: String,
    common_workspace_id: String,
    worktree_name: String,
    gitdir_rel: String,
    status: String,
    created_at: i64,
    updated_at: i64,
}

fn ensure_tables(conn: &Connection) {
    let _ = conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS git_workspaces (
            workspace_id        TEXT PRIMARY KEY,
            root_path           TEXT NOT NULL,
            repo_url            TEXT NOT NULL DEFAULT '',
            remote_name         TEXT NOT NULL DEFAULT '',
            branch_name         TEXT NOT NULL DEFAULT '',
            base_commit         TEXT NOT NULL DEFAULT '',
            head_commit         TEXT NOT NULL DEFAULT '',
            mode                TEXT NOT NULL DEFAULT '',
            workspace_kind      TEXT NOT NULL DEFAULT '',
            common_workspace_id TEXT NOT NULL DEFAULT '',
            worktree_name       TEXT NOT NULL DEFAULT '',
            gitdir_rel          TEXT NOT NULL DEFAULT '',
            status              TEXT NOT NULL DEFAULT 'active',
            created_at          INTEGER NOT NULL,
            updated_at          INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS git_ws_trees (
            workspace_id TEXT NOT NULL,
            commit_sha   TEXT NOT NULL,
            nodes_json   TEXT NOT NULL,
            PRIMARY KEY (workspace_id, commit_sha)
        );
        CREATE TABLE IF NOT EXISTS git_ws_states (
            workspace_id TEXT PRIMARY KEY,
            payload_json TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS git_ws_packs (
            workspace_id TEXT NOT NULL,
            pack_id      TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (workspace_id, pack_id)
        );
        CREATE TABLE IF NOT EXISTS git_ws_overlays (
            workspace_id TEXT NOT NULL,
            path         TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (workspace_id, path)
        );",
    );
}

fn ws_to_json(r: &GitWorkspaceRow) -> Value {
    let fmt = |secs: i64| {
        chrono::DateTime::from_timestamp(secs, 0)
            .map(|d| d.to_rfc3339())
            .unwrap_or_default()
    };
    json!({
        "workspace_id": r.workspace_id,
        "root_path": r.root_path,
        "repo_url": r.repo_url,
        "remote_name": r.remote_name,
        "branch_name": r.branch_name,
        "base_commit": r.base_commit,
        "head_commit": r.head_commit,
        "mode": r.mode,
        "workspace_kind": r.workspace_kind,
        "common_workspace_id": r.common_workspace_id,
        "worktree_name": r.worktree_name,
        "gitdir_rel": r.gitdir_rel,
        "status": r.status,
        "created_at": fmt(r.created_at),
        "updated_at": fmt(r.updated_at),
    })
}

fn row_to_ws(r: &rusqlite::Row) -> rusqlite::Result<GitWorkspaceRow> {
    Ok(GitWorkspaceRow {
        workspace_id: r.get(0)?,
        root_path: r.get(1)?,
        repo_url: r.get(2)?,
        remote_name: r.get(3)?,
        branch_name: r.get(4)?,
        base_commit: r.get(5)?,
        head_commit: r.get(6)?,
        mode: r.get(7)?,
        workspace_kind: r.get(8)?,
        common_workspace_id: r.get(9)?,
        worktree_name: r.get(10)?,
        gitdir_rel: r.get(11)?,
        status: r.get(12)?,
        created_at: r.get(13)?,
        updated_at: r.get(14)?,
    })
}

fn get_ws_by_id(t: &TenantDb, id: &str) -> Option<GitWorkspaceRow> {
    let conn = t.db.lock().unwrap();
    ensure_tables(&conn);
    conn.query_row(
        "SELECT workspace_id, root_path, repo_url, remote_name, branch_name, base_commit,
                head_commit, mode, workspace_kind, common_workspace_id, worktree_name,
                gitdir_rel, status, created_at, updated_at
         FROM git_workspaces WHERE workspace_id = ?1 AND status = 'active'",
        [id],
        row_to_ws,
    )
    .ok()
}

pub async fn upsert(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok((t, _)) = auth(&state, &headers) else {
        return err_resp(401, "authentication required");
    };
    let Ok(v) = body_json(body).await else {
        return err_resp(400, "malformed JSON");
    };
    let root = match canonicalize(v["root_path"].as_str().unwrap_or(""), false) {
        Ok(r) if r != "/" => r,
        _ => return err_resp(400, "invalid root_path"),
    };
    let g = |k: &str| v[k].as_str().unwrap_or("").to_string();
    // A linked worktree's gitdir_rel is an allow-listed shape, not a free path:
    // the mount republishes a tenant checkpoint at <common>/.git/<gitdir_rel>.
    // The branch is selected from the normalized kind, exactly as the Go handler
    // does — an empty kind defaults to "main" and the linked fields are ignored
    // there, whatever common_workspace_id says.
    let kind = g("workspace_kind");
    let kind = if kind.trim().is_empty() { "main" } else { kind.trim() };
    if kind == "linked" {
        let gitdir_rel = g("gitdir_rel");
        let worktree_name = g("worktree_name");
        if worktree_name.trim().is_empty() {
            return err_resp(400, "invalid worktree_name: name is required");
        }
        if worktree_name.trim().len() > 255 {
            return err_resp(400, "invalid worktree_name: name exceeds 255 bytes");
        }
        if worktree_name.trim().contains('/') || worktree_name.trim().contains('\\') {
            return err_resp(400, "invalid worktree_name: name must be a single safe path segment");
        }
        if gitdir_rel.trim().is_empty() {
            return err_resp(400, "invalid gitdir_rel: gitdir_rel is required for a linked workspace");
        }
        if !gitdir_rel_is_valid(&gitdir_rel, &worktree_name) {
            return err_resp(400, "invalid gitdir_rel: gitdir_rel must be worktrees/<worktree_name>");
        }
    }
    let now = now_secs();
    let conn = t.db.lock().unwrap();
    ensure_tables(&conn);
    let existing: Option<(String, i64)> = conn
        .query_row(
            "SELECT workspace_id, created_at FROM git_workspaces WHERE root_path = ?1 AND status = 'active'",
            [&root],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .ok();
    let id = v["workspace_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| existing.as_ref().map(|(eid, _)| eid.clone()))
        .unwrap_or_else(|| format!("gw-{}", random_hex(10)));
    let created_at = conn
        .query_row(
            "SELECT created_at FROM git_workspaces WHERE workspace_id = ?1",
            [&id],
            |r| r.get::<_, i64>(0),
        )
        .ok()
        .or_else(|| existing.as_ref().map(|(_, c)| *c))
        .unwrap_or(now);
    let g_def = |k: &str, def: &str| {
        v[k].as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(def)
            .to_string()
    };
    let row = GitWorkspaceRow {
        workspace_id: id.clone(),
        root_path: root,
        repo_url: g("repo_url"),
        remote_name: g_def("remote_name", "origin"),
        branch_name: g("branch_name"),
        base_commit: g("base_commit"),
        head_commit: g("head_commit"),
        mode: g("mode"),
        workspace_kind: g_def("workspace_kind", "standard"),
        common_workspace_id: g("common_workspace_id"),
        worktree_name: g("worktree_name"),
        gitdir_rel: g("gitdir_rel"),
        status: "active".into(),
        created_at,
        updated_at: now,
    };
    let res = conn
        .execute(
            "INSERT INTO git_workspaces
                (workspace_id, root_path, repo_url, remote_name, branch_name, base_commit,
                 head_commit, mode, workspace_kind, common_workspace_id, worktree_name,
                 gitdir_rel, status, created_at, updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'active',?13,?13)
             ON CONFLICT(workspace_id) DO UPDATE SET
                root_path=excluded.root_path, repo_url=excluded.repo_url,
                remote_name=excluded.remote_name, branch_name=excluded.branch_name,
                base_commit=excluded.base_commit, head_commit=excluded.head_commit,
                mode=excluded.mode, workspace_kind=excluded.workspace_kind,
                common_workspace_id=excluded.common_workspace_id,
                worktree_name=excluded.worktree_name, gitdir_rel=excluded.gitdir_rel,
                status='active', updated_at=excluded.updated_at",
            rusqlite::params![
                row.workspace_id,
                row.root_path,
                row.repo_url,
                row.remote_name,
                row.branch_name,
                row.base_commit,
                row.head_commit,
                row.mode,
                row.workspace_kind,
                row.common_workspace_id,
                row.worktree_name,
                row.gitdir_rel,
                now
            ],
        )
        .map_err(StoreError::Db);
    drop(conn);
    if res.is_err() {
        return err_resp(500, "upsert failed");
    }
    json_resp(200, ws_to_json(&row))
}

pub async fn list(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    headers: HeaderMap,
    raw_query: RawQuery,
) -> Response {
    let Ok((t, _)) = auth(&state, &headers) else {
        return err_resp(401, "authentication required");
    };
    let root_filter = raw_query
        .0
        .as_deref()
        .map(|q| parse_query(Some(q)))
        .and_then(|q| {
            q.iter()
                .find(|(k, _)| k == "root_path")
                .and_then(|(_, v)| v.clone())
        });

    let rows: Vec<GitWorkspaceRow> = {
        let conn = t.db.lock().unwrap();
        ensure_tables(&conn);
        let mut stmt = match conn.prepare(
            "SELECT workspace_id, root_path, repo_url, remote_name, branch_name, base_commit,
                    head_commit, mode, workspace_kind, common_workspace_id, worktree_name,
                    gitdir_rel, status, created_at, updated_at
             FROM git_workspaces WHERE status = 'active' ORDER BY root_path",
        ) {
            Ok(s) => s,
            Err(_) => return err_resp(500, "query failed"),
        };
        stmt.query_map([], row_to_ws)
            .map(|rs| rs.flatten().collect())
            .unwrap_or_default()
    };

    if let Some(rf) = root_filter {
        let norm = canonicalize(&rf, false).unwrap_or(rf);
        return match rows
            .iter()
            .find(|w| w.root_path.trim_end_matches('/') == norm.trim_end_matches('/'))
        {
            Some(w) => json_resp(200, ws_to_json(w)),
            None => err_resp(404, "git workspace not found"),
        };
    }

    let out: Vec<Value> = rows.iter().map(ws_to_json).collect();
    json_resp(200, json!({ "workspaces": out }))
}

pub async fn object(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    headers: HeaderMap,
    raw_query: RawQuery,
    uri: Uri,
    method: Method,
    body: Bytes,
) -> Response {
    let Ok((t, _)) = auth(&state, &headers) else {
        return err_resp(401, "authentication required");
    };
    let rest = uri
        .path()
        .trim_start_matches("/v1/git-workspaces/")
        .trim_matches('/');
    if rest.is_empty() {
        return err_resp(404, "not found");
    }
    let query = parse_query(raw_query.0.as_deref());
    let segs: Vec<&str> = rest.split('/').collect();

    match (segs.as_slice(), method.as_str()) {
        ([id], "GET") => match get_ws_by_id(&t, id) {
            Some(ws) => json_resp(200, ws_to_json(&ws)),
            None => err_resp(404, "workspace not found"),
        },
        ([id], "DELETE") => {
            let conn = t.db.lock().unwrap();
            ensure_tables(&conn);
            let _ = conn.execute(
                "UPDATE git_workspaces SET status = 'deleted', updated_at = ?2 WHERE workspace_id = ?1",
                rusqlite::params![id, now_secs()],
            );
            json_resp(200, json!({ "status": "ok" }))
        }
        ([id, "tree"], "POST") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Ok(v) = body_json(body).await else {
                return err_resp(400, "invalid JSON");
            };
            let sha = v["commit_sha"].as_str().unwrap_or("").to_string();
            let nodes = v["nodes"].as_array().cloned().unwrap_or_default();
            if sha.is_empty() {
                return err_resp(400, "commit_sha required");
            }
            let conn = t.db.lock().unwrap();
            let _ = conn.execute(
                "INSERT OR REPLACE INTO git_ws_trees (workspace_id, commit_sha, nodes_json) VALUES (?1, ?2, ?3)",
                rusqlite::params![id, sha, serde_json::to_string(&nodes).unwrap_or_default()],
            );
            json_resp(200, json!({ "status": "ok", "replaced": nodes.len() }))
        }
        ([id, "tree"], "GET") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Some(sha) = query
                .iter()
                .find(|(k, _)| k == "commit_sha")
                .and_then(|(_, v)| v.clone())
                .filter(|s| !s.is_empty())
            else {
                return err_resp(400, "commit_sha required");
            };
            let conn = t.db.lock().unwrap();
            let raw: Option<String> = conn
                .query_row(
                    "SELECT nodes_json FROM git_ws_trees WHERE workspace_id = ?1 AND commit_sha = ?2",
                    rusqlite::params![id, sha],
                    |r| r.get(0),
                )
                .ok();
            let nodes: Vec<Value> = raw
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default();
            json_resp(200, json!({ "commit_sha": sha, "nodes": nodes }))
        }
        ([id, "git-state"], "POST" | "PUT") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Ok(mut v) = body_json(body).await else {
                return err_resp(400, "invalid JSON");
            };
            let ts = rfc3339_secs(now_secs());
            v["workspace_id"] = json!(id);
            if v.get("created_at").and_then(Value::as_str).is_none() {
                v["created_at"] = json!(ts);
            }
            v["updated_at"] = json!(ts);
            if let Some(b64) = v.get("content").and_then(Value::as_str)
                && let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64)
            {
                if v.get("size_bytes").and_then(Value::as_i64).unwrap_or(0) == 0 {
                    v["size_bytes"] = json!(raw.len() as i64);
                }
                if v.get("checksum_sha256")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .is_empty()
                {
                    v["checksum_sha256"] = json!(hex::encode(Sha256::digest(&raw)));
                }
            }
            let conn = t.db.lock().unwrap();
            let _ = conn.execute(
                "INSERT OR REPLACE INTO git_ws_states (workspace_id, payload_json) VALUES (?1, ?2)",
                rusqlite::params![id, v.to_string()],
            );
            json_resp(200, v)
        }
        ([id, "git-state"], "GET") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let conn = t.db.lock().unwrap();
            match conn.query_row(
                "SELECT payload_json FROM git_ws_states WHERE workspace_id = ?1",
                [id],
                |r| r.get::<_, String>(0),
            ) {
                Ok(raw) => json_resp(200, serde_json::from_str(&raw).unwrap_or(json!({}))),
                Err(_) => err_resp(404, "git state not found"),
            }
        }
        ([id, "object-packs"], "POST" | "PUT") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Ok(mut v) = body_json(body).await else {
                return err_resp(400, "invalid JSON");
            };
            let pack_id = v["pack_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(String::from)
                .unwrap_or_else(|| format!("pack-{}", random_hex(8)));
            v["workspace_id"] = json!(id);
            v["pack_id"] = json!(pack_id);
            if v.get("created_at").and_then(Value::as_str).is_none() {
                v["created_at"] = json!(rfc3339_secs(now_secs()));
            }
            if let Some(b64) = v.get("content").and_then(Value::as_str)
                && let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64)
            {
                if v.get("size_bytes").and_then(Value::as_i64).unwrap_or(0) == 0 {
                    v["size_bytes"] = json!(raw.len() as i64);
                }
                if v.get("checksum_sha256")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .is_empty()
                {
                    v["checksum_sha256"] = json!(hex::encode(Sha256::digest(&raw)));
                }
            }
            let conn = t.db.lock().unwrap();
            let _ = conn.execute(
                "INSERT OR REPLACE INTO git_ws_packs (workspace_id, pack_id, payload_json) VALUES (?1, ?2, ?3)",
                rusqlite::params![id, pack_id, v.to_string()],
            );
            json_resp(200, v)
        }
        ([id, "object-packs"], "GET") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let conn = t.db.lock().unwrap();
            let packs: Vec<Value> = conn
                .prepare("SELECT payload_json FROM git_ws_packs WHERE workspace_id = ?1")
                .ok()
                .and_then(|mut s| {
                    s.query_map([id], |r| r.get::<_, String>(0))
                        .ok()
                        .map(|rs| {
                            rs.flatten()
                                .filter_map(|raw| serde_json::from_str::<Value>(&raw).ok())
                                .collect()
                        })
                })
                .unwrap_or_default();
            json_resp(200, json!({ "packs": packs }))
        }
        ([id, "object-packs", pack_id], "GET") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let conn = t.db.lock().unwrap();
            match conn.query_row(
                "SELECT payload_json FROM git_ws_packs WHERE workspace_id = ?1 AND pack_id = ?2",
                rusqlite::params![id, pack_id],
                |r| r.get::<_, String>(0),
            ) {
                Ok(raw) => json_resp(200, serde_json::from_str(&raw).unwrap_or(json!({}))),
                Err(_) => err_resp(404, "pack not found"),
            }
        }
        ([id, "overlay"], "POST" | "PUT") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Ok(mut v) = body_json(body).await else {
                return err_resp(400, "invalid JSON");
            };
            let path = v["path"].as_str().unwrap_or("").to_string();
            if path.is_empty() {
                return err_resp(400, "overlay path required");
            }
            let st = v["storage_type"].as_str().unwrap_or("").trim().to_string();
            v["storage_type"] = json!(st);
            let sr = sanitize_storage_ref(&st, v["storage_ref"].as_str().unwrap_or("").trim())
                .to_string();
            v["storage_ref"] = json!(sr);
            v["workspace_id"] = json!(id);
            if v.get("op")
                .and_then(Value::as_str)
                .unwrap_or("")
                .is_empty()
            {
                v["op"] = json!("upsert");
            }
            if v.get("kind")
                .and_then(Value::as_str)
                .unwrap_or("")
                .is_empty()
            {
                v["kind"] = json!("file");
            }
            let op = v["op"].as_str().unwrap_or("upsert").to_string();
            if op == "whiteout" {
                v["size_bytes"] = json!(0);
                v["checksum_sha256"] = json!("");
            } else if let Some(b64) = v.get("content").and_then(Value::as_str)
                && let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64)
            {
                if v.get("size_bytes").and_then(Value::as_i64).unwrap_or(0) == 0 {
                    v["size_bytes"] = json!(raw.len() as i64);
                }
                if st.is_empty()
                    && v.get("checksum_sha256")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .is_empty()
                    && v.get("size_bytes").and_then(Value::as_i64).unwrap_or(0) == raw.len() as i64
                {
                    v["checksum_sha256"] = json!(hex::encode(Sha256::digest(&raw)));
                }
            }
            let conn = t.db.lock().unwrap();
            let existing_row = query_overlay_row(&conn, id, &path);
            let ts = next_monotonic_millis(&[existing_row.as_ref()]);
            let existing_created = existing_row
                .as_ref()
                .and_then(|r| r["created_at"].as_str().map(String::from));
            if v.get("created_at").and_then(Value::as_str).is_none() {
                v["created_at"] = json!(existing_created.unwrap_or_else(|| ts.clone()));
            }
            v["updated_at"] = json!(ts);
            let _ = conn.execute(
                "INSERT OR REPLACE INTO git_ws_overlays (workspace_id, path, payload_json) VALUES (?1, ?2, ?3)",
                rusqlite::params![id, path, v.to_string()],
            );
            json_resp(200, sanitize_overlay_entry(v))
        }
        ([id, "overlay"], "GET") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let path_q = query_param(raw_query.0.as_deref(), "path").filter(|s| !s.is_empty());
            if let Some(p) = path_q {
                let conn = t.db.lock().unwrap();
                return match conn.query_row(
                    "SELECT payload_json FROM git_ws_overlays WHERE workspace_id = ?1 AND path = ?2",
                    rusqlite::params![id, p],
                    |r| r.get::<_, String>(0),
                ) {
                    Ok(raw) => json_resp(
                        200,
                        sanitize_overlay_entry(serde_json::from_str(&raw).unwrap_or(json!({}))),
                    ),
                    Err(_) => err_resp(404, "overlay entry not found"),
                };
            }
            let limit = match query_param(raw_query.0.as_deref(), "limit")
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
            {
                Some(raw) => match raw.parse::<i64>() {
                    Ok(parsed) if parsed > 0 => (parsed as usize).min(GIT_OVERLAY_MAX_PAGE_SIZE),
                    _ => return err_resp(400, "limit must be a positive integer"),
                },
                None => GIT_OVERLAY_PAGE_SIZE,
            };
            let after = query_param(raw_query.0.as_deref(), "after").unwrap_or_default();
            let conn = t.db.lock().unwrap();
            let mut rows: Vec<(String, Value)> = conn
                .prepare(
                    "SELECT path, payload_json FROM git_ws_overlays
                     WHERE workspace_id = ?1 AND path > ?2
                     ORDER BY path
                     LIMIT ?3",
                )
                .ok()
                .and_then(|mut s| {
                    s.query_map(rusqlite::params![id, after, (limit + 1) as i64], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })
                    .ok()
                    .map(|rs| {
                        rs.flatten()
                            .filter_map(|(p, raw)| {
                                serde_json::from_str::<Value>(&raw)
                                    .ok()
                                    .map(|v| (p, sanitize_overlay_entry(v)))
                            })
                            .collect()
                    })
                })
                .unwrap_or_default();
            let next_after = if rows.len() > limit {
                rows.truncate(limit);
                rows.last().map(|(p, _)| p.clone())
            } else {
                None
            };
            let entries: Vec<Value> = rows.into_iter().map(|(_, v)| v).collect();
            let mut resp = json!({ "entries": entries });
            if let Some(next) = next_after {
                resp["next_after"] = json!(next);
            }
            json_resp(200, resp)
        }
        ([id, "overlay", "rename"], "POST") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Ok(v) = body_json(body).await else {
                return err_resp(400, "invalid JSON");
            };
            let src_path = match validate_overlay_path(v["src_path"].as_str().unwrap_or("")) {
                Ok(p) => p,
                Err(msg) => return err_resp(400, &format!("invalid src_path: {msg}")),
            };
            let dst_path = match validate_overlay_path(v["dst_path"].as_str().unwrap_or("")) {
                Ok(p) => p,
                Err(msg) => return err_resp(400, &format!("invalid dst_path: {msg}")),
            };
            if src_path == dst_path {
                return err_resp(400, "src_path and dst_path must differ");
            }
            let op_id = v["op_id"].as_str().unwrap_or("").to_string();
            if !op_id.is_empty()
                && let Err(msg) = validate_rename_op_id(&op_id)
            {
                return err_resp(400, msg);
            }
            let Some(dst_entry) = v.get("dst_entry").filter(|e| e.is_object()) else {
                return err_resp(400, "dst_entry is required");
            };
            if let Some(dp) = dst_entry.get("path").and_then(Value::as_str)
                && !dp.is_empty()
                && dp != dst_path
            {
                return err_resp(400, "dst_entry.path must match dst_path");
            }
            let dst_op = {
                let raw = dst_entry["op"].as_str().unwrap_or("").trim();
                if raw.is_empty() { "upsert" } else { raw }.to_string()
            };
            if dst_op == "whiteout" {
                return err_resp(400, "dst_entry.op cannot be whiteout");
            }
            if !matches!(dst_op.as_str(), "upsert" | "chmod" | "symlink") {
                return err_resp(400, "invalid dst_entry.op");
            }
            let dst_kind = {
                let raw = dst_entry["kind"].as_str().unwrap_or("").trim();
                if raw.is_empty() { "file" } else { raw }.to_string()
            };
            if !is_valid_overlay_kind(&dst_kind) {
                return err_resp(400, "invalid dst_entry.kind");
            }
            let dst_mode = dst_entry["mode"].as_str().unwrap_or("").trim().to_string();
            let dst_storage_type = dst_entry["storage_type"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_string();
            let dst_storage_ref = sanitize_storage_ref(
                &dst_storage_type,
                dst_entry["storage_ref"].as_str().unwrap_or("").trim(),
            )
            .to_string();
            let dst_storage_ref_hash = dst_entry["storage_ref_hash"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_string();
            let dst_base_object_sha = dst_entry["base_object_sha"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_string();
            let dst_content_b64 = dst_entry
                .get("content")
                .and_then(Value::as_str)
                .map(String::from);
            let dst_raw_content = match &dst_content_b64 {
                Some(b64) if !b64.is_empty() => {
                    match base64::engine::general_purpose::STANDARD.decode(b64) {
                        Ok(raw) => raw,
                        Err(_) => return err_resp(400, "invalid dst_entry.content base64"),
                    }
                }
                _ => Vec::new(),
            };
            let mut dst_size_bytes = dst_entry
                .get("size_bytes")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if dst_size_bytes < 0 {
                return err_resp(400, "dst_entry.size_bytes must be non-negative");
            }
            if dst_size_bytes == 0 && !dst_raw_content.is_empty() {
                dst_size_bytes = dst_raw_content.len() as i64;
            } else if !dst_raw_content.is_empty() && dst_size_bytes != dst_raw_content.len() as i64 {
                return err_resp(400, "dst_entry.size_bytes does not match content length");
            }
            let content_sha256 = hex::encode(Sha256::digest(&dst_raw_content));
            let mut dst_checksum = dst_entry["checksum_sha256"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if dst_checksum.is_empty()
                && dst_storage_type.is_empty()
                && dst_size_bytes == dst_raw_content.len() as i64
            {
                dst_checksum = content_sha256.clone();
            }

            let src_whiteout_kind = match v.get("src_whiteout") {
                Some(sw) if !sw.is_null() => {
                    if !sw.is_object() {
                        return err_resp(400, "src_whiteout must be an object");
                    }
                    if let Some(sp) = sw.get("path").and_then(Value::as_str)
                        && !sp.is_empty()
                        && sp != src_path
                    {
                        return err_resp(400, "src_whiteout.path must match src_path");
                    }
                    if let Some(so) = sw.get("op").and_then(Value::as_str)
                        && !so.trim().is_empty()
                        && so.trim() != "whiteout"
                    {
                        return err_resp(400, "src_whiteout.op must be whiteout");
                    }
                    let k = sw["kind"].as_str().unwrap_or("").trim();
                    let kind = if k.is_empty() { dst_kind.as_str() } else { k };
                    if !is_valid_overlay_kind(kind) {
                        return err_resp(400, "invalid src_whiteout.kind");
                    }
                    kind.to_string()
                }
                _ => dst_kind.clone(),
            };

            let expected_src = v.get("expected_src").filter(|x| !x.is_null());
            if let Some(es) = expected_src
                && let Err(msg) = validate_precondition(es)
            {
                return err_resp(400, msg);
            }
            let expected_dst = v.get("expected_dst").filter(|x| !x.is_null());
            if let Some(ed) = expected_dst
                && let Err(msg) = validate_precondition(ed)
            {
                return err_resp(400, msg);
            }

            let fp = compute_rename_fingerprint(
                &src_path,
                &dst_path,
                &dst_op,
                &dst_kind,
                &dst_mode,
                &dst_storage_type,
                &dst_storage_ref,
                &dst_storage_ref_hash,
                &dst_checksum,
                dst_size_bytes,
                &dst_base_object_sha,
                &content_sha256,
                &src_whiteout_kind,
            );

            let mut conn = t.db.lock().unwrap();
            ensure_tables(&conn);
            let Ok(tx) =
                conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            else {
                return err_resp(500, "begin transaction failed");
            };

            let src_row = query_overlay_row(&tx, id, &src_path);
            let dst_row = query_overlay_row(&tx, id, &dst_path);

            // Idempotency check FIRST before checking preconditions (check BOTH src and dst markers).
            if !op_id.is_empty() {
                let matched_fp = src_row
                    .as_ref()
                    .and_then(parse_rename_marker)
                    .filter(|(stored_op, _)| *stored_op == op_id)
                    .map(|(_, stored_fp)| stored_fp)
                    .or_else(|| {
                        dst_row
                            .as_ref()
                            .and_then(parse_rename_dst_marker)
                            .filter(|(stored_op, _)| *stored_op == op_id)
                            .map(|(_, stored_fp)| stored_fp)
                    });
                if let Some(stored_fp) = matched_fp {
                    if stored_fp != fp {
                        return err_resp(
                            409,
                            "git overlay conflict: op_id reused with different payload",
                        );
                    }
                    let src_out = src_row
                        .map(sanitize_overlay_entry)
                        .unwrap_or_else(|| json!({}));
                    let dst_out = dst_row
                        .map(sanitize_overlay_entry)
                        .unwrap_or_else(|| json!({}));
                    return json_resp(
                        200,
                        json!({
                            "src_entry": src_out,
                            "dst_entry": dst_out,
                            "replayed": true,
                        }),
                    );
                }
            }

            if let Some(es) = expected_src
                && !check_precondition(es, src_row.as_ref())
            {
                return err_resp(409, "git overlay conflict: source precondition failed");
            }
            if let Some(ed) = expected_dst
                && !check_precondition(ed, dst_row.as_ref())
            {
                return err_resp(409, "git overlay conflict: destination precondition failed");
            }

            let now_ts = next_monotonic_millis(&[src_row.as_ref(), dst_row.as_ref()]);
            let dst_created = dst_row
                .as_ref()
                .and_then(|r| r["created_at"].as_str())
                .map(String::from)
                .unwrap_or_else(|| now_ts.clone());
            let dst_stored_ref = if !op_id.is_empty()
                && dst_storage_type.is_empty()
                && dst_storage_ref.is_empty()
            {
                format!("{RENAME_DST_OP_PREFIX}{op_id}:{fp}")
            } else {
                dst_storage_ref.clone()
            };
            let mut dst_val = json!({
                "workspace_id": id,
                "path": dst_path,
                "op": dst_op,
                "kind": dst_kind,
                "mode": dst_mode,
                "storage_type": dst_storage_type,
                "storage_ref": dst_stored_ref,
                "storage_ref_hash": dst_storage_ref_hash,
                "checksum_sha256": dst_checksum,
                "size_bytes": dst_size_bytes,
                "base_object_sha": dst_base_object_sha,
                "created_at": dst_created,
                "updated_at": now_ts,
            });
            if let Some(b64) = dst_content_b64
                && !b64.is_empty()
            {
                dst_val["content"] = json!(b64);
            }

            let src_created = src_row
                .as_ref()
                .and_then(|r| r["created_at"].as_str())
                .map(String::from)
                .unwrap_or_else(|| now_ts.clone());
            let src_marker = if !op_id.is_empty() {
                format!("{RENAME_OP_PREFIX}{op_id}:{fp}")
            } else {
                String::new()
            };
            let src_val = json!({
                "workspace_id": id,
                "path": src_path,
                "op": "whiteout",
                "kind": src_whiteout_kind,
                "mode": "",
                "storage_type": "",
                "storage_ref": src_marker,
                "storage_ref_hash": "",
                "checksum_sha256": "",
                "size_bytes": 0,
                "base_object_sha": "",
                "created_at": src_created,
                "updated_at": now_ts,
            });

            if tx
                .execute(
                    "INSERT OR REPLACE INTO git_ws_overlays (workspace_id, path, payload_json) VALUES (?1, ?2, ?3)",
                    rusqlite::params![id, dst_path, dst_val.to_string()],
                )
                .is_err()
                || tx
                    .execute(
                        "INSERT OR REPLACE INTO git_ws_overlays (workspace_id, path, payload_json) VALUES (?1, ?2, ?3)",
                        rusqlite::params![id, src_path, src_val.to_string()],
                    )
                    .is_err()
                || tx.commit().is_err()
            {
                return err_resp(500, "overlay rename commit failed");
            }

            json_resp(
                200,
                json!({
                    "src_entry": sanitize_overlay_entry(src_val),
                    "dst_entry": sanitize_overlay_entry(dst_val),
                }),
            )
        }
        ([id, "overlay", "rename"], "GET") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let op_id = query_param(raw_query.0.as_deref(), "op_id").unwrap_or_default();
            if op_id.is_empty() {
                return err_resp(400, "op_id is required");
            }
            if let Err(msg) = validate_rename_op_id(&op_id) {
                return err_resp(400, msg);
            }
            let src_raw = query_param(raw_query.0.as_deref(), "src_path").unwrap_or_default();
            let src_path = match validate_overlay_path(&src_raw) {
                Ok(p) => p,
                Err(msg) => return err_resp(400, &format!("invalid src_path: {msg}")),
            };
            let dst_path = match query_param(raw_query.0.as_deref(), "dst_path")
                .filter(|s| !s.is_empty())
            {
                Some(raw) => match validate_overlay_path(&raw) {
                    Ok(p) => Some(p),
                    Err(msg) => return err_resp(400, &format!("invalid dst_path: {msg}")),
                },
                None => None,
            };

            let conn = t.db.lock().unwrap();
            ensure_tables(&conn);
            let src_row = query_overlay_row(&conn, id, &src_path);
            let dst_row = dst_path
                .as_deref()
                .and_then(|dp| query_overlay_row(&conn, id, dp));
            let src_committed = src_row
                .as_ref()
                .and_then(parse_rename_marker)
                .is_some_and(|(stored_op, _)| stored_op == op_id);
            let dst_committed = dst_row
                .as_ref()
                .and_then(parse_rename_dst_marker)
                .is_some_and(|(stored_op, _)| stored_op == op_id);
            if !src_committed && !dst_committed {
                return json_resp(200, json!({ "committed": false }));
            }
            let mut resp = json!({ "committed": true });
            if let Some(sr) = src_row {
                resp["src_entry"] = sanitize_overlay_entry(sr);
            }
            if let Some(dr) = dst_row {
                resp["dst_entry"] = sanitize_overlay_entry(dr);
            }
            json_resp(200, resp)
        }
        ([_, "overlay", "rename"], _) => err_resp(405, "method not allowed"),
        ([id, "overlay", "rename", "abort"], "POST") => {
            if get_ws_by_id(&t, id).is_none() {
                return err_resp(404, "workspace not found");
            }
            let Ok(v) = body_json(body).await else {
                return err_resp(400, "invalid JSON");
            };
            let op_id = v["op_id"].as_str().unwrap_or("").to_string();
            if op_id.is_empty() {
                return err_resp(400, "op_id is required");
            }
            if let Err(msg) = validate_rename_op_id(&op_id) {
                return err_resp(400, msg);
            }
            let src_path = match validate_overlay_path(v["src_path"].as_str().unwrap_or("")) {
                Ok(p) => p,
                Err(msg) => return err_resp(400, &format!("invalid src_path: {msg}")),
            };
            let dst_path = match v.get("dst_path").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                Some(raw) => match validate_overlay_path(raw) {
                    Ok(p) => {
                        if p == src_path {
                            return err_resp(400, "src_path and dst_path must differ");
                        }
                        Some(p)
                    }
                    Err(msg) => return err_resp(400, &format!("invalid dst_path: {msg}")),
                },
                None => None,
            };
            let Some(expected_src) = v.get("expected_src").filter(|x| !x.is_null()) else {
                return err_resp(400, "expected_src is required");
            };
            if let Err(msg) = validate_precondition(expected_src) {
                return err_resp(400, msg);
            }
            let expected_exists = expected_src["exists"].as_bool().unwrap_or(false);
            if expected_exists
                && expected_src["updated_at"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .is_empty()
            {
                return err_resp(
                    400,
                    "expected_src.updated_at is required when expected_src.exists is true",
                );
            }
            let expected_dst = v.get("expected_dst").filter(|x| !x.is_null());
            if let Some(ed) = expected_dst {
                if dst_path.is_none() {
                    return err_resp(400, "dst_path is required when expected_dst is set");
                }
                if let Err(msg) = validate_precondition(ed) {
                    return err_resp(400, msg);
                }
                if ed["exists"].as_bool().unwrap_or(false)
                    && ed["updated_at"]
                        .as_str()
                        .unwrap_or("")
                        .trim()
                        .is_empty()
                {
                    return err_resp(
                        400,
                        "expected_dst.updated_at is required when expected_dst.exists is true",
                    );
                }
            }

            struct ParsedFence {
                op: String,
                kind: String,
                mode: String,
                storage_type: String,
                storage_ref: String,
                storage_ref_hash: String,
                base_object_sha: String,
                checksum: String,
                size_bytes: i64,
                content_b64: Option<String>,
            }
            let mut parsed_fence: Option<ParsedFence> = None;
            if !expected_exists {
                let Some(fe) = v.get("src_fence_entry").filter(|e| e.is_object()) else {
                    return err_resp(
                        400,
                        "src_fence_entry is required when expected_src.exists is false",
                    );
                };
                if let Some(fp) = fe.get("path").and_then(Value::as_str)
                    && !fp.is_empty()
                    && fp != src_path
                {
                    return err_resp(400, "src_fence_entry.path must match src_path");
                }
                let f_op = {
                    let raw = fe["op"].as_str().unwrap_or("").trim();
                    if raw.is_empty() { "upsert" } else { raw }.to_string()
                };
                if f_op == "whiteout" {
                    return err_resp(400, "src_fence_entry.op cannot be whiteout");
                }
                if !matches!(f_op.as_str(), "upsert" | "chmod" | "symlink") {
                    return err_resp(400, "invalid src_fence_entry.op");
                }
                let f_kind = {
                    let raw = fe["kind"].as_str().unwrap_or("").trim();
                    if raw.is_empty() { "file" } else { raw }.to_string()
                };
                if !is_valid_overlay_kind(&f_kind) {
                    return err_resp(400, "invalid src_fence_entry.kind");
                }
                let f_mode = fe["mode"].as_str().unwrap_or("").trim().to_string();
                let f_storage_type = fe["storage_type"].as_str().unwrap_or("").trim().to_string();
                let f_storage_ref = sanitize_storage_ref(
                    &f_storage_type,
                    fe["storage_ref"].as_str().unwrap_or("").trim(),
                )
                .to_string();
                let f_storage_ref_hash = fe["storage_ref_hash"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let f_base_object_sha = fe["base_object_sha"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let f_content_b64 = fe.get("content").and_then(Value::as_str).map(String::from);
                let f_raw_content = match &f_content_b64 {
                    Some(b64) if !b64.is_empty() => {
                        match base64::engine::general_purpose::STANDARD.decode(b64) {
                            Ok(raw) => raw,
                            Err(_) => return err_resp(400, "invalid src_fence_entry.content base64"),
                        }
                    }
                    _ => Vec::new(),
                };
                let mut f_size_bytes = fe.get("size_bytes").and_then(Value::as_i64).unwrap_or(0);
                if f_size_bytes < 0 {
                    return err_resp(400, "src_fence_entry.size_bytes must be non-negative");
                }
                if f_size_bytes == 0 && !f_raw_content.is_empty() {
                    f_size_bytes = f_raw_content.len() as i64;
                } else if !f_raw_content.is_empty() && f_size_bytes != f_raw_content.len() as i64 {
                    return err_resp(
                        400,
                        "src_fence_entry.size_bytes does not match content length",
                    );
                }
                let mut f_checksum = fe["checksum_sha256"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                if f_checksum.is_empty()
                    && f_storage_type.is_empty()
                    && f_size_bytes == f_raw_content.len() as i64
                {
                    f_checksum = hex::encode(Sha256::digest(&f_raw_content));
                }
                parsed_fence = Some(ParsedFence {
                    op: f_op,
                    kind: f_kind,
                    mode: f_mode,
                    storage_type: f_storage_type,
                    storage_ref: f_storage_ref,
                    storage_ref_hash: f_storage_ref_hash,
                    base_object_sha: f_base_object_sha,
                    checksum: f_checksum,
                    size_bytes: f_size_bytes,
                    content_b64: f_content_b64,
                });
            }

            let mut conn = t.db.lock().unwrap();
            ensure_tables(&conn);
            let Ok(tx) =
                conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            else {
                return err_resp(500, "begin transaction failed");
            };

            let src_row = query_overlay_row(&tx, id, &src_path);
            let dst_row = dst_path.as_deref().and_then(|dp| query_overlay_row(&tx, id, dp));

            let build_resp = |outcome: &str, src_e: Option<Value>, dst_e: Option<Value>| {
                let mut resp = json!({ "outcome": outcome });
                if let Some(se) = src_e {
                    resp["src_entry"] = sanitize_overlay_entry(se);
                }
                if let Some(de) = dst_e {
                    resp["dst_entry"] = sanitize_overlay_entry(de);
                }
                json_resp(200, resp)
            };

            // 1. Check committed markers FIRST (src whiteout OR dst inline) -> already committed.
            let src_committed = src_row
                .as_ref()
                .and_then(parse_rename_marker)
                .is_some_and(|(stored_op, _)| stored_op == op_id);
            let dst_committed = dst_row
                .as_ref()
                .and_then(parse_rename_dst_marker)
                .is_some_and(|(stored_op, _)| stored_op == op_id);
            if src_committed || dst_committed {
                return build_resp("committed", src_row, dst_row);
            }

            // 2. Check own abort marker on src -> idempotent retry of a previous Abort.
            let src_aborted_by_self = src_row
                .as_ref()
                .and_then(parse_rename_abort_marker)
                .is_some_and(|stored_op| stored_op == op_id);
            if src_aborted_by_self {
                return build_resp("aborted", src_row, dst_row);
            }

            // 3. If expected_src no longer matches, any delayed POST is already
            // 409-fenced. If expected_dst is provided and still matches dst,
            // neither our rename nor any other write touched dst, proving the
            // rename never committed -> "aborted" (no mutation needed).
            // Otherwise we cannot prove whether op_id committed earlier before
            // subsequent writes erased its markers -> "indeterminate".
            if !check_precondition(expected_src, src_row.as_ref()) {
                if let Some(ed) = expected_dst
                    && check_precondition(ed, dst_row.as_ref())
                {
                    return build_resp("aborted", src_row, dst_row);
                }
                return build_resp("indeterminate", src_row, dst_row);
            }

            // 4. Overlay source still matches expected_src -> advance updated_at
            // by >= 1ms and stamp rename-abort-op:<opID> if inline.
            if expected_exists {
                let mut src_val = src_row.unwrap();
                src_val["updated_at"] = json!(next_monotonic_millis(&[Some(&src_val)]));
                if src_val["storage_type"].as_str().unwrap_or("").is_empty()
                    && sanitized_storage_ref(&src_val).is_empty()
                {
                    src_val["storage_ref"] = json!(format!("{RENAME_ABORT_OP_PREFIX}{op_id}"));
                }
                if tx
                    .execute(
                        "INSERT OR REPLACE INTO git_ws_overlays (workspace_id, path, payload_json) VALUES (?1, ?2, ?3)",
                        rusqlite::params![id, src_path, src_val.to_string()],
                    )
                    .is_err()
                    || tx.commit().is_err()
                {
                    return err_resp(500, "overlay rename abort commit failed");
                }
                return build_resp("aborted", Some(src_val), dst_row);
            }

            // 5. Clean-tree source (expected_src.exists == false) -> insert
            // src_fence_entry with rename-abort-op:<opID> if inline.
            let Some(fence) = parsed_fence else {
                return err_resp(
                    400,
                    "src_fence_entry is required when expected_src.exists is false",
                );
            };
            let now_ts = next_monotonic_millis(&[]);
            let fence_stored_ref =
                if fence.storage_type.is_empty() && fence.storage_ref.is_empty() {
                    format!("{RENAME_ABORT_OP_PREFIX}{op_id}")
                } else {
                    fence.storage_ref
                };
            let mut src_val = json!({
                "workspace_id": id,
                "path": src_path,
                "op": fence.op,
                "kind": fence.kind,
                "mode": fence.mode,
                "storage_type": fence.storage_type,
                "storage_ref": fence_stored_ref,
                "storage_ref_hash": fence.storage_ref_hash,
                "checksum_sha256": fence.checksum,
                "size_bytes": fence.size_bytes,
                "base_object_sha": fence.base_object_sha,
                "created_at": now_ts,
                "updated_at": now_ts,
            });
            if let Some(b64) = fence.content_b64
                && !b64.is_empty()
            {
                src_val["content"] = json!(b64);
            }
            if tx
                .execute(
                    "INSERT OR REPLACE INTO git_ws_overlays (workspace_id, path, payload_json) VALUES (?1, ?2, ?3)",
                    rusqlite::params![id, src_path, src_val.to_string()],
                )
                .is_err()
                || tx.commit().is_err()
            {
                return err_resp(500, "overlay rename abort commit failed");
            }
            build_resp("aborted", Some(src_val), dst_row)
        }
        ([_, "overlay", "rename", "abort"], _) => err_resp(405, "method not allowed"),
        ([_], _) => err_resp(405, "method not allowed"),
        _ => err_resp(404, "not found"),
    }
}

// gitdir_rel_is_valid applies the same allow-list as the server: the admin
// directory of THIS worktree, optionally spelled with the leading ".git/".
fn gitdir_rel_is_valid(gitdir_rel: &str, worktree_name: &str) -> bool {
    if gitdir_rel.len() > 1024 || gitdir_rel.contains('\\') || gitdir_rel.contains('\0') {
        return false;
    }
    // The server bounds a worktree name to 255 bytes, so the simulator must too:
    // otherwise a scenario accepts a registration production rejects.
    if worktree_name.len() > 255 || worktree_name.trim().is_empty() {
        return false;
    }
    let rel = gitdir_rel.trim().strip_prefix(".git/").unwrap_or(gitdir_rel.trim());
    let parts: Vec<&str> = rel.split('/').collect();
    // The path component itself is what git resolves, so the dot checks apply to it
    // (a padded " .. " compares equal to parts[1] after trimming).
    let name = parts.get(1).copied().unwrap_or("");
    parts.len() == 2
        && parts[0] == "worktrees"
        && name == worktree_name.trim()
        && name != "."
        && name != ".."
        && !name.contains('\\')
}
