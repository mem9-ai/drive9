// /v1/fs/{path} domain handler per drive9-server-api-spec.md.
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use base64::Engine;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::events::{EventMeta, RichEvent};
use super::store::{
    base_name, canonicalize, matches_etag, now_secs, read_etag, ConditionalUnlinkError, Node,
    StoreError, TenantDb, BLOCK_PART_SIZE, MAX_UPLOAD_BYTES,
};
use super::{err_code_resp, err_resp, json_resp, percent_decode, AppState};

const MAX_DESCRIPTION_RUNES: usize = 2000;

pub struct FsReq {
    pub path: String, // raw URI path (percent-encoded)
    pub query: Vec<(String, Option<String>)>,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub method: String,
}

impl FsReq {
    pub fn has(&self, name: &str) -> bool {
        self.query.iter().any(|(k, _)| k == name)
    }
    pub fn sel(&self, name: &str) -> Option<String> {
        self.query
            .iter()
            .find(|(k, _)| k == name)
            .and_then(|(_, v)| v.clone())
    }
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    pub fn actor(&self) -> String {
        self.header("x-dat9-actor").unwrap_or("").to_string()
    }
}

/// Percent-decode each segment of `/v1/fs/...` and canonicalize.
fn fs_path(req: &FsReq, dir_hint: bool) -> Result<String, Response> {
    let raw = req.path.strip_prefix("/v1/fs").unwrap_or("/");
    let trailing_slash = raw.ends_with('/') || raw.is_empty();
    let mut decoded = String::from("/");
    let mut first = true;
    for seg in raw.split('/') {
        if seg.is_empty() {
            continue;
        }
        let d = percent_decode(seg);
        if d.contains('/') || d.contains('\\') || d.contains('\0') {
            return Err(err_resp(400, "invalid path segment"));
        }
        if !first {
            decoded.push('/');
        }
        decoded.push_str(&d);
        first = false;
    }
    if !first && (dir_hint || trailing_slash) {
        decoded.push('/');
    }
    canonicalize(&decoded, dir_hint || trailing_slash).map_err(|e| err_resp(400, &e))
}

async fn read_bytes(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    p: String,
) -> Result<Vec<u8>, Response> {
    match t.file_s3_key(&p) {
        Some(k) => super::s3::get_object(state.s3.clone(), k)
            .await
            .map_err(|e| err_code_resp(503, "s3_unavailable", &e)),
        None => Ok(t.file_inline(&p)),
    }
}

// read_extent_window assembles [start, end] of an extent file, fetching only
// the blocks that window touches.
pub(crate) async fn read_extent_window(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    p: &str,
    start: i64,
    end: i64,
) -> Result<Vec<u8>, Response> {
    if end < start {
        return Ok(Vec::new());
    }
    let mut out = vec![0u8; (end - start + 1) as usize];
    for (chunk, slices) in t.all_extent_chunks(p) {
        let chunk_base = chunk * super::store::CHUNK_SIZE;
        for sl in slices {
            let file_off = chunk_base + sl.off;
            if sl.len <= 0 || file_off > end || file_off + sl.len <= start {
                continue;
            }
            let block = super::s3::get_object(state.s3.clone(), sl.key)
                .await
                .map_err(|e| err_code_resp(503, "s3_unavailable", &e))?;
            // Intersect the slice with the requested window on both sides.
            let from = (start - file_off).max(0);
            let to = (end + 1 - file_off).min(sl.len);
            let boff = (sl.boff + from).max(0);
            let len = (to - from).min(block.len() as i64 - boff);
            if len <= 0 {
                continue;
            }
            let at = (file_off + from - start) as usize;
            out[at..at + len as usize]
                .copy_from_slice(&block[boff as usize..(boff + len) as usize]);
        }
    }
    Ok(out)
}

fn lookup(t: &Arc<TenantDb>, p: &str) -> Result<(String, Node), StoreError> {
    if let Ok(n) = t.get_node(p) {
        return Ok((p.to_string(), n));
    }
    if !p.ends_with('/') {
        let slashed = format!("{p}/");
        if let Ok(n) = t.get_node(&slashed) {
            return Ok((slashed, n));
        }
    }
    Err(StoreError::NotFound)
}

fn store_err(e: StoreError) -> Response {
    match e {
        StoreError::NotFound => err_resp(404, "not found"),
        StoreError::PathConflict => err_code_resp(409, "path_conflict", "path conflict"),
        StoreError::InvalidPath(msg) => err_resp(400, &msg),
        StoreError::S3(msg) => err_code_resp(503, "s3_unavailable", &msg),
        StoreError::Db(e) => err_resp(500, &format!("storage error: {e}")),
    }
}

pub(crate) fn infer_content_type(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".txt") || lower.ends_with(".md") || lower.ends_with(".go") || lower.ends_with(".py") || lower.ends_with(".rs") {
        "text/plain; charset=utf-8"
    } else if lower.ends_with(".json") {
        "application/json"
    } else if lower.ends_with(".yaml") || lower.ends_with(".yml") {
        "application/yaml"
    } else if lower.ends_with(".html") || lower.ends_with(".htm") {
        "text/html; charset=utf-8"
    } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
        "image/jpeg"
    } else if lower.ends_with(".png") {
        "image/png"
    } else {
        "application/octet-stream"
    }
}

pub async fn handle(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    if req.method == "GET" && req.has("stat") {
        return fs_stat(state, t, req).await;
    }
    if req.method == "GET" && req.has("list") {
        return fs_list(state, t, req).await;
    }
    if req.method == "GET" && req.has("tasks") {
        return fs_tasks(t, req).await;
    }
    if req.method == "GET" && req.has("find") {
        return fs_find(state, t, req).await;
    }
    if req.method == "GET" && req.has("grep") {
        let q = req.sel("grep").unwrap_or_default();
        if q.is_empty() {
            return err_resp(400, "empty grep query");
        }
        return fs_grep(state, t, req, q).await;
    }
    match req.method.as_str() {
        "GET" => fs_read(state, t, req).await,
        "HEAD" => fs_head(state, t, req).await,
        "PUT" => fs_put(state, t, req).await,
        "DELETE" => fs_delete(state, t, req).await,
        "PATCH" => fs_patch(state, t, req).await,
        "POST" => fs_post(state, t, req).await,
        _ => err_resp(405, "method not allowed"),
    }
}

fn set_file_read_headers(h: &mut HeaderMap, n: &Node) {
    let etag = read_etag(&n.inode, n.revision, n.size);
    h.insert("etag", etag.parse().unwrap());
    h.insert("accept-ranges", "bytes".parse().unwrap());
    h.insert("x-dat9-resource-id", n.inode.parse().unwrap());
    h.insert("x-dat9-revision", n.revision.to_string().parse().unwrap());
    if n.is_extent() {
        h.insert("x-dat9-extent-ino", n.inode.parse().unwrap());
    }
}

// The inline-bytes representation of an extent file carries the layout, the
// storage type and the full length alongside the classic read headers.
fn set_extent_headers(h: &mut HeaderMap, n: &Node) {
    h.insert("x-dat9-content-layout", "extent".parse().unwrap());
    h.insert("x-dat9-storage-type", "extent".parse().unwrap());
    h.insert("x-dat9-extent-length", n.size.to_string().parse().unwrap());
}

// set_read_headers adds the read validators, plus the extent hints when the
// file is extent-layout, to any response on the read route.
fn set_read_headers(h: &mut HeaderMap, n: &Node) {
    set_file_read_headers(h, n);
    if n.is_extent() {
        set_extent_headers(h, n);
    }
}

// file_error_response is err_resp plus those validators: a 412/416/409/404 on
// this route still describes the generation the request was answered for.
fn file_error_response(status: u16, message: &str, n: &Node) -> Response {
    let mut resp = err_resp(status, message);
    set_read_headers(resp.headers_mut(), n);
    resp
}

// read_guard answers a read whose selected generation moved before its bytes
// were assembled — a shorter body, a longer one, or a same-size overwrite —
// whatever the layout. The ETag includes the inode, so a delete plus same-size
// recreate is rejected too, and a vanished file answers 404.
pub(crate) fn read_guard(
    t: &TenantDb,
    p: &str,
    etag: &str,
    n: &Node,
) -> Result<(), Response> {
    match t.get_node(p) {
        Ok(after) if read_etag(&after.inode, after.revision, after.size) == etag => Ok(()),
        Ok(_) => Err(file_error_response(409, "file changed since it was opened", n)),
        // The file is gone: the body is not a representation of anything.
        Err(_) => Err(file_error_response(404, "not found", n)),
    }
}

// resolve_range owns the Range grammar for this route. `None` means the whole
// representation: no header, a unit this server does not implement (the real
// server serves the whole bytes, exactly like the classic path), or an
// If-Range that does not carry the selected generation. A `bytes` header that
// parses to no window is the 416 to answer.
fn resolve_range(
    n: &Node,
    range: Option<&str>,
    if_range: Option<&str>,
    etag: &str,
) -> Result<Option<(i64, i64)>, Response> {
    let Some(raw) = range else { return Ok(None) };
    let Some(spec) = raw.trim().strip_prefix("bytes=") else {
        return Ok(None);
    };
    if let Some(validator) = if_range
        && validator.trim() != etag
    {
        return Ok(None);
    }
    match parse_range_spec(spec, n.size) {
        Some(window) => Ok(Some(window)),
        None => Err(invalid_range_response(n)),
    }
}

// read_file_bytes reads [start, end] of the file. An extent file only fetches
// the blocks the window needs; a whole-object file is read once and sliced to
// what it actually holds (a body can be shorter than its node's size).
async fn read_file_bytes(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    p: String,
    n: &Node,
    start: i64,
    end: i64,
) -> Result<Vec<u8>, Response> {
    if end < start {
        return Ok(Vec::new());
    }
    if n.is_extent() {
        read_extent_window(state, t, &p, start, end).await
    } else {
        let data = read_bytes(state, t, p).await?;
        // Clamp to what the body actually holds: a node size and an inline body
        // can disagree, and an empty file has no byte at any offset.
        let from = (start as usize).min(data.len());
        let to = ((end as usize).saturating_add(1)).min(data.len());
        Ok(if from < to {
            data[from..to].to_vec()
        } else {
            Vec::new()
        })
    }
}

async fn fs_read(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p0 = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let (p, n) = match lookup(&t, &t.resolve(&p0)) {
        Ok(v) => v,
        Err(_) => return err_resp(404, "not found"),
    };
    if n.is_symlink() {
        let target = n.symlink_target.clone().unwrap_or_default();
        let mut resp = Response::new(axum::body::Body::from(target));
        *resp.status_mut() = StatusCode::OK;
        resp.headers_mut()
            .insert("content-type", "text/plain".parse().unwrap());
        return resp;
    }
    if n.is_dir() {
        return err_resp(404, "not found");
    }

    let etag = read_etag(&n.inode, n.revision, n.size);
    if let Some(if_match) = req.header("if-match")
        && !matches_etag(if_match, &etag)
    {
        return file_error_response(412, "precondition failed", &n);
    }
    // Resolve the window before any bytes are fetched: an unsatisfiable range
    // is a 416 even when a block is missing, exactly like the real server.
    let size = n.size;
    let window = match resolve_range(&n, req.header("range"), req.header("if-range"), &etag) {
        Ok(w) => w,
        Err(resp) => return resp,
    };
    // A zero-byte file has no window at all: `end < start` is the empty
    // representation, not the inclusive (0, 0) that would claim one byte.
    let (start, end) = match window {
        Some(w) => w,
        None if size <= 0 => (0, -1),
        None => (0, size - 1),
    };

    if n.is_extent() && req.header(super::extent::READ_PLAN_HEADER).is_some() {
        let s3_conn = state.s3_for(&req.headers);
        return match super::extent::read_plan(s3_conn, t, p, size, n.revision, start, end).await {
            Ok(plan) => {
                let mut resp = json_resp(206, plan);
                let h = resp.headers_mut();
                set_file_read_headers(h, &n);
                h.insert("x-dat9-content-layout", "extent".parse().unwrap());
                h.insert("x-dat9-storage-type", "extent".parse().unwrap());
                resp
            }
            Err(e) => err_code_resp(503, "s3_unavailable", &e),
        };
    }

    // A client that did not opt into the block plan still reads the bytes:
    // extent layout is an internal storage choice, never a client contract.
    let data = match read_file_bytes(state.clone(), t.clone(), p.clone(), &n, start, end).await {
        Ok(d) => d,
        Err(r) => return r,
    };
    // The node (and so the ETag, revision and length) was read before the
    // bytes. A concurrent commit between those two store reads must not pair a
    // newer body with this response's generation, so the read is only served
    // while the node still carries the ETag it was assembled for — whatever
    // the layout: an extent block, a whole object, or inline bytes.
    if let Err(r) = read_guard(&t, &p, &etag, &n) {
        return r;
    }
    // The guard answers a node that moved or vanished. A body whose length
    // disagrees with the window that still-matching node describes means
    // storage disagrees with the row, which is also not a representation.
    let expected = (end - start + 1).max(0);
    if data.len() as i64 != expected {
        return file_error_response(409, "file changed while it was read", &n);
    }
    file_response(&n, start, end, size, window.is_some(), data)
}

// file_response is the one tail the plain read uses: 200 for the whole file,
// 206 with Content-Range for a window, always with the same validators.
fn file_response(n: &Node, start: i64, end: i64, size: i64, partial: bool, data: Vec<u8>) -> Response {
    let length = data.len();
    let mut resp = Response::new(axum::body::Body::from(data));
    *resp.status_mut() = if partial {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let h = resp.headers_mut();
    h.insert("content-type", "application/octet-stream".parse().unwrap());
    h.insert("content-length", length.to_string().parse().unwrap());
    if partial {
        h.insert(
            "content-range",
            format!("bytes {start}-{end}/{size}").parse().unwrap(),
        );
    }
    set_read_headers(h, n);
    resp
}

// invalid_range_response is file_error_response with the range's own header.
fn invalid_range_response(n: &Node) -> Response {
    let mut resp = err_code_resp(416, "invalid_range", "range not satisfiable");
    let h = resp.headers_mut();
    h.insert(
        "content-range",
        format!("bytes */{}", n.size).parse().unwrap(),
    );
    set_read_headers(h, n);
    resp
}

async fn fs_head(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p0 = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let (p, n) = match lookup(&t, &t.resolve(&p0)) {
        Ok(v) => v,
        Err(_) => {
            let mut resp = Response::new(axum::body::Body::empty());
            *resp.status_mut() = StatusCode::NOT_FOUND;
            return resp;
        }
    };
    let mut resp = Response::new(axum::body::Body::empty());
    *resp.status_mut() = StatusCode::OK;
    let h = resp.headers_mut();
    h.insert("x-dat9-isdir", n.is_dir().to_string().parse().unwrap());
    h.insert("x-dat9-size", n.size.to_string().parse().unwrap());
    h.insert("x-dat9-revision", n.revision.to_string().parse().unwrap());
    h.insert(
        "x-dat9-mtime",
        n.effective_mtime_secs().to_string().parse().unwrap(),
    );
    h.insert(
        "x-dat9-btime",
        (n.btime_ns / 1_000_000_000).to_string().parse().unwrap(),
    );
    h.insert("accept-ranges", "bytes".parse().unwrap());
    h.insert("x-dat9-resource-id", n.inode.parse().unwrap());
    h.insert(
        "x-dat9-nlink",
        (1 + t.alias_count(&p0)).to_string().parse().unwrap(),
    );
    h.insert("x-dat9-mode", n.wire_mode().to_string().parse().unwrap());
    if !n.is_dir() {
        h.insert("content-length", n.size.to_string().parse().unwrap());
        set_file_read_headers(h, &n);
        h.insert("x-dat9-content-layout", n.wire_layout().parse().unwrap());
        if n.is_extent() {
            h.insert("x-dat9-storage-type", "extent".parse().unwrap());
        } else {
            let stype = if t.file_s3_key(&p).is_some() {
                "s3"
            } else {
                "db9"
            };
            h.insert("x-dat9-storage-type", stype.parse().unwrap());
            if !n.is_symlink()
                && let Ok(data) = read_bytes(state, t, p).await
            {
                h.insert(
                    "x-dat9-checksum-sha256",
                    hex::encode(Sha256::digest(&data)).parse().unwrap(),
                );
            }
        }
    }
    resp
}

async fn fs_stat(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p0 = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let (p, n) = match lookup(&t, &t.resolve(&p0)) {
        Ok(v) => v,
        Err(_) => return err_resp(404, "not found"),
    };
    let ctype = if n.is_dir() {
        "inode/directory"
    } else if n.is_symlink() {
        "inode/symlink"
    } else {
        infer_content_type(&p)
    };
    let mut body = json!({
        "size": n.size,
        "isdir": n.is_dir(),
        "resource_id": n.inode,
        "nlink": 1 + t.alias_count(&p0),
        "revision": n.revision,
        "mtime": n.effective_mtime_secs(),
        "btime": n.btime_ns / 1_000_000_000,
        "content_type": ctype,
        "tags": n.tags,
        "description": n.description,
    });
    if !n.is_dir() {
        body["content_layout"] = json!(n.wire_layout());
        body["storage_type"] = json!(if n.is_extent() {
            "extent"
        } else if t.file_s3_key(&p).is_some() {
            "s3"
        } else {
            "db9"
        });
    }
    if !n.description.is_empty() {
        body["semantic_text"] = json!(n.description);
    }
    let mut resp = json_resp(200, body);
    let h = resp.headers_mut();
    h.insert(
        "x-dat9-mtime",
        n.effective_mtime_secs().to_string().parse().unwrap(),
    );
    h.insert(
        "x-dat9-btime",
        (n.btime_ns / 1_000_000_000).to_string().parse().unwrap(),
    );
    if !n.is_dir() {
        h.insert("x-dat9-content-layout", n.wire_layout().parse().unwrap());
        if n.is_extent() {
            h.insert("x-dat9-storage-type", "extent".parse().unwrap());
        } else {
            let stype = if t.file_s3_key(&p).is_some() {
                "s3"
            } else {
                "db9"
            };
            h.insert("x-dat9-storage-type", stype.parse().unwrap());
        }
    }
    if !n.is_dir() && !n.is_extent() && !n.is_symlink()
        && let Ok(data) = read_bytes(state, t, p).await
    {
        h.insert(
            "x-dat9-checksum-sha256",
            hex::encode(Sha256::digest(&data)).parse().unwrap(),
        );
    }
    resp
}

async fn fs_list(_state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p_file = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    if p_file != "/"
        && let Ok(existing_file) = t.get_node(&t.resolve(&p_file))
        && !existing_file.is_dir()
    {
        return err_resp(400, "not a directory");
    }
    let dir_path = if p_file == "/" {
        "/".to_string()
    } else {
        format!("{}/", p_file.trim_end_matches('/'))
    };
    // Prefix-listing contract: a deleted/non-existent directory prefix lists
    // 200 with empty entries (while ?stat returns 404).
    if t.get_node(&dir_path).is_err() {
        return json_resp(200, json!({ "entries": [] }));
    }
    let children = match t.list_dir(&dir_path) {
        Ok(c) => c,
        Err(e) => return store_err(e),
    };
    let entries: Vec<Value> = children
        .iter()
        .map(|c| {
            let mut e = json!({
                "name": base_name(&c.path),
                "size": c.size,
                "isDir": c.is_dir(),
                "mtime": c.effective_mtime_secs(),
                "revision": c.revision,
                "mode": c.wire_mode(),
                "hasMode": true,
                "resource_id": c.inode,
                "nlink": 1 + t.alias_count(&c.path),
            });
            if c.is_extent() {
                e["content_layout"] = json!(c.wire_layout());
            }
            e
        })
        .collect();
    json_resp(200, json!({ "entries": entries }))
}

async fn fs_tasks(t: Arc<TenantDb>, req: FsReq) -> Response {
    let p = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    if p == "/" || req.path.ends_with('/') {
        return err_resp(400, "tasks are only available for files");
    }
    match lookup(&t, &t.resolve(&p)) {
        Ok((_, n)) if n.is_dir() => err_resp(400, "tasks are only available for files"),
        Ok(_) => {
            let mut resp = json_resp(200, json!({ "path": p, "tasks": [] }));
            resp.headers_mut()
                .insert("x-dat9-tasks", "1".parse().unwrap());
            resp
        }
        Err(_) => err_resp(404, "not found"),
    }
}

async fn fs_put(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p0 = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    if p0 == "/" || req.path.ends_with('/') {
        return err_resp(409, "cannot PUT to a directory path");
    }
    let p = t.resolve(&p0);
    if req.body.len() as i64 > MAX_UPLOAD_BYTES {
        return err_resp(413, "payload too large");
    }
    if let Some(cl) = req.header("x-dat9-content-length") {
        let Ok(want) = cl.trim().parse::<usize>() else {
            return err_resp(400, "invalid X-Dat9-Content-Length");
        };
        if want != req.body.len() {
            return err_resp(400, "X-Dat9-Content-Length does not match body length");
        }
    }
    let expected: i64 = match req.header("x-dat9-expected-revision") {
        None => -1,
        Some(raw) => match raw.trim().parse::<i64>() {
            Ok(n) if n >= -1 => n,
            _ => return err_resp(400, "invalid X-Dat9-Expected-Revision"),
        },
    };
    if let Some(desc) = req.header("x-dat9-description")
        && desc.chars().count() > MAX_DESCRIPTION_RUNES
    {
        return err_resp(400, "description exceeds 2000 characters");
    }
    let mut parsed_tags: BTreeMap<String, String> = BTreeMap::new();
    for hv in req.headers.get_all("x-dat9-tag") {
        let Ok(s) = hv.to_str() else {
            return err_resp(400, "invalid X-Dat9-Tag encoding");
        };
        let Some((k, v)) = s.split_once('=') else {
            return err_resp(400, "malformed X-Dat9-Tag: expected key=value");
        };
        if k.trim().is_empty() {
            return err_resp(400, "malformed X-Dat9-Tag: empty key");
        }
        parsed_tags.insert(k.trim().to_string(), v.to_string());
    }

    // If caller sends X-Dat9-Part-Checksums for a large file, initiate V1 plan.
    if let Some(cs_hdr) = req.header("x-dat9-part-checksums").filter(|s| !s.is_empty())
        && (req.body.len() as i64) >= state.inline_threshold
    {
        let cs: Vec<Value> = cs_hdr.split(',').map(|s| json!(s.trim())).collect();
        let base_url = state.base_url_for(&req.headers);
        return super::uploads::v1_initiate(
            state,
            t,
            base_url,
            json!({
                "path": p,
                "total_size": req.body.len(),
                "part_checksums": cs,
                "expected_revision": expected,
            }),
        )
        .await;
    }

    // Directory collision at `p/` must conflict with 409.
    if t.get_node(&format!("{p}/")).is_ok() {
        return err_code_resp(409, "path_conflict", "is a directory");
    }

    let (rev, inode) = match t
        .clone()
        .put_file_async(state.s3.clone(), p.clone(), req.body.to_vec(), expected)
        .await
    {
        Ok(r) => r,
        Err(StoreError::S3(msg)) => return err_code_resp(503, "s3_unavailable", &msg),
        Err(StoreError::PathConflict) => {
            if let Ok(n) = t.get_node(&p)
                && n.is_extent()
            {
                return err_code_resp(409, "extent_layout_mismatch", "content layout mismatch: the file's layout is sticky for the life of the inode");
            }
            return err_code_resp(409, "revision_conflict", "revision or path conflict");
        }
        Err(e) => return store_err(e),
    };
    if let Some(desc) = req.header("x-dat9-description") {
        let _ = t.set_description(&p, desc);
    }
    if !parsed_tags.is_empty() {
        let _ = t.set_tags_map(&p, &parsed_tags);
    }
    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
        path: p.clone(),
        op: "write".into(),
        actor: req.actor(),
        node_id: Some(inode.clone()),
        parent_node_id: t.parent_node_id_for_path(&p0),
        event_meta: EventMeta::src_name(base_name(&p0)),
    });
    json_resp(
        200,
        json!({ "status": "ok", "revision": rev, "resource_id": inode, "size_bytes": req.body.len() }),
    )
}

async fn fs_delete(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let kind_count = req.query.iter().filter(|(k, _)| k == "kind").count();
    let kind_q = req.sel("kind");
    let is_if_match = matches!(
        kind_q.as_deref(),
        Some("file-if-match") | Some("file-if-match-revision")
    );
    let is_if_match_rev = kind_q.as_deref() == Some("file-if-match-revision");
    if kind_count > 1 || (is_if_match && req.has("recursive")) {
        return err_resp(400, "invalid delete selector");
    }
    if let Some(k) = kind_q.as_deref()
        && !k.is_empty()
        && k != "file"
        && k != "dir"
        && k != "file-if-match"
        && k != "file-if-match-revision"
    {
        return err_resp(400, "invalid delete kind");
    }
    let expected_res = if is_if_match {
        let vals: Vec<_> = req.headers.get_all("x-dat9-expected-resource").iter().collect();
        if vals.len() != 1 {
            return err_code_resp(
                400,
                "invalid_expected_resource",
                "one X-Dat9-Expected-Resource header is required",
            );
        }
        match vals[0].to_str().ok().map(str::trim) {
            Some(v) if !v.is_empty() && !v.contains(',') => Some(v.to_string()),
            _ => {
                return err_code_resp(
                    400,
                    "invalid_expected_resource",
                    "one X-Dat9-Expected-Resource header is required",
                );
            }
        }
    } else {
        None
    };
    let expected_rev = if is_if_match_rev {
        let vals: Vec<_> = req.headers.get_all("x-dat9-expected-revision").iter().collect();
        if vals.len() != 1 {
            return err_code_resp(
                400,
                "invalid_expected_revision",
                "one positive X-Dat9-Expected-Revision header is required",
            );
        }
        match vals[0]
            .to_str()
            .ok()
            .and_then(|s| s.trim().parse::<i64>().ok())
        {
            Some(v) if v > 0 => Some(v),
            _ => {
                return err_code_resp(
                    400,
                    "invalid_expected_revision",
                    "one positive X-Dat9-Expected-Revision header is required",
                );
            }
        }
    } else {
        None
    };
    let p0 = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    if p0 == "/" {
        return err_resp(400, "cannot delete root directory");
    }
    if let Some(want_res) = expected_res.as_deref() {
        let (p, removed_node_id, parent_node_id) =
            match t.delete_file_if_match(&p0, want_res, expected_rev) {
                Ok(v) => v,
                Err(ConditionalUnlinkError::PathNotFound) => {
                    return err_code_resp(404, "PATH_NOT_FOUND", "path not found");
                }
                Err(ConditionalUnlinkError::ResourceMismatch) => {
                    return err_code_resp(409, "RESOURCE_MISMATCH", "path names a different resource");
                }
                Err(ConditionalUnlinkError::RevisionConflict) => {
                    return err_code_resp(409, "REVISION_CONFLICT", "revision conflict");
                }
                Err(ConditionalUnlinkError::Store(e)) => return store_err(e),
            };
        let src_name = base_name(&p);
        state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
            path: p,
            op: "delete".into(),
            actor: req.actor(),
            node_id: Some(removed_node_id),
            parent_node_id,
            event_meta: EventMeta::src_name(src_name),
        });
        super::extent::gc_sweep(state, t).await;
        return json_resp(200, json!({ "status": "ok" }));
    }
    let (p, n) = match lookup(&t, &p0) {
        Ok(v) => v,
        Err(_) => return err_resp(404, "not found"),
    };
    let recursive = req.has("recursive") && req.sel("recursive").as_deref() != Some("0");
    if !recursive {
        if kind_q.as_deref() == Some("file") && n.is_dir() {
            return err_resp(400, "target is a directory");
        }
        if kind_q.as_deref() == Some("dir") && !n.is_dir() {
            return err_resp(400, "target is not a directory");
        }
    }
    if n.is_dir() && !recursive {
        match t.list_dir(&p) {
            Ok(children) if !children.is_empty() => {
                return err_code_resp(409, "directory_not_empty", "directory not empty");
            }
            Ok(_) => {}
            Err(e) => return store_err(e),
        }
    }
    let parent_node_id = t.parent_node_id_for_path(&p);
    let removed_node_id = n.wire_node_id().to_string();
    let src_name = base_name(&p);
    if let Err(e) = t.delete_tree(&p) {
        return store_err(e);
    }
    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
        path: p.clone(),
        op: "delete".into(),
        actor: req.actor(),
        node_id: Some(removed_node_id),
        parent_node_id,
        event_meta: EventMeta::src_name(src_name),
    });
    super::extent::gc_sweep(state, t).await;
    json_resp(200, json!({ "status": "ok" }))
}

async fn fs_patch(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p0 = match fs_path(&req, false) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let body: Value = match serde_json::from_slice(&req.body) {
        Ok(v) => v,
        Err(_) => return err_resp(400, "invalid request body"),
    };
    let (p, n) = match lookup(&t, &t.resolve(&p0)) {
        Ok(v) => v,
        Err(_) => return err_resp(404, "not found"),
    };
    if n.is_dir() {
        return err_resp(409, "is a directory");
    }

    // Single-blob partial update (`dirty_parts`) vs Extent v2 (`dirty_blocks`).
    if let Some(dirty_parts_val) = body.get("dirty_parts") {
        if n.is_extent() {
            return err_code_resp(409, "extent_layout_mismatch", "content layout mismatch: the file's layout is sticky for the life of the inode");
        }
        let Some(dirty_parts_arr) = dirty_parts_val.as_array() else {
            return err_resp(400, "dirty_parts array required");
        };
        if dirty_parts_arr.is_empty() {
            return err_resp(400, "dirty_parts must not be empty");
        }
        let Some(s3_key) = t.file_s3_key(&p) else {
            eprintln!("server(builtin): patch_unsupported_target path={p}");
            return err_code_resp(
                400,
                "patch_unsupported_target",
                "file is not S3-stored: db9",
            );
        };
        let expected = match body.get("expected_revision") {
            None | Some(Value::Null) => -1,
            Some(v) => match v.as_i64() {
                Some(ev) if ev >= 0 => ev,
                _ => return err_resp(400, "expected_revision must be >= 0"),
            },
        };
        if expected >= 0 && n.revision != expected {
            return err_resp(409, "revision conflict");
        }
        let new_size = body["new_size"].as_i64().unwrap_or(n.size);
        if new_size < 0 {
            return err_resp(400, "new_size must be non-negative");
        }
        let part_size = body["part_size"]
            .as_i64()
            .filter(|&ps| ps > 0)
            .unwrap_or(16 * 1024 * 1024);
        let cur_bytes = match super::s3::get_object(state.s3.clone(), s3_key.clone()).await {
            Ok(b) => b,
            Err(e) => return err_code_resp(503, "s3_unavailable", &e),
        };
        let s3_conn = state.s3_for(&req.headers);
        let base_url = state.base_url_for(&req.headers);
        let read_base_url = match super::s3::presign_get(s3_conn, s3_key).await {
            Ok(u) => u,
            Err(e) => return err_code_resp(503, "s3_unavailable", &e),
        };
        let mut dirty_set: HashSet<i64> = HashSet::new();
        for v in dirty_parts_arr {
            let Some(pn) = v.as_i64().filter(|&n| n >= 1) else {
                return err_resp(400, "dirty_parts must contain 1-based integers");
            };
            dirty_set.insert(pn);
        }
        let total_parts = ((new_size + part_size - 1) / part_size).max(1);
        for &pn in &dirty_set {
            if pn > total_parts {
                return err_resp(400, "dirty_parts entry exceeds new_size part count");
            }
        }
        let now = now_secs();
        let id = super::random_hex(12);
        let row = super::store::UploadRow {
            upload_id: id.clone(),
            mode: "v1".into(),
            path: p.clone(),
            total_size: new_size,
            part_size,
            expected_revision: expected,
            layout: "single".into(),
            new_size,
            status: "active".into(),
            created_at: now,
            expires_at: now + 24 * 3600,
            part_checksums: Vec::new(),
        };
        if t.create_upload(&row).is_err() {
            return err_resp(500, "create upload");
        }
        state.meta.record_upload_owner(&id, &t.id);
        let mut copied_parts = Vec::new();
        let mut upload_parts = Vec::new();
        let expires_str = "2099-01-01T00:00:00Z";
        for pn in 1..=total_parts {
            let lo = (pn - 1) * part_size;
            let expected_part_len = part_size.min((new_size - lo).max(0));
            let cur_hi = (lo + part_size).min(cur_bytes.len() as i64);
            if dirty_set.contains(&pn) {
                let mut item = json!({
                    "number": pn,
                    "url": format!("{base_url}/v1/uploads/{id}/part/{pn}"),
                    "size": expected_part_len,
                    "expires_at": expires_str,
                });
                if lo < cur_hi {
                    item["read_url"] = json!(read_base_url);
                    item["read_headers"] = json!({
                        "Range": format!("bytes={lo}-{}", cur_hi - 1),
                    });
                }
                upload_parts.push(item);
            } else {
                let mut slice = if lo < cur_hi {
                    cur_bytes[lo as usize..cur_hi as usize].to_vec()
                } else {
                    Vec::new()
                };
                if (slice.len() as i64) < expected_part_len {
                    slice.resize(expected_part_len as usize, 0);
                }
                if t.put_part(&id, pn, slice.len() as i64, "", 0, 0, Some(&slice))
                    .is_err()
                {
                    return err_resp(500, "seed copied part");
                }
                copied_parts.push(pn);
            }
        }
        return json_resp(
            202,
            json!({
                "upload_id": id,
                "part_size": part_size,
                "upload_parts": upload_parts,
                "copied_parts": copied_parts,
            }),
        );
    }

    if !n.is_extent() {
        return err_code_resp(409, "extent_layout_mismatch", "content layout mismatch: the file's layout is sticky for the life of the inode");
    }
    let Some(dirty) = body["dirty_blocks"].as_array() else {
        return err_resp(400, "dirty_blocks array required");
    };
    let expected = body["expected_revision"].as_i64().unwrap_or(-1);
    if expected < 0 {
        return err_resp(400, "expected_revision is required for extent PATCH");
    }
    if n.revision != expected {
        return err_resp(409, "revision conflict");
    }
    let new_size = body["new_size"].as_i64().unwrap_or(n.size);
    if new_size < 0 {
        return err_resp(400, "new_size must be non-negative");
    }
    let now = now_secs();
    let id = super::random_hex(12);
    let row = super::store::UploadRow {
        upload_id: id.clone(),
        mode: "patch".into(),
        path: p.clone(),
        total_size: new_size,
        part_size: BLOCK_PART_SIZE,
        expected_revision: expected,
        layout: "extent".into(),
        new_size,
        status: "active".into(),
        created_at: now,
        expires_at: now + 24 * 3600,
        part_checksums: Vec::new(),
    };
    if t.create_upload(&row).is_err() {
        return err_resp(500, "create upload");
    }
    let s3_conn = state.s3_for(&req.headers);
    let mut blocks = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for d in dirty {
        let chunk = d["chunk"].as_i64().unwrap_or(0);
        let off = d["off"].as_i64().unwrap_or(0);
        let size = d["size"].as_i64().unwrap_or(0);
        let checksum = d["checksum"].as_str().unwrap_or("");
        if checksum.is_empty() || size <= 0 {
            return err_resp(400, "dirty_blocks need chunk, off, size, checksum");
        }
        if !seen.insert(checksum.to_string()) {
            blocks.push(json!({"chunk": chunk, "off": off, "size": size, "checksum": checksum, "skip_upload": true, "exists": true}));
            continue;
        }
        match super::extent::presign_block(
            s3_conn.clone(),
            &t,
            t.id.clone(),
            checksum.to_string(),
            size,
        )
        .await
        {
            Ok(mut b) => {
                b["chunk"] = json!(chunk);
                b["off"] = json!(off);
                b["size"] = json!(size);
                b["checksum"] = json!(checksum);
                blocks.push(b);
            }
            Err(e) => return err_code_resp(503, "s3_unavailable", &e),
        }
    }
    json_resp(
        202,
        json!({
            "upload_id": id,
            "new_size": new_size,
            "expires_at": chrono::DateTime::from_timestamp(row.expires_at, 0)
                .map(|d| d.to_rfc3339())
                .unwrap_or_default(),
            "blocks": blocks,
            "checksum_contract": {"supported": ["SHA-256", "sha256"], "required": true},
        }),
    )
}

fn header_source(req: &FsReq, name: &str) -> Result<Option<String>, Response> {
    let Some(v) = req.header(name) else {
        return Ok(None);
    };
    match req.header("x-dat9-path-encoding") {
        None => canonicalize(v, v.ends_with('/'))
            .map(Some)
            .map_err(|e| err_resp(400, &e)),
        Some("base64url") => {
            let dec = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(v.trim_end_matches('='))
                .map_err(|_| err_resp(400, "invalid base64url source path"))?;
            let text = String::from_utf8(dec)
                .map_err(|_| err_resp(400, "non-utf8 source path"))?;
            canonicalize(&text, text.ends_with('/'))
                .map(Some)
                .map_err(|e| err_resp(400, &e))
        }
        Some(_) => Err(err_resp(400, "unsupported X-Dat9-Path-Encoding")),
    }
}

async fn fs_post(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    const ACTIONS: &[&str] = &[
        "mkdir",
        "create",
        "create_mode",
        "copy",
        "rename",
        "hardlink",
        "symlink",
        "chmod",
        "setmeta",
        "append",
    ];
    let present: Vec<&str> = ACTIONS.iter().copied().filter(|a| req.has(a)).collect();
    if present.is_empty() {
        return err_resp(400, "POST action selector is required");
    }
    if present.len() > 1 {
        return err_resp(409, "conflicting POST action selectors");
    }
    let actor = req.actor();

    match present[0] {
        "mkdir" => {
            let p = match fs_path(&req, true) {
                Ok(p) => p,
                Err(r) => return r,
            };
            let mode: i64 = match req.sel("mode").filter(|s| !s.is_empty()) {
                None => 0o755,
                Some(m) => match m.parse::<u32>() {
                    Ok(v) => v as i64,
                    Err(_) => return err_resp(400, "invalid mode parameter"),
                },
            };
            let file_collision = p.trim_end_matches('/');
            if !file_collision.is_empty() && t.get_node(file_collision).is_ok() {
                return err_code_resp(409, "path_conflict", "path conflict");
            }
            match t.mkdir(&p, mode) {
                Ok(()) => {
                    let node_id = t.node_id_for_path(&p);
                    let parent_node_id = t.parent_node_id_for_path(&p);
                    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
                        path: p.clone(),
                        op: "mkdir".into(),
                        actor,
                        node_id,
                        parent_node_id,
                        event_meta: EventMeta::src_name(base_name(&p)),
                    });
                    json_resp(200, json!({ "status": "ok" }))
                }
                Err(StoreError::PathConflict) => err_code_resp(409, "path_conflict", "path conflict"),
                Err(e) => store_err(e),
            }
        }
        "create" | "create_mode" => {
            let p = match fs_path(&req, false) {
                Ok(p) if p != "/" => p,
                _ => return err_resp(400, "invalid file path"),
            };
            let layout = req.sel("layout").unwrap_or_default();
            if !layout.is_empty() && layout != "single" && layout != "extent" {
                return err_resp(400, "layout must be single or extent");
            }
            let has_mode = req.has("mode");
            if present[0] == "create_mode" && !has_mode {
                return err_resp(400, "mode query parameter is required for create_mode");
            }
            let mode: i64 = if has_mode {
                match req.sel("mode").as_deref().and_then(|s| s.parse::<u32>().ok()) {
                    Some(v) if v <= 0o7777 => v as i64,
                    _ => return err_resp(400, "invalid mode parameter"),
                }
            } else {
                0o644
            };
            let create_id = req.header("x-dat9-create-id").filter(|s| !s.is_empty());
            if let Some(cid) = create_id {
                let valid = (16..=128).contains(&cid.len())
                    && cid
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
                if !valid {
                    return err_resp(400, "X-Dat9-Create-Id must match [A-Za-z0-9._-]{16,128}");
                }
            }
            let target_layout = if layout == "extent" {
                "extent"
            } else {
                "single"
            };
            match t.create_empty_file_with_options(&p, target_layout, mode, create_id) {
                Ok((rev, inode, eff_mode, replayed)) => {
                    if !replayed {
                        let parent_node_id = t.parent_node_id_for_path(&p);
                        state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
                            path: p.clone(),
                            op: "create".into(),
                            actor,
                            node_id: Some(inode.clone()),
                            parent_node_id,
                            event_meta: EventMeta::src_name(base_name(&p)),
                        });
                    }
                    let mut resp = json!({ "status": "ok", "revision": rev, "resource_id": inode });
                    if has_mode || create_id.is_some() {
                        resp["mode"] = json!(eff_mode);
                    }
                    if target_layout == "extent" || create_id.is_some() {
                        resp["content_layout"] = json!(target_layout);
                    }
                    json_resp(200, resp)
                }
                Err(StoreError::PathConflict) => err_code_resp(409, "path_conflict", "path conflict"),
                Err(e) => store_err(e),
            }
        }
        "rename" => {
            let dst = match fs_path(&req, false) {
                Ok(p) if p != "/" => p,
                _ => return err_resp(400, "invalid destination path"),
            };
            let src0 = match header_source(&req, "x-dat9-rename-source") {
                Ok(Some(s)) => s,
                Ok(None) => return err_resp(400, "missing X-Dat9-Rename-Source"),
                Err(r) => return r,
            };
            let src = if t.get_node(&src0).is_ok() {
                src0
            } else if src0.ends_with('/') {
                src0.trim_end_matches('/').to_string()
            } else {
                format!("{src0}/")
            };
            let src_node = t.get_node(&src).ok();
            let src_node_id = src_node.as_ref().map(|n| n.wire_node_id().to_string());
            let src_parent_id = t.parent_node_id_for_path(&src);
            let dst_actual = if src_node.as_ref().is_some_and(|n| n.is_dir()) && !dst.ends_with('/') {
                format!("{dst}/")
            } else if src_node.as_ref().is_some_and(|n| !n.is_dir()) {
                dst.trim_end_matches('/').to_string()
            } else {
                dst.clone()
            };
            let replaced_node_id = if src != dst_actual {
                t.get_node(&dst_actual).ok().map(|n| n.wire_node_id().to_string())
            } else {
                None
            };
            match t.rename(&src, &dst) {
                Ok(rev) => {
                    let dst_parent_id = t.parent_node_id_for_path(&dst_actual);
                    let hub = state.hubs.for_tenant(&t.id);
                    hub.publish_rich(RichEvent {
                        path: dst_actual.clone(),
                        op: "rename".into(),
                        actor,
                        node_id: src_node_id,
                        parent_node_id: src_parent_id,
                        event_meta: Some(EventMeta {
                            src_name: Some(base_name(&src)),
                            dst_parent_node_id: dst_parent_id,
                            dst_name: Some(base_name(&dst_actual)),
                            replaced_node_id,
                        }),
                    });
                    json_resp(200, json!({ "status": "ok", "revision": rev }))
                }
                Err(StoreError::NotFound) => err_resp(404, "not found"),
                Err(StoreError::PathConflict) => err_code_resp(409, "path_conflict", "path conflict"),
                Err(e) => store_err(e),
            }
        }
        "copy" => {
            let dst = match fs_path(&req, false) {
                Ok(p) if p != "/" => p,
                _ => return err_resp(400, "invalid destination path"),
            };
            let src = match header_source(&req, "x-dat9-copy-source") {
                Ok(Some(s)) => s,
                Ok(None) => return err_resp(400, "missing X-Dat9-Copy-Source"),
                Err(r) => return r,
            };
            match t.clone().copy_async(state.s3.clone(), src, dst.clone()).await {
                Ok(rev) => {
                    let node_id = t.node_id_for_path(&dst);
                    let parent_node_id = t.parent_node_id_for_path(&dst);
                    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
                        path: dst.clone(),
                        op: "copy".into(),
                        actor,
                        node_id,
                        parent_node_id,
                        event_meta: EventMeta::src_name(base_name(&dst)),
                    });
                    json_resp(200, json!({ "status": "ok", "revision": rev }))
                }
                Err(StoreError::NotFound) => err_resp(404, "not found"),
                Err(StoreError::PathConflict) => err_code_resp(409, "path_conflict", "path conflict"),
                Err(StoreError::S3(msg)) => err_code_resp(503, "s3_unavailable", &msg),
                Err(e) => store_err(e),
            }
        }
        "setmeta" => {
            let p0 = match fs_path(&req, false) {
                Ok(p) => p,
                Err(r) => return r,
            };
            if p0 == "/" || req.path.ends_with('/') {
                return err_resp(400, "setmeta is only supported on files");
            }
            let body: Value = match serde_json::from_slice::<Value>(&req.body) {
                Ok(v) if v.is_object() => v,
                _ => return err_resp(400, "invalid request body"),
            };
            let exp_rev_vals: Vec<_> = req.headers.get_all("x-dat9-expected-revision").iter().collect();
            let expected_rev: Option<i64> = if exp_rev_vals.is_empty() {
                None
            } else {
                if exp_rev_vals.len() > 1 {
                    return err_code_resp(400, "invalid_expected_revision", "invalid X-Dat9-Expected-Revision header");
                }
                let Ok(raw) = exp_rev_vals[0].to_str() else {
                    return err_code_resp(400, "invalid_expected_revision", "invalid X-Dat9-Expected-Revision header");
                };
                match raw.trim().parse::<i64>() {
                    Ok(v) if v > 0 => Some(v),
                    _ => return err_code_resp(400, "invalid_expected_revision", "invalid X-Dat9-Expected-Revision header"),
                }
            };
            let exp_res_vals: Vec<_> = req.headers.get_all("x-dat9-expected-resource").iter().collect();
            let expected_res: Option<String> = if exp_res_vals.is_empty() {
                None
            } else {
                if exp_res_vals.len() > 1 {
                    return err_resp(400, "invalid X-Dat9-Expected-Resource header");
                }
                let Ok(raw) = exp_res_vals[0].to_str() else {
                    return err_resp(400, "invalid X-Dat9-Expected-Resource header");
                };
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return err_resp(400, "invalid X-Dat9-Expected-Resource header");
                }
                Some(trimmed.to_string())
            };
            let has_tags = body.get("tags").is_some() && !body["tags"].is_null();
            let has_desc = body.get("description").is_some() && !body["description"].is_null();
            if !has_tags && !has_desc {
                return err_resp(400, "setmeta requires tags or description");
            }
            let parsed_desc: Option<&str> = if has_desc {
                let Some(desc) = body["description"].as_str() else {
                    return err_resp(400, "description must be a string");
                };
                if desc.chars().count() > MAX_DESCRIPTION_RUNES {
                    return err_resp(400, "description exceeds 2000 characters");
                }
                Some(desc)
            } else {
                None
            };
            let parsed_tags: Option<BTreeMap<String, String>> = if has_tags {
                let Some(tags_obj) = body["tags"].as_object() else {
                    return err_resp(400, "tags must be an object");
                };
                let mut map = BTreeMap::new();
                for (k, v) in tags_obj {
                    if k.trim().is_empty() {
                        return err_resp(400, "tag key cannot be empty");
                    }
                    let Some(vs) = v.as_str() else {
                        return err_resp(400, "tag value must be a string");
                    };
                    map.insert(k.clone(), vs.to_string());
                }
                Some(map)
            } else {
                None
            };
            match t.set_metadata_conditional(
                &p0,
                parsed_tags.as_ref(),
                parsed_desc,
                expected_rev,
                expected_res.as_deref(),
            ) {
                Ok((_, _, true)) => err_resp(400, "setmeta is only supported on files"),
                Ok((resolved, rev, false)) => {
                    let node_id = t.node_id_for_path(&resolved);
                    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
                        path: resolved,
                        op: "setmeta".into(),
                        actor,
                        node_id,
                        parent_node_id: None,
                        event_meta: None,
                    });
                    json_resp(200, json!({ "status": "ok", "revision": rev }))
                }
                Err(StoreError::NotFound) => err_resp(404, "not found"),
                Err(StoreError::PathConflict) => err_code_resp(409, "revision_conflict", "revision conflict"),
                Err(e) => store_err(e),
            }
        }
        "symlink" => {
            let dst = match fs_path(&req, false) {
                Ok(p) if p != "/" => p,
                _ => return err_resp(400, "invalid symlink path"),
            };
            let target = serde_json::from_slice::<Value>(&req.body)
                .ok()
                .and_then(|v| v["target"].as_str().map(String::from))
                .unwrap_or_default();
            if target.is_empty() {
                return err_resp(400, "symlink requires a non-empty target");
            }
            if t.get_node(&dst).is_ok() || t.get_node(&format!("{dst}/")).is_ok() {
                return err_code_resp(409, "path_conflict", "path conflict");
            }
            match t.create_symlink(&dst, &target) {
                Ok(inode) => {
                    let parent_node_id = t.parent_node_id_for_path(&dst);
                    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
                        path: dst.clone(),
                        op: "symlink".into(),
                        actor,
                        node_id: Some(inode.clone()),
                        parent_node_id,
                        event_meta: EventMeta::src_name(base_name(&dst)),
                    });
                    json_resp(
                        200,
                        json!({ "status": "ok", "revision": 1, "resource_id": inode }),
                    )
                }
                Err(e) => store_err(e),
            }
        }
        "hardlink" => {
            let dst = match fs_path(&req, false) {
                Ok(p) if p != "/" => p,
                _ => return err_resp(400, "invalid hardlink path"),
            };
            let src = match header_source(&req, "x-dat9-hardlink-source") {
                Ok(Some(s)) => s,
                Ok(None) => return err_resp(400, "missing X-Dat9-Hardlink-Source"),
                Err(r) => return r,
            };
            if t.get_node(&dst).is_ok() || t.get_node(&format!("{dst}/")).is_ok() {
                return err_code_resp(409, "path_conflict", "path conflict");
            }
            let master = t.resolve(&src);
            let sn = match t.get_node(&master) {
                Ok(n) => n,
                Err(_) => return err_resp(404, "not found"),
            };
            if sn.is_dir() {
                return err_resp(400, "cannot hardlink a directory");
            }
            match t.create_alias(&dst, &master) {
                Ok(()) => {
                    let parent_node_id = t.parent_node_id_for_path(&dst);
                    let hub = state.hubs.for_tenant(&t.id);
                    hub.publish_rich(RichEvent {
                        path: src.clone(),
                        op: "hardlink".into(),
                        actor: actor.clone(),
                        node_id: Some(sn.inode.clone()),
                        parent_node_id: None,
                        event_meta: None,
                    });
                    hub.publish_rich(RichEvent {
                        path: dst.clone(),
                        op: "hardlink".into(),
                        actor,
                        node_id: Some(sn.inode.clone()),
                        parent_node_id,
                        event_meta: EventMeta::src_name(base_name(&dst)),
                    });
                    json_resp(200, json!({ "status": "ok", "revision": sn.revision }))
                }
                Err(e) => store_err(e),
            }
        }
        "chmod" => {
            let p0 = match fs_path(&req, false) {
                Ok(p) => p,
                Err(r) => return r,
            };
            let (p, n) = match lookup(&t, &t.resolve(&p0)) {
                Ok(v) => v,
                Err(_) => return err_resp(404, "not found"),
            };
            let mode = serde_json::from_slice::<Value>(&req.body)
                .ok()
                .and_then(|v| v["mode"].as_u64());
            let Some(mode) = mode else {
                return err_resp(400, "chmod requires {\"mode\": <number>}");
            };
            match t.set_mode(&p, mode as i64) {
                Ok(()) => {
                    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
                        path: p.clone(),
                        op: "chmod".into(),
                        actor,
                        node_id: Some(n.wire_node_id().to_string()),
                        parent_node_id: t.parent_node_id_for_path(&p0),
                        event_meta: EventMeta::src_name(base_name(&p0)),
                    });
                    json_resp(200, json!({ "status": "ok" }))
                }
                Err(StoreError::NotFound) => err_resp(404, "not found"),
                Err(e) => store_err(e),
            }
        }
        "append" => {
            let p0 = match fs_path(&req, false) {
                Ok(p) if p != "/" => p,
                _ => return err_resp(400, "invalid file path"),
            };
            let (p, n) = match lookup(&t, &t.resolve(&p0)) {
                Ok(v) => v,
                Err(_) => return err_resp(404, "not found"),
            };
            if n.is_dir() || n.is_symlink() {
                return err_resp(400, "target is not a regular file");
            }
            if n.is_extent() {
                return err_code_resp(409, "extent_layout_mismatch", "content layout mismatch: the file's layout is sticky for the life of the inode");
            }
            let Ok(body) = super::body_json(req.body).await else {
                return err_resp(400, "invalid JSON");
            };
            let append_size = body["append_size"].as_i64().unwrap_or(0);
            if append_size <= 0 {
                return err_resp(400, "append_size must be positive");
            }
            let expected = body["expected_revision"].as_i64().unwrap_or(-1);
            if expected >= 0 && n.revision != expected {
                return err_resp(409, "revision conflict");
            }
            let Some(s3_key) = t.file_s3_key(&p) else {
                return err_code_resp(
                    400,
                    "patch_unsupported_target",
                    "file is not S3-stored: db9",
                );
            };
            let base_size = n.size;
            let Some(new_size) = base_size.checked_add(append_size) else {
                return err_resp(400, "append size overflows file size");
            };
            let part_size = body["part_size"]
                .as_i64()
                .filter(|&ps| ps > 0)
                .unwrap_or(8 * 1024 * 1024);
            let cur_bytes = match super::s3::get_object(state.s3.clone(), s3_key.clone()).await {
                Ok(b) => b,
                Err(e) => return err_code_resp(503, "s3_unavailable", &e),
            };
            let s3_conn = state.s3_for(&req.headers);
            let base_url = state.base_url_for(&req.headers);
            let read_base_url = match super::s3::presign_get(s3_conn, s3_key).await {
                Ok(u) => u,
                Err(e) => return err_code_resp(503, "s3_unavailable", &e),
            };
            let now = now_secs();
            let id = super::random_hex(12);
            let row = super::store::UploadRow {
                upload_id: id.clone(),
                mode: "v1".into(),
                path: p.clone(),
                total_size: new_size,
                part_size,
                expected_revision: expected,
                layout: "single".into(),
                new_size,
                status: "active".into(),
                created_at: now,
                expires_at: now + 24 * 3600,
                part_checksums: Vec::new(),
            };
            if t.create_upload(&row).is_err() {
                return err_resp(500, "create upload");
            }
            state.meta.record_upload_owner(&id, &t.id);
            let total_parts = ((new_size + part_size - 1) / part_size).max(1);
            let mut copied_parts = Vec::new();
            let mut upload_parts = Vec::new();
            let expires_str = "2099-01-01T00:00:00Z";
            for pn in 1..=total_parts {
                let lo = (pn - 1) * part_size;
                let expected_part_len = part_size.min((new_size - lo).max(0));
                let cur_hi = (lo + part_size).min(cur_bytes.len() as i64);
                if lo + part_size <= base_size {
                    let slice = cur_bytes[lo as usize..(lo + part_size) as usize].to_vec();
                    if t.put_part(&id, pn, slice.len() as i64, "", 0, 0, Some(&slice))
                        .is_err()
                    {
                        return err_resp(500, "seed copied part");
                    }
                    copied_parts.push(pn);
                } else {
                    let mut item = json!({
                        "number": pn,
                        "url": format!("{base_url}/v1/uploads/{id}/part/{pn}"),
                        "size": expected_part_len,
                        "expires_at": expires_str,
                    });
                    if lo < cur_hi {
                        item["read_url"] = json!(read_base_url);
                        item["read_headers"] = json!({
                            "Range": format!("bytes={lo}-{}", cur_hi - 1),
                        });
                    }
                    upload_parts.push(item);
                }
            }
            json_resp(
                202,
                json!({
                    "base_size": base_size,
                    "upload_id": id,
                    "part_size": part_size,
                    "upload_parts": upload_parts,
                    "copied_parts": copied_parts,
                }),
            )
        }
        _ => err_code_resp(
            501,
            "selector_not_implemented",
            "fs POST selector is not implemented",
        ),
    }
}

// parse_range_spec parses the part after the unit, so the resolver and its
// callers cannot disagree about what "bytes=" means.
fn parse_range_spec(spec: &str, size: i64) -> Option<(i64, i64)> {
    if spec.is_empty() || size <= 0 {
        return None;
    }
    if spec.contains(',') {
        return None;
    }
    let (ls, us) = spec.split_once('-')?;
    let (ls, us) = (ls.trim(), us.trim());
    if ls.is_empty() {
        let n: i64 = us.parse().ok()?;
        if n <= 0 {
            return None;
        }
        let n = n.min(size);
        return Some((size - n, size - 1));
    }
    let start: i64 = ls.parse().ok()?;
    if start < 0 || start >= size {
        return None;
    }
    if us.is_empty() {
        return Some((start, size - 1));
    }
    let end: i64 = us.parse().ok()?;
    if end < start {
        return None;
    }
    Some((start, end.min(size - 1)))
}

fn walk_under(t: &TenantDb, prefix: &str) -> Vec<Node> {
    let upper = format!("{prefix}\u{10FFFF}");
    let conn = t.db.lock().unwrap();
    let mut stmt = match conn.prepare(&format!(
        "SELECT {} FROM file_nodes WHERE path >= ?1 AND path < ?2",
        TenantDb::COLS
    )) {
        Ok(s) => s,
        Err(_) => return Vec::new(),
    };
    stmt.query_map(rusqlite::params![prefix, upper], TenantDb::row_to_node)
        .map(|rows| rows.flatten().collect())
        .unwrap_or_default()
}

async fn fs_grep(state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq, query: String) -> Response {
    const MAX_GREP_FILE_BYTES: i64 = 16 * 1024 * 1024;
    let p = match fs_path(&req, true) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let limit: usize = req
        .sel("limit")
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    let needle = query.to_lowercase();
    let nodes = walk_under(&t, &p);
    let mut out = Vec::new();
    'next: for mut n in nodes {
        if n.is_dir() || n.is_symlink() {
            continue;
        }
        let target_path = if let Some(master) = n.alias_of.clone()
            && let Ok(m) = t.get_node(&master)
        {
            n.size = m.size;
            n.content_layout = m.content_layout;
            master
        } else {
            n.path.clone()
        };
        if n.size > MAX_GREP_FILE_BYTES {
            continue;
        }
        let data = match read_file_bytes(state.clone(), t.clone(), target_path, &n, 0, n.size - 1).await {
            Ok(d) => d,
            Err(_) => continue,
        };
        let text = String::from_utf8_lossy(&data);
        for line in text.lines() {
            if line.to_lowercase().contains(&needle) {
                out.push(json!({
                    "path": n.path,
                    "snippet": line.trim().chars().take(120).collect::<String>(),
                }));
                if out.len() >= limit {
                    break 'next;
                }
                break;
            }
        }
    }
    json_resp(200, Value::Array(out))
}

fn parse_time_filter(raw: &str, now: i64) -> Option<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(ts) = s.parse::<i64>() {
        return Some(ts);
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp());
    }
    if let Some(secs) = s.strip_suffix('d').and_then(|n| n.parse::<i64>().ok()) {
        return Some(now - secs * 86_400);
    }
    if let Ok(dur) = crate::utils::parse_duration(s) {
        return Some(now - dur.as_secs() as i64);
    }
    None
}

async fn fs_find(_state: Arc<AppState>, t: Arc<TenantDb>, req: FsReq) -> Response {
    let p = match fs_path(&req, true) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let name_glob = req.sel("name").unwrap_or_default();
    let tag = req.sel("tag");
    let (tag_k, tag_v) = match tag.as_deref().filter(|s| !s.is_empty()).map(|s| s.split_once('=')) {
        Some(Some((k, v))) => (k.to_string(), Some(v.to_string())),
        Some(None) => (tag.unwrap_or_default(), None),
        None => (String::new(), None),
    };
    let minsize: i64 = req.sel("minsize").and_then(|v| v.parse().ok()).unwrap_or(0);
    let maxsize: i64 = req
        .sel("maxsize")
        .and_then(|v| v.parse().ok())
        .unwrap_or(i64::MAX);
    let now = now_secs();
    let newer_than = req.sel("newer").and_then(|s| parse_time_filter(&s, now));
    let older_than = req.sel("older").and_then(|s| parse_time_filter(&s, now));
    let limit: usize = req.sel("limit").and_then(|v| v.parse().ok()).unwrap_or(100);
    let mut out = Vec::new();
    for mut n in walk_under(&t, &p) {
        if n.is_dir() {
            continue;
        }
        if let Some(master) = n.alias_of.clone()
            && let Ok(m) = t.get_node(&master)
        {
            n.size = m.size;
            n.revision = m.revision;
            n.mtime_ns = m.mtime_ns;
            n.mtime_ms = m.mtime_ms;
            n.tags = m.tags;
        }
        if !name_glob.is_empty() && !glob_match(&name_glob, &base_name(&n.path)) {
            continue;
        }
        if !tag_k.is_empty() {
            let matched = match &tag_v {
                Some(want) => n.tags.get(&tag_k) == Some(want),
                None => n.tags.contains_key(&tag_k),
            };
            if !matched {
                continue;
            }
        }
        if n.size < minsize || n.size > maxsize {
            continue;
        }
        let mtime_secs = n.effective_mtime_secs();
        if let Some(nt) = newer_than
            && mtime_secs < nt
        {
            continue;
        }
        if let Some(ot) = older_than
            && mtime_secs > ot
        {
            continue;
        }
        out.push(json!({
            "path": n.path,
            "size": n.size,
            "mtime": mtime_secs,
            "revision": n.revision,
            "isdir": false,
        }));
        if out.len() >= limit {
            break;
        }
    }
    json_resp(200, Value::Array(out))
}

fn glob_match(pat: &str, text: &str) -> bool {
    fn go(p: &[u8], t: &[u8]) -> bool {
        match (p.first(), t.first()) {
            (None, None) => true,
            (Some(b'*'), _) => (0..=t.len()).any(|i| go(&p[1..], &t[i..])),
            (Some(b'?'), Some(_)) => go(&p[1..], &t[1..]),
            (Some(a), Some(b)) if a == b => go(&p[1..], &t[1..]),
            _ => false,
        }
    }
    go(pat.as_bytes(), text.as_bytes())
}
