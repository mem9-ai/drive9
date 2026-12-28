// Complete `/v2/meta/*` inode-addressed data-plane protocol implementation for
// the built-in contract server, matching `tidbcloud/fs/pkg/server/v2_meta.go`,
// `pkg/backend/v2_meta*.go`, `pkg/datastore/v2_meta*.go`, and
// `tests/cases/drive9/api/v2-meta.t`.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::RawQuery;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;
use base64::Engine;
use rusqlite::Connection;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::events::{EventMeta, RichEvent};
use super::extent::block_key;
use super::fs::infer_content_type;
use super::store::{
    base_name, encode_tags, now_millis, now_ns, now_secs, random_inode, Node, Slice, StoreError,
    TenantDb, BLOCK_PART_SIZE, CHUNK_SIZE, MAX_UPLOAD_BYTES,
};
use super::{auth, parse_query, random_hex, AppState};

const V2_META_MIN_MTIME_MS: i64 = 0;
const V2_META_MAX_MTIME_MS: i64 = 253_402_300_799_999; // 9999-12-31T23:59:59.999Z
const V2_META_MAX_PATH_BYTES: usize = 8192;
const V2_META_MAX_SYMLINK_TARGET_BYTES: usize = 4096;
const V2_META_MAX_INLINE_BYTES: i64 = 4 * 1024 * 1024;
const V2_META_MAX_READ_PLAN_BLOCKS: usize = 512;
const V2_META_MAX_COMMIT_WRITES: usize = 2048;
const V2_META_MAX_BATCH_READ_ITEMS: usize = 128;
const V2_META_MAX_BATCH_READ_BYTES: i64 = 4 * 1024 * 1024;
const V2_META_MAX_BATCH_CREATE_ITEMS: usize = 64;
const V2_META_MAX_BATCH_CREATE_BYTES: i64 = 4 * 1024 * 1024;
const V2_META_PRESIGN_TTL_SECS: i64 = 600;
const V2_META_UPLOAD_TTL_SECS: i64 = 24 * 3600;

// ------------------------------------------------------------------ errors

#[derive(Clone, Debug, Serialize)]
pub struct V2MetaErrorBody {
    pub code: &'static str,
    pub errno: i32,
    pub message: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remedy: Option<&'static str>,
}

#[derive(Clone, Debug)]
struct V2Err {
    status: u16,
    body: V2MetaErrorBody,
}

impl V2Err {
    fn new(status: u16, code: &'static str, errno: i32, message: &'static str) -> Self {
        Self {
            status,
            body: V2MetaErrorBody {
                code,
                errno,
                message,
                remedy: None,
            },
        }
    }

    fn unauthorized() -> Self {
        Self::new(401, "UNAUTHORIZED", 13, "missing or invalid API key")
    }
    fn view_not_implemented() -> Self {
        Self::new(
            501,
            "VIEW_NOT_IMPLEMENTED",
            38,
            "only the main view is implemented",
        )
    }
    fn invalid_arg() -> Self {
        Self::new(400, "INVALID_ARGUMENT", 22, "invalid request arguments")
    }
    fn name_too_long() -> Self {
        Self::new(400, "NAME_TOO_LONG", 36, "name or path too long")
    }
    fn access_denied() -> Self {
        Self::new(403, "ACCESS_DENIED", 13, "access denied")
    }
    fn not_found() -> Self {
        Self::new(404, "NOT_FOUND", 2, "node or upload not found")
    }
    fn already_exists() -> Self {
        Self::new(409, "ALREADY_EXISTS", 17, "entry or upload already exists")
    }
    fn not_empty() -> Self {
        Self::new(409, "NOT_EMPTY", 39, "directory is not empty")
    }
    fn not_a_directory() -> Self {
        Self::new(409, "NOT_A_DIRECTORY", 20, "expected a directory")
    }
    fn is_a_directory() -> Self {
        Self::new(409, "IS_A_DIRECTORY", 21, "target is a directory")
    }
    fn revision_conflict() -> Self {
        Self::new(
            409,
            "REVISION_CONFLICT",
            11,
            "revision, size or resource changed",
        )
    }
    fn precondition_failed() -> Self {
        Self::new(
            409,
            "PRECONDITION_FAILED",
            11,
            "dentry precondition failed",
        )
    }
    fn layout_conflict() -> Self {
        Self {
            status: 409,
            body: V2MetaErrorBody {
                code: "LAYOUT_CONFLICT",
                errno: 22,
                message: "operation is incompatible with file layout (db9 and s3/single promote in place; extent requires patch_extent or setattr)",
                remedy: Some("use_compatible_write_mode"),
            },
        }
    }
    fn copy_range_layout_conflict() -> Self {
        Self {
            status: 409,
            body: V2MetaErrorBody {
                code: "LAYOUT_CONFLICT",
                errno: 22,
                message: "copy-range is incompatible with source or destination layout; use client copy",
                remedy: Some("use_client_copy"),
            },
        }
    }
    fn idempotency_conflict() -> Self {
        Self::new(
            409,
            "IDEMPOTENCY_CONFLICT",
            22,
            "incompatible idempotency key reuse",
        )
    }
    fn upload_expired() -> Self {
        Self::new(410, "UPLOAD_EXPIRED", 116, "upload expired or inactive")
    }
    fn payload_too_large() -> Self {
        Self::new(
            413,
            "PAYLOAD_TOO_LARGE",
            27,
            "request exceeds size or write limit",
        )
    }
    fn range_not_satisfiable() -> Self {
        Self::new(416, "RANGE_NOT_SATISFIABLE", 22, "range is outside the file")
    }
    fn budget_exceeded() -> Self {
        Self::new(429, "BUDGET_EXCEEDED", 28, "upload block budget exceeded")
    }
    fn internal() -> Self {
        Self::new(500, "INTERNAL", 5, "metadata operation failed")
    }

    fn into_response(self) -> Response {
        v2_json(self.status, &self.body)
    }
}

fn v2_json<T: Serialize>(status: u16, v: &T) -> Response {
    let body = serde_json::to_string(v).unwrap_or_else(|_| "{}".to_string());
    let mut resp = Response::new(axum::body::Body::from(format!("{body}\n")));
    *resp.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    resp.headers_mut()
        .insert("content-type", "application/json".parse().unwrap());
    resp
}

fn null_as_default<'de, D, T>(d: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::deserialize(d)?.unwrap_or_default())
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

// ------------------------------------------------------------ wire types

#[derive(Clone, Default, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct V2MetaView {
    #[serde(default, deserialize_with = "null_as_default")]
    kind: String,
    #[serde(
        default,
        deserialize_with = "null_as_default",
        skip_serializing_if = "String::is_empty"
    )]
    layer_id: String,
}

#[derive(Clone, Debug, Serialize)]
struct V2MetaAttr {
    node_id: String,
    kind: &'static str,
    size: i64,
    revision: i64,
    mode: u32,
    nlink: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage_type: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_layout: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    content_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checksum_sha256: Option<String>,
    mtime_ms: i64,
    ctime_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    tags: Option<BTreeMap<String, String>>,
    #[serde(rename = "virtual", skip_serializing_if = "is_false")]
    virtual_node: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LookupReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    rel_path: String,
}

#[derive(Serialize)]
struct LookupStep {
    parent_id: String,
    name: String,
    attr: V2MetaAttr,
}

#[derive(Serialize)]
struct LookupResp {
    attr: V2MetaAttr,
    #[serde(skip_serializing_if = "Option::is_none")]
    chain: Option<Vec<LookupStep>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GetAttrReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    include_tags: bool,
}

#[derive(Serialize)]
struct AttrResp {
    attr: V2MetaAttr,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadDirReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    dir_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    cursor: String,
    #[serde(default, deserialize_with = "null_as_default")]
    limit: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    include_attrs: bool,
}

#[derive(Serialize)]
struct DirEntryWire {
    name: String,
    node_id: String,
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    attr: Option<V2MetaAttr>,
}

#[derive(Serialize)]
struct ReadDirResp {
    entries: Vec<DirEntryWire>,
    next_cursor: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadLinkReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
}

#[derive(Serialize)]
struct ReadLinkResp {
    target: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadPlanReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    offset: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    length: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_revision: i64,
}

#[derive(Serialize)]
struct ReadExtentWire {
    file_offset: i64,
    length: i64,
    is_hole: bool,
    url: String,
    headers: BTreeMap<String, String>,
    object_offset: i64,
    block_key: String,
}

#[derive(Serialize)]
struct ReadPlanResp {
    attr: V2MetaAttr,
    inline_data_base64: String,
    extents: Vec<ReadExtentWire>,
    expires_at_ms: i64,
    next_offset: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchReadReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_ids: Vec<String>,
}

#[derive(Serialize)]
struct BatchReadItemWire {
    node_id: String,
    status: &'static str,
    inline_data_base64: String,
    revision: i64,
}

#[derive(Serialize)]
struct BatchReadResp {
    items: Vec<BatchReadItemWire>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default)]
    mode: Option<u32>,
    #[serde(default, deserialize_with = "null_as_default")]
    layout: String,
    #[serde(default, deserialize_with = "null_as_default")]
    exclusive: bool,
    #[serde(default, deserialize_with = "null_as_default")]
    initial_inline_data_base64: String,
    #[serde(default, deserialize_with = "null_as_default")]
    content_type: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchCreateReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    items: Vec<BatchCreateItemReq>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchCreateItemReq {
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    kind: String,
    #[serde(default)]
    mode: Option<u32>,
    #[serde(default, deserialize_with = "null_as_default")]
    layout: String,
    #[serde(default, deserialize_with = "null_as_default")]
    exclusive: bool,
    #[serde(default, deserialize_with = "null_as_default")]
    initial_inline_data_base64: String,
    #[serde(default, deserialize_with = "null_as_default")]
    content_type: String,
    #[serde(default, deserialize_with = "null_as_default")]
    target: String,
    #[serde(default)]
    mtime_ms: Option<i64>,
}

#[derive(Serialize)]
struct BatchCreateItemResp {
    #[serde(skip_serializing_if = "Option::is_none")]
    attr: Option<V2MetaAttr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<V2MetaErrorBody>,
}

#[derive(Serialize)]
struct BatchCreateResp {
    items: Vec<BatchCreateItemResp>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MkdirReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default)]
    mode: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SymlinkReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    target: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    src_node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetAttrReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_revision: i64,
    #[serde(default)]
    mode: Option<u32>,
    #[serde(default)]
    size: Option<i64>,
    #[serde(default)]
    mtime_ms: Option<i64>,
    #[serde(default)]
    tags: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DirtyBlockReq {
    #[serde(default, deserialize_with = "null_as_default")]
    chunk: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    off: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    size: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AllocWriteReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_revision: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    new_size: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    idempotency_key: String,
    #[serde(default, deserialize_with = "null_as_default")]
    blocks: Vec<DirtyBlockReq>,
}

#[derive(Serialize)]
struct WriteBlockWire {
    chunk: u32,
    off: u32,
    size: i64,
    sha256: String,
    block_key: String,
    skip_upload: bool,
    url: String,
    headers: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct AllocWriteResp {
    upload_id: String,
    expires_at_ms: i64,
    url_expires_at_ms: i64,
    blocks: Vec<WriteBlockWire>,
    #[serde(skip_serializing_if = "is_zero_i64")]
    committed_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RefreshBlockReq {
    #[serde(default, deserialize_with = "null_as_default")]
    sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AllocWriteRefreshReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    upload_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    blocks: Vec<RefreshBlockReq>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SliceReq {
    #[serde(default, deserialize_with = "null_as_default")]
    chunk: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    off: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    len: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    boff: u32,
    #[serde(default, deserialize_with = "null_as_default")]
    block_key: String,
    #[serde(default, deserialize_with = "null_as_default")]
    block_size: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CommitWriteReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    mode: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_revision: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    inline_offset: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    inline_data_base64: String,
    #[serde(default, deserialize_with = "null_as_default")]
    upload_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    new_size: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    slices: Vec<SliceReq>,
    #[serde(default)]
    mtime_ms: Option<i64>,
}

#[derive(Serialize)]
struct CommitWriteResp {
    #[serde(skip_serializing_if = "Option::is_none")]
    attr: Option<V2MetaAttr>,
    committed_revision: i64,
    file_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyRangeReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    src_node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    src_offset: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_offset: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    length: i64,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_dst_revision: i64,
}

#[derive(Serialize)]
struct CopyRangeResp {
    copied_bytes: i64,
    dst_attr: V2MetaAttr,
    event_seq: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UnlinkReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_node_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RmdirReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_node_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RenameFileReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    src_parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    src_name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_src_node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    noreplace: bool,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_dst_node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_dst_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RenameDirReq {
    #[serde(default, deserialize_with = "null_as_default")]
    view: V2MetaView,
    #[serde(default, deserialize_with = "null_as_default")]
    src_parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    src_name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_parent_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    dst_name: String,
    #[serde(default, deserialize_with = "null_as_default")]
    expected_src_node_id: String,
    #[serde(default, deserialize_with = "null_as_default")]
    replace_empty_dest: bool,
}

#[derive(Serialize)]
struct OkResp {
    ok: bool,
}

// ------------------------------------------------------------ validation

fn validate_view(view: &V2MetaView, headers: &HeaderMap) -> Result<(), V2Err> {
    match view.kind.as_str() {
        "working" | "published" => Err(V2Err::view_not_implemented()),
        "" | "main" => {
            if !view.layer_id.is_empty() {
                return Err(V2Err::invalid_arg());
            }
            for hv in headers.get_all("x-fs-layer-fence") {
                if hv.to_str().ok().is_some_and(|s| !s.is_empty()) {
                    return Err(V2Err::invalid_arg());
                }
            }
            Ok(())
        }
        _ => Err(V2Err::invalid_arg()),
    }
}

trait HasView {
    fn view(&self) -> &V2MetaView;
}

macro_rules! impl_has_view {
    ($($t:ty),* $(,)?) => {
        $(
            impl HasView for $t {
                fn view(&self) -> &V2MetaView {
                    &self.view
                }
            }
        )*
    };
}

impl_has_view!(
    LookupReq,
    GetAttrReq,
    ReadDirReq,
    ReadLinkReq,
    ReadPlanReq,
    BatchReadReq,
    CreateReq,
    BatchCreateReq,
    MkdirReq,
    SymlinkReq,
    LinkReq,
    SetAttrReq,
    AllocWriteReq,
    AllocWriteRefreshReq,
    CommitWriteReq,
    CopyRangeReq,
    UnlinkReq,
    RmdirReq,
    RenameFileReq,
    RenameDirReq,
);

fn decode_req<T: for<'de> Deserialize<'de> + HasView>(
    body: &Bytes,
    headers: &HeaderMap,
    max_bytes: usize,
) -> Result<T, V2Err> {
    if body.len() > max_bytes {
        return Err(V2Err::payload_too_large());
    }
    if body.is_empty() {
        return Err(V2Err::invalid_arg());
    }
    let req: T = serde_json::from_slice(body).map_err(|_| V2Err::invalid_arg())?;
    validate_view(req.view(), headers)?;
    Ok(req)
}

fn validate_name(name: &str) -> Result<(), V2Err> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(V2Err::invalid_arg());
    }
    if name.len() > 255 {
        return Err(V2Err::name_too_long());
    }
    Ok(())
}

fn validate_mtime_ms(ms: Option<i64>) -> Result<(), V2Err> {
    if let Some(v) = ms
        && !(V2_META_MIN_MTIME_MS..=V2_META_MAX_MTIME_MS).contains(&v)
    {
        return Err(V2Err::invalid_arg());
    }
    Ok(())
}

fn validate_tags(tags: Option<&BTreeMap<String, String>>) -> Result<(), V2Err> {
    if let Some(map) = tags {
        for k in map.keys() {
            if k.trim().is_empty() {
                return Err(V2Err::invalid_arg());
            }
        }
    }
    Ok(())
}

fn is_valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn decode_b64(s: &str) -> Result<Vec<u8>, V2Err> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|_| V2Err::invalid_arg())
}

fn actor_of(headers: &HeaderMap) -> String {
    headers
        .get("x-dat9-actor")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string()
}

fn effective_inline_limit(state: &AppState) -> i64 {
    state.inline_threshold.min(V2_META_MAX_INLINE_BYTES)
}

fn build_attr(conn: &Connection, master: &Node, include_tags: bool) -> V2MetaAttr {
    let storage = TenantDb::storage_type_conn(conn, &master.path, master);
    let kind = if master.is_dir() {
        "dir"
    } else if master.is_symlink() {
        "symlink"
    } else {
        "file"
    };
    let nlink = TenantDb::nlink_conn(conn, master);
    let mode = if master.is_symlink() {
        (0o120000 | (master.mode & 0o7777)) as u32
    } else {
        (master.mode & 0o7777) as u32
    };
    let content_layout = if master.is_dir() {
        None
    } else {
        Some(master.wire_layout())
    };
    let content_type = if master.is_dir() {
        None
    } else if !master.content_type.is_empty() {
        Some(master.content_type.clone())
    } else if master.is_symlink() {
        Some("inode/symlink".to_string())
    } else if storage == "db9" || storage == "s3" {
        Some(infer_content_type(&master.path).to_string())
    } else {
        None
    };
    let checksum_sha256 = if master.is_dir() || storage == "extent" {
        None
    } else if !master.checksum_sha256.is_empty() {
        Some(master.checksum_sha256.clone())
    } else if master.is_symlink() {
        let tgt = master.symlink_target.as_deref().unwrap_or("");
        Some(hex::encode(Sha256::digest(tgt.as_bytes())))
    } else if storage == "db9" {
        let data = TenantDb::inline_data_conn(conn, &master.path);
        Some(hex::encode(Sha256::digest(&data)))
    } else {
        None
    };
    let tags = if include_tags && master.path != "/" && !master.tags.is_empty() {
        Some(master.tags.clone())
    } else {
        None
    };
    V2MetaAttr {
        node_id: master.wire_node_id().to_string(),
        kind,
        size: master.size,
        revision: master.revision,
        mode,
        nlink,
        storage_type: Some(storage),
        content_layout,
        content_type,
        checksum_sha256,
        mtime_ms: master.effective_mtime_ms(),
        ctime_ms: master.effective_ctime_ms(),
        tags,
        virtual_node: false,
    }
}

fn resolve_node_v2(conn: &Connection, node_id: &str) -> Result<Node, V2Err> {
    if node_id.is_empty() {
        return Err(V2Err::invalid_arg());
    }
    TenantDb::resolve_inode_conn(conn, node_id).map_err(|e| match e {
        StoreError::NotFound => V2Err::not_found(),
        _ => V2Err::internal(),
    })
}

fn resolve_dir_v2(conn: &Connection, dir_id: &str) -> Result<Node, V2Err> {
    let n = resolve_node_v2(conn, dir_id)?;
    if !n.is_dir() {
        return Err(V2Err::not_a_directory());
    }
    Ok(n)
}

fn child_file_path(parent_dir: &str, name: &str) -> Result<String, V2Err> {
    let p = format!("{parent_dir}{name}");
    if p.len() > V2_META_MAX_PATH_BYTES {
        return Err(V2Err::name_too_long());
    }
    Ok(p)
}

fn child_dir_path(parent_dir: &str, name: &str) -> Result<String, V2Err> {
    let p = format!("{parent_dir}{name}/");
    if p.len() > V2_META_MAX_PATH_BYTES {
        return Err(V2Err::name_too_long());
    }
    Ok(p)
}

fn mtime_ns_from_ms(ms: i64) -> i64 {
    ms.saturating_mul(1_000_000)
}

// ------------------------------------------------------------ router

pub async fn handle(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    method: Method,
    uri: Uri,
    raw_query: RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Ok((t, tenant_id)) = auth(&state, &headers) else {
        return V2Err::unauthorized().into_response();
    };
    let op = uri
        .path()
        .strip_prefix("/v2/meta/")
        .unwrap_or("")
        .trim_end_matches('/');

    let res = match (method.as_str(), op) {
        ("GET", "capabilities") => handle_capabilities(state, tenant_id, raw_query, headers).await,
        ("POST", "lookup") => handle_lookup(t, headers, body).await,
        ("POST", "getattr") => handle_getattr(t, headers, body).await,
        ("POST", "readdir") => handle_readdir(t, headers, body).await,
        ("POST", "readlink") => handle_readlink(t, headers, body).await,
        ("POST", "read-plan") => handle_read_plan(state, t, headers, body).await,
        ("POST", "batch-read") => handle_batch_read(t, headers, body).await,
        ("POST", "create") => handle_create(state, t, headers, body).await,
        ("POST", "batch-create") => handle_batch_create(state, t, headers, body).await,
        ("POST", "mkdir") => handle_mkdir(state, t, headers, body).await,
        ("POST", "symlink") => handle_symlink(state, t, headers, body).await,
        ("POST", "link") => handle_link(state, t, headers, body).await,
        ("POST", "setattr") => handle_setattr(state, t, headers, body).await,
        ("POST", "alloc-write") => handle_alloc_write(state, t, headers, body).await,
        ("POST", "alloc-write/refresh") => {
            handle_alloc_write_refresh(state, t, headers, body).await
        }
        ("POST", "commit-write") => handle_commit_write(state, t, headers, body).await,
        ("POST", "copy-range") => handle_copy_range(state, t, headers, body).await,
        ("POST", "unlink") => handle_unlink(state, t, headers, body).await,
        ("POST", "rmdir") => handle_rmdir(state, t, headers, body).await,
        ("POST", "rename-file") => handle_rename_file(state, t, headers, body).await,
        ("POST", "rename-dir") => handle_rename_dir(state, t, headers, body).await,
        _ => Err(V2Err::not_found()),
    };

    match res {
        Ok(resp) => resp,
        Err(err) => err.into_response(),
    }
}

// ------------------------------------------------------ GET /capabilities

async fn handle_capabilities(
    state: Arc<AppState>,
    tenant_id: String,
    raw_query: RawQuery,
    headers: HeaderMap,
) -> Result<Response, V2Err> {
    let pairs = parse_query(raw_query.0.as_deref());
    let mut view_vals = Vec::new();
    let mut layer_vals = Vec::new();
    for (k, v) in pairs {
        match k.as_str() {
            "view" => view_vals.push(v.unwrap_or_default()),
            "layer_id" => layer_vals.push(v.unwrap_or_default()),
            _ => return Err(V2Err::invalid_arg()),
        }
    }
    if view_vals.len() > 1 || layer_vals.len() > 1 {
        return Err(V2Err::invalid_arg());
    }
    let view = V2MetaView {
        kind: view_vals.into_iter().next().unwrap_or_default(),
        layer_id: layer_vals.into_iter().next().unwrap_or_default(),
    };
    validate_view(&view, &headers)?;

    let seq = state.hubs.for_tenant(&tenant_id).head() as i64;
    let inline_threshold = state.inline_threshold;
    let max_inline_bytes = V2_META_MAX_INLINE_BYTES.max(inline_threshold);

    Ok(v2_json(
        200,
        &json!({
            "drive_id": tenant_id,
            "view": { "kind": "main" },
            "base_root_path": "/",
            "supported_views": ["main"],
            "root_id": "root",
            "read_only": false,
            "pseudo_roots": [],
            "event_seq": seq,
            "capabilities": {
                "inline_threshold": inline_threshold,
                "max_inline_bytes": max_inline_bytes,
                "max_block_size": BLOCK_PART_SIZE,
                "chunk_window_size": CHUNK_SIZE,
                "max_presign_ttl_seconds": V2_META_PRESIGN_TTL_SECS,
                "max_read_plan_blocks": V2_META_MAX_READ_PLAN_BLOCKS,
                "max_commit_writes": V2_META_MAX_COMMIT_WRITES,
                "max_batch_read_items": V2_META_MAX_BATCH_READ_ITEMS,
                "max_batch_read_bytes": V2_META_MAX_BATCH_READ_BYTES,
                "max_batch_create_items": V2_META_MAX_BATCH_CREATE_ITEMS,
                "max_batch_create_bytes": V2_META_MAX_BATCH_CREATE_BYTES,
                "lookup_rel_path": true,
                "symlink": true,
                "copy_range": true,
                "commit_write_mtime": true,
                "append_log": false,
                "xattr": false,
                "flock": false,
            }
        }),
    ))
}

// ----------------------------------------------------------- POST /lookup

async fn handle_lookup(
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: LookupReq = decode_req(&body, &headers, 1 << 20)?;
    let has_name = !req.name.is_empty();
    let has_rel = !req.rel_path.is_empty();
    if has_name == has_rel || req.name.contains('/') {
        return Err(V2Err::invalid_arg());
    }
    let segments: Vec<&str> = if has_name {
        validate_name(&req.name)?;
        vec![req.name.as_str()]
    } else {
        if req.rel_path.starts_with('/') || req.rel_path.matches('/').count() >= 64 {
            return Err(V2Err::invalid_arg());
        }
        let segs: Vec<&str> = req.rel_path.split('/').collect();
        for s in &segs {
            validate_name(s)?;
        }
        segs
    };

    let conn = t.db.lock().unwrap();
    let mut cur = resolve_dir_v2(&conn, &req.parent_id)?;
    let mut chain = Vec::with_capacity(segments.len());

    for (idx, seg) in segments.iter().enumerate() {
        let fp = child_file_path(&cur.path, seg)?;
        let dp = format!("{fp}/");
        let child_row = if let Ok(n) = TenantDb::get_node_conn(&conn, &fp) {
            n
        } else if let Ok(n) = TenantDb::get_node_conn(&conn, &dp) {
            n
        } else {
            return Err(V2Err::not_found());
        };
        let master = if let Some(ref master_path) = child_row.alias_of {
            TenantDb::get_node_conn(&conn, master_path).map_err(|_| V2Err::not_found())?
        } else {
            child_row
        };
        if master.path.len() > V2_META_MAX_PATH_BYTES {
            return Err(V2Err::name_too_long());
        }
        if idx + 1 < segments.len() && !master.is_dir() {
            return Err(V2Err::not_a_directory());
        }
        let attr = build_attr(&conn, &master, false);
        chain.push(LookupStep {
            parent_id: cur.wire_node_id().to_string(),
            name: (*seg).to_string(),
            attr,
        });
        cur = master;
    }

    let leaf_attr = chain.last().unwrap().attr.clone();
    let resp = LookupResp {
        attr: leaf_attr,
        chain: if has_rel { Some(chain) } else { None },
    };
    Ok(v2_json(200, &resp))
}

// ---------------------------------------------------------- POST /getattr

async fn handle_getattr(
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: GetAttrReq = decode_req(&body, &headers, 1 << 20)?;
    let conn = t.db.lock().unwrap();
    let node = resolve_node_v2(&conn, &req.node_id)?;
    let attr = build_attr(&conn, &node, req.include_tags);
    Ok(v2_json(200, &AttrResp { attr }))
}

// ---------------------------------------------------------- POST /readdir

async fn handle_readdir(
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: ReadDirReq = decode_req(&body, &headers, 1 << 20)?;
    if req.limit < 0 {
        return Err(V2Err::invalid_arg());
    }
    let limit = if req.limit == 0 {
        256usize
    } else {
        (req.limit as usize).clamp(1, 1000)
    };

    let dir_path = {
        let conn = t.db.lock().unwrap();
        resolve_dir_v2(&conn, &req.dir_id)?.path
    };

    let children = t.list_dir(&dir_path).map_err(|_| V2Err::internal())?;
    let mut named: Vec<(String, Node)> = children
        .into_iter()
        .map(|n| (base_name(&n.path), n))
        .collect();
    named.sort_by(|a, b| a.0.cmp(&b.0));

    let filtered: Vec<(String, Node)> = named
        .into_iter()
        .filter(|(name, _)| req.cursor.is_empty() || name.as_str() > req.cursor.as_str())
        .collect();

    let has_more = filtered.len() > limit;
    let take_n = filtered.len().min(limit);
    let conn = t.db.lock().unwrap();
    let mut entries = Vec::with_capacity(take_n);
    for (name, child) in filtered.into_iter().take(take_n) {
        let master = if let Some(ref mp) = child.alias_of {
            TenantDb::get_node_conn(&conn, mp).unwrap_or(child)
        } else {
            child
        };
        let kind = if master.is_dir() {
            "dir"
        } else if master.is_symlink() {
            "symlink"
        } else {
            "file"
        };
        let node_id = master.wire_node_id().to_string();
        let attr = if req.include_attrs {
            Some(build_attr(&conn, &master, false))
        } else {
            None
        };
        entries.push(DirEntryWire {
            name,
            node_id,
            kind,
            attr,
        });
    }
    let next_cursor = if has_more {
        entries.last().map(|e| e.name.clone()).unwrap_or_default()
    } else {
        String::new()
    };

    Ok(v2_json(
        200,
        &ReadDirResp {
            entries,
            next_cursor,
        },
    ))
}

// --------------------------------------------------------- POST /readlink

async fn handle_readlink(
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: ReadLinkReq = decode_req(&body, &headers, 1 << 20)?;
    let conn = t.db.lock().unwrap();
    let node = resolve_node_v2(&conn, &req.node_id)?;
    if node.is_dir() {
        return Err(V2Err::is_a_directory());
    }
    if !node.is_symlink() {
        return Err(V2Err::invalid_arg());
    }
    let target = node.symlink_target.unwrap_or_default();
    if target.is_empty() || target.len() > V2_META_MAX_SYMLINK_TARGET_BYTES {
        return Err(V2Err::invalid_arg());
    }
    Ok(v2_json(200, &ReadLinkResp { target }))
}

// -------------------------------------------------------- POST /read-plan

async fn handle_read_plan(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: ReadPlanReq = decode_req(&body, &headers, 1 << 20)?;
    if req.offset < 0 || req.length < 0 || req.expected_revision < 0 {
        return Err(V2Err::invalid_arg());
    }

    enum ReadSource {
        Empty,
        Inline(Vec<u8>),
        S3Single {
            key: String,
            offset: i64,
            length: i64,
        },
        Extent {
            spans: Vec<(i64, String, i64, i64)>, // (file_off, key, boff, len)
            start: i64,
            window_end: i64,
            req_end: i64,
        },
    }

    let (attr, source) = {
        let conn = t.db.lock().unwrap();
        let node = resolve_node_v2(&conn, &req.node_id)?;
        if node.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if node.is_symlink() {
            return Err(V2Err::invalid_arg());
        }
        if req.expected_revision > 0 && req.expected_revision != node.revision {
            return Err(V2Err::revision_conflict());
        }
        let attr = build_attr(&conn, &node, false);
        let storage = TenantDb::storage_type_conn(&conn, &node.path, &node);

        if node.size == 0 {
            if req.offset > 0 {
                return Err(V2Err::range_not_satisfiable());
            }
            (attr, ReadSource::Empty)
        } else {
            if req.offset >= node.size {
                return Err(V2Err::range_not_satisfiable());
            }
            let len = if req.length == 0 || req.length > node.size - req.offset {
                node.size - req.offset
            } else {
                req.length
            };
            let src = match storage {
                "db9" => {
                    let data = TenantDb::inline_data_conn(&conn, &node.path);
                    let start = (req.offset as usize).min(data.len());
                    let end = ((req.offset + len) as usize).min(data.len());
                    ReadSource::Inline(data[start..end].to_vec())
                }
                "s3" => {
                    let key = TenantDb::s3_key_conn(&conn, &node.path)
                        .ok_or_else(V2Err::internal)?;
                    ReadSource::S3Single {
                        key,
                        offset: req.offset,
                        length: len,
                    }
                }
                "extent" => {
                    let req_end = req.offset + len;
                    let window_end = req_end
                        .min(req.offset.saturating_add(CHUNK_SIZE))
                        .min(node.size);
                    let first_chunk = req.offset / CHUNK_SIZE;
                    let last_chunk = (window_end - 1) / CHUNK_SIZE;
                    let mut spans: Vec<(i64, String, i64, i64)> = Vec::new();
                    let mut stmt = conn
                        .prepare(
                            "SELECT chunk, slices FROM extent_chunks
                             WHERE path = ?1 AND chunk BETWEEN ?2 AND ?3 ORDER BY chunk ASC",
                        )
                        .map_err(|_| V2Err::internal())?;
                    let rows = stmt
                        .query_map(
                            rusqlite::params![&node.path, first_chunk, last_chunk],
                            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
                        )
                        .map_err(|_| V2Err::internal())?;
                    for r in rows.flatten() {
                        let chunk_base = r.0 * CHUNK_SIZE;
                        if let Ok(slices) = serde_json::from_str::<Vec<Slice>>(&r.1) {
                            for sl in slices {
                                let sl_start = chunk_base + sl.off;
                                let sl_end = sl_start + sl.len;
                                let clip_s = sl_start.max(req.offset);
                                let clip_e = sl_end.min(window_end);
                                if clip_e > clip_s {
                                    spans.push((
                                        clip_s,
                                        sl.key,
                                        sl.boff + (clip_s - sl_start),
                                        clip_e - clip_s,
                                    ));
                                }
                            }
                        }
                    }
                    spans.sort_by_key(|s| s.0);
                    ReadSource::Extent {
                        spans,
                        start: req.offset,
                        window_end,
                        req_end,
                    }
                }
                _ => return Err(V2Err::layout_conflict()),
            };
            (attr, src)
        }
    };

    let resp = match source {
        ReadSource::Empty => ReadPlanResp {
            attr,
            inline_data_base64: String::new(),
            extents: Vec::new(),
            expires_at_ms: 0,
            next_offset: 0,
        },
        ReadSource::Inline(bytes) => ReadPlanResp {
            attr,
            inline_data_base64: base64::engine::general_purpose::STANDARD.encode(bytes),
            extents: Vec::new(),
            expires_at_ms: 0,
            next_offset: 0,
        },
        ReadSource::S3Single {
            key,
            offset,
            length,
        } => {
            let s3_conn = state.s3_for(&headers);
            let url = super::s3::presign_get(s3_conn, key)
                .await
                .map_err(|_| V2Err::internal())?;
            ReadPlanResp {
                attr,
                inline_data_base64: String::new(),
                extents: vec![ReadExtentWire {
                    file_offset: offset,
                    length,
                    is_hole: false,
                    url,
                    headers: BTreeMap::new(),
                    object_offset: offset,
                    block_key: String::new(),
                }],
                expires_at_ms: now_millis() + V2_META_PRESIGN_TTL_SECS * 1000,
                next_offset: 0,
            }
        }
        ReadSource::Extent {
            spans,
            start,
            window_end,
            req_end,
        } => {
            let s3_conn = state.s3_for(&headers);
            let mut extents = Vec::new();
            let mut pos = start;
            let mut idx = 0usize;
            while pos < window_end && extents.len() < V2_META_MAX_READ_PLAN_BLOCKS {
                while idx < spans.len() && spans[idx].0 + spans[idx].3 <= pos {
                    idx += 1;
                }
                if idx < spans.len() && spans[idx].0 <= pos {
                    let (sp_off, ref key, sp_boff, sp_len) = spans[idx];
                    let boff = sp_boff + (pos - sp_off);
                    let take = (sp_off + sp_len - pos).min(window_end - pos).max(1);
                    let url = super::s3::presign_get(s3_conn.clone(), key.clone())
                        .await
                        .map_err(|_| V2Err::internal())?;
                    let sha = key.rsplit('/').next().unwrap_or(key);
                    extents.push(ReadExtentWire {
                        file_offset: pos,
                        length: take,
                        is_hole: false,
                        url,
                        headers: BTreeMap::new(),
                        object_offset: boff,
                        block_key: format!("x/{sha}"),
                    });
                    pos += take;
                } else {
                    let next_data = if idx < spans.len() {
                        spans[idx].0.min(window_end)
                    } else {
                        window_end
                    };
                    let take = (next_data - pos).max(1);
                    extents.push(ReadExtentWire {
                        file_offset: pos,
                        length: take,
                        is_hole: true,
                        url: String::new(),
                        headers: BTreeMap::new(),
                        object_offset: 0,
                        block_key: String::new(),
                    });
                    pos += take;
                }
            }
            let next_offset = if pos < req_end { pos } else { 0 };
            ReadPlanResp {
                attr,
                inline_data_base64: String::new(),
                extents,
                expires_at_ms: now_millis() + V2_META_PRESIGN_TTL_SECS * 1000,
                next_offset,
            }
        }
    };

    Ok(v2_json(200, &resp))
}

// ------------------------------------------------------- POST /batch-read

async fn handle_batch_read(
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: BatchReadReq = decode_req(&body, &headers, 1 << 20)?;
    if req.node_ids.len() > V2_META_MAX_BATCH_READ_ITEMS {
        return Err(V2Err::invalid_arg());
    }

    let conn = t.db.lock().unwrap();
    let mut left = V2_META_MAX_BATCH_READ_BYTES;
    let mut items = Vec::with_capacity(req.node_ids.len());

    for id in req.node_ids {
        let node = match TenantDb::resolve_inode_conn(&conn, &id) {
            Ok(n) => n,
            Err(_) => {
                items.push(BatchReadItemWire {
                    node_id: id,
                    status: "NOT_FOUND",
                    inline_data_base64: String::new(),
                    revision: 0,
                });
                continue;
            }
        };
        let storage = TenantDb::storage_type_conn(&conn, &node.path, &node);
        if node.is_dir() || node.is_symlink() || storage != "db9" || node.is_extent() {
            items.push(BatchReadItemWire {
                node_id: id,
                status: "NOT_INLINE",
                inline_data_base64: String::new(),
                revision: 0,
            });
            continue;
        }
        if node.size > left {
            items.push(BatchReadItemWire {
                node_id: id,
                status: "TOO_LARGE",
                inline_data_base64: String::new(),
                revision: 0,
            });
            continue;
        }
        let data = TenantDb::inline_data_conn(&conn, &node.path);
        left -= data.len() as i64;
        items.push(BatchReadItemWire {
            node_id: id,
            status: "OK",
            inline_data_base64: base64::engine::general_purpose::STANDARD.encode(data),
            revision: node.revision,
        });
    }

    Ok(v2_json(200, &BatchReadResp { items }))
}

// ----------------------------------------------------------- POST /create

async fn handle_create(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: CreateReq = decode_req(&body, &headers, 16 << 20)?;
    let data = decode_b64(&req.initial_inline_data_base64)?;
    if !req.exclusive && !data.is_empty() {
        return Err(V2Err::invalid_arg());
    }
    validate_name(&req.name)?;
    let layout = if req.layout.is_empty() {
        "extent"
    } else {
        req.layout.as_str()
    };
    if layout != "extent" && layout != "single" {
        return Err(V2Err::invalid_arg());
    }
    if !data.is_empty() && layout != "single" {
        return Err(V2Err::invalid_arg());
    }
    let inline_limit = effective_inline_limit(&state);
    if (data.len() as i64) > inline_limit {
        return Err(V2Err::payload_too_large());
    }

    let (attr, created_ev) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let parent = resolve_dir_v2(&tx, &req.parent_id)?;
        let parent_wire_id = parent.wire_node_id().to_string();
        let path = child_file_path(&parent.path, &req.name)?;
        let dir_form = format!("{path}/");

        let existing_file = TenantDb::get_node_conn(&tx, &path).ok();
        let existing_dir = TenantDb::get_node_conn(&tx, &dir_form).ok();

        if existing_file.is_some() || existing_dir.is_some() {
            if req.exclusive {
                return Err(V2Err::already_exists());
            }
            if existing_dir.is_some() {
                return Err(V2Err::is_a_directory());
            }
            let existing = existing_file.unwrap();
            let master = if let Some(ref mp) = existing.alias_of {
                TenantDb::get_node_conn(&tx, mp).map_err(|_| V2Err::not_found())?
            } else {
                existing
            };
            if master.wire_layout() != layout {
                return Err(V2Err::layout_conflict());
            }
            let attr = build_attr(&tx, &master, false);
            (attr, None)
        } else {
            let now = now_ns();
            let inode = random_inode();
            let mode = req.mode.map(|m| (m & 0o7777) as i64).unwrap_or(0o644);
            if layout == "extent" {
                tx.execute(
                    "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, content_layout, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256)
                     VALUES (?1, 'file', 0, 1, NULL, NULL, 'extent', ?2, ?3, ?3, ?4, ?5, '')",
                    rusqlite::params![&path, mode, now, &inode, &req.content_type],
                )
                .map_err(|_| V2Err::already_exists())?;
            } else {
                let checksum = hex::encode(Sha256::digest(&data));
                let ctype = if req.content_type.is_empty() {
                    infer_content_type(&path).to_string()
                } else {
                    req.content_type.clone()
                };
                tx.execute(
                    "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, content_layout, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256)
                     VALUES (?1, 'file', ?2, 1, ?3, NULL, 'single', ?4, ?5, ?5, ?6, ?7, ?8)",
                    rusqlite::params![
                        &path,
                        data.len() as i64,
                        Some(data),
                        mode,
                        now,
                        &inode,
                        &ctype,
                        &checksum
                    ],
                )
                .map_err(|_| V2Err::already_exists())?;
            }
            let created = TenantDb::get_node_conn(&tx, &path).map_err(|_| V2Err::internal())?;
            let attr = build_attr(&tx, &created, false);
            tx.commit().map_err(|_| V2Err::internal())?;
            let ev = RichEvent {
                path,
                op: "create".into(),
                actor: actor_of(&headers),
                node_id: Some(inode),
                parent_node_id: Some(parent_wire_id),
                event_meta: EventMeta::src_name(req.name),
            };
            (attr, Some(ev))
        }
    };

    if let Some(ev) = created_ev {
        state.hubs.for_tenant(&t.id).publish_rich(ev);
    }
    Ok(v2_json(200, &AttrResp { attr }))
}

// ----------------------------------------------------- POST /batch-create

async fn handle_batch_create(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: BatchCreateReq = decode_req(&body, &headers, 16 << 20)?;
    if req.items.len() > V2_META_MAX_BATCH_CREATE_ITEMS {
        return Err(V2Err::invalid_arg());
    }
    if req.items.is_empty() {
        return Ok(v2_json(200, &BatchCreateResp { items: Vec::new() }));
    }

    let actor = actor_of(&headers);
    let inline_limit = effective_inline_limit(&state);

    // Pre-decode base64 per item (enforcing aggregate byte budget globally).
    enum PreItem {
        Err(V2Err),
        Valid {
            item: BatchCreateItemReq,
            data: Vec<u8>,
        },
    }
    let mut pre_items = Vec::with_capacity(req.items.len());
    let mut total_decoded: i64 = 0;
    for item in req.items {
        if let Err(e) = validate_mtime_ms(item.mtime_ms) {
            pre_items.push(PreItem::Err(e));
            continue;
        }
        let data = match decode_b64(&item.initial_inline_data_base64) {
            Ok(d) => d,
            Err(e) => {
                pre_items.push(PreItem::Err(e));
                continue;
            }
        };
        total_decoded = total_decoded.saturating_add(data.len() as i64);
        if total_decoded > V2_META_MAX_BATCH_CREATE_BYTES {
            return Err(V2Err::payload_too_large());
        }
        pre_items.push(PreItem::Valid { item, data });
    }

    let mut out_items = Vec::with_capacity(pre_items.len());
    let mut events = Vec::new();
    let now_ms_batch = now_millis();
    let now_ns_batch = mtime_ns_from_ms(now_ms_batch);

    {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;

        for pre in pre_items {
            let (item, data) = match pre {
                PreItem::Err(e) => {
                    out_items.push(BatchCreateItemResp {
                        attr: None,
                        error: Some(e.body),
                    });
                    continue;
                }
                PreItem::Valid { item, data } => (item, data),
            };

            let res: Result<(V2MetaAttr, Option<RichEvent>), V2Err> = (|| {
                let kind = if item.kind.is_empty() {
                    "file"
                } else {
                    item.kind.as_str()
                };
                if !matches!(kind, "file" | "dir" | "symlink") {
                    return Err(V2Err::invalid_arg());
                }
                validate_name(&item.name)?;
                let parent = resolve_dir_v2(&tx, &item.parent_id)?;
                let parent_wire_id = parent.wire_node_id().to_string();
                let mtime_ms = item.mtime_ms.unwrap_or(now_ms_batch);
                let mtime_ns = mtime_ns_from_ms(mtime_ms);

                match kind {
                    "file" => {
                        if !item.target.is_empty() {
                            return Err(V2Err::invalid_arg());
                        }
                        if !item.exclusive && !data.is_empty() {
                            return Err(V2Err::invalid_arg());
                        }
                        let layout = if item.layout.is_empty() {
                            "extent"
                        } else {
                            item.layout.as_str()
                        };
                        if layout != "extent" && layout != "single" {
                            return Err(V2Err::invalid_arg());
                        }
                        if !data.is_empty() && layout != "single" {
                            return Err(V2Err::invalid_arg());
                        }
                        if (data.len() as i64) > inline_limit {
                            return Err(V2Err::payload_too_large());
                        }
                        let path = child_file_path(&parent.path, &item.name)?;
                        let dir_form = format!("{path}/");
                        let ex_file = TenantDb::get_node_conn(&tx, &path).ok();
                        let ex_dir = TenantDb::get_node_conn(&tx, &dir_form).ok();
                        if ex_file.is_some() || ex_dir.is_some() {
                            if item.exclusive {
                                return Err(V2Err::already_exists());
                            }
                            if ex_dir.is_some() {
                                return Err(V2Err::is_a_directory());
                            }
                            let ex = ex_file.unwrap();
                            let master = if let Some(ref mp) = ex.alias_of {
                                TenantDb::get_node_conn(&tx, mp).map_err(|_| V2Err::not_found())?
                            } else {
                                ex
                            };
                            if master.wire_layout() != layout {
                                return Err(V2Err::layout_conflict());
                            }
                            return Ok((build_attr(&tx, &master, false), None));
                        }
                        let inode = random_inode();
                        let mode = item.mode.map(|m| (m & 0o7777) as i64).unwrap_or(0o644);
                        if layout == "extent" {
                            tx.execute(
                                "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, content_layout, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256, mtime_ms)
                                 VALUES (?1, 'file', 0, 1, NULL, NULL, 'extent', ?2, ?3, ?4, ?5, ?6, '', ?7)",
                                rusqlite::params![
                                    &path,
                                    mode,
                                    mtime_ns,
                                    now_ns_batch,
                                    &inode,
                                    &item.content_type,
                                    mtime_ms
                                ],
                            )
                            .map_err(|_| V2Err::already_exists())?;
                        } else {
                            let checksum = hex::encode(Sha256::digest(&data));
                            let ctype = if item.content_type.is_empty() {
                                infer_content_type(&path).to_string()
                            } else {
                                item.content_type.clone()
                            };
                            tx.execute(
                                "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, content_layout, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256, mtime_ms)
                                 VALUES (?1, 'file', ?2, 1, ?3, NULL, 'single', ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                                rusqlite::params![
                                    &path,
                                    data.len() as i64,
                                    Some(data),
                                    mode,
                                    mtime_ns,
                                    now_ns_batch,
                                    &inode,
                                    &ctype,
                                    &checksum,
                                    mtime_ms
                                ],
                            )
                            .map_err(|_| V2Err::already_exists())?;
                        }
                        let n = TenantDb::get_node_conn(&tx, &path)
                            .map_err(|_| V2Err::internal())?;
                        Ok((
                            build_attr(&tx, &n, false),
                            Some(RichEvent {
                                path,
                                op: "create".into(),
                                actor: actor.clone(),
                                node_id: Some(inode),
                                parent_node_id: Some(parent_wire_id),
                                event_meta: EventMeta::src_name(item.name),
                            }),
                        ))
                    }
                    "dir" => {
                        if !data.is_empty() || !item.target.is_empty() || !item.layout.is_empty() {
                            return Err(V2Err::invalid_arg());
                        }
                        let dpath = child_dir_path(&parent.path, &item.name)?;
                        let fpath = dpath.trim_end_matches('/');
                        if TenantDb::get_node_conn(&tx, &dpath).is_ok()
                            || TenantDb::get_node_conn(&tx, fpath).is_ok()
                        {
                            return Err(V2Err::already_exists());
                        }
                        let inode = random_inode();
                        let mode = item.mode.map(|m| (m & 0o7777) as i64).unwrap_or(0o755);
                        tx.execute(
                            "INSERT INTO file_nodes (path, kind, size, revision, mode, mtime_ns, btime_ns, inode, mtime_ms)
                             VALUES (?1, 'dir', 0, 1, ?2, ?3, ?4, ?5, ?6)",
                            rusqlite::params![&dpath, mode, mtime_ns, now_ns_batch, &inode, mtime_ms],
                        )
                        .map_err(|_| V2Err::already_exists())?;
                        let n = TenantDb::get_node_conn(&tx, &dpath)
                            .map_err(|_| V2Err::internal())?;
                        Ok((
                            build_attr(&tx, &n, false),
                            Some(RichEvent {
                                path: dpath,
                                op: "mkdir".into(),
                                actor: actor.clone(),
                                node_id: Some(inode),
                                parent_node_id: Some(parent_wire_id),
                                event_meta: EventMeta::src_name(item.name),
                            }),
                        ))
                    }
                    "symlink" => {
                        if !data.is_empty() || !item.layout.is_empty() {
                            return Err(V2Err::invalid_arg());
                        }
                        if item.target.is_empty()
                            || item.target.contains('\0')
                            || item.target.len() > V2_META_MAX_SYMLINK_TARGET_BYTES
                        {
                            return Err(V2Err::invalid_arg());
                        }
                        let path = child_file_path(&parent.path, &item.name)?;
                        let dir_form = format!("{path}/");
                        if TenantDb::get_node_conn(&tx, &path).is_ok()
                            || TenantDb::get_node_conn(&tx, &dir_form).is_ok()
                        {
                            return Err(V2Err::already_exists());
                        }
                        let inode = random_inode();
                        let checksum = hex::encode(Sha256::digest(item.target.as_bytes()));
                        tx.execute(
                            "INSERT INTO file_nodes (path, kind, size, revision, target, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256, mtime_ms)
                             VALUES (?1, 'symlink', ?2, 1, ?3, 41471, ?4, ?5, ?6, 'inode/symlink', ?7, ?8)",
                            rusqlite::params![
                                &path,
                                item.target.len() as i64,
                                &item.target,
                                mtime_ns,
                                now_ns_batch,
                                &inode,
                                &checksum,
                                mtime_ms
                            ],
                        )
                        .map_err(|_| V2Err::already_exists())?;
                        let n = TenantDb::get_node_conn(&tx, &path)
                            .map_err(|_| V2Err::internal())?;
                        Ok((
                            build_attr(&tx, &n, false),
                            Some(RichEvent {
                                path,
                                op: "symlink".into(),
                                actor: actor.clone(),
                                node_id: Some(inode),
                                parent_node_id: Some(parent_wire_id),
                                event_meta: EventMeta::src_name(item.name),
                            }),
                        ))
                    }
                    _ => Err(V2Err::invalid_arg()),
                }
            })();

            match res {
                Ok((attr, ev)) => {
                    if let Some(e) = ev {
                        events.push(e);
                    }
                    out_items.push(BatchCreateItemResp {
                        attr: Some(attr),
                        error: None,
                    });
                }
                Err(e) => {
                    out_items.push(BatchCreateItemResp {
                        attr: None,
                        error: Some(e.body),
                    });
                }
            }
        }

        tx.commit().map_err(|_| V2Err::internal())?;
    }

    let hub = state.hubs.for_tenant(&t.id);
    for ev in events {
        hub.publish_rich(ev);
    }

    Ok(v2_json(200, &BatchCreateResp { items: out_items }))
}

// ------------------------------------------------------------ POST /mkdir

async fn handle_mkdir(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: MkdirReq = decode_req(&body, &headers, 1 << 20)?;
    validate_name(&req.name)?;

    let (attr, ev) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let parent = resolve_dir_v2(&tx, &req.parent_id)?;
        let parent_wire_id = parent.wire_node_id().to_string();
        let dpath = child_dir_path(&parent.path, &req.name)?;
        let fpath = dpath.trim_end_matches('/');
        if TenantDb::get_node_conn(&tx, &dpath).is_ok()
            || TenantDb::get_node_conn(&tx, fpath).is_ok()
        {
            return Err(V2Err::already_exists());
        }
        let now = now_ns();
        let inode = random_inode();
        let mode = req.mode.map(|m| (m & 0o7777) as i64).unwrap_or(0o755);
        tx.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, mode, mtime_ns, btime_ns, inode)
             VALUES (?1, 'dir', 0, 1, ?2, ?3, ?3, ?4)",
            rusqlite::params![&dpath, mode, now, &inode],
        )
        .map_err(|_| V2Err::already_exists())?;
        let node = TenantDb::get_node_conn(&tx, &dpath).map_err(|_| V2Err::internal())?;
        let attr = build_attr(&tx, &node, false);
        tx.commit().map_err(|_| V2Err::internal())?;
        (
            attr,
            RichEvent {
                path: dpath,
                op: "mkdir".into(),
                actor: actor_of(&headers),
                node_id: Some(inode),
                parent_node_id: Some(parent_wire_id),
                event_meta: EventMeta::src_name(req.name),
            },
        )
    };

    state.hubs.for_tenant(&t.id).publish_rich(ev);
    Ok(v2_json(200, &AttrResp { attr }))
}

// ---------------------------------------------------------- POST /symlink

async fn handle_symlink(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: SymlinkReq = decode_req(&body, &headers, 1 << 20)?;
    validate_name(&req.name)?;
    if req.target.is_empty()
        || req.target.contains('\0')
        || req.target.len() > V2_META_MAX_SYMLINK_TARGET_BYTES
    {
        return Err(V2Err::invalid_arg());
    }

    let (attr, ev) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let parent = resolve_dir_v2(&tx, &req.parent_id)?;
        let parent_wire_id = parent.wire_node_id().to_string();
        let path = child_file_path(&parent.path, &req.name)?;
        let dir_form = format!("{path}/");
        if TenantDb::get_node_conn(&tx, &path).is_ok()
            || TenantDb::get_node_conn(&tx, &dir_form).is_ok()
        {
            return Err(V2Err::already_exists());
        }
        let now = now_ns();
        let inode = random_inode();
        let checksum = hex::encode(Sha256::digest(req.target.as_bytes()));
        tx.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, target, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256)
             VALUES (?1, 'symlink', ?2, 1, ?3, 41471, ?4, ?4, ?5, 'inode/symlink', ?6)",
            rusqlite::params![&path, req.target.len() as i64, &req.target, now, &inode, &checksum],
        )
        .map_err(|_| V2Err::already_exists())?;
        let node = TenantDb::get_node_conn(&tx, &path).map_err(|_| V2Err::internal())?;
        let attr = build_attr(&tx, &node, false);
        tx.commit().map_err(|_| V2Err::internal())?;
        (
            attr,
            RichEvent {
                path,
                op: "symlink".into(),
                actor: actor_of(&headers),
                node_id: Some(inode),
                parent_node_id: Some(parent_wire_id),
                event_meta: EventMeta::src_name(req.name),
            },
        )
    };

    state.hubs.for_tenant(&t.id).publish_rich(ev);
    Ok(v2_json(200, &AttrResp { attr }))
}

// ------------------------------------------------------------- POST /link

async fn handle_link(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: LinkReq = decode_req(&body, &headers, 1 << 20)?;
    validate_name(&req.dst_name)?;

    let actor = actor_of(&headers);
    let (attr, src_ev, dst_ev) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let src = resolve_node_v2(&tx, &req.src_node_id)?;
        if src.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        let dst_parent = resolve_dir_v2(&tx, &req.dst_parent_id)?;
        let dst_parent_wire_id = dst_parent.wire_node_id().to_string();
        let dst_path = child_file_path(&dst_parent.path, &req.dst_name)?;
        let dst_dir_form = format!("{dst_path}/");
        if TenantDb::get_node_conn(&tx, &dst_path).is_ok()
            || TenantDb::get_node_conn(&tx, &dst_dir_form).is_ok()
        {
            return Err(V2Err::already_exists());
        }
        let now = now_ns();
        tx.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, content_layout, alias_of, target, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256, mtime_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            rusqlite::params![
                &dst_path,
                &src.kind,
                src.size,
                src.revision,
                &src.content_layout,
                &src.path,
                &src.symlink_target,
                src.mode,
                now,
                src.btime_ns,
                &src.inode,
                &src.content_type,
                &src.checksum_sha256,
                src.mtime_ms
            ],
        )
        .map_err(|_| V2Err::already_exists())?;
        let attr = build_attr(&tx, &src, false);
        tx.commit().map_err(|_| V2Err::internal())?;
        let src_ev = RichEvent {
            path: src.path.clone(),
            op: "hardlink".into(),
            actor: actor.clone(),
            node_id: Some(src.inode.clone()),
            parent_node_id: None,
            event_meta: None,
        };
        let dst_ev = RichEvent {
            path: dst_path,
            op: "hardlink".into(),
            actor,
            node_id: Some(src.inode),
            parent_node_id: Some(dst_parent_wire_id),
            event_meta: EventMeta::src_name(req.dst_name),
        };
        (attr, src_ev, dst_ev)
    };

    let hub = state.hubs.for_tenant(&t.id);
    hub.publish_rich(src_ev);
    hub.publish_rich(dst_ev);
    Ok(v2_json(200, &AttrResp { attr }))
}

// ---------------------------------------------- promotion staging helpers

#[derive(Clone)]
struct StagedSlice {
    chunk: i64,
    slice: Slice,
}

fn covered_intervals(spans: &[(i64, i64)], keep_len: i64) -> Vec<(i64, i64)> {
    let mut clipped: Vec<(i64, i64)> = spans
        .iter()
        .filter_map(|&(s, e)| {
            let cs = s.max(0);
            let ce = e.min(keep_len);
            if ce > cs {
                Some((cs, ce))
            } else {
                None
            }
        })
        .collect();
    clipped.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::new();
    for (s, e) in clipped {
        if let Some(last) = merged.last_mut()
            && s <= last.1
        {
            if e > last.1 {
                last.1 = e;
            }
        } else {
            merged.push((s, e));
        }
    }
    merged
}

fn is_window_covered(covered: &[(i64, i64)], off: i64, end: i64) -> bool {
    covered.iter().any(|&(cs, ce)| cs <= off && ce >= end)
}

async fn stage_bytes_as_extent_blocks(
    state: &Arc<AppState>,
    t: &TenantDb,
    bytes: &[u8],
    keep_len: i64,
    skip_spans: &[(i64, i64)],
) -> Result<Vec<StagedSlice>, V2Err> {
    if keep_len <= 0 {
        return Ok(Vec::new());
    }
    let covered = covered_intervals(skip_spans, keep_len);
    if covered
        .first()
        .is_some_and(|&(s, e)| s == 0 && e >= keep_len)
    {
        return Ok(Vec::new());
    }
    let keep = (keep_len as usize).min(bytes.len());
    let mut out = Vec::new();
    let mut off: i64 = 0;
    while off < keep as i64 {
        let end = (off + BLOCK_PART_SIZE).min(keep as i64);
        if !is_window_covered(&covered, off, end) {
            let window = &bytes[off as usize..end as usize];
            let sha = hex::encode(Sha256::digest(window));
            let key = block_key(&t.id, &sha);
            if !t.prepare_block_presign(&state.s3, &key) {
                super::s3::put_object(state.s3.clone(), key.clone(), window.to_vec())
                    .await
                    .map_err(|_| V2Err::internal())?;
            }
            out.push(StagedSlice {
                chunk: off / CHUNK_SIZE,
                slice: Slice {
                    off: off % CHUNK_SIZE,
                    key,
                    boff: 0,
                    len: window.len() as i64,
                },
            });
        }
        off = end;
    }
    Ok(out)
}

fn trim_extent_maps(maps: BTreeMap<i64, Vec<Slice>>, new_size: i64) -> BTreeMap<i64, Vec<Slice>> {
    let mut trimmed = BTreeMap::new();
    for (chunk, slices) in maps {
        let chunk_base = chunk * CHUNK_SIZE;
        if chunk_base >= new_size {
            continue;
        }
        let max_in_chunk = (new_size - chunk_base).min(CHUNK_SIZE);
        let mut kept = Vec::new();
        for s in slices {
            if s.off >= max_in_chunk {
                continue;
            }
            let len = s.len.min(max_in_chunk - s.off);
            if len > 0 {
                kept.push(Slice {
                    off: s.off,
                    key: s.key,
                    boff: s.boff,
                    len,
                });
            }
        }
        if !kept.is_empty() {
            trimmed.insert(chunk, kept);
        }
    }
    trimmed
}

fn carve_slices(slices: &[Slice], lo: i64, hi: i64) -> Vec<Slice> {
    if hi <= lo || slices.is_empty() {
        return slices.to_vec();
    }
    let mut out = Vec::with_capacity(slices.len() + 1);
    for s in slices {
        let s_hi = s.off + s.len;
        if s_hi <= lo || s.off >= hi {
            out.push(s.clone());
        } else {
            if s.off < lo {
                out.push(Slice {
                    off: s.off,
                    key: s.key.clone(),
                    boff: s.boff,
                    len: lo - s.off,
                });
            }
            if s_hi > hi {
                out.push(Slice {
                    off: hi,
                    key: s.key.clone(),
                    boff: s.boff + (hi - s.off),
                    len: s_hi - hi,
                });
            }
        }
    }
    out
}

fn apply_slice_overwrite(slices: &mut Vec<Slice>, incoming: Slice) {
    let lo = incoming.off;
    let hi = incoming.off + incoming.len;
    let mut next = carve_slices(slices, lo, hi);
    next.push(incoming);
    next.sort_by_key(|s| s.off);
    *slices = next;
}

fn replace_extent_chunks_and_refs_tx(
    tx: &Connection,
    s3: &super::s3::S3Conn,
    master_path: &str,
    new_maps: &BTreeMap<i64, Vec<Slice>>,
) -> Result<(), V2Err> {
    let mut old_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut old_chunks: Vec<i64> = Vec::new();
    {
        let mut stmt = tx
            .prepare("SELECT chunk, slices FROM extent_chunks WHERE path = ?1")
            .map_err(|_| V2Err::internal())?;
        let rows = stmt
            .query_map([master_path], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|_| V2Err::internal())?;
        for r in rows.flatten() {
            old_chunks.push(r.0);
            if let Ok(slices) = serde_json::from_str::<Vec<Slice>>(&r.1) {
                for sl in slices {
                    *old_counts.entry(sl.key).or_insert(0) += 1;
                }
            }
        }
    }
    let mut new_counts: BTreeMap<String, usize> = BTreeMap::new();
    for slices in new_maps.values() {
        for sl in slices {
            *new_counts.entry(sl.key.clone()).or_insert(0) += 1;
        }
    }
    for key in new_counts.keys() {
        if super::s3::head_object_sync(s3, key).is_none() {
            return Err(V2Err::internal());
        }
    }
    for c in old_chunks {
        TenantDb::set_extent_slices_tx(tx, master_path, c, &[]).map_err(|_| V2Err::internal())?;
    }
    for (c, slices) in new_maps {
        TenantDb::set_extent_slices_tx(tx, master_path, *c, slices)
            .map_err(|_| V2Err::internal())?;
    }
    for (key, &new_n) in &new_counts {
        let old_n = old_counts.get(key).copied().unwrap_or(0);
        for _ in old_n..new_n {
            TenantDb::ref_inc_tx(tx, key, 0).map_err(|_| V2Err::internal())?;
        }
    }
    for (key, &old_n) in &old_counts {
        let new_n = new_counts.get(key).copied().unwrap_or(0);
        for _ in new_n..old_n {
            TenantDb::ref_dec_tx(tx, key).map_err(|_| V2Err::internal())?;
        }
    }
    Ok(())
}

// ---------------------------------------------------------- POST /setattr

async fn handle_setattr(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: SetAttrReq = decode_req(&body, &headers, 1 << 20)?;
    if req.expected_revision < 0 {
        return Err(V2Err::invalid_arg());
    }
    if req.mode.is_none() && req.size.is_none() && req.mtime_ms.is_none() && req.tags.is_none() {
        return Err(V2Err::invalid_arg());
    }
    if req.size.is_some_and(|s| s < 0) {
        return Err(V2Err::invalid_arg());
    }
    validate_mtime_ms(req.mtime_ms)?;
    validate_tags(req.tags.as_ref())?;
    if let Some(sz) = req.size
        && sz > MAX_UPLOAD_BYTES
    {
        return Err(V2Err::payload_too_large());
    }

    let inline_limit = effective_inline_limit(&state);

    // Inspect node to see if we need to stage S3 blocks for db9/s3 -> extent promotion.
    let pre = {
        let conn = t.db.lock().unwrap();
        let node = resolve_node_v2(&conn, &req.node_id)?;
        if req.expected_revision > 0 && node.revision != req.expected_revision {
            return Err(V2Err::revision_conflict());
        }
        if req.size.is_some() {
            if node.is_dir() {
                return Err(V2Err::is_a_directory());
            }
            if node.is_symlink() {
                return Err(V2Err::invalid_arg());
            }
        }
        let storage = TenantDb::storage_type_conn(&conn, &node.path, &node);
        let inline_data = if storage == "db9" {
            Some(TenantDb::inline_data_conn(&conn, &node.path))
        } else {
            None
        };
        let s3_key = if storage == "s3" {
            TenantDb::s3_key_conn(&conn, &node.path)
        } else {
            None
        };
        (node, storage, inline_data, s3_key)
    };

    let (pre_node, pre_storage, pre_inline, pre_s3_key) = pre;
    let needs_db9_promote = pre_storage == "db9"
        && req
            .size
            .is_some_and(|sz| sz != pre_node.size && sz > inline_limit);
    let needs_s3_promote = pre_storage == "s3" && req.size.is_some_and(|sz| sz != pre_node.size);

    let staged_promote: Option<(i64, Vec<StagedSlice>)> = if needs_db9_promote || needs_s3_promote {
        let target_sz = req.size.unwrap();
        let keep_len = pre_node.size.min(target_sz);
        let slices = if keep_len == 0 {
            Vec::new()
        } else if needs_db9_promote {
            let bytes = pre_inline.unwrap_or_default();
            stage_bytes_as_extent_blocks(&state, &t, &bytes, keep_len, &[]).await?
        } else {
            let key = pre_s3_key.ok_or_else(V2Err::internal)?;
            let bytes = super::s3::get_object(state.s3.clone(), key)
                .await
                .map_err(|_| V2Err::internal())?;
            stage_bytes_as_extent_blocks(&state, &t, &bytes, keep_len, &[]).await?
        };
        Some((pre_node.revision, slices))
    } else {
        None
    };

    let mut need_gc = false;
    let (attr, ev_path, ev_node_id) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let node = resolve_node_v2(&tx, &req.node_id)?;
        if req.expected_revision > 0 && node.revision != req.expected_revision {
            return Err(V2Err::revision_conflict());
        }
        if req.size.is_some() {
            if node.is_dir() {
                return Err(V2Err::is_a_directory());
            }
            if node.is_symlink() {
                return Err(V2Err::invalid_arg());
            }
        }
        let storage = TenantDb::storage_type_conn(&tx, &node.path, &node);
        let new_mode = match req.mode {
            Some(m) if node.is_symlink() => (0o120000 | (m & 0o7777)) as i64,
            Some(m) => (m & 0o7777) as i64,
            None => node.mode,
        };
        let size_changed = req.size.is_some_and(|sz| sz != node.size);

        if size_changed {
            let target_sz = req.size.unwrap();
            let now_ns_val = now_ns();
            let (new_mtime_ns, new_mtime_ms) = match req.mtime_ms {
                Some(ms) => (mtime_ns_from_ms(ms), Some(ms)),
                None => (now_ns_val, None),
            };
            match storage {
                "db9" if target_sz <= inline_limit => {
                    let mut bytes = TenantDb::inline_data_conn(&tx, &node.path);
                    bytes.resize(target_sz as usize, 0);
                    let checksum = hex::encode(Sha256::digest(&bytes));
                    tx.execute(
                        "UPDATE file_nodes SET size=?1, revision=revision+1, data=?2, checksum_sha256=?3, mode=?4, mtime_ns=?5, mtime_ms=?6 WHERE path=?7",
                        rusqlite::params![target_sz, Some(bytes), checksum, new_mode, new_mtime_ns, new_mtime_ms, &node.path],
                    )
                    .map_err(|_| V2Err::internal())?;
                }
                "db9" | "s3" => {
                    let Some((staged_rev, staged_slices)) = staged_promote.as_ref() else {
                        return Err(V2Err::revision_conflict());
                    };
                    if *staged_rev != node.revision {
                        return Err(V2Err::revision_conflict());
                    }
                    let mut maps: BTreeMap<i64, Vec<Slice>> = BTreeMap::new();
                    for ss in staged_slices {
                        maps.entry(ss.chunk).or_default().push(ss.slice.clone());
                    }
                    for slices in maps.values_mut() {
                        slices.sort_by_key(|s| s.off);
                    }
                    replace_extent_chunks_and_refs_tx(&tx, &state.s3, &node.path, &maps)?;
                    tx.execute(
                        "UPDATE file_nodes SET size=?1, revision=revision+1, data=NULL, s3_key=NULL, content_layout='extent', checksum_sha256='', mode=?2, mtime_ns=?3, mtime_ms=?4 WHERE path=?5",
                        rusqlite::params![target_sz, new_mode, new_mtime_ns, new_mtime_ms, &node.path],
                    )
                    .map_err(|_| V2Err::internal())?;
                }
                "extent" => {
                    let mut maps: BTreeMap<i64, Vec<Slice>> = BTreeMap::new();
                    {
                        let mut stmt = tx
                            .prepare("SELECT chunk, slices FROM extent_chunks WHERE path = ?1")
                            .map_err(|_| V2Err::internal())?;
                        let rows = stmt
                            .query_map([&node.path], |r| {
                                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                            })
                            .map_err(|_| V2Err::internal())?;
                        for r in rows.flatten() {
                            if let Ok(sl) = serde_json::from_str::<Vec<Slice>>(&r.1) {
                                maps.insert(r.0, sl);
                            }
                        }
                    }
                    let trimmed = trim_extent_maps(maps, target_sz);
                    replace_extent_chunks_and_refs_tx(&tx, &state.s3, &node.path, &trimmed)?;
                    need_gc = true;
                    tx.execute(
                        "UPDATE file_nodes SET size=?1, revision=revision+1, mode=?2, mtime_ns=?3, mtime_ms=?4 WHERE path=?5",
                        rusqlite::params![target_sz, new_mode, new_mtime_ns, new_mtime_ms, &node.path],
                    )
                    .map_err(|_| V2Err::internal())?;
                }
                _ => return Err(V2Err::layout_conflict()),
            }
        } else if req.mode.is_some() || req.mtime_ms.is_some() {
            // Metadata-only setattr MUST preserve content revision.
            let (new_mtime_ns, new_mtime_ms) = match req.mtime_ms {
                Some(ms) => (mtime_ns_from_ms(ms), Some(ms)),
                None => (node.mtime_ns, node.mtime_ms),
            };
            tx.execute(
                "UPDATE file_nodes SET mode=?1, mtime_ns=?2, mtime_ms=?3 WHERE path=?4",
                rusqlite::params![new_mode, new_mtime_ns, new_mtime_ms, &node.path],
            )
            .map_err(|_| V2Err::internal())?;
        }

        if let Some(ref tags) = req.tags {
            tx.execute(
                "UPDATE file_nodes SET tags=?1 WHERE path=?2",
                rusqlite::params![encode_tags(tags), &node.path],
            )
            .map_err(|_| V2Err::internal())?;
        }

        let updated = TenantDb::get_node_conn(&tx, &node.path).map_err(|_| V2Err::internal())?;
        let attr = build_attr(&tx, &updated, req.tags.is_some());
        let ev_path = updated.path.clone();
        let ev_node_id = updated.wire_node_id().to_string();
        tx.commit().map_err(|_| V2Err::internal())?;
        (attr, ev_path, ev_node_id)
    };

    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
        path: ev_path,
        op: "setmeta".into(),
        actor: actor_of(&headers),
        node_id: Some(ev_node_id),
        parent_node_id: None,
        event_meta: None,
    });
    if need_gc {
        super::extent::gc_sweep(state, t).await;
    }

    Ok(v2_json(200, &AttrResp { attr }))
}

// ------------------------------------------------------ POST /alloc-write

fn alloc_fingerprint(
    node_id: &str,
    expected_revision: i64,
    new_size: i64,
    blocks: &[(u32, u32, i64, String)],
) -> String {
    let mut h = Sha256::new();
    h.update(
        format!(
            "v2-alloc:{node_id}:{expected_revision}:{new_size}:{}",
            blocks.len()
        )
        .as_bytes(),
    );
    for (chunk, off, size, sha) in blocks {
        h.update(format!("|{chunk}:{off}:{size}:{sha}").as_bytes());
    }
    format!(
        "v2a:{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(h.finalize())
    )
}

async fn sign_v2_blocks(
    s3_conn: super::s3::S3Conn,
    t: &TenantDb,
    upload_id: String,
    expires_at_secs: i64,
    blocks: Vec<(u32, u32, i64, String)>,
) -> Result<AllocWriteResp, V2Err> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut wire_blocks = Vec::with_capacity(blocks.len());
    for (chunk, off, size, sha) in blocks {
        let bkey = format!("x/{sha}");
        if !seen.insert(sha.clone()) {
            wire_blocks.push(WriteBlockWire {
                chunk,
                off,
                size,
                sha256: sha,
                block_key: bkey,
                skip_upload: true,
                url: String::new(),
                headers: BTreeMap::new(),
            });
            continue;
        }
        let full_key = block_key(&t.id, &sha);
        if t.prepare_block_presign(&s3_conn, &full_key) {
            wire_blocks.push(WriteBlockWire {
                chunk,
                off,
                size,
                sha256: sha,
                block_key: bkey,
                skip_upload: true,
                url: String::new(),
                headers: BTreeMap::new(),
            });
            continue;
        }
        let (url, hdrs) = super::s3::presign_put(s3_conn.clone(), full_key, sha.clone(), size)
            .await
            .map_err(|_| V2Err::internal())?;
        let mut hmap = BTreeMap::new();
        for (k, v) in hdrs {
            hmap.insert(k, v);
        }
        wire_blocks.push(WriteBlockWire {
            chunk,
            off,
            size,
            sha256: sha,
            block_key: bkey,
            skip_upload: false,
            url,
            headers: hmap,
        });
    }
    Ok(AllocWriteResp {
        upload_id,
        expires_at_ms: expires_at_secs * 1000,
        url_expires_at_ms: now_millis() + V2_META_PRESIGN_TTL_SECS * 1000,
        blocks: wire_blocks,
        committed_revision: 0,
    })
}

struct V2UploadMeta {
    upload_id: String,
    mode: String,
    node_id: String,
    expected_revision: i64,
    new_size: i64,
    status: String,
    expires_at: i64,
    alloc_fingerprint: String,
    committed_revision: i64,
    parts_total: i64,
}

fn load_v2_upload_by_id(conn: &Connection, upload_id: &str) -> Option<V2UploadMeta> {
    conn.query_row(
        "SELECT upload_id, mode, node_id, expected_revision, new_size, status, expires_at, alloc_fingerprint, committed_revision, parts_total
         FROM uploads WHERE upload_id = ?1",
        [upload_id],
        |r| {
            Ok(V2UploadMeta {
                upload_id: r.get(0)?,
                mode: r.get(1)?,
                node_id: r.get(2)?,
                expected_revision: r.get(3)?,
                new_size: r.get(4)?,
                status: r.get(5)?,
                expires_at: r.get(6)?,
                alloc_fingerprint: r.get(7)?,
                committed_revision: r.get(8)?,
                parts_total: r.get(9)?,
            })
        },
    )
    .ok()
}

fn load_v2_upload_by_idem(conn: &Connection, idem: &str) -> Option<V2UploadMeta> {
    conn.query_row(
        "SELECT upload_id, mode, node_id, expected_revision, new_size, status, expires_at, alloc_fingerprint, committed_revision, parts_total
         FROM uploads WHERE idempotency_key = ?1 LIMIT 1",
        [idem],
        |r| {
            Ok(V2UploadMeta {
                upload_id: r.get(0)?,
                mode: r.get(1)?,
                node_id: r.get(2)?,
                expected_revision: r.get(3)?,
                new_size: r.get(4)?,
                status: r.get(5)?,
                expires_at: r.get(6)?,
                alloc_fingerprint: r.get(7)?,
                committed_revision: r.get(8)?,
                parts_total: r.get(9)?,
            })
        },
    )
    .ok()
}

async fn handle_alloc_write(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: AllocWriteReq = decode_req(&body, &headers, 4 << 20)?;
    if req.new_size < 0 || req.expected_revision <= 0 || req.idempotency_key.len() > 255 {
        return Err(V2Err::invalid_arg());
    }
    if req.blocks.len() > V2_META_MAX_COMMIT_WRITES {
        return Err(V2Err::payload_too_large());
    }

    let mut norm_blocks = Vec::with_capacity(req.blocks.len());
    let mut distinct_sizes: HashMap<String, i64> = HashMap::new();
    for b in &req.blocks {
        let sha = b.sha256.to_ascii_lowercase();
        if !is_valid_sha256_hex(&sha) || b.size < 1 || b.size > BLOCK_PART_SIZE {
            return Err(V2Err::invalid_arg());
        }
        let in_chunk_end = (b.off as i64).checked_add(b.size).ok_or_else(V2Err::invalid_arg)?;
        if in_chunk_end > CHUNK_SIZE {
            return Err(V2Err::invalid_arg());
        }
        let file_end = (b.chunk as i64)
            .checked_mul(CHUNK_SIZE)
            .and_then(|base| base.checked_add(in_chunk_end))
            .ok_or_else(V2Err::invalid_arg)?;
        if file_end > req.new_size {
            return Err(V2Err::invalid_arg());
        }
        if let Some(&prev) = distinct_sizes.get(&sha)
            && prev != b.size
        {
            return Err(V2Err::invalid_arg());
        }
        distinct_sizes.insert(sha.clone(), b.size);
        norm_blocks.push((b.chunk, b.off, b.size, sha));
    }
    let total_distinct: i64 = distinct_sizes.values().sum();
    if total_distinct > req.new_size {
        return Err(V2Err::budget_exceeded());
    }
    if req.new_size > MAX_UPLOAD_BYTES {
        return Err(V2Err::payload_too_large());
    }

    let fp = alloc_fingerprint(&req.node_id, req.expected_revision, req.new_size, &norm_blocks);

    enum AllocOutcome {
        CommittedReplay(AllocWriteResp),
        Sign {
            upload_id: String,
            expires_at: i64,
        },
    }

    let outcome = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let node = resolve_node_v2(&tx, &req.node_id)?;
        if node.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if node.is_symlink() {
            return Err(V2Err::layout_conflict());
        }

        if !req.idempotency_key.is_empty()
            && let Some(u) = load_v2_upload_by_idem(&tx, &req.idempotency_key)
        {
            if u.mode != "v2_meta"
                || u.node_id != req.node_id
                || u.new_size != req.new_size
                || u.expected_revision != req.expected_revision
                || u.parts_total != norm_blocks.len() as i64
                || (!u.alloc_fingerprint.is_empty() && u.alloc_fingerprint != fp)
            {
                return Err(V2Err::idempotency_conflict());
            }
            if u.status == "completed" && u.committed_revision > 0 {
                AllocOutcome::CommittedReplay(AllocWriteResp {
                    upload_id: u.upload_id,
                    expires_at_ms: u.expires_at * 1000,
                    url_expires_at_ms: 0,
                    blocks: Vec::new(),
                    committed_revision: u.committed_revision,
                })
            } else if u.status != "active" || now_secs() > u.expires_at {
                return Err(V2Err::upload_expired());
            } else if node.revision != req.expected_revision {
                return Err(V2Err::revision_conflict());
            } else {
                AllocOutcome::Sign {
                    upload_id: u.upload_id,
                    expires_at: u.expires_at,
                }
            }
        } else {
            if node.revision != req.expected_revision {
                return Err(V2Err::revision_conflict());
            }
            let now = now_secs();
            let expires_at = now + V2_META_UPLOAD_TTL_SECS;
            let upload_id = random_hex(12);
            tx.execute(
                "INSERT INTO uploads (upload_id, mode, path, total_size, part_size, expected_revision, layout, new_size, status, created_at, expires_at, part_checksums, node_id, idempotency_key, alloc_fingerprint, committed_revision, parts_total)
                 VALUES (?1, 'v2_meta', ?2, ?3, ?4, ?5, 'extent', ?3, 'active', ?6, ?7, '', ?8, ?9, ?10, 0, ?11)",
                rusqlite::params![
                    &upload_id,
                    &node.path,
                    req.new_size,
                    BLOCK_PART_SIZE,
                    req.expected_revision,
                    now,
                    expires_at,
                    &req.node_id,
                    &req.idempotency_key,
                    &fp,
                    norm_blocks.len() as i64
                ],
            )
            .map_err(|_| V2Err::internal())?;
            for (sha, sz) in &distinct_sizes {
                tx.execute(
                    "INSERT OR REPLACE INTO upload_authorized_blocks (upload_id, block_sha, size) VALUES (?1, ?2, ?3)",
                    rusqlite::params![&upload_id, sha, *sz],
                )
                .map_err(|_| V2Err::internal())?;
            }
            tx.commit().map_err(|_| V2Err::internal())?;
            AllocOutcome::Sign {
                upload_id,
                expires_at,
            }
        }
    };

    match outcome {
        AllocOutcome::CommittedReplay(resp) => Ok(v2_json(200, &resp)),
        AllocOutcome::Sign {
            upload_id,
            expires_at,
        } => {
            let s3_conn = state.s3_for(&headers);
            let resp = sign_v2_blocks(s3_conn, &t, upload_id, expires_at, norm_blocks).await?;
            Ok(v2_json(200, &resp))
        }
    }
}

// ---------------------------------------------- POST /alloc-write/refresh

async fn handle_alloc_write_refresh(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: AllocWriteRefreshReq = decode_req(&body, &headers, 4 << 20)?;
    if req.blocks.len() > V2_META_MAX_COMMIT_WRITES {
        return Err(V2Err::payload_too_large());
    }
    let mut digests = Vec::with_capacity(req.blocks.len());
    for b in &req.blocks {
        let sha = b.sha256.to_ascii_lowercase();
        if !is_valid_sha256_hex(&sha) {
            return Err(V2Err::invalid_arg());
        }
        digests.push(sha);
    }

    let (expires_at, resolved_blocks) = {
        let conn = t.db.lock().unwrap();
        let node = resolve_node_v2(&conn, &req.node_id)?;
        if node.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if node.is_symlink() {
            return Err(V2Err::layout_conflict());
        }
        let u = load_v2_upload_by_id(&conn, &req.upload_id).ok_or_else(V2Err::not_found)?;
        if u.mode != "v2_meta" || u.node_id != req.node_id {
            return Err(V2Err::not_found());
        }
        if u.status != "active" || now_secs() > u.expires_at {
            return Err(V2Err::upload_expired());
        }
        let mut out = Vec::with_capacity(digests.len());
        for sha in digests {
            let sz: i64 = conn
                .query_row(
                    "SELECT size FROM upload_authorized_blocks WHERE upload_id = ?1 AND block_sha = ?2",
                    rusqlite::params![&req.upload_id, &sha],
                    |r| r.get(0),
                )
                .map_err(|_| V2Err::budget_exceeded())?;
            out.push((0u32, 0u32, sz, sha));
        }
        (u.expires_at, out)
    };

    let s3_conn = state.s3_for(&headers);
    let resp = sign_v2_blocks(s3_conn, &t, req.upload_id, expires_at, resolved_blocks).await?;
    Ok(v2_json(200, &resp))
}

// ----------------------------------------------------- POST /commit-write

async fn handle_commit_write(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: CommitWriteReq = decode_req(&body, &headers, 16 << 20)?;
    validate_mtime_ms(req.mtime_ms)?;
    let inline_data = decode_b64(&req.inline_data_base64)?;
    if req.slices.len() > V2_META_MAX_COMMIT_WRITES {
        return Err(V2Err::payload_too_large());
    }
    if req.mode == "patch_extent" && (!inline_data.is_empty() || req.inline_offset != 0)
        || req.mode != "patch_extent"
            && (req.new_size != 0 || !req.upload_id.is_empty() || !req.slices.is_empty())
    {
        return Err(V2Err::invalid_arg());
    }

    match req.mode.as_str() {
        "replace_inline" | "patch_inline" => {
            commit_inline(state, t, headers, req, inline_data).await
        }
        "patch_extent" => commit_patch_extent(state, t, headers, req).await,
        _ => Err(V2Err::invalid_arg()),
    }
}

async fn commit_inline(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    req: CommitWriteReq,
    inline_data: Vec<u8>,
) -> Result<Response, V2Err> {
    if req.expected_revision <= 0
        || req.inline_offset < 0
        || (req.mode == "replace_inline" && req.inline_offset != 0)
    {
        return Err(V2Err::invalid_arg());
    }
    let inline_limit = effective_inline_limit(&state);
    if (inline_data.len() as i64) > inline_limit {
        return Err(V2Err::payload_too_large());
    }
    if req.inline_offset > inline_limit - (inline_data.len() as i64) {
        return Err(V2Err::layout_conflict());
    }

    let (attr, ev_path) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let node = resolve_node_v2(&tx, &req.node_id)?;
        if node.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if node.is_symlink() {
            return Err(V2Err::invalid_arg());
        }
        if node.revision != req.expected_revision {
            return Err(V2Err::revision_conflict());
        }
        let storage = TenantDb::storage_type_conn(&tx, &node.path, &node);
        let new_bytes = match (req.mode.as_str(), storage) {
            ("replace_inline", "db9" | "s3") => inline_data,
            ("patch_inline", "db9") => {
                let end = req
                    .inline_offset
                    .checked_add(inline_data.len() as i64)
                    .ok_or_else(V2Err::layout_conflict)?;
                let new_size = node.size.max(end);
                if new_size > inline_limit {
                    return Err(V2Err::layout_conflict());
                }
                let old = TenantDb::inline_data_conn(&tx, &node.path);
                let mut buf = vec![0u8; new_size as usize];
                let copy_old = old.len().min(buf.len());
                buf[..copy_old].copy_from_slice(&old[..copy_old]);
                let off = req.inline_offset as usize;
                buf[off..off + inline_data.len()].copy_from_slice(&inline_data);
                buf
            }
            _ => return Err(V2Err::layout_conflict()),
        };

        let checksum = hex::encode(Sha256::digest(&new_bytes));
        let (new_mtime_ns, new_mtime_ms) = match req.mtime_ms {
            Some(ms) => (mtime_ns_from_ms(ms), Some(ms)),
            None => (now_ns(), None),
        };
        let new_rev = node.revision + 1;
        tx.execute(
            "UPDATE file_nodes SET size=?1, revision=?2, data=?3, s3_key=NULL, content_layout='single', checksum_sha256=?4, mtime_ns=?5, mtime_ms=?6 WHERE path=?7",
            rusqlite::params![
                new_bytes.len() as i64,
                new_rev,
                Some(new_bytes),
                checksum,
                new_mtime_ns,
                new_mtime_ms,
                &node.path
            ],
        )
        .map_err(|_| V2Err::internal())?;
        let updated = TenantDb::get_node_conn(&tx, &node.path).map_err(|_| V2Err::internal())?;
        let attr = build_attr(&tx, &updated, false);
        let ev_path = updated.path.clone();
        tx.commit().map_err(|_| V2Err::internal())?;
        (attr, ev_path)
    };

    state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
        path: ev_path,
        op: "write".into(),
        actor: actor_of(&headers),
        node_id: Some(attr.node_id.clone()),
        parent_node_id: None,
        event_meta: None,
    });

    Ok(v2_json(
        200,
        &CommitWriteResp {
            committed_revision: attr.revision,
            file_id: attr.node_id.clone(),
            attr: Some(attr),
        },
    ))
}

async fn commit_patch_extent(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    req: CommitWriteReq,
) -> Result<Response, V2Err> {
    // Step 1: check upload and idempotent post-commit recovery.
    let pre_info = {
        let conn = t.db.lock().unwrap();
        if req.upload_id.is_empty() {
            let node = resolve_node_v2(&conn, &req.node_id)?;
            if node.is_dir() {
                return Err(V2Err::is_a_directory());
            }
            if node.is_symlink() {
                return Err(V2Err::layout_conflict());
            }
            return Err(V2Err::invalid_arg());
        }
        let u = load_v2_upload_by_id(&conn, &req.upload_id).ok_or_else(V2Err::not_found)?;
        if u.mode != "v2_meta" || u.node_id != req.node_id {
            return Err(V2Err::not_found());
        }
        if u.status == "completed" && u.committed_revision > 0 {
            let attr = match TenantDb::resolve_inode_conn(&conn, &req.node_id) {
                Ok(n) if n.revision == u.committed_revision => Some(build_attr(&conn, &n, false)),
                _ => None,
            };
            return Ok(v2_json(
                200,
                &CommitWriteResp {
                    attr,
                    committed_revision: u.committed_revision,
                    file_id: req.node_id,
                },
            ));
        }

        let node = resolve_node_v2(&conn, &req.node_id)?;
        if node.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if node.is_symlink() {
            return Err(V2Err::layout_conflict());
        }
        if u.status != "active" || now_secs() > u.expires_at {
            return Err(V2Err::upload_expired());
        }
        if req.expected_revision <= 0
            || u.expected_revision != req.expected_revision
            || node.revision != req.expected_revision
        {
            return Err(V2Err::revision_conflict());
        }
        if req.new_size != u.new_size {
            return Err(V2Err::invalid_arg());
        }
        let storage = TenantDb::storage_type_conn(&conn, &node.path, &node);
        let inline_data = if storage == "db9" {
            Some(TenantDb::inline_data_conn(&conn, &node.path))
        } else {
            None
        };
        let s3_key = if storage == "s3" {
            TenantDb::s3_key_conn(&conn, &node.path)
        } else {
            None
        };
        (node, storage, inline_data, s3_key)
    };

    // Step 2: validate slices & check block authorization.
    struct ParsedSlice {
        chunk: i64,
        off: i64,
        len: i64,
        boff: i64,
        sha: String,
    }
    let mut parsed_slices = Vec::with_capacity(req.slices.len());
    let mut block_sizes: HashMap<String, i64> = HashMap::new();
    let mut skip_spans: Vec<(i64, i64)> = Vec::with_capacity(req.slices.len());
    for sl in &req.slices {
        let sha = sl
            .block_key
            .strip_prefix("x/")
            .unwrap_or(&sl.block_key)
            .to_ascii_lowercase();
        if !is_valid_sha256_hex(&sha)
            || sl.len == 0
            || sl.block_size <= 0
            || sl.block_size > BLOCK_PART_SIZE
            || (sl.boff as i64) + (sl.len as i64) > sl.block_size
        {
            return Err(V2Err::invalid_arg());
        }
        let in_chunk_end = (sl.off as i64) + (sl.len as i64);
        if in_chunk_end > CHUNK_SIZE {
            return Err(V2Err::invalid_arg());
        }
        let file_start = (sl.chunk as i64) * CHUNK_SIZE + (sl.off as i64);
        let file_end = file_start + (sl.len as i64);
        if file_end > req.new_size {
            return Err(V2Err::invalid_arg());
        }
        if let Some(&prev) = block_sizes.get(&sha)
            && prev != sl.block_size
        {
            return Err(V2Err::invalid_arg());
        }
        block_sizes.insert(sha.clone(), sl.block_size);
        skip_spans.push((file_start, file_end));
        parsed_slices.push(ParsedSlice {
            chunk: sl.chunk as i64,
            off: sl.off as i64,
            len: sl.len as i64,
            boff: sl.boff as i64,
            sha,
        });
    }

    {
        let conn = t.db.lock().unwrap();
        for (sha, &want_sz) in &block_sizes {
            let full_key = block_key(&t.id, sha);
            let live_ref: i64 = conn
                .query_row(
                    "SELECT refs FROM extent_block_refs WHERE block_key = ?1",
                    [&full_key],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            if live_ref > 0 {
                continue;
            }
            let auth_sz: i64 = conn
                .query_row(
                    "SELECT size FROM upload_authorized_blocks WHERE upload_id = ?1 AND block_sha = ?2",
                    rusqlite::params![&req.upload_id, sha],
                    |r| r.get(0),
                )
                .map_err(|_| V2Err::access_denied())?;
            if auth_sz != want_sz {
                return Err(V2Err::access_denied());
            }
        }
    }

    // Step 3: verify every block in S3 (presence, exact size, exact SHA-256).
    for (sha, &want_sz) in &block_sizes {
        let actual = super::extent::verify_block(state.clone(), t.id.clone(), sha.clone())
            .await
            .map_err(|_| V2Err::invalid_arg())?;
        if actual != want_sz {
            return Err(V2Err::invalid_arg());
        }
    }

    // Step 4: if db9/single or s3/single, stage uncovered existing prefix bytes into extent blocks.
    let (pre_node, pre_storage, pre_inline, pre_s3_key) = pre_info;
    let staged_prefix: Vec<StagedSlice> = if pre_storage == "db9" || pre_storage == "s3" {
        let keep_len = pre_node.size.min(req.new_size);
        if keep_len == 0 {
            Vec::new()
        } else {
            let covered = covered_intervals(&skip_spans, keep_len);
            if covered
                .first()
                .is_some_and(|&(s, e)| s == 0 && e >= keep_len)
            {
                Vec::new()
            } else if pre_storage == "db9" {
                let bytes = pre_inline.unwrap_or_default();
                stage_bytes_as_extent_blocks(&state, &t, &bytes, keep_len, &skip_spans).await?
            } else {
                let key = pre_s3_key.ok_or_else(V2Err::internal)?;
                let bytes = super::s3::get_object(state.s3.clone(), key)
                    .await
                    .map_err(|_| V2Err::internal())?;
                stage_bytes_as_extent_blocks(&state, &t, &bytes, keep_len, &skip_spans).await?
            }
        }
    } else {
        Vec::new()
    };

    // Step 5: atomically commit in SQLite.
    let (resp, ev_opt) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let u = load_v2_upload_by_id(&tx, &req.upload_id).ok_or_else(V2Err::not_found)?;
        if u.status == "completed" && u.committed_revision > 0 {
            let attr = match TenantDb::resolve_inode_conn(&tx, &req.node_id) {
                Ok(n) if n.revision == u.committed_revision => Some(build_attr(&tx, &n, false)),
                _ => None,
            };
            (
                CommitWriteResp {
                    attr,
                    committed_revision: u.committed_revision,
                    file_id: req.node_id.clone(),
                },
                None,
            )
        } else {
            if u.status != "active" || now_secs() > u.expires_at {
                return Err(V2Err::upload_expired());
            }
            let node = resolve_node_v2(&tx, &req.node_id)?;
            if node.revision != req.expected_revision {
                return Err(V2Err::revision_conflict());
            }
            let cur_storage = TenantDb::storage_type_conn(&tx, &node.path, &node);
            let mut maps: BTreeMap<i64, Vec<Slice>> = if cur_storage == "extent" {
                let mut m = BTreeMap::new();
                let mut stmt = tx
                    .prepare("SELECT chunk, slices FROM extent_chunks WHERE path = ?1")
                    .map_err(|_| V2Err::internal())?;
                let rows = stmt
                    .query_map([&node.path], |r| {
                        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                    })
                    .map_err(|_| V2Err::internal())?;
                for r in rows.flatten() {
                    if let Ok(sl) = serde_json::from_str::<Vec<Slice>>(&r.1) {
                        m.insert(r.0, sl);
                    }
                }
                m
            } else {
                let mut m: BTreeMap<i64, Vec<Slice>> = BTreeMap::new();
                for ss in &staged_prefix {
                    m.entry(ss.chunk).or_default().push(ss.slice.clone());
                }
                for sl in m.values_mut() {
                    sl.sort_by_key(|s| s.off);
                }
                m
            };

            maps = trim_extent_maps(maps, req.new_size);
            for sl in &parsed_slices {
                let chunk_slices = maps.entry(sl.chunk).or_default();
                apply_slice_overwrite(
                    chunk_slices,
                    Slice {
                        off: sl.off,
                        key: block_key(&t.id, &sl.sha),
                        boff: sl.boff,
                        len: sl.len,
                    },
                );
            }

            replace_extent_chunks_and_refs_tx(&tx, &state.s3, &node.path, &maps)?;
            let new_rev = node.revision + 1;
            let (new_mtime_ns, new_mtime_ms) = match req.mtime_ms {
                Some(ms) => (mtime_ns_from_ms(ms), Some(ms)),
                None => (now_ns(), None),
            };
            tx.execute(
                "UPDATE file_nodes SET size=?1, revision=?2, data=NULL, s3_key=NULL, content_layout='extent', checksum_sha256='', mtime_ns=?3, mtime_ms=?4 WHERE path=?5",
                rusqlite::params![req.new_size, new_rev, new_mtime_ns, new_mtime_ms, &node.path],
            )
            .map_err(|_| V2Err::internal())?;
            tx.execute(
                "UPDATE uploads SET status='completed', committed_revision=?1 WHERE upload_id=?2",
                rusqlite::params![new_rev, &req.upload_id],
            )
            .map_err(|_| V2Err::internal())?;

            let updated = TenantDb::get_node_conn(&tx, &node.path).map_err(|_| V2Err::internal())?;
            let attr = build_attr(&tx, &updated, false);
            let ev_path = updated.path.clone();
            tx.commit().map_err(|_| V2Err::internal())?;
            (
                CommitWriteResp {
                    committed_revision: new_rev,
                    file_id: req.node_id.clone(),
                    attr: Some(attr),
                },
                Some(RichEvent {
                    path: ev_path,
                    op: "upload_complete".into(),
                    actor: actor_of(&headers),
                    node_id: Some(req.node_id),
                    parent_node_id: None,
                    event_meta: None,
                }),
            )
        }
    };

    if let Some(ev) = ev_opt {
        state.hubs.for_tenant(&t.id).publish_rich(ev);
        super::extent::gc_sweep(state, t).await;
    }

    Ok(v2_json(200, &resp))
}

// ------------------------------------------------------- POST /copy-range

async fn handle_copy_range(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: CopyRangeReq = decode_req(&body, &headers, 1 << 20)?;
    if req.src_node_id.is_empty()
        || req.dst_node_id.is_empty()
        || req.src_offset < 0
        || req.dst_offset < 0
        || req.length < 0
        || req.expected_dst_revision < 0
    {
        return Err(V2Err::invalid_arg());
    }

    let inline_limit = effective_inline_limit(&state);

    let pre = {
        let conn = t.db.lock().unwrap();
        let src = resolve_node_v2(&conn, &req.src_node_id)?;
        let dst = if req.dst_node_id == req.src_node_id {
            src.clone()
        } else {
            resolve_node_v2(&conn, &req.dst_node_id)?
        };
        if src.is_dir() || dst.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if src.is_symlink() || dst.is_symlink() {
            return Err(V2Err::invalid_arg());
        }
        if req.expected_dst_revision > 0 && dst.revision != req.expected_dst_revision {
            return Err(V2Err::revision_conflict());
        }
        let src_storage = TenantDb::storage_type_conn(&conn, &src.path, &src);
        let dst_storage = TenantDb::storage_type_conn(&conn, &dst.path, &dst);
        let dst_inline = if dst_storage == "db9" {
            Some(TenantDb::inline_data_conn(&conn, &dst.path))
        } else {
            None
        };
        let dst_s3 = if dst_storage == "s3" {
            TenantDb::s3_key_conn(&conn, &dst.path)
        } else {
            None
        };
        (src, dst, src_storage, dst_storage, dst_inline, dst_s3)
    };

    let (pre_src, pre_dst, src_storage, dst_storage, pre_dst_inline, pre_dst_s3) = pre;
    let effective_len = if req.length > 0 && req.src_offset < pre_src.size {
        req.length.min(pre_src.size - req.src_offset)
    } else {
        0
    };

    // Case 4: unsupported layout combos -> 409 LAYOUT_CONFLICT (use_client_copy)
    let is_extent_to_any =
        src_storage == "extent" && matches!(dst_storage, "extent" | "db9" | "s3");
    let is_db9_to_db9 = src_storage == "db9" && dst_storage == "db9";
    if !is_extent_to_any && !is_db9_to_db9 {
        return Err(V2Err::copy_range_layout_conflict());
    }

    // Zero-byte copy: no revision bump, no mutation, no SSE event.
    if effective_len == 0 {
        let conn = t.db.lock().unwrap();
        let dst = resolve_node_v2(&conn, &req.dst_node_id)?;
        if req.expected_dst_revision > 0 && dst.revision != req.expected_dst_revision {
            return Err(V2Err::revision_conflict());
        }
        let dst_attr = build_attr(&conn, &dst, false);
        let event_seq = state.hubs.for_tenant(&t.id).head() as i64;
        return Ok(v2_json(
            200,
            &CopyRangeResp {
                copied_bytes: 0,
                dst_attr,
                event_seq,
            },
        ));
    }

    let dst_end = req
        .dst_offset
        .checked_add(effective_len)
        .ok_or_else(V2Err::invalid_arg)?;
    let new_dst_size = pre_dst.size.max(dst_end);
    if new_dst_size > MAX_UPLOAD_BYTES {
        return Err(V2Err::payload_too_large());
    }

    // Case 3: db9 -> db9 in-DB byte splice.
    if is_db9_to_db9 {
        if new_dst_size > inline_limit {
            return Err(V2Err::copy_range_layout_conflict());
        }
        let (dst_attr, dst_path) = {
            let conn = t.db.lock().unwrap();
            let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
            let src = resolve_node_v2(&tx, &req.src_node_id)?;
            let dst = if req.dst_node_id == req.src_node_id {
                src.clone()
            } else {
                resolve_node_v2(&tx, &req.dst_node_id)?
            };
            if req.expected_dst_revision > 0 && dst.revision != req.expected_dst_revision {
                return Err(V2Err::revision_conflict());
            }
            if TenantDb::storage_type_conn(&tx, &src.path, &src) != "db9"
                || TenantDb::storage_type_conn(&tx, &dst.path, &dst) != "db9"
            {
                return Err(V2Err::copy_range_layout_conflict());
            }
            let eff = if req.src_offset < src.size {
                req.length.min(src.size - req.src_offset)
            } else {
                0
            };
            let src_bytes = TenantDb::inline_data_conn(&tx, &src.path);
            let s0 = (req.src_offset as usize).min(src_bytes.len());
            let s1 = ((req.src_offset + eff) as usize).min(src_bytes.len());
            let piece = src_bytes[s0..s1].to_vec();

            let dst_bytes = TenantDb::inline_data_conn(&tx, &dst.path);
            let final_size = dst.size.max(req.dst_offset + piece.len() as i64);
            if final_size > inline_limit {
                return Err(V2Err::copy_range_layout_conflict());
            }
            let mut buf = vec![0u8; final_size as usize];
            let cpy = dst_bytes.len().min(buf.len());
            buf[..cpy].copy_from_slice(&dst_bytes[..cpy]);
            let d0 = req.dst_offset as usize;
            buf[d0..d0 + piece.len()].copy_from_slice(&piece);

            let checksum = hex::encode(Sha256::digest(&buf));
            let now = now_ns();
            tx.execute(
                "UPDATE file_nodes SET size=?1, revision=revision+1, data=?2, checksum_sha256=?3, mtime_ns=?4, mtime_ms=NULL WHERE path=?5",
                rusqlite::params![final_size, Some(buf), checksum, now, &dst.path],
            )
            .map_err(|_| V2Err::internal())?;
            let updated = TenantDb::get_node_conn(&tx, &dst.path).map_err(|_| V2Err::internal())?;
            let dst_attr = build_attr(&tx, &updated, false);
            let dst_path = updated.path.clone();
            tx.commit().map_err(|_| V2Err::internal())?;
            (dst_attr, dst_path)
        };
        let event_seq = state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
            path: dst_path,
            op: "write".into(),
            actor: actor_of(&headers),
            node_id: Some(dst_attr.node_id.clone()),
            parent_node_id: None,
            event_meta: None,
        }) as i64;
        return Ok(v2_json(
            200,
            &CopyRangeResp {
                copied_bytes: effective_len,
                dst_attr,
                event_seq,
            },
        ));
    }

    // Cases 1 & 2: extent -> extent, or extent -> promotable db9/s3.
    let staged_dst_promote: Option<(i64, Vec<StagedSlice>)> = if dst_storage != "extent" {
        let slices = if pre_dst.size <= 0
            || (req.dst_offset == 0 && effective_len >= pre_dst.size)
        {
            Vec::new()
        } else {
            let skip = vec![(req.dst_offset, dst_end.min(pre_dst.size))];
            if dst_storage == "db9" {
                let bytes = pre_dst_inline.unwrap_or_default();
                stage_bytes_as_extent_blocks(&state, &t, &bytes, pre_dst.size, &skip).await?
            } else {
                let key = pre_dst_s3.ok_or_else(V2Err::internal)?;
                let bytes = super::s3::get_object(state.s3.clone(), key)
                    .await
                    .map_err(|_| V2Err::internal())?;
                stage_bytes_as_extent_blocks(&state, &t, &bytes, pre_dst.size, &skip).await?
            }
        };
        Some((pre_dst.revision, slices))
    } else {
        None
    };

    let (copied_bytes, dst_attr, dst_path) = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let src = resolve_node_v2(&tx, &req.src_node_id)?;
        let dst = if req.dst_node_id == req.src_node_id {
            src.clone()
        } else {
            resolve_node_v2(&tx, &req.dst_node_id)?
        };
        if req.expected_dst_revision > 0 && dst.revision != req.expected_dst_revision {
            return Err(V2Err::revision_conflict());
        }
        if TenantDb::storage_type_conn(&tx, &src.path, &src) != "extent" {
            return Err(V2Err::copy_range_layout_conflict());
        }
        let cur_dst_storage = TenantDb::storage_type_conn(&tx, &dst.path, &dst);
        let eff = if req.src_offset < src.size {
            req.length.min(src.size - req.src_offset)
        } else {
            0
        };
        if eff == 0 {
            let dst_attr = build_attr(&tx, &dst, false);
            let event_seq = state.hubs.for_tenant(&t.id).head() as i64;
            return Ok(v2_json(
                200,
                &CopyRangeResp {
                    copied_bytes: 0,
                    dst_attr,
                    event_seq,
                },
            ));
        }
        let src_end = req.src_offset + eff;
        let dst_end = req.dst_offset + eff;
        let final_dst_size = dst.size.max(dst_end);

        // Snapshot all visible src spans over [src_offset, src_end) BEFORE modifying dst
        // (naturally makes overlapping self-copy exact).
        let src_first_chunk = req.src_offset / CHUNK_SIZE;
        let src_last_chunk = (src_end - 1) / CHUNK_SIZE;
        struct ResolvedSpan {
            file_off: i64,
            key: String,
            boff: i64,
            len: i64,
        }
        let mut src_spans: Vec<ResolvedSpan> = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT chunk, slices FROM extent_chunks
                     WHERE path = ?1 AND chunk BETWEEN ?2 AND ?3 ORDER BY chunk ASC",
                )
                .map_err(|_| V2Err::internal())?;
            let rows = stmt
                .query_map(
                    rusqlite::params![&src.path, src_first_chunk, src_last_chunk],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
                )
                .map_err(|_| V2Err::internal())?;
            for r in rows.flatten() {
                let chunk_base = r.0 * CHUNK_SIZE;
                if let Ok(slices) = serde_json::from_str::<Vec<Slice>>(&r.1) {
                    for sl in slices {
                        let sl_start = chunk_base + sl.off;
                        let sl_end = sl_start + sl.len;
                        let clip_s = sl_start.max(req.src_offset);
                        let clip_e = sl_end.min(src_end);
                        if clip_e > clip_s {
                            src_spans.push(ResolvedSpan {
                                file_off: clip_s,
                                key: sl.key,
                                boff: sl.boff + (clip_s - sl_start),
                                len: clip_e - clip_s,
                            });
                        }
                    }
                }
            }
        }

        // Project src_spans into dst chunk coordinates.
        let mut inserted: BTreeMap<i64, Vec<Slice>> = BTreeMap::new();
        for sp in src_spans {
            let mut dpos = req.dst_offset + (sp.file_off - req.src_offset);
            let mut boff = sp.boff;
            let mut rem = sp.len;
            while rem > 0 {
                let ch = dpos / CHUNK_SIZE;
                let coff = dpos % CHUNK_SIZE;
                let take = rem.min(CHUNK_SIZE - coff);
                inserted.entry(ch).or_default().push(Slice {
                    off: coff,
                    key: sp.key.clone(),
                    boff,
                    len: take,
                });
                dpos += take;
                boff += take;
                rem -= take;
            }
        }

        // Load dst's full extent map (or promoted base map).
        let mut dst_maps: BTreeMap<i64, Vec<Slice>> = if cur_dst_storage == "extent" {
            let mut m = BTreeMap::new();
            let mut stmt = tx
                .prepare("SELECT chunk, slices FROM extent_chunks WHERE path = ?1")
                .map_err(|_| V2Err::internal())?;
            let rows = stmt
                .query_map([&dst.path], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|_| V2Err::internal())?;
            for r in rows.flatten() {
                if let Ok(sl) = serde_json::from_str::<Vec<Slice>>(&r.1) {
                    m.insert(r.0, sl);
                }
            }
            m
        } else {
            let Some((staged_rev, staged_slices)) = staged_dst_promote.as_ref() else {
                return Err(V2Err::revision_conflict());
            };
            if *staged_rev != dst.revision {
                return Err(V2Err::revision_conflict());
            }
            let mut m: BTreeMap<i64, Vec<Slice>> = BTreeMap::new();
            for ss in staged_slices {
                m.entry(ss.chunk).or_default().push(ss.slice.clone());
            }
            for sl in m.values_mut() {
                sl.sort_by_key(|s| s.off);
            }
            m
        };

        // Carve overwritten destination range [dst_offset, dst_end) across all touched chunks
        // so holes in src clear pre-existing dst data, then insert projected src slices.
        let dst_first_chunk = req.dst_offset / CHUNK_SIZE;
        let dst_last_chunk = (dst_end - 1) / CHUNK_SIZE;
        let mut touched_chunks: BTreeSet<i64> = dst_maps
            .keys()
            .copied()
            .filter(|&c| c >= dst_first_chunk && c <= dst_last_chunk)
            .collect();
        for &c in inserted.keys() {
            touched_chunks.insert(c);
        }
        for ch in touched_chunks {
            let chunk_base = ch * CHUNK_SIZE;
            let ov_lo = req.dst_offset.max(chunk_base) - chunk_base;
            let ov_hi = dst_end.min(chunk_base + CHUNK_SIZE) - chunk_base;
            let existing = dst_maps.remove(&ch).unwrap_or_default();
            let mut next = carve_slices(&existing, ov_lo, ov_hi);
            if let Some(ins) = inserted.remove(&ch) {
                next.extend(ins);
            }
            next.sort_by_key(|s| s.off);
            if !next.is_empty() {
                dst_maps.insert(ch, next);
            }
        }

        replace_extent_chunks_and_refs_tx(&tx, &state.s3, &dst.path, &dst_maps)?;
        let now = now_ns();
        tx.execute(
            "UPDATE file_nodes SET size=?1, revision=revision+1, data=NULL, s3_key=NULL, content_layout='extent', checksum_sha256='', mtime_ns=?2, mtime_ms=NULL WHERE path=?3",
            rusqlite::params![final_dst_size, now, &dst.path],
        )
        .map_err(|_| V2Err::internal())?;
        let updated = TenantDb::get_node_conn(&tx, &dst.path).map_err(|_| V2Err::internal())?;
        let dst_attr = build_attr(&tx, &updated, false);
        let dst_path = updated.path.clone();
        tx.commit().map_err(|_| V2Err::internal())?;
        (eff, dst_attr, dst_path)
    };

    let event_seq = state.hubs.for_tenant(&t.id).publish_rich(RichEvent {
        path: dst_path,
        op: "write".into(),
        actor: actor_of(&headers),
        node_id: Some(dst_attr.node_id.clone()),
        parent_node_id: None,
        event_meta: None,
    }) as i64;
    super::extent::gc_sweep(state, t).await;

    Ok(v2_json(
        200,
        &CopyRangeResp {
            copied_bytes,
            dst_attr,
            event_seq,
        },
    ))
}

// ----------------------------------------------------------- POST /unlink

async fn handle_unlink(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: UnlinkReq = decode_req(&body, &headers, 1 << 20)?;
    validate_name(&req.name)?;

    let ev = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let parent = resolve_dir_v2(&tx, &req.parent_id)?;
        let parent_wire_id = parent.wire_node_id().to_string();
        let path = child_file_path(&parent.path, &req.name)?;
        let dir_form = format!("{path}/");
        if TenantDb::get_node_conn(&tx, &dir_form).is_ok() {
            return Err(V2Err::is_a_directory());
        }
        let child = TenantDb::get_node_conn(&tx, &path).map_err(|_| V2Err::not_found())?;
        if child.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if !req.expected_node_id.is_empty() && child.inode != req.expected_node_id {
            return Err(V2Err::precondition_failed());
        }
        let removed_id = child.inode.clone();
        TenantDb::delete_tree_conn(&tx, &path).map_err(|_| V2Err::internal())?;
        tx.commit().map_err(|_| V2Err::internal())?;
        RichEvent {
            path,
            op: "delete".into(),
            actor: actor_of(&headers),
            node_id: Some(removed_id),
            parent_node_id: Some(parent_wire_id),
            event_meta: EventMeta::src_name(req.name),
        }
    };

    state.hubs.for_tenant(&t.id).publish_rich(ev);
    super::extent::gc_sweep(state, t).await;
    Ok(v2_json(200, &OkResp { ok: true }))
}

// ------------------------------------------------------------ POST /rmdir

async fn handle_rmdir(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: RmdirReq = decode_req(&body, &headers, 1 << 20)?;
    validate_name(&req.name)?;

    let ev = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let parent = resolve_dir_v2(&tx, &req.parent_id)?;
        let parent_wire_id = parent.wire_node_id().to_string();
        let dpath = child_dir_path(&parent.path, &req.name)?;
        let fpath = dpath.trim_end_matches('/');
        if TenantDb::get_node_conn(&tx, fpath).is_ok() {
            return Err(V2Err::not_a_directory());
        }
        let dir_node = TenantDb::get_node_conn(&tx, &dpath).map_err(|_| V2Err::not_found())?;
        if !dir_node.is_dir() {
            return Err(V2Err::not_a_directory());
        }
        if !req.expected_node_id.is_empty() && dir_node.inode != req.expected_node_id {
            return Err(V2Err::precondition_failed());
        }
        let upper = format!("{dpath}\u{10FFFF}");
        let has_child: bool = tx
            .query_row(
                "SELECT 1 FROM file_nodes WHERE path > ?1 AND path < ?2 LIMIT 1",
                rusqlite::params![&dpath, &upper],
                |_| Ok(true),
            )
            .unwrap_or(false);
        if has_child {
            return Err(V2Err::not_empty());
        }
        tx.execute("DELETE FROM file_nodes WHERE path = ?1", [&dpath])
            .map_err(|_| V2Err::internal())?;
        tx.commit().map_err(|_| V2Err::internal())?;
        RichEvent {
            path: dpath,
            op: "delete".into(),
            actor: actor_of(&headers),
            node_id: Some(dir_node.inode),
            parent_node_id: Some(parent_wire_id),
            event_meta: EventMeta::src_name(req.name),
        }
    };

    state.hubs.for_tenant(&t.id).publish_rich(ev);
    Ok(v2_json(200, &OkResp { ok: true }))
}

// ------------------------------------------------------ POST /rename-file

async fn handle_rename_file(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: RenameFileReq = decode_req(&body, &headers, 1 << 20)?;
    let check_dst = !req.expected_dst_node_id.is_empty() || req.expected_dst_revision > 0;
    if req.expected_dst_revision < 0 || (req.noreplace && check_dst) {
        return Err(V2Err::invalid_arg());
    }
    validate_name(&req.src_name)?;
    validate_name(&req.dst_name)?;

    let mut need_gc = false;
    let ev = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let src_parent = resolve_dir_v2(&tx, &req.src_parent_id)?;
        let dst_parent = resolve_dir_v2(&tx, &req.dst_parent_id)?;
        let src_parent_wire_id = src_parent.wire_node_id().to_string();
        let dst_parent_wire_id = dst_parent.wire_node_id().to_string();
        let src_path = child_file_path(&src_parent.path, &req.src_name)?;
        let dst_path = child_file_path(&dst_parent.path, &req.dst_name)?;

        let src_dir_form = format!("{src_path}/");
        if TenantDb::get_node_conn(&tx, &src_dir_form).is_ok() {
            return Err(V2Err::is_a_directory());
        }
        let src = TenantDb::get_node_conn(&tx, &src_path).map_err(|_| V2Err::not_found())?;
        if src.is_dir() {
            return Err(V2Err::is_a_directory());
        }
        if !req.expected_src_node_id.is_empty() && src.inode != req.expected_src_node_id {
            return Err(V2Err::precondition_failed());
        }

        let dst_dir_form = format!("{dst_path}/");
        let dir_clash = TenantDb::get_node_conn(&tx, &dst_dir_form).is_ok();
        let dst_opt = TenantDb::get_node_conn(&tx, &dst_path).ok();

        if req.noreplace && (dst_opt.is_some() || dir_clash) {
            if src_path == dst_path {
                // Same-dentry noreplace is a POSIX no-op.
                return Ok(v2_json(200, &OkResp { ok: true }));
            }
            return Err(V2Err::already_exists());
        }
        if dir_clash || dst_opt.as_ref().is_some_and(|d| d.is_dir()) {
            return Err(V2Err::is_a_directory());
        }
        if check_dst && dst_opt.is_none() {
            return Err(V2Err::precondition_failed());
        }

        let mut replaced_node_id = None;
        if let Some(dst) = dst_opt {
            let dst_master = if let Some(ref mp) = dst.alias_of {
                TenantDb::get_node_conn(&tx, mp).map_err(|_| V2Err::precondition_failed())?
            } else {
                dst.clone()
            };
            if check_dst {
                if !req.expected_dst_node_id.is_empty() && dst.inode != req.expected_dst_node_id {
                    return Err(V2Err::precondition_failed());
                }
                if req.expected_dst_revision > 0 && dst_master.revision != req.expected_dst_revision
                {
                    return Err(V2Err::precondition_failed());
                }
            }
            if src.inode == dst.inode {
                // Same inode (same dentry or hardlink pair): POSIX no-op.
                return Ok(v2_json(200, &OkResp { ok: true }));
            }
            replaced_node_id = Some(dst.inode.clone());
            TenantDb::delete_tree_conn(&tx, &dst_path).map_err(|_| V2Err::internal())?;
            need_gc = true;
        }

        tx.execute(
            "UPDATE file_nodes SET path=?1 WHERE path=?2",
            rusqlite::params![&dst_path, &src_path],
        )
        .map_err(|_| V2Err::internal())?;
        tx.execute(
            "UPDATE file_nodes SET alias_of=?1 WHERE alias_of=?2",
            rusqlite::params![&dst_path, &src_path],
        )
        .map_err(|_| V2Err::internal())?;
        tx.execute(
            "UPDATE extent_chunks SET path=?1 WHERE path=?2",
            rusqlite::params![&dst_path, &src_path],
        )
        .map_err(|_| V2Err::internal())?;
        tx.commit().map_err(|_| V2Err::internal())?;

        RichEvent {
            path: dst_path,
            op: "rename".into(),
            actor: actor_of(&headers),
            node_id: Some(src.inode),
            parent_node_id: Some(src_parent_wire_id),
            event_meta: Some(EventMeta {
                src_name: Some(req.src_name),
                dst_parent_node_id: Some(dst_parent_wire_id),
                dst_name: Some(req.dst_name),
                replaced_node_id,
            }),
        }
    };

    state.hubs.for_tenant(&t.id).publish_rich(ev);
    if need_gc {
        super::extent::gc_sweep(state, t).await;
    }
    Ok(v2_json(200, &OkResp { ok: true }))
}

// ------------------------------------------------------- POST /rename-dir

async fn handle_rename_dir(
    state: Arc<AppState>,
    t: Arc<TenantDb>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, V2Err> {
    let req: RenameDirReq = decode_req(&body, &headers, 1 << 20)?;
    validate_name(&req.src_name)?;
    validate_name(&req.dst_name)?;

    let ev = {
        let conn = t.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(|_| V2Err::internal())?;
        let src_parent = resolve_dir_v2(&tx, &req.src_parent_id)?;
        let dst_parent = resolve_dir_v2(&tx, &req.dst_parent_id)?;
        let src_parent_wire_id = src_parent.wire_node_id().to_string();
        let dst_parent_wire_id = dst_parent.wire_node_id().to_string();
        let src_dir = child_dir_path(&src_parent.path, &req.src_name)?;
        let dst_dir = child_dir_path(&dst_parent.path, &req.dst_name)?;
        let src_file_form = src_dir.trim_end_matches('/');
        let dst_file_form = dst_dir.trim_end_matches('/');

        if TenantDb::get_node_conn(&tx, src_file_form).is_ok() {
            return Err(V2Err::not_a_directory());
        }
        let src = TenantDb::get_node_conn(&tx, &src_dir).map_err(|_| V2Err::not_found())?;
        if !src.is_dir() {
            return Err(V2Err::not_a_directory());
        }
        if !req.expected_src_node_id.is_empty() && src.inode != req.expected_src_node_id {
            return Err(V2Err::precondition_failed());
        }
        if src_dir == dst_dir {
            return Ok(v2_json(200, &OkResp { ok: true }));
        }
        if dst_dir.starts_with(&src_dir) {
            return Err(V2Err::invalid_arg());
        }
        if TenantDb::get_node_conn(&tx, dst_file_form).is_ok() {
            return Err(V2Err::not_a_directory());
        }

        let mut replaced_node_id = None;
        if let Ok(dst) = TenantDb::get_node_conn(&tx, &dst_dir) {
            if !req.replace_empty_dest {
                return Err(V2Err::already_exists());
            }
            let dst_upper = format!("{dst_dir}\u{10FFFF}");
            let has_child: bool = tx
                .query_row(
                    "SELECT 1 FROM file_nodes WHERE path > ?1 AND path < ?2 LIMIT 1",
                    rusqlite::params![&dst_dir, &dst_upper],
                    |_| Ok(true),
                )
                .unwrap_or(false);
            if has_child {
                return Err(V2Err::not_empty());
            }
            replaced_node_id = Some(dst.inode);
            tx.execute("DELETE FROM file_nodes WHERE path = ?1", [&dst_dir])
                .map_err(|_| V2Err::internal())?;
        }

        let src_upper = format!("{src_dir}\u{10FFFF}");
        let moves: Vec<(String, String)> = {
            let mut stmt = tx
                .prepare("SELECT path FROM file_nodes WHERE path = ?1 OR (path > ?1 AND path < ?2)")
                .map_err(|_| V2Err::internal())?;
            let rows = stmt
                .query_map(rusqlite::params![&src_dir, &src_upper], |r| {
                    r.get::<_, String>(0)
                })
                .map_err(|_| V2Err::internal())?;
            rows.flatten()
                .map(|p| {
                    let to = format!("{dst_dir}{}", p.strip_prefix(&src_dir).unwrap_or(""));
                    (p, to)
                })
                .collect()
        };
        for (_, to) in &moves {
            if to.len() > V2_META_MAX_PATH_BYTES {
                return Err(V2Err::name_too_long());
            }
        }
        for (from, to) in &moves {
            tx.execute(
                "UPDATE file_nodes SET path=?1 WHERE path=?2",
                rusqlite::params![to, from],
            )
            .map_err(|_| V2Err::internal())?;
            tx.execute(
                "UPDATE file_nodes SET alias_of=?1 WHERE alias_of=?2",
                rusqlite::params![to, from],
            )
            .map_err(|_| V2Err::internal())?;
            tx.execute(
                "UPDATE extent_chunks SET path=?1 WHERE path=?2",
                rusqlite::params![to, from],
            )
            .map_err(|_| V2Err::internal())?;
        }
        tx.commit().map_err(|_| V2Err::internal())?;

        RichEvent {
            path: dst_dir,
            op: "rename".into(),
            actor: actor_of(&headers),
            node_id: Some(src.inode),
            parent_node_id: Some(src_parent_wire_id),
            event_meta: Some(EventMeta {
                src_name: Some(req.src_name),
                dst_parent_node_id: Some(dst_parent_wire_id),
                dst_name: Some(req.dst_name),
                replaced_node_id,
            }),
        }
    };

    state.hubs.for_tenant(&t.id).publish_rich(ev);
    Ok(v2_json(200, &OkResp { ok: true }))
}
