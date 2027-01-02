// SQLite-backed state for the built-in server:
// - `meta.db` holds active tenants and unauthenticated V1 upload ownership.
// - `tenant-<id>.db` holds `file_nodes`, `extent_chunks`, `extent_block_refs`,
//   `extent_block_gc`, `uploads`, and `upload_parts`.
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;
use sha2::{Digest, Sha256};

pub const INLINE_THRESHOLD: i64 = 50_000;
pub const MAX_UPLOAD_BYTES: i64 = 10 * 1024 * 1024 * 1024;
pub const CHUNK_SIZE: i64 = 64 * 1024 * 1024;
pub const BLOCK_PART_SIZE: i64 = 4 * 1024 * 1024;
pub const GC_GRACE_SECS: i64 = 3600;

pub struct Meta {
    db: Mutex<Connection>,
}

impl Meta {
    pub fn open(dir: &Path) -> rusqlite::Result<Meta> {
        std::fs::create_dir_all(dir).ok();
        let db = Connection::open(dir.join("meta.db"))?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "busy_timeout", 10_000)?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS tenants (
                tenant_id TEXT PRIMARY KEY,
                api_key   TEXT NOT NULL UNIQUE,
                status    TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS upload_owner (
                upload_id TEXT PRIMARY KEY,
                tenant_id TEXT NOT NULL
            );",
        )?;
        Ok(Meta { db: Mutex::new(db) })
    }

    pub fn create_tenant(&self, id: &str, key: &str) -> rusqlite::Result<()> {
        self.db.lock().unwrap().execute(
            "INSERT INTO tenants (tenant_id, api_key, status, created_at) VALUES (?, ?, 'active', ?)",
            rusqlite::params![id, key, now_secs()],
        )?;
        Ok(())
    }

    pub fn delete_tenant(&self, id: &str) -> rusqlite::Result<()> {
        let conn = self.db.lock().unwrap();
        conn.execute("DELETE FROM tenants WHERE tenant_id = ?", [id])?;
        conn.execute("DELETE FROM upload_owner WHERE tenant_id = ?", [id])?;
        Ok(())
    }

    pub fn record_upload_owner(&self, upload_id: &str, tenant_id: &str) {
        let _ = self.db.lock().unwrap().execute(
            "INSERT OR REPLACE INTO upload_owner (upload_id, tenant_id) VALUES (?1, ?2)",
            rusqlite::params![upload_id, tenant_id],
        );
    }

    pub fn drop_upload_owner(&self, upload_id: &str) {
        let _ = self
            .db
            .lock()
            .unwrap()
            .execute("DELETE FROM upload_owner WHERE upload_id = ?1", [upload_id]);
    }

    pub fn upload_owner(&self, upload_id: &str) -> Option<String> {
        self.db
            .lock()
            .unwrap()
            .query_row(
                "SELECT tenant_id FROM upload_owner WHERE upload_id = ?1",
                [upload_id],
                |r| r.get(0),
            )
            .ok()
    }

    pub fn tenant_id_by_key(&self, key: &str) -> Option<String> {
        self.db
            .lock()
            .unwrap()
            .query_row(
                "SELECT tenant_id FROM tenants WHERE api_key = ? AND status = 'active'",
                [key],
                |r| r.get(0),
            )
            .ok()
    }
}

#[derive(Clone, Debug)]
pub struct Node {
    pub path: String,
    pub kind: String, // file | dir | symlink
    pub size: i64,
    pub revision: i64,
    pub mode: i64,
    pub mtime_ns: i64,
    pub btime_ns: i64,
    pub tags: BTreeMap<String, String>,
    pub description: String,
    pub content_layout: String,
    pub alias_of: Option<String>,
    pub symlink_target: Option<String>,
    pub inode: String,
    pub content_type: String,
    pub checksum_sha256: String,
    pub mtime_ms: Option<i64>,
}

impl Node {
    pub fn is_dir(&self) -> bool {
        self.kind == "dir"
    }
    pub fn is_symlink(&self) -> bool {
        self.kind == "symlink"
    }
    pub fn wire_mode(&self) -> i64 {
        if self.is_symlink() {
            0o120000 | (self.mode & 0o777)
        } else {
            self.mode & 0o7777
        }
    }
    pub fn is_extent(&self) -> bool {
        !self.is_dir() && self.content_layout == "extent"
    }
    pub fn wire_layout(&self) -> &'static str {
        if self.is_extent() {
            "extent"
        } else {
            "single"
        }
    }
    pub fn wire_node_id(&self) -> &str {
        if self.path == "/" {
            "root"
        } else {
            &self.inode
        }
    }
    pub fn effective_mtime_ms(&self) -> i64 {
        self.mtime_ms.unwrap_or(self.mtime_ns / 1_000_000)
    }
    pub fn effective_mtime_secs(&self) -> i64 {
        self.mtime_ms
            .map(|ms| ms.div_euclid(1_000))
            .unwrap_or(self.mtime_ns / 1_000_000_000)
    }
    pub fn effective_ctime_ms(&self) -> i64 {
        (self.btime_ns / 1_000_000).max(self.effective_mtime_ms())
    }
}

/// Strong ETag per drive9-server-api-spec.md §4.1:
/// `"<sha256(inode)>-<revision_hex>-<size_hex>"`
pub fn read_etag(inode: &str, revision: i64, size: i64) -> String {
    let id_hash = hex::encode(Sha256::digest(inode.as_bytes()));
    format!("\"{id_hash}-{revision:x}-{size:x}\"")
}

pub fn matches_etag(header_raw: &str, etag: &str) -> bool {
    header_raw.split(',').any(|cand| {
        let c = cand.trim();
        c == "*" || (!etag.is_empty() && c == etag)
    })
}

#[derive(Debug)]
pub enum StoreError {
    NotFound,
    PathConflict,
    InvalidPath(String),
    S3(String),
    Db(rusqlite::Error),
}

#[derive(Debug)]
pub enum ConditionalUnlinkError {
    PathNotFound,
    ResourceMismatch,
    RevisionConflict,
    Store(StoreError),
}

fn map_sqlite_err(e: rusqlite::Error) -> StoreError {
    if let rusqlite::Error::SqliteFailure(err, _) = &e
        && matches!(
            err.extended_code,
            rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE | rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
        )
    {
        return StoreError::PathConflict;
    }
    StoreError::Db(e)
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        map_sqlite_err(e)
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct Slice {
    pub off: i64,
    pub key: String,
    pub boff: i64,
    pub len: i64,
}

#[derive(Clone)]
pub struct UploadRow {
    pub upload_id: String,
    pub mode: String, // v1 | v2 | extent | patch
    pub path: String,
    pub total_size: i64,
    pub part_size: i64,
    pub expected_revision: i64,
    pub layout: String,
    pub new_size: i64,
    pub status: String, // active | completed | aborted
    pub created_at: i64,
    pub expires_at: i64,
    pub part_checksums: Vec<String>,
}

pub struct TenantDb {
    pub id: String,
    pub inline_threshold: i64,
    pub db: Mutex<Connection>,
}

fn decode_tags(raw: &str) -> BTreeMap<String, String> {
    if raw.is_empty() {
        return BTreeMap::new();
    }
    if let Ok(map) = serde_json::from_str::<BTreeMap<String, String>>(raw) {
        return map;
    }
    raw.split(',')
        .filter_map(|kv| kv.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())))
        .collect()
}

pub(crate) fn encode_tags(tags: &BTreeMap<String, String>) -> String {
    if tags.is_empty() {
        String::new()
    } else {
        serde_json::to_string(tags).unwrap_or_default()
    }
}

impl TenantDb {
    #[cfg(test)]
    pub fn open(state_dir: &Path, id: &str) -> rusqlite::Result<TenantDb> {
        Self::open_with_threshold(state_dir, id, INLINE_THRESHOLD)
    }

    pub fn open_with_threshold(
        state_dir: &Path,
        id: &str,
        inline_threshold: i64,
    ) -> rusqlite::Result<TenantDb> {
        let db = Connection::open(state_dir.join(format!("tenant-{id}.db")))?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "busy_timeout", 10_000)?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS file_nodes (
                path            TEXT PRIMARY KEY,
                kind            TEXT NOT NULL,
                size            INTEGER NOT NULL DEFAULT 0,
                revision        INTEGER NOT NULL DEFAULT 1,
                data            BLOB,
                s3_key          TEXT,
                content_layout  TEXT NOT NULL DEFAULT 'single',
                alias_of        TEXT,
                target          TEXT,
                mode            INTEGER NOT NULL DEFAULT 420,
                mtime_ns        INTEGER NOT NULL,
                btime_ns        INTEGER NOT NULL,
                tags            TEXT NOT NULL DEFAULT '',
                description     TEXT NOT NULL DEFAULT '',
                inode           TEXT NOT NULL DEFAULT (lower(hex(randomblob(16)))),
                content_type    TEXT NOT NULL DEFAULT '',
                checksum_sha256 TEXT NOT NULL DEFAULT '',
                mtime_ms        INTEGER
            );
            CREATE INDEX IF NOT EXISTS file_nodes_inode ON file_nodes(inode);
            CREATE TABLE IF NOT EXISTS extent_chunks (
                path   TEXT NOT NULL,
                chunk  INTEGER NOT NULL,
                slices TEXT NOT NULL,
                PRIMARY KEY (path, chunk)
            );
            CREATE TABLE IF NOT EXISTS extent_block_refs (
                block_key TEXT PRIMARY KEY,
                refs      INTEGER NOT NULL,
                size      INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS extent_block_gc (
                block_key    TEXT PRIMARY KEY,
                size         INTEGER NOT NULL,
                available_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS uploads (
                upload_id          TEXT PRIMARY KEY,
                mode               TEXT NOT NULL,
                path               TEXT NOT NULL,
                total_size         INTEGER NOT NULL,
                part_size          INTEGER NOT NULL,
                expected_revision  INTEGER NOT NULL,
                layout             TEXT NOT NULL DEFAULT 'single',
                new_size           INTEGER NOT NULL DEFAULT 0,
                status             TEXT NOT NULL,
                created_at         INTEGER NOT NULL,
                expires_at         INTEGER NOT NULL,
                part_checksums     TEXT NOT NULL DEFAULT '',
                node_id            TEXT NOT NULL DEFAULT '',
                idempotency_key    TEXT NOT NULL DEFAULT '',
                alloc_fingerprint  TEXT NOT NULL DEFAULT '',
                committed_revision INTEGER NOT NULL DEFAULT 0,
                parts_total        INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS upload_parts (
                upload_id TEXT NOT NULL,
                number    INTEGER NOT NULL,
                size      INTEGER NOT NULL DEFAULT 0,
                etag      TEXT NOT NULL DEFAULT '',
                chunk     INTEGER NOT NULL DEFAULT 0,
                off       INTEGER NOT NULL DEFAULT 0,
                data      BLOB,
                PRIMARY KEY (upload_id, number)
            );
            CREATE TABLE IF NOT EXISTS upload_authorized_blocks (
                upload_id TEXT NOT NULL,
                block_sha TEXT NOT NULL,
                size      INTEGER NOT NULL,
                PRIMARY KEY (upload_id, block_sha)
            );",
        )?;
        for alter in [
            "ALTER TABLE file_nodes ADD COLUMN content_type TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE file_nodes ADD COLUMN checksum_sha256 TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE file_nodes ADD COLUMN mtime_ms INTEGER",
            "ALTER TABLE uploads ADD COLUMN part_checksums TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE uploads ADD COLUMN node_id TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE uploads ADD COLUMN idempotency_key TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE uploads ADD COLUMN alloc_fingerprint TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE uploads ADD COLUMN committed_revision INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE uploads ADD COLUMN parts_total INTEGER NOT NULL DEFAULT 0",
        ] {
            let _ = db.execute(alter, []);
        }
        let _ = db.execute(
            "CREATE INDEX IF NOT EXISTS uploads_idem ON uploads(idempotency_key) WHERE idempotency_key != ''",
            [],
        );
        db.execute(
            "INSERT OR IGNORE INTO file_nodes (path, kind, size, revision, mode, mtime_ns, btime_ns, inode)
             VALUES ('/', 'dir', 0, 1, 493, ?1, ?1, 'root')",
            [now_ns()],
        )?;
        Ok(TenantDb {
            id: id.to_string(),
            inline_threshold: inline_threshold.max(1),
            db: Mutex::new(db),
        })
    }

    pub(crate) const COLS: &'static str =
        "path, kind, size, revision, mode, mtime_ns, btime_ns, tags, description, content_layout, alias_of, target, inode, content_type, checksum_sha256, mtime_ms";

    pub(crate) fn row_to_node(r: &rusqlite::Row) -> rusqlite::Result<Node> {
        let raw_tags: String = r.get(7)?;
        Ok(Node {
            path: r.get(0)?,
            kind: r.get(1)?,
            size: r.get(2)?,
            revision: r.get(3)?,
            mode: r.get(4)?,
            mtime_ns: r.get(5)?,
            btime_ns: r.get(6)?,
            tags: decode_tags(&raw_tags),
            description: r.get(8)?,
            content_layout: r.get(9)?,
            alias_of: r.get(10)?,
            symlink_target: r.get(11)?,
            inode: r.get(12)?,
            content_type: r.get::<_, Option<String>>(13)?.unwrap_or_default(),
            checksum_sha256: r.get::<_, Option<String>>(14)?.unwrap_or_default(),
            mtime_ms: r.get::<_, Option<i64>>(15)?,
        })
    }

    pub fn resolve(&self, p: &str) -> String {
        match self.get_node(p) {
            Ok(n) => n.alias_of.clone().unwrap_or_else(|| p.to_string()),
            Err(_) => p.to_string(),
        }
    }

    pub fn alias_count(&self, path_or_alias: &str) -> i64 {
        let master = self.resolve(path_or_alias);
        let aliases: i64 = self
            .db
            .lock()
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM file_nodes WHERE alias_of = ?1",
                [&master],
                |r| r.get(0),
            )
            .unwrap_or(0);
        aliases
    }

    pub fn get_node(&self, p: &str) -> Result<Node, StoreError> {
        self.db
            .lock()
            .unwrap()
            .query_row(
                &format!("SELECT {} FROM file_nodes WHERE path = ?1", Self::COLS),
                [p],
                Self::row_to_node,
            )
            .map_err(|_| StoreError::NotFound)
    }

    #[cfg(test)]
    pub fn read_file(&self, p: &str) -> Result<(Vec<u8>, Node), StoreError> {
        let m = self.resolve(p);
        let n = self.get_node(&m)?;
        if n.is_dir() {
            return Err(StoreError::NotFound);
        }
        if let Some(k) = self.file_s3_key(&m) {
            return Err(StoreError::S3(k));
        }
        Ok((self.file_inline(&m), n))
    }

    pub fn file_s3_key(&self, p: &str) -> Option<String> {
        let m = self.resolve(p);
        self.db
            .lock()
            .unwrap()
            .query_row("SELECT s3_key FROM file_nodes WHERE path = ?1", [&m], |r| {
                r.get::<_, Option<String>>(0)
            })
            .ok()
            .flatten()
    }

    pub fn file_inline(&self, p: &str) -> Vec<u8> {
        let m = self.resolve(p);
        self.db
            .lock()
            .unwrap()
            .query_row("SELECT data FROM file_nodes WHERE path = ?1", [&m], |r| {
                r.get::<_, Option<Vec<u8>>>(0)
            })
            .ok()
            .flatten()
            .unwrap_or_default()
    }

    pub(crate) fn get_node_conn(conn: &Connection, p: &str) -> Result<Node, StoreError> {
        conn.query_row(
            &format!("SELECT {} FROM file_nodes WHERE path = ?1", Self::COLS),
            [p],
            Self::row_to_node,
        )
        .map_err(|e| match e {
            rusqlite::Error::QueryReturnedNoRows => StoreError::NotFound,
            other => map_sqlite_err(other),
        })
    }

    pub(crate) fn resolve_conn(conn: &Connection, p: &str) -> String {
        match Self::get_node_conn(conn, p) {
            Ok(n) => n.alias_of.unwrap_or_else(|| p.to_string()),
            Err(_) => p.to_string(),
        }
    }

    pub(crate) fn resolve_inode_conn(conn: &Connection, node_id: &str) -> Result<Node, StoreError> {
        if node_id == "root" {
            return Self::get_node_conn(conn, "/");
        }
        if let Ok(n) = conn.query_row(
            &format!(
                "SELECT {} FROM file_nodes WHERE inode = ?1 AND alias_of IS NULL LIMIT 1",
                Self::COLS
            ),
            [node_id],
            Self::row_to_node,
        ) {
            return Ok(n);
        }
        let alias_opt: Option<Option<String>> = conn
            .query_row(
                "SELECT alias_of FROM file_nodes WHERE inode = ?1 LIMIT 1",
                [node_id],
                |r| r.get(0),
            )
            .ok();
        if let Some(Some(master)) = alias_opt {
            return Self::get_node_conn(conn, &master);
        }
        Err(StoreError::NotFound)
    }

    pub(crate) fn dir_subdir_count_conn(conn: &Connection, dir_path: &str) -> u32 {
        let prefix = if dir_path.ends_with('/') {
            dir_path.to_string()
        } else {
            format!("{dir_path}/")
        };
        let upper = format!("{prefix}\u{10FFFF}");
        let mut stmt = match conn.prepare(
            "SELECT path FROM file_nodes WHERE path > ?1 AND path < ?2 AND kind = 'dir'",
        ) {
            Ok(s) => s,
            Err(_) => return 0,
        };
        let count = stmt
            .query_map(rusqlite::params![&prefix, &upper], |r| r.get::<_, String>(0))
            .ok()
            .map(|rows| {
                rows.flatten()
                    .filter(|p| {
                        let rest = p.strip_prefix(&prefix).unwrap_or("");
                        !rest.is_empty() && !rest.trim_end_matches('/').contains('/')
                    })
                    .count()
            })
            .unwrap_or(0);
        count as u32
    }

    pub(crate) fn nlink_conn(conn: &Connection, n: &Node) -> u32 {
        if n.is_dir() {
            return 2u32.saturating_add(Self::dir_subdir_count_conn(conn, &n.path));
        }
        let cnt: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM file_nodes WHERE inode = ?1",
                [&n.inode],
                |r| r.get(0),
            )
            .unwrap_or(1);
        cnt.max(1) as u32
    }

    pub(crate) fn s3_key_conn(conn: &Connection, master_path: &str) -> Option<String> {
        conn.query_row(
            "SELECT s3_key FROM file_nodes WHERE path = ?1",
            [master_path],
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()
        .flatten()
    }

    pub(crate) fn inline_data_conn(conn: &Connection, master_path: &str) -> Vec<u8> {
        conn.query_row(
            "SELECT data FROM file_nodes WHERE path = ?1",
            [master_path],
            |r| r.get::<_, Option<Vec<u8>>>(0),
        )
        .ok()
        .flatten()
        .unwrap_or_default()
    }

    pub(crate) fn storage_type_conn(conn: &Connection, master_path: &str, n: &Node) -> &'static str {
        if n.is_dir() {
            "dir"
        } else if n.is_extent() {
            "extent"
        } else if Self::s3_key_conn(conn, master_path).is_some() {
            "s3"
        } else {
            "db9"
        }
    }

    pub fn node_id_for_path(&self, p: &str) -> Option<String> {
        if p == "/" {
            return Some("root".to_string());
        }
        let conn = self.db.lock().unwrap();
        if let Ok(n) = Self::get_node_conn(&conn, p) {
            return Some(n.wire_node_id().to_string());
        }
        if !p.ends_with('/') {
            let slashed = format!("{p}/");
            if let Ok(n) = Self::get_node_conn(&conn, &slashed) {
                return Some(n.wire_node_id().to_string());
            }
        }
        None
    }

    pub fn parent_node_id_for_path(&self, p: &str) -> Option<String> {
        let parent = parent_path(p);
        self.node_id_for_path(&parent)
    }

    fn ensure_parent_dirs_conn(conn: &Connection, p: &str) -> Result<(), StoreError> {
        let parent = parent_path(p);
        if parent == p {
            return Ok(());
        }
        Self::ensure_parent_dirs_conn(conn, &parent)?;
        match Self::get_node_conn(conn, &parent) {
            Ok(n) if n.is_dir() => Ok(()),
            Ok(_) => Err(StoreError::PathConflict),
            Err(StoreError::NotFound) => {
                let now = now_ns();
                conn.execute(
                    "INSERT INTO file_nodes (path, kind, size, revision, mode, mtime_ns, btime_ns)
                     VALUES (?1, 'dir', 0, 1, 493, ?2, ?3)",
                    rusqlite::params![parent, now, now],
                )
                .map_err(map_sqlite_err)?;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    pub fn put_file(
        &self,
        p: &str,
        data: &[u8],
        expected_revision: i64,
    ) -> Result<(i64, String), StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        let resolved = Self::resolve_conn(&tx, p);
        let p = resolved.as_str();
        Self::ensure_parent_dirs_conn(&tx, p)?;
        let now = now_ns();
        let existing = match Self::get_node_conn(&tx, p) {
            Ok(n) => Some(n),
            Err(StoreError::NotFound) => None,
            Err(e) => return Err(e),
        };
        let checksum = hex::encode(Sha256::digest(data));
        let res = match existing {
            Some(existing) => {
                if existing.is_dir() || existing.content_layout == "extent" {
                    return Err(StoreError::PathConflict);
                }
                if expected_revision == 0
                    || (expected_revision > 0 && existing.revision != expected_revision)
                {
                    return Err(StoreError::PathConflict);
                }
                let rev = existing.revision + 1;
                tx.execute(
                    "UPDATE file_nodes SET kind='file', target=NULL, size=?1, revision=?2, data=?3, s3_key=NULL, checksum_sha256=?4, mtime_ns=?5, mtime_ms=NULL WHERE path=?6",
                    rusqlite::params![data.len() as i64, rev, Some(data.to_vec()), checksum, now, p],
                )
                .map_err(map_sqlite_err)?;
                (rev, existing.inode)
            }
            None => {
                if expected_revision > 0 {
                    return Err(StoreError::PathConflict);
                }
                let rev = 1;
                let inode = random_inode();
                let ctype = super::fs::infer_content_type(p);
                tx.execute(
                    "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256)
                     VALUES (?1, 'file', ?2, ?3, ?4, NULL, 420, ?5, ?5, ?6, ?7, ?8)",
                    rusqlite::params![p, data.len() as i64, rev, Some(data.to_vec()), now, inode, ctype, checksum],
                )
                .map_err(map_sqlite_err)?;
                (rev, inode)
            }
        };
        tx.commit().map_err(map_sqlite_err)?;
        Ok(res)
    }

    fn stage_s3_key(&self, data: &[u8], p: &str, rev: i64) -> String {
        let mut hasher = Sha256::new();
        hasher.update(p.as_bytes());
        hasher.update(rev.to_le_bytes());
        hasher.update(data);
        format!("t/{}/{}", self.id, hex::encode(hasher.finalize()))
    }

    pub async fn put_file_async(
        self: Arc<Self>,
        s3: super::s3::S3Conn,
        p: String,
        data: Vec<u8>,
        expected_revision: i64,
    ) -> Result<(i64, String), StoreError> {
        let resolved = self.resolve(&p);
        if (data.len() as i64) >= self.inline_threshold {
            self.put_file_s3_async(s3, resolved, data, expected_revision)
                .await
        } else {
            self.put_file(&p, &data, expected_revision)
        }
    }

    pub async fn put_file_s3_async(
        self: Arc<Self>,
        s3: super::s3::S3Conn,
        p: String,
        data: Vec<u8>,
        expected_revision: i64,
    ) -> Result<(i64, String), StoreError> {
        let resolved = self.resolve(&p);
        let probe_rev = self.get_node(&resolved).map(|n| n.revision + 1).unwrap_or(1);
        let checksum = hex::encode(Sha256::digest(&data));
        let key = self.stage_s3_key(&data, &resolved, probe_rev);
        super::s3::put_object(s3, key.clone(), data.clone())
            .await
            .map_err(StoreError::S3)?;
        self.put_s3_row(&resolved, data.len() as i64, key, &checksum, expected_revision)
    }

    pub fn create_empty_file_with_options(
        &self,
        p: &str,
        layout: &str,
        mode: i64,
        create_id: Option<&str>,
    ) -> Result<(i64, String, i64, bool), StoreError> {
        let target_layout = if layout == "extent" {
            "extent"
        } else {
            "single"
        };
        let eff_mode = mode & 0o7777;
        let keyed_inode = create_id.map(|cid| {
            let digest = hex::encode(Sha256::digest(
                format!("drive9:create-id:v1:{cid}").as_bytes(),
            ));
            format!("cr_{}", &digest[..32])
        });
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        Self::ensure_parent_dirs_conn(&tx, p)?;
        if Self::get_node_conn(&tx, &format!("{p}/")).is_ok() {
            return Err(StoreError::PathConflict);
        }
        match Self::get_node_conn(&tx, p) {
            Ok(existing) => {
                if let Some(ref want_inode) = keyed_inode
                    && existing.kind == "file"
                    && existing.inode == *want_inode
                    && existing.wire_layout() == target_layout
                    && (existing.revision > 1 || (existing.mode & 0o7777) == eff_mode)
                {
                    return Ok((
                        existing.revision,
                        existing.inode,
                        existing.mode & 0o7777,
                        true,
                    ));
                }
                return Err(StoreError::PathConflict);
            }
            Err(StoreError::NotFound) => {}
            Err(e) => return Err(e),
        }
        if let Some(ref want_inode) = keyed_inode {
            let exists_elsewhere: i64 = tx
                .query_row(
                    "SELECT COUNT(1) FROM file_nodes WHERE inode = ?1",
                    [want_inode],
                    |r| r.get(0),
                )
                .map_err(map_sqlite_err)?;
            if exists_elsewhere > 0 {
                return Err(StoreError::PathConflict);
            }
        }
        let now = now_ns();
        let inode = keyed_inode.unwrap_or_else(random_inode);
        if target_layout == "extent" {
            tx.execute(
                "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, content_layout, mode, mtime_ns, btime_ns, inode)
                 VALUES (?1, 'file', 0, 1, NULL, NULL, 'extent', ?2, ?3, ?3, ?4)",
                rusqlite::params![p, eff_mode, now, inode],
            )
            .map_err(map_sqlite_err)?;
        } else {
            let ctype = super::fs::infer_content_type(p);
            let checksum = hex::encode(Sha256::digest(b""));
            tx.execute(
                "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, content_layout, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256)
                 VALUES (?1, 'file', 0, 1, ?2, NULL, 'single', ?3, ?4, ?4, ?5, ?6, ?7)",
                rusqlite::params![p, Some(Vec::<u8>::new()), eff_mode, now, inode, ctype, checksum],
            )
            .map_err(map_sqlite_err)?;
        }
        tx.commit().map_err(map_sqlite_err)?;
        Ok((1, inode, eff_mode, false))
    }

    fn put_s3_row(
        &self,
        p: &str,
        size: i64,
        s3_key: String,
        checksum: &str,
        expected_revision: i64,
    ) -> Result<(i64, String), StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        let resolved = Self::resolve_conn(&tx, p);
        let p = resolved.as_str();
        Self::ensure_parent_dirs_conn(&tx, p)?;
        let now = now_ns();
        let res = match Self::get_node_conn(&tx, p) {
            Ok(existing) => {
                if existing.is_dir() || existing.content_layout == "extent" {
                    return Err(StoreError::PathConflict);
                }
                if expected_revision == 0
                    || (expected_revision > 0 && existing.revision != expected_revision)
                {
                    return Err(StoreError::PathConflict);
                }
                let rev = existing.revision + 1;
                tx.execute(
                    "UPDATE file_nodes SET kind='file', target=NULL, size=?1, revision=?2, data=NULL, s3_key=?3, checksum_sha256=?4, mtime_ns=?5, mtime_ms=NULL WHERE path=?6",
                    rusqlite::params![size, rev, s3_key, checksum, now, p],
                )
                .map_err(map_sqlite_err)?;
                (rev, existing.inode)
            }
            Err(StoreError::NotFound) => {
                if expected_revision > 0 {
                    return Err(StoreError::PathConflict);
                }
                let inode = random_inode();
                let ctype = super::fs::infer_content_type(p);
                tx.execute(
                    "INSERT INTO file_nodes (path, kind, size, revision, data, s3_key, mode, mtime_ns, btime_ns, inode, content_type, checksum_sha256)
                     VALUES (?1, 'file', ?2, 1, NULL, ?3, 420, ?4, ?4, ?5, ?6, ?7)",
                    rusqlite::params![p, size, s3_key, now, inode, ctype, checksum],
                )
                .map_err(map_sqlite_err)?;
                (1, inode)
            }
            Err(e) => return Err(e),
        };
        tx.commit().map_err(map_sqlite_err)?;
        Ok(res)
    }

    pub fn create_alias(&self, dst: &str, master: &str) -> Result<(), StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        Self::ensure_parent_dirs_conn(&tx, dst)?;
        let m = Self::get_node_conn(&tx, master)?;
        let now = now_ns();
        tx.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, content_layout, alias_of, mode, mtime_ns, btime_ns, inode)
             VALUES (?1, 'file', ?2, ?3, ?4, ?5, ?6, ?7, ?7, ?8)",
            rusqlite::params![
                dst,
                m.size,
                m.revision,
                m.content_layout,
                master,
                m.mode,
                now,
                m.inode
            ],
        )
        .map_err(map_sqlite_err)?;
        tx.commit().map_err(map_sqlite_err)?;
        Ok(())
    }

    pub fn create_symlink(&self, dst: &str, target: &str) -> Result<String, StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        Self::ensure_parent_dirs_conn(&tx, dst)?;
        let now = now_ns();
        let inode = random_inode();
        tx.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, target, mode, mtime_ns, btime_ns, inode)
             VALUES (?1, 'symlink', ?2, 1, ?3, 41471, ?4, ?4, ?5)",
            rusqlite::params![dst, target.len() as i64, target, now, inode],
        )
        .map_err(map_sqlite_err)?;
        tx.commit().map_err(map_sqlite_err)?;
        Ok(inode)
    }

    pub fn mkdir(&self, p: &str, mode: i64) -> Result<(), StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        Self::ensure_parent_dirs_conn(&tx, p)?;
        if Self::get_node_conn(&tx, p).is_ok() {
            return Err(StoreError::PathConflict);
        }
        let now = now_ns();
        tx.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, mode, mtime_ns, btime_ns)
             VALUES (?1, 'dir', 0, 1, ?2, ?3, ?3)",
            rusqlite::params![p, mode & 0o7777, now],
        )
        .map_err(map_sqlite_err)?;
        tx.commit().map_err(map_sqlite_err)?;
        Ok(())
    }

    pub fn list_dir(&self, p: &str) -> Result<Vec<Node>, StoreError> {
        let prefix = p.to_string();
        let upper = format!("{prefix}\u{10FFFF}");
        let conn = self.db.lock().unwrap();
        let mut stmt = conn
            .prepare(&format!(
                "SELECT {} FROM file_nodes WHERE path >= ?1 AND path < ?2",
                Self::COLS
            ))
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map(rusqlite::params![prefix, upper], Self::row_to_node)
            .map_err(map_sqlite_err)?;
        let mut out = Vec::new();
        for r in rows {
            let n = r.map_err(map_sqlite_err)?;
            let rest = n.path.strip_prefix(&prefix).unwrap_or("");
            if rest.is_empty() || rest.trim_end_matches('/').contains('/') {
                continue;
            }
            out.push(n);
        }
        drop(stmt);
        for n in &mut out {
            if let Some(master) = n.alias_of.clone()
                && let Ok(m) = Self::get_node_conn(&conn, &master)
            {
                n.kind = m.kind;
                n.size = m.size;
                n.revision = m.revision;
                n.mtime_ns = m.mtime_ns;
                n.btime_ns = m.btime_ns;
                n.mtime_ms = m.mtime_ms;
                n.mode = m.mode;
                n.content_layout = m.content_layout;
                n.tags = m.tags;
                n.content_type = m.content_type;
                n.checksum_sha256 = m.checksum_sha256;
                n.symlink_target = m.symlink_target;
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    pub(crate) fn promote_master_to_alias_conn(
        conn: &Connection,
        old_master: &str,
        new_master: &str,
    ) -> Result<(), StoreError> {
        conn.execute(
            "UPDATE file_nodes SET
               kind = (SELECT kind FROM file_nodes WHERE path = ?1),
               size = (SELECT size FROM file_nodes WHERE path = ?1),
               revision = (SELECT revision FROM file_nodes WHERE path = ?1),
               data = (SELECT data FROM file_nodes WHERE path = ?1),
               s3_key = (SELECT s3_key FROM file_nodes WHERE path = ?1),
               content_layout = (SELECT content_layout FROM file_nodes WHERE path = ?1),
               target = (SELECT target FROM file_nodes WHERE path = ?1),
               mode = (SELECT mode FROM file_nodes WHERE path = ?1),
               mtime_ns = (SELECT mtime_ns FROM file_nodes WHERE path = ?1),
               btime_ns = (SELECT btime_ns FROM file_nodes WHERE path = ?1),
               mtime_ms = (SELECT mtime_ms FROM file_nodes WHERE path = ?1),
               tags = (SELECT tags FROM file_nodes WHERE path = ?1),
               description = (SELECT description FROM file_nodes WHERE path = ?1),
               content_type = (SELECT content_type FROM file_nodes WHERE path = ?1),
               checksum_sha256 = (SELECT checksum_sha256 FROM file_nodes WHERE path = ?1),
               alias_of = NULL
             WHERE path = ?2",
            rusqlite::params![old_master, new_master],
        )
        .map_err(map_sqlite_err)?;
        conn.execute(
            "UPDATE file_nodes SET alias_of = ?1 WHERE alias_of = ?2 AND path != ?1",
            rusqlite::params![new_master, old_master],
        )
        .map_err(map_sqlite_err)?;
        conn.execute(
            "UPDATE extent_chunks SET path = ?1 WHERE path = ?2",
            rusqlite::params![new_master, old_master],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    }

    pub(crate) fn release_extent_refs_for_master_conn(conn: &Connection, master: &str) {
        let rows: Vec<String> = conn
            .prepare("SELECT slices FROM extent_chunks WHERE path = ?1")
            .ok()
            .and_then(|mut stmt| {
                stmt.query_map([master], |r| r.get::<_, String>(0))
                    .ok()
                    .map(|rs| rs.flatten().collect())
            })
            .unwrap_or_default();
        for s in rows {
            if let Ok(slices) = serde_json::from_str::<Vec<Slice>>(&s) {
                for sl in slices {
                    let _ = Self::ref_dec_tx(conn, &sl.key);
                }
            }
        }
        let _ = conn.execute("DELETE FROM extent_chunks WHERE path = ?1", [master]);
    }

    pub(crate) fn delete_tree_conn(conn: &Connection, p: &str) -> Result<(), StoreError> {
        if p.ends_with('/') {
            let upper = format!("{p}\u{10FFFF}");
            let masters_in_subtree: Vec<(String, String)> = {
                let mut stmt = conn
                    .prepare(
                        "SELECT path, content_layout FROM file_nodes
                         WHERE (path = ?1 OR (path > ?1 AND path < ?2))
                           AND kind != 'dir' AND alias_of IS NULL",
                    )
                    .map_err(map_sqlite_err)?;
                let rows = stmt
                    .query_map(rusqlite::params![p, &upper], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                    })
                    .map_err(map_sqlite_err)?;
                rows.flatten().collect()
            };
            for (master_path, layout) in masters_in_subtree {
                let ext_alias: Option<String> = conn
                    .query_row(
                        "SELECT path FROM file_nodes
                         WHERE alias_of = ?1 AND NOT (path = ?2 OR (path > ?2 AND path < ?3))
                         ORDER BY path LIMIT 1",
                        rusqlite::params![&master_path, p, &upper],
                        |r| r.get(0),
                    )
                    .ok();
                if let Some(new_master) = ext_alias {
                    Self::promote_master_to_alias_conn(conn, &master_path, &new_master)?;
                } else if layout == "extent" {
                    Self::release_extent_refs_for_master_conn(conn, &master_path);
                }
            }
            conn.execute(
                "DELETE FROM file_nodes WHERE path = ?1 OR (path > ?1 AND path < ?2)",
                rusqlite::params![p, &upper],
            )
            .map_err(map_sqlite_err)?;
            let _ = conn.execute(
                "DELETE FROM extent_chunks WHERE path = ?1 OR (path > ?1 AND path < ?2)",
                rusqlite::params![p, &upper],
            );
        } else {
            let aliases: Vec<String> = {
                let mut stmt = conn
                    .prepare("SELECT path FROM file_nodes WHERE alias_of = ?1 ORDER BY path")
                    .map_err(map_sqlite_err)?;
                let rows = stmt
                    .query_map([p], |r| r.get(0))
                    .map_err(map_sqlite_err)?;
                rows.flatten().collect()
            };
            if let Some(new_master) = aliases.first() {
                Self::promote_master_to_alias_conn(conn, p, new_master)?;
            } else if let Ok(n) = Self::get_node_conn(conn, p)
                && n.alias_of.is_none()
                && n.is_extent()
            {
                Self::release_extent_refs_for_master_conn(conn, p);
            }
            conn.execute("DELETE FROM file_nodes WHERE path = ?1", [p])
                .map_err(map_sqlite_err)?;
        }
        Ok(())
    }

    pub fn delete_tree(&self, p: &str) -> Result<(), StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        Self::delete_tree_conn(&tx, p)?;
        tx.commit().map_err(map_sqlite_err)?;
        Ok(())
    }

    /// Atomically verifies resource identity (and optional revision) and unlinks
    /// a regular file inside a single SQLite transaction under `self.db`.
    pub fn delete_file_if_match(
        &self,
        p0: &str,
        expected_res: &str,
        expected_rev: Option<i64>,
    ) -> Result<(String, String, Option<String>), ConditionalUnlinkError> {
        let conn = self.db.lock().unwrap();
        let tx = conn
            .unchecked_transaction()
            .map_err(|e| ConditionalUnlinkError::Store(map_sqlite_err(e)))?;
        if !p0.ends_with('/') {
            let slashed = format!("{p0}/");
            if Self::get_node_conn(&tx, &slashed).is_ok() {
                return Err(ConditionalUnlinkError::ResourceMismatch);
            }
        }
        let n = match Self::get_node_conn(&tx, p0) {
            Ok(n) => n,
            Err(StoreError::NotFound) => return Err(ConditionalUnlinkError::PathNotFound),
            Err(e) => return Err(ConditionalUnlinkError::Store(e)),
        };
        if n.is_dir() {
            return Err(ConditionalUnlinkError::ResourceMismatch);
        }
        let effective = match n.alias_of.as_deref() {
            Some(master) => Self::get_node_conn(&tx, master)
                .map_err(ConditionalUnlinkError::Store)?,
            None => n,
        };
        if effective.wire_node_id() != expected_res {
            return Err(ConditionalUnlinkError::ResourceMismatch);
        }
        if expected_rev.is_some_and(|want_rev| effective.revision != want_rev) {
            return Err(ConditionalUnlinkError::RevisionConflict);
        }
        let removed_node_id = effective.wire_node_id().to_string();
        let parent = parent_path(p0);
        let parent_node_id = if parent == "/" {
            Some("root".to_string())
        } else {
            Self::get_node_conn(&tx, &parent)
                .ok()
                .map(|pn| pn.wire_node_id().to_string())
        };
        Self::delete_tree_conn(&tx, p0).map_err(ConditionalUnlinkError::Store)?;
        tx.commit()
            .map_err(|e| ConditionalUnlinkError::Store(map_sqlite_err(e)))?;
        Ok((p0.to_string(), removed_node_id, parent_node_id))
    }

    pub fn rename(&self, src: &str, dst: &str) -> Result<i64, StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        let sn = Self::get_node_conn(&tx, src)?;
        let dst_norm = if sn.is_dir() && !dst.ends_with('/') {
            format!("{dst}/")
        } else if !sn.is_dir() && dst != "/" {
            dst.trim_end_matches('/').to_string()
        } else {
            dst.to_string()
        };
        let dst = dst_norm.as_str();
        if dst == "/" {
            return Err(StoreError::PathConflict);
        }
        if src == dst {
            return Ok(sn.revision);
        }
        if sn.is_dir() && dst.starts_with(src) {
            return Err(StoreError::InvalidPath(
                "cannot move directory into itself".into(),
            ));
        }
        let dst_alt = if dst.ends_with('/') {
            dst.trim_end_matches('/').to_string()
        } else {
            format!("{dst}/")
        };
        if !dst_alt.is_empty() && Self::get_node_conn(&tx, &dst_alt).is_ok() {
            return Err(StoreError::PathConflict);
        }
        if let Ok(dn) = Self::get_node_conn(&tx, dst) {
            if dn.is_dir() {
                return Err(StoreError::PathConflict);
            }
            if sn.is_dir() {
                return Err(StoreError::PathConflict);
            }
            Self::delete_tree_conn(&tx, dst)?;
        }
        Self::ensure_parent_dirs_conn(&tx, dst)?;
        let now = now_ns();
        if sn.is_dir() {
            let mut stmt = tx
                .prepare(
                    "SELECT path FROM file_nodes WHERE path = ?1 OR (path > ?1 AND path < ?2)",
                )
                .map_err(map_sqlite_err)?;
            let moves: Vec<(String, String)> = stmt
                .query_map(
                    rusqlite::params![src, format!("{src}\u{10FFFF}")],
                    |r| r.get::<_, String>(0),
                )
                .map_err(map_sqlite_err)?
                .filter_map(|r| r.ok())
                .map(|p| {
                    let to = format!("{}{}", dst, p.strip_prefix(src).unwrap_or(""));
                    (p, to)
                })
                .collect();
            drop(stmt);
            for (from, to) in &moves {
                tx.execute(
                    "UPDATE file_nodes SET path=?1, mtime_ns=?2 WHERE path=?3",
                    rusqlite::params![to, now, from],
                )
                .map_err(map_sqlite_err)?;
                tx.execute(
                    "UPDATE file_nodes SET alias_of=?1 WHERE alias_of=?2",
                    rusqlite::params![to, from],
                )
                .map_err(map_sqlite_err)?;
                tx.execute(
                    "UPDATE extent_chunks SET path=?1 WHERE path=?2",
                    rusqlite::params![to, from],
                )
                .map_err(map_sqlite_err)?;
            }
            tx.commit().map_err(map_sqlite_err)?;
            return Ok(sn.revision);
        }
        let rev = sn.revision;
        tx.execute(
            "UPDATE file_nodes SET path=?1, mtime_ns=?2 WHERE path=?3",
            rusqlite::params![dst, now, src],
        )
        .map_err(map_sqlite_err)?;
        tx.execute(
            "UPDATE file_nodes SET alias_of=?1 WHERE alias_of=?2",
            rusqlite::params![dst, src],
        )
        .map_err(map_sqlite_err)?;
        tx.execute(
            "UPDATE extent_chunks SET path=?1 WHERE path=?2",
            rusqlite::params![dst, src],
        )
        .map_err(map_sqlite_err)?;
        tx.commit().map_err(map_sqlite_err)?;
        Ok(rev)
    }

    pub async fn copy_async(
        self: Arc<Self>,
        s3: super::s3::S3Conn,
        src: String,
        dst: String,
    ) -> Result<i64, StoreError> {
        let master = self.resolve(&src);
        let sn = self.get_node(&master)?;
        if sn.is_dir() {
            return Err(StoreError::PathConflict);
        }
        if sn.is_symlink() {
            let target = sn.symlink_target.unwrap_or_default();
            if self.get_node(&dst).is_ok() {
                self.delete_tree(&dst)?;
            }
            self.create_symlink(&dst, &target)?;
            return Ok(1);
        }
        if sn.is_extent() {
            let chunks = self.all_extent_chunks(&master);
            return self
                .commit_extent(&s3, &dst, sn.size, -1, &chunks)
                .map(|(r, _)| r);
        }
        let data = match self.file_s3_key(&master) {
            Some(k) => super::s3::get_object(s3.clone(), k)
                .await
                .map_err(StoreError::S3)?,
            None => self.file_inline(&master),
        };
        self.put_file_async(s3, dst, data, -1).await.map(|(r, _)| r)
    }

    pub fn set_tags_map(&self, p: &str, tags: &BTreeMap<String, String>) -> Result<(), StoreError> {
        let m = self.resolve(p);
        self.db
            .lock()
            .unwrap()
            .execute(
                "UPDATE file_nodes SET tags = ?1 WHERE path = ?2",
                rusqlite::params![encode_tags(tags), m],
            )
            .map_err(StoreError::Db)?;
        Ok(())
    }

    pub fn set_mode(&self, p: &str, mode: i64) -> Result<(), StoreError> {
        let m = self.resolve(p);
        let n = self
            .db
            .lock()
            .unwrap()
            .execute(
                "UPDATE file_nodes SET mode = ?1 WHERE path = ?2",
                rusqlite::params![mode & 0o7777, m],
            )
            .map_err(StoreError::Db)?;
        if n == 0 {
            return Err(StoreError::NotFound);
        }
        Ok(())
    }

    pub fn set_description(&self, p: &str, desc: &str) -> Result<(), StoreError> {
        let m = self.resolve(p);
        self.db
            .lock()
            .unwrap()
            .execute(
                "UPDATE file_nodes SET description = ?1 WHERE path = ?2",
                rusqlite::params![desc, m],
            )
            .map_err(StoreError::Db)?;
        Ok(())
    }

    /// Atomically resolves `p`, verifies it is a non-directory node matching
    /// `expected_res` and `expected_rev` (returning `PathConflict` on mismatch,
    /// mirroring Go's `SetFileMetadataCtx` -> `409 Conflict`), and applies any
    /// requested `tags` and/or `description` under a single SQLite mutex +
    /// transaction without changing `revision`.
    pub fn set_metadata_conditional(
        &self,
        p: &str,
        tags: Option<&BTreeMap<String, String>>,
        desc: Option<&str>,
        expected_rev: Option<i64>,
        expected_res: Option<&str>,
    ) -> Result<(String, i64, bool), StoreError> {
        let mut conn = self.db.lock().unwrap();
        let tx = conn.transaction().map_err(StoreError::Db)?;
        let resolved = Self::resolve_conn(&tx, p);
        let node = match Self::get_node_conn(&tx, &resolved) {
            Ok(n) => n,
            Err(StoreError::NotFound) => {
                if Self::get_node_conn(&tx, &format!("{resolved}/")).is_ok() {
                    return Ok((resolved, 0, true));
                }
                return Err(StoreError::NotFound);
            }
            Err(e) => return Err(e),
        };
        if node.is_dir() {
            return Ok((resolved, 0, true));
        }
        if let Some(want_res) = expected_res
            && node.inode != want_res
        {
            return Err(StoreError::PathConflict);
        }
        if let Some(want_rev) = expected_rev
            && node.revision != want_rev
        {
            return Err(StoreError::PathConflict);
        }
        if let Some(tmap) = tags {
            tx.execute(
                "UPDATE file_nodes SET tags = ?1 WHERE path = ?2",
                rusqlite::params![encode_tags(tmap), &resolved],
            )
            .map_err(StoreError::Db)?;
        }
        if let Some(d) = desc {
            tx.execute(
                "UPDATE file_nodes SET description = ?1 WHERE path = ?2",
                rusqlite::params![d, &resolved],
            )
            .map_err(StoreError::Db)?;
        }
        tx.commit().map_err(StoreError::Db)?;
        Ok((resolved, node.revision, false))
    }

    // ------------------------------------------------------- extent layout

    pub fn extent_slices(&self, path: &str, chunk: i64) -> Vec<Slice> {
        let m = self.resolve(path);
        self.db
            .lock()
            .unwrap()
            .query_row(
                "SELECT slices FROM extent_chunks WHERE path = ?1 AND chunk = ?2",
                rusqlite::params![m, chunk],
                |r| r.get::<_, String>(0),
            )
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn all_extent_chunks(&self, path: &str) -> Vec<(i64, Vec<Slice>)> {
        let m = self.resolve(path);
        let conn = self.db.lock().unwrap();
        let mut stmt = match conn
            .prepare("SELECT chunk, slices FROM extent_chunks WHERE path = ?1 ORDER BY chunk")
        {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        stmt.query_map([m], |r| {
            let c: i64 = r.get(0)?;
            let raw: String = r.get(1)?;
            let slices: Vec<Slice> = serde_json::from_str(&raw).unwrap_or_default();
            Ok((c, slices))
        })
        .map(|rows| rows.filter_map(|r| r.ok()).collect())
        .unwrap_or_default()
    }

    pub(crate) fn set_extent_slices_tx(
        conn: &Connection,
        path: &str,
        chunk: i64,
        slices: &[Slice],
    ) -> rusqlite::Result<()> {
        if slices.is_empty() {
            conn.execute(
                "DELETE FROM extent_chunks WHERE path = ?1 AND chunk = ?2",
                rusqlite::params![path, chunk],
            )?;
        } else {
            conn.execute(
                "INSERT INTO extent_chunks (path, chunk, slices) VALUES (?1, ?2, ?3)
                 ON CONFLICT(path, chunk) DO UPDATE SET slices = excluded.slices",
                rusqlite::params![
                    path,
                    chunk,
                    serde_json::to_string(slices).unwrap_or_default()
                ],
            )?;
        }
        Ok(())
    }

    pub(crate) fn ref_inc_tx(conn: &Connection, key: &str, size: i64) -> rusqlite::Result<()> {
        conn.execute(
            "INSERT INTO extent_block_refs (block_key, refs, size) VALUES (?1, 1, ?2)
             ON CONFLICT(block_key) DO UPDATE SET refs = refs + 1",
            rusqlite::params![key, size],
        )?;
        conn.execute("DELETE FROM extent_block_gc WHERE block_key = ?1", [key])?;
        Ok(())
    }

    pub(crate) fn ref_dec_tx(conn: &Connection, key: &str) -> rusqlite::Result<()> {
        let refs: i64 = conn
            .query_row(
                "SELECT refs FROM extent_block_refs WHERE block_key = ?1",
                [key],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if refs <= 1 {
            conn.execute("DELETE FROM extent_block_refs WHERE block_key = ?1", [key])?;
            conn.execute(
                "INSERT OR REPLACE INTO extent_block_gc (block_key, size, available_at)
                 VALUES (?1, 0, ?2)",
                rusqlite::params![key, now_secs() + GC_GRACE_SECS],
            )?;
        } else {
            conn.execute(
                "UPDATE extent_block_refs SET refs = refs - 1 WHERE block_key = ?1",
                [key],
            )?;
        }
        Ok(())
    }

    pub fn expired_gc_blocks(&self) -> Vec<String> {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM extent_block_gc
             WHERE block_key IN (SELECT block_key FROM extent_block_refs WHERE refs > 0)",
            [],
        );
        let mut stmt = match conn.prepare(
            "SELECT g.block_key FROM extent_block_gc g
             WHERE g.available_at <= ?1
               AND NOT EXISTS (
                   SELECT 1 FROM extent_block_refs r
                   WHERE r.block_key = g.block_key AND r.refs > 0
               )",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        stmt.query_map([now_secs()], |r| r.get::<_, String>(0))
            .map(|rows| rows.filter_map(|r| r.ok()).collect())
            .unwrap_or_default()
    }

    #[cfg(test)]
    pub fn is_block_referenced(&self, key: &str) -> bool {
        let conn = self.db.lock().unwrap();
        conn.query_row(
            "SELECT refs FROM extent_block_refs WHERE block_key = ?1",
            [key],
            |r| r.get::<_, i64>(0),
        )
        .map(|refs| refs > 0)
        .unwrap_or(false)
    }

    #[cfg(test)]
    pub fn force_expire_gc_for_test(&self, key: &str) {
        let _ = self.db.lock().unwrap().execute(
            "UPDATE extent_block_gc SET available_at = 0 WHERE block_key = ?1",
            [key],
        );
    }

    /// Atomically verifies under `self.db` that `key` still has zero live
    /// references and an expired `extent_block_gc` row before removing the
    /// backing object from disk and dropping the GC row. Holding `self.db`
    /// across `delete_object_sync` serializes deletion with `commit_extent`
    /// and `prepare_block_presign`.
    pub fn try_delete_expired_gc_block(&self, s3: &super::s3::S3Conn, key: &str) -> bool {
        let conn = self.db.lock().unwrap();
        let refs: i64 = conn
            .query_row(
                "SELECT refs FROM extent_block_refs WHERE block_key = ?1",
                [key],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if refs > 0 {
            let _ = conn.execute("DELETE FROM extent_block_gc WHERE block_key = ?1", [key]);
            return false;
        }
        let still_expired: bool = conn
            .query_row(
                "SELECT 1 FROM extent_block_gc WHERE block_key = ?1 AND available_at <= ?2",
                rusqlite::params![key, now_secs()],
                |_| Ok(true),
            )
            .unwrap_or(false);
        if !still_expired {
            return false;
        }
        super::s3::delete_object_sync(s3, key);
        let _ = conn.execute("DELETE FROM extent_block_gc WHERE block_key = ?1", [key]);
        true
    }

    /// Checks object presence under `self.db` and refreshes any pending
    /// `extent_block_gc` lease so a concurrent `gc_sweep` that already
    /// enumerated `key` cannot delete the object while presign/PUT/complete is
    /// in flight.
    pub fn prepare_block_presign(&self, s3: &super::s3::S3Conn, key: &str) -> bool {
        let conn = self.db.lock().unwrap();
        let _ = conn.execute(
            "UPDATE extent_block_gc SET available_at = ?2 WHERE block_key = ?1",
            rusqlite::params![key, now_secs() + GC_GRACE_SECS],
        );
        super::s3::head_object_sync(s3, key).is_some()
    }

    pub fn commit_extent(
        &self,
        s3: &super::s3::S3Conn,
        path: &str,
        new_size: i64,
        expected_revision: i64,
        chunk_slices: &[(i64, Vec<Slice>)],
    ) -> Result<(i64, String), StoreError> {
        let conn = self.db.lock().unwrap();
        let tx = conn.unchecked_transaction().map_err(map_sqlite_err)?;
        let resolved = Self::resolve_conn(&tx, path);
        let path = resolved.as_str();
        Self::ensure_parent_dirs_conn(&tx, path)?;
        let now = now_ns();
        let existing: Option<Node> = Self::get_node_conn(&tx, path).ok();
        let (rev, inode) = match &existing {
            Some(n) => {
                if n.is_dir() || n.content_layout != "extent" {
                    return Err(StoreError::PathConflict);
                }
                if expected_revision == 0
                    || (expected_revision > 0 && n.revision != expected_revision)
                {
                    return Err(StoreError::PathConflict);
                }
                (n.revision + 1, n.inode.clone())
            }
            None => {
                if expected_revision > 0 {
                    return Err(StoreError::PathConflict);
                }
                (1, random_inode())
            }
        };
        let mut old_counts: BTreeMap<String, usize> = BTreeMap::new();
        {
            let mut stmt = tx
                .prepare("SELECT slices FROM extent_chunks WHERE path = ?1")
                .map_err(map_sqlite_err)?;
            let rows = stmt
                .query_map([path], |r| r.get::<_, String>(0))
                .map_err(map_sqlite_err)?;
            for r in rows.flatten() {
                if let Ok(slices) = serde_json::from_str::<Vec<Slice>>(&r) {
                    for sl in slices {
                        *old_counts.entry(sl.key).or_insert(0) += 1;
                    }
                }
            }
        }
        let mut new_counts: BTreeMap<String, usize> = BTreeMap::new();
        for (_, slices) in chunk_slices {
            for sl in slices {
                *new_counts.entry(sl.key.clone()).or_insert(0) += 1;
            }
        }
        // Verify every referenced block still exists on disk while holding
        // `self.db`: if `gc_sweep` deleted an expired unreferenced block after
        // `verify_block` ran, fail before committing a dangling slice.
        for key in new_counts.keys() {
            if super::s3::head_object_sync(s3, key).is_none() {
                return Err(StoreError::S3(format!("extent block missing: {key}")));
            }
        }
        let chunks: Vec<i64> = {
            let mut stmt = tx
                .prepare("SELECT chunk FROM extent_chunks WHERE path = ?1")
                .map_err(map_sqlite_err)?;
            let rows = stmt
                .query_map([path], |r| r.get::<_, i64>(0))
                .map_err(map_sqlite_err)?;
            rows.flatten().collect()
        };
        for c in chunks {
            Self::set_extent_slices_tx(&tx, path, c, &[]).map_err(map_sqlite_err)?;
        }
        for (c, slices) in chunk_slices {
            Self::set_extent_slices_tx(&tx, path, *c, slices).map_err(map_sqlite_err)?;
        }
        for (key, &new_n) in &new_counts {
            let old_n = old_counts.get(key).copied().unwrap_or(0);
            for _ in old_n..new_n {
                Self::ref_inc_tx(&tx, key, 0).map_err(map_sqlite_err)?;
            }
        }
        for (key, &old_n) in &old_counts {
            let new_n = new_counts.get(key).copied().unwrap_or(0);
            for _ in new_n..old_n {
                Self::ref_dec_tx(&tx, key).map_err(map_sqlite_err)?;
            }
        }
        match existing {
            Some(_) => {
                tx.execute(
                    "UPDATE file_nodes SET size=?1, revision=?2, mtime_ns=?3, mtime_ms=NULL, content_layout='extent' WHERE path=?4",
                    rusqlite::params![new_size, rev, now, path],
                )
                .map_err(map_sqlite_err)?;
            }
            None => {
                tx.execute(
                    "INSERT INTO file_nodes (path, kind, size, revision, content_layout, mode, mtime_ns, btime_ns, inode)
                     VALUES (?1, 'file', ?2, ?3, 'extent', 420, ?4, ?4, ?5)",
                    rusqlite::params![path, new_size, rev, now, inode],
                )
                .map_err(map_sqlite_err)?;
            }
        }
        tx.commit().map_err(map_sqlite_err)?;
        Ok((rev, inode))
    }

    // ------------------------------------------------------ upload rows

    pub fn supersede_v1_uploads(&self, path: &str) {
        let _ = self.db.lock().unwrap().execute(
            "UPDATE uploads SET status = 'aborted' WHERE path = ?1 AND mode = 'v1' AND status = 'active'",
            [path],
        );
    }

    pub fn create_upload(&self, u: &UploadRow) -> Result<(), StoreError> {
        let cs_json = if u.part_checksums.is_empty() {
            String::new()
        } else {
            serde_json::to_string(&u.part_checksums).unwrap_or_default()
        };
        self.db
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO uploads (upload_id, mode, path, total_size, part_size, expected_revision, layout, new_size, status, created_at, expires_at, part_checksums)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'active', ?9, ?10, ?11)",
                rusqlite::params![
                    u.upload_id,
                    u.mode,
                    u.path,
                    u.total_size,
                    u.part_size,
                    u.expected_revision,
                    u.layout,
                    u.new_size,
                    u.created_at,
                    u.expires_at,
                    cs_json
                ],
            )
            .map_err(map_sqlite_err)?;
        Ok(())
    }

    pub fn get_upload(&self, id: &str) -> Option<UploadRow> {
        self.db
            .lock()
            .unwrap()
            .query_row(
                "SELECT upload_id, mode, path, total_size, part_size, expected_revision, layout, new_size, status, created_at, expires_at, part_checksums
                 FROM uploads WHERE upload_id = ?1",
                [id],
                |r| {
                    let raw_cs: String = r.get::<_, Option<String>>(11)?.unwrap_or_default();
                    let part_checksums: Vec<String> = if raw_cs.is_empty() {
                        Vec::new()
                    } else {
                        serde_json::from_str(&raw_cs).unwrap_or_default()
                    };
                    Ok(UploadRow {
                        upload_id: r.get(0)?,
                        mode: r.get(1)?,
                        path: r.get(2)?,
                        total_size: r.get(3)?,
                        part_size: r.get(4)?,
                        expected_revision: r.get(5)?,
                        layout: r.get(6)?,
                        new_size: r.get(7)?,
                        status: r.get(8)?,
                        created_at: r.get(9)?,
                        expires_at: r.get(10)?,
                        part_checksums,
                    })
                },
            )
            .ok()
    }

    pub fn list_uploads(&self, path: &str, status_filter: &str) -> Vec<UploadRow> {
        let sf = status_filter.to_ascii_lowercase();
        let internal_status = match sf.as_str() {
            "" | "uploading" | "active" => "active",
            "completed" => "completed",
            "aborted" => "aborted",
            other => other,
        };
        let conn = self.db.lock().unwrap();
        let mut stmt = match conn.prepare(
            "SELECT upload_id, mode, path, total_size, part_size, expected_revision, layout, new_size, status, created_at, expires_at, part_checksums
             FROM uploads WHERE path = ?1 AND status = ?2 ORDER BY created_at DESC",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        stmt.query_map(rusqlite::params![path, internal_status], |r| {
            let raw_cs: String = r.get::<_, Option<String>>(11)?.unwrap_or_default();
            let part_checksums: Vec<String> = if raw_cs.is_empty() {
                Vec::new()
            } else {
                serde_json::from_str(&raw_cs).unwrap_or_default()
            };
            Ok(UploadRow {
                upload_id: r.get(0)?,
                mode: r.get(1)?,
                path: r.get(2)?,
                total_size: r.get(3)?,
                part_size: r.get(4)?,
                expected_revision: r.get(5)?,
                layout: r.get(6)?,
                new_size: r.get(7)?,
                status: r.get(8)?,
                created_at: r.get(9)?,
                expires_at: r.get(10)?,
                part_checksums,
            })
        })
        .map(|rows| rows.flatten().collect())
        .unwrap_or_default()
    }

    pub fn set_upload_status(&self, id: &str, status: &str) {
        let _ = self.db.lock().unwrap().execute(
            "UPDATE uploads SET status = ?1 WHERE upload_id = ?2",
            rusqlite::params![status, id],
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_part(
        &self,
        id: &str,
        number: i64,
        size: i64,
        etag: &str,
        chunk: i64,
        off: i64,
        data: Option<&[u8]>,
    ) -> Result<(), StoreError> {
        self.db
            .lock()
            .unwrap()
            .execute(
                "INSERT INTO upload_parts (upload_id, number, size, etag, chunk, off, data)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(upload_id, number) DO UPDATE SET
                   size = excluded.size, etag = excluded.etag,
                   chunk = excluded.chunk, off = excluded.off, data = excluded.data",
                rusqlite::params![id, number, size, etag, chunk, off, data],
            )
            .map_err(StoreError::Db)?;
        Ok(())
    }

    pub fn parts_of(&self, id: &str) -> Vec<(i64, i64, String, i64, i64)> {
        let conn = self.db.lock().unwrap();
        let mut stmt = match conn.prepare(
            "SELECT number, size, etag, chunk, off FROM upload_parts WHERE upload_id = ?1 ORDER BY number",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        stmt.query_map([id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .map(|rows| rows.flatten().collect())
        .unwrap_or_default()
    }

    pub fn part_data(&self, id: &str, number: i64) -> Option<Vec<u8>> {
        self.db
            .lock()
            .unwrap()
            .query_row(
                "SELECT data FROM upload_parts WHERE upload_id = ?1 AND number = ?2",
                rusqlite::params![id, number],
                |r| r.get::<_, Option<Vec<u8>>>(0),
            )
            .ok()
            .flatten()
    }

    pub fn part_have_sizes(&self, id: &str) -> HashMap<i64, i64> {
        let conn = self.db.lock().unwrap();
        let mut stmt =
            match conn.prepare("SELECT number, size FROM upload_parts WHERE upload_id = ?1") {
                Ok(s) => s,
                Err(_) => return HashMap::new(),
            };
        stmt.query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))
            .map(|rows| rows.flatten().collect())
            .unwrap_or_default()
    }

    pub fn drop_parts(&self, id: &str) {
        let _ = self
            .db
            .lock()
            .unwrap()
            .execute("DELETE FROM upload_parts WHERE upload_id = ?1", [id]);
    }
}

// ------------------------------------------------------------- path & time utils

pub(crate) fn random_inode() -> String {
    let mut buf = [0u8; 16];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        use std::io::Read;
        let _ = f.read_exact(&mut buf);
    }
    hex::encode(buf)
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub fn now_secs() -> i64 {
    now_ns() / 1_000_000_000
}

pub fn now_millis() -> i64 {
    now_ns() / 1_000_000
}

pub fn canonicalize(p: &str, dir_hint: bool) -> Result<String, String> {
    if !p.starts_with('/') || p.contains('\\') || p.contains('\0') {
        return Err(format!("invalid path {p:?}"));
    }
    let wants_dir = dir_hint || p.ends_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop().ok_or_else(|| format!("invalid path {p:?}"))?;
            }
            s => parts.push(s),
        }
    }
    if parts.is_empty() {
        return Ok("/".to_string());
    }
    let joined = parts.join("/");
    Ok(if wants_dir {
        format!("/{joined}/")
    } else {
        format!("/{joined}")
    })
}

pub fn parent_path(p: &str) -> String {
    if p == "/" {
        return "/".to_string();
    }
    let trimmed = p.trim_end_matches('/');
    match trimmed.rfind('/') {
        Some(0) | None => "/".to_string(),
        Some(i) => format!("{}/", &trimmed[..i]),
    }
}

pub fn base_name(p: &str) -> String {
    p.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_paths() {
        assert_eq!(canonicalize("/a/b/../c", false).unwrap(), "/a/c");
        assert_eq!(canonicalize("/a/b/", true).unwrap(), "/a/b/");
        assert_eq!(canonicalize("/", true).unwrap(), "/");
        assert!(canonicalize("a/b", false).is_err());
        assert!(canonicalize("/a/../../b", false).is_err());
    }

    #[test]
    fn parents_and_bases() {
        assert_eq!(parent_path("/a/b/c.txt"), "/a/b/");
        assert_eq!(parent_path("/a/b/"), "/a/");
        assert_eq!(parent_path("/a/"), "/");
        assert_eq!(parent_path("/"), "/");
        assert_eq!(base_name("/a/b/c.txt"), "c.txt");
        assert_eq!(base_name("/a/b/"), "b");
    }

    #[test]
    fn tenant_roundtrip_inline() {
        let dir = std::env::temp_dir().join(format!(
            "d9-server-test-{}-{}",
            std::process::id(),
            now_ns()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let t = TenantDb::open(&dir, "test").unwrap();
        t.mkdir("/d/", 493).unwrap();
        let (rev, _) = t.put_file("/d/f.txt", b"hello", -1).unwrap();
        assert_eq!(rev, 1);
        let (data, n) = t.read_file("/d/f.txt").unwrap();
        assert_eq!(data, b"hello");
        assert_eq!(n.size, 5);
        assert!(matches!(
            t.put_file("/d/f.txt", b"x", 99),
            Err(StoreError::PathConflict)
        ));
        assert!(matches!(t.mkdir("/d/", 493), Err(StoreError::PathConflict)));
        t.mkdir("/d/sub/", 493).unwrap();
        t.put_file("/d/sub/g.txt", b"g", -1).unwrap();
        t.rename("/d/sub/", "/d/sub2/").unwrap();
        assert!(t.get_node("/d/sub/g.txt").is_err());
        let (_, m) = t.read_file("/d/sub2/g.txt").unwrap();
        assert_eq!(m.size, 1);
        t.delete_tree("/d/").unwrap();
        assert!(t.get_node("/d/f.txt").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rename_rejects_cross_type_destinations_and_reused_block_cancels_gc() {
        let dir = std::env::temp_dir().join(format!(
            "d9-server-rename-gc-{}-{}",
            std::process::id(),
            now_ns()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let t = TenantDb::open(&dir, "test").unwrap();

        t.mkdir("/dir/", 493).unwrap();
        t.put_file("/file", b"abc", -1).unwrap();
        assert!(matches!(
            t.rename("/file", "/dir"),
            Err(StoreError::PathConflict)
        ));
        assert!(matches!(
            t.rename("/dir/", "/file"),
            Err(StoreError::PathConflict)
        ));

        {
            let conn = t.db.lock().unwrap();
            TenantDb::ref_inc_tx(&conn, "blk-1", 64).unwrap();
            TenantDb::ref_dec_tx(&conn, "blk-1").unwrap();
            conn.execute(
                "UPDATE extent_block_gc SET available_at = 0 WHERE block_key = 'blk-1'",
                [],
            )
            .unwrap();
        }
        assert_eq!(t.expired_gc_blocks(), vec!["blk-1".to_string()]);
        {
            let conn = t.db.lock().unwrap();
            TenantDb::ref_inc_tx(&conn, "blk-1", 64).unwrap();
        }
        assert!(t.is_block_referenced("blk-1"));
        assert!(t.expired_gc_blocks().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
