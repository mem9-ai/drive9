// Wire-contract tests against the built-in server over real TCP: the fs
// domain, lifecycle, SSE semantics, batch ops, mount leases, journals, and the
// V1/V2 uploads family.
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use super::*;
use base64::Engine as _;
use sha2::Digest;

// test_app builds the built-in server's state over a fresh directory and
// registers one tenant, which the state-level tests drive directly.
fn test_app(tag: &str, tenant: &str, key: &str) -> (Arc<AppState>, Arc<TenantDb>, PathBuf) {
    let dir = tmpdir(tag);
    let meta = Meta::open(&dir).unwrap();
    meta.create_tenant(tenant, key).unwrap();
    let s3 = s3::open(dir.clone(), "http://127.0.0.1:9/s3".into()).unwrap();
    let state = Arc::new(AppState {
        dir: dir.clone(),
        public_base: "http://127.0.0.1:9".into(),
        inline_threshold: 1024,
        s3,
        meta,
        tenants: Mutex::new(HashMap::new()),
        hubs: Hubs::default(),
        mounts: MountRegistry::default(),
        journals: JournalStore::default(),
    });
    let t = state.tenant(tenant).unwrap();
    (state, t, dir)
}

fn http(addr: &str, req: String, body: &[u8]) -> (u16, String, Vec<u8>) {
    let mut c = TcpStream::connect(addr.trim_start_matches("http://")).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
    c.write_all(req.as_bytes()).unwrap();
    c.write_all(body).unwrap();
    let mut raw = Vec::new();
    c.read_to_end(&mut raw).unwrap();
    let head_end = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..head_end]).to_string();
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, head, raw[head_end + 4..].to_vec())
}

fn req(method: &str, path: &str, auth: Option<&str>, extra: &[(&str, &str)], body: &[u8]) -> String {
    let mut r = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(k) = auth {
        r.push_str(&format!("Authorization: Bearer {k}\r\n"));
    }
    for (k, v) in extra {
        r.push_str(&format!("{k}: {v}\r\n"));
    }
    r.push_str("\r\n");
    r
}

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "d9-srv-{tag}-{}-{}",
        std::process::id(),
        store::now_ns()
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn provision(addr: &str) -> String {
    let (st, _, b) = http(addr, req("POST", "/v1/provision", None, &[], &[]), &[]);
    assert_eq!(st, 202);
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    v["api_key"].as_str().unwrap().to_string()
}

fn header(raw: &str, name: &str) -> Option<String> {
    raw.lines().find_map(|l| {
        let (k, v) = l.split_once(": ")?;
        if k.eq_ignore_ascii_case(name) {
            Some(v.trim().to_string())
        } else {
            None
        }
    })
}

#[test]
fn http_contract_lifecycle_and_fs_domain() {
    let dir = tmpdir("core");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();

    let (st, _, _) = http(&addr, req("GET", "/healthz", None, &[], &[]), &[]);
    assert_eq!(st, 200);
    let (st, _, b) = http(&addr, req("GET", "/v1/fs/x", None, &[], &[]), &[]);
    assert_eq!((st, String::from_utf8_lossy(&b).contains("authentication required")), (401, true));
    let auth = provision(&addr);
    let (st, _, b) = http(&addr, req("GET", "/v1/status", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(v["status"], "active");
    assert!(v["tenant_id"].as_str().is_some_and(|s| !s.is_empty()));
    assert!(v["inline_threshold"].as_i64().unwrap() > 0);
    assert!(v["migration_capabilities"].is_object());
    assert!(v["storage_capabilities"].is_object());

    // decimal ?mode=448 (0o700) on mkdir
    let (st, _, _) = http(&addr, req("POST", "/v1/fs/api/priv?mkdir=1&mode=448", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let (st, h, b) = http(&addr, req("HEAD", "/v1/fs/api/priv", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert!(b.is_empty(), "HEAD must never write a response body");
    assert_eq!(header(&h, "x-dat9-mode"), Some("448".to_string()));

    let body = b"hello api case";
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/api/hello.txt", Some(&auth), &[], body), body);
    assert_eq!(st, 200);

    // HEAD validators + If-Match + If-Range
    let (st, h, head_body) = http(&addr, req("HEAD", "/v1/fs/api/hello.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert!(head_body.is_empty());
    let etag = header(&h, "etag").expect("strong ETag");
    assert!(etag.starts_with('"') && etag.ends_with('"'));
    assert_eq!(header(&h, "content-length"), Some("14".to_string()));
    assert_eq!(header(&h, "x-dat9-content-layout"), Some("single".to_string()));
    assert_eq!(header(&h, "x-dat9-storage-type"), Some("db9".to_string()));

    let (st, _, _) = http(
        &addr,
        req("GET", "/v1/fs/api/hello.txt", Some(&auth), &[("If-Match", "\"stale-etag\"")], &[]),
        &[],
    );
    assert_eq!(st, 412);
    let (st, _, _) = http(
        &addr,
        req("GET", "/v1/fs/api/hello.txt", Some(&auth), &[("If-Match", &etag)], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (st, _, b) = http(
        &addr,
        req("GET", "/v1/fs/api/hello.txt", Some(&auth), &[("Range", "bytes=0-4"), ("If-Range", "\"stale\"")], &[]),
        &[],
    );
    assert_eq!((st, b.as_slice()), (200, body.as_slice()));
    let (st, _, b) = http(
        &addr,
        req("GET", "/v1/fs/api/hello.txt", Some(&auth), &[("Range", "bytes=6-8"), ("If-Range", &etag)], &[]),
        &[],
    );
    assert_eq!((st, b.as_slice()), (206, b"api".as_slice()));

    // ?tasks on file -> 200 + X-Dat9-Tasks: 1; on dir -> 400; on missing -> 404
    let (st, h, b) = http(&addr, req("GET", "/v1/fs/api/hello.txt?tasks", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert_eq!(header(&h, "x-dat9-tasks"), Some("1".to_string()));
    let tv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(tv["path"], "/api/hello.txt");
    assert_eq!(tv["tasks"].as_array().unwrap().len(), 0);
    let (st, _, _) = http(&addr, req("GET", "/v1/fs/api/?tasks", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 400);
    let (st, _, _) = http(&addr, req("GET", "/v1/fs/api/missing.txt?tasks", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 404);

    let (st, _, _) = http(
        &addr,
        req("PUT", "/v1/fs/api/hello.txt", Some(&auth), &[("X-Dat9-Expected-Revision", "99")], b"other"),
        b"other",
    );
    assert_eq!(st, 409);

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/api/renamed.txt?rename=1", Some(&auth), &[("X-Dat9-Rename-Source", "/api/hello.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (st, _, _) = http(&addr, req("GET", "/v1/fs/api/hello.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 404);
    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/api/copied.txt?copy=1", Some(&auth), &[("X-Dat9-Copy-Source", "/api/renamed.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (st, _, _) = http(&addr, req("DELETE", "/v1/fs/api/", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 409);
    let (st, _, _) = http(&addr, req("DELETE", "/v1/fs/api/copied.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let (st, _, _) = http(&addr, req("DELETE", "/v1/fs/api/?recursive=1", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    // ?list on deleted directory prefix returns 200 {"entries": []}, while ?stat returns 404
    let (st, _, b) = http(&addr, req("GET", "/v1/fs/api/?list=1", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&b).unwrap()["entries"].as_array().unwrap().len(), 0);
    let (st, _, _) = http(&addr, req("GET", "/v1/fs/api/?stat=1", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 404);

    // oversized object rides the embedded rustfs: PUT ok, bytes read back
    let big = vec![7u8; (store::INLINE_THRESHOLD + 1) as usize];
    let (st, _, b) = http(&addr, req("PUT", "/v1/fs/big.bin", Some(&auth), &[], &big), &big);
    assert_eq!(st, 200, "big PUT: {}", String::from_utf8_lossy(&b));
    let (st, _, b) = http(&addr, req("GET", "/v1/fs/big.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, b.len()), (200, big.len()));

    let (st, _, _) = http(&addr, req("DELETE", "/v1/tenant", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let (st, _, _) = http(&addr, req("GET", "/v1/status", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 401);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn chmod_selector_updates_mode_and_stat_reads_it_back() {
    let dir = tmpdir("chmod");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let body = b"chmod target";
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/mode.txt", Some(&auth), &[], body), body);
    assert_eq!(st, 200);
    let (st, h, _) = http(&addr, req("HEAD", "/v1/fs/mode.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, header(&h, "x-dat9-mode")), (200, Some("420".to_string())));
    let rev_before = header(&h, "x-dat9-revision");

    let (st, _, b) = http(
        &addr,
        req("POST", "/v1/fs/mode.txt?chmod=1", Some(&auth), &[("Content-Type", "application/json")], br#"{"mode":420}"#),
        br#"{"mode":420}"#,
    );
    assert_eq!(st, 200, "chmod: {}", String::from_utf8_lossy(&b));
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/mode.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h, "x-dat9-mode"), Some("420".to_string()));
    assert_eq!(header(&h, "x-dat9-revision"), rev_before);

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/mode.txt?chmod=1", Some(&auth), &[], br#"{"mode":0}"#),
        br#"{"mode":0}"#,
    );
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/mode.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h, "x-dat9-mode"), Some("0".to_string()));

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/nope.txt?chmod=1", Some(&auth), &[], br#"{"mode":420}"#),
        br#"{"mode":420}"#,
    );
    assert_eq!(st, 404);
    let (st, _, _) = http(&addr, req("POST", "/v1/fs/mode.txt?chmod=1", Some(&auth), &[], b""), b"");
    assert_eq!(st, 400);

    let _ = http(&addr, req("DELETE", "/v1/tenant", Some(&auth), &[], &[]), &[]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn events_stream_initial_sync_replay_and_structural_reset() {
    let dir = tmpdir("events");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // seed write -> seq 1
    let b = b"seed";
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/e/a.txt", Some(&auth), &[], b), b);
    assert_eq!(st, 200);

    // subscribe with since=0 -> initial_sync reset + immediate heartbeat
    let mut c = TcpStream::connect(addr.trim_start_matches("http://")).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c.write_all(
        format!("GET /v1/events?since=0 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {auth}\r\n\r\n")
            .as_bytes(),
    )
    .unwrap();
    let mut got = String::new();
    let mut chunk = [0u8; 4096];
    loop {
        match c.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                got.push_str(&String::from_utf8_lossy(&chunk[..n]));
                if got.contains("event: reset") && got.contains("event: heartbeat") {
                    break;
                }
            }
        }
    }
    assert!(got.contains("\"reason\":\"initial_sync\""), "initial_sync missing:\n{got}");
    assert!(got.contains("event: heartbeat"), "immediate heartbeat missing:\n{got}");

    // live write on the open stream carries actor attribution -> seq 2; structural mkdir -> seq 3
    let b2 = b"live";
    let _ = http(&addr, req("PUT", "/v1/fs/e/b.txt", Some(&auth), &[("X-Dat9-Actor", "mount-7")], b2), b2);
    let _ = http(&addr, req("POST", "/v1/fs/e/sub?mkdir=1", Some(&auth), &[], &[]), &[]);
    let mut got_live = String::new();
    loop {
        match c.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                got_live.push_str(&String::from_utf8_lossy(&chunk[..n]));
                if got_live.contains("mount-7") && got_live.contains("structural_change") {
                    break;
                }
            }
        }
    }
    assert!(got_live.contains("\"actor\":\"mount-7\""), "actor missing:\n{got_live}");
    assert!(got_live.contains("\"reason\":\"structural_change\""), "structural reset missing:\n{got_live}");

    // reconnect with since=1 -> replays seq 2 (file_changed /e/b.txt) + seq 3 (reset)
    let mut c2 = TcpStream::connect(addr.trim_start_matches("http://")).unwrap();
    c2.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    c2.write_all(
        format!("GET /v1/events?since=1 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {auth}\r\n\r\n").as_bytes(),
    )
    .unwrap();
    let mut replayed = String::new();
    loop {
        match c2.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                replayed.push_str(&String::from_utf8_lossy(&chunk[..n]));
                if replayed.contains("event: heartbeat") && replayed.contains("/e/b.txt") {
                    break;
                }
            }
        }
    }
    assert!(replayed.contains("event: file_changed"), "replayed file_changed missing:\n{replayed}");
    assert!(replayed.contains("\"/e/b.txt\""), "replayed path missing:\n{replayed}");
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn uploads_v1_roundtrip_supersede_and_resume() {
    let dir = tmpdir("v1up");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // initiate + part PUT + complete
    let body = br#"{"path":"/u/big.bin","total_size":10,"part_checksums":["a"]}"#;
    let (st, _, b) = http(&addr, req("POST", "/v1/uploads/initiate", Some(&auth), &[], body), body);
    assert_eq!(st, 202);
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    let id = v["upload_id"].as_str().unwrap().to_string();

    // list active uploads
    let (st, _, b) = http(&addr, req("GET", "/v1/uploads?path=/u/big.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&b).unwrap()["uploads"].as_array().unwrap().len(), 1);

    // resume without checksums -> 400; with checksums -> 200
    let (st, _, _) = http(&addr, req("POST", &format!("/v1/uploads/{id}/resume"), Some(&auth), &[], b"{}"), b"{}");
    assert_eq!(st, 400);
    let rb = br#"{"part_checksums":["a"]}"#;
    let (st, _, _) = http(&addr, req("POST", &format!("/v1/uploads/{id}/resume"), Some(&auth), &[], rb), rb);
    assert_eq!(st, 200);

    let part = b"0123456789";
    let (st, h, _) = http(
        &addr,
        req("PUT", &format!("/v1/uploads/{id}/part/1"), Some(&auth), &[], part),
        part,
    );
    assert_eq!((st, h.to_lowercase().contains("etag:")), (200, true));
    let (st, _, b) = http(&addr, req("POST", &format!("/v1/uploads/{id}/complete"), Some(&auth), &[], b"{}"), b"{}");
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let (st, _, b) = http(&addr, req("GET", "/v1/fs/u/big.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, b.as_slice()), (200, part.as_slice()));
    // re-complete on finished session -> 409 (ErrUploadNotActive)
    let (st, _, _) = http(&addr, req("POST", &format!("/v1/uploads/{id}/complete"), Some(&auth), &[], b"{}"), b"{}");
    assert_eq!(st, 409);

    // supersede on re-initiate + DELETE abort
    let body2 = br#"{"path":"/u/x.bin","total_size":5,"part_checksums":["a"]}"#;
    let (_, _, b1) = http(&addr, req("POST", "/v1/uploads/initiate", Some(&auth), &[], body2), body2);
    let old_id = serde_json::from_slice::<serde_json::Value>(&b1).unwrap()["upload_id"].as_str().unwrap().to_string();
    let (_, _, b2) = http(&addr, req("POST", "/v1/uploads/initiate", Some(&auth), &[], body2), body2);
    let new_id = serde_json::from_slice::<serde_json::Value>(&b2).unwrap()["upload_id"].as_str().unwrap().to_string();
    let (st, _, _) = http(&addr, req("POST", &format!("/v1/uploads/{old_id}/resume"), Some(&auth), &[], rb), rb);
    assert_eq!(st, 409, "superseded upload must reject resume with 409");
    let (st, _, _) = http(&addr, req("DELETE", &format!("/v1/uploads/{new_id}"), Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let (st, _, _) = http(&addr, req("POST", &format!("/v1/uploads/{new_id}/complete"), Some(&auth), &[], b"{}"), b"{}");
    assert_eq!(st, 409);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn uploads_v2_extent_contract() {
    let dir = tmpdir("v2ext");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let data = b"0123456789abcdef".repeat(300); // 4800 bytes -> 1 part
    let sum = hex::encode(sha2::Sha256::digest(&data));
    let body = format!(r#"{{"path":"/x/a.bin","total_size":{},"layout":"extent"}}"#, data.len());
    let (st, _, b) = http(&addr, req("POST", "/v2/uploads/initiate", Some(&auth), &[], body.as_bytes()), body.as_bytes());
    assert_eq!(st, 202, "{}", String::from_utf8_lossy(&b));
    let v: serde_json::Value = serde_json::from_slice(&b).unwrap();
    let id = v["upload_id"].as_str().unwrap().to_string();
    assert_eq!(v["total_parts"].as_i64().unwrap(), 1);
    let pb = format!(r#"{{"part_number":1,"checksum":{{"algorithm":"sha256","value":"{sum}"}}}}"#);
    let (st, _, b) = http(
        &addr,
        req("POST", &format!("/v2/uploads/{id}/presign"), Some(&auth), &[], pb.as_bytes()),
        pb.as_bytes(),
    );
    assert_eq!(st, 200, "presign: {}", String::from_utf8_lossy(&b));
    let pv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    if !pv["skip_upload"].as_bool().unwrap_or(false) {
        put_presigned(pv["url"].as_str().unwrap(), &pv["headers"], &data);
    }
    let cb = format!(r#"{{"parts":[{{"number":1,"etag":"{sum}"}}]}}"#);
    let (st, _, b) = http(
        &addr,
        req("POST", &format!("/v2/uploads/{id}/complete"), Some(&auth), &[], cb.as_bytes()),
        cb.as_bytes(),
    );
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let cv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(cv["status"], "completed");
    assert!(cv["resource_id"].as_str().is_some_and(|s| !s.is_empty()));

    let (st, h, _) = http(&addr, req("HEAD", "/v1/fs/x/a.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert_eq!(header(&h, "x-dat9-content-layout").as_deref(), Some("extent"));
    assert_eq!(header(&h, "x-dat9-storage-type").as_deref(), Some("extent"));
    assert_eq!(header(&h, "x-dat9-revision").as_deref(), Some("1"));
    let etag = header(&h, "etag").expect("etag on HEAD");

    // A plain GET returns the extent bytes inline (no plan opt-in required),
    // carrying the layout, the storage type and the full length.
    let (st, h, b) = http(&addr, req("GET", "/v1/fs/x/a.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert_eq!(header(&h, "x-dat9-content-layout").as_deref(), Some("extent"));
    assert_eq!(header(&h, "x-dat9-storage-type").as_deref(), Some("extent"));
    assert_eq!(
        header(&h, "x-dat9-extent-length").as_deref(),
        Some(data.len().to_string().as_str())
    );
    assert_eq!(header(&h, "x-dat9-revision").as_deref(), Some("1"));
    assert_eq!(header(&h, "accept-ranges").as_deref(), Some("bytes"));
    assert_eq!(header(&h, "etag").as_deref(), Some(etag.as_str()));
    assert_eq!(b, data);

    // Ranges apply to the inline bytes like the classic path.
    let (st, h, b) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("Range", "bytes=2-5")], &[]),
        &[],
    );
    assert_eq!(st, 206, "{}", String::from_utf8_lossy(&b));
    assert_eq!(b, &data[2..=5]);
    assert_eq!(header(&h, "content-length").as_deref(), Some("4"));
    assert_eq!(
        header(&h, "content-range").as_deref(),
        Some(format!("bytes 2-5/{}", data.len()).as_str())
    );
    assert_eq!(header(&h, "x-dat9-content-layout").as_deref(), Some("extent"));
    assert_eq!(
        header(&h, "x-dat9-extent-length").as_deref(),
        Some(data.len().to_string().as_str())
    );
    // A resumable reader revalidates a partial body, so the 206 carries the
    // same validators as the full read.
    assert_eq!(header(&h, "etag").as_deref(), Some(etag.as_str()));
    assert_eq!(header(&h, "accept-ranges").as_deref(), Some("bytes"));

    // An unsatisfiable range is still a 416 on the inline path, and the error
    // still names the generation it was evaluated for.
    let (st, h, _) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("Range", "bytes=99999-")], &[]),
        &[],
    );
    assert_eq!(st, 416);
    assert_eq!(
        header(&h, "content-range").as_deref(),
        Some(format!("bytes */{}", data.len()).as_str())
    );
    assert_eq!(header(&h, "etag").as_deref(), Some(etag.as_str()));

    // A 412 carries the same validators.
    let (st, h, _) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("If-Match", "\"stale\"")], &[]),
        &[],
    );
    assert_eq!(st, 412);
    assert_eq!(header(&h, "etag").as_deref(), Some(etag.as_str()));

    // A range unit this server does not implement is ignored, not refused: the
    // real server serves the whole representation (200, no Content-Range).
    let (st, h, b) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("Range", "chunks=0-1")], &[]),
        &[],
    );
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert_eq!(b, data);
    assert_eq!(header(&h, "content-range"), None);

    // A satisfiable range that happens to cover the whole file is still a 206.
    let (st, h, b) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("Range", "bytes=0-")], &[]),
        &[],
    );
    assert_eq!(st, 206, "{}", String::from_utf8_lossy(&b));
    assert_eq!(b, data);
    assert_eq!(
        header(&h, "content-range").as_deref(),
        Some(format!("bytes 0-{}/{}", data.len() - 1, data.len()).as_str())
    );

    // An empty file is a 200 with no body, never a window of one zero byte.
    let (st, _, b) = http(&addr, req("PUT", "/v1/fs/x/empty.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200, "create empty file: {}", String::from_utf8_lossy(&b));
    let (st, h, b) = http(&addr, req("GET", "/v1/fs/x/empty.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    assert!(b.is_empty(), "empty body = {} bytes", b.len());
    assert_eq!(header(&h, "content-length").as_deref(), Some("0"));
    assert_eq!(header(&h, "content-range"), None);

    let (st, _, b) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("X-Dat9-Extent-Read-Plan", "1")], &[]),
        &[],
    );
    assert_eq!(st, 206, "{}", String::from_utf8_lossy(&b));
    let plan: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(plan["size"].as_i64().unwrap(), data.len() as i64);
    assert_eq!(plan["revision"].as_i64(), Some(1));
    let blocks = plan["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0]["length"].as_i64().unwrap(), data.len() as i64);
    assert_eq!(blocks[0]["block_key"].as_str(), Some(sum.as_str()));
    assert!(!blocks[0].get("zero").unwrap_or(&serde_json::json!(false)).as_bool().unwrap());
    assert!(!blocks[0]["url"].as_str().unwrap_or("").is_empty());

    let (st, _, b) = http(
        &addr,
        req("GET", "/v1/fs/x/a.bin", Some(&auth), &[("X-Dat9-Extent-Read-Plan", "1"), ("Range", "bytes=10-25")], &[]),
        &[],
    );
    assert_eq!(st, 206);
    let plan: serde_json::Value = serde_json::from_slice(&b).unwrap();
    let blocks = plan["blocks"].as_array().unwrap();
    assert_eq!((blocks[0]["file_offset"].as_i64().unwrap(), blocks[0]["length"].as_i64().unwrap(), blocks[0]["block_offset"].as_i64().unwrap()), (10, 16, 10));

    let body = r#"{"path":"/x/a.bin","total_size":8}"#;
    let (st, _, _) = http(&addr, req("POST", "/v2/uploads/initiate", Some(&auth), &[], body.as_bytes()), body.as_bytes());
    assert_eq!(st, 409);

    let patch = b"inserted-by-patch";
    let psum = hex::encode(sha2::Sha256::digest(patch));
    let pb = format!(
        r#"{{"new_size":{},"expected_revision":1,"dirty_blocks":[{{"chunk":0,"off":512,"size":{},"checksum":"{psum}"}}]}}"#,
        data.len(),
        patch.len()
    );
    let (st, _, b) = http(&addr, req("PATCH", "/v1/fs/x/a.bin", Some(&auth), &[], pb.as_bytes()), pb.as_bytes());
    assert_eq!(st, 202, "{}", String::from_utf8_lossy(&b));
    let pv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    let pid = pv["upload_id"].as_str().unwrap().to_string();
    if !pv["blocks"][0]["skip_upload"].as_bool().unwrap_or(false) {
        put_presigned(pv["blocks"][0]["url"].as_str().unwrap(), &pv["blocks"][0]["headers"], patch);
    }
    let cb = format!(
        r#"{{"parts":[{{"number":1,"etag":"{psum}","chunk":0,"off":512,"size":{}}}]}}"#,
        patch.len()
    );
    let (st, _, b) = http(
        &addr,
        req("POST", &format!("/v2/uploads/{pid}/complete"), Some(&auth), &[], cb.as_bytes()),
        cb.as_bytes(),
    );
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/x/a.bin", Some(&auth), &[], &[]), &[]);
    assert!(h.to_lowercase().contains("x-dat9-revision: 2"));
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn batch_routes_mounts_journals_and_percent_encoded_paths() {
    let dir = tmpdir("surfaces");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // wrong method -> 405
    let (st, _, _) = http(&addr, req("GET", "/v1/fs:batch-stat", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 405);

    // batch-write -> batch-stat -> batch-read-small
    let c1 = base64::engine::general_purpose::STANDARD.encode(b"alpha");
    let c2 = base64::engine::general_purpose::STANDARD.encode(b"bravo-longer");
    let bw = serde_json::json!({
        "items": [
            {"path": "/b/a.txt", "data": c1, "expected_revision": 0, "mode": 416, "hasMode": true},
            {"path": "/b/b.txt", "data": c2}
        ]
    })
    .to_string();
    let (st, _, b) = http(&addr, req("POST", "/v1/fs:batch-write", Some(&auth), &[], bw.as_bytes()), bw.as_bytes());
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let bwv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(bwv["results"][0]["status"], 200);
    assert_eq!(bwv["results"][1]["status"], 200);

    let bs = br#"{"paths":["/b/a.txt","/b/missing.txt"],"include_checksum":true}"#;
    let (st, _, b) = http(&addr, req("POST", "/v1/fs:batch-stat", Some(&auth), &[], bs), bs);
    assert_eq!(st, 200);
    let bsv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(bsv["results"][0]["status"], 200);
    assert_eq!(bsv["results"][0]["mode"], 416);
    assert_eq!(bsv["results"][0]["checksum_sha256"].as_str().unwrap().len(), 64);
    assert_eq!(bsv["results"][1]["status"], 404);

    let br = br#"{"paths":["/b/a.txt","/b/b.txt"],"max_bytes":8}"#;
    let (st, _, b) = http(&addr, req("POST", "/v1/fs:batch-read-small", Some(&auth), &[], br), br);
    assert_eq!(st, 200);
    let brv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(brv["results"][0]["status"], 200);
    assert_eq!(brv["results"][1]["status"], 413);

    // percent-encoded unicode + '#' + '?' path + base64url copy header
    let src_url = "/v1/fs/enc/%E4%B8%AD%E6%96%87%20%23%3F.txt";
    let (st, _, _) = http(&addr, req("PUT", src_url, Some(&auth), &[], b"utf8-ok"), b"utf8-ok");
    assert_eq!(st, 200);
    let raw_src = "/enc/中文 #?.txt";
    let b64_src = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw_src.as_bytes());
    let (st, _, b) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/enc/copied.txt?copy=1",
            Some(&auth),
            &[("X-Dat9-Copy-Source", &b64_src), ("X-Dat9-Path-Encoding", "base64url")],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let (st, _, got) = http(&addr, req("GET", "/v1/fs/enc/copied.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, got.as_slice()), (200, b"utf8-ok".as_slice()));

    // mount leases
    let mb = br#"{"mount_id":"m-1","mount_point":"/mnt/ws","host":"h1","mode":"read_write","ttl_seconds":60}"#;
    let (st, _, b) = http(&addr, req("POST", "/v1/mounts", Some(&auth), &[], mb), mb);
    assert_eq!(st, 200);
    let mv: serde_json::Value = serde_json::from_slice(&b).unwrap();
    let mid = mv["mount_id"].as_str().unwrap().to_string();
    let hb = br#"{"ttl_seconds":120}"#;
    let (st, _, _) = http(&addr, req("POST", &format!("/v1/mounts/{mid}/heartbeat"), Some(&auth), &[], hb), hb);
    assert_eq!(st, 200);
    let (st, _, _) = http(&addr, req("DELETE", &format!("/v1/mounts/{mid}"), Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 204);
    let (st, _, _) = http(&addr, req("GET", &format!("/v1/mounts/{mid}"), Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 404);
    let (st, _, _) = http(&addr, req("DELETE", &format!("/v1/mounts/{mid}"), Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 204);

    // journals + idempotency + verify + search
    let jb = br#"{"journal_id":"agent-run","kind":"agent","labels":[{"key":"env","value":"ci"},{"key":"role","value":"worker"}]}"#;
    let (st, _, _) = http(&addr, req("POST", "/v1/journals", Some(&auth), &[], jb), jb);
    assert_eq!(st, 200);
    let eb = br#"{"type":"tool.call.completed","status":"ok","summary":{"cmd":"hello"}}"#;
    let (st, _, b1) = http(
        &addr,
        req("POST", "/v1/journals/agent-run/entries", Some(&auth), &[("Idempotency-Key", "k1")], eb),
        eb,
    );
    assert_eq!(st, 200);
    let (st, _, b2) = http(
        &addr,
        req("POST", "/v1/journals/agent-run/entries", Some(&auth), &[("Idempotency-Key", "k1")], eb),
        eb,
    );
    assert_eq!(st, 200);
    let v1: serde_json::Value = serde_json::from_slice(&b1).unwrap();
    let v2: serde_json::Value = serde_json::from_slice(&b2).unwrap();
    assert_eq!(v1["head_hash"], v2["head_hash"], "Idempotency-Key replay must preserve head_hash");
    let (st, _, vb) = http(&addr, req("GET", "/v1/journals/agent-run/verify", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let vv: serde_json::Value = serde_json::from_slice(&vb).unwrap();
    assert_eq!(vv["ok"], true);
    assert_eq!(vv["projection_ok"], true);
    let (st, _, sb) = http(&addr, req("GET", "/v1/journal-entries?meta=env%3Dci&meta=role%3Dworker", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert_eq!(String::from_utf8_lossy(&sb).lines().count(), 1);
    let (st, _, _) = http(&addr, req("GET", "/v1/journal-entries?meta=badmeta", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 400);

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// PUT bytes to a presigned rustfs URL honoring its signed headers.
fn put_presigned(url: &str, headers: &serde_json::Value, bytes: &[u8]) {
    let uri = url.trim_start_matches("http://");
    let (host, path) = uri.split_once('/').unwrap();
    let mut req = format!("PUT /{path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\n", bytes.len());
    if let Some(h) = headers.as_object() {
        for (k, v) in h {
            req.push_str(&format!("{k}: {}\r\n", v.as_str().unwrap_or("")));
        }
    }
    req.push_str("Connection: close\r\n\r\n");
    let mut c = TcpStream::connect(host).unwrap();
    c.set_read_timeout(Some(Duration::from_secs(120))).unwrap();
    c.write_all(req.as_bytes()).unwrap();
    c.write_all(bytes).unwrap();
    let mut raw = Vec::new();
    c.read_to_end(&mut raw).unwrap();
    let status: u16 = String::from_utf8_lossy(&raw)
        .split("\r\n")
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if status != 200 {
        let body = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|i| String::from_utf8_lossy(&raw[i + 4..]).to_string())
            .unwrap_or_default();
        panic!("presigned PUT failed: HTTP {status} || body: {body} || full: {}", String::from_utf8_lossy(&raw));
    }
}

#[test]
fn rename_and_hardlink_keep_the_revision_stable() {
    let dir = tmpdir("revstable");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let body = b"revision stability";
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/a.txt", Some(&auth), &[], body), body);
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/a.txt", Some(&auth), &[], &[]), &[]);
    let rev = header(&h, "x-dat9-revision").expect("revision header");

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/b.txt?rename=1", Some(&auth), &[("X-Dat9-Rename-Source", "/a.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/b.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h, "x-dat9-revision"), Some(rev.clone()));

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/linked.txt?hardlink=1", Some(&auth), &[("X-Dat9-Hardlink-Source", "/b.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let body2 = b"a newer image";
    let (st, _, _) = http(
        &addr,
        req("PUT", "/v1/fs/b.txt", Some(&auth), &[("X-Dat9-Expected-Revision", &rev)], body2),
        body2,
    );
    assert_eq!(st, 200, "CAS at the pre-rename base must succeed");
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/b.txt", Some(&auth), &[], &[]), &[]);
    let rev2 = header(&h, "x-dat9-revision").expect("revision header");
    let (_, _, list) = http(&addr, req("GET", "/v1/fs/?list=1", Some(&auth), &[], &[]), &[]);
    let v: serde_json::Value = serde_json::from_slice(&list).unwrap();
    let alias = v["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["name"] == "linked.txt")
        .expect("alias entry");
    assert_eq!(alias["revision"].to_string(), rev2);

    let _ = http(&addr, req("DELETE", "/v1/tenant", Some(&auth), &[], &[]), &[]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hardlink_shares_the_resource_id_across_names() {
    let dir = tmpdir("resid");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let body = b"shared inode";
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/orig.txt", Some(&auth), &[], body), body);
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/orig.txt", Some(&auth), &[], &[]), &[]);
    let orig_id = header(&h, "x-dat9-resource-id").expect("resource id");

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/alias.txt?hardlink=1", Some(&auth), &[("X-Dat9-Hardlink-Source", "/orig.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/alias.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h, "x-dat9-resource-id"), Some(orig_id.clone()));

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/alias2.txt?hardlink=1", Some(&auth), &[("X-Dat9-Hardlink-Source", "/alias.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/alias2.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h, "x-dat9-resource-id"), Some(orig_id));

    let _ = http(&addr, req("DELETE", "/v1/tenant", Some(&auth), &[], &[]), &[]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn writes_through_a_hardlink_alias_land_on_the_master() {
    let dir = tmpdir("aliaswrite");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let body = b"v1";
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/master.txt", Some(&auth), &[], body), body);
    assert_eq!(st, 200);
    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/link.txt?hardlink=1", Some(&auth), &[("X-Dat9-Hardlink-Source", "/master.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);

    let body2 = b"v2 through the link";
    let (st, _, b) = http(&addr, req("PUT", "/v1/fs/link.txt", Some(&auth), &[], body2), body2);
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let (_, _, got) = http(&addr, req("GET", "/v1/fs/master.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(got.as_slice(), body2.as_slice(), "master must see the alias write");
    let (_, _, got) = http(&addr, req("GET", "/v1/fs/link.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(got.as_slice(), body2.as_slice());

    let (_, hm, _) = http(&addr, req("HEAD", "/v1/fs/master.txt", Some(&auth), &[], &[]), &[]);
    let (_, hl, _) = http(&addr, req("HEAD", "/v1/fs/link.txt", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&hm, "x-dat9-revision"), header(&hl, "x-dat9-revision"));

    let _ = http(&addr, req("DELETE", "/v1/tenant", Some(&auth), &[], &[]), &[]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn inline_threshold_restart_and_single_blob_patch() {
    let dir = tmpdir("patch_storage_class");
    // Phase 1: high threshold (256 KiB) stores 100 KiB inline (db9).
    let server = Server::start_with_threshold(None, &dir, 262_144).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let (_, _, st_body) = http(&addr, req("GET", "/v1/status", Some(&auth), &[], &[]), &[]);
    let st_v: Value = serde_json::from_slice(&st_body).unwrap();
    assert_eq!(st_v["inline_threshold"].as_i64(), Some(262_144));

    let seed: Vec<u8> = (0..102_400usize).map(|i| (i % 251) as u8).collect();
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/seed.bin", Some(&auth), &[], &seed), &seed);
    assert_eq!(st, 200);
    let (_, h, _) = http(&addr, req("HEAD", "/v1/fs/seed.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h, "x-dat9-storage-type"), Some("db9".into()));
    drop(server);

    // Phase 2: restart against same dir with lower threshold (50 KiB).
    let server = Server::start_with_threshold(None, &dir, 51_200).unwrap();
    let addr = server.addr();
    let (_, _, st_body2) = http(&addr, req("GET", "/v1/status", Some(&auth), &[], &[]), &[]);
    let st_v2: Value = serde_json::from_slice(&st_body2).unwrap();
    assert_eq!(st_v2["inline_threshold"].as_i64(), Some(51_200));

    // Existing db9 object still reports db9 on HEAD, and single-blob PATCH rejects with 400.
    let (_, h2, _) = http(&addr, req("HEAD", "/v1/fs/seed.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h2, "x-dat9-storage-type"), Some("db9".into()));
    let patch_body = br#"{"new_size":102400,"dirty_parts":[1],"part_size":65536,"expected_revision":1}"#;
    let (pst, _, pbytes) = http(
        &addr,
        req("PATCH", "/v1/fs/seed.bin", Some(&auth), &[("Content-Type", "application/json")], patch_body),
        patch_body,
    );
    assert_eq!(pst, 400);
    let pv: Value = serde_json::from_slice(&pbytes).unwrap();
    assert_eq!(pv["code"].as_str(), Some("patch_unsupported_target"));

    // Full PUT heals object to S3 (>= 51_200), after which single-blob PATCH succeeds.
    let (st2, _, _) = http(&addr, req("PUT", "/v1/fs/seed.bin", Some(&auth), &[], &seed), &seed);
    assert_eq!(st2, 200);
    let (_, h3, _) = http(&addr, req("HEAD", "/v1/fs/seed.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(header(&h3, "x-dat9-storage-type"), Some("s3".into()));

    let patch_s3 = br#"{"new_size":102400,"dirty_parts":[2],"part_size":65536,"expected_revision":2}"#;
    let (pst2, _, pbytes2) = http(
        &addr,
        req("PATCH", "/v1/fs/seed.bin", Some(&auth), &[("Content-Type", "application/json")], patch_s3),
        patch_s3,
    );
    assert_eq!(pst2, 202, "{}", String::from_utf8_lossy(&pbytes2));
    let plan: Value = serde_json::from_slice(&pbytes2).unwrap();
    let uid = plan["upload_id"].as_str().unwrap();
    assert_eq!(plan["copied_parts"], json!([1]));
    let new_tail = vec![0xABu8; 102_400 - 65_536];
    let (ust, _, _) = http(
        &addr,
        req("PUT", &format!("/v1/uploads/{uid}/part/2"), None, &[], &new_tail),
        &new_tail,
    );
    assert_eq!(ust, 200);
    let (cst, _, _) = http(
        &addr,
        req("POST", &format!("/v1/uploads/{uid}/complete"), Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(cst, 200);

    let (_, _, got) = http(&addr, req("GET", "/v1/fs/seed.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(&got[..65_536], &seed[..65_536]);
    assert_eq!(&got[65_536..], new_tail.as_slice());

    // Inline file rejects ?append with 400 ("file is not S3-stored:") so SDKs fall back to rewrite.
    let small = b"head";
    let (sst, _, _) = http(&addr, req("PUT", "/v1/fs/small.txt", Some(&auth), &[], small), small);
    assert_eq!(sst, 200);
    let app_inline = br#"{"append_size":4,"part_size":65536,"expected_revision":1}"#;
    let (ast, _, abytes) = http(
        &addr,
        req("POST", "/v1/fs/small.txt?append", Some(&auth), &[("Content-Type", "application/json")], app_inline),
        app_inline,
    );
    assert_eq!(ast, 400);
    let av: Value = serde_json::from_slice(&abytes).unwrap();
    assert!(av["error"].as_str().unwrap_or("").starts_with("file is not S3-stored:"));

    // S3-backed file returns 202 AppendPlan with copied prefix part and overlapping tail upload_part.
    let app_s3 = br#"{"append_size":10,"part_size":65536,"expected_revision":3}"#;
    let (ast2, _, abytes2) = http(
        &addr,
        req("POST", "/v1/fs/seed.bin?append", Some(&auth), &[("Content-Type", "application/json")], app_s3),
        app_s3,
    );
    assert_eq!(ast2, 202, "{}", String::from_utf8_lossy(&abytes2));
    let aplan: Value = serde_json::from_slice(&abytes2).unwrap();
    assert_eq!(aplan["base_size"].as_i64(), Some(102_400));
    assert_eq!(aplan["copied_parts"], json!([1]));
    let auid = aplan["upload_id"].as_str().unwrap();
    let up = &aplan["upload_parts"][0];
    assert_eq!(up["number"].as_i64(), Some(2));
    assert_eq!(up["size"].as_i64(), Some(102_400 - 65_536 + 10));
    assert_eq!(
        up["read_headers"]["Range"].as_str(),
        Some("bytes=65536-102399")
    );
    let mut merged_part2 = new_tail.clone();
    merged_part2.extend_from_slice(b"0123456789");
    let (ust2, _, _) = http(
        &addr,
        req("PUT", &format!("/v1/uploads/{auid}/part/2"), None, &[], &merged_part2),
        &merged_part2,
    );
    assert_eq!(ust2, 200);
    let (cst2, _, _) = http(
        &addr,
        req("POST", &format!("/v1/uploads/{auid}/complete"), Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(cst2, 200);
    let (_, _, got2) = http(&addr, req("GET", "/v1/fs/seed.bin", Some(&auth), &[], &[]), &[]);
    assert_eq!(got2.len(), 102_410);
    assert_eq!(&got2[102_400..], b"0123456789");

    let _ = http(&addr, req("DELETE", "/v1/tenant", Some(&auth), &[], &[]), &[]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn proxy_presign_s3_safety_dir_hardlink_promotion_and_extent_grep() {
    let dir = tmpdir("proxy_s3_grep");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let proxy = crate::injector::Proxy::start(&addr, &dir).unwrap();
    let paddr = proxy.addr.clone();
    let auth = provision(&paddr);

    // 1. S3 path traversal (`..`) rejected with 400; ListObjectsV2 returns content SHA-256 ETag.
    let (st, _, _) = http(&paddr, req("PUT", "/s3/drive9/../escape.txt", None, &[], b"no"), b"no");
    assert_eq!(st, 400);
    let obj_payload = b"real-s3-content";
    let (st, _, _) = http(&paddr, req("PUT", "/s3/drive9/sub/k1.txt", None, &[], obj_payload), obj_payload);
    assert_eq!(st, 200);
    let (st, _, xml) = http(&paddr, req("GET", "/s3/drive9?prefix=sub/", None, &[], &[]), &[]);
    assert_eq!(st, 200);
    let want_etag = hex::encode(sha2::Sha256::digest(obj_payload));
    assert!(
        String::from_utf8_lossy(&xml).contains(&want_etag),
        "ListObjectsV2 must emit real content SHA-256 ETag"
    );

    // 2. Proxy-routed V2 extent upload presigns URLs through proxy port, and fs_grep finds text inside extent!
    // The payload ends with the second needle so a grep window that stops
    // short of the last byte cannot match it.
    let ext_bytes = b"needle-inside-extent-file\nsecond-line\nneedle-at-eof";
    let ext_sum = hex::encode(sha2::Sha256::digest(ext_bytes));
    let ib = format!(
        r#"{{"path":"/ext/log.txt","total_size":{},"layout":"extent"}}"#,
        ext_bytes.len()
    );
    let bearer = format!("Bearer {auth}");
    let (st, _, b) = crate::tools::http_request(
        "POST",
        &format!("{paddr}/v2/uploads/initiate"),
        &[("Authorization", &bearer)],
        ib.as_bytes(),
        Duration::from_secs(10),
    )
    .map(|r| (r.status, r.headers, r.body))
    .unwrap();
    assert_eq!(st, 202);
    let uid = serde_json::from_slice::<Value>(&b).unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_string();
    let pb = format!(r#"{{"part_number":1,"checksum":{{"algorithm":"sha256","value":"{ext_sum}"}}}}"#);
    let pres = crate::tools::http_request(
        "POST",
        &format!("{paddr}/v2/uploads/{uid}/presign"),
        &[("Authorization", &bearer)],
        pb.as_bytes(),
        Duration::from_secs(10),
    )
    .unwrap();
    assert_eq!(pres.status, 200);
    let pv: Value = serde_json::from_slice(&pres.body).unwrap();
    let presigned_url = pv["url"].as_str().unwrap();
    assert!(
        presigned_url.starts_with(&paddr),
        "presigned URL {presigned_url} must route through proxy {paddr}"
    );
    put_presigned(presigned_url, &pv["headers"], ext_bytes);
    let cb = format!(r#"{{"parts":[{{"number":1,"etag":"{ext_sum}"}}]}}"#);
    let comp = crate::tools::http_request(
        "POST",
        &format!("{paddr}/v2/uploads/{uid}/complete"),
        &[("Authorization", &bearer)],
        cb.as_bytes(),
        Duration::from_secs(10),
    )
    .unwrap();
    assert_eq!(comp.status, 200);

    let (st, _, gb) = http(&paddr, req("GET", "/v1/fs/ext/?grep=needle-inside-extent", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let gv: Value = serde_json::from_slice(&gb).unwrap();
    assert_eq!(gv.as_array().unwrap().len(), 1);
    assert_eq!(gv[0]["path"], "/ext/log.txt");
    let (st, _, gb) = http(&paddr, req("GET", "/v1/fs/ext/?grep=needle-at-eof", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let gv: Value = serde_json::from_slice(&gb).unwrap();
    assert_eq!(gv.as_array().unwrap().len(), 1, "a match in the last byte must be found");

    // 3. Directory self-rename rejected with 400; recursive dir delete promotes external hardlink alias!
    let _ = http(&paddr, req("POST", "/v1/fs/tree/sub?mkdir=1", Some(&auth), &[], &[]), &[]);
    let (st, _, _) = http(
        &paddr,
        req("POST", "/v1/fs/tree/sub/into?rename=1", Some(&auth), &[("X-Dat9-Rename-Source", "/tree/")], &[]),
        &[],
    );
    assert_eq!(st, 400, "renaming directory into its own subtree must fail with 400");

    let (st, _, _) = http(
        &paddr,
        req("POST", "/v1/fs/kept-ext.txt?hardlink=1", Some(&auth), &[("X-Dat9-Hardlink-Source", "/ext/log.txt")], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let (st, _, _) = http(&paddr, req("DELETE", "/v1/fs/ext/?recursive=1", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let (st, _, plan_b) = http(
        &paddr,
        req("GET", "/v1/fs/kept-ext.txt", Some(&auth), &[("X-Dat9-Extent-Read-Plan", "1")], &[]),
        &[],
    );
    assert_eq!(st, 206, "external hardlink to deleted dir's extent file must survive: {}", String::from_utf8_lossy(&plan_b));

    // 4. Symlink wire mode carries S_IFLNK | 0o777 (41471) across HEAD, ?list=1, and batch-stat.
    let sb = br#"{"target":"../kept-ext.txt"}"#;
    let (st, _, _) = http(&paddr, req("POST", "/v1/fs/links/s?symlink=1", Some(&auth), &[], sb), sb);
    assert_eq!(st, 200);
    let (st, sh, _) = http(&paddr, req("HEAD", "/v1/fs/links/s", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, header(&sh, "x-dat9-mode")), (200, Some("41471".to_string())));
    let (st, _, lb) = http(&paddr, req("GET", "/v1/fs/links/?list=1", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let lv: Value = serde_json::from_slice(&lb).unwrap();
    assert_eq!(lv["entries"][0]["mode"].as_i64(), Some(41471));
    let bsb = br#"{"paths":["/links/s"]}"#;
    let (st, _, bsr) = http(&paddr, req("POST", "/v1/fs:batch-stat", Some(&auth), &[], bsb), bsb);
    assert_eq!(st, 200);
    let bsv: Value = serde_json::from_slice(&bsr).unwrap();
    assert_eq!(bsv["results"][0]["mode"].as_i64(), Some(41471));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_workspaces_contract_roundtrip() {
    let dir = tmpdir("git-ws");
    let server = Server::start(&dir).unwrap();
    let paddr = server.addr();
    let auth = provision(&paddr);

    let create_body = serde_json::to_vec(&json!({
        "root_path": "/repos/app",
        "repo_url": "file:///tmp/fixture.git",
        "branch_name": "main",
        "base_commit": "1111111111111111111111111111111111111111",
        "head_commit": "1111111111111111111111111111111111111111",
        "mode": "fast"
    }))
    .unwrap();
    let (st, _, wb) = http(
        &paddr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &create_body),
        &create_body,
    );
    assert_eq!(st, 200);
    let wv: Value = serde_json::from_slice(&wb).unwrap();
    let wid = wv["workspace_id"].as_str().unwrap().to_string();
    assert_eq!(wv["remote_name"].as_str(), Some("origin"));
    assert_eq!(wv["workspace_kind"].as_str(), Some("standard"));

    let pack_b64 = base64::engine::general_purpose::STANDARD.encode(b"PACK-DATA-123");
    let pack_body = serde_json::to_vec(&json!({ "content": pack_b64 })).unwrap();
    let (st, _, pb) = http(
        &paddr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/object-packs"),
            Some(&auth),
            &[],
            &pack_body,
        ),
        &pack_body,
    );
    assert_eq!(st, 200);
    let pk: Value = serde_json::from_slice(&pb).unwrap();
    assert_eq!(pk["workspace_id"].as_str(), Some(wid.as_str()));
    assert_eq!(pk["size_bytes"].as_i64(), Some(13));
    assert!(!pk["checksum_sha256"].as_str().unwrap_or("").is_empty());

    let (st, _, lb) = http(
        &paddr,
        req(
            "GET",
            "/v1/git-workspaces?root_path=%2Frepos%2Fapp",
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let lv: Value = serde_json::from_slice(&lb).unwrap();
    assert_eq!(lv["workspace_id"].as_str(), Some(wid.as_str()));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tenant_delete_purges_s3_prefix_without_breaking_fork() {
    let dir = tmpdir("s3-purge");
    let server = Server::start_with_threshold(None, &dir, 64).unwrap();
    let addr = server.addr();

    let (st, _, pb) = http(&addr, req("POST", "/v1/provision", None, &[], &[]), &[]);
    assert_eq!(st, 202);
    let pv: Value = serde_json::from_slice(&pb).unwrap();
    let parent_id = pv["tenant_id"].as_str().unwrap().to_string();
    let parent_key = pv["api_key"].as_str().unwrap().to_string();

    let payload = b"s3-backed-payload-exceeding-64-byte-inline-threshold-0123456789abcdef!";
    let (st, _, _) = http(
        &addr,
        req("PUT", "/v1/fs/large.bin", Some(&parent_key), &[], payload),
        payload,
    );
    assert_eq!(st, 200);

    let parent_s3_dir = dir.join("s3").join("buckets").join("drive9").join("t").join(&parent_id);
    assert!(parent_s3_dir.is_dir(), "expected parent S3 prefix at {}", parent_s3_dir.display());

    let (st, _, fb) = http(&addr, req("POST", "/v1/fork", Some(&parent_key), &[], &[]), &[]);
    assert_eq!(st, 202);
    let fv: Value = serde_json::from_slice(&fb).unwrap();
    let fork_id = fv["tenant_id"].as_str().unwrap().to_string();
    let fork_key = fv["api_key"].as_str().unwrap().to_string();
    let fork_s3_dir = dir.join("s3").join("buckets").join("drive9").join("t").join(&fork_id);
    assert!(fork_s3_dir.is_dir(), "expected cloned fork S3 prefix at {}", fork_s3_dir.display());

    let (st, _, _) = http(&addr, req("DELETE", "/v1/tenant", Some(&parent_key), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert!(!parent_s3_dir.exists(), "parent S3 prefix must be purged on DELETE /v1/tenant");

    let (st, _, got) = http(&addr, req("GET", "/v1/fs/large.bin", Some(&fork_key), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert_eq!(got.as_slice(), payload);

    let (st, _, _) = http(&addr, req("DELETE", "/v1/fork", Some(&fork_key), &[], &[]), &[]);
    assert_eq!(st, 200);
    assert!(!fork_s3_dir.exists(), "fork S3 prefix must be purged on DELETE /v1/fork");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fork_create_rolls_back_meta_record_on_copy_failure() {
    let dir = tmpdir("fork-rollback");
    let meta = Meta::open(&dir).unwrap();
    meta.create_tenant("tsrc", "drive9_src_key").unwrap();
    let s3 = s3::open(dir.clone(), "http://127.0.0.1:9/s3".into()).unwrap();
    let state = AppState {
        dir: dir.clone(),
        public_base: "http://127.0.0.1:9".into(),
        inline_threshold: 1024,
        s3,
        meta,
        tenants: Mutex::new(HashMap::new()),
        hubs: Hubs::default(),
        mounts: MountRegistry::default(),
        journals: JournalStore::default(),
    };
    let src = state.tenant("tsrc").unwrap();

    // Force `rusqlite::Connection::open(dst)` to fail by pre-creating `dst` as a directory.
    let bad_dst = dir.join("unwritable-dir-target.db");
    std::fs::create_dir_all(&bad_dst).unwrap();

    let res = create_fork_into(&state, &src, "tsrc", "tfork_bad", "drive9_fork_bad", &bad_dst);
    assert!(res.is_err(), "expected fork into a directory path to fail");
    assert_eq!(
        state.meta.tenant_id_by_key("drive9_fork_bad"),
        None,
        "failed fork must roll back its meta.db tenant row"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn paused_gc_sweep_and_concurrent_reuse_are_mutually_serialized() {
    let (state, t, dir) = test_app("extent-gc-race", "tgc", "drive9_gc_key");

    let payload = b"extent-block-resurrection-payload-bytes".to_vec();
    let checksum = crate::utils::sha256_hex(&payload);
    let key = extent::block_key("tgc", &checksum);
    let slices = vec![(
        0_i64,
        vec![store::Slice {
            off: 0,
            key: key.clone(),
            boff: 0,
            len: payload.len() as i64,
        }],
    )];

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        s3::put_object(state.s3.clone(), key.clone(), payload.clone())
            .await
            .unwrap();
        t.commit_extent(&state.s3, "/orig.bin", payload.len() as i64, -1, &slices)
            .unwrap();
        t.delete_tree("/orig.bin").unwrap();
        assert!(!t.is_block_referenced(&key));
        t.force_expire_gc_for_test(&key);
        assert_eq!(t.expired_gc_blocks(), vec![key.clone()]);

        // 1. Interleaving A: gc_sweep captures expired unreferenced key K, pauses
        // before deletion, a concurrent task resurrects K via commit_extent, and
        // gc_sweep resumes — K's backing object must NOT be deleted.
        let (captured_tx, captured_rx) = tokio::sync::oneshot::channel::<String>();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel::<()>();
        let captured_tx = Arc::new(Mutex::new(Some(captured_tx)));
        let resume_rx = Arc::new(Mutex::new(Some(resume_rx)));

        let gc_state = state.clone();
        let gc_tenant = t.clone();
        let gc_task = tokio::spawn(async move {
            extent::gc_sweep_with_hook(gc_state, gc_tenant, move |k| {
                let tx_opt = captured_tx.lock().unwrap().take();
                let rx_opt = resume_rx.lock().unwrap().take();
                async move {
                    if let Some(tx) = tx_opt {
                        let _ = tx.send(k);
                    }
                    if let Some(rx) = rx_opt {
                        let _ = rx.await;
                    }
                }
            })
            .await;
        });

        let captured_key = captured_rx.await.unwrap();
        assert_eq!(captured_key, key);

        let reuse_state = state.clone();
        let reuse_tenant = t.clone();
        let reuse_slices = slices.clone();
        let payload_len = payload.len() as i64;
        tokio::spawn(async move {
            reuse_tenant
                .commit_extent(&reuse_state.s3, "/reused.bin", payload_len, -1, &reuse_slices)
                .unwrap();
        })
        .await
        .unwrap();

        let _ = resume_tx.send(());
        gc_task.await.unwrap();

        assert!(t.is_block_referenced(&key));
        assert_eq!(
            s3::get_object_sync(&state.s3, &key).unwrap(),
            payload,
            "resurrected block bytes must survive concurrent gc_sweep"
        );

        // 2. Interleaving B: if gc_sweep wins the lock and deletes K after an
        // earlier verify_block succeeded, commit_extent must reject the missing
        // block rather than committing a dangling file reference.
        let verified_len = extent::verify_block(state.clone(), "tgc".into(), checksum.clone())
            .await
            .unwrap();
        assert_eq!(verified_len, payload.len() as i64);

        t.delete_tree("/reused.bin").unwrap();
        t.force_expire_gc_for_test(&key);
        extent::gc_sweep(state.clone(), t.clone()).await;
        assert!(s3::head_object_sync(&state.s3, &key).is_none());

        let err = t.commit_extent(&state.s3, "/dangling.bin", verified_len, -1, &slices);
        assert!(
            matches!(err, Err(store::StoreError::S3(_))),
            "commit_extent must reject a block swept before commit: {err:?}"
        );
        assert!(t.get_node("/dangling.bin").is_err());
    });

    let _ = std::fs::remove_dir_all(&dir);
}

// extent_window_reads_only_the_blocks_it_needs: a ranged read of an extent
// file must not fetch blocks outside its window. Deleting the tail block keeps
// the window readable while the whole file fails, which is the property the
// earlier whole-file assembly could not offer.
#[test]
fn extent_window_reads_only_the_blocks_it_needs() {
    let (state, t, dir) = test_app("extent-window", "twin", "drive9_win_key");

    let head_block = vec![7u8; 4096];
    let tail_block = vec![9u8; 4096];
    let head_key = extent::block_key("twin", &crate::utils::sha256_hex(&head_block));
    let tail_key = extent::block_key("twin", &crate::utils::sha256_hex(&tail_block));
    let size = (head_block.len() + tail_block.len()) as i64;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        s3::put_object(state.s3.clone(), head_key.clone(), head_block.clone())
            .await
            .unwrap();
        s3::put_object(state.s3.clone(), tail_key.clone(), tail_block.clone())
            .await
            .unwrap();
        let slices = vec![(
            0_i64,
            vec![
                store::Slice {
                    off: 0,
                    key: head_key,
                    boff: 0,
                    len: head_block.len() as i64,
                },
                store::Slice {
                    off: head_block.len() as i64,
                    key: tail_key.clone(),
                    boff: 0,
                    len: tail_block.len() as i64,
                },
            ],
        )];
        t.commit_extent(&state.s3, "/w.bin", size, -1, &slices)
            .unwrap();

        // A window that spans two slices takes its bytes from both, with the
        // left edge clamped to the first slice's start.
        let spanning = fs::read_extent_window(state.clone(), t.clone(), "/w.bin", 4090, 4101)
            .await
            .expect("a spanning window reads");
        assert_eq!(spanning.len(), 12);
        assert_eq!(&spanning[..6], &head_block[4090..]);
        assert_eq!(&spanning[6..], &tail_block[..6]);

        // A block stored shorter than its slice leaves zeros for the rest of
        // the slice instead of panicking or reading past the object.
        let short_block = vec![3u8; 100];
        let short_key = extent::block_key("twin", &crate::utils::sha256_hex(&short_block));
        s3::put_object(state.s3.clone(), short_key.clone(), short_block.clone())
            .await
            .unwrap();
        let short_slices = vec![(
            0_i64,
            vec![
                store::Slice {
                    off: 0,
                    key: short_key,
                    boff: 0,
                    len: 4096,
                },
                store::Slice {
                    off: 4096,
                    key: tail_key.clone(),
                    boff: 0,
                    len: tail_block.len() as i64,
                },
            ],
        )];
        t.commit_extent(&state.s3, "/short.bin", size, -1, &short_slices)
            .unwrap();
        let short = fs::read_extent_window(state.clone(), t.clone(), "/short.bin", 50, 4200)
            .await
            .expect("a short block reads its bytes and zeros");
        assert_eq!(short.len(), 4151);
        assert_eq!(&short[..50], &short_block[50..]);
        assert!(short[50..4046].iter().all(|b| *b == 0));
        assert_eq!(&short[4046..], &tail_block[..105]);

        s3::delete_object_sync(&state.s3, &tail_key);

        let window = fs::read_extent_window(
            state.clone(),
            t.clone(),
            "/w.bin",
            0,
            head_block.len() as i64 - 1,
        )
        .await
        .expect("the window must not touch the deleted block");
        assert_eq!(window, head_block);

        assert!(
            fs::read_extent_window(state.clone(), t.clone(), "/w.bin", 0, size - 1)
                .await
                .is_err(),
            "a whole read must fail on the missing block"
        );
    });

    // Through the route: a ranged read still succeeds with the tail block
    // gone, and an unsatisfiable range is a 416 rather than a storage error.
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = "drive9_win_key";
    let (st, h, b) = http(
        &addr,
        req("GET", "/v1/fs/w.bin", Some(auth), &[("Range", "bytes=0-4095")], &[]),
        &[],
    );
    assert_eq!(st, 206, "{}", String::from_utf8_lossy(&b));
    assert_eq!(b, head_block);
    assert_eq!(header(&h, "content-range").as_deref(), Some("bytes 0-4095/8192"));
    assert!(header(&h, "etag").is_some());
    let (st, h, _) = http(
        &addr,
        req("GET", "/v1/fs/w.bin", Some(auth), &[("Range", "bytes=9999999-")], &[]),
        &[],
    );
    assert_eq!(st, 416);
    assert_eq!(header(&h, "content-range").as_deref(), Some("bytes */8192"));
    assert!(header(&h, "etag").is_some());

    let _ = std::fs::remove_dir_all(&dir);
}

// read_of_a_body_shorter_than_its_node_answers_409: a node whose size disagrees
// with the stored bytes is a torn read. It must not be served under that ETag,
// neither whole nor as a 206 whose Content-Range promises more than the body.
#[test]
fn read_of_a_body_shorter_than_its_node_answers_409() {
    let (state, t, dir) = test_app("torn-read", "ttorn", "drive9_torn_key");
    t.put_file("/m.bin", b"12345678", -1).unwrap();
    // A row that claims more bytes than the file holds is what a concurrent
    // shrinking PUT leaves behind between the node read and the byte read.
    t.db.lock()
        .unwrap()
        .execute("UPDATE file_nodes SET size = 16 WHERE path = '/m.bin'", [])
        .unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        for window in ["", "bytes=4-15", "bytes=0-"] {
            let req = fs::FsReq {
                path: "/v1/fs/m.bin".to_string(),
                query: Vec::new(),
                headers: {
                    let mut h = axum::http::HeaderMap::new();
                    if !window.is_empty() {
                        h.insert("range", window.parse().unwrap());
                    }
                    h
                },
                body: axum::body::Bytes::new(),
                method: "GET".to_string(),
            };
            let resp = fs::handle(state.clone(), t.clone(), req).await;
            assert_eq!(resp.status(), 409, "window {window:?}");
            assert!(
                resp.headers().get("etag").is_some(),
                "the conflict must still name the generation"
            );
        }
    });

    let _ = std::fs::remove_dir_all(&dir);
}

// extent_read_of_a_zero_byte_file_serves_no_bytes: a truncated-to-zero extent
// file must not answer one zero byte for an inclusive (0, 0) window.
#[test]
fn extent_read_of_a_zero_byte_file_serves_no_bytes() {
    let (state, t, dir) = test_app("extent-zero", "tzero", "drive9_zero_key");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        t.commit_extent(&state.s3, "/zero.bin", 0, -1, &[])
            .unwrap();
        let req = fs::FsReq {
            path: "/v1/fs/zero.bin".to_string(),
            query: Vec::new(),
            headers: axum::http::HeaderMap::new(),
            body: axum::body::Bytes::new(),
            method: "GET".to_string(),
        };
        let resp = fs::handle(state.clone(), t.clone(), req).await;
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers().get("content-length").and_then(|v| v.to_str().ok()),
            Some("0")
        );
        assert!(resp.headers().get("content-range").is_none());
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        assert!(body.is_empty(), "zero-byte extent body = {} bytes", body.len());
    });

    let _ = std::fs::remove_dir_all(&dir);
}

// guard_status reduces the guard's answer to the status the read would carry,
// and reports whether the error response still names the generation.
fn guard_status(t: &TenantDb, path: &str, etag: &str, n: &store::Node) -> Option<(u16, bool)> {
    fs::read_guard(t, path, etag, n)
        .err()
        .map(|resp| (resp.status().as_u16(), resp.headers().get("etag").is_some()))
}

#[test]
fn read_guard_answers_the_selected_generation() {
    let (state, t, dir) = test_app("extent-pred", "tpred", "drive9_pred_key");

    // Every shape a read can race with, against one selected generation. The
    // plan is selected from the node, then the bytes are assembled; the guard
    // must reject the body whenever the node no longer carries that ETag.
    let payload = b"predicate-payload-0123456789".to_vec();
    let len = payload.len() as i64;
    let key = extent::block_key("tpred", &crate::utils::sha256_hex(&payload));
    let slices = vec![(
        0_i64,
        vec![store::Slice {
            off: 0,
            key: key.clone(),
            boff: 0,
            len,
        }],
    )];
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        s3::put_object(state.s3.clone(), key, payload.clone())
            .await
            .unwrap();

        let (rev, inode) = t
            .commit_extent(&state.s3, "/g.bin", len, -1, &slices)
            .unwrap();
        let selected = store::read_etag(&inode, rev, len);
        let mut node = t.get_node("/g.bin").unwrap();
        assert_eq!(guard_status(&t, "/g.bin", &selected, &node), None);

        // In-place commit: same inode, newer revision.
        let (rev2, inode2) = t.commit_extent(&state.s3, "/g.bin", len, rev, &slices).unwrap();
        assert_eq!((inode2.as_str(), rev2), (inode.as_str(), rev + 1));
        node = t.get_node("/g.bin").unwrap();
        assert_eq!(guard_status(&t, "/g.bin", &selected, &node), Some((409, true)));

        // Truncate: same inode and revision move together.
        let (rev3, _) = t
            .commit_extent(&state.s3, "/g.bin", len - 4, rev2, &slices)
            .unwrap();
        node = t.get_node("/g.bin").unwrap();
        assert_eq!(guard_status(&t, "/g.bin", &selected, &node), Some((409, true)));
        let truncated = store::read_etag(&inode, rev3, len - 4);
        assert_eq!(guard_status(&t, "/g.bin", &truncated, &node), None);

        // Deleted: there is no generation to describe, so the caller cannot
        // answer 200 or 409 — the read is a 404.
        t.delete_tree("/g.bin").unwrap();
        assert_eq!(guard_status(&t, "/g.bin", &truncated, &node), Some((404, true)));

        // Deleted and recreated at the same size: a new inode that starts at
        // revision 1 again, which is exactly the pair (revision, size) the
        // guard used to compare.
        let (rev4, inode4) = t
            .commit_extent(&state.s3, "/g.bin", len, -1, &slices)
            .unwrap();
        assert_eq!(rev4, 1);
        assert_ne!(inode4, inode);
        node = t.get_node("/g.bin").unwrap();
        assert_eq!(guard_status(&t, "/g.bin", &selected, &node), Some((409, true)));
        assert_eq!(guard_status(&t, "/g.bin", &truncated, &node), Some((409, true)));
    });

    let _ = std::fs::remove_dir_all(&dir);
}


#[test]
fn setmeta_conditional_atomic_and_concurrent_replacement() {
    let (state, t, dir) = test_app("setmeta-cas", "ten", "secret-key");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let addr = rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = format!("http://{}", listener.local_addr().unwrap());
        let st = state.clone();
        tokio::spawn(async move {
            axum::serve(listener, router(st)).await.unwrap();
        });
        a
    });

    // 1. Direct PUT echoes non-empty resource_id matching node inode.
    let (st, _, pb) = http(
        &addr,
        req(
            "PUT",
            "/v1/fs/doc.md",
            Some("secret-key"),
            &[("X-Dat9-Description", "initial")],
            b"v1",
        ),
        b"v1",
    );
    assert_eq!(st, 200);
    let pv: Value = serde_json::from_slice(&pb).unwrap();
    let orig_res = pv["resource_id"].as_str().unwrap().to_string();
    assert!(!orig_res.is_empty());

    // 2. Zero-mutation preflight (Expected-Revision: 0 + {}) returns 400 invalid_expected_revision.
    let (st, _, prb) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/nonexistent.md?setmeta=1",
            Some("secret-key"),
            &[("X-Dat9-Expected-Revision", "0")],
            b"{}",
        ),
        b"{}",
    );
    assert_eq!(st, 400);
    let prv: Value = serde_json::from_slice(&prb).unwrap();
    assert_eq!(prv["code"], "invalid_expected_revision");

    // 3. Delete + recreate at rev=1 with a new inode and description="replacement-must-survive",
    //    then race 8 concurrent stale setmeta(description="") calls bound to orig_res.
    let _ = http(&addr, req("DELETE", "/v1/fs/doc.md", Some("secret-key"), &[], &[]), &[]);
    let (st2, _, pb2) = http(
        &addr,
        req(
            "PUT",
            "/v1/fs/doc.md",
            Some("secret-key"),
            &[("X-Dat9-Description", "replacement-must-survive")],
            b"v2",
        ),
        b"v2",
    );
    assert_eq!(st2, 200);
    let pv2: Value = serde_json::from_slice(&pb2).unwrap();
    let new_res = pv2["resource_id"].as_str().unwrap().to_string();
    assert_ne!(new_res, orig_res);

    std::thread::scope(|s| {
        for _ in 0..8 {
            let a = addr.clone();
            let stale_res = orig_res.clone();
            s.spawn(move || {
                let body = br#"{"description":""}"#;
                let (code, _, _) = http(
                    &a,
                    req(
                        "POST",
                        "/v1/fs/doc.md?setmeta=1",
                        Some("secret-key"),
                        &[
                            ("X-Dat9-Expected-Revision", "1"),
                            ("X-Dat9-Expected-Resource", &stale_res),
                        ],
                        body,
                    ),
                    body,
                );
                assert_eq!(code, 409, "stale resource_id must fail with 409 Conflict");
            });
        }
    });

    let live = t.get_node("/doc.md").unwrap();
    assert_eq!(live.description, "replacement-must-survive");

    let _ = std::fs::remove_dir_all(&dir);
}

fn v2_post(addr: &str, auth: Option<&str>, op: &str, body: &Value) -> (u16, Value) {
    let raw = serde_json::to_vec(body).unwrap();
    let (st, _, b) = http(
        addr,
        req(
            "POST",
            &format!("/v2/meta/{op}"),
            auth,
            &[("Content-Type", "application/json")],
            &raw,
        ),
        &raw,
    );
    (st, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

fn v2_get(addr: &str, auth: Option<&str>, path: &str, extra: &[(&str, &str)]) -> (u16, Value) {
    let (st, _, b) = http(addr, req("GET", path, auth, extra, &[]), &[]);
    (st, serde_json::from_slice(&b).unwrap_or(Value::Null))
}

fn get_presigned_range(url: &str, start: i64, end: i64) -> (u16, Vec<u8>) {
    let without = url.strip_prefix("http://").expect("http url");
    let (host, path) = without.split_once('/').unwrap();
    let range = format!("bytes={start}-{end}");
    let (st, _, body) = http(
        &format!("http://{host}"),
        req("GET", &format!("/{path}"), None, &[("Range", &range)], &[]),
        &[],
    );
    (st, body)
}

#[test]
fn v2_meta_capabilities_errors_and_namespace_roundtrip() {
    let dir = tmpdir("v2m-ns");
    let server = Server::start_with_threshold(None, &dir, 1024).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // Unauthorized -> 401 UNAUTHORIZED (13)
    let (st, v) = v2_get(&addr, None, "/v2/meta/capabilities?view=main", &[]);
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (401, Some("UNAUTHORIZED"), Some(13)));
    let (st, v) = v2_get(&addr, Some("bad-key"), "/v2/meta/capabilities", &[]);
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (401, Some("UNAUTHORIZED"), Some(13)));

    // Capabilities OK
    let (st, caps) = v2_get(&addr, Some(&auth), "/v2/meta/capabilities?view=main", &[]);
    assert_eq!(st, 200);
    assert_eq!(caps["root_id"], "root");
    assert_eq!(caps["view"]["kind"], "main");
    assert_eq!(caps["capabilities"]["inline_threshold"], 1024);
    assert_eq!(caps["capabilities"]["copy_range"], true);
    assert_eq!(caps["capabilities"]["commit_write_mtime"], true);
    assert_eq!(caps["capabilities"]["lookup_rel_path"], true);

    // Layer views -> 501 VIEW_NOT_IMPLEMENTED (38); bad params/fence/JSON -> 400 INVALID_ARGUMENT (22)
    let (st, v) = v2_get(&addr, Some(&auth), "/v2/meta/capabilities?view=working&layer_id=l1", &[]);
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (501, Some("VIEW_NOT_IMPLEMENTED"), Some(38)));
    let (st, v) = v2_get(&addr, Some(&auth), "/v2/meta/capabilities?view=published", &[]);
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (501, Some("VIEW_NOT_IMPLEMENTED"), Some(38)));
    let (st, v) = v2_get(&addr, Some(&auth), "/v2/meta/capabilities?view=main&layer_id=x", &[]);
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (400, Some("INVALID_ARGUMENT"), Some(22)));
    let (st, v) = v2_get(&addr, Some(&auth), "/v2/meta/capabilities", &[("X-FS-Layer-Fence", "1")]);
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (400, Some("INVALID_ARGUMENT"), Some(22)));

    // Unknown field, null body, trailing tokens -> 400 INVALID_ARGUMENT (22)
    for raw in [
        r#"{"node_id":"root","extra":1}"#,
        r#"{"node_id":"root"}{}"#,
        "null",
        "",
    ] {
        let (st, _, b) = http(
            &addr,
            req("POST", "/v2/meta/getattr", Some(&auth), &[("Content-Type", "application/json")], raw.as_bytes()),
            raw.as_bytes(),
        );
        let v: Value = serde_json::from_slice(&b).unwrap();
        assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (400, Some("INVALID_ARGUMENT"), Some(22)), "raw={raw}");
    }

    // Name > 255 -> 400 NAME_TOO_LONG (36)
    let long_name = "a".repeat(256);
    let (st, v) = v2_post(&addr, Some(&auth), "lookup", &json!({"parent_id":"root","name":long_name}));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (400, Some("NAME_TOO_LONG"), Some(36)));

    // mkdir + create (single & default extent) + symlink + readlink + lookup rel_path + readdir + batch-read
    let (st, d) = v2_post(&addr, Some(&auth), "mkdir", &json!({"parent_id":"root","name":"dir","mode":0o750}));
    assert_eq!(st, 200);
    let dir_id = d["attr"]["node_id"].as_str().unwrap().to_string();
    assert_eq!(d["attr"]["mode"], 0o750);
    assert_eq!(d["attr"]["nlink"], 2);

    let (st, f1) = v2_post(&addr, Some(&auth), "create", &json!({
        "parent_id": dir_id,
        "name": "a.txt",
        "layout": "single",
        "exclusive": true,
        "initial_inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"hello"),
        "content_type": "text/plain"
    }));
    assert_eq!(st, 200);
    let f1_id = f1["attr"]["node_id"].as_str().unwrap().to_string();
    assert_eq!(f1["attr"]["storage_type"], "db9");
    assert_eq!(f1["attr"]["size"], 5);

    // Default layout is extent
    let (st, f2) = v2_post(&addr, Some(&auth), "create", &json!({"parent_id":dir_id,"name":"e.bin","exclusive":true}));
    assert_eq!(st, 200);
    let f2_id = f2["attr"]["node_id"].as_str().unwrap().to_string();
    assert_eq!(f2["attr"]["storage_type"], "extent");
    assert_eq!(f2["attr"]["content_layout"], "extent");

    // Non-exclusive create on existing with mismatched layout -> 409 LAYOUT_CONFLICT
    let (st, v) = v2_post(&addr, Some(&auth), "create", &json!({"parent_id":dir_id,"name":"e.bin","layout":"single","exclusive":false}));
    assert_eq!((st, v["code"].as_str(), v["remedy"].as_str()), (409, Some("LAYOUT_CONFLICT"), Some("use_compatible_write_mode")));

    // Symlink + readlink (and non-symlink -> 400)
    let (st, sym) = v2_post(&addr, Some(&auth), "symlink", &json!({"parent_id":dir_id,"name":"s","target":"./a.txt"}));
    assert_eq!(st, 200);
    let sym_id = sym["attr"]["node_id"].as_str().unwrap().to_string();
    let (st, rl) = v2_post(&addr, Some(&auth), "readlink", &json!({"node_id":sym_id}));
    assert_eq!((st, rl["target"].as_str()), (200, Some("./a.txt")));
    let (st, v) = v2_post(&addr, Some(&auth), "readlink", &json!({"node_id":f1_id}));
    assert_eq!((st, v["code"].as_str()), (400, Some("INVALID_ARGUMENT")));

    // lookup rel_path returns full chain
    let (st, lkp) = v2_post(&addr, Some(&auth), "lookup", &json!({"parent_id":"root","rel_path":"dir/a.txt"}));
    assert_eq!(st, 200);
    assert_eq!(lkp["attr"]["node_id"], f1_id);
    assert_eq!(lkp["chain"].as_array().unwrap().len(), 2);

    // Paginated readdir sorted by name + NOT_A_DIRECTORY on file
    let (st, p1) = v2_post(&addr, Some(&auth), "readdir", &json!({"dir_id":dir_id,"limit":2,"include_attrs":true}));
    assert_eq!(st, 200);
    let e1: Vec<&str> = p1["entries"].as_array().unwrap().iter().map(|e| e["name"].as_str().unwrap()).collect();
    assert_eq!(e1, vec!["a.txt", "e.bin"]);
    let cur = p1["next_cursor"].as_str().unwrap();
    assert_eq!(cur, "e.bin");
    let (st, p2) = v2_post(&addr, Some(&auth), "readdir", &json!({"dir_id":dir_id,"cursor":cur,"limit":2,"include_attrs":true}));
    assert_eq!(st, 200);
    let e2: Vec<&str> = p2["entries"].as_array().unwrap().iter().map(|e| e["name"].as_str().unwrap()).collect();
    assert_eq!(e2, vec!["s"]);
    assert_eq!(p2["next_cursor"], "");
    let (st, v) = v2_post(&addr, Some(&auth), "readdir", &json!({"dir_id":f1_id}));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (409, Some("NOT_A_DIRECTORY"), Some(20)));

    // batch-read: OK, NOT_INLINE (extent + dir), NOT_FOUND
    let (st, br) = v2_post(&addr, Some(&auth), "batch-read", &json!({"node_ids":[f1_id, f2_id, dir_id, "missing"]}));
    assert_eq!(st, 200);
    let items = br["items"].as_array().unwrap();
    assert_eq!(items[0]["status"], "OK");
    assert_eq!(base64::engine::general_purpose::STANDARD.decode(items[0]["inline_data_base64"].as_str().unwrap()).unwrap(), b"hello");
    assert_eq!(items[1]["status"], "NOT_INLINE");
    assert_eq!(items[2]["status"], "NOT_INLINE");
    assert_eq!(items[3]["status"], "NOT_FOUND");

    // setattr tags set & explicit {} clear; metadata-only preserves revision
    let (st, sa) = v2_post(&addr, Some(&auth), "setattr", &json!({"node_id":f1_id,"mode":0o600,"mtime_ms":1700000000123i64,"tags":{"k":"v"}}));
    assert_eq!(st, 200);
    assert_eq!(sa["attr"]["revision"], 1);
    assert_eq!(sa["attr"]["mode"], 0o600);
    assert_eq!(sa["attr"]["mtime_ms"], 1700000000123i64);
    assert_eq!(sa["attr"]["tags"]["k"], "v");
    let (st, sa2) = v2_post(&addr, Some(&auth), "setattr", &json!({"node_id":f1_id,"tags":{}}));
    assert_eq!(st, 200);
    assert!(sa2["attr"].get("tags").is_none());
    let (st, ga) = v2_post(&addr, Some(&auth), "getattr", &json!({"node_id":f1_id,"include_tags":true}));
    assert_eq!(st, 200);
    assert!(ga["attr"].get("tags").is_none());

    // unlink / rmdir error paths
    let (st, v) = v2_post(&addr, Some(&auth), "unlink", &json!({"parent_id":"root","name":"dir"}));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (409, Some("IS_A_DIRECTORY"), Some(21)));
    let (st, v) = v2_post(&addr, Some(&auth), "rmdir", &json!({"parent_id":"root","name":"dir"}));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (409, Some("NOT_EMPTY"), Some(39)));
    let (st, v) = v2_post(&addr, Some(&auth), "rmdir", &json!({"parent_id":dir_id,"name":"a.txt"}));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (409, Some("NOT_A_DIRECTORY"), Some(20)));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v2_meta_hardlink_master_unlink_preserves_inode_and_extent_data() {
    let dir = tmpdir("v2m-hl");
    let server = Server::start_with_threshold(None, &dir, 1024).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let (st, f) = v2_post(&addr, Some(&auth), "create", &json!({"parent_id":"root","name":"orig.ext","layout":"extent","exclusive":true}));
    assert_eq!(st, 200);
    let node_id = f["attr"]["node_id"].as_str().unwrap().to_string();

    let payload = b"hardlink-extent-payload";
    let digest = hex::encode(sha2::Sha256::digest(payload));
    let (st, plan) = v2_post(&addr, Some(&auth), "alloc-write", &json!({
        "node_id": node_id,
        "expected_revision": 1,
        "new_size": payload.len(),
        "blocks": [{"chunk":0,"off":0,"size":payload.len(),"sha256":digest}]
    }));
    assert_eq!(st, 200);
    let blk = &plan["blocks"][0];
    put_presigned(blk["url"].as_str().unwrap(), &blk["headers"], payload);
    let (st, _) = v2_post(&addr, Some(&auth), "commit-write", &json!({
        "node_id": node_id,
        "mode": "patch_extent",
        "expected_revision": 1,
        "upload_id": plan["upload_id"],
        "new_size": payload.len(),
        "slices": [{"chunk":0,"off":0,"len":payload.len(),"boff":0,"block_key":blk["block_key"],"block_size":payload.len()}]
    }));
    assert_eq!(st, 200);

    // Create hardlink alias and unlink original master.
    let (st, lk) = v2_post(&addr, Some(&auth), "link", &json!({"src_node_id":node_id,"dst_parent_id":"root","dst_name":"peer.ext"}));
    assert_eq!(st, 200);
    assert_eq!(lk["attr"]["node_id"], node_id);
    assert_eq!(lk["attr"]["nlink"], 2);

    let (st, _) = v2_post(&addr, Some(&auth), "unlink", &json!({"parent_id":"root","name":"orig.ext","expected_node_id":node_id}));
    assert_eq!(st, 200);

    // Inode ID, revision, nlink=1, and extent blocks must all survive on peer.ext!
    let (st, ga) = v2_post(&addr, Some(&auth), "getattr", &json!({"node_id":node_id}));
    assert_eq!(st, 200);
    assert_eq!(ga["attr"]["node_id"], node_id);
    assert_eq!(ga["attr"]["nlink"], 1);
    assert_eq!(ga["attr"]["revision"], 2);

    let (st, _, raw) = http(&addr, req("GET", "/v1/fs/peer.ext", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, raw.as_slice()), (200, payload.as_slice()));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v2_meta_alloc_idempotency_packed_slices_and_promotions() {
    let dir = tmpdir("v2m-promo");
    let server = Server::start_with_threshold(None, &dir, 128).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // 1. Packed multi-slice block (non-zero boff) + idempotency + refresh + post-commit recovery
    let (st, ef) = v2_post(&addr, Some(&auth), "create", &json!({"parent_id":"root","name":"packed.ext","layout":"extent","exclusive":true}));
    assert_eq!(st, 200);
    let eid = ef["attr"]["node_id"].as_str().unwrap().to_string();

    let packed = b"AAAAABBBBB";
    let sha = hex::encode(sha2::Sha256::digest(packed));
    let alloc_body = json!({
        "node_id": eid,
        "expected_revision": 1,
        "new_size": 105,
        "idempotency_key": "idem-packed-1",
        "blocks": [{"chunk":0,"off":0,"size":packed.len(),"sha256":sha}]
    });
    let (st, plan) = v2_post(&addr, Some(&auth), "alloc-write", &alloc_body);
    assert_eq!(st, 200);
    let uid = plan["upload_id"].as_str().unwrap().to_string();

    // Idempotency conflict on mismatched new_size
    let (st, err) = v2_post(&addr, Some(&auth), "alloc-write", &json!({
        "node_id": eid,
        "expected_revision": 1,
        "new_size": 106,
        "idempotency_key": "idem-packed-1",
        "blocks": [{"chunk":0,"off":0,"size":packed.len(),"sha256":sha}]
    }));
    assert_eq!((st, err["code"].as_str(), err["errno"].as_i64()), (409, Some("IDEMPOTENCY_CONFLICT"), Some(22)));

    // Refresh unauthorized block -> 429 BUDGET_EXCEEDED; authorized -> 200
    let (st, err) = v2_post(&addr, Some(&auth), "alloc-write/refresh", &json!({
        "node_id": eid, "upload_id": uid, "blocks": [{"sha256": "0".repeat(64)}]
    }));
    assert_eq!((st, err["code"].as_str(), err["errno"].as_i64()), (429, Some("BUDGET_EXCEEDED"), Some(28)));
    let (st, ref_plan) = v2_post(&addr, Some(&auth), "alloc-write/refresh", &json!({
        "node_id": eid, "upload_id": uid, "blocks": [{"sha256": sha}]
    }));
    assert_eq!(st, 200);
    let rblk = &ref_plan["blocks"][0];
    put_presigned(rblk["url"].as_str().unwrap(), &rblk["headers"], packed);

    let commit_body = json!({
        "node_id": eid,
        "mode": "patch_extent",
        "expected_revision": 1,
        "upload_id": uid,
        "new_size": 105,
        "slices": [
            {"chunk":0,"off":0,"len":5,"boff":0,"block_key":format!("x/{sha}"),"block_size":10},
            {"chunk":0,"off":100,"len":5,"boff":5,"block_key":format!("x/{sha}"),"block_size":10}
        ]
    });
    let (st, c1) = v2_post(&addr, Some(&auth), "commit-write", &commit_body);
    assert_eq!((st, c1["committed_revision"].as_i64()), (200, Some(2)));
    assert!(c1["attr"].is_object());

    // Refresh after commit -> 410 UPLOAD_EXPIRED
    let (st, err) = v2_post(&addr, Some(&auth), "alloc-write/refresh", &json!({
        "node_id": eid, "upload_id": uid, "blocks": [{"sha256": sha}]
    }));
    assert_eq!((st, err["code"].as_str(), err["errno"].as_i64()), (410, Some("UPLOAD_EXPIRED"), Some(116)));

    // Verify packed slices via read-plan (data + hole + data with boff=5)
    let (st, rp) = v2_post(&addr, Some(&auth), "read-plan", &json!({"node_id":eid,"offset":0,"length":105}));
    assert_eq!(st, 200);
    let exts = rp["extents"].as_array().unwrap();
    assert_eq!(exts.len(), 3);
    assert_eq!((exts[0]["is_hole"].as_bool(), exts[0]["object_offset"].as_i64(), exts[0]["length"].as_i64()), (Some(false), Some(0), Some(5)));
    assert_eq!((exts[1]["is_hole"].as_bool(), exts[1]["length"].as_i64()), (Some(true), Some(95)));
    assert_eq!((exts[2]["is_hole"].as_bool(), exts[2]["object_offset"].as_i64(), exts[2]["length"].as_i64()), (Some(false), Some(5), Some(5)));
    let (gst, gbytes) = get_presigned_range(exts[2]["url"].as_str().unwrap(), 5, 9);
    assert_eq!((gst, gbytes.as_slice()), (206, b"BBBBB".as_slice()));

    // Advance revision to 3 via setattr, then retry original commit -> attr must be None, committed_revision == 2!
    let (st, _) = v2_post(&addr, Some(&auth), "setattr", &json!({"node_id":eid,"expected_revision":2,"size":106}));
    assert_eq!(st, 200);
    let (st, rec) = v2_post(&addr, Some(&auth), "commit-write", &commit_body);
    assert_eq!((st, rec["committed_revision"].as_i64()), (200, Some(2)));
    assert!(rec.get("attr").is_none());

    // Post-commit alloc-write replay returns committed_revision=2, and mismatched replay returns IDEMPOTENCY_CONFLICT.
    let (st, rep) = v2_post(&addr, Some(&auth), "alloc-write", &alloc_body);
    assert_eq!((st, rep["committed_revision"].as_i64()), (200, Some(2)));
    let (st, err) = v2_post(&addr, Some(&auth), "alloc-write", &json!({
        "node_id": eid,
        "expected_revision": 1,
        "new_size": 999,
        "idempotency_key": "idem-packed-1",
        "blocks": [{"chunk":0,"off":0,"size":packed.len(),"sha256":sha}]
    }));
    assert_eq!((st, err["code"].as_str()), (409, Some("IDEMPOTENCY_CONFLICT")));

    // 2. db9 -> extent promotion on oversize setattr(size), preserving node_id and prefix bytes
    let (st, df) = v2_post(&addr, Some(&auth), "create", &json!({
        "parent_id": "root",
        "name": "grow.bin",
        "layout": "single",
        "exclusive": true,
        "initial_inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"hi")
    }));
    assert_eq!(st, 200);
    let did = df["attr"]["node_id"].as_str().unwrap().to_string();
    let (st, grown) = v2_post(&addr, Some(&auth), "setattr", &json!({"node_id":did,"expected_revision":1,"size":200}));
    assert_eq!(st, 200);
    assert_eq!(grown["attr"]["node_id"], did);
    assert_eq!(grown["attr"]["storage_type"], "extent");
    assert_eq!(grown["attr"]["content_layout"], "extent");
    assert_eq!(grown["attr"]["revision"], 2);
    let (st, _, raw) = http(&addr, req("GET", "/v1/fs/grow.bin", Some(&auth), &[], &[]), &[]);
    let mut want = b"hi".to_vec();
    want.resize(200, 0);
    assert_eq!((st, raw), (200, want));

    // 3. s3/single -> extent promotion via patch_extent, and s3/single -> db9 via replace_inline
    let s3_data = vec![b'S'; 256]; // > inline_threshold (128) -> s3/single
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/s3file.bin", Some(&auth), &[], &s3_data), &s3_data);
    assert_eq!(st, 200);
    let (st, lkp) = v2_post(&addr, Some(&auth), "lookup", &json!({"parent_id":"root","name":"s3file.bin"}));
    assert_eq!(st, 200);
    let s3_id = lkp["attr"]["node_id"].as_str().unwrap().to_string();
    assert_eq!(lkp["attr"]["storage_type"], "s3");

    let patch = b"XYZ";
    let psha = hex::encode(sha2::Sha256::digest(patch));
    let (st, pplan) = v2_post(&addr, Some(&auth), "alloc-write", &json!({
        "node_id": s3_id, "expected_revision": 1, "new_size": 256,
        "blocks": [{"chunk":0,"off":10,"size":3,"sha256":psha}]
    }));
    assert_eq!(st, 200);
    put_presigned(pplan["blocks"][0]["url"].as_str().unwrap(), &pplan["blocks"][0]["headers"], patch);
    let (st, pdone) = v2_post(&addr, Some(&auth), "commit-write", &json!({
        "node_id": s3_id, "mode": "patch_extent", "expected_revision": 1,
        "upload_id": pplan["upload_id"], "new_size": 256,
        "slices": [{"chunk":0,"off":10,"len":3,"boff":0,"block_key":format!("x/{psha}"),"block_size":3}]
    }));
    assert_eq!(st, 200);
    assert_eq!(pdone["attr"]["storage_type"], "extent");
    let (st, _, raw) = http(&addr, req("GET", "/v1/fs/s3file.bin", Some(&auth), &[], &[]), &[]);
    let mut want_s3 = vec![b'S'; 256];
    want_s3[10..13].copy_from_slice(b"XYZ");
    assert_eq!((st, raw), (200, want_s3));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v2_meta_rename_preconditions_copy_range_and_inode_sse() {
    let dir = tmpdir("v2m-ren-sse");
    let server = Server::start_with_threshold(None, &dir, 1024).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // Connect live SSE reader with since=0 and wait for initial heartbeat.
    let mut sse = TcpStream::connect(addr.trim_start_matches("http://")).unwrap();
    sse.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    sse.write_all(
        format!("GET /v1/events?since=0 HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {auth}\r\n\r\n").as_bytes(),
    )
    .unwrap();
    let mut init_buf = String::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = sse.read(&mut chunk).unwrap();
        init_buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
        if init_buf.contains("event: heartbeat") {
            break;
        }
    }

    // Create directories and files to exercise rename-file, rename-dir, copy-range, and SSE fields.
    let (_, d1) = v2_post(&addr, Some(&auth), "mkdir", &json!({"parent_id":"root","name":"d1"}));
    let d1_id = d1["attr"]["node_id"].as_str().unwrap().to_string();
    let (_, d1_child) = v2_post(&addr, Some(&auth), "mkdir", &json!({"parent_id":d1_id,"name":"sub"}));
    let d1_child_id = d1_child["attr"]["node_id"].as_str().unwrap().to_string();

    // Moving directory into own descendant -> 400 INVALID_ARGUMENT (22)
    let (st, v) = v2_post(&addr, Some(&auth), "rename-dir", &json!({
        "src_parent_id": "root", "src_name": "d1",
        "dst_parent_id": d1_child_id, "dst_name": "loop"
    }));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (400, Some("INVALID_ARGUMENT"), Some(22)));

    // Rename-file noreplace + same-dentry no-op + distinct hardlink conflict + CAS replace
    let (_, f_src) = v2_post(&addr, Some(&auth), "create", &json!({
        "parent_id": d1_id, "name": "src", "layout": "single", "exclusive": true,
        "initial_inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"SRC")
    }));
    let src_id = f_src["attr"]["node_id"].as_str().unwrap().to_string();
    let (_, f_dst) = v2_post(&addr, Some(&auth), "create", &json!({
        "parent_id": d1_id, "name": "dst", "layout": "single", "exclusive": true,
        "initial_inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"DST")
    }));
    let dst_id = f_dst["attr"]["node_id"].as_str().unwrap().to_string();
    let (st, _) = v2_post(&addr, Some(&auth), "link", &json!({"src_node_id":src_id,"dst_parent_id":d1_id,"dst_name":"hl"}));
    assert_eq!(st, 200);

    let (st, _) = v2_post(&addr, Some(&auth), "rename-file", &json!({
        "src_parent_id": d1_id, "src_name": "src", "dst_parent_id": d1_id, "dst_name": "src", "noreplace": true
    }));
    assert_eq!(st, 200);
    let (st, v) = v2_post(&addr, Some(&auth), "rename-file", &json!({
        "src_parent_id": d1_id, "src_name": "src", "dst_parent_id": d1_id, "dst_name": "hl", "noreplace": true
    }));
    assert_eq!((st, v["code"].as_str(), v["errno"].as_i64()), (409, Some("ALREADY_EXISTS"), Some(17)));

    let (st, _) = v2_post(&addr, Some(&auth), "rename-file", &json!({
        "src_parent_id": d1_id, "src_name": "src", "dst_parent_id": d1_id, "dst_name": "dst",
        "expected_src_node_id": src_id, "expected_dst_node_id": dst_id, "expected_dst_revision": 1
    }));
    assert_eq!(st, 200);

    // copy-range: s3/single source -> 409 LAYOUT_CONFLICT with remedy="use_client_copy"
    let big = vec![b'B'; 2048];
    let (st, _, _) = http(&addr, req("PUT", "/v1/fs/s3src.bin", Some(&auth), &[], &big), &big);
    assert_eq!(st, 200);
    let (_, s3_lkp) = v2_post(&addr, Some(&auth), "lookup", &json!({"parent_id":"root","name":"s3src.bin"}));
    let s3_src_id = s3_lkp["attr"]["node_id"].as_str().unwrap().to_string();
    let (_, ext_dst) = v2_post(&addr, Some(&auth), "create", &json!({"parent_id":"root","name":"crdst.ext","layout":"extent","exclusive":true}));
    let ext_dst_id = ext_dst["attr"]["node_id"].as_str().unwrap().to_string();
    let (st, v) = v2_post(&addr, Some(&auth), "copy-range", &json!({
        "src_node_id": s3_src_id, "dst_node_id": ext_dst_id, "src_offset": 0, "dst_offset": 0, "length": 16
    }));
    assert_eq!((st, v["code"].as_str(), v["remedy"].as_str()), (409, Some("LAYOUT_CONFLICT"), Some("use_client_copy")));

    // copy-range: extent -> extent overlapping self-copy
    let (_, ext_src) = v2_post(&addr, Some(&auth), "create", &json!({"parent_id":"root","name":"crself.ext","layout":"extent","exclusive":true}));
    let ext_src_id = ext_src["attr"]["node_id"].as_str().unwrap().to_string();
    let seg = b"ABCDEFGH";
    let sha = hex::encode(sha2::Sha256::digest(seg));
    let (_, p) = v2_post(&addr, Some(&auth), "alloc-write", &json!({
        "node_id": ext_src_id, "expected_revision": 1, "new_size": 8,
        "blocks": [{"chunk":0,"off":0,"size":8,"sha256":sha}]
    }));
    put_presigned(p["blocks"][0]["url"].as_str().unwrap(), &p["blocks"][0]["headers"], seg);
    let (st, _) = v2_post(&addr, Some(&auth), "commit-write", &json!({
        "node_id": ext_src_id, "mode": "patch_extent", "expected_revision": 1,
        "upload_id": p["upload_id"], "new_size": 8,
        "slices": [{"chunk":0,"off":0,"len":8,"boff":0,"block_key":format!("x/{sha}"),"block_size":8}]
    }));
    assert_eq!(st, 200);
    let (st, cr) = v2_post(&addr, Some(&auth), "copy-range", &json!({
        "src_node_id": ext_src_id, "dst_node_id": ext_src_id, "src_offset": 0, "dst_offset": 4, "length": 8
    }));
    assert_eq!((st, cr["copied_bytes"].as_i64()), (200, Some(8)));
    assert!(cr["event_seq"].as_i64().unwrap() > 0);
    let (st, _, raw) = http(&addr, req("GET", "/v1/fs/crself.ext", Some(&auth), &[], &[]), &[]);
    assert_eq!((st, raw.as_slice()), (200, b"ABCDABCDEFGH".as_slice()));

    // Verify inode-aware SSE frames were emitted with node_id, parent_node_id, and event_meta!
    let mut live_sse = String::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        match sse.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                live_sse.push_str(&String::from_utf8_lossy(&chunk[..n]));
                if live_sse.contains("/crself.ext") && live_sse.contains(&dst_id) {
                    break;
                }
            }
        }
    }
    assert!(live_sse.contains(&format!("\"node_id\":\"{d1_id}\"")), "missing mkdir node_id:\n{live_sse}");
    assert!(live_sse.contains("\"parent_node_id\":\"root\""), "missing root parent_node_id:\n{live_sse}");
    assert!(live_sse.contains(&format!("\"replaced_node_id\":\"{dst_id}\"")), "missing rename replaced_node_id:\n{live_sse}");
    assert!(live_sse.contains("\"src_name\":\"src\"") && live_sse.contains("\"dst_name\":\"dst\""), "missing rename event_meta names:\n{live_sse}");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_workspace_overlay_populates_size_bytes_from_content() {
    let dir = tmpdir("git-ws-overlay-size");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let create_body = serde_json::to_vec(&json!({
        "root_path": "/repos/overlay-size",
        "repo_url": "file:///tmp/fixture.git",
        "branch_name": "main",
        "base_commit": "1111111111111111111111111111111111111111",
        "head_commit": "1111111111111111111111111111111111111111",
        "mode": "fast"
    }))
    .unwrap();
    let (st, _, wb) = http(
        &addr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &create_body),
        &create_body,
    );
    assert_eq!(st, 200);
    let wid = serde_json::from_slice::<Value>(&wb).unwrap()["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 1. Omitted size_bytes is populated from decoded base64 inline content.
    let payload = b"staged-fast\n";
    let b64 = base64::engine::general_purpose::STANDARD.encode(payload);
    let post_body = serde_json::to_vec(&json!({
        "path": "staged.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "content": b64,
    }))
    .unwrap();
    let (st, _, pb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &post_body,
        ),
        &post_body,
    );
    assert_eq!(st, 200);
    let pv: Value = serde_json::from_slice(&pb).unwrap();
    assert_eq!(pv["size_bytes"].as_i64(), Some(payload.len() as i64));

    // Verify GET /overlay?path=... and GET /overlay both return the populated size_bytes.
    let (st, _, gb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay?path=staged.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let gv: Value = serde_json::from_slice(&gb).unwrap();
    assert_eq!(gv["size_bytes"].as_i64(), Some(payload.len() as i64));
    assert_eq!(gv["content"].as_str(), Some(b64.as_str()));

    let (st, _, lb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let lv: Value = serde_json::from_slice(&lb).unwrap();
    let entries = lv["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["path"].as_str(), Some("staged.txt"));
    assert_eq!(entries[0]["size_bytes"].as_i64(), Some(payload.len() as i64));

    // 2. Explicit size_bytes == 0 with inline content also gets populated.
    let zero_body = serde_json::to_vec(&json!({
        "path": "zero-size.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "size_bytes": 0,
        "content": b64,
    }))
    .unwrap();
    let (st, _, zb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &zero_body,
        ),
        &zero_body,
    );
    assert_eq!(st, 200);
    let zv: Value = serde_json::from_slice(&zb).unwrap();
    assert_eq!(zv["size_bytes"].as_i64(), Some(payload.len() as i64));

    // 3. Explicit non-zero size_bytes is preserved (e.g., remote S3 overlay entry).
    let remote_body = serde_json::to_vec(&json!({
        "path": "large.bin",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "size_bytes": 4096,
    }))
    .unwrap();
    let (st, _, rb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &remote_body,
        ),
        &remote_body,
    );
    assert_eq!(st, 200);
    let rv: Value = serde_json::from_slice(&rb).unwrap();
    assert_eq!(rv["size_bytes"].as_i64(), Some(4096));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_workspace_overlay_pagination() {
    let dir = tmpdir("git-ws-overlay-pages");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let create_body = serde_json::to_vec(&json!({
        "root_path": "/repos/overlay-pages",
        "repo_url": "file:///tmp/fixture.git",
        "branch_name": "main",
        "base_commit": "2222222222222222222222222222222222222222",
        "head_commit": "2222222222222222222222222222222222222222",
        "mode": "fast"
    }))
    .unwrap();
    let (st, _, wb) = http(
        &addr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &create_body),
        &create_body,
    );
    assert_eq!(st, 200);
    let wid = serde_json::from_slice::<Value>(&wb).unwrap()["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Seed 201 overlay entries in reverse order so ORDER BY path is exercised too.
    let b64 = base64::engine::general_purpose::STANDARD.encode(b"x");
    for i in (0..201).rev() {
        let post_body = serde_json::to_vec(&json!({
            "path": format!("entry-{i:03}.txt"),
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": b64,
        }))
        .unwrap();
        let (st, _, _) = http(
            &addr,
            req(
                "POST",
                &format!("/v1/git-workspaces/{wid}/overlay"),
                Some(&auth),
                &[],
                &post_body,
            ),
            &post_body,
        );
        assert_eq!(st, 200);
    }

    // Default page size (200): page 1 has 200 entries + next_after, page 2 has 1 entry + no next_after.
    let (st, _, p1b) = http(
        &addr,
        req("GET", &format!("/v1/git-workspaces/{wid}/overlay"), Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(st, 200);
    let p1: Value = serde_json::from_slice(&p1b).unwrap();
    let p1_entries = p1["entries"].as_array().unwrap();
    assert_eq!(p1_entries.len(), 200);
    assert_eq!(p1_entries[0]["path"].as_str(), Some("entry-000.txt"));
    assert_eq!(p1_entries[199]["path"].as_str(), Some("entry-199.txt"));
    assert_eq!(p1["next_after"].as_str(), Some("entry-199.txt"));

    let (st, _, p2b) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay?after=entry-199.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let p2: Value = serde_json::from_slice(&p2b).unwrap();
    let p2_entries = p2["entries"].as_array().unwrap();
    assert_eq!(p2_entries.len(), 1);
    assert_eq!(p2_entries[0]["path"].as_str(), Some("entry-200.txt"));
    assert!(p2.get("next_after").is_none(), "final page must omit next_after: {p2}");

    // Custom limit=50 walks all 201 entries in 5 pages.
    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    loop {
        pages += 1;
        let path = match &cursor {
            Some(c) => format!("/v1/git-workspaces/{wid}/overlay?limit=50&after={c}"),
            None => format!("/v1/git-workspaces/{wid}/overlay?limit=50"),
        };
        let (st, _, pb) = http(&addr, req("GET", &path, Some(&auth), &[], &[]), &[]);
        assert_eq!(st, 200);
        let pv: Value = serde_json::from_slice(&pb).unwrap();
        for e in pv["entries"].as_array().unwrap() {
            collected.push(e["path"].as_str().unwrap().to_string());
        }
        match pv.get("next_after").and_then(Value::as_str) {
            Some(next) => cursor = Some(next.to_string()),
            None => break,
        }
    }
    assert_eq!(pages, 5);
    assert_eq!(collected.len(), 201);
    for (i, got) in collected.iter().enumerate() {
        assert_eq!(got, &format!("entry-{i:03}.txt"));
    }

    // Over-max limit clamps to 1000 (returns all 201 entries in one page); invalid limits return 400.
    let (st, _, allb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay?limit=2000"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let allv: Value = serde_json::from_slice(&allb).unwrap();
    assert_eq!(allv["entries"].as_array().unwrap().len(), 201);
    assert!(allv.get("next_after").is_none());

    for bad in ["0", "-5", "abc"] {
        let (st, _, _) = http(
            &addr,
            req(
                "GET",
                &format!("/v1/git-workspaces/{wid}/overlay?limit={bad}"),
                Some(&auth),
                &[],
                &[],
            ),
            &[],
        );
        assert_eq!(st, 400, "limit={bad} must return 400");
    }

    // Form-encoded space in after cursor (+ and %20) works seamlessly with Go url.Values.Encode().
    for name in [" a.txt", "a.txt"] {
        let post_body = serde_json::to_vec(&json!({
            "path": name,
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": b64,
        }))
        .unwrap();
        let (st, _, _) = http(
            &addr,
            req(
                "POST",
                &format!("/v1/git-workspaces/{wid}/overlay"),
                Some(&auth),
                &[],
                &post_body,
            ),
            &post_body,
        );
        assert_eq!(st, 200);
    }
    let (st, _, sb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay?limit=1"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let sv: Value = serde_json::from_slice(&sb).unwrap();
    assert_eq!(sv["entries"][0]["path"].as_str(), Some(" a.txt"));
    assert_eq!(sv["next_after"].as_str(), Some(" a.txt"));

    let (st, _, sb2) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay?limit=1&after=+a.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let sv2: Value = serde_json::from_slice(&sb2).unwrap();
    assert_eq!(sv2["entries"][0]["path"].as_str(), Some("a.txt"));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_workspace_overlay_atomic_rename_and_status() {
    let dir = tmpdir("git-ws-overlay-rename");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let create_body = serde_json::to_vec(&json!({
        "root_path": "/repos/overlay-rename",
        "repo_url": "file:///tmp/fixture.git",
        "branch_name": "main",
        "base_commit": "3333333333333333333333333333333333333333",
        "head_commit": "3333333333333333333333333333333333333333",
        "mode": "fast"
    }))
    .unwrap();
    let (st, _, wb) = http(
        &addr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &create_body),
        &create_body,
    );
    assert_eq!(st, 200);
    let wid = serde_json::from_slice::<Value>(&wb).unwrap()["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Seed src.txt in overlay.
    let src_b64 = base64::engine::general_purpose::STANDARD.encode(b"src-content");
    let seed_body = serde_json::to_vec(&json!({
        "path": "src.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "content": src_b64,
    }))
    .unwrap();
    let (st, _, sb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &seed_body,
        ),
        &seed_body,
    );
    assert_eq!(st, 200);
    let src_seeded: Value = serde_json::from_slice(&sb).unwrap();
    let src_updated_at = src_seeded["updated_at"].as_str().unwrap().to_string();
    let src_checksum = src_seeded["checksum_sha256"].as_str().unwrap().to_string();
    assert!(!src_checksum.is_empty());

    // 1. GET status before rename reports committed=false.
    let (st, _, stb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay/rename?op_id=op-1&src_path=src.txt&dst_path=dst.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let stv: Value = serde_json::from_slice(&stb).unwrap();
    assert_eq!(stv["committed"].as_bool(), Some(false));
    assert!(stv.get("src_entry").is_none());

    // 2. Validation rejections -> 400.
    for bad_req in [
        json!({
            "op_id": "bad:id",
            "src_path": "src.txt",
            "dst_path": "dst.txt",
            "dst_entry": {"path": "dst.txt", "op": "upsert", "kind": "file", "content": src_b64}
        }),
        json!({
            "op_id": "bad id",
            "src_path": "src.txt",
            "dst_path": "dst.txt",
            "dst_entry": {"path": "dst.txt", "op": "upsert", "kind": "file", "content": src_b64}
        }),
        json!({
            "op_id": "op-same",
            "src_path": "src.txt",
            "dst_path": "src.txt",
            "dst_entry": {"path": "src.txt", "op": "upsert", "kind": "file", "content": src_b64}
        }),
        json!({
            "op_id": "op-wo",
            "src_path": "src.txt",
            "dst_path": "dst.txt",
            "dst_entry": {"path": "dst.txt", "op": "whiteout", "kind": "file"}
        }),
    ] {
        let body = serde_json::to_vec(&bad_req).unwrap();
        let (st, _, _) = http(
            &addr,
            req(
                "POST",
                &format!("/v1/git-workspaces/{wid}/overlay/rename"),
                Some(&auth),
                &[],
                &body,
            ),
            &body,
        );
        assert_eq!(st, 400, "expected 400 for {bad_req}");
    }

    // 3. Precondition mismatches -> 409 with exact source/destination error messages.
    let bad_src_pre = serde_json::to_vec(&json!({
        "op_id": "op-src-mismatch",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {"path": "dst.txt", "op": "upsert", "kind": "file", "mode": "100644", "content": src_b64},
        "expected_src": {"exists": true, "op": "upsert", "checksum_sha256": "0000000000000000000000000000000000000000000000000000000000000000"},
        "expected_dst": {"exists": false},
    }))
    .unwrap();
    let (st, _, eb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &bad_src_pre,
        ),
        &bad_src_pre,
    );
    assert_eq!(st, 409);
    assert!(
        String::from_utf8_lossy(&eb).contains("source precondition failed"),
        "unexpected error body: {}",
        String::from_utf8_lossy(&eb)
    );

    let bad_dst_pre = serde_json::to_vec(&json!({
        "op_id": "op-dst-mismatch",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {"path": "dst.txt", "op": "upsert", "kind": "file", "mode": "100644", "content": src_b64},
        "expected_src": {"exists": true, "op": "upsert", "mode": "100644", "checksum_sha256": src_checksum, "size_bytes": 11, "updated_at": src_updated_at},
        "expected_dst": {"exists": true, "op": "upsert"},
    }))
    .unwrap();
    let (st, _, eb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &bad_dst_pre,
        ),
        &bad_dst_pre,
    );
    assert_eq!(st, 409);
    assert!(
        String::from_utf8_lossy(&eb).contains("destination precondition failed"),
        "unexpected error body: {}",
        String::from_utf8_lossy(&eb)
    );

    // 4. Normal atomic rename with matching preconditions succeeds and strips internal marker.
    let rename_payload = json!({
        "op_id": "op-1",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {
            "path": "dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": src_b64,
        },
        "src_whiteout": {
            "path": "src.txt",
            "op": "whiteout",
            "kind": "file",
        },
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": src_checksum,
            "size_bytes": 11,
            "updated_at": src_updated_at,
        },
        "expected_dst": {
            "exists": false,
        },
    });
    let rename_body = serde_json::to_vec(&rename_payload).unwrap();
    let (st, _, rb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &rename_body,
        ),
        &rename_body,
    );
    assert_eq!(st, 200);
    let rv: Value = serde_json::from_slice(&rb).unwrap();
    assert_eq!(rv["src_entry"]["op"].as_str(), Some("whiteout"));
    assert_eq!(rv["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(rv["dst_entry"]["path"].as_str(), Some("dst.txt"));
    assert_eq!(rv["dst_entry"]["content"].as_str(), Some(src_b64.as_str()));
    assert!(!rv.get("replayed").and_then(Value::as_bool).unwrap_or(false));

    // Neither GET /overlay?path=src.txt nor GET /overlay leaks the internal marker.
    let (st, _, gsb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay?path=src.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let gsv: Value = serde_json::from_slice(&gsb).unwrap();
    assert_eq!(gsv["storage_ref"].as_str(), Some(""));
    let (st, _, glb) = http(
        &addr,
        req("GET", &format!("/v1/git-workspaces/{wid}/overlay"), Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(st, 200);
    assert!(!String::from_utf8_lossy(&glb).contains("rename-op:"));

    // 5. Concurrent independent writer updates dst.txt to "newer-dst".
    let newer_b64 = base64::engine::general_purpose::STANDARD.encode(b"newer-dst");
    let newer_body = serde_json::to_vec(&json!({
        "path": "dst.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "content": newer_b64,
    }))
    .unwrap();
    let (st, _, _) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &newer_body,
        ),
        &newer_body,
    );
    assert_eq!(st, 200);

    // 6. Idempotent replay with same op_id + payload returns replayed=true WITHOUT clobbering dst.txt!
    let (st, _, repb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &rename_body,
        ),
        &rename_body,
    );
    assert_eq!(st, 200);
    let repv: Value = serde_json::from_slice(&repb).unwrap();
    assert_eq!(repv["replayed"].as_bool(), Some(true));
    assert_eq!(repv["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(repv["dst_entry"]["content"].as_str(), Some(newer_b64.as_str()));

    // 7. Reusing the same op_id with a different payload returns 409 conflict.
    let diff_body = serde_json::to_vec(&json!({
        "op_id": "op-1",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {
            "path": "dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": newer_b64,
        },
    }))
    .unwrap();
    let (st, _, diff_eb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &diff_body,
        ),
        &diff_body,
    );
    assert_eq!(st, 409);
    assert!(
        String::from_utf8_lossy(&diff_eb).contains("op_id reused with different payload"),
        "unexpected conflict body: {}",
        String::from_utf8_lossy(&diff_eb)
    );

    // 8. GET status returns committed=true with live dst_entry="newer-dst" and sanitized src_entry.
    let (st, _, stb2) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay/rename?op_id=op-1&src_path=src.txt&dst_path=dst.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let stv2: Value = serde_json::from_slice(&stb2).unwrap();
    assert_eq!(stv2["committed"].as_bool(), Some(true));
    assert_eq!(stv2["src_entry"]["op"].as_str(), Some("whiteout"));
    assert_eq!(stv2["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(stv2["dst_entry"]["content"].as_str(), Some(newer_b64.as_str()));

    // Wrong op_id reports committed=false.
    let (st, _, stb3) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay/rename?op_id=op-other&src_path=src.txt&dst_path=dst.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let stv3: Value = serde_json::from_slice(&stb3).unwrap();
    assert_eq!(stv3["committed"].as_bool(), Some(false));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_overlay_rename_abort_fences_delayed_rename_and_reports_committed() {
    let dir = tmpdir("git-ws-overlay-rename-abort");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let ws_body = serde_json::to_vec(&json!({
        "root_path": "/repo",
        "repo_url": "https://example.com/repo.git",
    }))
    .unwrap();
    let (st, _, wb) = http(
        &addr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &ws_body),
        &ws_body,
    );
    assert_eq!(st, 200);
    let wid = serde_json::from_slice::<Value>(&wb).unwrap()["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 1. Validation rejections -> 400.
    for bad in [
        json!({
            "src_path": "a.txt",
            "expected_src": {"exists": false},
            "src_fence_entry": {"path": "a.txt", "op": "upsert", "kind": "file"}
        }),
        json!({
            "op_id": "op-no-exp",
            "src_path": "a.txt"
        }),
        json!({
            "op_id": "op-no-ts",
            "src_path": "a.txt",
            "expected_src": {"exists": true, "op": "upsert"}
        }),
        json!({
            "op_id": "op-no-fence",
            "src_path": "a.txt",
            "expected_src": {"exists": false}
        }),
        json!({
            "op_id": "op-wo-fence",
            "src_path": "a.txt",
            "expected_src": {"exists": false},
            "src_fence_entry": {"path": "a.txt", "op": "whiteout", "kind": "file"}
        }),
        json!({
            "op_id": "op-same-path",
            "src_path": "a.txt",
            "dst_path": "a.txt",
            "expected_src": {"exists": false},
            "src_fence_entry": {"path": "a.txt", "op": "upsert", "kind": "file"}
        }),
        json!({
            "op_id": "op-exp-dst-no-path",
            "src_path": "a.txt",
            "expected_src": {"exists": false},
            "expected_dst": {"exists": false},
            "src_fence_entry": {"path": "a.txt", "op": "upsert", "kind": "file"}
        }),
        json!({
            "op_id": "op-exp-dst-no-ts",
            "src_path": "a.txt",
            "dst_path": "b.txt",
            "expected_src": {"exists": false},
            "expected_dst": {"exists": true, "op": "upsert"},
            "src_fence_entry": {"path": "a.txt", "op": "upsert", "kind": "file"}
        }),
        json!({
            "op_id": "op-exp-dst-bad-ts",
            "src_path": "a.txt",
            "dst_path": "b.txt",
            "expected_src": {"exists": false},
            "expected_dst": {"exists": true, "updated_at": "not-rfc3339"},
            "src_fence_entry": {"path": "a.txt", "op": "upsert", "kind": "file"}
        }),
    ] {
        let body = serde_json::to_vec(&bad).unwrap();
        let (st, _, _) = http(
            &addr,
            req(
                "POST",
                &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
                Some(&auth),
                &[],
                &body,
            ),
            &body,
        );
        assert_eq!(st, 400, "expected 400 for {bad}");
    }

    // 2. Overlay-src abort bumps updated_at by >= 1ms and fences delayed POST -> 409!
    let src_b64 = base64::engine::general_purpose::STANDARD.encode(b"overlay-src");
    let seed_src = serde_json::to_vec(&json!({
        "path": "src.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "content": src_b64,
    }))
    .unwrap();
    let (st, _, sb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &seed_src,
        ),
        &seed_src,
    );
    assert_eq!(st, 200);
    let seeded: Value = serde_json::from_slice(&sb).unwrap();
    let orig_ts = seeded["updated_at"].as_str().unwrap().to_string();
    let orig_cs = seeded["checksum_sha256"].as_str().unwrap().to_string();

    let abort_overlay_body = serde_json::to_vec(&json!({
        "op_id": "op-delayed-overlay",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": orig_cs,
            "size_bytes": 11,
            "updated_at": orig_ts,
        }
    }))
    .unwrap();
    let (st, _, ab) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_overlay_body,
        ),
        &abort_overlay_body,
    );
    assert_eq!(st, 200);
    let av: Value = serde_json::from_slice(&ab).unwrap();
    assert_eq!(av["outcome"].as_str(), Some("aborted"));
    let bumped_ts = av["src_entry"]["updated_at"].as_str().unwrap().to_string();
    assert_ne!(bumped_ts, orig_ts);
    let orig_ms = chrono::DateTime::parse_from_rfc3339(&orig_ts)
        .unwrap()
        .timestamp_millis();
    let bumped_ms = chrono::DateTime::parse_from_rfc3339(&bumped_ts)
        .unwrap()
        .timestamp_millis();
    assert!(bumped_ms >= orig_ms + 1, "bumped_ms={bumped_ms} orig_ms={orig_ms}");

    // Delayed POST carrying original expected_src MUST be rejected with 409!
    let delayed_overlay_rename = serde_json::to_vec(&json!({
        "op_id": "op-delayed-overlay",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {
            "path": "dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": src_b64,
        },
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": orig_cs,
            "size_bytes": 11,
            "updated_at": orig_ts,
        },
        "expected_dst": {"exists": false},
    }))
    .unwrap();
    let (st, _, _) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &delayed_overlay_rename,
        ),
        &delayed_overlay_rename,
    );
    assert_eq!(st, 409);

    // Repeating abort is idempotent and does not advance updated_at again.
    let (st, _, ab2) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_overlay_body,
        ),
        &abort_overlay_body,
    );
    assert_eq!(st, 200);
    let av2: Value = serde_json::from_slice(&ab2).unwrap();
    assert_eq!(av2["outcome"].as_str(), Some("aborted"));
    assert_eq!(av2["src_entry"]["updated_at"].as_str(), Some(bumped_ts.as_str()));

    // 3. Clean-tree-src abort (expected_src.exists == false) inserts src_fence_entry and fences delayed POST -> 409!
    let clean_b64 = base64::engine::general_purpose::STANDARD.encode(b"clean-tree-bytes");
    let abort_clean_body = serde_json::to_vec(&json!({
        "op_id": "op-delayed-clean",
        "src_path": "clean.txt",
        "dst_path": "clean-dst.txt",
        "expected_src": {"exists": false},
        "src_fence_entry": {
            "path": "clean.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": clean_b64,
        }
    }))
    .unwrap();
    let (st, _, cab) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_clean_body,
        ),
        &abort_clean_body,
    );
    assert_eq!(st, 200);
    let cav: Value = serde_json::from_slice(&cab).unwrap();
    assert_eq!(cav["outcome"].as_str(), Some("aborted"));
    assert_eq!(cav["src_entry"]["path"].as_str(), Some("clean.txt"));
    assert_eq!(cav["src_entry"]["content"].as_str(), Some(clean_b64.as_str()));

    let delayed_clean_rename = serde_json::to_vec(&json!({
        "op_id": "op-delayed-clean",
        "src_path": "clean.txt",
        "dst_path": "clean-dst.txt",
        "dst_entry": {
            "path": "clean-dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": clean_b64,
        },
        "expected_src": {"exists": false},
        "expected_dst": {"exists": false},
    }))
    .unwrap();
    let (st, _, _) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &delayed_clean_rename,
        ),
        &delayed_clean_rename,
    );
    assert_eq!(st, 409);

    // 4. Post-commit abort returns outcome="committed" with sanitized src_entry and live dst_entry!
    let commit_rename = serde_json::to_vec(&json!({
        "op_id": "op-commit-first",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {
            "path": "dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": src_b64,
        },
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "updated_at": bumped_ts,
        },
        "expected_dst": {"exists": false},
    }))
    .unwrap();
    let (st, _, _) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &commit_rename,
        ),
        &commit_rename,
    );
    assert_eq!(st, 200);

    let abort_after_commit = serde_json::to_vec(&json!({
        "op_id": "op-commit-first",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "updated_at": bumped_ts,
        }
    }))
    .unwrap();
    let (st, _, acb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_after_commit,
        ),
        &abort_after_commit,
    );
    assert_eq!(st, 200);
    let acv: Value = serde_json::from_slice(&acb).unwrap();
    assert_eq!(acv["outcome"].as_str(), Some("committed"));
    assert_eq!(acv["src_entry"]["op"].as_str(), Some("whiteout"));
    assert_eq!(acv["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(acv["dst_entry"]["path"].as_str(), Some("dst.txt"));
    assert_eq!(acv["dst_entry"]["content"].as_str(), Some(src_b64.as_str()));
    assert_eq!(acv["dst_entry"]["storage_ref"].as_str(), Some(""));

    // 5. Clean-tree abort retry is ALSO idempotent via rename-abort-op: (NOT "indeterminate"!).
    let (st, _, cab2) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_clean_body,
        ),
        &abort_clean_body,
    );
    assert_eq!(st, 200);
    let cav2: Value = serde_json::from_slice(&cab2).unwrap();
    assert_eq!(cav2["outcome"].as_str(), Some("aborted"));
    assert_eq!(cav2["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(
        cav2["src_entry"]["updated_at"].as_str(),
        cav["src_entry"]["updated_at"].as_str()
    );

    // A different op_id attempting abort against the same fenced clean-tree row returns "indeterminate".
    let diff_op_abort = serde_json::to_vec(&json!({
        "op_id": "op-other-clean",
        "src_path": "clean.txt",
        "dst_path": "clean-dst.txt",
        "expected_src": {"exists": false},
        "src_fence_entry": {
            "path": "clean.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": clean_b64,
        }
    }))
    .unwrap();
    let (st, _, dab) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &diff_op_abort,
        ),
        &diff_op_abort,
    );
    assert_eq!(st, 200);
    let dav: Value = serde_json::from_slice(&dab).unwrap();
    assert_eq!(dav["outcome"].as_str(), Some("indeterminate"));
    assert_eq!(dav["src_entry"]["storage_ref"].as_str(), Some(""));

    // Neither GET /overlay?path=... nor GET /overlay leaks any internal marker.
    let (st, _, glb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let gls = String::from_utf8_lossy(&glb);
    assert!(!gls.contains("rename-op:"), "leaked rename-op: {gls}");
    assert!(!gls.contains("rename-dst-op:"), "leaked rename-dst-op: {gls}");
    assert!(
        !gls.contains("rename-abort-op:"),
        "leaked rename-abort-op: {gls}"
    );

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_overlay_rename_dst_marker_committed_and_double_overwrite_indeterminate() {
    let dir = tmpdir("git-ws-overlay-rename-dst-marker");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let ws_body = serde_json::to_vec(&json!({
        "root_path": "/repo-dst-marker",
        "repo_url": "https://example.com/repo.git",
    }))
    .unwrap();
    let (st, _, wb) = http(
        &addr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &ws_body),
        &ws_body,
    );
    assert_eq!(st, 200);
    let wid = serde_json::from_slice::<Value>(&wb).unwrap()["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Seed src.txt = SRC and verify monotonic updated_at + forgery stripping on POST /overlay.
    let src_b64 = base64::engine::general_purpose::STANDARD.encode(b"SRC");
    let seed_src = serde_json::to_vec(&json!({
        "path": "src.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "storage_ref": "rename-dst-op:forged-op:deadbeef",
        "content": src_b64,
    }))
    .unwrap();
    let (st, _, sb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &seed_src,
        ),
        &seed_src,
    );
    assert_eq!(st, 200);
    let sv: Value = serde_json::from_slice(&sb).unwrap();
    assert_eq!(sv["storage_ref"].as_str(), Some(""));
    let src_ts = sv["updated_at"].as_str().unwrap().to_string();
    let src_cs = sv["checksum_sha256"].as_str().unwrap().to_string();

    // Forged storage_ref must not fool GET /overlay/rename.
    let (st, _, fg) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay/rename?op_id=forged-op&src_path=other.txt&dst_path=src.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&fg).unwrap()["committed"].as_bool(),
        Some(false)
    );

    // Commit atomic rename src.txt -> dst.txt with op-qiffang.
    let rename_payload = json!({
        "op_id": "op-qiffang",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {
            "path": "dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": src_b64,
        },
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": src_cs,
            "size_bytes": 3,
            "updated_at": src_ts,
        },
        "expected_dst": {"exists": false},
    });
    let rename_body = serde_json::to_vec(&rename_payload).unwrap();
    let (st, _, rb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &rename_body,
        ),
        &rename_body,
    );
    assert_eq!(st, 200);
    let rbs = String::from_utf8_lossy(&rb);
    assert!(!rbs.contains("rename-op:") && !rbs.contains("rename-dst-op:"));
    let rv: Value = serde_json::from_slice(&rb).unwrap();
    let src_wo_ts = rv["src_entry"]["updated_at"].as_str().unwrap().to_string();
    let dst_ts = rv["dst_entry"]["updated_at"].as_str().unwrap().to_string();
    assert!(
        chrono::DateTime::parse_from_rfc3339(&src_wo_ts)
            .unwrap()
            .timestamp_millis()
            >= chrono::DateTime::parse_from_rfc3339(&src_ts)
                .unwrap()
                .timestamp_millis()
                + 1
    );

    // Another client upserts src.txt = NEWSRC, erasing src's whiteout marker!
    let newsrc_b64 = base64::engine::general_purpose::STANDARD.encode(b"NEWSRC");
    let upsert_newsrc = serde_json::to_vec(&json!({
        "path": "src.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "content": newsrc_b64,
    }))
    .unwrap();
    let (st, _, nsb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &upsert_newsrc,
        ),
        &upsert_newsrc,
    );
    assert_eq!(st, 200);
    let nsv: Value = serde_json::from_slice(&nsb).unwrap();
    let newsrc_ts = nsv["updated_at"].as_str().unwrap().to_string();
    assert!(
        chrono::DateTime::parse_from_rfc3339(&newsrc_ts)
            .unwrap()
            .timestamp_millis()
            >= chrono::DateTime::parse_from_rfc3339(&src_wo_ts)
                .unwrap()
                .timestamp_millis()
                + 1
    );

    // 1. POST /overlay/rename/abort STILL proves "committed" via dst's rename-dst-op: marker!
    let abort_body = serde_json::to_vec(&json!({
        "op_id": "op-qiffang",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": src_cs,
            "size_bytes": 3,
            "updated_at": src_ts,
        },
    }))
    .unwrap();
    let (st, _, ab) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_body,
        ),
        &abort_body,
    );
    assert_eq!(st, 200);
    let abs = String::from_utf8_lossy(&ab);
    assert!(!abs.contains("rename-op:") && !abs.contains("rename-dst-op:") && !abs.contains("rename-abort-op:"));
    let av: Value = serde_json::from_slice(&ab).unwrap();
    assert_eq!(av["outcome"].as_str(), Some("committed"));
    assert_eq!(av["src_entry"]["op"].as_str(), Some("upsert"));
    assert_eq!(av["src_entry"]["content"].as_str(), Some(newsrc_b64.as_str()));
    assert_eq!(av["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(av["dst_entry"]["content"].as_str(), Some(src_b64.as_str()));
    assert_eq!(av["dst_entry"]["storage_ref"].as_str(), Some(""));

    // 2. GET /overlay/rename ALSO recognizes committed=true via dst's marker!
    let (st, _, stb) = http(
        &addr,
        req(
            "GET",
            &format!("/v1/git-workspaces/{wid}/overlay/rename?op_id=op-qiffang&src_path=src.txt&dst_path=dst.txt"),
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let stbs = String::from_utf8_lossy(&stb);
    assert!(!stbs.contains("rename-dst-op:"));
    let stv: Value = serde_json::from_slice(&stb).unwrap();
    assert_eq!(stv["committed"].as_bool(), Some(true));
    assert_eq!(stv["src_entry"]["content"].as_str(), Some(newsrc_b64.as_str()));
    assert_eq!(stv["dst_entry"]["content"].as_str(), Some(src_b64.as_str()));

    // 3. POST /overlay/rename replay ALSO recognizes replayed=true via dst's marker without clobbering NEWSRC!
    let (st, _, repb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &rename_body,
        ),
        &rename_body,
    );
    assert_eq!(st, 200);
    let repbs = String::from_utf8_lossy(&repb);
    assert!(!repbs.contains("rename-dst-op:"));
    let repv: Value = serde_json::from_slice(&repb).unwrap();
    assert_eq!(repv["replayed"].as_bool(), Some(true));
    assert_eq!(repv["src_entry"]["content"].as_str(), Some(newsrc_b64.as_str()));
    assert_eq!(repv["dst_entry"]["content"].as_str(), Some(src_b64.as_str()));

    // Reusing op-qiffang with a different payload still conflicts (409) via dst's marker.
    let diff_body = serde_json::to_vec(&json!({
        "op_id": "op-qiffang",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "dst_entry": {
            "path": "dst.txt",
            "op": "upsert",
            "kind": "file",
            "mode": "100644",
            "content": newsrc_b64,
        },
    }))
    .unwrap();
    let (st, _, _) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename"),
            Some(&auth),
            &[],
            &diff_body,
        ),
        &diff_body,
    );
    assert_eq!(st, 409);

    // 4. Now overwrite dst.txt = NEWDST as well -> BOTH markers erased!
    let newdst_b64 = base64::engine::general_purpose::STANDARD.encode(b"NEWDST");
    let upsert_newdst = serde_json::to_vec(&json!({
        "path": "dst.txt",
        "op": "upsert",
        "kind": "file",
        "mode": "100644",
        "content": newdst_b64,
    }))
    .unwrap();
    let (st, _, ndb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay"),
            Some(&auth),
            &[],
            &upsert_newdst,
        ),
        &upsert_newdst,
    );
    assert_eq!(st, 200);
    let ndv: Value = serde_json::from_slice(&ndb).unwrap();
    assert!(
        chrono::DateTime::parse_from_rfc3339(ndv["updated_at"].as_str().unwrap())
            .unwrap()
            .timestamp_millis()
            >= chrono::DateTime::parse_from_rfc3339(&dst_ts)
                .unwrap()
                .timestamp_millis()
                + 1
    );

    // POST /overlay/rename/abort MUST return "indeterminate" (NOT "aborted"!) with live NEWSRC / NEWDST.
    let (st, _, indb) = http(
        &addr,
        req(
            "POST",
            &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"),
            Some(&auth),
            &[],
            &abort_body,
        ),
        &abort_body,
    );
    assert_eq!(st, 200);
    let indv: Value = serde_json::from_slice(&indb).unwrap();
    assert_eq!(indv["outcome"].as_str(), Some("indeterminate"));
    assert_eq!(indv["src_entry"]["content"].as_str(), Some(newsrc_b64.as_str()));
    assert_eq!(indv["dst_entry"]["content"].as_str(), Some(newdst_b64.as_str()));
    assert_eq!(indv["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(indv["dst_entry"]["storage_ref"].as_str(), Some(""));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn git_overlay_rename_abort_expected_dst_proves_aborted_on_source_only_change() {
    let dir = tmpdir("git-ws-overlay-rename-abort-exp-dst");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let ws_body = serde_json::to_vec(&json!({
        "root_path": "/repo-exp-dst",
        "repo_url": "https://example.com/repo.git",
    }))
    .unwrap();
    let (st, _, wb) = http(
        &addr,
        req("POST", "/v1/git-workspaces", Some(&auth), &[], &ws_body),
        &ws_body,
    );
    assert_eq!(st, 200);
    let wid = serde_json::from_slice::<Value>(&wb).unwrap()["workspace_id"]
        .as_str()
        .unwrap()
        .to_string();

    // Seed src.txt = SRC@Tsrc and dst.txt = OLD@T0.
    let src_b64 = base64::engine::general_purpose::STANDARD.encode(b"SRC");
    let old_b64 = base64::engine::general_purpose::STANDARD.encode(b"OLD");
    let seed_src = serde_json::to_vec(&json!({
        "path": "src.txt", "op": "upsert", "kind": "file", "mode": "100644", "content": src_b64,
    }))
    .unwrap();
    let (st, _, sb) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay"), Some(&auth), &[], &seed_src),
        &seed_src,
    );
    assert_eq!(st, 200);
    let sv: Value = serde_json::from_slice(&sb).unwrap();
    let src_ts = sv["updated_at"].as_str().unwrap().to_string();
    let src_cs = sv["checksum_sha256"].as_str().unwrap().to_string();

    let seed_dst = serde_json::to_vec(&json!({
        "path": "dst.txt", "op": "upsert", "kind": "file", "mode": "100644", "content": old_b64,
    }))
    .unwrap();
    let (st, _, db) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay"), Some(&auth), &[], &seed_dst),
        &seed_dst,
    );
    assert_eq!(st, 200);
    let dv: Value = serde_json::from_slice(&db).unwrap();
    let dst_t0 = dv["updated_at"].as_str().unwrap().to_string();
    let dst_cs = dv["checksum_sha256"].as_str().unwrap().to_string();

    // Another client modifies ONLY src.txt = NEWSRC (dst.txt remains OLD@T0).
    let newsrc_b64 = base64::engine::general_purpose::STANDARD.encode(b"NEWSRC");
    let upsert_newsrc = serde_json::to_vec(&json!({
        "path": "src.txt", "op": "upsert", "kind": "file", "mode": "100644", "content": newsrc_b64,
    }))
    .unwrap();
    let (st, _, nsb) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay"), Some(&auth), &[], &upsert_newsrc),
        &upsert_newsrc,
    );
    assert_eq!(st, 200);
    let newsrc_ts = serde_json::from_slice::<Value>(&nsb).unwrap()["updated_at"]
        .as_str()
        .unwrap()
        .to_string();

    // 1. With expected_dst = OLD@T0 -> proves rename never committed -> outcome="aborted" (no mutation).
    let abort_with_dst = serde_json::to_vec(&json!({
        "op_id": "op-src-only",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": src_cs,
            "size_bytes": 3,
            "updated_at": src_ts,
        },
        "expected_dst": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": dst_cs,
            "size_bytes": 3,
            "updated_at": dst_t0,
        },
    }))
    .unwrap();
    let (st, _, ab) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"), Some(&auth), &[], &abort_with_dst),
        &abort_with_dst,
    );
    assert_eq!(st, 200);
    let av: Value = serde_json::from_slice(&ab).unwrap();
    assert_eq!(av["outcome"].as_str(), Some("aborted"));
    assert_eq!(av["src_entry"]["content"].as_str(), Some(newsrc_b64.as_str()));
    assert_eq!(av["src_entry"]["updated_at"].as_str(), Some(newsrc_ts.as_str()));
    assert_eq!(av["src_entry"]["storage_ref"].as_str(), Some(""));
    assert_eq!(av["dst_entry"]["content"].as_str(), Some(old_b64.as_str()));
    assert_eq!(av["dst_entry"]["updated_at"].as_str(), Some(dst_t0.as_str()));
    assert_eq!(av["dst_entry"]["storage_ref"].as_str(), Some(""));

    // 2. Without expected_dst -> cannot distinguish from double-overwrite -> outcome="indeterminate".
    let abort_without_dst = serde_json::to_vec(&json!({
        "op_id": "op-src-only",
        "src_path": "src.txt",
        "dst_path": "dst.txt",
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "mode": "100644",
            "checksum_sha256": src_cs,
            "size_bytes": 3,
            "updated_at": src_ts,
        },
    }))
    .unwrap();
    let (st, _, ab_no_dst) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"), Some(&auth), &[], &abort_without_dst),
        &abort_without_dst,
    );
    assert_eq!(st, 200);
    let av_no_dst: Value = serde_json::from_slice(&ab_no_dst).unwrap();
    assert_eq!(av_no_dst["outcome"].as_str(), Some("indeterminate"));

    // 3. Absent dst (expected_dst.exists == false) when src changed and dst still absent -> "aborted".
    let abort_absent_dst = serde_json::to_vec(&json!({
        "op_id": "op-absent-dst",
        "src_path": "src.txt",
        "dst_path": "never-existed.txt",
        "expected_src": {
            "exists": true,
            "op": "upsert",
            "updated_at": src_ts,
        },
        "expected_dst": {
            "exists": false,
        },
    }))
    .unwrap();
    let (st, _, ab_abs) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"), Some(&auth), &[], &abort_absent_dst),
        &abort_absent_dst,
    );
    assert_eq!(st, 200);
    let av_abs: Value = serde_json::from_slice(&ab_abs).unwrap();
    assert_eq!(av_abs["outcome"].as_str(), Some("aborted"));
    assert_eq!(av_abs["src_entry"]["updated_at"].as_str(), Some(newsrc_ts.as_str()));
    assert!(av_abs.get("dst_entry").is_none());

    // 4. Now ALSO overwrite dst.txt = NEWDST (both changed) -> expected_dst=OLD@T0 no longer matches -> "indeterminate"!
    let newdst_b64 = base64::engine::general_purpose::STANDARD.encode(b"NEWDST");
    let upsert_newdst = serde_json::to_vec(&json!({
        "path": "dst.txt", "op": "upsert", "kind": "file", "mode": "100644", "content": newdst_b64,
    }))
    .unwrap();
    let (st, _, _) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay"), Some(&auth), &[], &upsert_newdst),
        &upsert_newdst,
    );
    assert_eq!(st, 200);

    let (st, _, ab_both) = http(
        &addr,
        req("POST", &format!("/v1/git-workspaces/{wid}/overlay/rename/abort"), Some(&auth), &[], &abort_with_dst),
        &abort_with_dst,
    );
    assert_eq!(st, 200);
    let av_both: Value = serde_json::from_slice(&ab_both).unwrap();
    assert_eq!(av_both["outcome"].as_str(), Some("indeterminate"));
    assert_eq!(av_both["src_entry"]["content"].as_str(), Some(newsrc_b64.as_str()));
    assert_eq!(av_both["dst_entry"]["content"].as_str(), Some(newdst_b64.as_str()));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v2_meta_commit_write_mtime_ms_and_validation() {
    let dir = tmpdir("v2m-commit-mtime");
    let server = Server::start_with_threshold(None, &dir, 128).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    // 1. replace_inline with explicit mtime_ms
    let (st, f_inline) = v2_post(
        &addr,
        Some(&auth),
        "create",
        &json!({"parent_id": "root", "name": "inline.txt", "layout": "single", "exclusive": true}),
    );
    assert_eq!(st, 200);
    let inline_id = f_inline["attr"]["node_id"].as_str().unwrap().to_string();

    let mt_replace: i64 = 1_700_000_123_456;
    let (st, c1) = v2_post(
        &addr,
        Some(&auth),
        "commit-write",
        &json!({
            "node_id": inline_id,
            "mode": "replace_inline",
            "expected_revision": 1,
            "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"hello-world"),
            "mtime_ms": mt_replace
        }),
    );
    assert_eq!(st, 200);
    assert_eq!(c1["attr"]["mtime_ms"].as_i64(), Some(mt_replace));
    let (st, ga1) = v2_post(&addr, Some(&auth), "getattr", &json!({"node_id": inline_id}));
    assert_eq!((st, ga1["attr"]["mtime_ms"].as_i64()), (200, Some(mt_replace)));

    // 2. patch_inline with explicit mtime_ms
    let mt_patch: i64 = 1_700_000_234_567;
    let (st, c2) = v2_post(
        &addr,
        Some(&auth),
        "commit-write",
        &json!({
            "node_id": inline_id,
            "mode": "patch_inline",
            "expected_revision": 2,
            "inline_offset": 6,
            "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"DRIVE"),
            "mtime_ms": mt_patch
        }),
    );
    assert_eq!(st, 200);
    assert_eq!(c2["attr"]["mtime_ms"].as_i64(), Some(mt_patch));
    let (st, ga2) = v2_post(&addr, Some(&auth), "getattr", &json!({"node_id": inline_id}));
    assert_eq!((st, ga2["attr"]["mtime_ms"].as_i64()), (200, Some(mt_patch)));

    // 3. patch_extent with explicit mtime_ms
    let (st, f_ext) = v2_post(
        &addr,
        Some(&auth),
        "create",
        &json!({"parent_id": "root", "name": "ext.bin", "layout": "extent", "exclusive": true}),
    );
    assert_eq!(st, 200);
    let ext_id = f_ext["attr"]["node_id"].as_str().unwrap().to_string();

    let payload = b"extent-mtime-payload";
    let sha = hex::encode(sha2::Sha256::digest(payload));
    let (st, plan) = v2_post(
        &addr,
        Some(&auth),
        "alloc-write",
        &json!({
            "node_id": ext_id,
            "expected_revision": 1,
            "new_size": payload.len(),
            "blocks": [{"chunk": 0, "off": 0, "size": payload.len(), "sha256": sha}]
        }),
    );
    assert_eq!(st, 200);
    let blk = &plan["blocks"][0];
    put_presigned(blk["url"].as_str().unwrap(), &blk["headers"], payload);

    let mt_extent: i64 = 1_700_000_345_678;
    let (st, c3) = v2_post(
        &addr,
        Some(&auth),
        "commit-write",
        &json!({
            "node_id": ext_id,
            "mode": "patch_extent",
            "expected_revision": 1,
            "upload_id": plan["upload_id"],
            "new_size": payload.len(),
            "slices": [{
                "chunk": 0,
                "off": 0,
                "len": payload.len(),
                "boff": 0,
                "block_key": blk["block_key"],
                "block_size": payload.len()
            }],
            "mtime_ms": mt_extent
        }),
    );
    assert_eq!(st, 200);
    assert_eq!(c3["attr"]["mtime_ms"].as_i64(), Some(mt_extent));
    let (st, ga3) = v2_post(&addr, Some(&auth), "getattr", &json!({"node_id": ext_id}));
    assert_eq!((st, ga3["attr"]["mtime_ms"].as_i64()), (200, Some(mt_extent)));

    // 4. Negative mtime_ms rejected with 400 INVALID_ARGUMENT across all modes
    for (mode, extra) in [
        (
            "replace_inline",
            json!({
                "node_id": inline_id,
                "mode": "replace_inline",
                "expected_revision": 3,
                "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"x"),
                "mtime_ms": -1
            }),
        ),
        (
            "patch_inline",
            json!({
                "node_id": inline_id,
                "mode": "patch_inline",
                "expected_revision": 3,
                "inline_offset": 0,
                "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"x"),
                "mtime_ms": -5
            }),
        ),
        (
            "patch_extent",
            json!({
                "node_id": ext_id,
                "mode": "patch_extent",
                "expected_revision": 2,
                "upload_id": "up-invalid",
                "new_size": 1,
                "slices": [],
                "mtime_ms": -1
            }),
        ),
    ] {
        let (st, err) = v2_post(&addr, Some(&auth), "commit-write", &extra);
        assert_eq!(
            (st, err["code"].as_str(), err["errno"].as_i64()),
            (400, Some("INVALID_ARGUMENT"), Some(22)),
            "negative mtime_ms must fail for mode={mode}"
        );
    }

    // 5. Persistence across server restart (remount)
    drop(server);
    let server2 = Server::start_with_threshold(None, &dir, 128).unwrap();
    let addr2 = server2.addr();
    let (st, ga_inline_re) = v2_post(&addr2, Some(&auth), "getattr", &json!({"node_id": inline_id}));
    assert_eq!((st, ga_inline_re["attr"]["mtime_ms"].as_i64()), (200, Some(mt_patch)));
    let (st, ga_ext_re) = v2_post(&addr2, Some(&auth), "getattr", &json!({"node_id": ext_id}));
    assert_eq!((st, ga_ext_re["attr"]["mtime_ms"].as_i64()), (200, Some(mt_extent)));

    // 6. Omitting mtime_ms falls back to current server clock (does not keep old mtime_ms)
    let before_ms = super::store::now_millis();
    let (st, c_now) = v2_post(
        &addr2,
        Some(&auth),
        "commit-write",
        &json!({
            "node_id": inline_id,
            "mode": "replace_inline",
            "expected_revision": 3,
            "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"now-mtime")
        }),
    );
    let after_ms = super::store::now_millis();
    assert_eq!(st, 200);
    let got_now = c_now["attr"]["mtime_ms"].as_i64().unwrap();
    assert!(
        got_now >= before_ms && got_now <= after_ms,
        "omitted mtime_ms={got_now} not in [{before_ms}, {after_ms}]"
    );

    // 7. Zero mtime_ms (Unix epoch) is accepted and preserved.
    let (st, c_zero) = v2_post(
        &addr2,
        Some(&auth),
        "commit-write",
        &json!({
            "node_id": inline_id,
            "mode": "replace_inline",
            "expected_revision": 4,
            "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"epoch"),
            "mtime_ms": 0
        }),
    );
    assert_eq!((st, c_zero["attr"]["mtime_ms"].as_i64()), (200, Some(0)));

    // 8. Max valid mtime_ms (year 9999) is preserved consistently in both v2 and v1 stat/HEAD.
    let max_mtime_ms: i64 = 253_402_300_799_999;
    let max_mtime_secs: i64 = 253_402_300_799;
    let (st, c_max) = v2_post(
        &addr2,
        Some(&auth),
        "commit-write",
        &json!({
            "node_id": inline_id,
            "mode": "replace_inline",
            "expected_revision": 5,
            "inline_data_base64": base64::engine::general_purpose::STANDARD.encode(b"y9999"),
            "mtime_ms": max_mtime_ms
        }),
    );
    assert_eq!((st, c_max["attr"]["mtime_ms"].as_i64()), (200, Some(max_mtime_ms)));
    let (st_v1, hdrs_v1, body_v1) = http(
        &addr2,
        req("GET", "/v1/fs/inline.txt?stat", Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(st_v1, 200);
    let v1_json: Value = serde_json::from_slice(&body_v1).unwrap();
    assert_eq!(v1_json["mtime"].as_i64(), Some(max_mtime_secs));
    assert_eq!(
        header(&hdrs_v1, "x-dat9-mtime").as_deref(),
        Some("253402300799")
    );

    drop(server2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn create_mode_v1_applies_mode_and_replays_create_id() {
    let dir = tmpdir("create-mode-v1");
    let server = Server::start(&dir).unwrap();
    let addr = server.addr();
    let auth = provision(&addr);

    let (st, _, b) = http(&addr, req("GET", "/v1/status", Some(&auth), &[], &[]), &[]);
    assert_eq!(st, 200);
    let status: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(status["storage_capabilities"]["create_mode_v1"], true);

    let cid = "create-id-0123456789abcdef";
    let (st, _, b) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/priv.txt?create=1&mode=384",
            Some(&auth),
            &[("X-Dat9-Create-Id", cid)],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let c1: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(c1["revision"], 1);
    assert_eq!(c1["mode"], 0o600);
    assert_eq!(c1["content_layout"], "single");
    let res_id = c1["resource_id"].as_str().unwrap().to_string();

    // Idempotent replay with matching key, layout, and mode succeeds with same resource_id.
    let (st, _, b) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/priv.txt?create=1&mode=384",
            Some(&auth),
            &[("X-Dat9-Create-Id", cid)],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let c2: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(c2["resource_id"].as_str(), Some(res_id.as_str()));
    assert_eq!(c2["mode"], 0o600);

    // Mismatched mode or layout with same key conflicts.
    let (st, _, _) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/priv.txt?create=1&mode=420",
            Some(&auth),
            &[("X-Dat9-Create-Id", cid)],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 409);

    // Mode 0000 and extent layout work; invalid mode is 400.
    let (st, _, b) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/zero.ext?create=1&layout=extent&mode=0",
            Some(&auth),
            &[],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let cz: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(cz["mode"], 0);
    assert_eq!(cz["content_layout"], "extent");

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/bad?create=1&mode=4096", Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(st, 400);

    // Must-understand ?create_mode=1 selector requires mode and supports replay.
    let cm_cid = "create-mode-id-0123456789abcdef";
    let (st, _, b) = http(
        &addr,
        req(
            "POST",
            "/v1/fs/strict.txt?create_mode=1&mode=384",
            Some(&auth),
            &[("X-Dat9-Create-Id", cm_cid)],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);
    let cm: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(cm["revision"], 1);
    assert_eq!(cm["mode"], 0o600);
    let strict_id = cm["resource_id"].as_str().unwrap().to_string();

    let (st, _, _) = http(
        &addr,
        req("POST", "/v1/fs/nomode?create_mode=1", Some(&auth), &[], &[]),
        &[],
    );
    assert_eq!(st, 400);

    // Conditional delete ?kind=file-if-match-revision checks both resource ID and revision.
    let (st, _, b) = http(
        &addr,
        req(
            "DELETE",
            "/v1/fs/strict.txt?kind=file-if-match-revision",
            Some(&auth),
            &[
                ("X-Dat9-Expected-Resource", "wrong-id"),
                ("X-Dat9-Expected-Revision", "1"),
            ],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 409);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["code"], "RESOURCE_MISMATCH");

    let (st, _, _) = http(
        &addr,
        req("PUT", "/v1/fs/strict.txt", Some(&auth), &[], b"edited"),
        b"edited",
    );
    assert_eq!(st, 200);

    let (st, _, b) = http(
        &addr,
        req(
            "DELETE",
            "/v1/fs/strict.txt?kind=file-if-match-revision",
            Some(&auth),
            &[
                ("X-Dat9-Expected-Resource", &strict_id),
                ("X-Dat9-Expected-Revision", "1"),
            ],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 409);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["code"], "REVISION_CONFLICT");

    let (st, _, _) = http(
        &addr,
        req(
            "DELETE",
            "/v1/fs/strict.txt?kind=file-if-match-revision",
            Some(&auth),
            &[
                ("X-Dat9-Expected-Resource", &strict_id),
                ("X-Dat9-Expected-Revision", "2"),
            ],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 200);

    let (st, _, b) = http(
        &addr,
        req(
            "DELETE",
            "/v1/fs/strict.txt?kind=file-if-match-revision",
            Some(&auth),
            &[
                ("X-Dat9-Expected-Resource", &strict_id),
                ("X-Dat9-Expected-Revision", "2"),
            ],
            &[],
        ),
        &[],
    );
    assert_eq!(st, 404);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["code"], "PATH_NOT_FOUND");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn conditional_unlink_atomic_against_intervening_write_and_replacement() {
    let (_state, t, dir) = test_app("cond-unlink-atomic", "tcu", "drive9_cu_key");

    // 1. Intervening write bumps revision from 1 to 2 while DELETE waits on the DB lock.
    let (rev1, id1, _, _) = t
        .create_empty_file_with_options("/write-race.txt", "single", 0o600, None)
        .unwrap();
    assert_eq!(rev1, 1);
    {
        let conn = t.db.lock().unwrap();
        let t_bg = t.clone();
        let id_bg = id1.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _ = tx.send(());
            t_bg.delete_file_if_match("/write-race.txt", &id_bg, Some(1))
        });
        rx.recv().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        conn.execute(
            "UPDATE file_nodes SET revision = 2, size = 6, data = ?1 WHERE path = '/write-race.txt'",
            rusqlite::params![b"edited".to_vec()],
        )
        .unwrap();
        drop(conn);
        assert!(matches!(
            handle.join().unwrap(),
            Err(store::ConditionalUnlinkError::RevisionConflict)
        ));
    }
    let after_write = t.get_node("/write-race.txt").unwrap();
    assert_eq!(after_write.wire_node_id(), id1);
    assert_eq!(after_write.revision, 2);
    assert_eq!(t.file_inline("/write-race.txt"), b"edited");

    // 2. Intervening replacement swaps the inode while DELETE waits on the DB lock.
    let (_, id2, _, _) = t
        .create_empty_file_with_options("/replace-race.txt", "single", 0o600, None)
        .unwrap();
    {
        let conn = t.db.lock().unwrap();
        let t_bg = t.clone();
        let id_bg = id2.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _ = tx.send(());
            t_bg.delete_file_if_match("/replace-race.txt", &id_bg, Some(1))
        });
        rx.recv().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        conn.execute("DELETE FROM file_nodes WHERE path = '/replace-race.txt'", [])
            .unwrap();
        conn.execute(
            "INSERT INTO file_nodes (path, kind, size, revision, mode, mtime_ns, btime_ns, inode, content_type, data)
             VALUES ('/replace-race.txt', 'file', 7, 1, 420, 1, 1, 'replacement-inode', 'text/plain', ?1)",
            rusqlite::params![b"foreign".to_vec()],
        )
        .unwrap();
        drop(conn);
        assert!(matches!(
            handle.join().unwrap(),
            Err(store::ConditionalUnlinkError::ResourceMismatch)
        ));
    }
    let after_replace = t.get_node("/replace-race.txt").unwrap();
    assert_eq!(after_replace.wire_node_id(), "replacement-inode");
    assert_eq!(after_replace.revision, 1);
    assert_eq!(t.file_inline("/replace-race.txt"), b"foreign");

    let _ = std::fs::remove_dir_all(&dir);
}
