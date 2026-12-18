use base64::Engine;
use drive9::{Client, Drive9Error};
use mockito::Matcher;
use sha2::{Digest, Sha256};
use std::io::{Read as _, Write as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[tokio::test]
async fn test_write_and_read() {
    let mut server = mockito::Server::new_async().await;
    let _m1 = server
        .mock("PUT", "/v1/fs/hello.txt")
        .with_status(200)
        .create_async()
        .await;
    let _m2 = server
        .mock("GET", "/v1/fs/hello.txt")
        .with_status(200)
        .with_body("hello world")
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    client.write("/hello.txt", b"hello world").await.unwrap();
    let data = client.read("/hello.txt").await.unwrap();
    assert_eq!(data, b"hello world");
}

#[tokio::test]
async fn test_list_directory() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("GET", "/v1/fs/data/?list=1")
        .with_status(200)
        .with_body(r#"{"entries":[{"name":"a.txt","size":1,"isDir":false},{"name":"b.txt","size":2,"isDir":false}]}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let entries = client.list("/data/").await.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].name, "a.txt");
}

#[tokio::test]
async fn test_stat() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("HEAD", "/v1/fs/test.txt")
        .with_status(200)
        .with_header("Content-Length", "4")
        .with_header("X-Dat9-Revision", "7")
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let info = client.stat("/test.txt").await.unwrap();
    assert_eq!(info.size, 4);
    assert_eq!(info.revision, 7);
    assert!(!info.is_dir);
}

#[tokio::test]
async fn test_conflict_error() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("PUT", "/v1/fs/conflict.txt")
        .with_status(409)
        .with_body(r#"{"error":"revision mismatch"}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let err = client.write("/conflict.txt", b"x").await.unwrap_err();
    match err {
        Drive9Error::Conflict {
            status_code,
            server_revision,
            ..
        } => {
            assert_eq!(status_code, 409);
            assert_eq!(server_revision, None);
        }
        _ => panic!("expected Conflict error, got {:?}", err),
    }
}

#[tokio::test]
async fn test_conflict_error_with_server_revision() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("PUT", "/v1/fs/conflict2.txt")
        .with_status(409)
        .with_body(r#"{"error":"revision mismatch","server_revision":42}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let err = client.write("/conflict2.txt", b"x").await.unwrap_err();
    match err {
        Drive9Error::Conflict {
            status_code,
            server_revision,
            ..
        } => {
            assert_eq!(status_code, 409);
            assert_eq!(server_revision, Some(42));
        }
        _ => panic!("expected Conflict error, got {:?}", err),
    }
}

#[tokio::test]
async fn test_status_error() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("PUT", "/v1/fs/err.txt")
        .with_status(500)
        .with_body(r#"{"error":"boom"}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let err = client.write("/err.txt", b"x").await.unwrap_err();
    match err {
        Drive9Error::Status { status_code, .. } => assert_eq!(status_code, 500),
        _ => panic!("expected Status error, got {:?}", err),
    }
}

#[tokio::test]
async fn test_grep() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("GET", "/v1/fs/?grep=hello")
        .with_status(200)
        .with_body(r#"[{"path":"/a.txt","name":"a.txt","size_bytes":5}]"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let results = client.grep("hello", "/", 0).await.unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].name, "a.txt");
}

#[test]
fn test_default_client_loads_config() {
    let original = std::env::var("HOME").ok();
    let temp_home = std::env::temp_dir().join(format!("drive9-test-{}", std::process::id()));
    std::fs::create_dir_all(&temp_home).unwrap();
    std::env::set_var("HOME", &temp_home);

    let client = Client::default_client();
    assert_eq!(client.base_url(), "https://api.drive9.ai");
    assert!(client.api_key().is_none());

    match original {
        Some(v) => std::env::set_var("HOME", v),
        None => std::env::remove_var("HOME"),
    }
    let _ = std::fs::remove_dir_all(&temp_home);
}

#[tokio::test]
async fn test_patch_file_respects_presigned_checksum_header() {
    let mut server = mockito::Server::new_async().await;
    let expected = base64::engine::general_purpose::STANDARD.encode(Sha256::digest(b"part-2"));
    let patch_body = format!(
        r#"{{
            "upload_id":"patch-rs",
            "part_size":8,
            "upload_parts":[
                {{"number":1,"url":"{}/patch/1","size":8,"headers":{{}}}},
                {{"number":2,"url":"{}/patch/2","size":8,"headers":{{"x-amz-checksum-sha256":"placeholder"}}}}
            ],
            "copied_parts":[]
        }}"#,
        server.url(),
        server.url()
    );
    let _plan = server
        .mock("PATCH", "/v1/fs/file.bin")
        .with_status(202)
        .with_body(patch_body)
        .create_async()
        .await;
    let _part1 = server
        .mock("PUT", "/patch/1")
        .match_header("x-amz-checksum-sha256", Matcher::Missing)
        .with_status(200)
        .create_async()
        .await;
    let _part2 = server
        .mock("PUT", "/patch/2")
        .match_header("x-amz-checksum-sha256", expected.as_str())
        .with_status(200)
        .create_async()
        .await;
    let _complete = server
        .mock("POST", "/v1/uploads/patch-rs/complete")
        .with_status(200)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    client
        .patch_file(
            "/file.bin",
            16,
            &[1, 2],
            |part, _, _| Ok(format!("part-{}", part).into_bytes()),
            Some(8),
            None,
        )
        .await
        .unwrap();
}

const RETRY_DELETE_BODY: &str = r#"{"error":"recursive delete in progress, retry to resume"}"#;

/// Spin up a tiny one-request-per-connection HTTP server that answers with the
/// given (status, body, extra headers) sequence, repeating the last entry once
/// the sequence is exhausted. The listener thread exits after `max_requests`
/// connections so tests do not leak a blocked thread. Returns the base URL and a
/// shared counter of requests received.
fn spawn_sequence_server(
    responses: Vec<(u16, String, String)>,
    max_requests: usize,
) -> (String, Arc<AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = hits.clone();
    let last = responses.last().cloned().expect("at least one response");
    std::thread::spawn(move || {
        for stream in listener.incoming().take(max_requests) {
            let Ok(mut stream) = stream else { break };
            let idx = hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = Vec::new();
            let mut byte = [0u8; 1];
            loop {
                if stream.read(&mut byte).unwrap_or(0) == 0 {
                    break;
                }
                buf.push(byte[0]);
                if buf.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            let (status, body, extra) = responses.get(idx).cloned().unwrap_or_else(|| last.clone());
            let reason = match status {
                200 => "OK",
                413 => "Payload Too Large",
                500 => "Internal Server Error",
                503 => "Service Unavailable",
                _ => "Status",
            };
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });
    (format!("http://127.0.0.1:{}", port), hits)
}

/// Status-only variant, used by the recursive-delete retry tests: 503 carries
/// `Retry-After: 0` to keep tests fast.
fn spawn_status_sequence_server(
    statuses: Vec<u16>,
    max_requests: usize,
) -> (String, Arc<AtomicUsize>) {
    let responses = statuses
        .into_iter()
        .map(|status| {
            if status == 503 {
                (
                    status,
                    RETRY_DELETE_BODY.to_string(),
                    "Retry-After: 0\r\n".to_string(),
                )
            } else {
                (status, String::new(), String::new())
            }
        })
        .collect();
    spawn_sequence_server(responses, max_requests)
}

#[tokio::test]
async fn test_remove_all_retries_503_then_succeeds() {
    let (url, hits) = spawn_status_sequence_server(vec![503, 503, 200], 3);
    let client = Client::new(url, "test-key");
    client.remove_all("/big-tree/").await.unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn test_remove_all_gives_up_after_max_retries() {
    let (url, hits) = spawn_status_sequence_server(vec![503], 5);
    let client = Client::new(url, "test-key");
    let err = client.remove_all("/big-tree/").await.unwrap_err();
    match err {
        Drive9Error::Status { status_code, .. } => assert_eq!(status_code, 503),
        _ => panic!("expected Status error, got {:?}", err),
    }
    // 1 initial attempt + REMOVE_ALL_MAX_RETRIES (4) retries.
    assert_eq!(hits.load(Ordering::SeqCst), 5);
}

#[tokio::test]
async fn test_remove_all_encodes_query_and_fragment_in_path() {
    let mut server = mockito::Server::new_async().await;
    let _m1 = server
        .mock("DELETE", "/v1/fs/dir%3Fname?recursive=1")
        .with_status(200)
        .create_async()
        .await;
    let _m2 = server
        .mock("DELETE", "/v1/fs/dir%23name?recursive=1")
        .with_status(200)
        .create_async()
        .await;
    let _m3 = server
        .mock("DELETE", "/v1/fs/dir%3Fname")
        .with_status(200)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    client.remove_all("/dir?name").await.unwrap();
    client.remove_all("/dir#name").await.unwrap();
    client.delete("/dir?name").await.unwrap();
}

#[tokio::test]
async fn test_list_walks_pages_above_the_response_bound() {
    let mut server = mockito::Server::new_async().await;
    let names = ["a.txt", "b.txt", "c.txt", "d.txt", "e.txt"];
    // The unpaged listing of a large directory is refused.
    let _refused = server
        .mock("GET", "/v1/fs/big/?list=1")
        .with_status(413)
        .with_body(r#"{"error":"directory has more entries than one response carries"}"#)
        .create_async()
        .await;
    // Then one page per two entries, driven by ?after.
    let _first = server
        .mock("GET", "/v1/fs/big/?list=1&limit=10000")
        .with_status(200)
        .with_body(r#"{"entries":[{"name":"a.txt","size":0,"isDir":false},{"name":"b.txt","size":0,"isDir":false}],"next":"b.txt"}"#)
        .create_async()
        .await;
    let _second = server
        .mock("GET", "/v1/fs/big/?list=1&limit=10000&after=b.txt")
        .with_status(200)
        .with_body(r#"{"entries":[{"name":"c.txt","size":0,"isDir":false},{"name":"d.txt","size":0,"isDir":false}],"next":"d.txt"}"#)
        .create_async()
        .await;
    let _third = server
        .mock("GET", "/v1/fs/big/?list=1&limit=10000&after=d.txt")
        .with_status(200)
        .with_body(r#"{"entries":[{"name":"e.txt","size":0,"isDir":false}]}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let entries = client.list("/big/").await.unwrap();
    let got: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(got, names);
}

#[tokio::test]
async fn test_list_refuses_to_spin_on_a_repeated_cursor() {
    let repeated = r#"{"entries":[],"next":"a"}"#;
    let (url, hits) = spawn_sequence_server(
        vec![
            (200, repeated.to_string(), String::new()),
            (200, repeated.to_string(), String::new()),
            (
                500,
                r#"{"error":"the walk should have stopped"}"#.to_string(),
                String::new(),
            ),
        ],
        4,
    );
    let client = Client::new(url, "test-key");
    let err = client.list("/loop/").await.unwrap_err();
    assert!(
        err.to_string().contains("repeated the cursor"),
        "unexpected error: {err}"
    );
    // The bare request carries "a" and the page behind it carries "a" again.
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_list_does_not_restart_after_a_bare_cursor() {
    // A bare 200 can already carry a cursor; a refusal from the page behind it
    // belongs to that walk and must not send it back to the first page.
    let (url, hits) = spawn_sequence_server(
        vec![
            (
                200,
                r#"{"entries":[{"name":"a.txt","size":0,"isDir":false}],"next":"a.txt"}"#.to_string(),
                String::new(),
            ),
            (
                413,
                r#"{"error":"the page behind the cursor was refused"}"#.to_string(),
                String::new(),
            ),
            (
                500,
                r#"{"error":"the walk should not have restarted"}"#.to_string(),
                String::new(),
            ),
        ],
        4,
    );
    let client = Client::new(url, "test-key");
    let err = client.list("/escalated/").await.unwrap_err();
    match err {
        Drive9Error::Status { status_code, .. } => assert_eq!(status_code, 413),
        _ => panic!("expected Status error, got {:?}", err),
    }
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_list_stops_when_paged_request_is_refused() {
    const REFUSAL: &str = r#"{"error":"directory has more entries than one response carries"}"#;
    let (url, hits) = spawn_sequence_server(
        vec![
            (413, REFUSAL.to_string(), String::new()),
            (413, REFUSAL.to_string(), String::new()),
            (
                500,
                r#"{"error":"the walk should have stopped"}"#.to_string(),
                String::new(),
            ),
        ],
        4,
    );
    let client = Client::new(url, "test-key");
    let err = client.list("/big/").await.unwrap_err();
    match err {
        Drive9Error::Status { status_code, .. } => assert_eq!(status_code, 413),
        _ => panic!("expected Status error, got {:?}", err),
    }
    // One refused bare request, one refused page, and no third attempt.
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn test_list_refuses_cursor_cycle() {
    let (url, hits) = spawn_sequence_server(
        vec![
            (200, r#"{"entries":[],"next":"c1"}"#.to_string(), String::new()),
            (200, r#"{"entries":[],"next":"c2"}"#.to_string(), String::new()),
            (200, r#"{"entries":[],"next":"c1"}"#.to_string(), String::new()),
            (
                500,
                r#"{"error":"the walk should have stopped"}"#.to_string(),
                String::new(),
            ),
        ],
        5,
    );
    let client = Client::new(url, "test-key");
    let err = client.list("/cycle/").await.unwrap_err();
    assert!(
        err.to_string().contains("repeated the cursor"),
        "unexpected error: {err}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn test_list_follows_cursor_from_bare_response() {
    let mut server = mockito::Server::new_async().await;
    let _bare = server
        .mock("GET", "/v1/fs/bare/?list=1")
        .with_status(200)
        .with_body(r#"{"entries":[{"name":"a.txt","size":0,"isDir":false}],"next":"a.txt"}"#)
        .create_async()
        .await;
    let _page = server
        .mock("GET", "/v1/fs/bare/?list=1&limit=10000&after=a.txt")
        .with_status(200)
        .with_body(r#"{"entries":[{"name":"b.txt","size":0,"isDir":false}]}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let entries = client.list("/bare/").await.unwrap();
    let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["a.txt", "b.txt"]);
}

#[tokio::test]
async fn test_list_retries_only_a_413() {
    let (url, hits) = spawn_sequence_server(
        vec![(
            404,
            r#"{"error":"not found"}"#.to_string(),
            String::new(),
        )],
        3,
    );
    let client = Client::new(url, "test-key");
    let err = client.list("/missing/").await.unwrap_err();
    match err {
        Drive9Error::Status { status_code, .. } => assert_eq!(status_code, 404),
        _ => panic!("expected Status error, got {:?}", err),
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_stat_headers_and_404_status() {
    let mut server = mockito::Server::new_async().await;
    let _m1 = server
        .mock("HEAD", "/v1/fs/meta.txt")
        .with_status(200)
        .with_header("Content-Length", "12")
        .with_header("X-Dat9-Revision", "5")
        .with_header("X-Dat9-Mode", "420")
        .with_header("X-Dat9-Resource-ID", "inode-abc")
        .with_header("ETag", "\"inode-abc:5:12\"")
        .create_async()
        .await;
    let _m2 = server
        .mock("HEAD", "/v1/fs/missing.txt")
        .with_status(404)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    let st = client.stat("/meta.txt").await.unwrap();
    assert_eq!(st.size, 12);
    assert_eq!(st.revision, 5);
    assert_eq!(st.mode, Some(0o644));
    assert_eq!(st.resource_id.as_deref(), Some("inode-abc"));
    assert_eq!(st.etag.as_deref(), Some("\"inode-abc:5:12\""));

    let err = client.stat("/missing.txt").await.unwrap_err();
    assert!(err.is_not_found());
    assert_eq!(err.status_code(), Some(404));
}

#[tokio::test]
async fn test_read_with_meta_inline_and_redirect() {
    let mut server = mockito::Server::new_async().await;
    let _inline = server
        .mock("GET", "/v1/fs/small.txt")
        .with_status(200)
        .with_header("X-Dat9-Revision", "3")
        .with_header("X-Dat9-Resource-ID", "res-1")
        .with_header("ETag", "\"res-1:3:5\"")
        .with_body("hello")
        .create_async()
        .await;

    let object_url = format!("{}/s3-object/large", server.url());
    let _redirect = server
        .mock("GET", "/v1/fs/large.bin")
        .with_status(302)
        .with_header("Location", &object_url)
        .with_header("X-Dat9-Revision", "9")
        .with_header("X-Dat9-Resource-ID", "res-large")
        .with_header("ETag", "\"res-large:9:6\"")
        .create_async()
        .await;
    let _object = server
        .mock("GET", "/s3-object/large")
        .match_header("authorization", Matcher::Missing)
        .with_status(200)
        .with_body("abcdef")
        .create_async()
        .await;

    let client = Client::new(server.url(), "secret-token");
    let small = client.read_with_meta("/small.txt").await.unwrap();
    assert_eq!(small.data, b"hello");
    assert_eq!(small.revision, Some(3));
    assert_eq!(small.resource_id.as_deref(), Some("res-1"));
    assert_eq!(small.etag.as_deref(), Some("\"res-1:3:5\""));

    let large = client.read_with_meta("/large.bin").await.unwrap();
    assert_eq!(large.data, b"abcdef");
    assert_eq!(large.revision, Some(9));
    assert_eq!(large.resource_id.as_deref(), Some("res-large"));
    assert_eq!(large.etag.as_deref(), Some("\"res-large:9:6\""));
}

#[tokio::test]
async fn test_read_range_modes() {
    let mut server = mockito::Server::new_async().await;
    let _bounded = server
        .mock("GET", "/v1/fs/range.bin")
        .match_header("range", "bytes=2-5")
        .with_status(206)
        .with_body("cdef")
        .create_async()
        .await;
    let _open = server
        .mock("GET", "/v1/fs/range.bin")
        .match_header("range", "bytes=4-")
        .with_status(206)
        .with_body("efgh")
        .create_async()
        .await;
    let _eof = server
        .mock("GET", "/v1/fs/range.bin")
        .match_header("range", "bytes=100-109")
        .with_status(416)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    assert_eq!(
        client.read_range("/range.bin", 2, 4).await.unwrap(),
        b"cdef"
    );
    assert_eq!(
        client.read_range("/range.bin", 4, 0).await.unwrap(),
        b"efgh"
    );
    assert!(client
        .read_range("/range.bin", 100, 10)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn test_create_mkdir_mode_chmod_and_delete_variants() {
    let mut server = mockito::Server::new_async().await;
    let _m_create = server
        .mock("POST", "/v1/fs/empty.txt?create=1")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;
    let _m_mkdir = server
        .mock("POST", "/v1/fs/mydir?mkdir=1&mode=493")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;
    let _m_chmod = server
        .mock("POST", "/v1/fs/empty.txt?chmod=1")
        .match_body(Matcher::Json(serde_json::json!({"mode": 420})))
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;
    let _m_del_file = server
        .mock("DELETE", "/v1/fs/empty.txt?kind=file")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;
    let _m_del_dir = server
        .mock("DELETE", "/v1/fs/mydir?kind=dir")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;

    let client =
        Client::new(server.url(), "test-key").with_timeout(std::time::Duration::from_secs(10));
    client.create("/empty.txt").await.unwrap();
    client.mkdir_with_mode("/mydir", 0o755).await.unwrap();
    client.chmod("/empty.txt", 0o644).await.unwrap();
    client.delete_file("/empty.txt").await.unwrap();
    client.delete_dir("/mydir").await.unwrap();
}

#[tokio::test]
async fn test_delete_conditional_and_rename_noreplace() {
    let mut server = mockito::Server::new_async().await;
    let _del_ok = server
        .mock("DELETE", "/v1/fs/cas.txt?kind=file")
        .match_header("x-dat9-expected-revision", "4")
        .match_header("x-dat9-expected-resource", "res-4")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;
    let _del_conflict = server
        .mock("DELETE", "/v1/fs/stale.txt?kind=file")
        .match_header("x-dat9-expected-revision", "1")
        .with_status(409)
        .with_body(r#"{"error":"revision conflict"}"#)
        .create_async()
        .await;
    let _rename_ok = server
        .mock("POST", "/v1/fs/dst.txt?rename=1&noreplace=1")
        .match_header("x-dat9-rename-source", "/src.txt")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;
    let _rename_conflict = server
        .mock("POST", "/v1/fs/existing.txt?rename=1&noreplace=1")
        .match_header("x-dat9-rename-source", "/src.txt")
        .with_status(409)
        .with_body(r#"{"error":"path already exists"}"#)
        .create_async()
        .await;

    let unicode_src = "/文档/旧名.md";
    let encoded_unicode =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(unicode_src.as_bytes());
    let _rename_unicode = server
        .mock("POST", "/v1/fs/new.md?rename=1&noreplace=1")
        .match_header("x-dat9-rename-source", encoded_unicode.as_str())
        .match_header("x-dat9-path-encoding", "base64url")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key");
    client
        .delete_conditional(
            "/cas.txt",
            &drive9::DeletePreconditions {
                expected_revision: Some(4),
                expected_resource_id: Some("res-4".to_string()),
            },
        )
        .await
        .unwrap();

    let err = client
        .delete_with_revision("/stale.txt", 1)
        .await
        .unwrap_err();
    assert!(err.is_conflict());
    assert_eq!(err.status_code(), Some(409));

    client
        .rename_noreplace("/src.txt", "/dst.txt")
        .await
        .unwrap();
    let err = client
        .rename_noreplace("/src.txt", "/existing.txt")
        .await
        .unwrap_err();
    assert!(err.is_conflict());

    client
        .rename_noreplace(unicode_src, "/new.md")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_write_bytes_routes_inline_and_stream() {
    let mut server = mockito::Server::new_async().await;
    let _inline = server
        .mock("PUT", "/v1/fs/inline.txt")
        .match_header("x-dat9-expected-revision", "0")
        .match_body("hi")
        .with_status(200)
        .create_async()
        .await;

    let part_url = format!("{}/s3-part-1", server.url());
    let _init_v2 = server
        .mock("POST", "/v2/uploads/initiate")
        .with_status(200)
        .with_body(r#"{"upload_id":"u1","key":"k1","part_size":10,"total_parts":1}"#)
        .create_async()
        .await;
    let _presign = server
        .mock("POST", "/v2/uploads/u1/presign-batch")
        .with_status(200)
        .with_body(format!(
            r#"{{"parts":[{{"number":1,"url":"{part_url}","size":10}}]}}"#
        ))
        .create_async()
        .await;
    let _put_part = server
        .mock("PUT", "/s3-part-1")
        .with_status(200)
        .with_header("ETag", "\"etag-1\"")
        .create_async()
        .await;
    let _complete = server
        .mock("POST", "/v2/uploads/u1/complete")
        .with_status(200)
        .with_body(r#"{"status":"ok"}"#)
        .create_async()
        .await;

    let client = Client::new(server.url(), "test-key").with_small_file_threshold(8);
    client
        .write_bytes_with_revision("/inline.txt", b"hi", 0)
        .await
        .unwrap();
    client
        .write_bytes("/large.bin", b"0123456789")
        .await
        .unwrap();
}
