//! The quota refresh behind `statfs` has a connection of its own and never
//! takes the one the file operations share. No FUSE mount: the filesystem's
//! handlers are called directly.
//!
//! One test per invariant:
//! - a daemon that never answers `daemon.status` holds up no later lookup, and
//!   further `statfs` calls start no second refresh meanwhile
//! - each refresh authenticates and closes its connection after the reply (the
//!   daemon admits 32 clients)
//! - a refresh the daemon turns away keeps the last known quota
//! - a refresh against a silent daemon ends at its deadline and closes its
//!   connection
//!
//! If the first test is removed or loosened, one `df` can block the mount.

use fuse3::raw::{Filesystem, Request};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use support::fake_jvm::{correct_auth, replies, write_token, FakeJvm};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::Mutex;
use unidrive_mount::fuse_fs::UnidriveFs;
use unidrive_mount::ipc::IpcError;
use unidrive_mount::ipc_auth::IpcAuth;
use unidrive_mount::reconnect::{daemon_status_once, ReconnectingIpcClient};
mod support;

const ROOT: u64 = 1;
const FALLBACK: u64 = 1 << 32;
const STATUS: &str = r#"{"ok":true,"protocol_version":2,"quota":{"used_bytes":4096,"total_bytes":40960}}"#;

fn request() -> Request {
    Request { unique: 1, uid: 0, gid: 0, pid: 0 }
}

async fn blocks(fs: &UnidriveFs) -> u64 {
    fs.statfs(request(), ROOT).await.expect("statfs always answers").blocks
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done().await {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct SilentOnStatus {
    socket: PathBuf,
    status_requests: Arc<AtomicUsize>,
    closed: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

/// A daemon that lists one file and never answers `daemon.status`.
fn spawn_silent_on_status() -> SilentOnStatus {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("ipc.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let status_requests = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let (seen, ended) = (Arc::clone(&status_requests), Arc::clone(&closed));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (seen, ended) = (Arc::clone(&seen), Arc::clone(&ended));
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if line.contains("daemon.status") {
                        seen.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                    let list = concat!(
                        r#"{"ok":true,"entries":[{"path":"/a.txt","size":1,"mtime_ms":1,"hydrated":false,"folder":false}]}"#,
                        "\n"
                    );
                    if w.write_all(list.as_bytes()).await.is_err() {
                        break;
                    }
                }
                ended.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    SilentOnStatus { socket, status_requests, closed, _dir: dir }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_daemon_status_does_not_block_a_later_lookup() {
    let daemon = spawn_silent_on_status();
    let ipc = ReconnectingIpcClient::connect(&daemon.socket).await.unwrap();
    let fs = UnidriveFs::new(Arc::new(Mutex::new(ipc)))
        .with_quota_source(daemon.socket.clone(), None)
        .with_quota_refresh_interval(Duration::ZERO);

    assert_eq!(blocks(&fs).await, FALLBACK);
    until("the refresh asks the daemon", async || daemon.status_requests.load(Ordering::SeqCst) == 1).await;

    let entry = tokio::time::timeout(Duration::from_secs(3), fs.lookup(request(), ROOT, OsStr::new("a.txt")))
        .await
        .expect("the lookup waits for the quota refresh")
        .expect("the lookup is answered");
    assert_eq!(entry.attr.size, 1);

    for _ in 0..5 {
        blocks(&fs).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(daemon.status_requests.load(Ordering::SeqCst), 1, "a second refresh started beside the first");
}

async fn authenticated_fs(sock: &Path, token: &Path) -> UnidriveFs {
    let auth = IpcAuth::new(Some(token.to_path_buf()), "p");
    let ipc = ReconnectingIpcClient::connect_auth(sock, auth.clone()).await.unwrap();
    UnidriveFs::new(Arc::new(Mutex::new(ipc)))
        .with_quota_source(sock.to_path_buf(), Some(auth))
        .with_quota_refresh_interval(Duration::ZERO)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_quota_refresh_authenticates_and_closes_its_connection() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("ipc.sock");
    let token = write_token(dir.path());
    let jvm = FakeJvm::spawn_v2_at(sock.clone(), replies(&[("daemon.status", STATUS)]), correct_auth(&token, "p")).await;
    let fs = authenticated_fs(&sock, &token).await;

    until("the quota of an authenticated reply", async || blocks(&fs).await == 10).await;
    until("a second refresh is over", async || {
        blocks(&fs).await;
        jvm.closed_connections() >= 2
    })
    .await;

    // Every connection but the main one is closed once its refresh is over.
    until("only the main connection is left", async || {
        let requests = jvm.recorded_requests().await;
        requests.iter().filter(|r| r.contains(r#""verb":"hello.proof""#)).count() == jvm.closed_connections() + 1
    })
    .await;
    jvm.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_quota_refresh_keeps_the_last_value() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("ipc.sock");
    let token = write_token(dir.path());
    let canned = || replies(&[("daemon.status", STATUS)]);
    // The main connection and the first refresh get a slot, every later one is turned away.
    let jvm = FakeJvm::spawn_v2_busy_for(sock.clone(), canned(), correct_auth(&token, "p"), 3..=usize::MAX).await;
    let fs = authenticated_fs(&sock, &token).await;

    until("the first refresh brings the quota", async || blocks(&fs).await == 10).await;
    until("a later refresh is refused", async || {
        blocks(&fs).await;
        jvm.recorded_requests().await.iter().filter(|r| r.contains(r#""verb":"hello""#)).count() >= 3
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(blocks(&fs).await, 10);
    jvm.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quota_refresh_ends_at_its_deadline_and_closes_its_connection() {
    let daemon = spawn_silent_on_status();
    let deadline = Duration::from_millis(200);

    let start = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(5), daemon_status_once(&daemon.socket, None, deadline)).await;
    let err = result.expect("the refresh has a deadline").expect_err("nothing was answered");
    assert!(matches!(err, IpcError::Timeout(_)), "{err:?}");
    assert!(start.elapsed() >= deadline);
    until("the connection is closed", async || daemon.closed.load(Ordering::SeqCst) == 1).await;
}
