//! A daemon that turns a connection away because its slots are full
//! (`too_many_clients`) is busy, not hostile: that refusal must not be
//! stored as a permanent authentication failure.
//!
//! One test per invariant:
//! - on a reconnect, the refusal is retried within the budget and the client
//!   is not latched into failing every later call
//! - at startup, the refusal is retried within the budget and the final error
//!   says the daemon is busy (and is not an authentication failure)
//! - the mount opens its main connection after the startup scan, on a second
//!   connect; a refusal of that one is retried as well
//!
//! `ipc_auth_handshake.rs`, `startup_connect.rs` and `subscribe_reconnect.rs`
//! pin the permanent classification of real refusals; if those tests are
//! loosened, a wrong token would be retried for ever.

use assert_cmd::cargo::cargo_bin;
use std::process::Stdio;
use std::time::{Duration, Instant};
use support::fake_jvm::{correct_auth, replies, write_token, FakeJvm};
use tokio::process::Command;
use unidrive_mount::ipc::IpcError;
use unidrive_mount::ipc_auth::IpcAuth;
use unidrive_mount::reconnect::{connect_auth_at_startup, ReconnectingIpcClient};
mod support;

const LIST_OK: &str = r#"{"ok":true,"entries":[]}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn too_many_clients_on_reconnect_is_retried_not_latched() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("ipc.sock");
    let token = write_token(dir.path());
    let auth = IpcAuth::new(Some(token.clone()), "p");

    let v1 = FakeJvm::spawn_v2_at(sock.clone(), replies(&[("hydration.list", LIST_OK)]), correct_auth(&token, "p")).await;
    let mut client =
        ReconnectingIpcClient::connect_auth_with(&sock, auth, Duration::from_millis(20), Duration::from_secs(10))
            .await
            .expect("initial connect");
    client.list("").await.expect("first list");

    // The daemon restarts and its slots are full for the first two connections.
    v1.shutdown().await;
    let v2 = FakeJvm::spawn_v2_busy_at(sock.clone(), replies(&[("hydration.list", LIST_OK)]), correct_auth(&token, "p"), 2).await;

    client.list("").await.expect("the busy refusals are retried until a slot is free");
    client.list("").await.expect("and nothing is latched: the next call works too");

    let hellos = v2.recorded_requests().await.iter().filter(|r| r.contains(r#""verb":"hello""#)).count();
    assert_eq!(hellos, 3, "two refused hellos, one that got a slot");
    v2.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn too_many_clients_at_startup_reports_daemon_busy() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("ipc.sock");
    let token = write_token(dir.path());
    let jvm = FakeJvm::spawn_v2_busy_at(sock.clone(), replies(&[]), correct_auth(&token, "p"), usize::MAX).await;

    let t = Instant::now();
    let err = connect_auth_at_startup(&sock, &IpcAuth::new(Some(token), "p"), Duration::from_millis(25), Duration::from_millis(400))
        .await
        .err()
        .expect("a daemon that never has a slot ends the startup");
    assert!(t.elapsed() >= Duration::from_millis(400), "gave up early after {:?}", t.elapsed());
    assert!(!err.is_auth_terminal(), "busy is not an authentication failure: {err:?}");
    let text = err.to_string();
    assert!(text.contains("busy") && text.contains("too_many_clients"), "{text}");
    assert!(matches!(err, IpcError::Io(_)), "{err:?}");
    jvm.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn too_many_clients_on_the_main_connection_does_not_end_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("ipc.sock");
    let token = write_token(dir.path());
    let cache = tempfile::tempdir().unwrap();
    let mount = tempfile::tempdir().unwrap();
    // The first connection (startup scan) gets a slot, the next two are turned away.
    let jvm =
        FakeJvm::spawn_v2_busy_for(sock.clone(), replies(&[("hydration.list", LIST_OK)]), correct_auth(&token, "p"), 2..=3).await;

    let mut child = Command::new(cargo_bin("unidrive-mount"))
        .arg("--mount")
        .arg(mount.path())
        .arg("--ipc")
        .arg(&sock)
        .arg("--ipc-token-file")
        .arg(&token)
        .arg("--profile")
        .arg("p")
        .arg("--cache")
        .arg(cache.path())
        .env("UNIDRIVE_MOUNT_READ_LANES", "0")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let authenticated = tokio::time::timeout(Duration::from_secs(8), async {
        while jvm.recorded_requests().await.iter().filter(|r| r.contains(r#""verb":"hello.proof""#)).count() < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;

    if let Some(pid) = child.id() {
        // SAFETY: kill(2) FFI.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    }
    let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
    jvm.shutdown().await;
    assert!(authenticated.is_ok(), "the mount gave up on its main connection while the daemon was busy");
}
