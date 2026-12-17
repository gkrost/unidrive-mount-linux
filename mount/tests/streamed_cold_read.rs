//! A cold read through the mount is served while its download runs.
//!
//! The engine's streamed `hydration.open_read` (`"async":true,"stream":true`,
//! capability `hydration.open_read_stream`) answers `queued` at once, names
//! the staging file its download writes in a `stream_ready` event on the
//! `hydration.subscribe` stream, and ends with one `completed` per handle.
//! The mount consumes those events, answers the open from the staging file,
//! serves reads below its current length, and switches to `cache_path` when
//! the `completed` says ok. One test per invariant:
//!
//! - `a_cold_read_is_answered_before_the_download_ends`: the open answers and
//!   the staged prefix is served while the download still runs.
//! - `a_read_past_the_flushed_prefix_waits_for_the_bytes`: a read beyond the
//!   staged prefix blocks until the download writes the bytes.
//! - `a_streamed_read_that_fails_serves_no_more_bytes_and_logs_why`: after
//!   `completed ok:false` nothing more is served from the staging file.
//! - `a_lost_event_stream_ends_the_streamed_opens_and_not_the_mount`: a lost
//!   subscription fails the open's handle; the mount carries on.
//! - `without_the_capability_the_mount_keeps_the_whole_file_open_read`: no
//!   capability, no `async`/`stream` flags — the whole-file open_read stays.
//! - `a_released_streamed_handle_cancels_its_download_when_nobody_else_waits`:
//!   the last reader's release ends the download with `hydration.cancel`.
//! - `a_released_streamed_handle_keeps_the_download_while_another_reader_waits`:
//!   two readers of one path share the download; the first release cancels
//!   nothing.
//! - `a_warm_file_completes_the_streamed_open_from_cache_path_without_stream_ready`:
//!   a cache-served read sends no `stream_ready`; the `completed` alone ends
//!   the open, from `cache_path`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use support::fake_jvm::{auth_step, correct_auth, write_token, ConnAuth};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, Mutex};
use unidrive_mount::fuse_fs::UnidriveFs;
use unidrive_mount::ipc_auth::IpcAuth;
use unidrive_mount::reconnect::ReconnectingIpcClient;
use unidrive_mount::view_refresh::keep_view_fresh;
mod support;

/// One scripted event push: when a request with `trigger_verb` arrives, the
/// lines go (after `delay_ms`) to every connection that has issued
/// `hydration.subscribe`. `{{handle_id}}` in a line is replaced with the
/// triggering request's handle id.
struct EventScript {
    trigger_verb: &'static str,
    delay_ms: u64,
    lines: Vec<String>,
}

fn no_canned_reply() -> String {
    r#"{"ok":false,"error":"no_canned_reply"}"#.to_string()
}

fn fire_scripts(
    scripts: &[EventScript],
    subscribers: &Arc<StdMutex<Vec<mpsc::UnboundedSender<String>>>>,
    req: &serde_json::Value,
    verb: &str,
) {
    for script in scripts.iter().filter(|s| s.trigger_verb == verb) {
        let lines = script.lines.clone();
        let delay = Duration::from_millis(script.delay_ms);
        let subs = Arc::clone(subscribers);
        let handle_id = req["handle_id"].as_str().unwrap_or("").to_string();
        tokio::spawn(async move {
            if delay > Duration::ZERO {
                tokio::time::sleep(delay).await;
            }
            let subs = subs.lock().unwrap().clone();
            for sub in subs {
                for line in &lines {
                    let _ = sub.send(line.replace("{{handle_id}}", &handle_id));
                }
            }
        });
    }
}

/// A protocol-2 fake daemon that can push events to its subscribers: enough of
/// the engine to run a streamed open_read end to end (canned replies, the
/// handshake of `support::fake_jvm`, a subscribe fan-out with scripted,
/// delayed pushes).
struct StreamDaemon {
    socket: PathBuf,
    token: PathBuf,
    recorded: Arc<Mutex<Vec<String>>>,
    subscribers: Arc<StdMutex<Vec<mpsc::UnboundedSender<String>>>>,
    _dir: tempfile::TempDir,
}

impl StreamDaemon {
    async fn spawn(replies: HashMap<String, String>, scripts: Vec<EventScript>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let token = write_token(dir.path());
        let auth = correct_auth(&token, "p");
        let listener = UnixListener::bind(&socket).unwrap();
        let replies = Arc::new(replies);
        let scripts = Arc::new(scripts);
        let recorded: Arc<Mutex<Vec<String>>> = Arc::default();
        let subscribers: Arc<StdMutex<Vec<mpsc::UnboundedSender<String>>>> = Arc::default();
        let (recorded_t, subscribers_t) = (Arc::clone(&recorded), Arc::clone(&subscribers));
        tokio::spawn(async move {
            let mut conn_no = 0usize;
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                conn_no += 1;
                let (auth, replies, scripts) = (auth.clone(), Arc::clone(&replies), Arc::clone(&scripts));
                let (recorded, subscribers) = (Arc::clone(&recorded_t), Arc::clone(&subscribers_t));
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let (out, mut lines) = mpsc::unbounded_channel::<String>();
                    tokio::spawn(async move {
                        while let Some(line) = lines.recv().await {
                            if w.write_all(format!("{line}\n").as_bytes()).await.is_err() {
                                return;
                            }
                        }
                    });
                    let mut reader = BufReader::new(r);
                    let mut st = ConnAuth::default();
                    // The reply channel is handed to the subscriber registry on
                    // `hydration.subscribe`: such a connection never sends a
                    // request again, and only when the last sender drops (the
                    // test's `drop_subscribers`) does the channel — and so the
                    // socket — close.
                    let mut out = Some(out);
                    loop {
                        let Some(sender) = out.as_ref() else { return };
                        let mut request = String::new();
                        if reader.read_line(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let trimmed = request.trim_end_matches('\n').to_string();
                        recorded.lock().await.push(trimmed.clone());
                        let req: serde_json::Value = serde_json::from_str(&trimmed).unwrap_or_default();
                        let verb = req["verb"].as_str().unwrap_or("").to_string();
                        let gated = auth_step(&auth, &mut st, &req, Some(&verb), conn_no);
                        if let Some(r) = gated {
                            let _ = sender.send(r);
                            continue;
                        }
                        if verb == "hydration.subscribe" {
                            subscribers.lock().unwrap().push(sender.clone());
                            fire_scripts(&scripts, &subscribers, &req, &verb);
                            let _ = sender.send(replies.get(&verb).cloned().unwrap_or_else(|| no_canned_reply()));
                            let mut subs = subscribers.lock().unwrap();
                            subs.pop();
                            drop(subs);
                            subscribers.lock().unwrap().push(out.take().expect("reply channel still owned"));
                            return;
                        }
                        fire_scripts(&scripts, &subscribers, &req, &verb);
                        let reply = replies.get(&verb).cloned().unwrap_or_else(|| no_canned_reply());
                        let _ = sender.send(reply);
                    }
                });
            }
        });
        StreamDaemon { socket, token, recorded, subscribers, _dir: dir }
    }

    async fn recorded_requests(&self) -> Vec<String> {
        self.recorded.lock().await.clone()
    }

    /// Dropping the senders closes each subscriber connection: the mount's
    /// event stream ends, as when the daemon drops a stalled subscriber.
    fn drop_subscribers(&self) {
        self.subscribers.lock().unwrap().clear();
    }
}

struct Rig {
    daemon: StreamDaemon,
    mount: fuse3::raw::MountHandle,
    path: PathBuf,
    _mount_dir: tempfile::TempDir,
}

/// A mount over a scripted fake daemon, with its event subscription running
/// (`keep_view_fresh`), so `stream_ready` and `completed` reach the mount the
/// way they reach it in production.
async fn rig(list_reply: &str, status_reply: &str, open_read_reply: &str, scripts: Vec<EventScript>) -> Rig {
    let daemon = StreamDaemon::spawn(
        HashMap::from([
            ("daemon.status".to_string(), status_reply.to_string()),
            ("hydration.list".to_string(), list_reply.to_string()),
            ("hydration.open_read".to_string(), open_read_reply.to_string()),
            ("hydration.subscribe".to_string(), r#"{"ok":true}"#.to_string()),
            ("hydration.close_handle".to_string(), r#"{"ok":true}"#.to_string()),
            ("hydration.cancel".to_string(), r#"{"ok":true,"cancelled":true}"#.to_string()),
        ]),
        scripts,
    )
    .await;

    let auth = IpcAuth::new(Some(daemon.token.clone()), "p");
    let ipc = ReconnectingIpcClient::connect_auth_with(&daemon.socket, auth.clone(), Duration::from_millis(250), Duration::from_secs(5))
        .await
        .expect("connect to the fake daemon");
    let fs = UnidriveFs::new(Arc::new(Mutex::new(ipc)));
    let view = fs.view_cache();
    let stream = fs.stream_reads();
    let socket = daemon.socket.clone();
    let token = daemon.token.clone();
    tokio::spawn(async move {
        keep_view_fresh(&socket, &IpcAuth::new(Some(token), "p"), Duration::from_millis(20), view, stream).await;
    });

    let mount_dir = tempfile::tempdir().unwrap();
    let path = mount_dir.path().to_path_buf();
    let mut options = fuse3::MountOptions::default();
    options.fs_name("unidrive-test").nonempty(false);
    let mount = fuse3::raw::Session::new(options)
        .mount_with_unprivileged(fs, &path)
        .await
        .expect("mount with unprivileged should succeed");

    // The subscription must be live before the first open: its events answer it.
    tokio::time::timeout(Duration::from_secs(10), async {
        while StreamDaemon::subscribe_count_of(&daemon).await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the mount never subscribed");
    tokio::time::sleep(Duration::from_millis(100)).await;

    Rig { daemon, mount, path, _mount_dir: mount_dir }
}

impl StreamDaemon {
    async fn subscribe_count_of(daemon: &StreamDaemon) -> usize {
        daemon
            .recorded_requests()
            .await
            .iter()
            .filter(|r| r.contains(r#""verb":"hydration.subscribe""#))
            .count()
    }
}

impl Rig {
    async fn finish(self) {
        let _ = self.mount.unmount().await;
    }

    async fn subscribe_count(&self) -> usize {
        StreamDaemon::subscribe_count_of(&self.daemon).await
    }

    async fn wait_for<F, Fut>(&self, what: &str, mut probe: F)
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = bool>,
    {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if probe().await {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("never saw: {what}"));
    }
}

// --- canned line builders ---------------------------------------------------

fn listing(entries: &[(&str, u64, bool)]) -> String {
    let entries: Vec<String> = entries
        .iter()
        .map(|(path, size, hydrated)| {
            format!(r#"{{"path":"{path}","size":{size},"mtime_ms":1000000,"hydrated":{hydrated},"folder":false}}"#)
        })
        .collect();
    format!(r#"{{"ok":true,"entries":[{}]}}"#, entries.join(","))
}

fn status_reply(capabilities: &[&str]) -> String {
    let caps: Vec<String> = capabilities.iter().map(|c| format!(r#""{c}""#)).collect();
    format!(r#"{{"ok":true,"protocol_version":2,"engine_version":"fake","capabilities":[{}]}}"#, caps.join(","))
}

fn with_stream_capability() -> String {
    status_reply(&["error.tokens:v1", "hydration.open_read_async", "hydration.open_read_stream", "hydration.cancel_read"])
}

fn without_stream_capability() -> String {
    status_reply(&["error.tokens:v1"])
}

fn queued_reply() -> String {
    r#"{"ok":true,"queued":true,"handle_id":"rh-1","path":"/foo.txt"}"#.to_string()
}

fn whole_file_reply(cache: &Path) -> String {
    format!(r#"{{"ok":true,"cache_path":"{}"}}"#, cache.display())
}

fn stream_ready_line(staging: &Path, size: u64) -> String {
    format!(
        r#"{{"event":"stream_ready","seq":1,"path":"/foo.txt","handle_id":"{{{{handle_id}}}}","staging_path":"{}","size":{size}}}"#,
        staging.display()
    )
}

fn completed_ok_line(cache: &Path) -> String {
    format!(
        r#"{{"event":"completed","seq":2,"path":"/foo.txt","handle_id":"{{{{handle_id}}}}","direction":"download","ok":true,"cache_path":"{}","excluded":false,"size":5}}"#,
        cache.display()
    )
}

fn completed_fail_line(token: &str) -> String {
    format!(
        r#"{{"event":"completed","seq":2,"path":"/foo.txt","handle_id":"{{{{handle_id}}}}","direction":"download","ok":false,"error":"{token}"}}"#
    )
}

fn failed_line(token: &str) -> String {
    format!(r#"{{"event":"failed","seq":3,"path":"/foo.txt","handle_id":"{{{{handle_id}}}}","error":"{token}","retry_scheduled":false}}"#)
}

/// The rig's standard story: /foo.txt is cloud-only (5 bytes), the download
/// writes its staging file, 3 of the 5 bytes are flushed when the open comes.
struct Story {
    staging_dir: tempfile::TempDir,
    cache_dir: tempfile::TempDir,
    staging: PathBuf,
    cache: PathBuf,
}

impl Story {
    fn spawn(flushed: &[u8]) -> Self {
        let staging_dir = tempfile::tempdir().unwrap();
        let staging = staging_dir.path().join("foo.txt.staging");
        std::fs::write(&staging, flushed).unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let cache = cache_dir.path().join("foo.txt.cache");
        std::fs::write(&cache, b"hello").unwrap();
        Self { staging_dir, cache_dir, staging, cache }
    }

    /// The streamed open of /foo.txt against this story's staging file.
    fn scripts(&self) -> Vec<EventScript> {
        vec![EventScript {
            trigger_verb: "hydration.open_read",
            delay_ms: 0,
            lines: vec![stream_ready_line(&self.staging, 5)],
        }]
    }
}

// --- the invariants ---------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_read_is_answered_before_the_download_ends() {
    let story = Story::spawn(b"hel");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let p = rig.path.join("foo.txt");
    let got = tokio::task::spawn_blocking(move || {
        let mut f = std::fs::File::open(&p).expect("the open answers while the download runs");
        let mut buf = [0u8; 5];
        let n = f.read(&mut buf).expect("read the staged prefix");
        buf[0..n].to_vec()
    })
    .await
    .unwrap();
    assert_eq!(got, b"hel", "the staged prefix is served while the download still runs");

    let recorded = rig.daemon.recorded_requests().await;
    let open = recorded
        .iter()
        .find(|r| r.contains(r#""verb":"hydration.open_read""#))
        .expect("open_read recorded");
    assert!(
        open.contains(r#""async":true"#) && open.contains(r#""stream":true"#),
        "the open_read asks for the stream: {open}"
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_past_the_flushed_prefix_waits_for_the_bytes() {
    let story = Story::spawn(b"hel");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let p = rig.path.join("foo.txt");
    let staging = story.staging.clone();
    let reader = tokio::task::spawn_blocking(move || {
        let mut f = std::fs::File::open(&p).unwrap();
        let mut buf = [0u8; 5];
        let first = f.read(&mut buf).unwrap();
        assert_eq!(&buf[..first], b"hel");
        let t0 = Instant::now();
        let rest = f.read(&mut buf[first..]).expect("the read past the prefix comes back");
        (rest, buf[first..first + rest].to_vec(), t0.elapsed())
    });
    // The read is now waiting for bytes the download has not written yet.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut f = std::fs::OpenOptions::new().append(true).open(&staging).unwrap();
    f.write_all(b"lo").unwrap();
    f.flush().unwrap();
    let (n, bytes, took) = reader.await.unwrap();
    assert_eq!((n, bytes.as_slice()), (2, &b"lo"[..]), "the waited-for bytes arrive");
    assert!(took >= Duration::from_millis(200), "the read waited for the bytes, not for nothing: {took:?}");
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_read_that_fails_serves_no_more_bytes_and_logs_why() {
    let story = Story::spawn(b"hel");
    let mut scripts = story.scripts();
    // The download fails while the reader holds the handle: `failed`, then the
    // handle's completed with the token the mount logs.
    scripts.push(EventScript {
        trigger_verb: "hydration.open_read",
        delay_ms: 300,
        lines: vec![failed_line("not_found"), completed_fail_line("not_found")],
    });
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        scripts,
    )
    .await;

    let p = rig.path.join("foo.txt");
    let outcome = tokio::task::spawn_blocking(move || {
        let mut f = std::fs::File::open(&p).unwrap();
        let mut buf = [0u8; 5];
        let first = f.read(&mut buf).unwrap();
        assert_eq!(&buf[..first], b"hel", "the staged prefix was served before the failure");
        let second = f.read(&mut buf).expect_err("after completed ok:false the read fails");
        let third = f.read(&mut buf).expect_err("nothing more is served from the staging file");
        (second.raw_os_error(), third.raw_os_error())
    })
    .await
    .unwrap();
    assert_eq!(outcome, (Some(libc::EIO), Some(libc::EIO)), "EIO after the failed download, twice");
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_event_stream_ends_the_streamed_opens_and_not_the_mount() {
    let story = Story::spawn(b"hel");
    let staging = story.staging.clone();
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let p = rig.path.join("foo.txt");
    let mut f = tokio::task::spawn_blocking(move || {
        let mut f = std::fs::File::open(&p).unwrap();
        let mut buf = [0u8; 5];
        let first = f.read(&mut buf).unwrap();
        assert_eq!(&buf[..first], b"hel");
        f
    })
    .await
    .unwrap();

    // The daemon drops the subscriber: the mount's event stream ends and is
    // re-established (a gap) — the streamed open cannot know its outcome any
    // more and must end instead of serving a story nobody can finish.
    rig.daemon.drop_subscribers();
    rig.wait_for("the subscription re-established", || async { rig.subscribe_count().await > 0 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let p2 = rig.path.join("foo.txt");
    let mut reader = tokio::task::spawn_blocking(move || {
        let mut buf = [0u8; 5];
        match f.read(&mut buf) {
            Err(e) => (e.raw_os_error(), 0usize),
            Ok(n) => (None, n),
        }
    });
    let outcome = match tokio::time::timeout(Duration::from_secs(10), &mut reader).await {
        Ok(v) => v.unwrap(),
        Err(_) => {
            // Nothing ended the read; flush the missing bytes so it returns and
            // the test can fail instead of hanging on it.
            let mut f = std::fs::OpenOptions::new().append(true).open(&staging).unwrap();
            let _ = f.write_all(b"lo");
            let _ = f.flush();
            reader.await.unwrap()
        }
    };
    let alive = tokio::task::spawn_blocking(move || std::fs::metadata(&p2).map(|m| m.len()))
        .await
        .unwrap()
        .expect("the mount still answers");
    rig.finish().await;
    assert_eq!(outcome.0, Some(libc::EIO), "the lost stream ends the streamed open");
    assert_eq!(alive, 5, "the mount lives on");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_the_capability_the_mount_keeps_the_whole_file_open_read() {
    let story = Story::spawn(b"");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &without_stream_capability(),
        &whole_file_reply(&story.cache),
        vec![],
    )
    .await;

    let p = rig.path.join("foo.txt");
    let body = tokio::task::spawn_blocking(move || std::fs::read(p).expect("the whole-file open_read serves the cache file"))
        .await
        .unwrap();
    assert_eq!(body, b"hello");

    let recorded = rig.daemon.recorded_requests().await;
    let open = recorded
        .iter()
        .find(|r| r.contains(r#""verb":"hydration.open_read""#))
        .expect("open_read recorded");
    assert!(
        !open.contains(r#""async""#) && !open.contains(r#""stream""#),
        "no stream flags without the capability: {open}"
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_streamed_handle_cancels_its_download_when_nobody_else_waits() {
    let story = Story::spawn(b"hel");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let p = rig.path.join("foo.txt");
    tokio::task::spawn_blocking(move || {
        let mut f = std::fs::File::open(&p).unwrap();
        let mut buf = [0u8; 5];
        let n = f.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"hel");
        // The reader goes away: its release ends the download.
    })
    .await
    .unwrap();

    rig.wait_for("the release cancels the download", || async {
        rig.daemon
            .recorded_requests()
            .await
            .iter()
            .any(|r| r.contains(r#""verb":"hydration.cancel""#))
    })
    .await;
    let recorded = rig.daemon.recorded_requests().await;
    let cancel = recorded
        .iter()
        .find(|r| r.contains(r#""verb":"hydration.cancel""#))
        .expect("cancel recorded");
    assert!(
        cancel.contains(r#""path":"/foo.txt""#) && cancel.contains(r#""handle_id":"rh-1""#),
        "the cancel names the path and the handle: {cancel}"
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_streamed_handle_keeps_the_download_while_another_reader_waits() {
    let story = Story::spawn(b"hel");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let p = rig.path.join("foo.txt");
    let (a, b) = tokio::task::spawn_blocking(move || {
        let read_prefix = |f: &mut std::fs::File| {
            let mut buf = [0u8; 5];
            let n = f.read(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"hel");
        };
        let mut a = std::fs::File::open(&p).unwrap();
        read_prefix(&mut a);
        let mut b = std::fs::File::open(&p).unwrap();
        read_prefix(&mut b);
        (a, b)
    })
    .await
    .unwrap();

    // The first reader goes away; the second still waits for the download.
    drop(a);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let cancels = rig
        .daemon
        .recorded_requests()
        .await
        .iter()
        .filter(|r| r.contains(r#""verb":"hydration.cancel""#))
        .count();
    assert_eq!(cancels, 0, "the download runs on for the second reader");

    // The last reader goes away: now the download is cancelled.
    drop(b);
    rig.wait_for("the last release cancels the download", || async {
        rig.daemon
            .recorded_requests()
            .await
            .iter()
            .any(|r| r.contains(r#""verb":"hydration.cancel""#))
    })
    .await;
    let recorded = rig.daemon.recorded_requests().await;
    let cancel = recorded
        .iter()
        .find(|r| r.contains(r#""verb":"hydration.cancel""#))
        .expect("cancel recorded");
    assert!(cancel.contains(r#""handle_id":"rh-2""#), "the cancel names the last reader's handle: {cancel}");
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_warm_file_completes_the_streamed_open_from_cache_path_without_stream_ready() {
    let story = Story::spawn(b"");
    let rig = rig(
        &listing(&[("/foo.txt", 5, true)]),
        &with_stream_capability(),
        &queued_reply(),
        vec![EventScript {
            trigger_verb: "hydration.open_read",
            delay_ms: 0,
            lines: vec![completed_ok_line(&story.cache)],
        }],
    )
    .await;

    let p = rig.path.join("foo.txt");
    let body = tokio::task::spawn_blocking(move || {
        std::fs::read(p).expect("the completed answers a cache-served read without a stream_ready")
    })
    .await
    .unwrap();
    assert_eq!(body, b"hello", "the open reads cache_path");
    rig.finish().await;
}
