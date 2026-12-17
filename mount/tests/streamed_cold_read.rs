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
//!
//! Every wait a test issues on its own mount runs under a bound
//! ([`Rig::drive`], the bounded unmount): the serving side of a FUSE request
//! lives in this same process, so an unanswered request would otherwise park a
//! thread in the kernel's `request_wait_answer` for ever and the test binary
//! with it. On expiry the session is torn down — which aborts the pending
//! request and unwinds the stuck thread — and the test fails.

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

/// How long a single wait on the mount may take before the test fails instead
/// of parking on it.
const MOUNT_WAIT: Duration = Duration::from_secs(15);

/// How long the final (and the emergency) unmount may take.
const UNMOUNT_WAIT: Duration = Duration::from_secs(30);

/// One scripted event push: when a request with `trigger_verb` arrives, the
/// lines go (after `delay_ms`) to every connection that has issued
/// `hydration.subscribe`. `{{handle_id}}` in a line is replaced with the
/// triggering request's handle id. `from_request` (1-based, per verb) lets a
/// script fire only from the n-th request of its verb on.
struct EventScript {
    trigger_verb: &'static str,
    delay_ms: u64,
    lines: Vec<String>,
    from_request: usize,
}

fn no_canned_reply() -> String {
    r#"{"ok":false,"error":"no_canned_reply"}"#.to_string()
}

/// A subscribed connection: its event line feed, and the writer task that owns
/// the socket's write half. Aborting the writer is what closes the socket.
struct Subscriber {
    out: mpsc::UnboundedSender<String>,
    writer: tokio::task::JoinHandle<()>,
}

fn fire_scripts(
    scripts: &[EventScript],
    subscribers: &Arc<StdMutex<Vec<Subscriber>>>,
    triggers: &Arc<StdMutex<HashMap<String, usize>>>,
    req: &serde_json::Value,
    verb: &str,
) {
    let ordinal = *triggers.lock().unwrap().get(verb).unwrap_or(&0);
    for script in scripts.iter().filter(|s| s.trigger_verb == verb && s.from_request <= ordinal) {
        let lines = script.lines.clone();
        let delay = Duration::from_millis(script.delay_ms);
        let subs = Arc::clone(subscribers);
        let handle_id = req["handle_id"].as_str().unwrap_or("").to_string();
        tokio::spawn(async move {
            if delay > Duration::ZERO {
                tokio::time::sleep(delay).await;
            }
            let subs: Vec<mpsc::UnboundedSender<String>> =
                subs.lock().unwrap().iter().map(|s| s.out.clone()).collect();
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
    subscribers: Arc<StdMutex<Vec<Subscriber>>>,
    replies: Arc<StdMutex<HashMap<String, String>>>,
    _dir: tempfile::TempDir,
}

impl StreamDaemon {
    async fn spawn(replies: HashMap<String, String>, scripts: Vec<EventScript>) -> Self {
        Self::spawn_inner(replies, scripts, None).await
    }

    /// Like [`Self::spawn`], but the first `hydration.open_read` is answered by
    /// pushing `cancelled_line` to the subscribers and the connection then
    /// closes without a reply — an engine ending a pending read because its
    /// connection went away. A second open_read is served normally.
    async fn spawn_poisoned_first_open_read(
        replies: HashMap<String, String>,
        scripts: Vec<EventScript>,
        cancelled_line: String,
    ) -> Self {
        Self::spawn_inner(replies, scripts, Some(cancelled_line)).await
    }

    async fn spawn_inner(
        replies: HashMap<String, String>,
        scripts: Vec<EventScript>,
        poison_first_open_read: Option<String>,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("daemon.sock");
        let token = write_token(dir.path());
        let auth = correct_auth(&token, "p");
        let listener = UnixListener::bind(&socket).unwrap();
        let replies = Arc::new(StdMutex::new(replies));
        let scripts = Arc::new(scripts);
        let poison = Arc::new(poison_first_open_read);
        let triggers: Arc<StdMutex<HashMap<String, usize>>> = Arc::default();
        let recorded: Arc<Mutex<Vec<String>>> = Arc::default();
        let subscribers: Arc<StdMutex<Vec<Subscriber>>> = Arc::default();
        let (replies_t, scripts_t, poison_t, triggers_t, recorded_t, subscribers_t) = (
            Arc::clone(&replies),
            Arc::clone(&scripts),
            Arc::clone(&poison),
            Arc::clone(&triggers),
            Arc::clone(&recorded),
            Arc::clone(&subscribers),
        );
        tokio::spawn(async move {
            let mut conn_no = 0usize;
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                conn_no += 1;
                let (auth, replies, scripts, poison, triggers) = (
                    auth.clone(),
                    Arc::clone(&replies_t),
                    Arc::clone(&scripts_t),
                    Arc::clone(&poison_t),
                    Arc::clone(&triggers_t),
                );
                let (recorded, subscribers) = (Arc::clone(&recorded_t), Arc::clone(&subscribers_t));
                tokio::spawn(async move {
                    let (r, mut w) = stream.into_split();
                    let (out, mut lines) = mpsc::unbounded_channel::<String>();
                    let mut writer = Some(tokio::spawn(async move {
                        while let Some(line) = lines.recv().await {
                            if w.write_all(format!("{line}\n").as_bytes()).await.is_err() {
                                return;
                            }
                        }
                    }));
                    let mut reader = BufReader::new(r);
                    let mut st = ConnAuth::default();
                    loop {
                        let mut request = String::new();
                        if reader.read_line(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
                        let trimmed = request.trim_end_matches('\n').to_string();
                        recorded.lock().await.push(trimmed.clone());
                        let req: serde_json::Value = serde_json::from_str(&trimmed).unwrap_or_default();
                        let verb = req["verb"].as_str().unwrap_or("").to_string();
                        let gated = auth_step(&auth, &mut st, &req, Some(&verb), conn_no);
                        let reply = match gated {
                            Some(r) => r,
                            None => {
                                let ordinal = {
                                    let mut t = triggers.lock().unwrap();
                                    let n = t.entry(verb.clone()).or_insert(0);
                                    *n += 1;
                                    *n
                                };
                                if verb == "hydration.subscribe" {
                                    // Registered before the reply, so no scripted push
                                    // can land in between.
                                    subscribers.lock().unwrap().push(Subscriber {
                                        out: out.clone(),
                                        writer: writer.take().expect("writer handle still owned"),
                                    });
                                }
                                if verb == "hydration.open_read" && ordinal == 1 {
                                    if let Some(line) = poison.as_ref() {
                                        // The engine ends the read of a connection that
                                        // went away with `completed cancelled`, then the
                                        // connection closes with no reply.
                                        let handle_id = req["handle_id"].as_str().unwrap_or("").to_string();
                                        let subs: Vec<mpsc::UnboundedSender<String>> =
                                            subscribers.lock().unwrap().iter().map(|s| s.out.clone()).collect();
                                        for sub in subs {
                                            let _ = sub.send(line.replace("{{handle_id}}", &handle_id));
                                        }
                                        return;
                                    }
                                }
                                fire_scripts(&scripts, &subscribers, &triggers, &req, &verb);
                                replies.lock().unwrap().get(&verb).cloned().unwrap_or_else(|| no_canned_reply())
                            }
                        };
                        let _ = out.send(reply);
                    }
                });
            }
        });
        StreamDaemon { socket, token, recorded, subscribers, replies, _dir: dir }
    }

    /// Replace one canned reply (an engine swapped while the mount runs).
    fn set_reply(&self, verb: &str, reply: &str) {
        self.replies.lock().unwrap().insert(verb.to_string(), reply.to_string());
    }

    async fn recorded_requests(&self) -> Vec<String> {
        self.recorded.lock().await.clone()
    }

    /// Abort each subscriber's writer: the socket's write half drops and the
    /// mount's event stream ends, as when the daemon drops a stalled
    /// subscriber.
    fn drop_subscribers(&self) {
        for sub in self.subscribers.lock().unwrap().drain(..) {
            sub.writer.abort();
        }
    }

    async fn subscribe_count_of(daemon: &StreamDaemon) -> usize {
        daemon
            .recorded_requests()
            .await
            .iter()
            .filter(|r| r.contains(r#""verb":"hydration.subscribe""#))
            .count()
    }
}

struct Rig {
    daemon: StreamDaemon,
    mount: Mutex<Option<fuse3::raw::MountHandle>>,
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
    mount_over(daemon).await
}

/// Wire a spawned fake daemon to a mounted filesystem with its event
/// subscription running.
async fn mount_over(daemon: StreamDaemon) -> Rig {
    let auth = IpcAuth::new(Some(daemon.token.clone()), "p");
    let ipc = tokio::time::timeout(MOUNT_WAIT, ReconnectingIpcClient::connect_auth_with(&daemon.socket, auth.clone(), Duration::from_millis(250), Duration::from_secs(5)))
        .await
        .expect("the connect never finished")
        .expect("connect to the fake daemon");
    let fs = UnidriveFs::new(Arc::new(Mutex::new(ipc)));
    let view = fs.view_cache();
    let stream = fs.stream_reads();
    let socket = daemon.socket.clone();
    let token = daemon.token.clone();
    tokio::spawn(async move {
        keep_view_fresh(&socket, &IpcAuth::new(Some(token), "p"), Duration::from_millis(20), view, stream).await;
    });

    // The subscription must be live before the first open: its events answer
    // it. Waited for before the mount exists, so a failure here leaves nothing
    // mounted behind.
    tokio::time::timeout(MOUNT_WAIT, async {
        while StreamDaemon::subscribe_count_of(&daemon).await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the mount never subscribed");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mount_dir = tempfile::tempdir().unwrap();
    let path = mount_dir.path().to_path_buf();
    let mut options = fuse3::MountOptions::default();
    options.fs_name("unidrive-test").nonempty(false);
    let mount = tokio::time::timeout(MOUNT_WAIT, fuse3::raw::Session::new(options).mount_with_unprivileged(fs, &path))
        .await
        .expect("the mount never finished")
        .expect("mount with unprivileged should succeed");

    Rig { daemon, mount: Mutex::new(Some(mount)), path, _mount_dir: mount_dir }
}

impl Rig {
    /// Take the session down, bounded; the panic leaves a message, never a
    /// parked process. A failed unmount (the kernel refuses while requests are
    /// in flight) is reported: the session's `/dev/fuse` fd drops with the
    /// handle either way, which aborts the pending requests.
    async fn take_down(&self) {
        let Some(mount) = self.mount.lock().await.take() else { return };
        // A pending FUSE request would block umount(2) — and the spawn of its
        // fusermount3 helper — for ever, so the kernel connection is aborted
        // first: the abort is owner-writable on unprivileged mounts, it fails
        // the pending request, which unwinds the reader waiting on it, and the
        // unmount then runs free.
        if let Some(minor) = fuse_connection_minor(&self.path) {
            let abort = format!("/sys/fs/fuse/connections/{minor}/abort");
            if let Err(e) = std::fs::write(&abort, b"1") {
                eprintln!("test teardown: abort of {abort} failed: {e}");
            }
        }
        match tokio::time::timeout(UNMOUNT_WAIT, mount.unmount()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => eprintln!("test teardown: unmount failed: {e}"),
            Err(_) => panic!("the unmount never finished within {UNMOUNT_WAIT:?}"),
        }
    }

    async fn finish(self) {
        self.take_down().await;
    }

    /// Start a mount-touching operation without waiting for it; wait for it
    /// with [`Waiter::wait`], which bounds the wait like [`Rig::drive`] does.
    fn drive_detached<R>(&self, op: impl FnOnce() -> R + Send + 'static) -> Waiter<R>
    where
        R: Send + 'static,
    {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(op)));
        });
        Waiter { rx }
    }

    /// Run a mount-touching operation under a bound. The operation runs on its
    /// own detached thread, so even a syscall the kernel never answers cannot
    /// park the test binary: the bound fails the test, the FUSE session is
    /// torn down as far as it goes, and the process can still exit.
    async fn drive<R>(&self, what: &'static str, op: impl FnOnce() -> R + Send + 'static) -> R
    where
        R: Send + 'static,
    {
        self.drive_detached(op).wait(self, what).await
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

/// A mount-touching operation that is already running on its own detached
/// thread. The thread reports the outcome (a panic included) over the channel,
/// so the waiter learns of a failure at once instead of at the bound.
struct Waiter<R> {
    rx: std::sync::mpsc::Receiver<std::thread::Result<R>>,
}

impl<R: Send + 'static> Waiter<R> {
    /// Wait for the operation under the same bound as [`Rig::drive`].
    async fn wait(self, rig: &Rig, what: &'static str) -> R {
        let rx = self.rx;
        let joined = tokio::task::spawn_blocking(move || rx.recv_timeout(MOUNT_WAIT));
        match tokio::time::timeout(MOUNT_WAIT + Duration::from_secs(5), joined).await {
            Ok(Ok(Ok(delivered))) => match delivered {
                Ok(v) => return v,
                Err(payload) => {
                    rig.take_down().await;
                    std::panic::resume_unwind(payload);
                }
            },
            Ok(Ok(Err(_))) => {} // the operation outlived its bound
            Ok(Err(e)) => {
                rig.take_down().await;
                panic!("the reader thread failed during {what}: {e}");
            }
            Err(_) => {} // even the waiter exceeded its bound
        }
        rig.take_down().await;
        panic!("the mount did not answer within {MOUNT_WAIT:?}: {what}");
    }
}

/// The kernel's fuse connection id (the device minor of the mount) for the
/// mount point `path`, from `/proc/self/mountinfo`; its `abort` attribute is
/// owner-writable on an unprivileged mount.
fn fuse_connection_minor(path: &Path) -> Option<u32> {
    let info = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    for line in info.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() > 4 && fields[4] == path.as_os_str().to_string_lossy() {
            return fields[2].split(':').nth(1)?.parse().ok();
        }
    }
    None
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
            from_request: 1,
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
    let got = rig
        .drive("open and read the staged prefix", move || {
            let mut f = std::fs::File::open(&p).expect("the open answers while the download runs");
            let mut buf = [0u8; 5];
            let n = f.read(&mut buf).expect("read the staged prefix");
            buf[0..n].to_vec()
        })
        .await;
    let recorded = rig.daemon.recorded_requests().await;
    let open = recorded
        .iter()
        .find(|r| r.contains(r#""verb":"hydration.open_read""#))
        .map(|r| r.clone());
    rig.finish().await;

    assert_eq!(got, b"hel", "the staged prefix is served while the download still runs");
    let open = open.expect("open_read recorded");
    assert!(
        open.contains(r#""async":true"#) && open.contains(r#""stream":true"#),
        "the open_read asks for the stream: {open}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_past_the_flushed_prefix_waits_for_the_bytes() {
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
    // The read past the flushed prefix must be in flight while the bytes are
    // flushed, so the operation starts detached and is awaited afterwards.
    let waited = rig.drive_detached(move || {
        let mut f = std::fs::File::open(&p).unwrap();
        let mut buf = [0u8; 5];
        let first = f.read(&mut buf).unwrap();
        assert_eq!(&buf[..first], b"hel");
        let t0 = Instant::now();
        let rest = f.read(&mut buf[first..]).expect("the read past the prefix comes back");
        (rest, buf[first..first + rest].to_vec(), t0.elapsed())
    });
    // The read is now waiting for bytes the download has not written yet; flush them.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let mut f = std::fs::OpenOptions::new().append(true).open(&staging).unwrap();
    f.write_all(b"lo").unwrap();
    f.flush().unwrap();
    let (n, bytes, took) = waited.wait(&rig, "read past the flushed prefix").await;
    rig.finish().await;

    assert_eq!((n, bytes.as_slice()), (2, &b"lo"[..]), "the waited-for bytes arrive");
    assert!(took >= Duration::from_millis(200), "the read waited for the bytes, not for nothing: {took:?}");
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
        from_request: 1,
    });
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        scripts,
    )
    .await;

    let p = rig.path.join("foo.txt");
    let outcome = rig
        .drive("read up to and past the failure", move || {
            let mut f = std::fs::File::open(&p).unwrap();
            let mut buf = [0u8; 5];
            let first = f.read(&mut buf).unwrap();
            assert_eq!(&buf[..first], b"hel", "the staged prefix was served before the failure");
            let second = f.read(&mut buf).expect_err("after completed ok:false the read fails");
            let third = f.read(&mut buf).expect_err("nothing more is served from the staging file");
            (second.raw_os_error(), third.raw_os_error())
        })
        .await;
    rig.finish().await;

    assert_eq!(outcome, (Some(libc::EIO), Some(libc::EIO)), "EIO after the failed download, twice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_event_stream_ends_the_streamed_opens_and_not_the_mount() {
    let story = Story::spawn(b"hel");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let p = rig.path.join("foo.txt");
    let mut f = rig
        .drive("open and read the staged prefix", move || {
            let mut f = std::fs::File::open(&p).unwrap();
            let mut buf = [0u8; 5];
            let first = f.read(&mut buf).unwrap();
            assert_eq!(&buf[..first], b"hel");
            f
        })
        .await;

    // The daemon drops the subscriber: the mount's event stream ends and is
    // re-established (a gap) — the streamed open cannot know its outcome any
    // more and must end instead of serving a story nobody can finish.
    rig.daemon.drop_subscribers();
    rig.wait_for("the subscription re-established", || async { rig.subscribe_count().await > 1 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let p2 = rig.path.join("foo.txt");
    let verdict = rig
        .drive("read after the lost stream", move || {
            let mut buf = [0u8; 5];
            f.read(&mut buf).map_err(|e| e.raw_os_error().unwrap_or(0))
        })
        .await;
    let alive = rig.drive("metadata of the listed file", move || std::fs::metadata(&p2).map(|m| m.len()))
        .await
        .ok();
    rig.finish().await;

    assert_eq!(verdict, Err(libc::EIO), "the lost stream ends the streamed open");
    assert_eq!(alive, Some(5), "the mount lives on");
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
    let body = rig.drive("read the whole file", move || std::fs::read(p)).await.ok();
    let recorded = rig.daemon.recorded_requests().await;
    let open = recorded
        .iter()
        .find(|r| r.contains(r#""verb":"hydration.open_read""#))
        .map(|r| r.clone());
    rig.finish().await;

    assert_eq!(body.as_deref(), Some(&b"hello"[..]), "the whole-file open_read serves the cache file");
    let open = open.expect("open_read recorded");
    assert!(
        !open.contains(r#""async""#) && !open.contains(r#""stream""#),
        "no stream flags without the capability: {open}"
    );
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
    rig.drive("open and read the staged prefix", move || {
        let mut f = std::fs::File::open(&p).unwrap();
        let mut buf = [0u8; 5];
        let n = f.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"hel");
        // The reader goes away: its release ends the download.
    })
    .await;
    rig.wait_for("the release cancels the download", || async {
        rig.daemon
            .recorded_requests()
            .await
            .iter()
            .any(|r| r.contains(r#""verb":"hydration.cancel""#))
    })
    .await;
    let cancel = rig
        .daemon
        .recorded_requests()
        .await
        .into_iter()
        .find(|r| r.contains(r#""verb":"hydration.cancel""#));
    rig.finish().await;

    let cancel = cancel.expect("cancel recorded");
    assert!(
        cancel.contains(r#""path":"/foo.txt""#) && cancel.contains(r#""handle_id":"rh-1-1""#),
        "the cancel names the path and the handle: {cancel}"
    );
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
    let (a, b) = rig
        .drive("open the file twice and read the prefix", move || {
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
        .await;

    // The first reader goes away: its own wait is cancelled, the download runs
    // on for the second.
    drop(a);
    rig.wait_for("the first release cancels its read", || async {
        rig.daemon
            .recorded_requests()
            .await
            .iter()
            .any(|r| r.contains(r#""verb":"hydration.cancel""#) && r.contains(r#""handle_id":"rh-1-1""#))
    })
    .await;
    let cancels_after_first: Vec<String> = rig
        .daemon
        .recorded_requests()
        .await
        .into_iter()
        .filter(|r| r.contains(r#""verb":"hydration.cancel""#))
        .collect();

    // The last reader goes away: its cancel ends the download's last waiter.
    drop(b);
    rig.wait_for("the last release cancels its read", || async {
        rig.daemon
            .recorded_requests()
            .await
            .iter()
            .any(|r| r.contains(r#""verb":"hydration.cancel""#) && r.contains(r#""handle_id":"rh-2-1""#))
    })
    .await;
    let cancels: Vec<String> = rig
        .daemon
        .recorded_requests()
        .await
        .into_iter()
        .filter(|r| r.contains(r#""verb":"hydration.cancel""#))
        .collect();
    rig.finish().await;

    assert_eq!(cancels_after_first.len(), 1, "the released handle's cancel is recorded, and no other: {cancels_after_first:?}");
    assert!(cancels_after_first[0].contains(r#""handle_id":"rh-1-1""#), "the cancel names the released reader: {}", cancels_after_first[0]);
    assert_eq!(cancels.len(), 2, "the last reader's release cancels its own read: {cancels:?}");
    assert!(cancels.iter().any(|c| c.contains(r#""handle_id":"rh-2-1""#)), "the cancel names the last reader: {cancels:?}");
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
            from_request: 1,
        }],
    )
    .await;

    let p = rig.path.join("foo.txt");
    let body = rig.drive("read the warm file", move || std::fs::read(p)).await.ok();
    rig.finish().await;

    assert_eq!(body.as_deref(), Some(&b"hello"[..]), "the completed answers a cache-served read without a stream_ready");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retried_streamed_open_survives_the_first_attempt_cancelled() {
    // The request connection drops while the read is pending: the engine ends
    // that attempt with `completed cancelled` under the same handle id, and a
    // retry must not inherit that ending — it carries a fresh attempt id, gets
    // its own `stream_ready`, and the open answers from it.
    let story = Story::spawn(b"hel");
    let mut scripts = story.scripts();
    for script in &mut scripts {
        script.from_request = 2;
    }
    let daemon = StreamDaemon::spawn_poisoned_first_open_read(
        HashMap::from([
            ("daemon.status".to_string(), with_stream_capability()),
            ("hydration.list".to_string(), listing(&[("/foo.txt", 5, false)])),
            ("hydration.open_read".to_string(), queued_reply()),
            ("hydration.subscribe".to_string(), r#"{"ok":true}"#.to_string()),
            ("hydration.close_handle".to_string(), r#"{"ok":true}"#.to_string()),
            ("hydration.cancel".to_string(), r#"{"ok":true,"cancelled":true}"#.to_string()),
        ]),
        scripts,
        completed_fail_line("cancelled"),
    )
    .await;
    let rig = mount_over(daemon).await;

    let p = rig.path.join("foo.txt");
    let got = rig
        .drive("open and read after the retry", move || {
            let mut f = std::fs::File::open(&p).expect("the retried open answers");
            let mut buf = [0u8; 5];
            let n = f.read(&mut buf).expect("read the retried staging file");
            buf[0..n].to_vec()
        })
        .await;
    let opens: Vec<String> = rig
        .daemon
        .recorded_requests()
        .await
        .into_iter()
        .filter(|r| r.contains(r#""verb":"hydration.open_read""#))
        .collect();
    rig.finish().await;

    assert_eq!(got, b"hel", "the retry serves the staged prefix");
    assert_eq!(opens.len(), 2, "one attempt, one retry: {opens:?}");
    for open in &opens {
        assert!(open.contains(r#""async":true"#) && open.contains(r#""stream":true"#), "every attempt streams: {open}");
    }
    assert!(opens[0].contains(r#""handle_id":"rh-1-1""#), "the first attempt carries its own id: {}", opens[0]);
    assert!(opens[1].contains(r#""handle_id":"rh-1-2""#), "the retry carries a fresh id: {}", opens[1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shrinking_staging_file_ends_the_read_with_version_changed() {
    // The download restarts under a waiting reader: the staging file shrinks
    // below what a read already served, and the handle ends instead of serving
    // another attempt's bytes.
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
    let mut f = rig
        .drive("open and read the staged prefix", move || {
            let mut f = std::fs::File::open(&p).unwrap();
            let mut buf = [0u8; 5];
            let first = f.read(&mut buf).unwrap();
            assert_eq!(&buf[..first], b"hel");
            f
        })
        .await;

    // A read past the prefix waits; under it, the download starts over.
    let waiter = rig.drive_detached(move || {
        let mut buf = [0u8; 5];
        f.read(&mut buf).map_err(|e| e.raw_os_error().unwrap_or(0))
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut staged = std::fs::OpenOptions::new().write(true).open(&staging).unwrap();
    staged.set_len(1).expect("truncate the staging file under the reader");
    let verdict = waiter.wait(&rig, "read past the truncated staging file").await;
    rig.finish().await;

    assert_eq!(verdict, Err(libc::EIO), "the shrunk staging file ends the read");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_stream_ready_switches_the_read_to_the_new_file() {
    // The download changed its staging file before a byte was readable: the
    // latest `stream_ready` names the file to read, and the read follows it.
    let story = Story::spawn(b"hel");
    let newer = tempfile::tempdir().unwrap();
    let staging_b = newer.path().join("foo.txt.staging-2");
    std::fs::write(&staging_b, b"LOL").unwrap();
    let scripts = vec![
        EventScript {
            trigger_verb: "hydration.open_read",
            delay_ms: 0,
            lines: vec![stream_ready_line(&story.staging, 5)],
            from_request: 1,
        },
        EventScript {
            trigger_verb: "hydration.open_read",
            delay_ms: 150,
            lines: vec![stream_ready_line(&staging_b, 5)],
            from_request: 1,
        },
    ];
    let rig = rig(
        &listing(&[("/foo.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        scripts,
    )
    .await;

    let p = rig.path.join("foo.txt");
    let mut f = rig.drive("open the streamed file", move || std::fs::File::open(&p)).await.unwrap();
    // The second `stream_ready` lands while the handle is open.
    tokio::time::sleep(Duration::from_millis(400)).await;
    let got = rig
        .drive("read after the second stream_ready", move || {
            let mut buf = [0u8; 5];
            let n = f.read(&mut buf).expect("read the renamed staging file");
            buf[0..n].to_vec()
        })
        .await;
    rig.finish().await;

    assert_eq!(got, b"LOL", "the read follows the latest staging file");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_engine_swapped_for_one_without_the_capability_takes_the_whole_file_open_read() {
    // The capability is probed once per mount; a daemon replaced by a build
    // without `hydration.open_read_stream` answers the streamed request as
    // something else. The next cold open must re-probe once and take the
    // whole-file open_read instead of failing every cold open from then on.
    let story = Story::spawn(b"hel");
    let rig = rig(
        &listing(&[("/foo.txt", 5, false), ("/bar.txt", 5, false)]),
        &with_stream_capability(),
        &queued_reply(),
        story.scripts(),
    )
    .await;

    let foo = rig.path.join("foo.txt");
    let prefix = rig
        .drive("open and read the staged prefix", move || {
            let mut f = std::fs::File::open(&foo).unwrap();
            let mut buf = [0u8; 5];
            let n = f.read(&mut buf).unwrap();
            (n, buf[0..n].to_vec())
        })
        .await;

    // The swap: no stream capability, and open_read answers whole-file.
    rig.daemon.set_reply("daemon.status", &without_stream_capability());
    rig.daemon.set_reply("hydration.open_read", &whole_file_reply(&story.cache));
    let bar = rig.path.join("bar.txt");
    let body = rig.drive("read bar after the swap", move || std::fs::read(&bar)).await.ok();
    let opens: Vec<String> = rig
        .daemon
        .recorded_requests()
        .await
        .into_iter()
        .filter(|r| r.contains(r#""verb":"hydration.open_read""#))
        .collect();
    rig.finish().await;

    assert_eq!((prefix.0, prefix.1.as_slice()), (3, &b"hel"[..]), "the streamed open works before the swap");
    assert_eq!(body.as_deref(), Some(&b"hello"[..]), "the whole-file open_read serves the cache file after the swap");
    // The refused streamed attempt of bar.txt still carries the flags; the
    // fallback that answered the open does not.
    assert_eq!(opens.len(), 3, "one streamed open, one refused attempt, one fallback: {opens:?}");
    assert!(
        opens[1].contains(r#""async":true"#) && opens[1].contains(r#""stream":true"#),
        "the first try after the swap still streams: {}",
        opens[1]
    );
    assert!(
        !opens[2].contains(r#""async""#) && !opens[2].contains(r#""stream""#),
        "the fallback takes the whole-file open_read: {}",
        opens[2]
    );
}
