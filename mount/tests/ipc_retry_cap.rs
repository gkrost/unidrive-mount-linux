//! A daemon that accepts a connection and closes it without a reply must not
//! be asked for ever.
//!
//! One test per invariant:
//! - a verb that is safe to repeat is sent five times, with growing pauses,
//!   and then its error is returned
//! - a daemon that recovers within those attempts is not given up on
//!
//! If the first test is removed or loosened, one such daemon can hold a FUSE
//! request, and the connection it waits on, until the mount is killed.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use unidrive_mount::ipc::IpcError;
use unidrive_mount::reconnect::ReconnectingIpcClient;

/// A daemon that reads one request per connection and closes without a reply,
/// for the first `closing` requests; later ones get an empty listing. Returns
/// the socket and the time of each request.
fn spawn_closing_daemon(dir: &tempfile::TempDir, closing: usize) -> (PathBuf, Arc<Mutex<Vec<Instant>>>) {
    let sock = dir.path().join("ipc.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&requests);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (r, mut w) = stream.into_split();
            let mut line = String::new();
            if BufReader::new(r).read_line(&mut line).await.unwrap_or(0) == 0 {
                continue;
            }
            let n = {
                let mut s = seen.lock().unwrap();
                s.push(Instant::now());
                s.len()
            };
            if n > closing {
                let _ = w.write_all(b"{\"ok\":true,\"entries\":[]}\n").await;
            }
        }
    });
    (sock, requests)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_loop_gives_up_against_a_daemon_that_closes_without_reply() {
    let dir = tempfile::tempdir().unwrap();
    let (sock, requests) = spawn_closing_daemon(&dir, usize::MAX);
    let mut client = ReconnectingIpcClient::connect(&sock).await.unwrap();

    let result = tokio::time::timeout(Duration::from_secs(15), client.list("")).await;
    let at = requests.lock().unwrap().clone();
    let err = result
        .unwrap_or_else(|_| panic!("still asking after {} requests", at.len()))
        .expect_err("a daemon that never replies is an error");
    assert!(matches!(err, IpcError::Io(_)), "{err:?}");
    assert_eq!(at.len(), 5);
    let pauses: Vec<Duration> = at.windows(2).map(|w| w[1] - w[0]).collect();
    for (pause, least) in pauses.iter().zip([100, 300, 800, 2000]) {
        assert!(*pause >= Duration::from_millis(least), "{pauses:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_daemon_that_recovers_within_the_attempts_is_not_given_up_on() {
    let dir = tempfile::tempdir().unwrap();
    let (sock, requests) = spawn_closing_daemon(&dir, 2);
    let mut client = ReconnectingIpcClient::connect(&sock).await.unwrap();

    let entries = client.list("").await.expect("the third request is answered");
    assert!(entries.is_empty());
    assert_eq!(requests.lock().unwrap().len(), 3);
}
