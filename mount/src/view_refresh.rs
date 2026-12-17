//! Keeps the cached view in step with the daemon: the change-event stream
//! drops the cached attributes of what changed, so the next `lookup` or
//! `getattr` lists the parent again. The stream also carries the events of
//! streamed cold reads (`stream_ready`, the `completed` of a download), which
//! go to the `StreamReads` registry the FUSE open/read handlers wait on.

use crate::fuse_fs::ViewCache;
use crate::ipc_auth::IpcAuth;
use crate::stream_reads::StreamReads;
use crate::subscribe::{invalidation_of, run_subscription, SubscriptionEvent};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/// Run the change-event subscription (see `run_subscription`) and hand each
/// invalidation it calls for to `view`, each streamed-read event to `stream`.
/// Returns when the subscription ends.
pub async fn keep_view_fresh(
    socket: &Path,
    auth: &IpcAuth,
    interval: Duration,
    view: ViewCache,
    stream: Arc<StreamReads>,
) {
    // The callback is synchronous and both consumers are behind async locks.
    let (changes, mut pending) = tokio::sync::mpsc::unbounded_channel();
    let (lines, mut stream_events) = tokio::sync::mpsc::unbounded_channel::<Option<String>>();
    let applier = tokio::spawn(async move {
        while let Some(change) = pending.recv().await {
            view.apply(change).await;
        }
    });
    let pump = tokio::spawn(async move {
        while let Some(line) = stream_events.recv().await {
            match line {
                Some(line) => stream.on_line(&line).await,
                None => stream.on_gap().await,
            }
        }
    });
    run_subscription(socket, auth, interval, move |ev| {
        match &ev {
            SubscriptionEvent::Gap => {
                let _ = lines.send(None);
                tracing::warn!("subscribe: stream re-established after a gap; events in between are lost, dropping all cached attributes");
            }
            SubscriptionEvent::Line(line) => {
                // The lines a streamed open waits on; a substring hit for a line
                // that turns out to be another event is dropped by `on_line`.
                if line.contains("\"stream_ready\"") || line.contains("\"completed\"") || line.contains("\"lost\"") {
                    let _ = lines.send(Some(line.clone()));
                }
            }
        }
        match invalidation_of(&ev) {
            Some(change) => {
                let _ = changes.send(change);
            }
            None => {
                if let SubscriptionEvent::Line(line) = &ev {
                    tracing::trace!(event=%line, "subscribe event");
                }
            }
        }
        true
    })
    .await;
    let _ = applier.await;
    let _ = pump.await;
}
