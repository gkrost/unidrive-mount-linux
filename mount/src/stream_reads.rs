//! Streamed cold reads: `hydration.open_read` with `"async":true,"stream":true`,
//! offered by engines that list `hydration.open_read_stream` in `daemon.status`.
//!
//! The daemon answers such a request at once with `queued`; while its download
//! runs, a `stream_ready` event names the staging file it writes, and the
//! mount may serve reads of the handle from the staging file's current
//! length. The handle's one `completed` event ends the story: `ok:true`
//! carries the final `cache_path` (a warm cache serves no `stream_ready` at
//! all — its `completed` is the only event), `ok:false` carries the failure
//! token and marks every byte already served as untrusted. The events arrive
//! on the `hydration.subscribe` stream, so this registry is fed by the
//! subscription pump (`view_refresh::keep_view_fresh`) and consulted by the
//! FUSE `open` and `read` handlers. A `lost` line or a re-established stream
//! (gap) can hide an outcome, so it ends every open that has not completed
//! yet. A download that starts over after bytes were visible ends the read
//! with `version_changed`: the engine's `completed` says so, and a staging
//! file a read saw shrink is failed locally the same way without serving
//! another copy's bytes.

use std::collections::HashMap;
use std::path::PathBuf;

/// How often the waiters look at the registry and at the staging file: the
/// engine announces the staging file within 25 ms of it appearing
/// (`STREAM_POLL_MS`), so a longer step only adds latency, it changes nothing.
pub const STREAM_POLL: std::time::Duration = std::time::Duration::from_millis(25);

/// The life of one streamed open, keyed by the client handle id the request
/// carried.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Queued; no `stream_ready` yet.
    Awaiting,
    /// The download named its staging file (the latest `stream_ready` wins:
    /// the engine sends it again when the file changed before a byte was
    /// readable). Bytes below the file's current length are servable.
    Ready { staging_path: PathBuf },
    /// Terminal failure: the bytes served from the staging file are untrusted
    /// and nothing more may be served. The token is the `completed`'s error
    /// (`cancelled`, `version_changed`, a download failure), or a local
    /// verdict (`stream_lost` for a lost event stream).
    Failed(String),
    /// `completed ok:true`: the engine checked the bytes and moved the staging
    /// file over `cache_path`; reads switch to that file.
    Done { cache_path: PathBuf },
}

#[derive(Debug)]
struct StreamOpen {
    phase: Phase,
    /// The longest staging length a read of this handle has seen. A shorter
    /// file means the download started over and ends the read.
    max_seen: u64,
}

/// The streamed opens this mount waits on, keyed by handle id. Entries are
/// added when the request goes out and removed when the handle is released or
/// its story ended in a switch to `cache_path`.
#[derive(Default)]
pub struct StreamReads {
    opens: tokio::sync::Mutex<HashMap<String, StreamOpen>>,
}

impl StreamReads {
    pub fn new() -> Self {
        Self::default()
    }

    /// Declare `handle_id` as a streamed open, before the request goes out.
    pub async fn register(&self, handle_id: &str) {
        self.opens.lock().await.insert(
            handle_id.to_string(),
            StreamOpen { phase: Phase::Awaiting, max_seen: 0 },
        );
    }

    /// The phase of `handle_id`, or None when no such open is live.
    pub async fn phase(&self, handle_id: &str) -> Option<Phase> {
        self.opens.lock().await.get(handle_id).map(|o| o.phase.clone())
    }

    /// Record the staging length a read saw. False when the file is shorter
    /// than an earlier look, or when the open already failed: the download
    /// started over (or the story is over), the open is failed for good
    /// (`version_changed`) and no further byte may be served.
    pub async fn observe_length(&self, handle_id: &str, len: u64) -> bool {
        let mut opens = self.opens.lock().await;
        let Some(o) = opens.get_mut(handle_id) else { return false };
        if matches!(o.phase, Phase::Failed(_)) {
            return false;
        }
        if len < o.max_seen {
            o.phase = Phase::Failed("version_changed".to_string());
            return false;
        }
        o.max_seen = len;
        true
    }

    /// The handle is gone (FUSE release, or the open failed): forget it.
    pub async fn remove(&self, handle_id: &str) {
        self.opens.lock().await.remove(handle_id);
    }

    /// Feed one `hydration.subscribe` event line. Acts on `stream_ready`
    /// (latest wins), on the `completed` of a download, and on `lost`; every
    /// other line is for another consumer.
    pub async fn on_line(&self, line: &str) {
        let Ok(ev) = serde_json::from_str::<serde_json::Value>(line) else { return };
        match ev["event"].as_str() {
            Some("stream_ready") => {
                let (Some(handle_id), Some(staging_path)) =
                    (ev["handle_id"].as_str(), ev["staging_path"].as_str())
                else {
                    return;
                };
                let mut opens = self.opens.lock().await;
                if let Some(o) = opens
                    .get_mut(handle_id)
                    .filter(|o| matches!(o.phase, Phase::Awaiting | Phase::Ready { .. }))
                {
                    o.phase = Phase::Ready { staging_path: PathBuf::from(staging_path) };
                }
            }
            Some("completed") => {
                if ev["direction"].as_str() != Some("download") {
                    return;
                }
                let Some(handle_id) = ev["handle_id"].as_str() else { return };
                let mut opens = self.opens.lock().await;
                let Some(o) = opens.get_mut(handle_id) else { return };
                if !matches!(o.phase, Phase::Awaiting | Phase::Ready { .. }) {
                    return; // the first ending stands
                }
                if ev["ok"].as_bool() == Some(true) {
                    match ev["cache_path"].as_str() {
                        Some(cache_path) => {
                            o.phase = Phase::Done { cache_path: PathBuf::from(cache_path) }
                        }
                        None => o.phase = Phase::Failed("completed without cache_path".to_string()),
                    }
                } else {
                    let why = ev["error"].as_str().unwrap_or("unknown").to_string();
                    tracing::warn!(handle_id, error = %why, "streamed open_read failed; the bytes served from the staging file are untrusted");
                    o.phase = Phase::Failed(why);
                }
            }
            Some("lost") => self.on_gap().await,
            _ => {}
        }
    }

    /// The event stream dropped events (a `lost` line) or was re-established
    /// (gap): an open still waiting may have missed its outcome and ends, so
    /// no staging byte outlives the news about it. The cost of the strict
    /// rule: on a busy profile whose subscriber drops events, cold opens end
    /// that a daemon which kept every `completed` could have served whole —
    /// the engine only ever drops progress, never an outcome, so the rule
    /// trades that for never serving past an unknown ending.
    pub async fn on_gap(&self) {
        let mut opens = self.opens.lock().await;
        for (handle_id, o) in opens.iter_mut() {
            if matches!(o.phase, Phase::Awaiting | Phase::Ready { .. }) {
                tracing::warn!(handle_id, "event stream lost; ending the streamed open");
                o.phase = Phase::Failed("stream_lost".to_string());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn ready_open(registry: &StreamReads, handle_id: &str, staging: &str) {
        registry.register(handle_id).await;
        registry
            .on_line(&format!(
                r#"{{"event":"stream_ready","seq":1,"path":"/a","handle_id":"{handle_id}","staging_path":"{staging}","size":9}}"#
            ))
            .await;
    }

    // Invariant: a second `stream_ready` for the handle names the file to read
    // from then on (the engine sends it again when the first file changed
    // before a byte was readable) — the latest one wins.
    #[tokio::test]
    async fn a_second_stream_ready_names_the_file_to_read() {
        let registry = StreamReads::new();
        ready_open(&registry, "rh-1", "/tmp/staging-a").await;
        registry
            .on_line(r#"{"event":"stream_ready","seq":2,"path":"/a","handle_id":"rh-1","staging_path":"/tmp/staging-b","size":9}"#)
            .await;
        assert_eq!(
            registry.phase("rh-1").await,
            Some(Phase::Ready { staging_path: PathBuf::from("/tmp/staging-b") })
        );
    }

    // Invariant: only a `completed` of a download ends an open; an upload's,
    // and one for a handle this mount does not hold, change nothing.
    #[tokio::test]
    async fn only_a_download_completed_ends_an_open() {
        let registry = StreamReads::new();
        ready_open(&registry, "rh-1", "/tmp/staging-a").await;
        registry
            .on_line(r#"{"event":"completed","seq":3,"path":"/a","handle_id":"rh-1","direction":"upload","ok":true}"#)
            .await;
        registry
            .on_line(r#"{"event":"completed","seq":4,"path":"/other","handle_id":"rh-9","direction":"download","ok":true,"cache_path":"/cache/other"}"#)
            .await;
        assert_eq!(
            registry.phase("rh-1").await,
            Some(Phase::Ready { staging_path: PathBuf::from("/tmp/staging-a") })
        );
    }

    // Invariant: `completed ok:false` fails the open with the event's token,
    // and the ending stands — a later event does not resurrect it.
    #[tokio::test]
    async fn a_failed_completed_fails_the_open_for_good() {
        let registry = StreamReads::new();
        ready_open(&registry, "rh-1", "/tmp/staging-a").await;
        registry
            .on_line(r#"{"event":"completed","seq":3,"path":"/a","handle_id":"rh-1","direction":"download","ok":false,"error":"not_found"}"#)
            .await;
        registry
            .on_line(r#"{"event":"completed","seq":4,"path":"/a","handle_id":"rh-1","direction":"download","ok":true,"cache_path":"/cache/a"}"#)
            .await;
        assert_eq!(registry.phase("rh-1").await, Some(Phase::Failed("not_found".to_string())));
    }

    // Invariant: a `lost` line fails every open that has not completed, and
    // leaves a completed one alone.
    #[tokio::test]
    async fn a_lost_line_fails_pending_opens_like_a_gap() {
        let registry = StreamReads::new();
        ready_open(&registry, "rh-1", "/tmp/staging-a").await;
        registry.register("rh-2").await;
        registry
            .on_line(r#"{"event":"completed","seq":2,"path":"/z","handle_id":"rh-3","direction":"download","ok":true,"cache_path":"/cache/z"}"#)
            .await;
        // rh-3 was never registered here; the line above must not create it.
        registry.on_line(r#"{"event":"lost","since_last":3}"#).await;
        assert_eq!(registry.phase("rh-1").await, Some(Phase::Failed("stream_lost".to_string())));
        assert_eq!(registry.phase("rh-2").await, Some(Phase::Failed("stream_lost".to_string())));
        assert_eq!(registry.phase("rh-3").await, None);
        registry.on_gap().await;
        assert_eq!(
            registry.phase("rh-3").await,
            None,
            "a gap must not invent opens either"
        );
    }

    // Invariant: a staging file that shrinks below a length a read saw fails
    // the open (`version_changed`), whatever grows back later.
    #[tokio::test]
    async fn a_shrinking_staging_file_fails_the_open() {
        let registry = StreamReads::new();
        registry.register("rh-1").await;
        assert!(registry.observe_length("rh-1", 30).await);
        assert!(!registry.observe_length("rh-1", 10).await);
        assert_eq!(registry.phase("rh-1").await, Some(Phase::Failed("version_changed".to_string())));
        assert!(!registry.observe_length("rh-1", 50).await, "the failure stands");
    }

    // Invariant: a warm cache sends no `stream_ready`; the `completed` with
    // its `cache_path` alone completes the open from `Awaiting`.
    #[tokio::test]
    async fn a_warm_completed_completes_the_open_without_stream_ready() {
        let registry = StreamReads::new();
        registry.register("rh-1").await;
        registry
            .on_line(r#"{"event":"completed","seq":2,"path":"/a","handle_id":"rh-1","direction":"download","ok":true,"cache_path":"/cache/a","size":5}"#)
            .await;
        assert_eq!(
            registry.phase("rh-1").await,
            Some(Phase::Done { cache_path: PathBuf::from("/cache/a") })
        );
    }
}
