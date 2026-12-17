use crate::ipc::{IpcError, ListEntry};
use crate::reconnect::ReconnectingIpcClient;
use crate::path_map::{PathMap, ROOT_INODE};
use crate::read_lanes::ReadLanes;
use crate::quota::{statfs_blocks, Quota, QuotaCache, BLOCK_SIZE, DEFAULT_REFRESH_INTERVAL};
use crate::stream_reads::{Phase, StreamReads, STREAM_POLL};
use crate::subscribe::Invalidation;
use bytes::Bytes;
use fuse3::raw::prelude::*;
use fuse3::raw::Request;
use fuse3::{Errno, Result, Timestamp};
use futures_util::stream;
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::num::NonZeroU32;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

#[derive(Debug, Clone)]
struct CachedAttr {
    size: u64,
    mtime_ms: i64,
    /// The provider's modified time, set only while the entry is untouched
    /// locally (not hydrated, no pending upload, no write this session) or is
    /// a folder. Preferred over `mtime_ms` for stat.
    remote_mtime_ms: Option<i64>,
    is_folder: bool,
    #[allow(dead_code)] // used by Task 2 sub-step 5 (open) and Task 3 (write semantics)
    is_hydrated: bool,
    pending_upload: bool,
}

/// The reply to a `getxattr` size probe (`size == 0`): the `fuse_getxattr_out` struct, sent as the reply body.
/// `fuse3`'s `ReplyXAttr::Size` answers a `getxattr` probe with a positive `ERANGE` in the reply header, which the
/// kernel rejects (`EINVAL`) and `fuse3` treats as a fatal session error: the mount dies on the first probe.
/// (`listxattr` is not affected, its `Size` reply carries error 0.)
fn getxattr_size_reply(len: u32) -> ReplyXAttr {
    let mut out = [0u8; 8];
    out[..4].copy_from_slice(&len.to_ne_bytes());
    ReplyXAttr::Data(Bytes::copy_from_slice(&out))
}

/// The sync state of a file as the text of `user.xdg.comment`, which Dolphin's Comment column shows.
/// Folders carry none.
fn state_comment(a: &CachedAttr) -> Option<&'static [u8]> {
    if a.is_folder {
        None
    } else if a.pending_upload {
        Some(b"Waiting to upload")
    } else if a.is_hydrated {
        Some(b"Available offline")
    } else {
        Some(b"Cloud only")
    }
}

impl From<&ListEntry> for CachedAttr {
    fn from(e: &ListEntry) -> Self {
        CachedAttr {
            size: e.size,
            mtime_ms: e.mtime_ms,
            remote_mtime_ms: if e.folder || (!e.hydrated && !e.pending_upload) {
                e.remote_modified_ms
            } else {
                None
            },
            is_folder: e.folder,
            is_hydrated: e.hydrated,
            pending_upload: e.pending_upload,
        }
    }
}

struct OpenHandle {
    file: std::fs::File,
    handle_id: String,
    remote_path: String,
    cache_path: std::path::PathBuf,
    dirty: AtomicBool,
    /// A streamed cold read in flight: `file` is the staging file of the
    /// download (see [`StreamState`]). None for every other open.
    stream: Option<StreamState>,
}

/// Where the handle's file descriptor comes from while the download runs. The
/// latest `stream_ready` names the file to read; when it changes, the
/// descriptor is re-opened there before the next read.
struct StreamState {
    staged_from: std::path::PathBuf,
}

impl OpenHandle {
    /// Follow the rename of `old` (this file, or a folder it lies below) to
    /// `new`. The engine moves the cache file along, to the same relative
    /// path below the cache folder, and the upload at release must name the
    /// new remote path and the cache file where it is now. A cache path that
    /// does not mirror the remote path is left as it is.
    fn follow_rename(&mut self, old: &str, new: &str) {
        let rest = match self.remote_path.strip_prefix(old) {
            Some("") => "",
            Some(rest) if rest.starts_with('/') => rest,
            _ => return,
        };
        let new_remote = format!("{new}{rest}");
        let old_rel = self.remote_path.trim_start_matches('/');
        if let Some(base) = self.cache_path.to_str().and_then(|c| c.strip_suffix(old_rel)) {
            self.cache_path = PathBuf::from(format!("{base}{}", new_remote.trim_start_matches('/')));
        }
        self.remote_path = new_remote;
    }
}

/// Why a streamed open did not come to an answer.
enum StreamOpenFail {
    Errno(Errno),
    /// The engine answered the streamed request as something else (no
        /// `queued`): it may have been replaced by a build without the
    /// capability, and the caller re-probes once and falls back to the
    /// whole-file open_read.
    StreamRefused,
    }


/// Open flag: reads and writes of this open bypass the kernel's page cache and
/// its idea of the file size.
const FOPEN_DIRECT_IO: u32 = 1;

/// The part of the filesystem that change events drop (see `view_cache`). The
/// attribute cache is otherwise trusted until the parent is listed again, and
/// `lookup`/`getattr` never list a parent they have a cached entry for.
#[derive(Clone)]
pub struct ViewCache {
    paths: Arc<Mutex<PathMap>>,
    attrs: Arc<Mutex<HashMap<u64, CachedAttr>>>,
    open_handles: Arc<Mutex<HashMap<u64, OpenHandle>>>,
}

impl ViewCache {
    /// Drop the cached attributes the change describes; the next `lookup` or
    /// `getattr` of such an entry lists its parent again. The mapping from
    /// inode to path stays: the kernel and open handles hold inodes. An entry
    /// with unsent local writes keeps its attributes: the listing would
    /// report the cloud's size, not the one being written.
    pub async fn apply(&self, change: Invalidation) {
        let unsent: Vec<String> = self
            .open_handles
            .lock()
            .await
            .values()
            .filter(|h| h.dirty.load(Ordering::Acquire))
            .map(|h| h.remote_path.clone())
            .collect();
        let paths = self.paths.lock().await;
        let mut attrs = self.attrs.lock().await;
        let keep: HashSet<u64> = unsent.iter().filter_map(|p| paths.inode_for(p)).collect();
        match change {
            Invalidation::All => attrs.retain(|ino, _| keep.contains(ino)),
            Invalidation::Paths(roots) => {
                let roots: HashSet<String> = roots.into_iter().collect();
                for ino in paths.inodes_at_or_below(&roots) {
                    if !keep.contains(&ino) {
                        attrs.remove(&ino);
                    }
                }
            }
        }
    }
}

/// The unidrive FUSE filesystem.
pub struct UnidriveFs {
    pub(crate) ipc: Arc<Mutex<ReconnectingIpcClient>>,
    // Dedicated connections for read-only opens (none: they use `ipc`), so cold downloads run side by side.
    read_lanes: Arc<ReadLanes>,
    pub(crate) paths: Arc<Mutex<PathMap>>,
    attrs: Arc<Mutex<HashMap<u64, CachedAttr>>>,
    open_handles: Arc<Mutex<HashMap<u64, OpenHandle>>>,
    next_fh: Arc<AtomicU64>,
    next_handle_id: Arc<AtomicU64>,
    cache_root: Option<PathBuf>,
    // Account quota behind statfs; refreshed in the background, never awaited.
    quota: QuotaCache,
    // Remote paths already reported once as unrepresentable on the local FS.
    // `populate_from_list` skips such entries on every list; this set dedups
    // the diagnostic so a name that can't be a Linux path component is logged
    // once, not on every readdir/getattr cycle (the per-access-loop the
    // quarantine policy forbids).
    quarantine_warned: Arc<Mutex<HashSet<String>>>,
    // NFC remote path -> the raw (non-NFC) name the entry was created or
    // renamed to through this mount. Remote paths are keyed in NFC (the
    // engine's state.db does so), so without this two names that differ in
    // code points but are equal after NFC would resolve to one entry and the
    // second create would truncate the first. An entry's visible name is its
    // raw name here if present, else its NFC basename; lookup resolves only
    // on an exact visible-name match, and create/mkdir/rename onto a name
    // that is NFC-equal to an existing entry's visible name but differs in
    // code points fails EEXIST.
    //
    // Session scope: the map lives in memory only. After a remount an entry
    // created under a decomposed name is visible under its NFC name, which is
    // what the engine stores.
    raw_names: Arc<Mutex<HashMap<String, String>>>,
    // Streamed cold reads: the registry the `hydration.subscribe` pump feeds
    // and the read-only opens wait on (see [`StreamReads`]). `stream_cap`
    // caches whether the daemon offers `hydration.open_read_stream`; None
    // until the first read-only open asked.
    stream_reads: Arc<StreamReads>,
    stream_cap: Mutex<Option<bool>>,
}

impl UnidriveFs {
    pub fn new(ipc: Arc<Mutex<ReconnectingIpcClient>>) -> Self {
        Self {
            ipc,
            read_lanes: Arc::new(ReadLanes::new(Vec::new())),
            paths: Arc::new(Mutex::new(PathMap::new())),
            attrs: Arc::new(Mutex::new(HashMap::new())),
            open_handles: Arc::new(Mutex::new(HashMap::new())),
            next_fh: Arc::new(AtomicU64::new(1)),
            next_handle_id: Arc::new(AtomicU64::new(1)),
            cache_root: None,
            quota: QuotaCache::new(DEFAULT_REFRESH_INTERVAL),
            quarantine_warned: Arc::new(Mutex::new(HashSet::new())),
            raw_names: Arc::new(Mutex::new(HashMap::new())),
            stream_reads: Arc::new(StreamReads::new()),
            stream_cap: Mutex::new(None),
        }
    }

    /// The registry the `hydration.subscribe` pump feeds with the events of
    /// streamed cold reads (see [`StreamReads`]); `view_refresh::keep_view_fresh`
    /// consumes the pump.
    pub fn stream_reads(&self) -> Arc<StreamReads> {
        Arc::clone(&self.stream_reads)
    }

    /// The `daemon.status` capability that offers the streamed form of
    /// `open_read`.
    const STREAM_CAPABILITY: &str = "hydration.open_read_stream";

    /// Attempts a streamed open makes when its request connection drops before
    /// the queued reply came; each attempt carries its own handle id.
    const STREAM_OPEN_ATTEMPTS: usize = 3;

    /// Whether the daemon offers the streamed cold read. Asked once on the main
    /// connection and cached; a status that cannot be read is not cached — the
    /// next open asks again — and this open keeps the whole-file `open_read`.
    async fn stream_offered(&self) -> bool {
        let mut cached = self.stream_cap.lock().await;
        if let Some(offered) = *cached {
            return offered;
        }
        let status = { self.ipc.lock().await.daemon_status().await };
        match status {
            Ok(status) => {
                let offered = status["capabilities"]
                    .as_array()
                    .is_some_and(|caps| caps.iter().any(|c| c.as_str() == Some(Self::STREAM_CAPABILITY)));
                *cached = Some(offered);
                offered
            }
            Err(e) => {
                tracing::warn!(error=%e, "daemon.status failed; keeping the whole-file open_read");
                false
            }
        }
    }

    /// Serve read-only opens on these connections instead of the main one (see [`ReadLanes`]).
    pub fn with_read_lanes(mut self, lanes: ReadLanes) -> Self {
        self.read_lanes = Arc::new(lanes);
        self
    }

    /// The name the entry at NFC path `cp` is visible under in this session.
    async fn visible_name(&self, cp: &str) -> String {
        match self.raw_names.lock().await.get(cp) {
            Some(raw) => raw.clone(),
            None => basename(cp),
        }
    }

    /// Fail EEXIST when `name` would land on an existing entry at NFC path
    /// `cp` whose visible name has different code points. Names identical to
    /// the visible name pass without IPC. The kernel holds the parent
    /// directory lock across create/mkdir/rename, so the check and the
    /// following namespace verb are not raced by a sibling create.
    async fn refuse_nfc_collision(&self, parent_path: &str, cp: &str, name: &str) -> Result<()> {
        let visible = self.visible_name(cp).await;
        if visible == name {
            return Ok(());
        }
        let cached = {
            let ino = self.paths.lock().await.inode_for(cp);
            match ino {
                Some(ino) => self.attrs.lock().await.contains_key(&ino),
                None => false,
            }
        };
        let exists = cached
            || self
                .populate_from_list(parent_path)
                .await
                .map_err(ipc_error_to_errno)?
                .iter()
                .any(|(_, e)| e.path == cp);
        if !exists {
            return Ok(());
        }
        let (requested_cps, existing_cps) = differing_code_points(name, &visible);
        let parent = if parent_path.is_empty() { "/" } else { parent_path };
        tracing::warn!(
            parent = %parent,
            requested = %name,
            existing = %visible,
            "refusing name: equal after NFC to an existing entry with different code points ({requested_cps} vs {existing_cps})"
        );
        Err(Errno::from(libc::EEXIST))
    }

    /// Remember `name` as the visible name of NFC path `cp` when it is not
    /// already NFC; forget any previous raw name otherwise.
    async fn record_raw_name(&self, cp: &str, name: &str) {
        let mut raw = self.raw_names.lock().await;
        if is_nfc_name(name) {
            raw.remove(cp);
        } else {
            raw.insert(cp.to_string(), name.to_string());
        }
    }

    /// Forget the raw name of `cp` and, for a directory, of everything below it.
    async fn forget_raw_names(&self, cp: &str) {
        let prefix = format!("{cp}/");
        self.raw_names
            .lock()
            .await
            .retain(|k, _| k != cp && !k.starts_with(&prefix));
    }

    /// Move the raw names of `old` and everything below it to `new`.
    async fn rename_raw_names(&self, old: &str, new: &str) {
        let prefix = format!("{old}/");
        let mut raw = self.raw_names.lock().await;
        let moved: Vec<(String, String)> = raw
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(k, v)| (format!("{new}/{}", &k[prefix.len()..]), v.clone()))
            .collect();
        raw.retain(|k, _| k != old && !k.starts_with(&prefix));
        raw.extend(moved);
    }

    pub fn with_cache_root(mut self, root: PathBuf) -> Self {
        self.cache_root = Some(root);
        self
    }

    /// A handle for dropping cached attributes when the daemon reports changes.
    pub fn view_cache(&self) -> ViewCache {
        ViewCache {
            paths: Arc::clone(&self.paths),
            attrs: Arc::clone(&self.attrs),
            open_handles: Arc::clone(&self.open_handles),
        }
    }

    /// Time between quota refreshes (default 60 s).
    pub fn with_quota_refresh_interval(mut self, interval: Duration) -> Self {
        self.quota = QuotaCache::new(interval);
        self
    }

    /// Start a background quota refresh when one is due. Returns at once:
    /// `statfs` never waits on IPC. A failed or quota-less reply keeps the
    /// last known value.
    fn refresh_quota_if_due(&self) {
        if !self.quota.begin_refresh() {
            return;
        }
        let quota = self.quota.clone();
        let ipc = Arc::clone(&self.ipc);
        tokio::spawn(async move {
            let fetched = match ipc.lock().await.daemon_status().await {
                Ok(reply) => Quota::from_status(&reply),
                Err(e) => {
                    tracing::debug!(error=%e, "statfs: quota refresh failed, keeping the last value");
                    None
                }
            };
            quota.finish_refresh(fetched);
        });
    }

    fn parent_prefix(child: &str) -> String {
        match child.rfind('/') {
            None => String::new(),
            Some(0) => String::new(), // "/foo" -> "" (root)
            Some(idx) => child[..idx].to_string(),
        }
    }

    /// Inode to use for the `..` entry of the directory at `dir_inode`
    /// (whose remote path is `dir_path`). For root, `..` points back at root
    /// (POSIX convention). For non-root, it points at the actual parent inode
    /// rather than re-using the directory's own inode. The parent path is
    /// interned if not already known — `""` interns to `ROOT_INODE`, so this
    /// always yields a valid inode.
    async fn dotdot_inode(&self, dir_inode: u64, dir_path: &str) -> u64 {
        if dir_inode == ROOT_INODE {
            return ROOT_INODE;
        }
        let parent_path = Self::parent_prefix(dir_path);
        self.paths.lock().await.intern(&parent_path)
    }

    async fn populate_from_list(
        &self,
        parent_prefix: &str,
    ) -> std::result::Result<Vec<(u64, ListEntry)>, IpcError> {
        let entries = {
            let mut ipc = self.ipc.lock().await;
            ipc.list(parent_prefix).await?
        };
        // Drop entries whose name can't be a Linux path component (issue #60):
        // skip them so readdir/lookup/getattr all agree they don't exist, and
        // log each offending path once so it isn't silent or re-logged every
        // list. Collected outside the paths/attrs lock so the warn-set lock
        // ordering stays independent.
        let mut representable = Vec::with_capacity(entries.len());
        {
            let mut warned = self.quarantine_warned.lock().await;
            for e in entries {
                if is_representable_component(&basename(&e.path)) {
                    representable.push(e);
                } else if warned.insert(e.path.clone()) {
                    tracing::warn!(
                        path = %e.path,
                        "skipping cloud entry: name is not representable as a local path component"
                    );
                }
            }
        }
        let mut out = Vec::with_capacity(representable.len());
        {
            let mut paths = self.paths.lock().await;
            let mut attrs = self.attrs.lock().await;
            for e in representable {
                let ino = paths.intern(&e.path);
                attrs.insert(ino, CachedAttr::from(&e));
                out.push((ino, e));
            }
        }
        Ok(out)
    }

    async fn get_or_fetch_attr(&self, inode: u64) -> Result<CachedAttr> {
        if inode == ROOT_INODE {
            // Root is always a directory; size/mtime not load-bearing for stat.
            return Ok(CachedAttr {
                size: 0,
                mtime_ms: 0,
                remote_mtime_ms: None,
                is_folder: true,
                is_hydrated: false,
                pending_upload: false,
            });
        }
        // Fast path: cache hit.
        if let Some(a) = self.attrs.lock().await.get(&inode).cloned() {
            return Ok(a);
        }
        // Slow path: someone is statting an inode we don't have cached.
        // Find its parent path and list it to repopulate.
        let path = {
            let paths = self.paths.lock().await;
            paths.path_for(inode).map(|s| s.to_string())
        };
        let path = path.ok_or_else(|| Errno::from(libc::ENOENT))?;
        let parent = Self::parent_prefix(&path);
        self.populate_from_list(&parent)
            .await
            .map_err(ipc_error_to_errno)?;
        self.attrs
            .lock()
            .await
            .get(&inode)
            .cloned()
            .ok_or_else(|| Errno::from(libc::ENOENT))
    }

    /// The streamed cold open of a read-only handle (`open_read` with
    /// `"async":true,"stream":true`, offered only when `daemon.status` lists
    /// `hydration.open_read_stream`): the request answers `queued` at once, the
    /// download runs on the daemon, and a `stream_ready` event names the
    /// staging file this open is answered from. Nothing here holds the handle
    /// map while it waits, so other opens, reads and releases run on; the wait
    /// ends the same way the read of the handle later ends (see
    /// `read_streamed`), through the registry or the handle's `completed`.
    ///
    /// Each attempt sends its own handle id (`<handle_id>-<n>`): the engine
    /// correlates the events by it, and when the request connection drops it
    /// ends that attempt's read with `completed ok:false cancelled` under the
    /// id of the dropped attempt (`AsyncOpenReads::connectionClosed`) — a
    /// retried attempt with a fresh id cannot inherit that ending, and the
    /// engine's own copy of the dropped attempt is gone with its connection.
    /// The handle keeps the id of the attempt that answered: `close_handle` and
    /// `hydration.cancel` must name it.
    async fn open_stream(&self, inode: u64, handle_id: String, path: String) -> std::result::Result<ReplyOpen, StreamOpenFail> {
        let mut attempt = 0;
        let attempt_id = loop {
            attempt += 1;
            let attempt_id = format!("{handle_id}-{attempt}");
            self.stream_reads.register(&attempt_id).await;
            let queued = if self.read_lanes.is_empty() {
                self.ipc.lock().await.open_read_stream(&attempt_id, &path).await
            } else {
                self.read_lanes.open_read_stream(&attempt_id, &path).await
            };
            match queued {
                Ok(()) => break attempt_id,
                Err(e) => {
                    self.stream_reads.remove(&attempt_id).await;
                    tracing::warn!(error=%e, path=%path, handle_id=%attempt_id, "streamed open_read failed");
                    let retry = matches!(e, IpcError::Io(_) | IpcError::Timeout(_)) && attempt < Self::STREAM_OPEN_ATTEMPTS;
                    if !retry {
                        return match e {
                            IpcError::Malformed(_) => Err(StreamOpenFail::StreamRefused),
                            e => Err(StreamOpenFail::Errno(ipc_error_to_errno(e))),
                        };
                    }
                }
            }
        };
        loop {
            match self.stream_reads.phase(&attempt_id).await {
                Some(Phase::Awaiting) => tokio::time::sleep(STREAM_POLL).await,
                Some(Phase::Ready { staging_path }) => {
                    return self.open_staged(inode, attempt_id, path, staging_path).await.map_err(StreamOpenFail::Errno)
                }
                // A read the cache serves: no `stream_ready` ever comes, the
                // outcome names the file.
                Some(Phase::Done { cache_path }) => {
                    self.stream_reads.remove(&attempt_id).await;
                    return self
                        .open_completed_cache(inode, attempt_id, path, cache_path)
                        .await
                        .map_err(StreamOpenFail::Errno);
                }
                Some(Phase::Failed(token)) => {
                    self.stream_reads.remove(&attempt_id).await;
                    tracing::warn!(path=%path, handle_id=%attempt_id, error=%token, "streamed open_read failed");
                    return Err(StreamOpenFail::Errno(ipc_error_to_errno(IpcError::ServerError(token))));
                }
                None => return Err(StreamOpenFail::Errno(Errno::from(libc::EIO))),
            }
        }
    }

    /// The staging file is there: open the handle on it. The engine can replace
    /// the file between the event and this open (the download started over
    /// before a byte was readable), so a failed open follows the latest
    /// `stream_ready`, and a `completed` or failure that arrived meanwhile
    /// answers from it instead.
    async fn open_staged(
        &self,
        inode: u64,
        handle_id: String,
        path: String,
        staging_path: PathBuf,
    ) -> Result<ReplyOpen> {
        let mut staged = staging_path;
        for _ in 0..8 {
            match std::fs::File::open(&staged) {
                Ok(file) => {
                    let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                    self.open_handles.lock().await.insert(
                        fh,
                        OpenHandle {
                            file,
                            handle_id,
                            remote_path: path,
                            cache_path: staged.clone(),
                            dirty: AtomicBool::new(false),
                            stream: Some(StreamState { staged_from: staged }),
                        },
                    );
                    // The cached attr keeps the listed size: the kernel must
                    // keep asking past the staged prefix — that is what makes a
                    // read wait for the download instead of stopping at it. The
                    // copy is not hydrated yet, so the attr is left as listed.
                    return Ok(ReplyOpen { fh, flags: FOPEN_DIRECT_IO });
                }
                Err(e) => {
                    tracing::debug!(?e, staging_path=%staged.display(), handle_id=%handle_id, "streamed open: staging file unreadable, following the latest event");
                    match self.stream_reads.phase(&handle_id).await {
                        Some(Phase::Ready { staging_path }) => staged = staging_path,
                        Some(Phase::Done { cache_path }) => {
                            self.stream_reads.remove(&handle_id).await;
                            return self
                                .open_completed_cache(inode, handle_id, path, cache_path)
                                .await;
                        }
                        Some(Phase::Failed(token)) => {
                            self.stream_reads.remove(&handle_id).await;
                            tracing::warn!(path=%path, handle_id=%handle_id, error=%token, "streamed open_read failed");
                            return Err(ipc_error_to_errno(IpcError::ServerError(token)));
                        }
                        _ => {
                            self.stream_reads.remove(&handle_id).await;
                            return Err(Errno::from(libc::EIO));
                        }
                    }
                    tokio::time::sleep(STREAM_POLL).await;
                }
            }
        }
        tracing::warn!(staging_path=%staged.display(), handle_id=%handle_id, "streamed open: the staging file never opened");
        self.stream_reads.remove(&handle_id).await;
        Err(Errno::from(libc::EIO))
    }

    /// The handle's `completed ok:true` (with or without a staged prefix before
    /// it): answer the open from `cache_path`, as the whole-file open does.
    async fn open_completed_cache(
        &self,
        inode: u64,
        handle_id: String,
        path: String,
        cache_path: PathBuf,
    ) -> Result<ReplyOpen> {
        let file = std::fs::File::open(&cache_path).map_err(|e| {
            tracing::warn!(?e, cache_path=%cache_path.display(), "open(cache_path) failed");
            Errno::from(libc::EIO)
        })?;
        let mut size_was_stale = false;
        if let Some((meta, a)) = file.metadata().ok().zip(self.attrs.lock().await.get_mut(&inode)) {
            size_was_stale = a.size != meta.len();
            a.size = meta.len();
            a.is_hydrated = true;
            a.remote_mtime_ms = None;
        }
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.open_handles.lock().await.insert(
            fh,
            OpenHandle {
                file,
                handle_id,
                remote_path: path,
                cache_path,
                dirty: AtomicBool::new(false),
                stream: None,
            },
        );
        Ok(ReplyOpen { fh, flags: if size_was_stale { FOPEN_DIRECT_IO } else { 0 } })
    }

    /// Read of a streamed handle (see `open_stream`): serve
    /// `[offset, offset + size)` from the staging file named by the latest
    /// `stream_ready`, but only below the file's current length — a read beyond
    /// it waits while the download writes, so the kernel's read blocks on
    /// bytes, never on the whole file. A staging file that shrinks below a
    /// length a read saw ends the handle (`version_changed`). On the
    /// `completed ok:false` of the download, as on a lost event stream, nothing
    /// more is served from the staging file: the read fails with EIO. On
    /// `ok:true` the handle switches to `cache_path` and reads as any other.
    /// Each step takes the handle lock fresh, so a release that lands while the
    /// read waits for bytes ends it with EBADF instead of serving a closed
    /// file.
    async fn read_streamed(&self, inode: u64, fh: u64, offset: u64, size: u32) -> Result<ReplyData> {
        enum Step {
            Data(Vec<u8>),
            Wait,
            Fail(String),
            Switched,
        }
        loop {
            let step = {
                let mut handles = self.open_handles.lock().await;
                let Some(h) = handles.get_mut(&fh) else {
                    return Err(Errno::from(libc::EBADF));
                };
                match self.stream_reads.phase(&h.handle_id).await {
                    Some(Phase::Ready { staging_path }) => {
                        // A later `stream_ready` names the file to read now; the
                        // descriptor follows it before the next look.
                        let mut reopen_failed: Option<String> = None;
                        if h.stream.as_ref().is_some_and(|s| s.staged_from != staging_path) {
                            match std::fs::File::open(&staging_path) {
                                Ok(f) => {
                                    h.file = f;
                                    if let Some(s) = h.stream.as_mut() {
                                        s.staged_from = staging_path;
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(?e, staging_path=%staging_path.display(), handle_id=%h.handle_id, "streamed read: the named staging file is unreadable");
                                    reopen_failed = Some("staging file unreadable".to_string());
                                }
                            }
                        }
                        if let Some(why) = reopen_failed {
                            Step::Fail(why)
                        } else {
                            let len = match h.file.metadata() {
                                Ok(meta) => meta.len(),
                                // The file may sit between two events; a read that
                                // saw bytes treats the loss as a shrink.
                                Err(_) => 0,
                            };
                            if !self.stream_reads.observe_length(&h.handle_id, len).await {
                                Step::Fail("version_changed".to_string())
                            } else if offset >= len {
                                Step::Wait
                            } else {
                                let avail = (len - offset).min(size as u64) as usize;
                                let mut buf = vec![0u8; avail];
                                match h.file.read_at(&mut buf, offset) {
                                    Ok(n) => {
                                        buf.truncate(n);
                                        Step::Data(buf)
                                    }
                                    Err(_) => Step::Fail("staging read failed".to_string()),
                                }
                            }
                        }
                    }
                    Some(Phase::Failed(token)) => {
                        tracing::warn!(handle_id=%h.handle_id, error=%token, "streamed read: nothing more is served from the staging file");
                        Step::Fail(token)
                    }
                    Some(Phase::Done { cache_path }) => {
                        match std::fs::File::open(&cache_path) {
                            Ok(f) => {
                                h.file = f;
                                h.cache_path = cache_path;
                                h.stream = None;
                                self.stream_reads.remove(&h.handle_id).await;
                                // The download's checks passed: this copy is the
                                // file now, and the attrs say so.
                                if let Some((meta, a)) =
                                    h.file.metadata().ok().zip(self.attrs.lock().await.get_mut(&inode))
                                {
                                    a.size = meta.len();
                                    a.is_hydrated = true;
                                    a.remote_mtime_ms = None;
                                }
                                Step::Switched
                            }
                            Err(e) => {
                                tracing::warn!(?e, cache_path=%cache_path.display(), handle_id=%h.handle_id, "streamed read: cache_path unreadable after completed");
                                Step::Fail("cache_path unreadable".to_string())
                            }
                        }
                    }
                    other => {
                        tracing::warn!(handle_id=%h.handle_id, ?other, "streamed read: the open has no live story left");
                        Step::Fail("streamed open is gone".to_string())
                    }
                }
            };
            match step {
                Step::Data(buf) => return Ok(ReplyData { data: Bytes::from(buf) }),
                Step::Wait => tokio::time::sleep(STREAM_POLL).await,
                Step::Fail(_token) => return Err(Errno::from(libc::EIO)),
                Step::Switched => {
                    let handles = self.open_handles.lock().await;
                    let h = handles.get(&fh).ok_or_else(|| Errno::from(libc::EBADF))?;
                    let mut buf = vec![0u8; size as usize];
                    // SAFETY: pread is safe; std::os::unix::fs::FileExt::read_at maps to it.
                    let n = h
                        .file
                        .read_at(&mut buf, offset)
                        .map_err(|_| Errno::from(libc::EIO))?;
                    buf.truncate(n);
                    return Ok(ReplyData { data: Bytes::from(buf) });
                }
            }
        }
    }

}

fn basename(path: &str) -> String {
    match path.rfind('/') {
        None => path.to_string(),
        Some(idx) => path[idx + 1..].to_string(),
    }
}

/// Linux `NAME_MAX` — the maximum length, in bytes, of a single path component
/// on the filesystems the mount exposes (ext4/xfs/btrfs all use 255).
const NAME_MAX: usize = 255;

/// True when `name` can be a single Linux path component, i.e. the kernel can
/// hand it back as a `readdir` entry and resolve it via `lookup`.
///
/// A cloud entry whose decrypted/normalized name fails this cannot be
/// materialised on the local FS as-is; the mount skips it (quarantine policy,
/// issue #60) rather than erroring per-access or looping. Rejected:
/// - empty (no nameless entries),
/// - `.` / `..` (would alias the synthetic dir entries),
/// - contains `/` (the path separator — never a single component) or NUL
///   (cannot cross the C-string kernel boundary),
/// - longer than `NAME_MAX` bytes.
fn is_representable_component(name: &str) -> bool {
    if name.is_empty() || name == "." || name == ".." {
        return false;
    }
    if name.contains('/') || name.contains('\0') {
        return false;
    }
    if name.len() > NAME_MAX {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    // Invariant: a plain ASCII or unicode name that fits NAME_MAX is
    // representable. ext4 is permissive — leading dots, all-dots-of-length->2,
    // and combining-mark unicode are all legal Linux components.
    #[test]
    fn representable_accepts_normal_and_unicode_names() {
        assert!(is_representable_component("file.txt"));
        assert!(is_representable_component("...."), "all-dots (>2) is legal on ext4");
        assert!(is_representable_component(".hidden"));
        assert!(is_representable_component("naïve—😀"));
        // Exactly NAME_MAX bytes is the boundary and must be accepted.
        assert!(is_representable_component(&"a".repeat(NAME_MAX)));
    }

    // Invariant: empty / `.` / `..` are rejected — they would alias the
    // synthetic `.`/`..` dir entries or be nameless.
    #[test]
    fn representable_rejects_empty_and_dot_aliases() {
        assert!(!is_representable_component(""));
        assert!(!is_representable_component("."));
        assert!(!is_representable_component(".."));
    }

    // Invariant: a `/` (path separator) or NUL (C-string terminator) in a
    // single component is unrepresentable — these can't cross the kernel
    // boundary as one `readdir` name.
    #[test]
    fn representable_rejects_slash_and_nul() {
        assert!(!is_representable_component("a/b"));
        assert!(!is_representable_component("a\0b"));
    }

    // Invariant: a component longer than NAME_MAX bytes is rejected; NAME_MAX+1
    // is the first rejected length (NAME_MAX itself is accepted above).
    #[test]
    fn representable_rejects_over_name_max() {
        assert!(!is_representable_component(&"a".repeat(NAME_MAX + 1)));
    }

    #[test]
    fn child_path_normalizes_name_to_nfc() {
        // NFD: 'o' + combining diaeresis U+0308  (ö)
        // NFC: U+00F6 (ö)
        let nfd: String = ['o', '\u{0308}'].iter().collect();
        let nfc: String = ['\u{00F6}'].iter().collect();
        assert_ne!(nfd, nfc, "test sanity: NFD and NFC must differ");

        let cp = child_path("/parent", &nfd);
        assert_eq!(cp, format!("/parent/{nfc}"), "NFD name must be normalized to NFC");

        // Already-NFC name must produce the same result.
        let cp2 = child_path("/parent", &nfc);
        assert_eq!(cp2, format!("/parent/{nfc}"), "NFC name must be unchanged");
    }

    // Invariant: the refusal WARN names exactly the code points that differ,
    // so an operator can tell U+00E9 from U+0065 U+0301 in a log line.
    #[test]
    fn differing_code_points_names_only_the_differing_run() {
        let (a, b) = differing_code_points("caf\u{00E9}.txt", "cafe\u{0301}.txt");
        assert_eq!(a, "U+00E9");
        assert_eq!(b, "U+0065 U+0301");
        let (a, b) = differing_code_points("\u{212A}.txt", "K.txt");
        assert_eq!((a.as_str(), b.as_str()), ("U+212A", "U+004B"));
    }

    #[test]
    fn is_nfc_name_distinguishes_composed_from_decomposed() {
        assert!(is_nfc_name("caf\u{00E9}.txt"));
        assert!(!is_nfc_name("cafe\u{0301}.txt"));
        assert!(!is_nfc_name("\u{212A}"));
        assert!(is_nfc_name("\u{03C2}"));
    }

    // fuse3 hands the errno to the kernel negated.
    fn errno_value(e: Errno) -> i32 {
        -i32::from(e)
    }

    fn errno_of(token: &str) -> i32 {
        errno_value(ipc_error_to_errno(IpcError::ServerError(token.to_string())))
    }

    // Invariant: the engine's stable error tokens reach userland as the errno
    // that says what happened, not as a bare EIO.
    #[test]
    fn engine_error_tokens_map_to_their_errno() {
        assert_eq!(errno_of("not_found"), libc::ENOENT);
        assert_eq!(errno_of("unknown_path"), libc::ENOENT);
        assert_eq!(errno_of("read_only"), libc::EROFS);
        assert_eq!(errno_of("outside_scope"), libc::EACCES);
        assert_eq!(errno_of("invalid_path"), libc::EINVAL);
        assert_eq!(errno_of("paused"), libc::EAGAIN);
        assert_eq!(errno_value(ipc_error_to_errno(IpcError::Busy)), libc::EBUSY);
    }

    // Invariant (gkrost/unidrive-cli#40): a listed row the engine cannot resolve
    // is told apart from a gone file (ENOENT) and from the catch-all EIO, with
    // or without its reason.
    #[test]
    fn unresolvable_row_maps_to_enodata() {
        assert_eq!(errno_of("unresolvable_row: a folder is at the path"), libc::ENODATA);
        assert_eq!(errno_of("unresolvable_row"), libc::ENODATA);
        assert_eq!(errno_of("unresolvable_rows"), libc::EIO, "only the token itself");
    }

    // Invariant: a token the mount does not know, and the ones that carry a
    // reason after ": ", stay EIO (the download failed; nothing finer is known).
    #[test]
    fn other_server_errors_stay_eio() {
        assert_eq!(errno_of("content_refused: SHA-256 mismatch"), libc::EIO);
        assert_eq!(errno_of("remote_incomplete: got 1 of 2 bytes"), libc::EIO);
        assert_eq!(errno_of("something_new"), libc::EIO);
    }

    // Invariant: the namespace mapping keeps its own errnos and defers the
    // tokens that are not its own to the shared mapping.
    #[test]
    fn namespace_errors_use_the_shared_mapping_for_the_new_tokens() {
        let ns = |t: &str| errno_value(namespace_err_to_errno(IpcError::ServerError(t.to_string())));
        assert_eq!(ns("parent_not_found"), libc::ENOENT);
        assert_eq!(ns("not_empty"), libc::ENOTEMPTY);
        assert_eq!(ns("read_only"), libc::EROFS);
        assert_eq!(ns("outside_scope"), libc::EACCES);
        assert_eq!(ns("invalid_path"), libc::EINVAL);
    }

    fn handle(remote: &str, cache: &str) -> OpenHandle {
        OpenHandle {
            file: std::fs::File::open("/dev/null").unwrap(),
            handle_id: "wh-1".to_string(),
            remote_path: remote.to_string(),
            cache_path: PathBuf::from(cache),
            dirty: AtomicBool::new(false),
            stream: None,
        }
    }

    #[test]
    fn open_handle_follows_the_rename_of_its_file_and_of_a_folder_above_it() {
        let mut h = handle("/d/a.txt", "/cache/p/d/a.txt");
        h.follow_rename("/d/a.txt", "/d/b.txt");
        assert_eq!((h.remote_path.as_str(), h.cache_path.to_str()), ("/d/b.txt", Some("/cache/p/d/b.txt")));

        let mut h = handle("/d/sub/a.txt", "/cache/p/d/sub/a.txt");
        h.follow_rename("/d", "/e");
        assert_eq!((h.remote_path.as_str(), h.cache_path.to_str()), ("/e/sub/a.txt", Some("/cache/p/e/sub/a.txt")));
    }

    #[test]
    fn open_handle_elsewhere_is_left_alone_by_a_rename() {
        let mut h = handle("/dd/a.txt", "/cache/p/dd/a.txt");
        h.follow_rename("/d", "/e");
        assert_eq!((h.remote_path.as_str(), h.cache_path.to_str()), ("/dd/a.txt", Some("/cache/p/dd/a.txt")));
    }

    #[test]
    fn open_handle_with_a_cache_path_that_does_not_mirror_keeps_it() {
        let mut h = handle("/d/a.txt", "/cache/p/some-other-layout");
        h.follow_rename("/d", "/e");
        assert_eq!(h.remote_path, "/e/a.txt");
        assert_eq!(h.cache_path.to_str(), Some("/cache/p/some-other-layout"));
    }

    #[test]
    fn child_path_ascii_stays_unchanged() {
        assert_eq!(child_path("", "hello"), "/hello");
        assert_eq!(child_path("/a", "b"), "/a/b");
    }

    // Invariant: the `..` entry of a directory must resolve to the PARENT
    // directory's inode, not to the directory's own inode. `dotdot_inode`
    // composes the root short-circuit with `parent_prefix` + `PathMap::intern`;
    // this test pins that composition so a regression to the "point at self"
    // cheat is caught. If this test is removed or loosened, `..` can silently
    // regress to the own-inode value and `cd ..` breaks for tools that trust it.
    fn dotdot_inode_for(paths: &mut PathMap, dir_inode: u64, dir_path: &str) -> u64 {
        if dir_inode == ROOT_INODE {
            return ROOT_INODE;
        }
        paths.intern(&UnidriveFs::parent_prefix(dir_path))
    }

    #[test]
    fn dotdot_of_root_points_at_root() {
        let mut paths = PathMap::new();
        assert_eq!(dotdot_inode_for(&mut paths, ROOT_INODE, ""), ROOT_INODE);
    }

    #[test]
    fn dotdot_of_top_level_dir_points_at_root() {
        let mut paths = PathMap::new();
        let top = paths.intern("/folder");
        let dotdot = dotdot_inode_for(&mut paths, top, "/folder");
        assert_eq!(dotdot, ROOT_INODE, "'..' of a top-level dir must be root, not the dir itself");
        assert_ne!(dotdot, top, "'..' must not point at the directory's own inode");
    }

    #[test]
    fn dotdot_of_nested_dir_points_at_parent_dir() {
        let mut paths = PathMap::new();
        let parent = paths.intern("/a");
        let child = paths.intern("/a/b");
        let dotdot = dotdot_inode_for(&mut paths, child, "/a/b");
        assert_eq!(dotdot, parent, "'..' of /a/b must resolve to /a's inode");
        assert_ne!(dotdot, child, "'..' must not point at the directory's own inode");
    }
}

fn child_path(parent: &str, name: &str) -> String {
    // Normalize `name` to NFC (Unicode Normalization Form C) so an
    // NFC↔NFD mismatch (common with macOS-origin decomposed names)
    // resolves the existing entry in state.db (JVM stores NFC).
    // The `parent` is always NFC — it comes from PathMap which was
    // populated from JVM IPC responses.
    let name: String = unicode_normalization::UnicodeNormalization::nfc(name.chars()).collect();
    if parent.is_empty() {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

fn is_nfc_name(name: &str) -> bool {
    unicode_normalization::UnicodeNormalization::nfc(name.chars()).eq(name.chars())
}

/// The code points where `a` and `b` differ, after stripping their common
/// prefix and suffix, each rendered as `U+XXXX` separated by spaces.
fn differing_code_points(a: &str, b: &str) -> (String, String) {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let prefix = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
    let suffix = a[prefix..]
        .iter()
        .rev()
        .zip(b[prefix..].iter().rev())
        .take_while(|(x, y)| x == y)
        .count();
    let render = |s: &[char]| {
        s.iter()
            .map(|c| format!("U+{:04X}", *c as u32))
            .collect::<Vec<_>>()
            .join(" ")
    };
    (
        render(&a[prefix..a.len() - suffix]),
        render(&b[prefix..b.len() - suffix]),
    )
}

fn ipc_error_to_errno(e: IpcError) -> Errno {
    match e {
        IpcError::Io(_) | IpcError::Timeout(_) => Errno::from(libc::EIO),
        IpcError::Busy => Errno::from(libc::EBUSY),
        // `not_found` is the JVM's stable typed token for a genuinely-gone item
        // (a read still 404 after the download re-resolve), `unknown_path` for
        // one that is not in the view (any more). Both mean ENOENT wherever
        // they surface.
        IpcError::ServerError(ref msg) if msg == "not_found" || msg == "unknown_path" => {
            Errno::from(libc::ENOENT)
        }
        // gkrost/unidrive-cli#40: the row lists, but the engine cannot resolve it
        // to a cloud item (`unresolvable_row: <reason>`): the entry exists and
        // its data cannot be fetched, which is neither "no such file" nor the
        // catch-all I/O error. `unidrive refresh` heals it; `unidrive doctor`
        // names it.
        IpcError::ServerError(ref msg) if is_unresolvable_row(msg) => Errno::from(libc::ENODATA),
        // The trash and view folders are read-only.
        IpcError::ServerError(ref msg) if msg == "read_only" => Errno::from(libc::EROFS),
        // A write outside the profile's sync_path set is refused, not lost.
        IpcError::ServerError(ref msg) if msg == "outside_scope" => Errno::from(libc::EACCES),
        // A path (or new name) the engine does not accept.
        IpcError::ServerError(ref msg) if msg == "invalid_path" => Errno::from(libc::EINVAL),
        // A download refused while the daemon is paused; lifting the pause
        // makes the same request work, so it is "try again", not a failure.
        IpcError::ServerError(ref msg) if msg == "paused" => Errno::from(libc::EAGAIN),
        // All other server errors stay EIO.
        IpcError::Malformed(_) | IpcError::ServerError(_) | IpcError::Unknown { .. } => {
            Errno::from(libc::EIO)
        }
    }
}

/// The engine's `unresolvable_row` token, alone or with its reason after ": "
/// (gkrost/unidrive-cli#40). A longer word that only starts the same is not it.
fn is_unresolvable_row(msg: &str) -> bool {
    msg == UNRESOLVABLE_ROW || msg.strip_prefix(UNRESOLVABLE_ROW).is_some_and(|rest| rest.starts_with(": "))
}

const UNRESOLVABLE_ROW: &str = "unresolvable_row";

fn namespace_err_to_errno(e: IpcError) -> Errno {
    match e {
        IpcError::ServerError(ref msg) if msg == "parent_not_found" => Errno::from(libc::ENOENT),
        IpcError::ServerError(ref msg) if msg == "unknown_path" => Errno::from(libc::ENOENT),
        IpcError::ServerError(ref msg) if msg == "path_is_folder" => Errno::from(libc::EISDIR),
        IpcError::ServerError(ref msg) if msg == "path_is_file" => Errno::from(libc::ENOTDIR),
        IpcError::ServerError(ref msg) if msg == "not_empty" => Errno::from(libc::ENOTEMPTY),
        IpcError::ServerError(ref msg) if msg == "path_exists" => Errno::from(libc::EEXIST),
        IpcError::ServerError(ref msg) if msg == "old_path_not_found" => Errno::from(libc::ENOENT),
        IpcError::ServerError(ref msg) if msg == "new_parent_not_found" => Errno::from(libc::ENOENT),
        IpcError::ServerError(ref msg) if msg == "new_path_exists" => Errno::from(libc::EEXIST),
        other => ipc_error_to_errno(other),
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn file_attr_from_cached(ino: u64, c: &CachedAttr) -> FileAttr {
    let ms = c.remote_mtime_ms.unwrap_or(c.mtime_ms);
    let secs = ms.div_euclid(1000);
    let nsec = (ms.rem_euclid(1000) * 1_000_000) as u32;
    let ts = Timestamp::new(secs, nsec);
    let kind = if c.is_folder {
        FileType::Directory
    } else {
        FileType::RegularFile
    };
    // perm: 0o755 for dirs, 0o644 for files. Matches the user-owned model
    // (uid is current user); group/other read-only.
    let perm = if c.is_folder { 0o755 } else { 0o644 };
    FileAttr {
        ino,
        size: c.size,
        blocks: c.size.div_ceil(512),
        atime: ts,
        mtime: ts,
        ctime: ts,
        kind,
        perm,
        // nlink is always 2 for directories (not the true subdirectory
        // count). This is a leaf-directory optimisation: tracking subdir
        // count would need an IPC round-trip per getattr or a warm cache.
        // `find -noleaf` works around the overcount; all other uses of
        // nlink (stat, ls -l) are unaffected by the value as long as it's ≥2.
        nlink: if c.is_folder { 2 } else { 1 },
        // SAFETY: getuid/getgid are pure FFI shims, always safe.
        uid: unsafe { libc::getuid() },
        gid: unsafe { libc::getgid() },
        rdev: 0,
        blksize: 4096,
    }
}

impl Filesystem for UnidriveFs {
    async fn init(&self, _req: Request) -> Result<ReplyInit> {
        self.refresh_quota_if_due();
        Ok(ReplyInit::new(
            NonZeroU32::new(1 << 20).expect("non-zero"),
        ))
    }

    async fn destroy(&self, _req: Request) {}

    async fn lookup(
        &self,
        _req: Request,
        parent: u64,
        name: &OsStr,
    ) -> Result<ReplyEntry> {
        let name = name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;

        // Resolve parent prefix string.
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };
        let cp = child_path(&parent_path, name);
        // A name NFC-equal to an entry but with different code points is a
        // different name: never resolve it to that entry (see `raw_names`).
        if self.visible_name(&cp).await != name {
            return Err(Errno::from(libc::ENOENT));
        }

        let cached = self.paths.lock().await.inode_for(&cp);

        if let Some(ino) = cached {
            let a = self.attrs.lock().await.get(&ino).cloned();
            if let Some(a) = a {
                return Ok(ReplyEntry {
                    ttl: Duration::from_secs(1),
                    attr: file_attr_from_cached(ino, &a),
                    generation: 0,
                });
            }
        }

        // Cold path: list parent and find child.
        let listed = self
            .populate_from_list(&parent_path)
            .await
            .map_err(ipc_error_to_errno)?;
        for (ino, e) in &listed {
            if e.path == cp {
                let a = CachedAttr::from(e);
                return Ok(ReplyEntry {
                    ttl: Duration::from_secs(1),
                    attr: file_attr_from_cached(*ino, &a),
                    generation: 0,
                });
            }
        }
        Err(Errno::from(libc::ENOENT))
    }

    async fn getattr(
        &self,
        _req: Request,
        inode: u64,
        _fh: Option<u64>,
        _flags: u32,
    ) -> Result<ReplyAttr> {
        let a = self.get_or_fetch_attr(inode).await?;
        Ok(ReplyAttr {
            ttl: Duration::from_secs(1),
            attr: file_attr_from_cached(inode, &a),
        })
    }

    async fn opendir(
        &self,
        _req: Request,
        _inode: u64,
        _flags: u32,
    ) -> Result<ReplyOpen> {
        Ok(ReplyOpen { fh: 0, flags: 0 })
    }

    async fn open(&self, _req: Request, inode: u64, flags: u32) -> Result<ReplyOpen> {
        // Resolve inode -> remote path.
        let path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };
        if path.is_empty() {
            // Can't open the root as a file.
            return Err(Errno::from(libc::EISDIR));
        }

        // Decide read-only vs write-capable. The kernel may pass O_RDONLY,
        // O_WRONLY, or O_RDWR in the access-mode bits (O_ACCMODE). The JVM
        // treats handle_id as opaque; we use distinct prefixes purely as a
        // debugging aid.
        //
        // For O_TRUNC write-opens: call open_write_begin (prepares an empty
        // cache without downloading the existing content). The handle starts
        // dirty=true so a zero-write release still commits the empty file.
        // The handle_id is passed to open_write_begin so the JVM registers a
        // live open-set entry; release fires the symmetric close_handle.
        //
        // For all other write-opens: call open_read so the JVM materialises
        // the cache file before we write into it.
        let acc = (flags as i32) & libc::O_ACCMODE;
        let writable = acc == libc::O_WRONLY || acc == libc::O_RDWR;
        let truncating = writable && (flags as i32) & libc::O_TRUNC != 0;
        let handle_id = if writable {
            format!("wh-{}", self.next_handle_id.fetch_add(1, Ordering::Relaxed))
        } else {
            format!("rh-{}", self.next_handle_id.fetch_add(1, Ordering::Relaxed))
        };

        let cache_path = if truncating {
            // Pass handle_id so the JVM registers a live open-set entry for this
            // O_TRUNC open.  release() will call close_handle(handle_id) for
            // symmetric cleanup — the handle_id is already in the OpenHandle.
            self.ipc.lock().await.open_write_begin(&path, Some(&handle_id)).await
                .map_err(namespace_err_to_errno)?
                .cache_path
        } else {
            if !writable && self.stream_offered().await {
                // The streamed cold read: the request answers `queued` at once, the
                // download runs on the daemon, and the open is answered from the
                // staging file a `stream_ready` event names (see `open_stream`).
                match self.open_stream(inode, handle_id.clone(), path.clone()).await {
                    Ok(reply) => return Ok(reply),
                    Err(StreamOpenFail::Errno(e)) => return Err(e),
                    Err(StreamOpenFail::StreamRefused) => {
                        // The reply was not `queued`: the daemon may have been
                        // replaced by a build without the capability. Re-probe
                        // once; still offered, the malformed reply is the failure.
                        *self.stream_cap.lock().await = None;
                        if self.stream_offered().await {
                            return Err(Errno::from(libc::EIO));
                        }
                        tracing::warn!(path=%path, "daemon no longer offers the stream capability; the whole-file open_read takes over");
                    }
                }
            }
            // open_read drives the JVM-side hydrate-on-cache-miss download. A
            // failure here (expired auth, 404, network) returns an IpcError that
            // ipc_error_to_errno otherwise collapses to a bare EIO with no
            // breadcrumb — the original read-path EIO had no log line at all.
            // Log the actual variant/message before mapping so the EIO is
            // diagnosable and the JVM-side vs co-daemon-side split is obvious.
            let reply = if writable || self.read_lanes.is_empty() {
                self.ipc.lock().await.open_read(&handle_id, &path).await
            } else {
                self.read_lanes.open_read(&handle_id, &path).await
            }
                .map_err(|e| {
                    if matches!(e, IpcError::ServerError(ref msg) if is_unresolvable_row(msg)) {
                        tracing::warn!(error=%e, path=%path, handle_id=%handle_id,
                            "open_read failed: the file is listed but the engine cannot resolve it in the cloud; run `unidrive refresh` (`unidrive doctor` lists such files)");
                    } else {
                        tracing::warn!(error=%e, path=%path, handle_id=%handle_id, "open_read failed");
                    }
                    ipc_error_to_errno(e)
                })?;
            reply.cache_path
        };

        // O_TRUNC discarded the old content, but open_write_begin does not touch
        // the cached attr, which still holds the pre-truncate remote size. Reset
        // it to 0 here so the write() handler's size = size.max(new_end) grows
        // from the truncated baseline rather than the stale one — otherwise
        // overwriting a 1 MiB file with a 5-byte copy keeps reporting 1 MiB to
        // stat/size-based reads until the next readdir. Mirrors the setattr
        // truncate-to-zero path, which also zeroes the cached size.
        // For the non-truncating path: open_read just hydrated the file, so the
        // cached attr must reflect that for the synthetic hydration xattr.
        if truncating {
            let mut attrs = self.attrs.lock().await;
            if let Some(a) = attrs.get_mut(&inode) {
                a.size = 0;
                a.mtime_ms = now_ms();
                a.remote_mtime_ms = None;
            }
        } else {
            let mut attrs = self.attrs.lock().await;
            if let Some(a) = attrs.get_mut(&inode) {
                a.is_hydrated = true;
                a.remote_mtime_ms = None;
            }
        }

        // Open the cache file at the path the JVM returned.
        let file = if writable {
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&cache_path)
        } else {
            std::fs::File::open(&cache_path)
        }
        .map_err(|e| {
            tracing::warn!(?e, cache_path=%cache_path.display(), "open(cache_path) failed");
            Errno::from(libc::EIO)
        })?;

        // The cache file is the content the reads will see, whatever size the
        // cached attr was listed with (the open_read reply carries no size). A
        // remote change the listing has not caught up with would otherwise
        // keep the old size, and the kernel clips reads to it, until the
        // parent is listed again.
        let mut size_was_stale = false;
        if !truncating {
            if let Ok(meta) = file.metadata() {
                if let Some(a) = self.attrs.lock().await.get_mut(&inode) {
                    size_was_stale = a.size != meta.len();
                    a.size = meta.len();
                }
            }
        }

        // O_TRUNC opens start dirty=true: the file is empty from the moment
        // open_write_begin returned, so even a zero-write close must commit.
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.open_handles.lock().await.insert(
            fh,
            OpenHandle {
                file,
                handle_id,
                remote_path: path,
                cache_path,
                dirty: AtomicBool::new(truncating),
                stream: None,
            },
        );
        Ok(ReplyOpen { fh, flags: if size_was_stale { FOPEN_DIRECT_IO } else { 0 } })
    }

    async fn read(
        &self,
        _req: Request,
        inode: u64,
        fh: u64,
        offset: u64,
        size: u32,
    ) -> Result<ReplyData> {
        {
            let handles = self.open_handles.lock().await;
            let h = handles.get(&fh).ok_or_else(|| Errno::from(libc::EBADF))?;
            if h.stream.is_none() {
                let mut buf = vec![0u8; size as usize];
                // SAFETY: pread is safe; std::os::unix::fs::FileExt::read_at maps to it.
                let n = h
                    .file
                    .read_at(&mut buf, offset)
                    .map_err(|_| Errno::from(libc::EIO))?;
                buf.truncate(n);
                return Ok(ReplyData {
                    data: Bytes::from(buf),
                });
            }
        }
        self.read_streamed(inode, fh, offset, size).await
    }

    async fn write(
        &self,
        _req: Request,
        inode: u64,
        fh: u64,
        offset: u64,
        data: &[u8],
        _write_flags: u32,
        _flags: u32,
    ) -> Result<ReplyWrite> {
        let n = {
            let handles = self.open_handles.lock().await;
            let h = handles.get(&fh).ok_or_else(|| Errno::from(libc::EBADF))?;
            // SAFETY: write_at maps to pwrite; safe.
            let n = h
                .file
                .write_at(data, offset)
                .map_err(|_| Errno::from(libc::EIO))?;
            h.dirty.store(true, Ordering::Relaxed);
            n
        };
        // Grow the cached attr so a stat/read of this path BEFORE the next readdir
        // reflects the bytes just written. get_or_fetch_attr's fast path trusts the
        // cached attr indefinitely, and a freshly-created file is cached at size 0
        // (create_internal) — without this bump, a write-then-read in the same
        // session (e.g. `cp` followed by a stat in mc) reads back an empty file
        // until something lists the parent directory.
        let new_end = offset + n as u64;
        if let Some(a) = self.attrs.lock().await.get_mut(&inode) {
            a.size = a.size.max(new_end);
            a.mtime_ms = now_ms();
            a.remote_mtime_ms = None;
        }
        Ok(ReplyWrite { written: n as u32 })
    }

    async fn fsync(
        &self,
        _req: Request,
        _inode: u64,
        fh: u64,
        datasync: bool,
    ) -> Result<()> {
        // fsync flushes the cache FD, then — if the handle is dirty —
        // synchronously commits the bytes to the cloud and AWAITS the
        // result. An app that explicitly fsync()s is asking for a durability
        // guarantee; flushing the local FD alone gives it none, since the
        // cloud upload otherwise only fires at RELEASE. Unlike RELEASE
        // (where close(2) has already returned and the kernel ignores the
        // error code), fsync CAN return an errno to userland, so an upload
        // failure surfaces as a failed fsync rather than vanishing.
        //
        // Clone the handle's identity out from under the open_handles lock
        // before the IPC await — mirrors RELEASE, which never holds the map
        // lock across an ipc round-trip.
        // CLAIM the dirty bit with swap(false) BEFORE the upload, not a
        // load-then-clear-after. A write() racing this fsync (concurrent
        // threads sharing the fd, or multiple in-flight FUSE ops on the same
        // handle) sets dirty=true; if we cleared dirty *after* the await we'd
        // clobber that, and RELEASE would skip the later bytes — fsync would
        // have ack'd durability for data that never reaches the cloud. By
        // swapping to false up front, any racing write re-sets dirty=true
        // after our swap, so RELEASE still re-commits its bytes. We never
        // clear dirty again on the success path.
        let (handle_id, remote_path, cache_path, was_dirty) = {
            let handles = self.open_handles.lock().await;
            let h = handles.get(&fh).ok_or_else(|| Errno::from(libc::EBADF))?;
            if datasync {
                h.file.sync_data().map_err(|_| Errno::from(libc::EIO))?;
            } else {
                h.file.sync_all().map_err(|_| Errno::from(libc::EIO))?;
            }
            (
                h.handle_id.clone(),
                h.remote_path.clone(),
                h.cache_path.clone(),
                h.dirty.swap(false, Ordering::AcqRel),
            )
        };
        if !was_dirty {
            return Ok(());
        }
        let cache_path_str = cache_path.to_string_lossy();
        let upload = {
            let mut ipc = self.ipc.lock().await;
            ipc.open_write(&handle_id, &remote_path, &cache_path_str)
                .await
        };
        if let Err(e) = upload {
            // Upload failed: restore the dirty bit so RELEASE retries the
            // commit. store(true) is idempotent against a concurrent write
            // that already re-set it. Re-fetch under the lock — the fh may
            // have been released during the await (then there's nothing to
            // retry and the error still surfaces to the failed fsync).
            if let Some(h) = self.open_handles.lock().await.get(&fh) {
                h.dirty.store(true, Ordering::Release);
            }
            return Err(ipc_error_to_errno(e));
        }
        // Success: do NOT touch dirty. If a write raced the upload it set
        // dirty=true after our swap, and RELEASE must re-commit those bytes.
        Ok(())
    }

    async fn release(
        &self,
        _req: Request,
        _inode: u64,
        fh: u64,
        _flags: u32,
        _lock_owner: u64,
        _flush: bool,
    ) -> Result<()> {
        // Drop the cache-file FD, then fire (if dirty) open_write to the JVM,
        // then close_handle. Every JVM-registered open (open_read, create, and
        // now O_TRUNC open_write_begin with handle_id) must be matched by a
        // close_handle. For the no-fh setattr/bare-truncate path,
        // open_write_begin is called without a handle_id (no open-set entry),
        // but that path never reaches here (there is no FUSE fh to release).
        // A dirty-release must fire open_write FIRST so the JVM sees the upload
        // trigger before it learns the handle has been released.
        let removed = self.open_handles.lock().await.remove(&fh);
        let Some(h) = removed else {
            // RELEASE for an unknown fh — treat as no-op rather than error;
            // the kernel doesn't read the error code anyway (per fuse3 docs).
            return Ok(());
        };
        let was_dirty = h.dirty.load(Ordering::Relaxed);
        // Drop the FD before issuing IPC — the JVM may want to read the
        // cache file itself to upload.
        drop(h.file);
        if was_dirty {
            let cache_path_str = h.cache_path.to_string_lossy();
            if let Err(e) = {
                let mut ipc = self.ipc.lock().await;
                ipc.open_write(&h.handle_id, &h.remote_path, &cache_path_str).await
            } {
                tracing::warn!(
                    ?e,
                    handle_id=%h.handle_id,
                    path=%h.remote_path,
                    "open_write IPC failed on dirty release"
                );
            }
        }
        // The streamed open leaves the registry with its handle: its story is
        // over for this mount. A read still in flight is cancelled by its own
        // handle id — the engine completes only that waiter and the shared
        // download runs on while another reader of the path still waits for it
        // (`SharedDownloads::cancel`); the download stops when the last waiter
        // goes away the same way.
        if h.stream.is_some() {
            let in_flight = matches!(
                self.stream_reads.phase(&h.handle_id).await,
                Some(Phase::Awaiting) | Some(Phase::Ready { .. })
            );
            self.stream_reads.remove(&h.handle_id).await;
            if in_flight {
                let mut ipc = self.ipc.lock().await;
                if let Err(e) = ipc.cancel_read(&h.remote_path, &h.handle_id).await {
                    tracing::warn!(?e, handle_id=%h.handle_id, path=%h.remote_path, "hydration.cancel failed on release");
                }
            }
        }
        // close_handle errors are logged but not surfaced — the user's
        // close(2) has already happened.
        if let Err(e) = {
            let mut ipc = self.ipc.lock().await;
            ipc.close_handle(&h.handle_id).await
        } {
            tracing::warn!(?e, handle_id=%h.handle_id, "close_handle IPC failed");
        }
        Ok(())
    }

    async fn readdir<'a>(
        &'a self,
        _req: Request,
        parent: u64,
        _fh: u64,
        offset: i64,
    ) -> Result<ReplyDirectory<impl futures_util::stream::Stream<Item = Result<DirectoryEntry>> + Send + 'a>>
    {
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };

        let listed = self
            .populate_from_list(&parent_path)
            .await
            .map_err(ipc_error_to_errno)?;

        let dotdot = self.dotdot_inode(parent, &parent_path).await;

        // Build the entry list: "." (self), ".." (parent), then real entries.
        // offsets are 1-indexed and point to the _next_ entry (per fuse3 docs).
        let mut all: Vec<DirectoryEntry> = Vec::with_capacity(listed.len() + 2);
        all.push(DirectoryEntry {
            inode: parent,
            kind: FileType::Directory,
            name: ".".into(),
            offset: 1,
        });
        all.push(DirectoryEntry {
            inode: dotdot, // ".." points at the parent dir's inode (root for
            // the root dir itself, the actual grandparent for non-root).
            kind: FileType::Directory,
            name: "..".into(),
            offset: 2,
        });
        let raw_names = self.raw_names.lock().await.clone();
        for (i, (ino, e)) in listed.iter().enumerate() {
            let kind = if e.folder {
                FileType::Directory
            } else {
                FileType::RegularFile
            };
            all.push(DirectoryEntry {
                inode: *ino,
                kind,
                name: raw_names
                    .get(&e.path)
                    .cloned()
                    .unwrap_or_else(|| basename(&e.path))
                    .into(),
                offset: (i as i64) + 3,
            });
        }

        let skip = offset.max(0) as usize;
        let drained: Vec<Result<DirectoryEntry>> =
            all.into_iter().skip(skip).map(Ok).collect();
        Ok(ReplyDirectory {
            entries: stream::iter(drained),
        })
    }

    async fn readdirplus<'a>(
        &'a self,
        _req: Request,
        parent: u64,
        _fh: u64,
        offset: u64,
        _lock_owner: u64,
    ) -> Result<ReplyDirectoryPlus<impl futures_util::stream::Stream<Item = Result<DirectoryEntryPlus>> + Send + 'a>>
    {
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };

        let listed = self
            .populate_from_list(&parent_path)
            .await
            .map_err(ipc_error_to_errno)?;

        let parent_attr = self.get_or_fetch_attr(parent).await?;
        let parent_file_attr = file_attr_from_cached(parent, &parent_attr);

        // ".." points at the actual parent dir's inode (root for the root dir
        // itself). The attr is advisory and both ends are directories, so we
        // reuse the dir's folder attrs but stamp the correct dotdot inode —
        // avoiding an extra IPC and any ENOENT-propagation on the grandparent.
        let dotdot = self.dotdot_inode(parent, &parent_path).await;
        let dotdot_file_attr = file_attr_from_cached(dotdot, &parent_attr);

        let mut all: Vec<DirectoryEntryPlus> = Vec::with_capacity(listed.len() + 2);
        all.push(DirectoryEntryPlus {
            inode: parent,
            generation: 0,
            kind: FileType::Directory,
            name: ".".into(),
            offset: 1,
            attr: parent_file_attr,
            entry_ttl: Duration::from_secs(1),
            attr_ttl: Duration::from_secs(1),
        });
        all.push(DirectoryEntryPlus {
            inode: dotdot,
            generation: 0,
            kind: FileType::Directory,
            name: "..".into(),
            offset: 2,
            attr: dotdot_file_attr,
            entry_ttl: Duration::from_secs(1),
            attr_ttl: Duration::from_secs(1),
        });
        let raw_names = self.raw_names.lock().await.clone();
        for (i, (ino, e)) in listed.iter().enumerate() {
            let attr = file_attr_from_cached(*ino, &CachedAttr::from(e));
            let kind = if e.folder {
                FileType::Directory
            } else {
                FileType::RegularFile
            };
            all.push(DirectoryEntryPlus {
                inode: *ino,
                generation: 0,
                kind,
                name: raw_names
                    .get(&e.path)
                    .cloned()
                    .unwrap_or_else(|| basename(&e.path))
                    .into(),
                offset: (i as i64) + 3,
                attr,
                entry_ttl: Duration::from_secs(1),
                attr_ttl: Duration::from_secs(1),
            });
        }

        let skip = offset as usize;
        let drained: Vec<Result<DirectoryEntryPlus>> =
            all.into_iter().skip(skip).map(Ok).collect();
        Ok(ReplyDirectoryPlus {
            entries: stream::iter(drained),
        })
    }

    async fn mkdir(
        &self,
        _req: Request,
        parent_inode: u64,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
    ) -> Result<ReplyEntry> {
        let name = name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent_inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };
        let cp = child_path(&parent_path, name);
        self.refuse_nfc_collision(&parent_path, &cp, name).await?;
        {
            let mut ipc = self.ipc.lock().await;
            ipc.mkdir(&cp).await.map_err(namespace_err_to_errno)?;
        }
        let new_ino = {
            let mut paths = self.paths.lock().await;
            paths.intern(&cp)
        };
        self.record_raw_name(&cp, name).await;
        let mtime_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let cached = CachedAttr {
            size: 0,
            mtime_ms,
            remote_mtime_ms: None,
            is_folder: true,
            is_hydrated: false,
            pending_upload: false,
        };
        let attr = file_attr_from_cached(new_ino, &cached);
        self.attrs.lock().await.insert(new_ino, cached);
        Ok(ReplyEntry { ttl: Duration::from_secs(1), attr, generation: 0 })
    }

    async fn unlink(
        &self,
        _req: Request,
        parent_inode: u64,
        name: &OsStr,
    ) -> Result<()> {
        let name = name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent_inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };
        let cp = child_path(&parent_path, name);
        {
            let mut ipc = self.ipc.lock().await;
            ipc.unlink(&cp).await.map_err(namespace_err_to_errno)?;
        }
        // Drop the path-map entry AND the attrs cache entry for the
        // deleted path. Without the path-map drop, mkdir/rm churn in a
        // long-lived mount grows PathMap monotonically.
        let ino = {
            let mut paths = self.paths.lock().await;
            paths.forget(&cp)
        };
        self.forget_raw_names(&cp).await;
        if let Some(inode) = ino {
            self.attrs.lock().await.remove(&inode);
        }
        // Best-effort: NotFound is the expected case for never-hydrated
        // paths and must not surface; any other I/O error is logged but
        // does not fail the unlink (cloud copy and state.db row are
        // already gone, per spec §4 R5 / NG4).
        if let Some(root) = &self.cache_root {
            let rel = cp.trim_start_matches('/');
            let cache_path = root.join(rel);
            if let Err(e) = std::fs::remove_file(&cache_path) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(?e, ?cache_path, "cache file eviction failed on unlink");
                }
            }
        }
        Ok(())
    }

    async fn rmdir(
        &self,
        _req: Request,
        parent_inode: u64,
        name: &OsStr,
    ) -> Result<()> {
        let name = name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent_inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };
        let cp = child_path(&parent_path, name);
        {
            let mut ipc = self.ipc.lock().await;
            ipc.rmdir(&cp).await.map_err(namespace_err_to_errno)?;
        }
        let ino = {
            let mut paths = self.paths.lock().await;
            paths.forget(&cp)
        };
        self.forget_raw_names(&cp).await;
        if let Some(inode) = ino {
            self.attrs.lock().await.remove(&inode);
        }
        // Best-effort cache eviction; see unlink for the rationale. Folders
        // may contain hydrated children, so remove_dir_all not remove_file.
        if let Some(root) = &self.cache_root {
            let rel = cp.trim_start_matches('/');
            let cache_path = root.join(rel);
            if let Err(e) = std::fs::remove_dir_all(&cache_path) {
                if e.kind() != std::io::ErrorKind::NotFound {
                    tracing::warn!(?e, ?cache_path, "cache dir eviction failed on rmdir");
                }
            }
        }
        Ok(())
    }

    async fn create(
        &self,
        _req: Request,
        parent_inode: u64,
        name: &OsStr,
        _mode: u32,
        _flags: u32,
    ) -> Result<ReplyCreated> {
        let (fh, attr, new_ino) = self.create_internal(parent_inode, name).await?;
        let _ = new_ino;
        Ok(ReplyCreated {
            ttl: Duration::from_secs(1),
            attr,
            generation: 0,
            fh,
            flags: 0,
        })
    }

    async fn mknod(
        &self,
        _req: Request,
        parent_inode: u64,
        name: &OsStr,
        mode: u32,
        _rdev: u32,
    ) -> Result<ReplyEntry> {
        // mknod is the legacy fallback some kernels still emit for O_CREAT
        // on pre-FUSE-7.23 filesystems. We're a cloud filesystem, so we only
        // honour regular files; character/block/fifo/socket nodes are EPERM.
        // S_IFMT extracts the file-type bits; S_IFREG is the regular-file
        // marker. Per POSIX, mode==0 (no type bits set) is implementation-
        // defined — treat it as a regular-file request to match how Linux's
        // sys_mknodat handles bare 0644 modes.
        let typ = (mode as libc::mode_t) & libc::S_IFMT;
        if typ != 0 && typ != libc::S_IFREG {
            return Err(Errno::from(libc::EPERM));
        }
        let (fh, attr, _new_ino) = self.create_internal(parent_inode, name).await?;
        // mknod doesn't return a file handle; release the synthetic one we
        // allocated so we don't leak an open_handles entry. The kernel will
        // call open() separately when the caller actually wants to write.
        let removed = self.open_handles.lock().await.remove(&fh);
        if let Some(h) = removed {
            // Drop the cache FD and fire the upload-on-RELEASE path so the
            // empty file ends up on the cloud — the kernel won't follow up
            // with a release for this fh since we never handed it back.
            let cache_path_str = h.cache_path.to_string_lossy().to_string();
            drop(h.file);
            if let Err(e) = {
                let mut ipc = self.ipc.lock().await;
                ipc.open_write(&h.handle_id, &h.remote_path, &cache_path_str).await
            } {
                tracing::warn!(
                    ?e,
                    handle_id=%h.handle_id,
                    path=%h.remote_path,
                    "open_write IPC failed on mknod-synthetic release"
                );
            }
            if let Err(e) = {
                let mut ipc = self.ipc.lock().await;
                ipc.close_handle(&h.handle_id).await
            } {
                tracing::warn!(?e, handle_id=%h.handle_id, "close_handle IPC failed on mknod");
            }
        }
        Ok(ReplyEntry { ttl: Duration::from_secs(1), attr, generation: 0 })
    }

    async fn setattr(
        &self,
        _req: Request,
        inode: u64,
        fh: Option<u64>,
        set_attr: SetAttr,
    ) -> Result<ReplyAttr> {
        let path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };

        // ----------------------------------------------------------------
        // Handle size truncation (highest priority; mode/uid/gid are
        // no-ops and are handled later).
        // ----------------------------------------------------------------
        if let Some(new_size) = set_attr.size {
            if new_size == 0 {
                // ---- truncate to zero ----
                // For a live open handle: truncate its already-materialised
                // cache file and mark dirty (commit deferred to release/fsync).
                // For a bare truncate (no fh): call open_write_begin so the
                // JVM materialises an empty cache file, then commit
                // synchronously (mirrors fsync's dirty-claim discipline).
                let cache_path = if let Some(fh_val) = fh {
                    // fh path — use the existing cache file.
                    let handles = self.open_handles.lock().await;
                    if let Some(h) = handles.get(&fh_val) {
                        // Truncate to 0 BEFORE marking dirty so a failed
                        // truncate never contaminates the dirty-commit path.
                        h.file
                            .set_len(0)
                            .map_err(|_| Errno::from(libc::EIO))?;
                        h.dirty.store(true, Ordering::Release);
                        None // no synchronous commit needed
                    } else {
                        return Err(Errno::from(libc::EBADF));
                    }
                } else {
                    // Bare truncate — JVM materialises an empty cache file via
                    // open_write_begin (prepareEmptyCache uses TRUNCATE_EXISTING).
                    // No handle_id: this is a one-shot operation; the JVM must NOT
                    // register an open-set entry (there is no release to close it).
                    let reply = {
                        let mut ipc = self.ipc.lock().await;
                        ipc.open_write_begin(&path, None).await
                    }
                    .map_err(namespace_err_to_errno)?;
                    Some(reply.cache_path)
                };

                // Synchronous commit for the no-fh path.
                if let Some(cp) = cache_path {
                    let cache_path_str = cp.to_string_lossy();
                    // Allocate a synthetic handle_id; the JVM's openForWrite
                    // registers it in openSets[connectionId][handleId].  We must
                    // call close_handle after open_write — whether or not it
                    // succeeded — to release that entry (mirrors the size=N path's
                    // "always close" pattern).  Note: open_write_begin above was
                    // called with None (no handle_id), so it registers nothing and
                    // needs no close.  Only this open_write call registers a handle.
                    let handle_id = format!(
                        "trunc0-{}",
                        self.next_handle_id.fetch_add(1, Ordering::Relaxed)
                    );
                    let upload = {
                        let mut ipc = self.ipc.lock().await;
                        ipc.open_write(&handle_id, &path, &cache_path_str)
                            .await
                    };
                    // Always release the JVM open-set entry — even if open_write
                    // failed — to avoid leaking the handle registered by open_write.
                    {
                        let mut ipc = self.ipc.lock().await;
                        let _ = ipc.close_handle(&handle_id).await;
                    }
                    upload.map_err(ipc_error_to_errno)?;
                }

                // Update attrs cache.
                let mut attrs = self.attrs.lock().await;
                if let Some(a) = attrs.get_mut(&inode) {
                    a.size = 0;
                    a.mtime_ms = now_ms();
                    a.remote_mtime_ms = None;
                }
            } else {
                // ---- truncate to N > 0 ----
                // For a live open handle: set_len on the existing cache file.
                // For a bare truncate: download via open_read first.
                if let Some(fh_val) = fh {
                    let handles = self.open_handles.lock().await;
                    if let Some(h) = handles.get(&fh_val) {
                        // set_len BEFORE dirty mark — failure must not commit.
                        h.file
                            .set_len(new_size)
                            .map_err(|_| Errno::from(libc::EIO))?;
                        h.dirty.store(true, Ordering::Release);
                    } else {
                        return Err(Errno::from(libc::EBADF));
                    }
                } else {
                    // Bare truncate — download first.
                    let handle_id = format!(
                        "truncN-{}",
                        self.next_handle_id.fetch_add(1, Ordering::Relaxed)
                    );
                    let reply = {
                        let mut ipc = self.ipc.lock().await;
                        ipc.open_read(&handle_id, &path).await
                    }
                    .map_err(ipc_error_to_errno)?;

                    // Open the cache file for writing, then set_len.
                    // IMPORTANT: set_len BEFORE any dirty-mark or open_write.
                    // On failure: close_handle to avoid leaking the JVM-side
                    // open-set entry, then return EIO without committing.
                    let open_result = std::fs::OpenOptions::new()
                        .write(true)
                        .open(&reply.cache_path);
                    let file = match open_result {
                        Ok(f) => f,
                        Err(e) => {
                            tracing::warn!(?e, cache_path=%reply.cache_path.display(),
                                "setattr: open(cache_path) failed for truncate-to-N");
                            // Release the JVM open-set entry; ignore errors
                            // (we're already on the failure path).
                            let _ = {
                                let mut ipc = self.ipc.lock().await;
                                ipc.close_handle(&handle_id).await
                            };
                            return Err(Errno::from(libc::EIO));
                        }
                    };
                    if let Err(e) = file.set_len(new_size) {
                        tracing::warn!(?e, new_size, "setattr: set_len failed");
                        let _ = {
                            let mut ipc = self.ipc.lock().await;
                            ipc.close_handle(&handle_id).await
                        };
                        return Err(Errno::from(libc::EIO));
                    }
                    // set_len succeeded: commit synchronously.
                    drop(file);
                    let cache_path_str = reply.cache_path.to_string_lossy();
                    let upload = {
                        let mut ipc = self.ipc.lock().await;
                        ipc.open_write(&handle_id, &path, &cache_path_str).await
                    };
                    // Always release the JVM open-set entry — even if open_write
                    // failed — to avoid leaking the handle registered by open_read.
                    {
                        let mut ipc = self.ipc.lock().await;
                        let _ = ipc.close_handle(&handle_id).await;
                    }
                    upload.map_err(ipc_error_to_errno)?;
                }

                // Update attrs cache. The open_read above hydrated the file.
                let mut attrs = self.attrs.lock().await;
                if let Some(a) = attrs.get_mut(&inode) {
                    a.size = new_size;
                    a.mtime_ms = now_ms();
                    a.is_hydrated = true;
                    a.remote_mtime_ms = None;
                }
            }
        }

        // ----------------------------------------------------------------
        // mode / uid / gid — cloud has no POSIX mode; accept as no-op.
        // ----------------------------------------------------------------
        // (Nothing to do; we simply don't return an error.)

        // ----------------------------------------------------------------
        // atime / mtime — best-effort.
        // `filetime` is not a dependency; skip silently.
        // To add support: add filetime = "0.2" to Cargo.toml and use
        // filetime::set_file_times(cache_path, atime, mtime).
        // ----------------------------------------------------------------

        // ----------------------------------------------------------------
        // Return refreshed attrs.
        // ----------------------------------------------------------------
        let a = self.get_or_fetch_attr(inode).await?;
        Ok(ReplyAttr {
            ttl: Duration::from_secs(1),
            attr: file_attr_from_cached(inode, &a),
        })
    }

    async fn statfs(&self, _req: Request, _inode: u64) -> Result<ReplyStatFs> {
        // Answers from the cached account quota; a refresh runs in the
        // background. Without a known quota: the fixed fallback volume.
        self.refresh_quota_if_due();
        let (blocks, bfree) = statfs_blocks(self.quota.current());
        Ok(ReplyStatFs {
            blocks,
            bfree,
            bavail: bfree,
            files: 1 << 20,
            ffree: 1 << 20,
            bsize: BLOCK_SIZE as u32,
            namelen: 255,
            frsize: BLOCK_SIZE as u32,
        })
    }

    async fn getxattr(
        &self,
        _req: Request,
        inode: u64,
        name: &OsStr,
        size: u32,
    ) -> Result<ReplyXAttr> {
        let name = match name.to_str() {
            Some(n) => n,
            None => return Err(Errno::from(libc::ENODATA)),
        };
        let val: &[u8] = match name {
            "user.unidrive.hydrated" => match self.attrs.lock().await.get(&inode) {
                Some(c) if c.is_hydrated => b"1",
                _ => b"0",
            },
            "user.xdg.comment" => match self.attrs.lock().await.get(&inode).and_then(state_comment) {
                Some(v) => v,
                None => return Err(Errno::from(libc::ENODATA)),
            },
            _ => return Err(Errno::from(libc::ENODATA)),
        };
        if size == 0 {
            return Ok(getxattr_size_reply(val.len() as u32));
        }
        if (size as usize) < val.len() {
            return Err(Errno::from(libc::ERANGE));
        }
        Ok(ReplyXAttr::Data(Bytes::copy_from_slice(val)))
    }

    async fn listxattr(&self, _req: Request, _inode: u64, size: u32) -> Result<ReplyXAttr> {
        const NAMES: &[u8] = b"user.unidrive.hydrated\0user.xdg.comment\0";
        if size == 0 {
            Ok(ReplyXAttr::Size(NAMES.len() as u32))
        } else if (size as usize) >= NAMES.len() {
            Ok(ReplyXAttr::Data(Bytes::copy_from_slice(NAMES)))
        } else {
            Err(Errno::from(libc::ERANGE))
        }
    }

    async fn setxattr(
        &self,
        _req: Request,
        _inode: u64,
        _name: &OsStr,
        _value: &[u8],
        _flags: u32,
        _position: u32,
    ) -> Result<()> {
        Ok(())
    }

    async fn removexattr(&self, _req: Request, _inode: u64, _name: &OsStr) -> Result<()> {
        Ok(())
    }

    async fn rename(
        &self,
        _req: Request,
        old_parent_inode: u64,
        old_name: &OsStr,
        new_parent_inode: u64,
        new_name: &OsStr,
    ) -> Result<()> {
        let old_name = old_name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;
        let new_name = new_name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;

        // Resolve both parent inodes -> cloud-path strings in a single lock
        // acquisition so a concurrent forget/intern can't slip between.
        let (old_path, new_parent, new_path) = {
            let paths = self.paths.lock().await;
            let old_parent = paths
                .path_for(old_parent_inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?;
            let new_parent = paths
                .path_for(new_parent_inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?;
            let old_path = child_path(&old_parent, old_name);
            let new_path = child_path(&new_parent, new_name);
            (old_path, new_parent, new_path)
        };
        self.refuse_nfc_collision(&new_parent, &new_path, new_name).await?;

        // Wire to the JVM. The JVM pre-flights source-exists,
        // destination-parent-exists, destination-doesn't-exist and emits
        // typed wire errors that namespace_err_to_errno maps below to
        // ENOENT/ENOENT/EEXIST. No POSIX-overwrite semantics: providers
        // (OneDrive PATCH, Internxt move) do not support atomic replace,
        // and emulating it via delete-then-rename leaves a window where
        // the destination is missing. Userland unlink-then-rename works.
        {
            let mut ipc = self.ipc.lock().await;
            ipc.rename(&old_path, &new_path).await.map_err(namespace_err_to_errno)?;
        }

        // PathMap update: preserve inode across rename (POSIX semantics). For a
        // folder, everything interned below it moves too: the kernel does not
        // invalidate descendants on a parent rename, so their inodes must name
        // the new paths. The same goes for the open handles below it: their
        // release uploads under the path they hold.
        {
            let mut paths = self.paths.lock().await;
            paths.rename(&old_path, &new_path);
        }
        for h in self.open_handles.lock().await.values_mut() {
            h.follow_rename(&old_path, &new_path);
        }
        self.rename_raw_names(&old_path, &new_path).await;
        self.record_raw_name(&new_path, new_name).await;

        Ok(())
    }
}

impl UnidriveFs {
    async fn create_internal(
        &self,
        parent_inode: u64,
        name: &OsStr,
    ) -> Result<(u64, FileAttr, u64)> {
        let name = name.to_str().ok_or_else(|| Errno::from(libc::EINVAL))?;
        let parent_path = {
            let paths = self.paths.lock().await;
            paths
                .path_for(parent_inode)
                .map(|s| s.to_string())
                .ok_or_else(|| Errno::from(libc::ENOENT))?
        };
        let cp = child_path(&parent_path, name);
        self.refuse_nfc_collision(&parent_path, &cp, name).await?;

        let handle_id = format!("create-{}", self.next_handle_id.fetch_add(1, Ordering::Relaxed));
        let reply = {
            let mut ipc = self.ipc.lock().await;
            ipc.create(&handle_id, &cp).await
        }
        .map_err(namespace_err_to_errno)?;

        // Open the cache file RW; the JVM already created + truncated it,
        // but match the kernel's O_CREAT|O_TRUNC semantics so a stray write
        // by another caller (shouldn't happen — JVM holds the open-set
        // record) can't observe stale bytes.
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&reply.cache_path)
            .map_err(|e| {
                tracing::warn!(?e, cache_path=%reply.cache_path.display(), "open(cache_path) failed in create");
                Errno::from(libc::EIO)
            })?;

        let new_ino = {
            let mut paths = self.paths.lock().await;
            paths.intern(&cp)
        };
        self.record_raw_name(&cp, name).await;
        let mtime_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let cached = CachedAttr {
            size: 0,
            mtime_ms,
            remote_mtime_ms: None,
            is_folder: false,
            is_hydrated: true,
            pending_upload: true,
        };
        let attr = file_attr_from_cached(new_ino, &cached);
        self.attrs.lock().await.insert(new_ino, cached);

        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.open_handles.lock().await.insert(
            fh,
            OpenHandle {
                file,
                handle_id: reply.handle_id,
                remote_path: cp,
                cache_path: reply.cache_path,
                // dirty=true from creation: see method docstring.
                dirty: AtomicBool::new(true),
                stream: None,
            },
        );
        Ok((fh, attr, new_ino))
    }
}
