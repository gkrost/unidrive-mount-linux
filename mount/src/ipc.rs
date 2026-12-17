use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tracing;

use crate::ipc_auth::{self, IpcAuth, TokenRead};

#[derive(Debug, thiserror::Error)]
pub enum IpcError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("malformed reply: {0}")]
    Malformed(String),
    #[error("server reported error: {0}")]
    ServerError(String),
    #[error("busy")]
    Busy,
    /// The daemon accepted the connection but did not answer within the
    /// request deadline. The connection is out of step afterwards (a late
    /// reply would be read as the next request's), so callers must drop it.
    #[error("timeout: {0}")]
    Timeout(String),
    #[error("unknown: {reason}")]
    Unknown { reason: String },
}

impl IpcError {
    /// A refused or impossible protocol-2 handshake. Terminal: reconnect
    /// logic must surface it, never retry it in a loop.
    pub fn is_auth_terminal(&self) -> bool {
        matches!(self, IpcError::ServerError(m)
            if m.starts_with(ipc_auth::AUTH_FAILED) || m.starts_with(ipc_auth::AUTH_UNAVAILABLE))
    }
}

/// Longest inbound line (reply or event) the client buffers, so an unbounded
/// `list` reply can't OOM the co-daemon.
const MAX_INBOUND_LINE_BYTES: u64 = 4 * 1024 * 1024;

enum InboundLine {
    Eof,
    Line(Vec<u8>),
    /// Longer than the limit. The rest of the line has been read and dropped,
    /// so the next read starts at the next message.
    TooLong,
}

/// Read one newline-terminated line of at most `limit` bytes. A longer line is
/// consumed up to its newline (in constant memory) and reported as `TooLong`;
/// leaving the remainder in the socket would hand it to the next request as
/// that request's reply.
async fn read_inbound_line<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: u64,
) -> std::io::Result<InboundLine> {
    // Bytes, not `read_line`: a cut inside a multibyte character must not be
    // an `InvalidData` error that leaves the remainder behind.
    let mut buf = Vec::with_capacity(1024);
    let n = (&mut *reader).take(limit).read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(InboundLine::Eof);
    }
    if buf.last() == Some(&b'\n') || (n as u64) < limit {
        return Ok(InboundLine::Line(buf));
    }
    loop {
        let chunk = reader.fill_buf().await?;
        if chunk.is_empty() {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
        }
        match chunk.iter().position(|b| *b == b'\n') {
            Some(i) => {
                reader.consume(i + 1);
                return Ok(InboundLine::TooLong);
            }
            None => {
                let len = chunk.len();
                reader.consume(len);
            }
        }
    }
}

/// How long a request/reply round trip may take before the daemon counts as
/// unresponsive. Applies to every verb that answers from state; the verbs that
/// transfer bytes (`open_read`, `open_write`, `hydrate`) have no deadline, as
/// their reply comes when the transfer ends.
pub const DEFAULT_REQUEST_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

pub struct IpcClient {
    reader: BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: tokio::net::unix::OwnedWriteHalf,
    deadline: std::time::Duration,
    /// Set when a round trip timed out: the stream may hold a late reply, so
    /// no further request goes out on it.
    broken: bool,
}

#[derive(Debug)]
pub struct OpenReadReply {
    pub cache_path: PathBuf,
}

#[derive(Debug)]
pub struct OpenWriteReply {
    pub cache_path: PathBuf,
}

#[derive(Debug)]
pub struct OpenWriteBeginReply {
    pub cache_path: PathBuf,
}

#[derive(Debug)]
pub struct CreateReply {
    pub cache_path: PathBuf,
    pub handle_id: String,
}

#[derive(Debug)]
pub struct ListEntry {
    pub path: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub hydrated: bool,
    pub folder: bool,
    /// The provider's modified time. Absent on older engines.
    pub remote_modified_ms: Option<i64>,
    pub pending_upload: bool,
    /// The provider's object id. Absent or null where the engine has none.
    pub remote_id: Option<String>,
    /// The provider's content hash / version tag. Absent or null where the engine has none.
    pub etag: Option<String>,
    /// The engine writes the next four flags only when they are true.
    pub excluded: bool,
    pub read_only: bool,
    pub trash_root: bool,
    /// Why the entry cannot be opened (for example an exclude or a conflict).
    pub blocked: Option<String>,
    /// The view the entry belongs to, and where a view entry points.
    pub view: Option<String>,
    pub view_target: Option<String>,
}

// Parse one `hydration.list` reply entry.
//
// `size` is clamped to a non-negative `u64`: the JVM serialises sizes as a
// signed 64-bit value, and a stale or i32-overflowed folder size can be
// negative (e.g. a multi-GB folder whose recursive size wrapped past
// `i32::MAX`). A negative (or otherwise non-integer) size must clamp to 0
// rather than reject the whole reply — one poisoned entry would otherwise
// `IpcError::Malformed` the entire `list`, EIO-ing every `readdir`/`lookup`
// on the parent directory. Folder sizes are cosmetic and files re-report
// their true size on open, so clamping is lossless in practice.
fn parse_list_entry(e: &serde_json::Value) -> Result<ListEntry, IpcError> {
    let path = e["path"].as_str().ok_or_else(|| IpcError::Malformed(e.to_string()))?.to_string();
    let size = e["size"]
        .as_u64()
        .or_else(|| e["size"].as_i64().map(|v| v.max(0) as u64))
        .unwrap_or(0);
    let mtime_ms = e["mtime_ms"].as_i64().ok_or_else(|| IpcError::Malformed(e.to_string()))?;
    let hydrated = e["hydrated"].as_bool().ok_or_else(|| IpcError::Malformed(e.to_string()))?;
    let folder = e["folder"].as_bool().ok_or_else(|| IpcError::Malformed(e.to_string()))?;
    // Absent or null on older engines: fall back to `mtime_ms` downstream.
    let remote_modified_ms = e["remote_modified_ms"].as_i64();
    let pending_upload = e["pending_upload"].as_bool().unwrap_or(false);
    // Everything below is additive: an older engine omits it, a newer one writes
    // null for an unknown id or etag. Neither may reject the entry.
    let text = |key: &str| e[key].as_str().map(str::to_string);
    let flag = |key: &str| e[key].as_bool().unwrap_or(false);
    Ok(ListEntry {
        path,
        size,
        mtime_ms,
        hydrated,
        folder,
        remote_modified_ms,
        pending_upload,
        remote_id: text("remote_id"),
        etag: text("etag"),
        excluded: flag("excluded"),
        read_only: flag("read_only"),
        trash_root: flag("trash_root"),
        blocked: text("blocked"),
        view: text("view"),
        view_target: text("view_target"),
    })
}

impl IpcClient {
    pub async fn connect(socket: &Path) -> Result<Self, IpcError> {
        let stream = UnixStream::connect(socket).await?;
        let (r, w) = stream.into_split();
        Ok(Self { reader: BufReader::new(r), writer: w, deadline: DEFAULT_REQUEST_DEADLINE, broken: false })
    }

    /// Replace the per-request deadline (default `DEFAULT_REQUEST_DEADLINE`).
    pub fn set_request_deadline(&mut self, deadline: std::time::Duration) {
        self.deadline = deadline;
    }

    /// Connect and run the protocol-2 handshake before any verb. The token
    /// file is read fresh on every call. Without a readable token nothing is
    /// sent: no verb, not even a status probe, goes out unauthenticated.
    pub async fn connect_auth(socket: &Path, auth: &IpcAuth) -> Result<Self, IpcError> {
        Self::connect_auth_with_deadline(socket, auth, DEFAULT_REQUEST_DEADLINE).await
    }

    pub async fn connect_auth_with_deadline(
        socket: &Path,
        auth: &IpcAuth,
        deadline: std::time::Duration,
    ) -> Result<Self, IpcError> {
        let mut c = Self::connect(socket).await?;
        c.deadline = deadline;
        let token = match &auth.token_file {
            Some(p) => ipc_auth::read_token(p).map_err(IpcError::ServerError)?,
            None => TokenRead::Absent,
        };
        match token {
            TokenRead::Key(key) => c.handshake(&key, &auth.profile).await?,
            TokenRead::Absent => {
                let where_ = match &auth.token_file {
                    Some(p) => format!("no readable token at {}", p.display()),
                    None => "no token file configured (--ipc-token-file)".to_string(),
                };
                return Err(IpcError::ServerError(format!(
                    "{}: cannot authenticate to this daemon: {where_}",
                    ipc_auth::AUTH_UNAVAILABLE
                )));
            }
        }
        Ok(c)
    }

    async fn handshake(&mut self, key: &[u8], profile: &str) -> Result<(), IpcError> {
        let failed = |why: &str| IpcError::ServerError(format!("{}: {why}", ipc_auth::AUTH_FAILED));
        let nonce = ipc_auth::new_nonce().map_err(IpcError::ServerError)?;
        let reply = self
            .round_trip(&serde_json::json!({
                "verb": "hello",
                "protocol": ipc_auth::PROTOCOL,
                "scope": ipc_auth::SCOPE,
                "client": ipc_auth::CLIENT_NAME,
                "nonce": nonce,
            }))
            .await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            let err = reply["error"].as_str().unwrap_or("unknown");
            return Err(match err {
                "unknown_verb" => failed("a token file exists but the daemon does not speak protocol 2; restart the daemon"),
                "auth_failed" => failed("the daemon refused hello (auth_failed); restart the mount"),
                // Anything else is the daemon turning this connection away,
                // not a verdict on our credentials (`too_many_clients` while
                // its connection slots are full). A transport error, so the
                // reconnect logic tries again within its budget.
                other => {
                    return Err(IpcError::Io(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        format!("the daemon is busy and turned the connection away ({other}); will retry"),
                    )))
                }
            });
        }
        let snonce = reply["snonce"].as_str().ok_or_else(|| IpcError::Malformed(reply.to_string()))?.to_string();
        let proof = ipc_auth::client_proof(key, profile, &nonce, &snonce);
        let reply = self.round_trip(&serde_json::json!({"verb": "hello.proof", "proof": proof})).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            let err = reply["error"].as_str().unwrap_or("unknown");
            return Err(failed(&format!("the daemon rejected the IPC token ({err}); restart the mount")));
        }
        let server_proof = reply["proof"].as_str().unwrap_or("");
        if !ipc_auth::verify_server_proof(key, profile, &nonce, &snonce, &proof, server_proof) {
            // The caller drops `self`, which closes the connection; shut the
            // write half now so no verb can follow on it.
            let _ = self.writer.shutdown().await;
            return Err(failed("the daemon's proof did not match; connection closed"));
        }
        tracing::debug!("IPC handshake complete (protocol 2)");
        Ok(())
    }

    pub async fn open_read(&mut self, handle_id: &str, path: &str) -> Result<OpenReadReply, IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.open_read",
            "handle_id": handle_id,
            "path": path,
        });
        let reply = self.round_trip_transfer(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        let cache = reply["cache_path"].as_str()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))?;
        Ok(OpenReadReply { cache_path: PathBuf::from(cache) })
    }

    /// `hydration.open_read` with `"async":true,"stream":true` (engines that list
    /// `hydration.open_read_stream` in `daemon.status`). The reply comes at once
    /// — `queued` — and the read's story continues as events on the
    /// `hydration.subscribe` stream (`stream_ready`, then one `completed`),
    /// which the mount consumes in `stream_reads`. The reply's round trip has
    /// the usual deadline: nothing transfers over this connection.
    pub async fn open_read_stream(&mut self, handle_id: &str, path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.open_read",
            "handle_id": handle_id,
            "path": path,
            "async": true,
            "stream": true,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        if reply["queued"].as_bool() != Some(true) {
            return Err(IpcError::Malformed(reply.to_string()));
        }
        Ok(())
    }

    /// `hydration.cancel` for one read handle: ends that open_read's wait (its
    /// download stops when nobody else waits for the path) and touches no
    /// upload. Idempotent; `cancelled:false` means nothing was in flight.
    pub async fn cancel_read(&mut self, path: &str, handle_id: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.cancel",
            "path": path,
            "handle_id": handle_id,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn open_write(&mut self, handle_id: &str, path: &str, cache_path: &str) -> Result<OpenWriteReply, IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.open_write",
            "handle_id": handle_id,
            "path": path,
            "cache_path": cache_path,
        });
        let reply = self.round_trip_transfer(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        let cache = reply["cache_path"].as_str()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))?;
        Ok(OpenWriteReply { cache_path: PathBuf::from(cache) })
    }

    /// Call `hydration.open_write_begin`.
    ///
    /// `handle_id`: when `Some`, included in the request so the JVM registers a
    /// JVM-side open-set entry for this live O_TRUNC open (enabling busy-checks /
    /// dehydrate guards).  When `None` (one-shot bare-truncate / setattr path),
    /// the field is omitted — the JVM performs no open-set registration, matching
    /// the pre-existing no-spurious-close_handle contract.
    pub async fn open_write_begin(
        &mut self,
        path: &str,
        handle_id: Option<&str>,
    ) -> Result<OpenWriteBeginReply, IpcError> {
        let req = if let Some(hid) = handle_id {
            serde_json::json!({
                "verb": "hydration.open_write_begin",
                "path": path,
                "handle_id": hid,
            })
        } else {
            serde_json::json!({ "verb": "hydration.open_write_begin", "path": path })
        };
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        let cache = reply["cache_path"].as_str()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))?;
        Ok(OpenWriteBeginReply { cache_path: PathBuf::from(cache) })
    }

    pub async fn close_handle(&mut self, handle_id: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.close_handle",
            "handle_id": handle_id,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn hydrate(&mut self, path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.hydrate",
            "path": path,
        });
        let reply = self.round_trip_transfer(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn dehydrate(&mut self, path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.dehydrate",
            "path": path,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    /// `daemon.status`: the daemon's status reply, unparsed (the caller picks
    /// the fields it needs; additive fields must not break the client).
    pub async fn daemon_status(&mut self) -> Result<serde_json::Value, IpcError> {
        let reply = self.round_trip(&serde_json::json!({"verb": "daemon.status"})).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(reply)
    }

    /// Subscribe handshake. After the {"ok":true} reply, the connection becomes
    /// a one-way NDJSON event stream; read it with `read_event_line`. The
    /// reconnecting wrapper deliberately does not own this connection — a
    /// silent reconnect would hide the events lost while the stream was down —
    /// so `subscribe::run_subscription` re-establishes it and reports the gap.
    pub async fn subscribe(&mut self) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.subscribe",
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn last_synced(&mut self, path: &str) -> Result<i64, IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.last_synced",
            "path": path,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            // Per the canonical contract (LastSyncedResult.Unknown(reason: String)),
            // the failure carries a dynamic reason string. Surface it as the
            // dedicated Unknown variant so callers can pattern-match without
            // coupling to the exact JVM-side wording ("unknown_path", "no_mtime", …).
            let reason = reply["error"].as_str().unwrap_or("unknown").to_string();
            return Err(IpcError::Unknown { reason });
        }
        reply["mtime_ms"].as_i64()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))
    }

    pub async fn list(&mut self, prefix: &str) -> Result<Vec<ListEntry>, IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.list",
            "prefix": prefix,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        let entries = reply["entries"].as_array()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))?;
        let mut out = Vec::with_capacity(entries.len());
        for e in entries {
            out.push(parse_list_entry(e)?);
        }
        Ok(out)
    }

    /// One request, one reply, within the request deadline.
    async fn round_trip(&mut self, req: &serde_json::Value) -> Result<serde_json::Value, IpcError> {
        self.round_trip_within(req, Some(self.deadline)).await
    }

    /// Like `round_trip` for a verb whose reply comes when a transfer ends,
    /// which can take any length of time: no deadline.
    async fn round_trip_transfer(&mut self, req: &serde_json::Value) -> Result<serde_json::Value, IpcError> {
        self.round_trip_within(req, None).await
    }

    async fn round_trip_within(
        &mut self,
        req: &serde_json::Value,
        deadline: Option<std::time::Duration>,
    ) -> Result<serde_json::Value, IpcError> {
        if self.broken {
            return Err(IpcError::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe)));
        }
        let Some(deadline) = deadline else {
            return self.exchange(req).await;
        };
        match tokio::time::timeout(deadline, self.exchange(req)).await {
            Ok(r) => r,
            Err(_) => {
                self.broken = true;
                let verb = req["verb"].as_str().unwrap_or("?");
                tracing::warn!(verb, ?deadline, "ipc round_trip: no reply within the deadline");
                Err(IpcError::Timeout(format!("no reply to {verb} within {deadline:?}")))
            }
        }
    }

    async fn exchange(&mut self, req: &serde_json::Value) -> Result<serde_json::Value, IpcError> {
        let line = req.to_string();
        // Enforce the same MAX_REQUEST_BYTES = 64 * 1024 cap the JVM IpcServer
        // imposes on its inbound buffer. Going past it would cause the JVM to
        // disconnect mid-request rather than reply.
        if line.len() + 1 > 64 * 1024 {
            return Err(IpcError::Malformed(format!(
                "request {} bytes exceeds 64 KiB JVM cap",
                line.len()
            )));
        }
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.write_all(b"\n").await?;
        self.writer.flush().await?;
        let buf = match read_inbound_line(&mut self.reader, MAX_INBOUND_LINE_BYTES).await? {
            InboundLine::Line(buf) => buf,
            InboundLine::Eof => {
                tracing::warn!("ipc round_trip: unexpected EOF (daemon disconnected?)");
                return Err(IpcError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)));
            }
            // Not an `Io` error: the connection is still in step, and a
            // retry would only fetch the same oversized reply again.
            InboundLine::TooLong => {
                tracing::warn!(limit = MAX_INBOUND_LINE_BYTES, "ipc round_trip: reply too long, discarded");
                return Err(IpcError::Malformed(format!(
                    "reply longer than {MAX_INBOUND_LINE_BYTES} bytes, discarded"
                )));
            }
        };
        let trimmed = buf.strip_suffix(b"\n").unwrap_or(&buf);
        serde_json::from_slice(trimmed)
            .map_err(|e| IpcError::Malformed(format!("{e}: {}", String::from_utf8_lossy(trimmed))))
    }

    /// Read the next NDJSON event line from a subscribe stream.  Blocks until
    /// a line arrives or the connection drops (JVM teardown → UnexpectedEof).
    /// After calling `subscribe()`, use this to consume the event stream.
    pub async fn read_event_line(&mut self) -> Result<String, IpcError> {
        match read_inbound_line(&mut self.reader, MAX_INBOUND_LINE_BYTES).await? {
            InboundLine::Line(buf) => {
                let line = String::from_utf8_lossy(buf.strip_suffix(b"\n").unwrap_or(&buf)).into_owned();
                Ok(line)
            }
            InboundLine::Eof => Err(IpcError::Io(std::io::Error::from(std::io::ErrorKind::UnexpectedEof))),
            // The stream is still in step, but an event was lost: an error
            // ends this stream and the caller re-establishes it and reports
            // the gap.
            InboundLine::TooLong => Err(IpcError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("event longer than {MAX_INBOUND_LINE_BYTES} bytes, discarded"),
            ))),
        }
    }

    pub async fn mkdir(&mut self, path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({"verb": "hydration.mkdir", "path": path});
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn unlink(&mut self, path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({"verb": "hydration.unlink", "path": path});
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn rmdir(&mut self, path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({"verb": "hydration.rmdir", "path": path});
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }

    pub async fn create(&mut self, handle_id: &str, path: &str) -> Result<CreateReply, IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.create",
            "handle_id": handle_id,
            "path": path,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        let cache = reply["cache_path"].as_str()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))?;
        // handle_id in the reply may echo what we sent or be a server-allocated
        // value; treat it as opaque per the contract.
        let hid = reply["handle_id"].as_str()
            .ok_or_else(|| IpcError::Malformed(reply.to_string()))?;
        Ok(CreateReply { cache_path: PathBuf::from(cache), handle_id: hid.to_string() })
    }

    pub async fn rename(&mut self, old_path: &str, new_path: &str) -> Result<(), IpcError> {
        let req = serde_json::json!({
            "verb": "hydration.rename",
            "old_path": old_path,
            "new_path": new_path,
        });
        let reply = self.round_trip(&req).await?;
        if !reply["ok"].as_bool().unwrap_or(false) {
            return Err(server_error(&reply));
        }
        Ok(())
    }
}

fn server_error(reply: &serde_json::Value) -> IpcError {
    let err = reply["error"].as_str().unwrap_or("unknown");
    // `dehydrate` returns the literal "busy" — load-bearing for the dehydrate-
    // while-open test in Task 3 (EBUSY propagation).
    if err == "busy" {
        return IpcError::Busy;
    }
    IpcError::ServerError(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Invariant: a negative `size` (stale/i32-overflowed folder size) clamps to 0
    // and is parsed successfully. Regression guard for the EIO-on-readdir bug where
    // one negative-size entry rejected the whole `hydration.list` reply.
    #[test]
    fn parse_list_entry_clamps_negative_size_instead_of_failing() {
        let e = json!({
            "path": "/gernot", "size": -650676500i64,
            "mtime_ms": 1779866556384i64, "hydrated": false, "folder": true,
        });
        let entry = parse_list_entry(&e).expect("negative size must not reject the entry");
        assert_eq!(entry.path, "/gernot");
        assert_eq!(entry.size, 0, "negative size must clamp to 0");
        assert!(entry.folder);
    }

    // Invariant: a multi-GB size that exceeds i32 but is a valid positive u64 is
    // preserved exactly — the clamp must not truncate legitimately large files.
    #[test]
    fn parse_list_entry_preserves_large_positive_size() {
        let e = json!({
            "path": "/big.bin", "size": 3_644_290_796u64,
            "mtime_ms": 1i64, "hydrated": true, "folder": false,
        });
        let entry = parse_list_entry(&e).expect("large size must parse");
        assert_eq!(entry.size, 3_644_290_796);
    }

    // Invariant: a missing/non-numeric size defaults to 0 rather than rejecting.
    #[test]
    fn parse_list_entry_defaults_absent_size_to_zero() {
        let e = json!({ "path": "/x", "mtime_ms": 1i64, "hydrated": false, "folder": false });
        let entry = parse_list_entry(&e).expect("absent size must default, not fail");
        assert_eq!(entry.size, 0);
    }

    // Invariant: every field the engine's `hydration.list` writes beyond the
    // required ones is parsed when present.
    #[test]
    fn parse_list_entry_reads_the_additive_engine_fields() {
        let e = json!({
            "path": "/a", "size": 1, "mtime_ms": 2i64, "hydrated": false, "folder": false,
            "remote_modified_ms": null, "remote_id": "id-1", "etag": "e-1", "pending_upload": false, "error": false,
            "excluded": true, "read_only": true, "trash_root": true,
            "blocked": "conflict", "view": "recent", "view_target": "/b/c",
        });
        let x = parse_list_entry(&e).unwrap();
        assert_eq!(x.remote_id.as_deref(), Some("id-1"));
        assert_eq!(x.etag.as_deref(), Some("e-1"));
        assert!(x.excluded && x.read_only && x.trash_root);
        assert_eq!(x.blocked.as_deref(), Some("conflict"));
        assert_eq!(x.view.as_deref(), Some("recent"));
        assert_eq!(x.view_target.as_deref(), Some("/b/c"));
    }

    // Invariant: an older engine that writes none of them, and a newer one that
    // writes null for an unknown id, both parse to "absent / false" — never an
    // error that would EIO the whole listing.
    #[test]
    fn parse_list_entry_treats_absent_and_null_additive_fields_as_unset() {
        let old = json!({ "path": "/a", "size": 1, "mtime_ms": 2i64, "hydrated": false, "folder": false });
        let x = parse_list_entry(&old).unwrap();
        assert!(x.remote_id.is_none() && x.etag.is_none() && x.blocked.is_none() && x.view.is_none() && x.view_target.is_none());
        assert!(!x.excluded && !x.read_only && !x.trash_root);

        let nulls = json!({
            "path": "/a", "size": 1, "mtime_ms": 2i64, "hydrated": false, "folder": false,
            "remote_id": null, "etag": null,
        });
        let x = parse_list_entry(&nulls).unwrap();
        assert!(x.remote_id.is_none() && x.etag.is_none());
    }
}
