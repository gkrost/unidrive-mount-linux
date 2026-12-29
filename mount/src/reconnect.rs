
use crate::ipc_auth::IpcAuth;
use crate::ipc::{CreateReply, IpcClient, IpcError, ListEntry, OpenReadReply, OpenWriteBeginReply, OpenWriteReply, DEFAULT_REQUEST_DEADLINE};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing;

/// Default retry interval between connection attempts.
pub const DEFAULT_RETRY_INTERVAL: Duration = Duration::from_secs(5);
/// Default total budget for reconnection attempts before surfacing the error.
pub const DEFAULT_RETRY_BUDGET: Duration = Duration::from_secs(60);

/// The pauses before a safe-to-repeat verb is sent again after its connection
/// broke. One attempt more than there are pauses, then the error is returned:
/// a daemon that accepts and closes without a reply must not be asked for ever.
const RETRY_PAUSES: [Duration; 4] = [
    Duration::from_millis(100),
    Duration::from_millis(300),
    Duration::from_millis(800),
    Duration::from_secs(2),
];

/// Retry interval of the first connect at startup.
pub const STARTUP_CONNECT_INTERVAL: Duration = Duration::from_millis(250);
/// Total budget of the first connect at startup: the daemon's listener may
/// still be coming up (or the socket file may be there before it accepts).
pub const STARTUP_CONNECT_BUDGET: Duration = Duration::from_secs(10);

/// The first connect (with the protocol-2 handshake). Retries only while the
/// daemon's listener is not there yet (`ENOENT`, `ECONNREFUSED`) or the daemon
/// turns the connection away because it is busy, until `budget` has elapsed, then returns the last error unchanged. Any other
/// error (a refused handshake, a missing token, a broken reply) is returned
/// at once.
pub async fn connect_auth_at_startup(
    socket: &Path,
    auth: &IpcAuth,
    interval: Duration,
    budget: Duration,
) -> Result<IpcClient, IpcError> {
    let start = tokio::time::Instant::now();
    loop {
        match IpcClient::connect_auth(socket, auth).await {
            Err(IpcError::Io(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                ) && start.elapsed() < budget =>
            {
                tracing::debug!(error=%e, "startup: IPC listener not ready, retrying");
                tokio::time::sleep(interval).await;
            }
            other => return other,
        }
    }
}

pub struct ReconnectingIpcClient {
    socket: PathBuf,
    auth: Option<IpcAuth>,
    inner: Option<IpcClient>,
    interval: Duration,
    budget: Duration,
    // A refused handshake is terminal for this client: every later call
    // fails fast with the same error instead of re-handshaking.
    auth_failure: Option<String>,
    request_deadline: Duration,
}

impl ReconnectingIpcClient {
    /// Connect with production defaults (5s interval, 60s budget).
    pub async fn connect(socket: &Path) -> Result<Self, IpcError> {
        Self::connect_with(socket, DEFAULT_RETRY_INTERVAL, DEFAULT_RETRY_BUDGET).await
    }

    /// Connect with caller-supplied retry parameters. Used by tests to
    /// shorten the budget so a deterministic reconnect cycle finishes fast.
    pub async fn connect_with(
        socket: &Path,
        interval: Duration,
        budget: Duration,
    ) -> Result<Self, IpcError> {
        Self::connect_inner(socket, None, interval, budget).await
    }

    /// Like `connect`, but every connection (the first and each reconnect)
    /// runs the protocol-2 handshake first.
    pub async fn connect_auth(socket: &Path, auth: IpcAuth) -> Result<Self, IpcError> {
        Self::connect_auth_with(socket, auth, DEFAULT_RETRY_INTERVAL, DEFAULT_RETRY_BUDGET).await
    }

    pub async fn connect_auth_with(
        socket: &Path,
        auth: IpcAuth,
        interval: Duration,
        budget: Duration,
    ) -> Result<Self, IpcError> {
        Self::connect_inner(socket, Some(auth), interval, budget).await
    }

    /// Like `connect_auth`, but the first connect waits for the daemon as
    /// `connect_auth_at_startup` does: a daemon whose connection slots are
    /// full for a moment does not end the mount's start.
    pub async fn connect_auth_waiting(
        socket: &Path,
        auth: IpcAuth,
        startup_interval: Duration,
        startup_budget: Duration,
    ) -> Result<Self, IpcError> {
        let inner = connect_auth_at_startup(socket, &auth, startup_interval, startup_budget).await?;
        Ok(Self::around(inner, socket, Some(auth), DEFAULT_RETRY_INTERVAL, DEFAULT_RETRY_BUDGET))
    }

    async fn connect_inner(
        socket: &Path,
        auth: Option<IpcAuth>,
        interval: Duration,
        budget: Duration,
    ) -> Result<Self, IpcError> {
        let inner = open(socket, auth.as_ref(), DEFAULT_REQUEST_DEADLINE).await?;
        Ok(Self::around(inner, socket, auth, interval, budget))
    }

    fn around(inner: IpcClient, socket: &Path, auth: Option<IpcAuth>, interval: Duration, budget: Duration) -> Self {
        Self {
            socket: socket.to_path_buf(),
            auth,
            inner: Some(inner),
            interval,
            budget,
            auth_failure: None,
            request_deadline: DEFAULT_REQUEST_DEADLINE,
        }
    }

    /// Replace the per-request deadline of the current connection and of
    /// every later one (default `DEFAULT_REQUEST_DEADLINE`).
    pub fn set_request_deadline(&mut self, deadline: Duration) {
        self.request_deadline = deadline;
        if let Some(c) = self.inner.as_mut() {
            c.set_request_deadline(deadline);
        }
    }

    async fn ensure_connected(&mut self) -> Result<(), IpcError> {
        if let Some(msg) = &self.auth_failure {
            return Err(IpcError::ServerError(msg.clone()));
        }
        if self.inner.is_some() {
            return Ok(());
        }
        let start = tokio::time::Instant::now();
        loop {
            match open(&self.socket, self.auth.as_ref(), self.request_deadline).await {
                Ok(c) => {
                    self.inner = Some(c);
                    return Ok(());
                }
                Err(e) if e.is_auth_terminal() => {
                    tracing::error!(error=%e, "reconnect: IPC authentication failed; not retrying");
                    if let IpcError::ServerError(msg) = &e {
                        self.auth_failure = Some(msg.clone());
                    }
                    return Err(e);
                }
                Err(e) => {
                    // Compare elapsed AFTER the failed attempt, not before the
                    // next sleep. Pre-adding `self.interval` surfaced the error
                    // ~one interval early; the budget is the wall-clock deadline
                    // for *attempts*, so we only give up once it has truly elapsed.
                    if start.elapsed() >= self.budget {
                        return Err(e);
                    }
                    tokio::time::sleep(self.interval).await;
                }
            }
        }
    }
}

async fn open(socket: &Path, auth: Option<&IpcAuth>, deadline: Duration) -> Result<IpcClient, IpcError> {
    match auth {
        Some(a) => IpcClient::connect_auth_with_deadline(socket, a, deadline).await,
        None => {
            let mut c = IpcClient::connect(socket).await?;
            c.set_request_deadline(deadline);
            Ok(c)
        }
    }
}

/// One `daemon.status` on a connection of its own, which is closed when this
/// returns. Connect, handshake and request together end after `deadline`.
/// Nothing is retried: the caller asks again later.
pub async fn daemon_status_once(
    socket: &Path,
    auth: Option<&IpcAuth>,
    deadline: Duration,
) -> Result<serde_json::Value, IpcError> {
    let exchange = async {
        let mut client = open(socket, auth, deadline).await?;
        client.daemon_status().await
    };
    match tokio::time::timeout(deadline, exchange).await {
        Ok(r) => r,
        Err(_) => Err(IpcError::Timeout(format!("no daemon.status within {deadline:?}"))),
    }
}

// Three macro_rules! helpers that collapse the per-verb boilerplate into one
// line each. Verbs that are safe to repeat get `retry_io_loop!` (retry on
// IpcError::Io, with the growing pauses of `RETRY_PAUSES`);
// `open_write` gets `retry_once_on_io!` (one more try on a fresh connection);
// the other mutating verbs get `no_retry_on_io!` (surface the error,
// invalidate connection). See each call site for the verb name used to
// generate the trace breadcrumb.
macro_rules! retry_io_loop {
    ($self:expr, $method:ident($($arg:expr),*)) => {{
        let mut pauses = RETRY_PAUSES.iter();
        loop {
            $self.ensure_connected().await?;
            let c = $self.inner.as_mut().expect("ensure_connected guarantees Some");
            match c.$method($($arg),*).await {
                Ok(v) => return Ok(v),
                Err(IpcError::Io(e)) => {
                    $self.inner = None;
                    let Some(pause) = pauses.next() else {
                        tracing::warn!(error=%e, concat!("reconnect: Io error on ", stringify!($method), " again, giving up"));
                        return Err(IpcError::Io(e));
                    };
                    tracing::warn!(error=%e, ?pause, concat!("reconnect: Io error on ", stringify!($method), ", retrying"));
                    tokio::time::sleep(*pause).await;
                }
                // Not retried (the daemon is not answering), but the
                // connection is out of step: drop it so the next call
                // starts on a fresh one.
                Err(e @ IpcError::Timeout(_)) => {
                    $self.inner = None;
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
    }};
}

// `open_write` uploads the bytes of a cache file, so sending it twice is
// harmless: uploads of one path run in submission order, and the engine skips
// one whose bytes the cloud already holds. Without the second try, an edit
// whose release meets a connection the daemon's restart has closed stays in
// the cache until the next mount start. One try only: a daemon that drops
// every `open_write` must not be asked in a loop.
macro_rules! retry_once_on_io {
    ($self:expr, $method:ident($($arg:expr),*)) => {{
        let mut retried = false;
        loop {
            $self.ensure_connected().await?;
            let c = $self.inner.as_mut().expect("ensure_connected guarantees Some");
            match c.$method($($arg),*).await {
                Ok(v) => return Ok(v),
                Err(IpcError::Io(e)) => {
                    $self.inner = None;
                    if retried {
                        tracing::warn!(concat!("reconnect: Io error on ", stringify!($method), " again, giving up"));
                        return Err(IpcError::Io(e));
                    }
                    tracing::warn!(concat!("reconnect: Io error on ", stringify!($method), ", retrying once on a fresh connection"));
                    retried = true;
                }
                Err(e @ IpcError::Timeout(_)) => {
                    $self.inner = None;
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
    }};
}

macro_rules! no_retry_on_io {
    ($self:expr, $method:ident($($arg:expr),*)) => {{
        $self.ensure_connected().await?;
        let c = $self.inner.as_mut().expect("ensure_connected guarantees Some");
        match c.$method($($arg),*).await {
            Ok(v) => Ok(v),
            Err(IpcError::Io(e)) => {
                tracing::warn!(concat!("reconnect: Io error on ", stringify!($method), " (non-idempotent, not retrying)"));
                $self.inner = None;
                Err(IpcError::Io(e))
            }
            Err(e @ IpcError::Timeout(_)) => {
                $self.inner = None;
                Err(e)
            }
            Err(e) => Err(e),
        }
    }};
}

impl ReconnectingIpcClient {
    pub async fn open_read(
        &mut self,
        handle_id: &str,
        path: &str,
    ) -> Result<OpenReadReply, IpcError> {
        retry_io_loop!(self, open_read(handle_id, path))
    }

    pub async fn open_write(
        &mut self,
        handle_id: &str,
        path: &str,
        cache_path: &str,
    ) -> Result<OpenWriteReply, IpcError> {
        retry_once_on_io!(self, open_write(handle_id, path, cache_path))
    }

    pub async fn open_write_begin(
        &mut self,
        path: &str,
        handle_id: Option<&str>,
    ) -> Result<OpenWriteBeginReply, IpcError> {
        no_retry_on_io!(self, open_write_begin(path, handle_id))
    }

    /// Retrying `close_handle` across a reconnect is safe: the JVM-side handle
    /// is keyed by ID, so a re-`close_handle` on a fresh connection at worst
    /// returns a benign `handle_not_found` error (surfaced as a non-Io error,
    /// which exits the retry loop) rather than silently corrupting state.
    pub async fn close_handle(&mut self, handle_id: &str) -> Result<(), IpcError> {
        retry_io_loop!(self, close_handle(handle_id))
    }

    pub async fn hydrate(&mut self, path: &str) -> Result<(), IpcError> {
        retry_io_loop!(self, hydrate(path))
    }

    pub async fn dehydrate(&mut self, path: &str) -> Result<(), IpcError> {
        retry_io_loop!(self, dehydrate(path))
    }

    pub async fn last_synced(&mut self, path: &str) -> Result<i64, IpcError> {
        retry_io_loop!(self, last_synced(path))
    }

    pub async fn list(&mut self, prefix: &str) -> Result<Vec<ListEntry>, IpcError> {
        retry_io_loop!(self, list(prefix))
    }

    pub async fn mkdir(&mut self, path: &str) -> Result<(), IpcError> {
        no_retry_on_io!(self, mkdir(path))
    }

    pub async fn unlink(&mut self, path: &str) -> Result<(), IpcError> {
        no_retry_on_io!(self, unlink(path))
    }

    pub async fn rmdir(&mut self, path: &str) -> Result<(), IpcError> {
        no_retry_on_io!(self, rmdir(path))
    }

    pub async fn create(&mut self, handle_id: &str, path: &str) -> Result<CreateReply, IpcError> {
        no_retry_on_io!(self, create(handle_id, path))
    }

    pub async fn rename(&mut self, old_path: &str, new_path: &str) -> Result<(), IpcError> {
        no_retry_on_io!(self, rename(old_path, new_path))
    }

    // Deliberately NO `subscribe` method: a silent reconnect would hide the
    // events lost while the stream was down, so `subscribe::run_subscription`
    // re-establishes the stream itself and reports the gap.
}
