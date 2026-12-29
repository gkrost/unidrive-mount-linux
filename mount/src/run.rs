use crate::cache_scanner::scan_and_replay;
use crate::cli::{parse_args, CliError};
use crate::fuse_fs::UnidriveFs;
use crate::ipc_auth::IpcAuth;
use crate::kernel_floor::check_kernel_floor;
use crate::profile_lock::ProfileLock;
use crate::read_lanes::ReadLanes;
use crate::reconnect::{
    connect_auth_at_startup, ReconnectingIpcClient, DEFAULT_RETRY_INTERVAL, STARTUP_CONNECT_BUDGET,
    STARTUP_CONNECT_INTERVAL,
};
use crate::view_refresh::keep_view_fresh;
use fuse3::raw::Session;
use fuse3::MountOptions;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::Mutex;

const EX_OK: u8 = 0;
const EX_USAGE: u8 = 64;
const EX_CONFIG: u8 = 78;
const EX_GENERIC_FAILURE: u8 = 1;

/// Connections for read-only opens when `UNIDRIVE_MOUNT_READ_LANES` does not say otherwise (the daemon admits 32 clients).
const DEFAULT_READ_LANES: usize = 8;

/// `UNIDRIVE_MOUNT_READ_LANES`: how many connections serve read-only opens; 0 keeps them on the main connection.
fn read_lane_count() -> usize {
    std::env::var("UNIDRIVE_MOUNT_READ_LANES")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(DEFAULT_READ_LANES)
}

/// Opens up to `wanted` lane connections. A lane that cannot be opened (for one, a daemon at its client cap) is
/// logged and left out: the mount works with fewer lanes, down to none.
async fn connect_read_lanes(ipc_path: &Path, auth: &IpcAuth, wanted: usize) -> ReadLanes {
    let mut clients = Vec::new();
    for i in 0..wanted {
        match ReconnectingIpcClient::connect_auth(ipc_path, auth.clone()).await {
            Ok(c) => clients.push(c),
            Err(e) => {
                tracing::warn!(error=%e, opened=i, wanted, "read lane not opened; continuing with fewer");
                break;
            }
        }
    }
    tracing::info!(lanes = clients.len(), "read lanes ready");
    ReadLanes::new(clients)
}

/// Entry point used by `main()`. Reads `std::env::args`, then defers to
/// [`run_with_argv`].
pub fn run_main() -> ExitCode {
    let argv: Vec<String> = std::env::args().collect();
    run_with_argv(&argv)
}

/// Run with a caller-supplied argv. Pure-function shape so tests can drive it.
pub fn run_with_argv(argv: &[String]) -> ExitCode {
    // Initialise logging FIRST, before anything can emit a tracing event.
    // Without this, every `tracing::*` call below is a no-op.
    crate::logging::init_logging();

    // Install panic hook: log panics via tracing so they survive the JVM
    // parent's pipe buffer. Without this, an unhandled panic exits the
    // process silently and the mount is simply gone with no diagnostic.
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        tracing::error!(payload = %info, "co-daemon panic — see stderr/file");
        // Also forward to the default hook so stderr gets the full
        // backtrace (useful when running outside the JVM parent).
        prev(info);
    }));

    let cli = match parse_args(argv) {
        Ok(c) => c,
        Err(CliError::Help(msg)) | Err(CliError::Version(msg)) => {
            print!("{msg}");
            return ExitCode::from(EX_OK);
        }
        Err(CliError::Usage(msg)) => {
            eprint!("{msg}");
            return ExitCode::from(EX_USAGE);
        }
    };

    if let Err(e) = check_kernel_floor(None) {
        eprintln!("{e}");
        return ExitCode::from(EX_CONFIG);
    }

    if effective_uid_is_root() {
        eprintln!("refusing to run as root; unidrive-mount is per-user. Re-run as a normal user.");
        return ExitCode::from(EX_GENERIC_FAILURE);
    }

    // Build a single-threaded tokio runtime explicitly — we don't need work
    // stealing for one FUSE session + one IPC connection.
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("failed to build tokio runtime: {e}");
            return ExitCode::from(EX_GENERIC_FAILURE);
        }
    };

    rt.block_on(async move {
        let auth = IpcAuth::new(cli.ipc_token_file.clone(), cli.profile.clone().unwrap_or_default());
        match run_async(&cli.mount, &cli.ipc, &cli.cache, cli.lock.as_deref(), auth).await {
            Ok(()) => ExitCode::from(EX_OK),
            Err(e) => {
                eprintln!("{e}");
                ExitCode::from(EX_GENERIC_FAILURE)
            }
        }
    })
}

async fn run_async(
    mount_path: &Path,
    ipc_path: &Path,
    cache_root: &Path,
    lock_path: Option<&Path>,
    auth: IpcAuth,
) -> Result<(), String> {
    // NOTE on mount-already-exists check: fuse3's `mount_with_unprivileged`
    // calls `mount_empty_check` internally which rejects a non-empty mount
    // point. A pre-mounted FUSE filesystem on the same path manifests as
    // either EBUSY from the kernel or AlreadyExists from that check. Filed
    // as Low-tier BACKLOG entry "Add mount-already-exists pre-flight check
    // with friendlier error" rather than re-implement here.

    let mut ipc = connect_auth_at_startup(ipc_path, &auth, STARTUP_CONNECT_INTERVAL, STARTUP_CONNECT_BUDGET)
        .await
        .map_err(|e| format!("failed to connect IPC at {}: {e}", ipc_path.display()))?;

    // Per spec §4 R4 option (b): acquire the co-daemon-side flock on the
    // per-profile .lock file AFTER the IPC connect (so we know the JVM is
    // up) but BEFORE the FUSE mount goes live. Holding the lock across
    // MountHandle::unmount closes the kill -9 race: if the JVM parent dies,
    // the kernel keeps the co-daemon's lock alive until /this/ process
    // exits, preventing a fresh `sync --watch` from racing into ~/Onedrive
    // while the FUSE mount is still serving.
    tracing::info!(
        mount=%mount_path.display(),
        ipc=%ipc_path.display(),
        cache=%cache_root.display(),
        "co-daemon starting"
    );

    let _profile_lock = match lock_path {
        Some(p) => Some(
            ProfileLock::acquire(p).map_err(|e| e.to_string())?,
        ),
        None => None,
    };

    // Crash-recovery: replay any open_write the previous mount missed.
    // Errors are logged inside the scanner; the only thing that can fail
    // at this layer is a walk-level io error on a directory we expected to
    // exist — surface that, since it indicates the cache root passed in is
    // unusable.
    match scan_and_replay(&mut ipc, cache_root).await {
        Ok(n) if n > 0 => {
            tracing::info!(replayed = n, cache_root=%cache_root.display(), "cache_scanner: replayed deferred open_write");
        }
        Ok(_) => {}
        Err(e) => {
            return Err(format!("cache_scanner failed at {}: {e}", cache_root.display()));
        }
    }

    // FUSE session must survive JVM stop+restart cycles — a raw IpcClient
    // would surface IpcError::Io on the first post-restart verb and fuse_fs
    // would map that straight to EIO. Scanner above is pre-mount and one-shot;
    // its raw connection is dropped here so the wrapper opens its own.
    drop(ipc);

    let ipc = ReconnectingIpcClient::connect_auth(ipc_path, auth.clone())
        .await
        .map_err(|e| format!("failed to connect IPC at {}: {e}", ipc_path.display()))?;
    let lanes = connect_read_lanes(ipc_path, &auth, read_lane_count()).await;
    let fs = UnidriveFs::new(Arc::new(Mutex::new(ipc)))
        .with_read_lanes(lanes)
        .with_cache_root(cache_root.to_path_buf());

    // Subscribe to hydration events on a dedicated, self-re-establishing
    // stream. This is the mount-detection signal for the JVM and the feed for
    // `view.invalidated`: the cached attributes of what changed are dropped,
    // all of them after a gap. Errors are non-fatal; the mount works without
    // subscribing.
    {
        let ipc_path = ipc_path.to_path_buf();
        let view = fs.view_cache();
        tokio::spawn(async move {
            keep_view_fresh(&ipc_path, &auth, DEFAULT_RETRY_INTERVAL, view).await;
        });
    }

    let mut mount_handle = Session::new(mount_options())
        .mount_with_unprivileged(fs, mount_path)
        .await
        .map_err(|e| format!("failed to mount FUSE at {}: {e}", mount_path.display()))?;

    // Wait on SIGTERM / SIGINT / FUSE-session-finished. The MountHandle is
    // itself a Future that resolves when the session ends.
    let mut sigterm = signal(SignalKind::terminate())
        .map_err(|e| format!("failed to install SIGTERM handler: {e}"))?;
    let mut sigint = signal(SignalKind::interrupt())
        .map_err(|e| format!("failed to install SIGINT handler: {e}"))?;

    let stop_reason: StopReason = tokio::select! {
        res = &mut mount_handle => StopReason::SessionEnded(res),
        _ = sigterm.recv() => StopReason::Signal,
        _ = sigint.recv() => StopReason::Signal,
    };

    match &stop_reason {
        StopReason::Signal => tracing::info!("co-daemon shutting down (signal)"),
        StopReason::SessionEnded(res) => match res {
            Ok(_) => tracing::info!("co-daemon shutting down (session ended)"),
            Err(e) => tracing::error!(error=%e, "co-daemon shutting down (session error)"),
        },
    }

    match stop_reason {
        StopReason::SessionEnded(res) => {
            res.map_err(|e| format!("fuse session ended with error: {e}"))
        }
        StopReason::Signal => mount_handle
            .unmount()
            .await
            .map_err(|e| format!("unmount failed: {e}")),
    }
}

fn mount_options() -> MountOptions {
    let mut mount_options = MountOptions::default();
    mount_options.fs_name("unidrive").nonempty(false);
    // Semantic mount flags for a cloud-backed filesystem.  These are visible
    // in /proc/mounts and signal the network/remote nature to desktop file
    // managers (KDE inspects mount flags for isSlow() heuristics).
    mount_options.custom_options("noexec,nosuid,nodev");
    mount_options
}

enum StopReason {
    SessionEnded(std::io::Result<()>),
    Signal,
}

fn effective_uid_is_root() -> bool {
    // SAFETY: `geteuid` is always safe; libc binding is just an FFI shim.
    unsafe { libc::geteuid() == 0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Frozen name: the engine finds a stale mount by this fsname in
    // /proc/self/mounts (`FrozenNames.FUSE_FSNAME` in its FrozenNames.kt). It
    // stays through a product rename; if this test fails, change the code back.
    #[test]
    fn fuse_fsname_is_pinned() {
        let options = format!("{:?}", mount_options());
        assert!(options.contains(r#"fs_name: Some("unidrive")"#), "{options}");
    }

    #[test]
    fn usage_error_exits_with_64() {
        let argv = vec!["unidrive-mount".to_string()];
        let code = run_with_argv(&argv);
        // ExitCode doesn't expose its raw value publicly; round-trip via format.
        // We rely on the documented mapping from parse_args -> EX_USAGE.
        assert_eq!(format!("{:?}", code), format!("{:?}", ExitCode::from(EX_USAGE)));
    }

    #[test]
    fn help_arg_exits_with_zero() {
        let argv = vec!["unidrive-mount".to_string(), "--help".to_string()];
        let code = run_with_argv(&argv);
        assert_eq!(format!("{:?}", code), format!("{:?}", ExitCode::from(EX_OK)));
    }
}
