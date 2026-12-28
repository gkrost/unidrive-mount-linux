# unidrive-mount

Linux FUSE co-daemon for the `unidrive` ecosystem. Handles VFS operations natively via `fuse3`/`tokio` and communicates with the JVM sync daemon over a Unix domain socket (UDS).

The daemon is in the engine repo, [universal-drive-core](https://github.com/gkrost/universal-drive-core). Normally you do not start this binary yourself: `unidrive -p <profile> mount <dir>` starts it with the right arguments, and the engine's systemd user unit `universal-drive-mount@<profile>.service` runs that command. The engine takes the binary from `$UNIDRIVE_MOUNT_BIN` if that is set, else from `~/.local/lib/unidrive/unidrive-mount`, else from `/usr/lib/unidrive/unidrive-mount`.

## Architecture

1. **Metadata Cache** — `CachedAttr` populated during `readdir`/`lookup` to avoid IPC on every `getattr`.
2. **Inode Mapping** — Bidirectional `PathMap` assigns monotonic `u64` inodes (root = `1`). Never recycled during a session.
3. **IPC (NDJSON over UDS)** — VFS syscalls map to NDJSON verbs defined in the engine's [`HydrationIpcHandler.kt`](https://github.com/gkrost/universal-drive-core/blob/main/core/app/hydration/src/main/kotlin/org/krost/unidrive/hydration/HydrationIpcHandler.kt). Files and listings: `hydration.open_read`, `hydration.open_write`, `hydration.open_write_begin`, `hydration.close_handle`, `hydration.list`. Change events: `hydration.subscribe`. Crash recovery: `hydration.last_synced`. Namespace ops: `hydration.mkdir`, `hydration.unlink`, `hydration.rmdir`, `hydration.create`, `hydration.rename`. `statfs` reports the account quota from `daemon.status` (a fixed volume while the quota is unknown). `setattr` accepts and ignores chmod, chown and utimes; truncating a file that is not open goes through `open_write_begin` for size 0 and downloads the file first (`open_read`) for any other size. `getxattr` answers `user.unidrive.hydrated` (`0` or `1`) and, for files, `user.xdg.comment` (the sync state as text), and ENODATA for every other name; `setxattr` and `removexattr` succeed and change nothing.
4. **Authentication (IPC protocol 2)** — Every connection, including each reconnect, runs the `hello` / `hello.proof` HMAC-SHA256 handshake (engine spec `docs/dev/specs/ipc-authentication.md`) before its first verb. The token file is re-read on every connect. Without a readable token nothing is sent and the connection is refused (`auth_unavailable`); a refused handshake (`auth_failed`) or a daemon proof mismatch is terminal, never retried. A `hello` the daemon turns away for another reason (for example too many clients) counts as a failed connect and is tried again.
5. **Reconnection** — At startup the first connect is retried every 250 ms for up to 10 s while the daemon's socket is missing or refuses. Later, `ReconnectingIpcClient` retries every 5s (60s budget). Read verbs and `close_handle` are sent again after a reconnect, `open_write` once more (an upload of the same bytes is harmless), the other mutating verbs never (the outcome of the first send is unknown). A verb other than `open_read` and `open_write` that gets no reply within 60 s fails with EIO and is not sent again. `hydration.subscribe` is unwrapped (reconnect risks lost events) and re-established every 5s without a budget; a re-established stream drops all cached attributes, as does a `lost` event, and `view.invalidated` drops those of the paths it names.
   The engine's error tokens reach userland as `not_found`/`unknown_path` → ENOENT, `read_only` → EROFS, `outside_scope` → EACCES, `invalid_path` → EINVAL, `paused` → EAGAIN, `busy` → EBUSY, `unresolvable_row` → ENODATA (and the namespace tokens of `HydrationIpcHandler.kt`); any other refusal is EIO.
6. **Crash Recovery** — Pre-mount scanner walks the cache root (`--cache`), queries `hydration.last_synced` for each file, and replays every file that is not older than that time as `hydration.open_write` with a `recovery-<n>` ID. A file the engine refuses as `read_only` is moved to `<cache root>.refused` and not replayed again.
7. **Advisory Locking** — `--lock` takes an exclusive `flock(2)` (`LOCK_EX | LOCK_NB`) on the given file for the whole session; if another process holds a `flock` on it, the mount refuses to start (exit 1). `unidrive mount` does not pass this option. The daemon locks its own profile lock with `fcntl`, which does not conflict with `flock` on a local Linux file system, so `--lock` keeps out a second co-daemon, not the daemon.
8. **Kernel Floor** — **Linux ≥ 6.9** (otherwise exit `EX_CONFIG`). Reserves `FUSE_PASSTHROUGH`; read path currently uses userspace `pread`. No fallback.

## Build

```bash
uname -r                     # >= 6.9
cargo build --release        # target/release/unidrive-mount
```

## CLI Usage

```
Usage: unidrive-mount --mount <path> --ipc <socket> [--cache <path>] [--lock <path>]
                      [--ipc-token-file <path> --profile <name>]
       unidrive-mount --version

Options:
  --mount <path>   Mount point (existing empty directory).
  --ipc <socket>   UDS path to the unidrive JVM IpcServer.
  --cache <path>   Cache root for crash-recovery scan and cache eviction.
                   Defaults to $XDG_CACHE_HOME/unidrive/hydration, or
                   $HOME/.cache/unidrive/hydration if XDG_CACHE_HOME is unset.
  --lock <path>    Lock file for flock(2) advisory locking (created if missing).
  --ipc-token-file <path>
                   The profile's ipc.token (scope full); re-read on every
                   connect for the protocol-2 handshake. Requires --profile.
  --profile <name> Profile name exactly as in config.toml.
  --version        Print "unidrive-mount <version> ipc-protocol <n>" and exit.
  --help           Show this message and exit.
```

```bash
# profile "work", user id 1000, daemon already running
unidrive-mount --mount /home/user/Cloud \
  --ipc /run/user/1000/unidrive-work.sock \
  --cache /home/user/.cache/unidrive/hydration/work \
  --ipc-token-file /home/user/.config/unidrive/work/ipc.token --profile work
```

Without `--ipc-token-file` the co-daemon cannot authenticate and exits with 1. The engine keeps one cache folder per profile below the default cache root, so pass `--cache` with the profile's own folder.

Environment: `UNIDRIVE_MOUNT_READ_LANES` sets how many extra connections to the daemon serve read-only opens (default 8; `0` keeps every open on the one shared connection). A cold open is answered only after the whole file is downloaded, so on one connection the downloads of a mount run strictly one after another; with lanes they overlap, up to that many at a time. `RUST_LOG` sets the log filter (default `info`). The log goes to stderr when `JOURNAL_STREAM` is set (under systemd), otherwise to `unidrive/unidrive-mount.log` below `$XDG_STATE_HOME` (default `~/.local/state`).

Exit codes: 0 after a clean unmount or stop, 64 (`EX_USAGE`) for wrong arguments, 78 (`EX_CONFIG`) for a kernel below the floor, 1 for every other failure (started as root, no connection to the daemon, lock held, mount failed). No systemd dependency. XDG-compliant paths.
