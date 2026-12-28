# Agent instructions

unidrive-mount-linux is the Linux FUSE co-daemon for the sparse-hydration roadmap of the engine repo [universal-drive-core](https://github.com/gkrost/universal-drive-core). It implements Phase 2 (the FUSE3 mount) of that repo's design spec `docs/dev/specs/sparse-hydration-roadmap-design.md`; Phase 3 (Dolphin / KDE integration crates) belongs here too and is not present yet. It consumes the Hydration SPI over Unix-domain-socket JSON-line IPC from the engine's JVM daemon. Paths below that start with `../universal-drive-core/` mean a checkout of the engine repo next to this one.

This file is the rulebook for everyone touching the repo — human contributors and LLM agents alike. End-users land on `README.md`; the moment you want to *change* something, you read this file.

## Hard rules

- **Single binary at first** (`unidrive-mount`). The Cargo workspace currently has one member (`mount`). New crates need a named justification tied to the spec; `kio` is the planned Phase-3 crate but is not present yet.
- **Kernel ≥ 6.9 is the hard floor.** The binary refuses to start on too-old kernels with exit code 78 (`EX_CONFIG`) and a one-line stderr citing `FUSE_PASSTHROUGH` as the missing feature. Enforced in `mount/src/kernel_floor.rs`.
- **`fusermount3` must be on `PATH`.** The `fuse3` crate does not link libfuse; its `unprivileged` feature mounts through the `fusermount3` binary. No minimum version is checked. If a future change needs one, a `fusermount3 --version` probe is the place to add it.
- **MVP-shape note on `FUSE_PASSTHROUGH`.** The kernel-floor check is the binding commitment. The runtime use of `FUSE_PASSTHROUGH` itself is **not implemented at MVP** — the `fuse3 = "0.10"` crate this repo builds on does not expose the `FUSE_DEV_IOC_BACKING_OPEN` ioctl path (the `fuser` crate has passthrough support), and the ioctl requires `CAP_SYS_ADMIN` on the FUSE daemon, which the unprivileged-mount design here cannot grant without a security-model change. Hydrated-file reads therefore go through the userspace `read` handler (one extra IPC round-trip per `open`, plus pread on the cache FD per `read(2)`). This is correct, not broken — the user-visible behaviour is identical to passthrough; the cost is extra context switches and IPC traffic. The kernel-floor refusal exists so adding real passthrough later doesn't need a runtime compatibility branch. Re-evaluation triggers, in any order: (a) upstream `Sherlock-Holo/fuse3` lands passthrough APIs; (b) the security model splits into a `CAP_SYS_ADMIN`-bearing privsep helper + an unprivileged main; (c) the design decides a single-binary setcap is acceptable.
- **One IPC contract surface.** The Phase-2 hydration verbs the co-daemon currently consumes are listed under *Cross-repo contract* below. Phase 2 does not invent new verbs unilaterally. If a verb is missing, file an issue on the engine repo, not here.
- **No `--respawn` of a crashed co-daemon by default.** The user explicitly chose to mount. No respawn logic exists in `run.rs` / `main.rs`.
- **No mount-already-exists auto-resolution.** Refuse at startup and ask the user to clear with `fusermount3 -u`.
- **No running as root.** Refuse with an explicit error; mount is per-user. `run.rs` checks `geteuid() == 0` and exits 1.
- **`cargo test`** (in a FUSE-enabled environment, e.g. `--cap-add=SYS_ADMIN` in a container) is the gate. No semgrep, gitleaks, codecov, trivy, clippy baselines.
- **No CI policing.** The dev loop is `cargo test`. What runs: `ci.yml` runs `cargo build` and `cargo test` on push/PR, and its check is required to merge into `main`; security scanning (`security.yml` running `cargo audit`, plus CodeQL, both on push/PR/schedule) is advisory, not a required check; `release.yml` runs the tests and builds the release tarballs when a `v*` tag is pushed.
- **No IDs, dates, or version numbers** in commit messages, file names, or document content. Describe what a thing is, not when it was filed or which release ships it.
- **Doc surface is bounded.** Shared docs are this file, `README.md`, `CLOSED.md`. The work queue lives in GitHub issues (`gh issue list -R gkrost/unidrive-mount-linux`). Per-crate `README.md` files are permitted; ADRs under `docs/adr/` if a decision is load-bearing enough to outlive memory.

## Output token management

- **Write long outputs to disk.** For long analysis or ticketing sessions, write outputs (tickets, summaries, audits) to files rather than emitting them inline to chat.
- **Keep chat updates concise.** Offload verbose content (logs, full ticket bodies, large diffs) to disk and reference their paths.

## How to work

1. List open work: `gh issue list -R gkrost/unidrive-mount-linux`. Pick the first item that isn't blocked.
2. Read three nearby source files before writing. The existing patterns are the style guide.
3. **Pre-execution sanity check.** If the work goes beyond the issue itself — scope expansion, deletion of a user-facing feature, new abstraction not already approved, IPC verb invention — surface it and pause for confirmation before executing. Plan approval doesn't cover sideband cuts.
4. Make the change. Run `cargo test`. Iterate.
5. When the change lands, append a one-paragraph entry to `CLOSED.md` and close the issue in the same commit. One commit, one item.
6. If you discover a new piece of work, open a new issue (`gh issue create -R gkrost/unidrive-mount-linux`) rather than carrying it in-session.

## Verification

- **Do not rely on summaries.** Verify load-bearing claims (kernel-floor behaviour, IPC wire format, FUSE_PASSTHROUGH ioctl invocation) with a full pass before reporting.
- **Re-verify everything on red flags.** If review flags a fabricated `fuse3` API call or wrong IPC field name, treat it as a signal to re-verify the *whole artifact*, not just the called-out line.
- **Check sibling-repo state.** The IPC contract lives in `../universal-drive-core/`. Before claiming a verb works against the canonical contract, run `git -C ../universal-drive-core fetch origin && git -C ../universal-drive-core log main..origin/main` to confirm the sibling mirror isn't stale.

## What lives where

- `mount/` — Phase 2 crate. `src/main.rs` entry point, `fuse3` filesystem impl in `src/fuse_fs.rs`, `IpcClient` over UDS in `src/ipc.rs`, `ReconnectingIpcClient` wrapper in `src/reconnect.rs`, extra connections for read-only opens in `src/read_lanes.rs`, change-event stream in `src/subscribe.rs` and `src/view_refresh.rs`, kernel-floor check in `src/kernel_floor.rs`, profile-lock acquisition in `src/profile_lock.rs`, crash-recovery scanner in `src/cache_scanner.rs`.
- `kio/` — Phase 3 crate (planned, not yet present). Dolphin `.desktop` ServiceMenus, D-Bus shim, icon-overlay refresh land here when Phase 3 starts.
- `docs/adr/` — architectural decisions, added on demand.

## Cross-repo contract

The verbs the co-daemon consumes (JSON-line over UDS), after the `hello` / `hello.proof` handshake that opens every connection (`src/ipc_auth.rs`):

Phase-2 hydration verbs:

- `hydration.open_read(handle_id, path)` — open a path for read; triggers hydrate on cache miss; the co-daemon reads only `cache_path` from the reply (the `handle_id` is a co-daemon-allocated request argument, not returned).
- `hydration.open_write` — fired at FUSE RELEASE and at `fsync` on a written file, after a bare `truncate(path)`, after `mknod`, and by the crash-recovery scanner; triggers upload of the cache file.
- `hydration.open_write_begin` — declares a write-side open without downloading (used by `O_TRUNC` opens and a bare `truncate(path)` to size 0; a bare truncate to any other size goes through `open_read`).
- `hydration.close_handle` — fired at FUSE RELEASE; releases the JVM's connection-scoped open-set entry.
- `hydration.hydrate`, `hydration.dehydrate` — explicit download and explicit free (`busy` if a handle is open). `IpcClient` has methods for both, but nothing in the mount calls them.
- `hydration.subscribe` — long-lived NDJSON event stream. The co-daemon acts on `view.invalidated` (drops the cached attributes of the named paths and of everything below them; all of them for `full`), on `lost` and after a gap in the stream (all of them); other events are only traced.
- `hydration.last_synced(path)` — watermark query for crash-recovery cache scan.
- `hydration.list(prefix)` — direct-children listing for `lookup`/`getattr`/`readdir`.

Daemon verb:

- `daemon.status` — its `quota` object feeds `statfs`.

Namespace verbs:

- `hydration.mkdir(path)` — directory creation.
- `hydration.unlink(path)` — file deletion (the co-daemon also evicts the local cache entry).
- `hydration.rmdir(path)` — directory deletion (the co-daemon also evicts the local cache subtree).
- `hydration.create(handle_id, path)` — empty-file materialisation for FUSE `create` / `mknod`.
- `hydration.rename(old_path, new_path)` — file/directory rename, with distinct typed errors for `old_path_not_found`, `new_parent_not_found`, `new_path_exists`.

Canonical contract: `../universal-drive-core/core/app/hydration/src/main/kotlin/org/krost/unidrive/hydration/HydrationIpcHandler.kt`. Field names, error codes, and wire shape are defined there.

## Build and run locally

```bash
cargo build --release
cargo test                                # the gate
./target/release/unidrive-mount --mount <path> --ipc <socket> --cache <profile cache folder> \
  --ipc-token-file <ipc.token> --profile <name>
```

The binary expects a running engine daemon, its UDS socket path passed via `--ipc`, and the profile's token file; without the token it exits with 1. `unidrive -p <name> mount <path>` with `UNIDRIVE_MOUNT_BIN` set to the built binary fills in all of these.

## Commit etiquette

- Conventional Commits style — see recent `git log` for examples.
- One issue per commit. The `CLOSED.md` append and the issue close land in the same commit as the code change.
- No IDs, dates, or version-number references in new commits, file names, or document body — describe work, not tickets.
- **Split commits cleanly.** Stage hunks explicitly (`git add -p`) rather than `git add .` when working across mixed concerns (e.g. docs vs. code vs. deletions).

## Design constraints (not tickets)

Some constraints bind only when future work happens — they have no current actionable item, but must not be silently forgotten. File them as `design-constraint`-labelled issues on this repo: the rule, the anchor it binds, and the trigger condition.

## What not to do

- **Don't add Windows or macOS support code.** Linux only, kernel 6.9+ only. The Windows desktop surface lives elsewhere (Cloud Files API placeholders) per the engine repo's multi-platform ADR.
- **Don't host non-FUSE features.** Auth, sync, provider logic, OAuth flows belong in the JVM daemon. This binary is FUSE + IPC + cache, nothing more.
- **Don't reach into the engine repo and modify it.** If a contract change is needed, file an issue on `gkrost/universal-drive-core` and stop here. Cross-repo edits in the same session are out.
- **Don't invent IPC verbs unilaterally.** The contract is owned by the JVM-side `HydrationIpcHandler.kt`. New verbs need an engine-repo issue first.
- **Don't add rustdoc comments where the existing code has none.** The code is the spec.
- **Don't auto-restart a crashed co-daemon.** Explicit user re-mount only.
- **Don't introduce a fallback for kernels < 6.9.** No `if has_passthrough { … } else { read_via_userspace }` runtime branch. The kernel-floor check (exit `EX_CONFIG` below 6.9) is the commitment; the read path is a single shape — userspace pread on the cache FD — at MVP, see the `FUSE_PASSTHROUGH` MVP-shape note above. A future passthrough implementation replaces the userspace shape; it does not stand alongside it.
- **Don't sync-scan the FUSE mount from the engine side.** The engine learns about written content only via `hydration.open_write`. The cache tree is not in any sync_root.
- **Ask before deleting things you don't recognize.** Unfamiliar files, scripts, branches, or config sections may be in-progress work or load-bearing in a way that isn't obvious. Investigate or ask; don't sweep.

## Work-queue discipline in one line

If it isn't an open issue on this repo, it isn't going to happen. Open one or drop it.
