//! The engine's IPC contract corpus, vendored at
//! `tests/fixtures/ipc-contract` from the universal-drive-core commit recorded
//! in `tests/fixtures/ipc-contract.commit` (refreshed by
//! `scripts/vendor-ipc-corpus.sh`), drives the fake-daemon tests: the copy is
//! verified against its manifest, verb coverage is checked against the verbs
//! `mount/src` actually sends, and every corpus reply to a mount verb must
//! parse through the mount's IPC client.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use sha2::{Digest, Sha256};
use support::fake_jvm::{replies, FakeJvm};
use unidrive_mount::ipc::{IpcClient, IpcError};
use unidrive_mount::ipc_auth::IpcAuth;
mod support;

const PROFILE: &str = "p";

fn corpus_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ipc-contract")
}

fn commit_file() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/ipc-contract.commit")
}

/// One request/reply pair of a session file, with the reply's raw line for
/// feeding the fake daemon.
struct Pair {
    session: String,
    request: serde_json::Value,
    reply: serde_json::Value,
    reply_line: String,
    verb: String,
}

/// Parse one corpus NDJSON file into pairs. A line with a `verb` opens a pair,
/// the next line with an `ok` closes it. Lines with an `event` belong to a
/// subscribe stream and do not break the pairing; a request without a verb
/// (the daemon's `missing_verb` refusal probe, e.g. `{"id":1}`) pairs with its
/// reply but carries no verb.
fn file_pairs(rel: &str, text: &str) -> Vec<Pair> {
    let mut out = Vec::new();
    let mut pending: Option<(serde_json::Value, String)> = None;
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let v: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|e| panic!("{rel}: not JSON: {e}: {line}"));
        if v.get("verb").is_some() {
            pending = Some((v, line.to_string()));
        } else if v.get("event").is_some() {
            continue;
        } else if v.get("ok").is_some() {
            if let Some((req, _)) = pending.take() {
                let verb = req.get("verb").and_then(|x| x.as_str()).unwrap_or("").to_string();
                out.push(Pair {
                    session: rel.to_string(),
                    request: req,
                    reply: v,
                    reply_line: line.to_string(),
                    verb,
                });
            }
        } else {
            // A request without a verb: keep the pairing slot busy so its
            // `missing_verb` reply is consumed as the reply of this request.
            pending = Some((v, line.to_string()));
        }
    }
    out
}

/// Every pair of the vendored sessions, in session order.
fn session_pairs() -> Vec<Pair> {
    let sessions = corpus_dir().join("sessions");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&sessions)
        .expect("sessions directory")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|e| e == "ndjson"))
        .collect();
    files.sort();
    files
        .iter()
        .flat_map(|p| {
            let rel = format!("sessions/{}", p.file_name().unwrap().to_string_lossy());
            let text = std::fs::read_to_string(p).expect("read session");
            file_pairs(&rel, &text)
        })
        .collect()
}

/// The verbs the mount's client sends, read from `mount/src` at test time.
/// Every request literal is written `"verb": "<name>"` inside a `json!` macro,
/// so scanning for that shape keeps this test true when a verb is added to the
/// client — a hand-pinned list could silently go stale. (A verb name built
/// dynamically would be missed by the scan; there is none today.)
fn mount_verbs_from_src() -> BTreeSet<String> {
    fn visit(dir: &Path, out: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).expect("mount/src") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                visit(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).expect("read source");
                let mut from = 0;
                while let Some(i) = text[from..].find("\"verb\"") {
                    let after = text[from + i + "\"verb\"".len()..].trim_start();
                    if let Some(s) = after
                        .strip_prefix(':')
                        .and_then(|s| s.trim_start().strip_prefix('"'))
                    {
                        if let Some(end) = s.find('"') {
                            out.insert(s[..end].to_string());
                        }
                    }
                    from += i + "\"verb\"".len();
                }
            }
        }
    }
    let mut out = BTreeSet::new();
    visit(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut out);
    out
}

/// The handshake verbs: answered by the fake daemon's own auth logic and
/// covered by `ipc_auth_handshake.rs`, not by session pairs.
const HANDSHAKE_VERBS: [&str; 2] = ["hello", "hello.proof"];

/// Verbs the mount sends that the engine's corpus sessions do not cover yet
/// (they exist there only as per-verb fixtures, not as session pairs — a gap
/// reported to the engine). Asserted to shrink: if a corpus session starts
/// covering one of these, this test fails until the entry is removed and the
/// reply parsing below picks the verb up.
const CORPUS_GAPS: [&str; 2] = ["hydration.close_handle", "hydration.last_synced"];

/// Invariant: every fixture in the vendored copy matches its manifest SHA-256,
/// and the copy's file list is exactly the manifest's paths — a file in the
/// copy but absent from the manifest is invisible to `sha256sum --check` —
/// while the recorded engine commit is a full lowercase hex sha. This is the
/// corpus README's "Vendoring (consumers)" step 2, as a test.
#[test]
fn corpus_copy_matches_its_manifest() {
    let dir = corpus_dir();
    let manifest = std::fs::read_to_string(dir.join("MANIFEST.sha256")).expect("MANIFEST.sha256");
    let mut manifest_paths = BTreeSet::new();
    for line in manifest.lines().filter(|l| !l.is_empty()) {
        let (hex, path) = line
            .split_once("  ")
            .unwrap_or_else(|| panic!("manifest line is not sha256sum format: {line}"));
        assert_eq!(hex.len(), 64, "manifest digest length: {line}");
        assert!(
            hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
            "manifest digest is lowercase hex: {line}"
        );
        let bytes = std::fs::read(dir.join(path))
            .unwrap_or_else(|e| panic!("fixture {path}: {e}"));
        let got: String = Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(got, hex, "fixture {path} does not match the manifest");
        assert!(manifest_paths.insert(path.to_string()), "duplicate manifest path: {path}");
    }
    assert!(
        manifest_paths.len() > 100,
        "the manifest is suspiciously short: {}",
        manifest_paths.len()
    );

    let mut files = BTreeSet::new();
    collect_files(&dir, &dir, &mut files);
    files.remove("MANIFEST.sha256");
    files.remove("README.md");
    assert_eq!(
        files, manifest_paths,
        "file list differs from the manifest (a file in the copy but absent from the manifest is not seen by sha256sum)"
    );

    let commit = std::fs::read_to_string(commit_file()).expect("ipc-contract.commit");
    let commit = commit.trim();
    assert_eq!(commit.len(), 40, "recorded engine commit is a full sha: {commit}");
    assert!(
        commit.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "recorded engine commit is lowercase hex: {commit}"
    );
}

fn collect_files(dir: &Path, base: &Path, out: &mut BTreeSet<String>) {
    for entry in std::fs::read_dir(dir).expect("read corpus dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_files(&path, base, out);
        } else {
            let rel = path.strip_prefix(base).expect("relative path").to_string_lossy();
            out.insert(rel.into_owned());
        }
    }
}

/// Invariant: every verb the mount's client sends appears as a request verb in
/// the vendored sessions — except the handshake verbs (own handshake tests) and
/// the named, shrink-only corpus gaps.
#[test]
fn every_verb_the_mount_sends_is_covered_by_the_corpus() {
    let mount_verbs = mount_verbs_from_src();
    assert!(mount_verbs.len() >= 10, "verb scan found too little: {mount_verbs:?}");
    for verb in HANDSHAKE_VERBS {
        assert!(mount_verbs.contains(verb), "verb scan missed the handshake literal {verb}");
    }
    for gap in CORPUS_GAPS {
        assert!(mount_verbs.contains(gap), "stale CORPUS_GAPS entry {gap}: the mount does not send it");
    }

    let session_verbs: BTreeSet<String> =
        session_pairs().into_iter().map(|p| p.verb).filter(|v| !v.is_empty()).collect();

    // The gap list can only shrink: a corpus session covering a gap verb fails
    // this assert until the entry is removed (and the reply parsing driven).
    for gap in CORPUS_GAPS {
        assert!(
            !session_verbs.contains(gap),
            "the corpus sessions now cover {gap}: remove it from CORPUS_GAPS and drive its replies in the parse test"
        );
    }
    for verb in &mount_verbs {
        if HANDSHAKE_VERBS.contains(&verb.as_str()) || CORPUS_GAPS.contains(&verb.as_str()) {
            continue;
        }
        assert!(session_verbs.contains(verb), "mount verb {verb} has no corpus session pair");
    }
}

/// The exact request fields the mount's client method sends per verb; a corpus
/// request must carry exactly this set (plus `open_write_begin`'s optional
/// `handle_id`) or the pair is a request shape the mount never sends.
fn client_request_fields(verb: &str) -> Option<Vec<&'static str>> {
    Some(match verb {
        "daemon.status" | "hydration.subscribe" => vec![],
        "hydration.create" => vec!["handle_id", "path"],
        "hydration.dehydrate" | "hydration.hydrate" | "hydration.mkdir"
        | "hydration.rmdir" | "hydration.unlink" => vec!["path"],
        "hydration.list" => vec!["prefix"],
        "hydration.open_read" => vec!["handle_id", "path"],
        "hydration.open_write" => vec!["handle_id", "path", "cache_path"],
        "hydration.open_write_begin" => vec!["path"],
        "hydration.rename" => vec!["old_path", "new_path"],
        _ => return None,
    })
}

/// Extra corpus request fields beyond the mount's shape, mapped to the stated
/// skip reason. An unclassified shape panics: a new corpus shape must be
/// consciously matched to a client method or consciously skipped here.
fn skip_reason(verb: &str, extra: &[String]) -> String {
    let fields: Vec<&str> = extra.iter().map(String::as_str).collect();
    match (verb, fields.as_slice()) {
        ("hydration.open_read", ["async"] | ["async", "stream"] | ["stream"]) =>
            "the mount's open_read is the synchronous shape; the engine's async/stream open \
             (capabilities hydration.open_read_async / hydration.open_read_stream) is a shape \
             the mount never sends"
                .into(),
        ("hydration.rmdir", ["recursive", "sweep_id"]) =>
            "sweep-mode rmdir belongs to the engine's delete sweep; the mount's rmdir sends \
             only path"
                .into(),
        ("hydration.unlink", fields)
            if fields.iter().all(|f| matches!(*f, "sweep_id" | "sweep_total" | "permanent")) =>
            "sweep-bookkeeping unlink is the engine CLI's shape; the mount's unlink sends only \
             path"
                .into(),
        (v, e) => panic!("unclassified corpus request shape for {v}: extra fields {e:?}"),
    }
}

/// Call the mount's client method for `verb`, with arguments taken from the
/// corpus request line. Normalised to `Result<(), IpcError>`: the payload is
/// asserted on by the caller only through error classification.
async fn call_client(verb: &str, req: &serde_json::Value, c: &mut IpcClient) -> Result<(), IpcError> {
    let arg = |k: &str| req[k].as_str().unwrap_or_else(|| panic!("corpus request lacks {k}"));
    match verb {
        "daemon.status" => c.daemon_status().await.map(|_| ()),
        "hydration.create" => c.create(arg("handle_id"), arg("path")).await.map(|_| ()),
        "hydration.dehydrate" => c.dehydrate(arg("path")).await,
        "hydration.hydrate" => c.hydrate(arg("path")).await,
        "hydration.list" => c.list(arg("prefix")).await.map(|_| ()),
        "hydration.mkdir" => c.mkdir(arg("path")).await,
        "hydration.open_read" => c.open_read(arg("handle_id"), arg("path")).await.map(|_| ()),
        "hydration.open_write" => c
            .open_write(arg("handle_id"), arg("path"), arg("cache_path"))
            .await
            .map(|_| ()),
        "hydration.open_write_begin" => {
            let handle_id = req.get("handle_id").and_then(|v| v.as_str());
            c.open_write_begin(arg("path"), handle_id).await.map(|_| ())
        }
        "hydration.rename" => c.rename(arg("old_path"), arg("new_path")).await,
        "hydration.rmdir" => c.rmdir(arg("path")).await,
        "hydration.subscribe" => c.subscribe().await,
        "hydration.unlink" => c.unlink(arg("path")).await,
        other => panic!("call_client has no method wired for {other}"),
    }
}

/// Invariant: for every session pair whose verb the mount's client sends (and
/// whose request shape the mount actually sends), the corpus reply parses
/// through the mount's client method for that verb — an `Ok`, or a parsed
/// refusal (`ServerError` carrying the daemon's error token; `Busy` for
/// `busy`) for an `ok:false` reply. Never `Malformed`.
#[tokio::test]
async fn every_corpus_reply_to_a_mount_verb_is_parsed_by_the_mount() {
    let mount_verbs = mount_verbs_from_src();
    let mut tested = 0usize;
    let mut skipped: Vec<String> = Vec::new();
    for p in session_pairs() {
        let verb = p.verb.clone();
        if verb.is_empty() || !mount_verbs.contains(&verb) {
            continue;
        }
        let allowed = client_request_fields(&verb)
            .unwrap_or_else(|| panic!("no client request shape known for {verb}"));
        let optional: &[&str] =
            if verb == "hydration.open_write_begin" { &["handle_id"] } else { &[] };
        let fields: Vec<String> = p
            .request
            .as_object()
            .map(|o| o.keys().filter(|k| *k != "verb").cloned().collect())
            .unwrap_or_default();
        let missing: Vec<String> = allowed
            .iter()
            .filter(|f| !fields.contains(&f.to_string()))
            .map(|f| f.to_string())
            .collect();
        let extra: Vec<String> = fields
            .iter()
            .filter(|f| !allowed.contains(&f.as_str()) && !optional.contains(&f.as_str()))
            .cloned()
            .collect();
        if !missing.is_empty() {
            skipped.push(format!(
                "{}, {}: corpus request lacks {missing:?}, which the mount always sends",
                p.session, verb
            ));
            continue;
        }
        if !extra.is_empty() {
            skipped.push(format!("{}, {}: {}", p.session, verb, skip_reason(&verb, &extra)));
            continue;
        }

        let jvm = FakeJvm::spawn_v2(replies(&[(verb.as_str(), p.reply_line.as_str())]), PROFILE).await;
        let mut c = IpcClient::connect_auth(&jvm.socket_path, &IpcAuth::new(Some(jvm.token_file()), PROFILE))
            .await
            .unwrap_or_else(|e| panic!("{}, {}: client handshake failed: {e}", p.session, verb));
        let outcome = call_client(&verb, &p.request, &mut c).await;
        match outcome {
            Ok(_) => assert!(
                p.reply["ok"] == true,
                "{}, {}: client accepted, but the corpus reply is a refusal: {}",
                p.session, verb, p.reply_line
            ),
            Err(IpcError::Busy) => assert_eq!(
                p.reply["error"].as_str(),
                Some("busy"),
                "{}, {}: client saw busy, corpus reply is a different refusal: {}",
                p.session, verb, p.reply_line
            ),
            Err(IpcError::ServerError(token)) => {
                assert!(
                    p.reply["ok"] == false,
                    "{}, {}: client refused, but the corpus reply is ok:true: {}",
                    p.session, verb, p.reply_line
                );
                assert_eq!(
                    p.reply["error"].as_str(),
                    Some(token.as_str()),
                    "{}, {}: refusal token differs from the corpus reply: {}",
                    p.session, verb, p.reply_line
                );
            }
            Err(other) => panic!(
                "{}, {}: corpus reply did not parse through the mount's client ({other}): {}",
                p.session, verb, p.reply_line
            ),
        }
        jvm.shutdown().await;
        tested += 1;
    }
    assert!(tested > 50, "only {tested} corpus pairs driven — the filter collapsed");
    eprintln!("corpus pairs driven: {tested}, skipped (shapes the mount never sends): {}", skipped.len());
    for s in &skipped {
        eprintln!("  skipped: {s}");
    }
}

/// The contract level the corpus was vendored at. `daemon.status` is how the
/// engine announces it; when the corpus is refreshed to a newer level this pin
/// fails until it moves with the refresh.
const CONTRACT_LEVEL_AT_VENDORED_COMMIT: i64 = 38;

/// Invariant: the vendored corpus's `daemon.status` replies — the per-verb
/// fixture and every session pair — parse and carry exactly the contract level
/// of the commit the corpus was taken at.
#[test]
fn daemon_status_reply_of_the_corpus_parses_with_its_contract_level() {
    let mut fixture = session_pairs();
    let top = std::fs::read_to_string(corpus_dir().join("daemon.status.ndjson")).expect("fixture");
    fixture.extend(file_pairs("daemon.status.ndjson", &top));
    let status: Vec<&Pair> = fixture.iter().filter(|p| p.verb == "daemon.status").collect();
    assert!(status.len() > 20, "only {} daemon.status pairs in the corpus", status.len());
    for p in &status {
        assert_eq!(p.reply["ok"], true, "{}: daemon.status reply refused", p.session);
        assert_eq!(
            p.reply["contract_level"].as_i64(),
            Some(CONTRACT_LEVEL_AT_VENDORED_COMMIT),
            "{}: contract_level of the vendored corpus",
            p.session
        );
    }
}
