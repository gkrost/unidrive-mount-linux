#!/usr/bin/env bash
# Re-vendor the engine's IPC contract corpus into mount/tests/fixtures/ipc-contract
# at a pinned universal-drive-core commit, then verify the copy the way the
# corpus README's "Vendoring (consumers)" step 2 demands.
#
# Usage: scripts/vendor-ipc-corpus.sh <engine checkout> <commit>
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <engine checkout> <commit>" >&2
  exit 64
fi
engine=$1
commit=$2
src=core/app/cli/src/test/resources/ipc-contract
fixtures=$(cd "$(dirname "$0")/.." && pwd)/mount/tests/fixtures
corpus_dir=$fixtures/ipc-contract
commit_file=$fixtures/ipc-contract.commit

git -C "$engine" cat-file -e "${commit}^{commit}" ||
  { echo "ERROR: no commit ${commit} in ${engine}" >&2; exit 1; }
commit=$(git -C "$engine" rev-parse "${commit}^{commit}")

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# Stream the corpus tree at that commit; the archive members carry the $src
# prefix, which the strip removes. A worktree branch elsewhere is fine: the
# archive reads the pinned commit, not the checked-out one.
git -C "$engine" archive "$commit" -- "$src" | tar -x --strip-components=7 -C "$tmp"
[[ -f "$tmp/MANIFEST.sha256" ]] ||
  { echo "ERROR: archive of ${src} at ${commit} has no MANIFEST.sha256" >&2; exit 1; }

rm -rf "$corpus_dir"
mkdir -p "$fixtures"
cp -r "$tmp" "$corpus_dir"
printf '%s\n' "$commit" > "$commit_file"

# Verification. Every fixture must match its manifest hash, and the file list
# must be exactly the manifest's paths: a file in the copy but absent from the
# manifest is invisible to sha256sum --check.
cd "$corpus_dir"
if ! sha256sum --quiet --check MANIFEST.sha256; then
  echo "ERROR: vendored fixtures do not match MANIFEST.sha256" >&2
  exit 1
fi
actual=$(find . -type f ! -name MANIFEST.sha256 ! -name README.md -printf '%P\n' | LC_ALL=C sort)
expected=$(sed -E 's/^[0-9a-f]{64}  //' MANIFEST.sha256 | LC_ALL=C sort)
if [[ "$actual" != "$expected" ]]; then
  diff <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") | head -40 >&2 || true
  echo "ERROR: file list of the copy differs from MANIFEST.sha256" >&2
  exit 1
fi
echo "vendored ${src} at ${commit} into ${corpus_dir}"
