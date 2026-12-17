# IPC contract corpus

Golden request/reply fixtures for the daemon's IPC wire, replayed by `IpcContractCorpusTest`.
`MANIFEST.sha256` lists the SHA-256 of every fixture (`sha256sum` format, paths relative to this
directory, sorted bytewise). `IpcContractManifestTest` fails when a fixture changes, appears or
disappears without the manifest being updated.

## Vendoring (consumers)

1. Copy this directory (every fixture plus `MANIFEST.sha256`) into your repo at a pinned
   universal-drive-core commit; record that commit next to the copy.
2. Verify the copy in your CI: `cd <your copy> && sha256sum --check MANIFEST.sha256`. A changed or
   missing fixture fails. A fixture in the copy but absent from the manifest is not seen by
   `sha256sum`; compare `find . -type f ! -name MANIFEST.sha256 ! -name README.md -printf '%P\n' | LC_ALL=C sort`
   with the manifest's paths.
3. To update, re-copy the directory from a newer universal-drive-core commit and re-run the check.
   Fixture lines are LF-terminated; keep LF on checkout.

## Maintainers

After changing a fixture, regenerate the manifest from this directory (GNU `find` and `xargs`):

```
find . -type f ! -name MANIFEST.sha256 ! -name README.md -printf '%P\n' | LC_ALL=C sort | xargs -d '\n' sha256sum > MANIFEST.sha256
```
