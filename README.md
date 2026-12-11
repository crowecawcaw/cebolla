# peppercorn

Implement one small async Rust trait; get an OS-native "cloud files"
integration: files appear in Finder, download on demand, and local edits are
pushed back.

Status: prototype. macOS (File Provider) works; Windows (Cloud Files API) and
Linux are not started.

## Using it

Pick the trait that matches how your storage addresses things.

**By path** (S3, WebDAV, SFTP, a directory): implement `PathBackend` and wrap
it in `ByPath`, which gives the OS identifiers that survive renames.

```rust
use peppercorn::{path::{ByPath, DirEntry, PathBackend}, Config, Content, Metadata, Page, Reader, Result};
use std::ops::Range;

struct MyStore { /* ... */ }

impl PathBackend for MyStore {
    async fn stat(&self, path: &str) -> Result<Metadata> { /* ... */ }
    async fn list(&self, dir: &str, cursor: Option<String>) -> Result<Page<DirEntry>> { /* ... */ }
    async fn read(&self, path: &str, range: Option<Range<u64>>) -> Result<Reader> { /* ... */ }
    // Optional (without them the drive is read-only):
    // create_dir, write, rename, remove, watch
}

fn main() {
    let config = Config::new("account-1", "My Drive");
    peppercorn::run(config, |config| async move { Ok(ByPath::new(MyStore::connect().await?, &config)) });
}
```

**By stable id** (Google Drive, Dropbox, OneDrive, a database): implement
`Backend` directly. Its methods take an opaque `ItemId` you choose, which has
to stay the same when an item is renamed or moved. In return, renames made on
the remote by someone else arrive as renames rather than delete-and-recreate.

Either way:

- Methods are `async fn`s, run on a Tokio runtime the library owns. When the
  OS cancels a read, its future is dropped; writes run to completion.
- `read` returns any Tokio `AsyncRead`; the library reports download progress
  from the bytes that flow through it.
- Uploads arrive as a `Content`: a local file with a known length, readable
  more than once, with a path for SDKs that upload from disk.
- `list` is paged. Return `Page::all(items)` if your storage is not.
- Remote changes are found by re-listing the directories the OS has looked at
  and diffing, every `Config::poll_interval`. A `Backend` with a real change
  feed can implement `changes` instead, and one with a push channel can call
  `Notifier::changed()` to be asked right away.

## Examples

- [`examples/s3drive`](examples/s3drive): an S3 bucket as a drive, using the
  AWS SDK. A `PathBackend`, about 200 lines. Its tests run against an
  in-memory S3 look-alike (`cargo test -p s3drive`).
- [`crates/peppercorn/examples/dirfs.rs`](crates/peppercorn/examples/dirfs.rs):
  a local directory (`~/PeppercornDemo`) served as if it were remote. A
  `Backend`, with inode numbers as ids.

## macOS

macOS only loads a File Provider from a signed app extension inside an app
bundle. `peppercorn-bundle` builds that from a single binary: the same
executable is the app (registers the drive) and the extension (serves it).

```sh
cargo build --target aarch64-apple-darwin -p s3drive
cargo run -p peppercorn-bundle -- \
    --bin target/aarch64-apple-darwin/debug/s3drive \
    --name S3Drive --bundle-id com.example.s3drive \
    --team <TEAMID> --identity "Developer ID Application: ..." \
    --out target
APP=target/S3Drive.app/Contents/MacOS/s3drive
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... $APP configure --bucket my-bucket
$APP run          # register, then stay running as the drive's agent
$APP status       # domains, and whether macOS has them enabled
$APP unregister
```

`run` is the normal mode. macOS stops the extension whenever it is idle, so
the app stays alive and wakes it every `poll_interval` to look for remote
changes. `register` only adds the domain and exits.

Things macOS insists on:

- The user has to turn the provider on once (System Settings > General >
  Login Items & Extensions > File Providers). Until then `status` shows
  `enabled=false` and the folder does not respond.
- The app must be started by LaunchServices for `fileproviderd` to accept it.
  Running the binary from a shell is handled: it relaunches itself via `open`.
- The first time another app (a terminal, say) touches the folder, macOS asks
  the user whether that app may access it.
- The backend runs inside the sandboxed extension: outbound network is
  allowed, arbitrary file access is not, and it does not see the app's
  environment. `Config::shared_dir()` is a directory both processes can use
  (inside the app group container), for settings the app collects.
- Access is approved per domain and per app. A terminal that has not been
  approved for a new domain blocks on opening the folder, with no error.
- Unregister a domain before replacing the app bundle it belongs to.

Requirements: Swift compiler (Xcode or Command Line Tools) at build time, and
a signing identity.

Extension logs: `log stream --predicate 'process == "<binary name>"'`.

## How it behaves

- What the OS has been shown is saved to disk (in the extension's container),
  so restarts are invisible and changes made while nothing was running are
  picked up on the next start.
- If that snapshot is lost, the library asks macOS to re-import the domain and
  matches the replayed items to existing ones by name.
- Remote edits to an already-downloaded file reach disk a few seconds after
  they are detected; macOS schedules the re-download itself.

## Known gaps

Design questions the interface does not answer yet:

- **No preconditions on writes.** A local write replaces whatever is on the
  remote, and `ByPath` checks "name is free" with a `stat` before writing.
  `write`/`remove` want an expected version (If-Match) and a conflict error.
- **`read` cannot pin a version**, so a file fetched in several ranges
  (Windows) could mix two versions; it also costs a `stat` per download.
- **One mount per binary.** `run` owns `main` and the command line; several
  accounts, or a GUI app, need a `serve` / mount-management split.
- **Read-only is all-or-nothing** (`Metadata::read_only`), and the root is
  always writable.
- **Names** are passed to the OS as they are: no handling of duplicates,
  case-insensitive clashes or characters an OS forbids.
- `Error` has no quota, authentication or conflict variants.

Implementation:

- Polling a path backend costs one listing per directory the OS has opened,
  per interval. A recursive listing or a change feed for `PathBackend` would
  fix that.
- `read` ranges are in the trait for Windows; macOS always asks for whole files.
- Upload progress is not reported (download progress is).
- State is JSON rewritten in full on every change.
- Symlinks are not synced.
- The S3 example uploads and copies in one request (5 GiB limit) and has only
  been run against the in-repo fake, not against AWS.

## Layout

- `crates/peppercorn/src/lib.rs`: public API (`Backend`, `Config`, `run`).
- `crates/peppercorn/src/path.rs`: `PathBackend` and the `ByPath` adapter.
- `crates/peppercorn/src/engine.rs`: platform-independent core (snapshot, change log).
- `crates/peppercorn/src/macos/`: File Provider backend; `shim.swift` is compiled by `build.rs`.
- `crates/peppercorn-bundle`: packaging and signing.
- `examples/s3drive`: the S3 example application.
