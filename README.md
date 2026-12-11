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
  more than once, with a path for SDKs that upload from disk. Call
  `content.report_progress(bytes)` as parts go out and the OS's progress bar
  and the status follow; otherwise an upload jumps from nothing to done.
- `list` is paged. Return `Page::all(items)` if your storage is not.
- Remote changes are found by re-listing the directories the OS has looked at
  and diffing, every `Config::poll_interval`. A `Backend` with a real change
  feed can implement `changes` instead, and one with a push channel can call
  `Notifier::changed()` to be asked right away.
- Errors tell the OS what to do next. `Unavailable` means "retry later";
  `Unauthenticated` and `QuotaExceeded` make it hold work back until a call
  succeeds again, and show up in the status as needing the user's attention.

## Status

For the app's own UI (a menu bar icon, a sync window), any process of the
application can ask what the mount is doing:

```rust
let status = peppercorn::status(&config);
status.state();        // Idle, Syncing, Offline or NeedsAttention
status.uploading();    // files, bytes_done, bytes_total (same for downloading())
status.transfers;      // what the backend is reading or writing right now
status.pending;        // what the OS has queued, with its error if it is stuck
status.failures;       // per-item calls that failed and have not succeeded since
status.problem;        // what is wrong with the backend as a whole, if anything
status.last_checked;   // when remote changes were last looked for
status.known;          // files, folders and bytes the OS has been shown

let _watcher = peppercorn::watch_status(&config, |status| update_icon(status.state()));
```

The serving process keeps a small file up to date and these read it, so they
are cheap and need no connection to it. `s3drive watch` prints the status as
it changes. What it looks like, and anything specific to your storage (quota,
account), is yours to add.

## Examples

- [`examples/s3drive`](examples/s3drive): an S3 bucket as a drive, using the
  AWS SDK. A `PathBackend`, about 550 lines. Files above a part size (8 MiB)
  move in parts, several at a time: multipart upload, multipart copy for
  renames, ranged GETs for downloads (pinned to one version with If-Match),
  so there is no 5 GiB limit. Its tests (`cargo test -p s3drive`)
  run against a local [RustFS](https://github.com/rustfs/rustfs) server, which
  they start and stop themselves: put the `rustfs` binary on `PATH`, at
  `target/tools/rustfs`, or point `RUSTFS_BIN` at it.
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
$APP status       # what the drive is doing; domains, and whether macOS has them enabled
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
- `Error` has no conflict variant (it comes with write preconditions).

Implementation:

- Polling a path backend costs one listing per directory the OS has opened,
  per interval. A recursive listing or a change feed for `PathBackend` would
  fix that.
- `read` ranges are in the trait for Windows; macOS always asks for whole files.
- `Status::pending` is macOS's own queue, which it refreshes at its own pace
  and caps in size; `transfers` and `failures` are exact.
- `watch_status` checks the status file twice a second rather than being notified.
- The `status` command relaunches the app through LaunchServices; run in a
  tight loop it makes macOS restart the extension. Use `peppercorn::status`.
- State is JSON rewritten in full on every change.
- Symlinks are not synced.
- The S3 example has been run against RustFS, not against AWS itself. Part
  size and parallelism are fixed (8 MiB, 8 uploads and 6 downloads in flight
  per file) rather than tuned to the connection. An upload cut off when the
  extension is killed leaves its parts on S3 until a lifecycle rule removes
  them.

## Layout

- `crates/peppercorn/src/lib.rs`: public API (`Backend`, `Config`, `run`).
- `crates/peppercorn/src/path.rs`: `PathBackend` and the `ByPath` adapter.
- `crates/peppercorn/src/engine.rs`: platform-independent core (snapshot, change log).
- `crates/peppercorn/src/status.rs`: the status report and the monitor that fills it in.
- `crates/peppercorn/src/macos/`: File Provider backend; `shim.swift` is compiled by `build.rs`.
- `crates/peppercorn-bundle`: packaging and signing.
- `examples/s3drive`: the S3 example application.
