# cebolla

Implement one small async Rust trait; get an OS-native "cloud files"
integration: files appear in Finder or Explorer, download on demand, and local edits are
pushed back.

Prototype support covers macOS (File Provider), Windows (Cloud Files API)
and Linux (FUSE).

## Using it

Pick the trait that matches how your storage addresses things.

**By path** (S3, WebDAV, SFTP, a directory): implement `PathBackend` and wrap
it in `ByPath`, which gives the OS identifiers that survive renames.

```rust
use cebolla::{path::{ByPath, DirEntry, PathBackend}, Config, Content, Metadata, Page, Reader, Result};
use std::ops::Range;

struct MyStore { /* ... */ }

impl PathBackend for MyStore {
    async fn stat(&self, path: &str) -> Result<Metadata> { /* ... */ }
    async fn list(&self, dir: &str, cursor: Option<String>) -> Result<Page<DirEntry>> { /* ... */ }
    async fn read(&self, path: &str, range: Option<Range<u64>>) -> Result<Reader> { /* ... */ }
    // Optional (without them the drive is read-only):
    // create_dir, write, rename, remove, watch
}

async fn connect(config: Config) -> Result<ByPath<MyStore>> {
    Ok(ByPath::new(MyStore::connect().await?, &config))
}
```

**By stable id** (Google Drive, Dropbox, OneDrive, a database): implement
`Backend` directly. Its methods take an opaque `ItemId` you choose, which has
to stay the same when an item is renamed or moved. In return, renames made on
the remote by someone else arrive as renames rather than delete-and-recreate.

Either way:

- Methods are `async fn`s, run on a Tokio runtime the library owns. When the
  OS cancels a read on macOS or Windows, its future is dropped. Linux
  finishes the current FUSE request. Writes run to completion.
- `read` returns any Tokio `AsyncRead`; the library reports download progress
  from the bytes that flow through it.
- Uploads arrive as a `Content`: a local file with a known length, readable
  more than once, with a path for SDKs that upload from disk. Call
  `content.report_progress(bytes)` as parts go out and the OS's progress bar
  and the status follow; otherwise an upload jumps from nothing to done.
- `list` is paged. Return `Page::all(items)` if your storage is not.
- On macOS and Windows, remote changes are found by re-listing the directories the OS has looked at
  and diffing, every `Config::poll_interval`. A `Backend` with a real change
  feed can implement `changes` instead, and one with a push channel can call
  `Notifier::changed()` to be asked right away.
- Errors tell the OS what to do next. `Unavailable` means "retry later";
  `Unauthenticated` and `QuotaExceeded` make it hold work back until a call
  succeeds again, and show up in the status as needing the user's attention.

## Embedding Cebolla

Pass your backend factory to `serve_if_needed` at the
beginning of `main`, before parsing arguments or opening windows. It handles
OS launches of the File Provider extension and login worker. Ordinary
launches return immediately and leave the application in control.

```rust
async fn connect(config: cebolla::Config) -> cebolla::Result<MyBackend> {
    MyBackend::open(config.shared_dir()?).await
}

fn main() {
    let config = cebolla::Config::new("account-1", "My Drive").persistent(true);
    cebolla::serve_if_needed(&config, connect);
    // Start your application normally and pass it config.
}

async fn enable(config: cebolla::Config) -> cebolla::Result<cebolla::Mount> {
    cebolla::start(config, connect).await
}

async fn disable(mount: &cebolla::Mount) -> cebolla::Result<()> {
    mount.stop().await
}
```

- By default the worker lives in your process and owns its Tokio
  runtime. On macOS the system manages the File Provider extension separately.
  Use `.persistent(true)` for a supervised worker that outlives the host
  and starts again at user login. Install the executable in a stable location
  first. The OS may require approval.
- A repeated start attaches to the same session. Stop before changing its
  persistence or backend. Dropping a handle leaves the session running.
  `mount.is_running()?` checks worker liveness. Check `mount.status()` for
  connectivity and startup failures. The worker retries failed connections.
- A login worker runs the same executable with its own copy of the factory.
  Reconstruct the same domain and configuration at launch. Load credentials
  from durable storage. Captured objects, arguments and transient environment
  variables are not transferred to another process.
- `mount.stop().await?` or `cebolla::stop(&config).await?` stops syncing
  and removes login registration. On macOS and Windows this keeps the registered folder, local
  data, credentials and indexes. Use `cebolla::unregister(&config).await?`
  to remove the OS integration.
  A slow shutdown can time out. Retry stop after outstanding writes finish.

## Status

For the app's own UI (a menu bar icon, a sync window), any process of the
application can ask what the mount is doing:

```rust
let status = cebolla::status(&config);
status.state();        // Idle, Syncing, Offline or NeedsAttention
status.uploading();    // files, bytes_done, bytes_total (same for downloading())
status.transfers;      // what the backend is reading or writing right now
status.pending;        // what the OS has queued, with its error if it is stuck
status.failures;       // per-item calls that failed and have not succeeded since
status.problem;        // what is wrong with the backend as a whole, if anything
status.last_checked;   // when remote changes were last looked for
status.known;          // files, folders and bytes the OS has been shown

let _watcher = cebolla::watch_status(&config, |status| update_icon(status.state()));
```

The serving process keeps a small file up to date and these read it, so they
are cheap and need no connection to it. `s3drive watch` prints the status as
it changes. What it looks like, and anything specific to your storage (quota,
account), is yours to add.

## Examples

All examples accept `start` to serve in the foreground, `start --persistent`
to keep serving after exit, `status`, `stop` and `unregister`. The examples
own these commands. The library handles only its OS launch arguments.

The network examples store credentials in plain text in `Config::shared_dir()`.
Use disposable credentials and test data. Stop the worker before changing
settings. On macOS follow the [bundle instructions](#macos) with the
example's binary name and a distinct bundle ID. Run `configure` using the
bundled executable and launch domain commands through `open`.

- [Cached S3](examples/s3drive-cached) adds a versioned disk cache to the
  S3 backend. Try it to see range reads, concurrent downloads and eviction.
- [HTTP Drive](examples/httpdrive) pairs a stable-ID `Backend` with an
  Axum server. Try it to see two clients sync through a change feed.
- [GitHub Drive](examples/githubdrive) exposes a branch through `ByPath`.
  Browse a public repo or opt into commits on a disposable branch.
- [`examples/s3drive`](examples/s3drive): an S3 bucket as a drive, using the
  AWS SDK. A `PathBackend`, about 550 lines. Files above a part size (8 MiB)
  move in parts, several at a time: multipart upload, multipart copy for
  renames, ranged GETs for downloads (pinned to one version with If-Match),
  so there is no 5 GiB limit. Its tests (`cargo test -p s3drive`)
  run against a local [RustFS](https://github.com/rustfs/rustfs) server, which
  they start and stop themselves: put the `rustfs` binary on `PATH`, at
  `target/tools/rustfs`, or point `RUSTFS_BIN` at it.
- [`crates/cebolla/examples/dirfs.rs`](crates/cebolla/examples/dirfs.rs):
  a local directory (`~/CebollaDemo`) served as if it were remote. A
  `Backend`, with Unix inode numbers or Windows file IDs.

## Linux

Install FUSE 3 (for example, `sudo apt install fuse3` on Ubuntu). The user
needs access to `/dev/fuse` and permission to mount with `fusermount3`.
The Rust build needs no libfuse headers. Try the directory example in one
terminal and use the printed mount path in another.

```sh
cargo run -p cebolla --example dirfs -- start
# From another terminal, after closing any edited files
cargo run -p cebolla --example dirfs -- stop
```

The default mount is `$XDG_STATE_HOME/cebolla/<domain>/files` (normally under
`~/.local/state`). Use an absolute path to an empty directory outside the
backend's own tree to make it easier to find in a file manager.

```rust
let config = cebolla::Config::new("account-1", "My Drive")
    .mount_path(std::path::PathBuf::from(std::env::var_os("HOME").unwrap()).join("My Drive"));
let root = config.sync_root();
```

- Embedded mounts work without systemd. For `.persistent(true)`, install
  the executable at a stable path and call `serve_if_needed` with the same
  configuration at launch. Cebolla enables a systemd user service that runs
  `--cebolla-agent` at login and restarts it after failures. Startup returns
  an error if the user manager is unavailable. Both `stop` and `unregister`
  unmount and remove the service. The empty directory remains. The files
  are visible only while mounted.
- The owner can browse directories, read byte ranges, create, edit, move
  and delete items. Requests run serially. Listings are fetched on access
  and metadata can be cached for a second. Linux skips background polling
  and push updates. There are no offline placeholders or shell badges.
- Opening for editing stages a local copy in the state directory. Creating
  a file first creates an empty backend item. Readers see staged changes.
  Flush (including close) and fsync wait for whole-file upload. A failed
  upload returns an error and leaves the edit staged. On orderly shutdown
  Cebolla prints the recovery path for dirty files. There is no automatic
  replay on restart or conflict resolution for concurrent remote edits.
- Editors can save by renaming a temporary file over an existing file.
  Cebolla uploads the new contents to the existing document, preserving its
  remote ID, then removes the temporary item. These are separate operations.
  If upload fails, Cebolla leaves the source alone. The backend determines
  whether a failed write can partially change the destination. If cleanup
  fails, the save reports an error and both files may remain. A destination
  with a staged edit is busy. Directory replacement is unsupported.
- This is a cloud storage view with UTF-8 names and owner-only permissions.
  Links, chmod, ownership changes and persisted timestamp edits are unsupported.
  Close writers before deleting files. Directory
  removal checks for children before calling the recursive backend delete.
  That check cannot exclude concurrent remote creates.

Run `bash crates/cebolla/tests/fuse.sh` after building the dirfs example to
exercise a real mount in a temporary home directory.

## Windows

Use a local NTFS volume on Windows 10 or 11 with the Cloud Files filter
(`cldflt`) enabled. Build with Rust's MSVC toolchain and the Windows SDK.
No app bundle is needed.

```powershell
cargo run -p cebolla --example dirfs -- start
# From another terminal, open the path printed by start
cargo run -p cebolla --example dirfs -- status
cargo run -p cebolla --example dirfs -- stop
cargo run -p cebolla --example dirfs -- unregister
```

For the demo, add files to `%USERPROFILE%\CebollaDemo` to simulate the
remote. The Explorer folder is `Config::sync_root()`, normally
`%LOCALAPPDATA%\cebolla\demo\files`. If set, `XDG_STATE_HOME` replaces
`LOCALAPPDATA`. For S3, use the same `configure` options as below, then
`cargo run -p s3drive -- start`. The demo saves credentials in plain text.

- Open the printed folder directly or pin it to Quick Access.
- Persistent start uses Windows PowerShell and Task Scheduler to register
  a limited, per-user logon task. Cebolla restarts failed workers with
  backoff. The task requires no stored password. `stop` removes it.
  Use the same state directory at login and in your application.
- The root is listed at startup. Opening a subfolder requests its pages
  from the backend. Opening a file hydrates its contents. Remote changes
  invalidate clean cached content on the next poll or notification.
- Cebolla scans populated folders for local writes about every two seconds.
  Leave the provider running until uploads finish. For managed placeholders,
  Windows waits for backend approval of deletes and in-root renames. A
  backend error rejects the operation. Moves outside the root are rejected.
- Windows can report an editor's `ReplaceFile` save as a deletion followed
  by a new local file. The delete callback carries no replacement flag.
  The remote file may disappear until the next upload, and its ID can
  change. Keep the provider running and check sync status after saving.
- When the provider process is stopped, Windows can still allow local
  changes. Missing paths never trigger remote deletes or renames at
  restart. The remote name reappears and a local rename can leave an
  extra copy. Concurrent edits have no automatic conflict resolution.
- `unregister` removes online-only placeholders. Windows keeps hydrated
  files. Move those files out before registering again. Account settings
  and Cebolla's state are retained.

To test the native integration, build the `dirfs` example and run
`pwsh -File crates/cebolla/tests/cloud-files.ps1`. The test uses isolated
temporary directories and unregisters its root on exit. The optional
`cargo test -p cebolla --test mount -- --login` test creates a temporary
scheduled task, exercises crash recovery and removes it on completion.

## macOS

macOS only loads a File Provider from a signed app extension inside an app
bundle. `cebolla-bundle` builds that from a single binary: the same
executable is the app (registers the drive) and the extension (serves it).

```sh
cargo build --target aarch64-apple-darwin -p s3drive
cargo run -p cebolla-bundle -- \
    --bin target/aarch64-apple-darwin/debug/s3drive \
    --name S3Drive --bundle-id com.example.s3drive \
    --team <TEAMID> --identity "Developer ID Application: ..." \
    --out target
APP=target/S3Drive.app
BIN=$APP/Contents/MacOS/s3drive
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... $BIN configure --bucket my-bucket
open -n -W "$APP" --args start --persistent
$BIN status
open -n -W "$APP" --args stop
open -n -W "$APP" --args unregister
```

To exercise Foundation atomic saves on a signed, running dirfs mount, run
`swift crates/cebolla/tests/editor-save.swift "$MOUNT" "$HOME/CebollaDemo"`.
The script checks that all three versions arrive in the backing directory.
CI tests the Rust contents-change handler separately from OS registration.

macOS stops the extension when idle. Cebolla wakes it every `poll_interval`
to look for remote changes. Persistent mode requires
macOS 13 or later and a bundle built with the current `cebolla-bundle`.
It uses Service Management to register the bundled LaunchAgent. If prompted,
allow it in Login Items. Stopping disconnects the domain. Starting again
reconnects it.

Things macOS insists on:

- The user has to turn the provider on once (System Settings > General >
  Login Items & Extensions > File Providers). Until then the folder does
  not respond.
- Launch the bundled app through LaunchServices for domain operations.
  The shell commands above use `open` for that purpose.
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

### How macOS behaves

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
- **One background domain per executable.** Login and extension launches
  must resolve to the same domain as the host. Multi-account routing is
  not implemented.
- **Read-only is all-or-nothing** (`Metadata::read_only`), and the root is
  always writable.
- **Names** must be valid and unique on the target filesystem. Windows
  rejects invalid components. There is no name escaping or disambiguation.
- `Error` has no conflict variant (it comes with write preconditions).

Implementation:

- Polling a path backend costs one listing per directory the OS has opened,
  per interval. A recursive listing or a change feed for `PathBackend` would
  fix that.
- `read` ranges are in the trait for Windows and Linux. macOS always asks for whole files.
- `Status::pending` is macOS's own queue, which it refreshes at its own pace
  and caps in size; `transfers` and `failures` are exact.
- `watch_status` checks the status file twice a second rather than being notified.
- State is JSON rewritten in full on every change.
- Symlinks are not synced.
- The S3 example has been run against RustFS, not against AWS itself. Part
  size and parallelism are fixed (8 MiB, 8 uploads and 6 downloads in flight
  per file) rather than tuned to the connection. An upload cut off when the
  extension is killed leaves its parts on S3 until a lifecycle rule removes
  them.

## Layout

- `crates/cebolla/src/lib.rs`: public API (`Backend`, `Config`, `start`, `Mount`).
- `crates/cebolla/src/lifecycle.rs`: session ownership, start, stop and OS launches.
- `crates/cebolla/src/path.rs`: `PathBackend` and the `ByPath` adapter.
- `crates/cebolla/src/engine.rs`: platform-independent core (snapshot, change log).
- `crates/cebolla/src/status.rs`: the status report and the monitor that fills it in.
- `crates/cebolla/src/macos/`: File Provider backend; `shim.swift` is compiled by `build.rs`.
- `crates/cebolla/src/linux/`: FUSE callbacks and optional systemd user service.
- `crates/cebolla/src/windows/`: native Cloud Files callbacks and placeholder reconciliation.
- `crates/cebolla-bundle`: packaging and signing.
- `examples/` contains the S3, cached S3, HTTP and GitHub applications.
