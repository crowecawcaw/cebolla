//! `cebolla`: implement one small async trait, get an OS-native "cloud
//! files" integration: files that appear in Finder/Explorer, download on
//! demand, and sync changes back.
//!
//! There are two traits to choose from:
//!
//! - [`Backend`], for storage that gives every item a stable identifier
//!   (Google Drive, Dropbox, OneDrive, a database...).
//! - [`path::PathBackend`], for storage addressed by path (S3, WebDAV, SFTP...).
//!   Wrap it in [`path::ByPath`] to get a [`Backend`].
//!
//! ```ignore
//! fn main() {
//!     let config = cebolla::Config::new("my-drive", "My Drive");
//!     cebolla::run(config, |_config| async { MyDrive::connect().await });
//! }
//! ```
//!
//! Backend futures run on a multi-threaded Tokio runtime owned by the library.
//! If the OS cancels a read (`stat`, `list`, `read`), its future is dropped;
//! writes always run to completion.
//!
//! Platforms: macOS File Provider and Windows Cloud Files API.

mod engine;
#[cfg(target_os = "macos")]
mod macos;
pub mod path;
mod status;
#[cfg(windows)]
mod windows;

pub use status::{Counts, Direction, Failure, Operation, Pending, Progress, Status, StatusWatcher, SyncState, Transfer};

use serde::{Deserialize, Serialize};
use std::{
    fmt,
    future::Future,
    io,
    ops::Range,
    path::Path,
    path::PathBuf,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    sync::Arc,
    time::Duration,
    time::SystemTime,
};
use tokio::io::AsyncRead;

/// Opaque, backend-chosen identifier for a file or directory.
///
/// It must be non-empty, unique, and **stable across renames and moves** (a
/// database key, not a path). The root directory has a reserved id,
/// [`ItemId::root`], which the backend never has to produce itself.
#[derive(Clone, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ItemId(String);

impl ItemId {
    pub fn new(id: impl Into<String>) -> Self {
        let id = id.into();
        assert!(!id.is_empty(), "ItemId must not be empty");
        ItemId(id)
    }
    pub fn root() -> Self {
        ItemId(String::new())
    }
    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ItemId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.is_root() { "<root>" } else { &self.0 })
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Kind {
    File,
    Dir,
}

/// What is known about a file or directory, apart from where it lives.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Metadata {
    pub kind: Kind,
    /// Size in bytes; ignored for directories.
    pub size: u64,
    pub modified: Option<SystemTime>,
    pub created: Option<SystemTime>,
    /// Content version (etag, revision, hash...). If `None`, the library
    /// derives one from `size` and `modified`.
    pub version: Option<String>,
    /// The OS will not offer to modify, rename or delete this item.
    pub read_only: bool,
}

impl Metadata {
    pub fn file(size: u64) -> Self {
        Metadata {
            kind: Kind::File,
            size,
            modified: None,
            created: None,
            version: None,
            read_only: false,
        }
    }
    pub fn dir() -> Self {
        Metadata {
            kind: Kind::Dir,
            size: 0,
            modified: None,
            created: None,
            version: None,
            read_only: false,
        }
    }
    pub fn with_modified(mut self, modified: impl Into<Option<SystemTime>>) -> Self {
        self.modified = modified.into();
        self
    }
    pub fn with_version(mut self, version: impl Into<Option<String>>) -> Self {
        self.version = version.into();
        self
    }
    pub fn is_dir(&self) -> bool {
        self.kind == Kind::Dir
    }
}

/// One file or directory of a [`Backend`].
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub id: ItemId,
    pub parent: ItemId,
    pub name: String,
    pub metadata: Metadata,
}

impl Entry {
    pub fn new(id: ItemId, parent: ItemId, name: impl Into<String>, metadata: Metadata) -> Self {
        Entry {
            id,
            parent,
            name: name.into(),
            metadata,
        }
    }
    pub fn is_dir(&self) -> bool {
        self.metadata.is_dir()
    }
}

/// One page of a listing.
#[derive(Clone, Debug)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// Cursor for the next page; `None` when this is the last one.
    pub next: Option<String>,
}

impl<T> Page<T> {
    /// The whole listing in one page.
    pub fn all(items: Vec<T>) -> Self {
        Page { items, next: None }
    }
}

impl<T> From<Vec<T>> for Page<T> {
    fn from(items: Vec<T>) -> Self {
        Page::all(items)
    }
}

/// File contents being downloaded. Any Tokio reader works: `Box::pin(reader)`.
pub type Reader = Pin<Box<dyn AsyncRead + Send>>;

/// File contents being uploaded: a local file that stays in place for the
/// duration of the call, so it can be read more than once (retries, multipart).
#[derive(Debug)]
pub struct Content {
    path: PathBuf,
    len: u64,
    uploaded: Arc<AtomicU64>,
}

impl Content {
    pub async fn from_path(path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        let len = tokio::fs::metadata(&path).await?.len();
        Ok(Content {
            path,
            len,
            uploaded: Arc::default(),
        })
    }

    /// Say how many bytes have reached the backend so far. Optional; the
    /// OS's progress bar and [`Status`] show it. Without it an upload goes
    /// from nothing to done when the call returns. May go down (a retry).
    pub fn report_progress(&self, bytes_done: u64) {
        self.uploaded.store(bytes_done.min(self.len), Ordering::Relaxed);
    }

    pub(crate) fn reported(&self) -> u64 {
        self.uploaded.load(Ordering::Relaxed)
    }
    pub fn len(&self) -> u64 {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// For SDKs that upload straight from a file.
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub async fn reader(&self) -> io::Result<tokio::fs::File> {
        tokio::fs::File::open(&self.path).await
    }
}

/// A remote change reported by [`Backend::changes`].
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
pub enum Change {
    /// Created, modified, renamed or moved; carries the current state.
    Updated(Entry),
    Deleted(ItemId),
}

/// One page of a change feed.
#[derive(Clone, Debug)]
pub struct Changes {
    pub changes: Vec<Change>,
    /// Pass this to the next call.
    pub cursor: String,
    /// More changes are available right now.
    pub more: bool,
}

#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    NotFound,
    AlreadyExists,
    PermissionDenied,
    /// The backend does not implement this operation.
    Unsupported,
    /// Temporary failure (offline, rate limited...). The OS will retry later.
    Unavailable(String),
    /// The account's credentials are missing, expired or revoked: nothing
    /// will work until the user signs in again. The OS holds its work back
    /// and resumes once a call succeeds.
    Unauthenticated(String),
    /// The account is out of space. Downloads keep working; the OS holds
    /// uploads back until one succeeds.
    QuotaExceeded,
    /// A [`Backend::changes`] cursor is too old; everything is re-synced.
    CursorExpired,
    Other(Box<dyn std::error::Error + Send + Sync>),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Which [`Error`] it was, without the payload: what [`Status`] reports.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ErrorKind {
    NotFound,
    AlreadyExists,
    PermissionDenied,
    Unsupported,
    Unavailable,
    Unauthenticated,
    QuotaExceeded,
    CursorExpired,
    Other,
}

impl Error {
    pub fn other(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Error::Other(e.into())
    }
    pub fn unavailable(e: impl fmt::Display) -> Self {
        Error::Unavailable(e.to_string())
    }
    pub fn unauthenticated(e: impl fmt::Display) -> Self {
        Error::Unauthenticated(e.to_string())
    }
    pub fn kind(&self) -> ErrorKind {
        match self {
            Error::NotFound => ErrorKind::NotFound,
            Error::AlreadyExists => ErrorKind::AlreadyExists,
            Error::PermissionDenied => ErrorKind::PermissionDenied,
            Error::Unsupported => ErrorKind::Unsupported,
            Error::Unavailable(_) => ErrorKind::Unavailable,
            Error::Unauthenticated(_) => ErrorKind::Unauthenticated,
            Error::QuotaExceeded => ErrorKind::QuotaExceeded,
            Error::CursorExpired => ErrorKind::CursorExpired,
            Error::Other(_) => ErrorKind::Other,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotFound => f.write_str("not found"),
            Error::AlreadyExists => f.write_str("already exists"),
            Error::PermissionDenied => f.write_str("permission denied"),
            Error::Unsupported => f.write_str("operation not supported"),
            Error::Unavailable(m) => write!(f, "temporarily unavailable: {m}"),
            Error::Unauthenticated(m) => write!(f, "not signed in: {m}"),
            Error::QuotaExceeded => f.write_str("out of storage space"),
            Error::CursorExpired => f.write_str("change cursor expired"),
            Error::Other(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::NotFound => Error::NotFound,
            io::ErrorKind::AlreadyExists => Error::AlreadyExists,
            io::ErrorKind::PermissionDenied => Error::PermissionDenied,
            io::ErrorKind::TimedOut | io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset => {
                Error::Unavailable(e.to_string())
            }
            _ => Error::Other(Box::new(e)),
        }
    }
}

/// Storage whose items have stable identifiers.
///
/// Only `stat`, `list` and `read` are required; a backend that leaves the
/// rest at their defaults is read-only. Calls arrive concurrently.
///
/// Implement the methods as plain `async fn`s. The library never asks for the
/// root's own metadata, and only passes [`ItemId::root`] to `list` or as a
/// `parent`.
pub trait Backend: Send + Sync + 'static {
    fn stat(&self, id: &ItemId) -> impl Future<Output = Result<Entry>> + Send;

    /// Direct children of a directory, one page at a time. `cursor` is `None`
    /// for the first page, then whatever the previous page returned in
    /// [`Page::next`]. Return everything at once with `Page::all` if the
    /// storage does not page.
    fn list(&self, dir: &ItemId, cursor: Option<String>) -> impl Future<Output = Result<Page<Entry>>> + Send;

    /// Contents of a file: all of it, or just `range` (clamped to the file's
    /// size). macOS always asks for the whole file.
    fn read(&self, id: &ItemId, range: Option<Range<u64>>) -> impl Future<Output = Result<Reader>> + Send;

    fn create_dir(&self, parent: &ItemId, name: &str) -> impl Future<Output = Result<Entry>> + Send {
        let _ = (parent, name);
        async { Err(Error::Unsupported) }
    }

    /// Fails with [`Error::AlreadyExists`] if the name is taken.
    fn create_file(&self, parent: &ItemId, name: &str, content: &Content) -> impl Future<Output = Result<Entry>> + Send {
        let _ = (parent, name, content);
        async { Err(Error::Unsupported) }
    }

    /// Replace a file's contents.
    fn write(&self, id: &ItemId, content: &Content) -> impl Future<Output = Result<Entry>> + Send {
        let _ = (id, content);
        async { Err(Error::Unsupported) }
    }

    /// Rename and/or move. The returned entry must keep the same id. Fails
    /// with [`Error::AlreadyExists`] if the destination name is taken.
    fn rename(&self, id: &ItemId, new_parent: &ItemId, new_name: &str) -> impl Future<Output = Result<Entry>> + Send {
        let _ = (id, new_parent, new_name);
        async { Err(Error::Unsupported) }
    }

    /// Delete a file, or a directory and everything in it.
    fn remove(&self, id: &ItemId) -> impl Future<Output = Result<()>> + Send {
        let _ = id;
        async { Err(Error::Unsupported) }
    }

    /// Optional change feed. With `None`, return no changes and a cursor for
    /// "now"; with a cursor, return what changed since. Without a feed
    /// (the default) the library finds remote changes by re-listing the
    /// directories the OS has looked at and diffing.
    fn changes(&self, cursor: Option<String>) -> impl Future<Output = Result<Changes>> + Send {
        let _ = cursor;
        async { Err(Error::Unsupported) }
    }

    /// Called once at startup. Backends with a push channel keep the
    /// [`Notifier`] and call [`Notifier::changed`] when remote data changes,
    /// which makes the library look for changes right away instead of at the
    /// next [`Config::poll_interval`].
    fn watch(&self, notifier: Notifier) {
        let _ = notifier;
    }
}

/// Tells the library that something changed on the backend.
#[derive(Clone)]
pub struct Notifier(Arc<dyn Fn() + Send + Sync>);

impl Notifier {
    pub fn changed(&self) {
        (self.0)()
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Stable identifier for this mount (one per account, typically).
    pub domain_id: String,
    /// Name shown to the user (Finder sidebar, Explorer...).
    pub display_name: String,
    /// How often to look for remote changes. `None` disables polling; use
    /// [`Backend::watch`] instead.
    pub poll_interval: Option<Duration>,
}

impl Config {
    pub fn new(domain_id: impl Into<String>, display_name: impl Into<String>) -> Self {
        Config {
            domain_id: domain_id.into(),
            display_name: display_name.into(),
            poll_interval: Some(Duration::from_secs(30)),
        }
    }
    pub fn poll_interval(mut self, interval: Option<Duration>) -> Self {
        self.poll_interval = interval;
        self
    }

    fn dir_name(&self) -> String {
        self.domain_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }

    /// A directory for this mount's persistent data (indexes, caches). The
    /// library keeps its own state here too, and on macOS removes the directory when
    /// the mount is unregistered.
    pub fn state_dir(&self) -> PathBuf {
        self.mount_dir().join("state")
    }

    /// A directory for this mount that both the app and the process that
    /// serves files can use: the place for account settings the app collects
    /// and the backend needs. On macOS the two are separate processes and
    /// this is inside the bundle's app group container.
    pub fn shared_dir(&self) -> Result<PathBuf> {
        #[cfg(target_os = "macos")]
        return Ok(macos::shared_dir()?.join(self.dir_name()));
        #[cfg(not(target_os = "macos"))]
        Ok(self.mount_dir().join("shared"))
    }

    /// Explorer sync root, separate from the backend settings and indexes.
    #[cfg(windows)]
    pub fn sync_root(&self) -> PathBuf {
        self.mount_dir().join("files")
    }

    fn mount_dir(&self) -> PathBuf {
        #[cfg(target_os = "macos")]
        if let Ok(shared) = macos::shared_dir() {
            return shared.join(self.dir_name());
        }
        let home = PathBuf::from(
            std::env::var_os("HOME")
                .or_else(|| std::env::var_os("USERPROFILE"))
                .unwrap_or_else(|| std::env::temp_dir().into()),
        );
        let base = if cfg!(target_os = "macos") {
            home.join("Library/Application Support")
        } else if let Some(dir) = std::env::var_os("XDG_STATE_HOME").or_else(|| std::env::var_os("LOCALAPPDATA")) {
            PathBuf::from(dir)
        } else {
            home.join(".local/state")
        };
        base.join("cebolla").join(self.dir_name())
    }
}

/// What the mount is doing right now: transfers in flight, what the OS has
/// queued, what failed, and whether the backend is reachable.
///
/// Works from any process of the application, not just the one serving
/// files: on macOS the backend runs in the File Provider extension, and this
/// is how the app (a menu bar item, a settings window) finds out how it is
/// doing. It reads a small file the serving process keeps up to date, so it
/// is cheap to call. Before the mount has ever been served it returns an
/// empty `Status`.
pub fn status(config: &Config) -> Status {
    status::read(config)
}

/// Call `on_change` with the current [`Status`], and again whenever it
/// changes, from a background thread, until the returned watcher is dropped.
/// Changes are noticed within about half a second.
pub fn watch_status(config: &Config, on_change: impl FnMut(Status) + Send + 'static) -> StatusWatcher {
    status::watch(config, on_change)
}

/// Entry point: call this from `main` and nothing else after it.
///
/// `make` builds the backend from the config. It is only invoked in the
/// process that actually serves files, which on macOS is the File Provider
/// extension, not the app; it is called again if it fails.
///
/// On macOS the same executable serves as the app (run it with `run`,
/// `register`, `unregister` or `status`) and as the extension (launched by
/// the system). On Windows, `run` registers the sync root and serves it in
/// the foreground. `register`, `unregister` and `status` exit immediately.
pub fn run<B, M, Fut>(config: Config, make: M) -> !
where
    B: Backend,
    M: Fn(Config) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<B>> + Send + 'static,
{
    #[cfg(target_os = "macos")]
    {
        let for_make = config.clone();
        macos::run(
            config,
            Box::new(move || {
                let backend = make(for_make.clone());
                Box::pin(async move { backend.await.map(|b| Arc::new(b) as Arc<dyn engine::DynBackend>) })
            }),
        )
    }
    #[cfg(windows)]
    {
        if let Err(error) = windows::run(config, make) {
            eprintln!("cebolla: {error}");
            std::process::exit(1);
        }
        std::process::exit(0)
    }
    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = (config, make);
        eprintln!("cebolla: this platform is not supported yet");
        std::process::exit(1)
    }
}
