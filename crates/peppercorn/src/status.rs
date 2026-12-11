//! What a mount is doing, for the application's own UI.
//!
//! The process that serves files records what happens in a [`Monitor`], which
//! keeps a small file up to date in the mount's state directory. Any process
//! of the application reads it back with [`crate::status`].

use crate::{Config, Error, ErrorKind};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fmt,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    sync::{Arc, Mutex, Weak},
    time::{Duration, SystemTime},
};

const FILE: &str = "status.json";
/// While anything is in flight the file is rewritten at this pace.
const WRITE_EVERY: Duration = Duration::from_millis(250);
/// Transfers in a file older than this belong to a process that has died.
const STALE: Duration = Duration::from_secs(5);
const WATCH_EVERY: Duration = Duration::from_millis(500);
const MAX_FAILURES: usize = 100;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Direction {
    Upload,
    Download,
}

/// The backend call (or library step) a [`Failure`] came from.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Operation {
    /// Building the backend (the closure given to [`crate::run`]).
    Start,
    /// Looking for remote changes.
    Poll,
    Stat,
    List,
    Read,
    CreateDir,
    CreateFile,
    Write,
    Rename,
    Remove,
}

/// A file the backend is reading or writing right now.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Transfer {
    /// Path from the mount's root, or just the name if the library has not
    /// seen the item's parents.
    pub path: String,
    pub direction: Direction,
    /// Downloads advance as bytes arrive; uploads as the backend reports
    /// them with [`crate::Content::report_progress`].
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub started: SystemTime,
}

/// An item the OS has queued for syncing: waiting its turn, in flight, or
/// waiting to be retried after an error.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Pending {
    pub path: String,
    pub direction: Direction,
    pub size: u64,
    /// Why the OS's last attempt failed, in its words.
    pub error: Option<String>,
}

/// A backend call that failed.
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Failure {
    pub operation: Operation,
    /// The item it was about, when there was one and the library knows where it is.
    pub path: Option<String>,
    pub kind: ErrorKind,
    pub message: String,
    pub at: SystemTime,
    /// Identifies the item, so a later success clears the failure.
    #[serde(default)]
    key: String,
}

/// Totals over what the OS has been shown so far (the directories someone
/// has opened), not over the whole backend.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug, Serialize, Deserialize)]
pub struct Counts {
    pub files: u64,
    pub dirs: u64,
    pub bytes: u64,
}

/// Work in one direction: transfers in flight plus what the OS has queued.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub struct Progress {
    pub files: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
}

/// A one-word summary of a [`Status`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[non_exhaustive]
pub enum SyncState {
    /// Nothing to do.
    Idle,
    /// Transfers are in flight or queued.
    Syncing,
    /// The backend cannot be reached; the OS retries by itself.
    Offline,
    /// Nothing will move until someone acts on [`Status::problem`]: sign in
    /// again, free up space, fix the configuration.
    NeedsAttention,
}

/// See [`crate::status`].
#[derive(Clone, PartialEq, Default, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Status {
    /// When the serving process last wrote this; `None` if it never ran.
    pub updated: Option<SystemTime>,
    /// What the backend is working on right now.
    pub transfers: Vec<Transfer>,
    /// What the OS has queued, including items in `transfers`. Empty on
    /// platforms where the OS does not say.
    pub pending: Vec<Pending>,
    /// The OS has more queued than it lists in `pending`.
    pub pending_truncated: bool,
    /// Calls about a particular item that failed and have not succeeded
    /// since, oldest first. The newest 100 are kept.
    pub failures: Vec<Failure>,
    /// What is wrong with the backend as a whole, if anything: unreachable,
    /// signed out, out of space, failing to start. Cleared by the next call
    /// that succeeds.
    pub problem: Option<Failure>,
    /// When the backend was last successfully asked for remote changes.
    pub last_checked: Option<SystemTime>,
    pub known: Counts,
}

impl Status {
    pub fn state(&self) -> SyncState {
        match &self.problem {
            Some(p) if p.kind == ErrorKind::Unavailable => SyncState::Offline,
            Some(_) => SyncState::NeedsAttention,
            None if self.transfers.is_empty() && self.pending.is_empty() => SyncState::Idle,
            None => SyncState::Syncing,
        }
    }

    pub fn uploading(&self) -> Progress {
        self.progress(Direction::Upload)
    }

    pub fn downloading(&self) -> Progress {
        self.progress(Direction::Download)
    }

    fn progress(&self, direction: Direction) -> Progress {
        let mut total = Progress::default();
        let active = || self.transfers.iter().filter(|t| t.direction == direction);
        for t in active() {
            total.files += 1;
            total.bytes_done += t.bytes_done;
            total.bytes_total += t.bytes_total;
        }
        for p in self.pending.iter().filter(|p| p.direction == direction) {
            if !active().any(|t| t.path == p.path) {
                total.files += 1;
                total.bytes_total += p.size;
            }
        }
        total
    }
}

/// A few lines of plain text, for logs and command-line tools.
impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ago = |t: Option<SystemTime>| match t.and_then(|t| t.elapsed().ok()) {
            Some(d) => format!("{}s ago", d.as_secs()),
            None => "never".to_string(),
        };
        writeln!(f, "state: {:?} (updated {})", self.state(), ago(self.updated))?;
        for (label, p) in [("uploading", self.uploading()), ("downloading", self.downloading())] {
            writeln!(f, "{label}: {} files, {} of {} bytes", p.files, p.bytes_done, p.bytes_total)?;
        }
        let k = self.known;
        writeln!(f, "known: {} files, {} folders, {} bytes", k.files, k.dirs, k.bytes)?;
        writeln!(f, "last checked for remote changes: {}", ago(self.last_checked))?;
        if let Some(p) = &self.problem {
            writeln!(f, "problem: {:?} during {:?}: {}", p.kind, p.operation, p.message)?;
        }
        for t in &self.transfers {
            writeln!(f, "  {:?} {} ({} of {} bytes)", t.direction, t.path, t.bytes_done, t.bytes_total)?;
        }
        for p in &self.pending {
            let error = p.error.as_deref().map(|e| format!(": {e}")).unwrap_or_default();
            writeln!(f, "  queued {:?} {} ({} bytes){error}", p.direction, p.path, p.size)?;
        }
        if self.pending_truncated {
            writeln!(f, "  ...and more queued")?;
        }
        for x in &self.failures {
            let path = x.path.as_deref().unwrap_or("?");
            writeln!(f, "  failed {:?} {path}: {:?}: {}", x.operation, x.kind, x.message)?;
        }
        Ok(())
    }
}

fn file(config: &Config) -> PathBuf {
    config.state_dir().join(FILE)
}

fn load(path: &std::path::Path) -> Option<Status> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

pub(crate) fn read(config: &Config) -> Status {
    let mut status = load(&file(config)).unwrap_or_default();
    // A serving process that is alive and busy rewrites the file constantly.
    let fresh = status.updated.and_then(|t| t.elapsed().ok()).is_some_and(|age| age < STALE);
    if !fresh {
        status.transfers.clear();
    }
    status
}

/// Stops the callback given to [`crate::watch_status`] when dropped.
pub struct StatusWatcher(Arc<AtomicBool>);

impl Drop for StatusWatcher {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub(crate) fn watch(config: &Config, mut on_change: impl FnMut(Status) + Send + 'static) -> StatusWatcher {
    let stop = Arc::new(AtomicBool::new(false));
    let (stopped, config) = (stop.clone(), config.clone());
    std::thread::Builder::new()
        .name("peppercorn-status".into())
        .spawn(move || {
            let mut last = None;
            while !stopped.load(Ordering::Relaxed) {
                let mut now = read(&config);
                // The heartbeat alone is not a change.
                let updated = now.updated.take();
                if last.as_ref() != Some(&now) {
                    last = Some(now.clone());
                    now.updated = updated;
                    on_change(now);
                }
                std::thread::sleep(WATCH_EVERY);
            }
        })
        .expect("failed to start the status thread");
    StatusWatcher(stop)
}

/// Collects what the serving process does and publishes it.
pub(crate) struct Monitor {
    me: Weak<Monitor>,
    inner: Mutex<Inner>,
    file: Option<PathBuf>,
    /// Told when [`Status::problem`] goes away.
    on_resolved: Box<dyn Fn(ErrorKind) + Send + Sync>,
}

#[derive(Default)]
struct Inner {
    status: Status,
    transfers: BTreeMap<u64, Transfer>,
    next_transfer: u64,
    /// A task is going to write the file.
    writing: bool,
}

impl Monitor {
    /// `file` is where the status is published; `None` keeps it in memory.
    /// What an earlier process learned (failures, the queue) carries over.
    pub fn open(file: Option<PathBuf>, on_resolved: impl Fn(ErrorKind) + Send + Sync + 'static) -> Arc<Self> {
        if let Some(dir) = file.as_deref().and_then(std::path::Path::parent) {
            let _ = std::fs::create_dir_all(dir);
        }
        let mut status = file.as_deref().and_then(load).unwrap_or_default();
        status.transfers.clear();
        let monitor = Arc::new_cyclic(|me| Monitor {
            me: me.clone(),
            inner: Mutex::new(Inner {
                status,
                ..Inner::default()
            }),
            file,
            on_resolved: Box::new(on_resolved),
        });
        monitor.changed(&mut monitor.inner.lock().unwrap());
        monitor
    }

    #[cfg(test)]
    pub fn in_memory() -> Arc<Self> {
        Self::open(None, |_| {})
    }

    #[cfg(test)]
    pub fn status(&self) -> Status {
        Self::snapshot(&self.inner.lock().unwrap())
    }

    fn snapshot(inner: &Inner) -> Status {
        let mut status = inner.status.clone();
        status.transfers = inner.transfers.values().cloned().collect();
        status.updated = Some(SystemTime::now());
        status
    }

    /// Publish soon. Writes are spaced out, so a burst of events (download
    /// progress, say) costs one write.
    fn changed(&self, inner: &mut Inner) {
        if self.file.is_none() || inner.writing {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.write(&Self::snapshot(inner));
            return;
        };
        inner.writing = true;
        let me = self.me.clone();
        runtime.spawn(async move {
            loop {
                tokio::time::sleep(WRITE_EVERY).await;
                let Some(monitor) = me.upgrade() else { break };
                let status = {
                    let mut inner = monitor.inner.lock().unwrap();
                    // Keep going while transfers are in flight: readers take
                    // a file that stops being rewritten for a dead process.
                    inner.writing = !inner.transfers.is_empty();
                    Self::snapshot(&inner)
                };
                monitor.write(&status);
                if status.transfers.is_empty() {
                    break;
                }
            }
        });
    }

    fn write(&self, status: &Status) {
        let Some(path) = &self.file else { return };
        // Write-then-rename: readers in other processes never see half a file.
        let tmp = path.with_extension("tmp");
        let written = serde_json::to_vec(status).ok().and_then(|bytes| std::fs::write(&tmp, bytes).ok());
        if written.is_some() {
            let _ = std::fs::rename(&tmp, path);
        }
    }

    /// A file transfer starts; it ends when the returned guard is dropped.
    pub fn begin(&self, direction: Direction, path: String, bytes_total: u64) -> TransferGuard {
        let mut inner = self.inner.lock().unwrap();
        let id = inner.next_transfer;
        inner.next_transfer += 1;
        inner.transfers.insert(
            id,
            Transfer {
                path,
                direction,
                bytes_done: 0,
                bytes_total,
                started: SystemTime::now(),
            },
        );
        self.changed(&mut inner);
        TransferGuard {
            monitor: self.me.clone(),
            id,
        }
    }

    /// A backend call succeeded. `key` identifies the item it was about.
    pub fn ok(&self, operation: Operation, key: Option<&str>) {
        let mut inner = self.inner.lock().unwrap();
        let mut changed = false;
        if let Some(key) = key {
            let before = inner.status.failures.len();
            inner.status.failures.retain(|f| f.key != key);
            changed = inner.status.failures.len() != before;
        }
        // Running out of space only stops uploads, so only an upload shows it is over.
        let resolved = inner.status.problem.as_ref().map(|p| p.kind).filter(|kind| match kind {
            ErrorKind::QuotaExceeded => matches!(operation, Operation::CreateFile | Operation::Write),
            _ => true,
        });
        if resolved.is_some() {
            inner.status.problem = None;
            changed = true;
        }
        if changed {
            self.changed(&mut inner);
        }
        drop(inner);
        if let Some(kind) = resolved {
            (self.on_resolved)(kind);
        }
    }

    /// A backend call failed. `item` is the key and path of what it was about.
    pub fn failed(&self, operation: Operation, item: Option<(&str, Option<&str>)>, error: &Error) {
        let kind = error.kind();
        // Not failures: the OS asks about things that are gone, resolves
        // name collisions itself, and an expired cursor is handled here.
        if matches!(kind, ErrorKind::NotFound | ErrorKind::AlreadyExists | ErrorKind::CursorExpired) {
            return;
        }
        let failure = Failure {
            operation,
            path: item.and_then(|(_, path)| path).map(str::to_string),
            kind,
            message: error.to_string(),
            at: SystemTime::now(),
            key: item.map(|(key, _)| key.to_string()).unwrap_or_default(),
        };
        let about_item = matches!(
            operation,
            Operation::Read | Operation::CreateDir | Operation::CreateFile | Operation::Write | Operation::Rename | Operation::Remove
        );
        let about_backend = matches!(kind, ErrorKind::Unavailable | ErrorKind::Unauthenticated | ErrorKind::QuotaExceeded)
            || matches!(operation, Operation::Start | Operation::Poll);
        if !about_item && !about_backend {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        if about_backend {
            inner.status.problem = Some(failure.clone());
        }
        if about_item && !failure.key.is_empty() {
            let failures = &mut inner.status.failures;
            failures.retain(|f| f.key != failure.key);
            failures.push(failure);
            if failures.len() > MAX_FAILURES {
                let extra = failures.len() - MAX_FAILURES;
                failures.drain(..extra);
            }
        }
        self.changed(&mut inner);
    }

    /// The backend was asked for remote changes and answered.
    pub fn checked(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.status.last_checked = Some(SystemTime::now());
        self.changed(&mut inner);
    }

    pub fn set_known(&self, known: Counts) {
        let mut inner = self.inner.lock().unwrap();
        if inner.status.known != known {
            inner.status.known = known;
            self.changed(&mut inner);
        }
    }

    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    pub fn set_pending(&self, pending: Vec<Pending>, truncated: bool) {
        let mut inner = self.inner.lock().unwrap();
        if inner.status.pending != pending || inner.status.pending_truncated != truncated {
            inner.status.pending = pending;
            inner.status.pending_truncated = truncated;
            self.changed(&mut inner);
        }
    }
}

pub(crate) struct TransferGuard {
    monitor: Weak<Monitor>,
    id: u64,
}

impl TransferGuard {
    pub fn progress(&self, bytes_done: u64) {
        let Some(monitor) = self.monitor.upgrade() else { return };
        let mut inner = monitor.inner.lock().unwrap();
        if let Some(t) = inner.transfers.get_mut(&self.id) {
            t.bytes_done = bytes_done;
            t.bytes_total = t.bytes_total.max(bytes_done);
        }
        monitor.changed(&mut inner);
    }
}

impl Drop for TransferGuard {
    fn drop(&mut self) {
        let Some(monitor) = self.monitor.upgrade() else { return };
        let mut inner = monitor.inner.lock().unwrap();
        inner.transfers.remove(&self.id);
        monitor.changed(&mut inner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_success_clears_an_items_failure() {
        let m = Monitor::in_memory();
        m.failed(Operation::Write, Some(("id:1", Some("a.txt"))), &Error::PermissionDenied);
        m.failed(Operation::Stat, Some(("id:2", None)), &Error::PermissionDenied); // not worth reporting
        m.failed(Operation::Read, Some(("id:3", None)), &Error::NotFound); // the OS sorts this out
        let s = m.status();
        assert_eq!(s.failures.len(), 1);
        assert_eq!(s.failures[0].path.as_deref(), Some("a.txt"));
        assert_eq!(s.state(), SyncState::Idle);

        m.ok(Operation::Write, Some("id:1"));
        assert!(m.status().failures.is_empty());
    }

    #[test]
    fn backend_problems_set_the_state_until_a_call_succeeds() {
        let resolved = Arc::new(Mutex::new(Vec::new()));
        let seen = resolved.clone();
        let m = Monitor::open(None, move |kind| seen.lock().unwrap().push(kind));

        m.failed(Operation::Poll, None, &Error::unavailable("no route"));
        assert_eq!(m.status().state(), SyncState::Offline);
        m.failed(Operation::List, None, &Error::unauthenticated("token expired"));
        assert_eq!(m.status().state(), SyncState::NeedsAttention);
        m.ok(Operation::List, None);
        assert_eq!(m.status().state(), SyncState::Idle);

        // Out of space: reads still work, so only an upload proves it is over.
        m.failed(Operation::Write, Some(("id:1", Some("big.bin"))), &Error::QuotaExceeded);
        m.ok(Operation::List, None);
        assert_eq!(m.status().state(), SyncState::NeedsAttention);
        m.ok(Operation::Write, Some("id:1"));
        assert_eq!(m.status().state(), SyncState::Idle);
        assert_eq!(*resolved.lock().unwrap(), [ErrorKind::Unauthenticated, ErrorKind::QuotaExceeded]);
    }

    #[test]
    fn progress_adds_the_os_queue_to_transfers_in_flight() {
        let m = Monitor::in_memory();
        let up = m.begin(Direction::Upload, "a.bin".into(), 100);
        let down = m.begin(Direction::Download, "b.bin".into(), 50);
        down.progress(20);
        let queued = |path: &str, size| Pending {
            path: path.into(),
            direction: Direction::Upload,
            size,
            error: None,
        };
        m.set_pending(vec![queued("a.bin", 100), queued("c.bin", 7)], false);

        let s = m.status();
        assert_eq!(s.state(), SyncState::Syncing);
        assert_eq!(
            s.uploading(),
            Progress {
                files: 2,
                bytes_done: 0,
                bytes_total: 107
            }
        );
        assert_eq!(
            s.downloading(),
            Progress {
                files: 1,
                bytes_done: 20,
                bytes_total: 50
            }
        );

        drop((up, down));
        m.set_pending(Vec::new(), false);
        assert_eq!(m.status().state(), SyncState::Idle);
    }

    #[tokio::test]
    async fn the_published_file_is_what_other_processes_read() {
        let dir = std::env::temp_dir().join(format!("peppercorn-status-{}", std::process::id()));
        let path = dir.join(FILE);
        let m = Monitor::open(Some(path.clone()), |_| {});
        m.failed(Operation::Remove, Some(("id:9", Some("docs/old.txt"))), &Error::PermissionDenied);
        let transfer = m.begin(Direction::Download, "movie.mp4".into(), 1000);
        transfer.progress(400);
        tokio::time::sleep(WRITE_EVERY * 3).await;

        let seen = load(&path).expect("status file");
        assert_eq!(seen.transfers.len(), 1);
        assert_eq!(seen.transfers[0].bytes_done, 400);
        assert_eq!(seen.failures[0].path.as_deref(), Some("docs/old.txt"));

        // A new process picks up the failures but not the dead one's transfers.
        drop(transfer);
        drop(m);
        let again = Monitor::open(Some(path), |_| {});
        assert!(again.status().transfers.is_empty());
        assert_eq!(again.status().failures.len(), 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
