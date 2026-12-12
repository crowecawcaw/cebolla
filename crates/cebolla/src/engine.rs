//! Platform-independent core: wraps a [`Backend`] and adds what every OS
//! integration needs: a snapshot of what the OS has been shown, and a log of
//! remote changes, found either through the backend's change feed or by
//! re-listing and diffing against the snapshot.
#![cfg_attr(not(target_os = "macos"), allow(dead_code))]

use crate::status::{Counts, Direction, Monitor, Operation};
use crate::{Backend, Change, Changes, Content, Entry, Error, ItemId, Notifier, Page, Reader, Result};
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    future::Future,
    ops::Range,
    path::{Path, PathBuf},
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Older changes are dropped from the log; anchors that need them expire.
const MAX_LOG: usize = 20_000;
/// Directories re-listed at the same time when polling.
const POLL_CONCURRENCY: usize = 8;
/// A poll this recent also answers the OS's next request for changes.
#[cfg(not(test))]
const FRESH: Duration = Duration::from_secs(1);
#[cfg(test)]
const FRESH: Duration = Duration::ZERO;

type BoxFut<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// Object-safe form of [`Backend`], so the rest of the library is not generic.
pub(crate) trait DynBackend: Send + Sync + 'static {
    fn stat<'a>(&'a self, id: &'a ItemId) -> BoxFut<'a, Entry>;
    fn list<'a>(&'a self, dir: &'a ItemId, cursor: Option<String>) -> BoxFut<'a, Page<Entry>>;
    fn read<'a>(&'a self, id: &'a ItemId, range: Option<Range<u64>>) -> BoxFut<'a, Reader>;
    fn create_dir<'a>(&'a self, parent: &'a ItemId, name: &'a str) -> BoxFut<'a, Entry>;
    fn create_file<'a>(&'a self, parent: &'a ItemId, name: &'a str, content: &'a Content) -> BoxFut<'a, Entry>;
    fn write<'a>(&'a self, id: &'a ItemId, content: &'a Content) -> BoxFut<'a, Entry>;
    fn rename<'a>(&'a self, id: &'a ItemId, new_parent: &'a ItemId, new_name: &'a str) -> BoxFut<'a, Entry>;
    fn remove<'a>(&'a self, id: &'a ItemId) -> BoxFut<'a, ()>;
    fn changes(&self, cursor: Option<String>) -> BoxFut<'_, Changes>;
    fn watch(&self, notifier: Notifier);
}

impl<B: Backend> DynBackend for B {
    fn stat<'a>(&'a self, id: &'a ItemId) -> BoxFut<'a, Entry> {
        Box::pin(Backend::stat(self, id))
    }
    fn list<'a>(&'a self, dir: &'a ItemId, cursor: Option<String>) -> BoxFut<'a, Page<Entry>> {
        Box::pin(Backend::list(self, dir, cursor))
    }
    fn read<'a>(&'a self, id: &'a ItemId, range: Option<Range<u64>>) -> BoxFut<'a, Reader> {
        Box::pin(Backend::read(self, id, range))
    }
    fn create_dir<'a>(&'a self, parent: &'a ItemId, name: &'a str) -> BoxFut<'a, Entry> {
        Box::pin(Backend::create_dir(self, parent, name))
    }
    fn create_file<'a>(&'a self, parent: &'a ItemId, name: &'a str, content: &'a Content) -> BoxFut<'a, Entry> {
        Box::pin(Backend::create_file(self, parent, name, content))
    }
    fn write<'a>(&'a self, id: &'a ItemId, content: &'a Content) -> BoxFut<'a, Entry> {
        Box::pin(Backend::write(self, id, content))
    }
    fn rename<'a>(&'a self, id: &'a ItemId, new_parent: &'a ItemId, new_name: &'a str) -> BoxFut<'a, Entry> {
        Box::pin(Backend::rename(self, id, new_parent, new_name))
    }
    fn remove<'a>(&'a self, id: &'a ItemId) -> BoxFut<'a, ()> {
        Box::pin(Backend::remove(self, id))
    }
    fn changes(&self, cursor: Option<String>) -> BoxFut<'_, Changes> {
        Box::pin(Backend::changes(self, cursor))
    }
    fn watch(&self, notifier: Notifier) {
        Backend::watch(self, notifier)
    }
}

/// Whether the OS would see no difference between two states of an item.
/// With a content version, timestamps are not compared: stores report them
/// at different precisions from different calls.
pub(crate) fn same(a: &Entry, b: &Entry) -> bool {
    a.parent == b.parent && a.name == b.name && a.metadata.read_only == b.metadata.read_only && same_content(a, b)
}

pub(crate) fn same_content(a: &Entry, b: &Entry) -> bool {
    let (ma, mb) = (&a.metadata, &b.metadata);
    let content = match (&ma.version, &mb.version) {
        (Some(va), Some(vb)) => va == vb,
        _ => ma.size == mb.size && ma.modified == mb.modified,
    };
    ma.kind == mb.kind && content
}

pub(crate) struct ChangeSet {
    pub changes: Vec<Change>,
    pub anchor: String,
}

#[derive(Serialize, Deserialize)]
struct State {
    /// Identifies this snapshot; anchors from a different one are stale.
    nonce: String,
    generation: u64,
    /// Changes at or before this generation are no longer in `log`.
    log_floor: u64,
    /// Directories the OS has enumerated, with the children we reported.
    dirs: HashMap<ItemId, HashMap<ItemId, Entry>>,
    log: Vec<(u64, Change)>,
    /// Position in the backend's change feed, if it has one.
    feed_cursor: Option<String>,
}

impl State {
    fn fresh() -> Self {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        State {
            nonce: format!("{:x}-{:x}", std::process::id(), nanos),
            generation: 0,
            log_floor: 0,
            dirs: HashMap::new(),
            log: Vec::new(),
            feed_cursor: None,
        }
    }

    fn load(path: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    fn save(&self, path: &Path) {
        // Write-then-rename so a crash never leaves a truncated snapshot.
        let tmp = path.with_extension("tmp");
        let written = serde_json::to_vec(self).ok().and_then(|bytes| std::fs::write(&tmp, bytes).ok());
        if written.is_some() {
            let _ = std::fs::rename(&tmp, path);
        }
    }

    /// Drop `id` from every directory listing; says whether it was known.
    fn forget(&mut self, id: &ItemId) -> bool {
        let mut known = false;
        for children in self.dirs.values_mut() {
            known |= children.remove(id).is_some();
        }
        known
    }

    fn find(&self, id: &ItemId) -> Option<&Entry> {
        self.dirs.values().find_map(|children| children.get(id))
    }

    /// Path from the root, if the OS has been shown the item and its parents.
    fn path(&self, id: &ItemId) -> Option<String> {
        let mut names = Vec::new();
        let mut at = id;
        while !at.is_root() {
            let entry = self.find(at).filter(|_| names.len() < 256)?;
            names.push(entry.name.as_str());
            at = &entry.parent;
        }
        names.reverse();
        Some(names.join("/"))
    }

    fn child_path(&self, parent: &ItemId, name: &str) -> String {
        match self.path(parent) {
            Some(dir) if !dir.is_empty() => format!("{dir}/{name}"),
            _ => name.to_string(),
        }
    }

    fn counts(&self) -> Counts {
        let mut counts = Counts::default();
        for entry in self.dirs.values().flat_map(HashMap::values) {
            if entry.is_dir() {
                counts.dirs += 1;
            } else {
                counts.files += 1;
                counts.bytes += entry.metadata.size;
            }
        }
        counts
    }

    fn append(&mut self, changes: Vec<Change>) {
        self.generation += 1;
        let generation = self.generation;
        self.log.extend(changes.into_iter().map(|c| (generation, c)));
        if self.log.len() > MAX_LOG {
            let cut = self.log.len() - MAX_LOG / 2;
            self.log_floor = self.log[cut - 1].0;
            let floor = self.log_floor;
            self.log.retain(|(g, _)| *g > floor);
        }
    }
}

pub(crate) struct Engine {
    fs: Arc<dyn DynBackend>,
    state: Mutex<State>,
    /// Listings the OS is part-way through, by directory.
    /// Keyed by directory and the cursor of the page that comes next.
    partial: Mutex<HashMap<(ItemId, String), HashMap<ItemId, Entry>>>,
    /// Counts changes made through the engine, so a poll can tell that the
    /// listings it holds were overtaken.
    mutations: AtomicU64,
    last_poll: Mutex<Option<Instant>>,
    /// The backend said it has no change feed.
    no_feed: AtomicBool,
    poll_lock: tokio::sync::Mutex<()>,
    /// Where the snapshot is kept between runs. The OS stops and restarts the
    /// serving process freely; without this every restart would lose track of
    /// what the OS has been told, and of changes made in the meantime.
    state_file: Option<PathBuf>,
    monitor: Arc<Monitor>,
}

/// How often an upload's progress is passed on.
const UPLOAD_TICK: Duration = Duration::from_millis(200);

/// `(bytes done, total)`, for the OS's progress bar.
pub(crate) type ProgressFn<'a> = &'a (dyn Fn(u64, u64) + Send + Sync);

/// How the status report tells items apart.
fn key(id: &ItemId) -> String {
    format!("id:{id}")
}

impl Engine {
    /// `state_file` is where the snapshot persists between runs; `None`
    /// keeps it in memory only.
    pub async fn new(fs: Arc<dyn DynBackend>, state_file: Option<PathBuf>, monitor: Arc<Monitor>) -> Self {
        if let Some(dir) = state_file.as_deref().and_then(Path::parent) {
            let _ = std::fs::create_dir_all(dir);
        }
        let mut state = state_file.as_deref().and_then(State::load).unwrap_or_else(State::fresh);
        let mut no_feed = false;
        if state.feed_cursor.is_none() {
            // Take the feed position before anything is listed, so nothing
            // that changes after a listing can be missed.
            match fs.changes(None).await {
                Ok(c) => state.feed_cursor = Some(c.cursor),
                Err(Error::Unsupported) => no_feed = true,
                Err(_) => {} // unreachable for now; `poll` asks again
            }
        }
        monitor.set_known(state.counts());
        Engine {
            fs,
            monitor,
            state: Mutex::new(state),
            partial: Mutex::default(),
            mutations: AtomicU64::new(0),
            last_poll: Mutex::new(None),
            no_feed: AtomicBool::new(no_feed),
            poll_lock: Default::default(),
            state_file,
        }
    }

    fn persist(&self, st: &State) {
        if let Some(path) = &self.state_file {
            st.save(path);
        }
        self.monitor.set_known(st.counts());
    }

    /// Report how a backend call went. `item` is what it was about.
    fn note<T>(&self, operation: Operation, item: Option<(&str, Option<&str>)>, result: &Result<T>) {
        match result {
            Ok(_) => self.monitor.ok(operation, item.map(|(key, _)| key)),
            Err(e) => self.monitor.failed(operation, item, e),
        }
    }

    /// Where a child of `parent` is, for the status report.
    pub fn child_path(&self, parent: &ItemId, name: &str) -> String {
        self.state.lock().unwrap().child_path(parent, name)
    }

    pub fn backend(&self) -> &dyn DynBackend {
        &*self.fs
    }

    #[cfg(windows)]
    pub fn tracked(&self, id: &ItemId) -> bool {
        self.state.lock().unwrap().dirs.contains_key(id)
    }

    #[cfg(windows)]
    pub fn children(&self, id: &ItemId) -> Option<HashMap<ItemId, Entry>> {
        self.state.lock().unwrap().dirs.get(id).cloned()
    }

    pub fn anchor(&self) -> String {
        let st = self.state.lock().unwrap();
        format!("{}:{}", st.nonce, st.generation)
    }

    pub async fn stat(&self, id: &ItemId) -> Result<Entry> {
        if id.is_root() {
            return Ok(Entry::new(ItemId::root(), ItemId::root(), "/", crate::Metadata::dir()));
        }
        let entry = self.fs.stat(id).await;
        self.note(Operation::Stat, None, &entry);
        entry
    }

    /// One page of a directory, for the OS. The directory joins the snapshot
    /// once its last page has been handed out.
    pub async fn list(&self, dir: &ItemId, cursor: Option<String>) -> Result<Page<Entry>> {
        let page = self.fs.list(dir, cursor.clone()).await;
        self.note(Operation::List, None, &page);
        let page = page?;
        let seen = {
            let mut partial = self.partial.lock().unwrap();
            let mut seen = match cursor {
                None => HashMap::new(),
                Some(cursor) => match partial.remove(&(dir.clone(), cursor)) {
                    Some(seen) => seen,
                    // Another enumeration of this directory took the earlier
                    // pages with it. It records the complete listing; this
                    // one cannot.
                    None => return Ok(page),
                },
            };
            seen.extend(page.items.iter().map(|e| (e.id.clone(), e.clone())));
            if let Some(next) = &page.next {
                partial.insert((dir.clone(), next.clone()), seen);
                return Ok(page);
            }
            seen
        };
        let mut st = self.state.lock().unwrap();
        // An item listed here cannot also be in another directory.
        for id in seen.keys() {
            for (other, children) in st.dirs.iter_mut() {
                if other != dir {
                    children.remove(id);
                }
            }
        }
        st.dirs.insert(dir.clone(), seen);
        self.persist(&st);
        Ok(page)
    }

    async fn list_all(&self, dir: &ItemId) -> Result<HashMap<ItemId, Entry>> {
        let mut all = HashMap::new();
        let mut cursor = None;
        loop {
            let page = self.fs.list(dir, cursor).await?;
            all.extend(page.items.into_iter().map(|e| (e.id.clone(), e)));
            match page.next {
                Some(next) => cursor = Some(next),
                None => return Ok(all),
            }
        }
    }

    /// Windows requests byte ranges. Only acknowledge a chunk after reading
    /// it in full, as intermediate Cloud Files transfers must be page aligned.
    #[cfg(any(windows, target_os = "linux"))]
    pub async fn fetch_range(&self, entry: &Entry, range: Range<u64>, mut send: impl FnMut(u64, &[u8]) -> Result<()>) -> Result<()> {
        let path = self.child_path(&entry.parent, &entry.name);
        let result = async {
            let current = self.fs.stat(&entry.id).await?;
            if !same_content(entry, &current) {
                return Err(Error::unavailable("placeholder is stale"));
            }
            let total = range.end - range.start;
            let transfer = self.monitor.begin(Direction::Download, path.clone(), total);
            let mut reader = self.fs.read(&entry.id, Some(range.clone())).await?;
            let mut buf = vec![0; 256 * 1024];
            let mut offset = range.start;
            while offset < range.end {
                let n = (range.end - offset).min(buf.len() as u64) as usize;
                reader.read_exact(&mut buf[..n]).await?;
                send(offset, &buf[..n])?;
                offset += n as u64;
                transfer.progress(offset - range.start);
            }
            Ok(())
        }
        .await;
        self.note(Operation::Read, Some((&key(&entry.id), Some(&path))), &result);
        result
    }

    /// Download a file's contents to `dest`, reporting `(bytes done, total)`.
    pub async fn fetch(&self, id: &ItemId, dest: &Path, progress: &(dyn Fn(u64, u64) + Send + Sync)) -> Result<Entry> {
        let result = self.download(id, dest, progress).await;
        let path = self.state.lock().unwrap().path(id);
        self.note(Operation::Read, Some((&key(id), path.as_deref())), &result);
        result
    }

    async fn download(&self, id: &ItemId, dest: &Path, progress: &(dyn Fn(u64, u64) + Send + Sync)) -> Result<Entry> {
        // Metadata first: if the file changes while we read, the OS ends up
        // with newer contents than the version says and fetches again, rather
        // than older contents it believes are current.
        let entry = self.fs.stat(id).await?;
        let transfer = self.monitor.begin(
            Direction::Download,
            self.child_path(&entry.parent, &entry.name),
            entry.metadata.size,
        );
        let mut reader = self.fs.read(id, None).await?;
        let mut out = tokio::fs::File::create(dest).await?;
        let mut buf = vec![0u8; 256 * 1024];
        let mut done = 0u64;
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            out.write_all(&buf[..n]).await?;
            done += n as u64;
            transfer.progress(done);
            progress(done, entry.metadata.size.max(done));
        }
        out.flush().await?;
        Ok(entry)
    }

    /// `may_exist`: the OS is replaying items it already holds (after we lost
    /// our snapshot, say), so an existing item of the same name and kind is
    /// the same item, not a conflict.
    pub async fn create(
        &self,
        parent: &ItemId,
        name: &str,
        is_dir: bool,
        content: Option<&Path>,
        may_exist: bool,
        progress: ProgressFn<'_>,
    ) -> Result<Entry> {
        let path = self.child_path(parent, name);
        let result = self.create_at(parent, name, is_dir, content, may_exist, &path, progress).await;
        let operation = if is_dir { Operation::CreateDir } else { Operation::CreateFile };
        // No id yet, and a retry will name the same parent and name.
        self.note(operation, Some((&format!("new:{parent}/{name}"), Some(&path))), &result);
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_at(
        &self,
        parent: &ItemId,
        name: &str,
        is_dir: bool,
        content: Option<&Path>,
        may_exist: bool,
        path: &str,
        progress: ProgressFn<'_>,
    ) -> Result<Entry> {
        if may_exist {
            if let Some(existing) = self.find_child(parent, name).await.filter(|e| e.is_dir() == is_dir) {
                self.record(&existing);
                return Ok(existing);
            }
        }
        let entry = if is_dir {
            self.fs.create_dir(parent, name).await?
        } else {
            match content {
                Some(p) => {
                    let content = Content::from_path(p).await?;
                    let upload = self.fs.create_file(parent, name, &content);
                    self.upload(path.to_string(), &content, progress, upload).await?
                }
                None => {
                    let empty = EmptyFile::new().await?;
                    self.fs.create_file(parent, name, &Content::from_path(&empty.0).await?).await?
                }
            }
        };
        self.record(&entry);
        Ok(entry)
    }

    /// Run a backend upload, passing on the progress it reports.
    async fn upload<T>(
        &self,
        path: String,
        content: &Content,
        progress: ProgressFn<'_>,
        call: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let total = content.len();
        let transfer = self.monitor.begin(Direction::Upload, path, total);
        let mut call = std::pin::pin!(call);
        let mut tick = tokio::time::interval(UPLOAD_TICK);
        let mut last = 0;
        let result = loop {
            tokio::select! {
                result = &mut call => break result,
                _ = tick.tick() => {
                    let done = content.reported();
                    if done != last {
                        last = done;
                        transfer.progress(done);
                        progress(done, total);
                    }
                }
            }
        };
        if result.is_ok() && last != total {
            transfer.progress(total);
            progress(total, total);
        }
        result
    }

    /// If `create` failed with `AlreadyExists`, the item that is in the way.
    pub async fn find_child(&self, parent: &ItemId, name: &str) -> Option<Entry> {
        let mut cursor = None;
        loop {
            let page = self.fs.list(parent, cursor).await.ok()?;
            if let Some(found) = page.items.into_iter().find(|e| e.name == name) {
                return Some(found);
            }
            cursor = Some(page.next?);
        }
    }

    pub async fn modify(
        &self,
        id: &ItemId,
        new_name: Option<&str>,
        new_parent: Option<&ItemId>,
        content: Option<&Path>,
        progress: ProgressFn<'_>,
    ) -> Result<Entry> {
        let path = self.state.lock().unwrap().path(id);
        let result = self.modify_at(id, new_name, new_parent, content, path.as_deref(), progress).await;
        let operation = if content.is_some() { Operation::Write } else { Operation::Rename };
        self.note(operation, Some((&key(id), path.as_deref())), &result);
        result
    }

    async fn modify_at(
        &self,
        id: &ItemId,
        new_name: Option<&str>,
        new_parent: Option<&ItemId>,
        content: Option<&Path>,
        path: Option<&str>,
        progress: ProgressFn<'_>,
    ) -> Result<Entry> {
        let mut entry = None;
        if let Some(p) = content {
            let content = Content::from_path(p).await?;
            let shown = path.map(str::to_string).unwrap_or_else(|| id.to_string());
            let upload = self.fs.write(id, &content);
            entry = Some(self.upload(shown, &content, progress, upload).await?);
        }
        if new_name.is_some() || new_parent.is_some() {
            let cur = match entry.take() {
                Some(e) => e,
                None => self.fs.stat(id).await?,
            };
            let parent = new_parent.unwrap_or(&cur.parent);
            let name = new_name.unwrap_or(&cur.name);
            entry = Some(self.fs.rename(id, parent, name).await?);
        }
        let entry = match entry {
            Some(e) => e,
            None => self.fs.stat(id).await?, // only metadata we don't sync changed
        };
        self.record(&entry);
        Ok(entry)
    }

    pub async fn remove(&self, id: &ItemId) -> Result<()> {
        let path = self.state.lock().unwrap().path(id);
        let result = match self.fs.remove(id).await {
            Err(Error::NotFound) => Ok(()),
            other => other,
        };
        self.note(Operation::Remove, Some((&key(id), path.as_deref())), &result);
        result?;
        let mut st = self.state.lock().unwrap();
        self.mutations.fetch_add(1, Ordering::SeqCst);
        st.dirs.remove(id);
        st.forget(id);
        self.persist(&st);
        Ok(())
    }

    /// Note a change the OS itself made, so it is not reported back to it.
    fn record(&self, entry: &Entry) {
        let mut st = self.state.lock().unwrap();
        self.mutations.fetch_add(1, Ordering::SeqCst);
        st.forget(&entry.id);
        if let Some(children) = st.dirs.get_mut(&entry.parent) {
            children.insert(entry.id.clone(), entry.clone());
        }
        self.persist(&st);
    }

    /// Look for remote changes and log them; returns whether there were any.
    /// Does nothing if a poll finished less than
    /// `fresh` ago: several things ask for a poll at about the same time (the
    /// OS enumerating changes, the timer), and one round trip serves them all.
    pub async fn poll_unless_newer_than(&self, fresh: Duration) -> bool {
        let _serial = self.poll_lock.lock().await;
        if self.last_poll.lock().unwrap().is_some_and(|at| at.elapsed() < fresh) {
            return false;
        }
        let mut cursor = self.state.lock().unwrap().feed_cursor.clone();
        if cursor.is_none() && !self.no_feed.load(Ordering::Relaxed) {
            // The feed could not be reached at startup; it may be back.
            match self.fs.changes(None).await {
                Ok(c) => {
                    self.state.lock().unwrap().feed_cursor = Some(c.cursor.clone());
                    // What changed before this cursor is only found by diffing, once.
                    let _ = self.poll_diff().await;
                    cursor = Some(c.cursor);
                }
                Err(Error::Unsupported) => self.no_feed.store(true, Ordering::Relaxed),
                Err(_) => {}
            }
        }
        let (changed, error) = match cursor {
            Some(cursor) => self.poll_feed(cursor).await,
            None => self.poll_diff().await,
        };
        match error {
            Some(e) => self.monitor.failed(Operation::Poll, None, &e),
            None => {
                self.monitor.ok(Operation::Poll, None);
                self.monitor.checked();
            }
        }
        *self.last_poll.lock().unwrap() = Some(Instant::now());
        changed
    }

    /// Whether anything changed, and what went wrong if the backend could
    /// not be asked.
    async fn poll_feed(&self, mut cursor: String) -> (bool, Option<Error>) {
        let mut incoming = Vec::new();
        loop {
            match self.fs.changes(Some(cursor.clone())).await {
                Ok(page) => {
                    incoming.extend(page.changes);
                    cursor = page.cursor;
                    if !page.more {
                        break;
                    }
                }
                Err(Error::CursorExpired) => {
                    // We no longer know what the OS is missing. Start a new
                    // snapshot: its anchors will not match, and the OS
                    // enumerates everything again.
                    let restart = self.fs.changes(None).await.ok().map(|c| c.cursor);
                    let mut st = self.state.lock().unwrap();
                    *st = State::fresh();
                    st.feed_cursor = restart;
                    self.persist(&st);
                    return (true, None);
                }
                Err(Error::Unsupported) => {
                    self.state.lock().unwrap().feed_cursor = None;
                    return self.poll_diff().await;
                }
                Err(e) => return (false, Some(e)), // same cursor next time
            }
        }

        let mut st = self.state.lock().unwrap();
        let mut changes = Vec::new();
        for change in incoming {
            match change {
                Change::Updated(e) => {
                    if st.dirs.get(&e.parent).and_then(|d| d.get(&e.id)).is_some_and(|old| same(old, &e)) {
                        continue; // our own write coming back
                    }
                    let known = st.forget(&e.id);
                    if let Some(children) = st.dirs.get_mut(&e.parent) {
                        children.insert(e.id.clone(), e.clone());
                        changes.push(Change::Updated(e));
                    } else if known {
                        // Moved somewhere the OS has not looked.
                        st.dirs.remove(&e.id);
                        changes.push(Change::Deleted(e.id));
                    }
                }
                Change::Deleted(id) => {
                    st.dirs.remove(&id);
                    if st.forget(&id) {
                        changes.push(Change::Deleted(id));
                    }
                }
            }
        }
        let changed = !changes.is_empty();
        if changed {
            st.append(changes);
        }
        if changed || st.feed_cursor.as_deref() != Some(&cursor) {
            st.feed_cursor = Some(cursor);
            self.persist(&st);
        }
        (changed, None)
    }

    /// Re-list every directory the OS knows about and log what differs.
    async fn poll_diff(&self) -> (bool, Option<Error>) {
        let failed: Mutex<Option<Error>> = Mutex::new(None);
        let started = self.mutations.load(Ordering::SeqCst);
        let tracked: Vec<ItemId> = self.state.lock().unwrap().dirs.keys().cloned().collect();

        // None = the directory itself is gone.
        let fresh: Vec<(ItemId, Option<HashMap<ItemId, Entry>>)> = stream::iter(tracked)
            .map(|dir| {
                let failed = &failed;
                async move {
                    match self.list_all(&dir).await {
                        Ok(children) => Some((dir, Some(children))),
                        Err(Error::NotFound) => Some((dir, None)),
                        Err(e) => {
                            // Keep the old snapshot, try again next time.
                            *failed.lock().unwrap() = Some(e);
                            None
                        }
                    }
                }
            })
            .buffer_unordered(POLL_CONCURRENCY)
            .filter_map(|x| async move { x })
            .collect()
            .await;

        let failed = failed.into_inner().unwrap();
        let mut st = self.state.lock().unwrap();
        if self.mutations.load(Ordering::SeqCst) != started {
            // The OS changed something while we were listing. These listings
            // may predate that change, and diffing them would undo it in the
            // OS's eyes (a file just created would be reported deleted).
            return (false, failed);
        }
        // Diff across all directories at once so a move is an update, not delete + create.
        let mut old_all: HashMap<ItemId, Entry> = HashMap::new();
        let mut new_all: HashMap<ItemId, Entry> = HashMap::new();
        for (dir, listing) in fresh {
            let Some(old) = st.dirs.remove(&dir) else { continue }; // untracked meanwhile
            old_all.extend(old);
            if let Some(new) = listing {
                new_all.extend(new.iter().map(|(k, v)| (k.clone(), v.clone())));
                st.dirs.insert(dir, new);
            }
        }
        let mut changes = Vec::new();
        for (id, entry) in &new_all {
            if !old_all.get(id).is_some_and(|old| same(old, entry)) {
                changes.push(Change::Updated(entry.clone()));
            }
        }
        for id in old_all.keys() {
            if !new_all.contains_key(id) {
                changes.push(Change::Deleted(id.clone()));
            }
        }
        if changes.is_empty() {
            return (false, failed);
        }
        st.append(changes);
        self.persist(&st);
        (true, failed)
    }

    /// Changes since `anchor`, or `None` if the anchor is not from this
    /// snapshot (the OS must then enumerate from scratch).
    pub async fn changes_since(&self, anchor: &str) -> Option<ChangeSet> {
        let (nonce, generation) = anchor.rsplit_once(':')?;
        let since: u64 = generation.parse().ok()?;
        self.poll_unless_newer_than(FRESH).await;
        let st = self.state.lock().unwrap();
        if st.nonce != nonce || since < st.log_floor || since > st.generation {
            return None;
        }
        // Keep only the latest change per item.
        let mut latest: HashMap<&ItemId, &Change> = HashMap::new();
        let mut order: Vec<&ItemId> = Vec::new();
        for (g, change) in &st.log {
            if *g <= since {
                continue;
            }
            let id = match change {
                Change::Updated(e) => &e.id,
                Change::Deleted(id) => id,
            };
            if latest.insert(id, change).is_none() {
                order.push(id);
            }
        }
        Some(ChangeSet {
            changes: order.into_iter().map(|id| latest[id].clone()).collect(),
            anchor: format!("{}:{}", st.nonce, st.generation),
        })
    }
}

/// A zero-length temporary file, removed on drop.
struct EmptyFile(PathBuf);

impl EmptyFile {
    async fn new() -> Result<Self> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("cebolla-empty-{}-{n}", std::process::id()));
        tokio::fs::write(&path, b"").await?;
        Ok(EmptyFile(path))
    }
}

impl Drop for EmptyFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Kind, Metadata};

    /// In-memory backend. `page_size` splits listings; `feed` turns on a
    /// change feed whose cursor is an index into `journal`.
    #[derive(Default)]
    struct MemFs {
        items: Mutex<HashMap<ItemId, (Entry, Vec<u8>)>>,
        journal: Mutex<Vec<Change>>,
        page_size: Option<usize>,
        feed: bool,
        lists: std::sync::atomic::AtomicUsize,
        /// Makes `list` and `create_file` fail.
        broken: Mutex<Option<fn() -> Error>>,
    }

    impl MemFs {
        fn put(&self, id: &str, parent: &ItemId, name: &str, kind: Kind, data: &[u8]) {
            let mut meta = Metadata::file(data.len() as u64);
            meta.kind = kind;
            let e = Entry::new(ItemId::new(id), parent.clone(), name, meta);
            self.journal.lock().unwrap().push(Change::Updated(e.clone()));
            self.items.lock().unwrap().insert(e.id.clone(), (e, data.to_vec()));
        }
        fn check(&self) -> Result<()> {
            match *self.broken.lock().unwrap() {
                Some(error) => Err(error()),
                None => Ok(()),
            }
        }
        fn del(&self, id: &str) {
            self.items.lock().unwrap().remove(&ItemId::new(id));
            self.journal.lock().unwrap().push(Change::Deleted(ItemId::new(id)));
        }
    }

    impl Backend for Arc<MemFs> {
        async fn stat(&self, id: &ItemId) -> Result<Entry> {
            self.items.lock().unwrap().get(id).map(|x| x.0.clone()).ok_or(Error::NotFound)
        }
        async fn list(&self, dir: &ItemId, cursor: Option<String>) -> Result<Page<Entry>> {
            self.lists.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.check()?;
            let m = self.items.lock().unwrap();
            if !dir.is_root() && !m.contains_key(dir) {
                return Err(Error::NotFound);
            }
            let mut all: Vec<Entry> = m.values().filter(|x| &x.0.parent == dir).map(|x| x.0.clone()).collect();
            all.sort_by(|a, b| a.name.cmp(&b.name));
            let Some(size) = self.page_size else { return Ok(Page::all(all)) };
            let start: usize = cursor.map(|c| c.parse().unwrap()).unwrap_or(0);
            let end = (start + size).min(all.len());
            Ok(Page {
                items: all[start..end].to_vec(),
                next: (end < all.len()).then(|| end.to_string()),
            })
        }
        async fn read(&self, id: &ItemId, range: Option<Range<u64>>) -> Result<Reader> {
            let data = self.items.lock().unwrap().get(id).ok_or(Error::NotFound)?.1.clone();
            let data = match range {
                Some(r) => data[(r.start as usize).min(data.len())..(r.end as usize).min(data.len())].to_vec(),
                None => data,
            };
            Ok(Box::pin(std::io::Cursor::new(data)))
        }
        async fn create_file(&self, parent: &ItemId, name: &str, content: &Content) -> Result<Entry> {
            self.check()?;
            let data = tokio::fs::read(content.path()).await?;
            assert_eq!(data.len() as u64, content.len());
            self.put(name, parent, name, Kind::File, &data);
            Backend::stat(self, &ItemId::new(name)).await
        }
        async fn remove(&self, id: &ItemId) -> Result<()> {
            self.items.lock().unwrap().remove(id).map(|_| ()).ok_or(Error::NotFound)
        }
        async fn changes(&self, cursor: Option<String>) -> Result<Changes> {
            if !self.feed {
                return Err(Error::Unsupported);
            }
            let journal = self.journal.lock().unwrap();
            let Some(cursor) = cursor else {
                return Ok(Changes {
                    changes: vec![],
                    cursor: journal.len().to_string(),
                    more: false,
                });
            };
            if cursor == "expired" {
                return Err(Error::CursorExpired);
            }
            let from: usize = cursor.parse().unwrap();
            // One change per page, to exercise `more`.
            let changes: Vec<Change> = journal.iter().skip(from).take(1).cloned().collect();
            let at = from + changes.len();
            Ok(Changes {
                changes,
                cursor: at.to_string(),
                more: at < journal.len(),
            })
        }
    }

    fn ids(cs: &ChangeSet) -> (Vec<String>, Vec<String>) {
        let (mut up, mut del) = (vec![], vec![]);
        for c in &cs.changes {
            match c {
                Change::Updated(e) => up.push(e.id.to_string()),
                Change::Deleted(id) => del.push(id.to_string()),
            }
        }
        up.sort();
        del.sort();
        (up, del)
    }

    fn strs(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    async fn check_change_detection(fs: Arc<MemFs>) {
        let root = ItemId::root();
        fs.put("d", &root, "docs", Kind::Dir, b"");
        fs.put("a", &root, "a.txt", Kind::File, b"one");
        fs.put("b", &ItemId::new("d"), "b.txt", Kind::File, b"two");
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;

        assert_eq!(engine.list(&root, None).await.unwrap().items.len(), 2);
        engine.list(&ItemId::new("d"), None).await.unwrap();
        let a0 = engine.anchor();
        assert!(engine.changes_since(&a0).await.unwrap().changes.is_empty());

        // Remote: edit a, move b to the root, add c.
        fs.put("a", &root, "a.txt", Kind::File, b"one!!");
        fs.put("b", &root, "b.txt", Kind::File, b"two");
        fs.put("c", &root, "c.txt", Kind::File, b"new");
        let cs = engine.changes_since(&a0).await.unwrap();
        assert_eq!(ids(&cs), (strs(&["a", "b", "c"]), vec![]));
        assert!(engine.changes_since(&cs.anchor).await.unwrap().changes.is_empty());

        // Remote delete; an old anchor still sees everything since then.
        fs.del("c");
        assert_eq!(ids(&engine.changes_since(&cs.anchor).await.unwrap()), (vec![], strs(&["c"])));
        assert_eq!(ids(&engine.changes_since(&a0).await.unwrap()), (strs(&["a", "b"]), strs(&["c"])));

        // Changes made through the engine are not echoed back.
        let a1 = engine.anchor();
        engine.remove(&ItemId::new("a")).await.unwrap();
        engine.create(&root, "local.txt", false, None, false, &|_, _| {}).await.unwrap();
        assert!(engine.changes_since(&a1).await.unwrap().changes.is_empty());

        // Anchors from another snapshot are rejected.
        assert!(engine.changes_since("other:0").await.is_none());
    }

    #[tokio::test]
    async fn detects_remote_changes_by_diffing() {
        check_change_detection(Arc::new(MemFs::default())).await;
    }

    #[tokio::test]
    async fn detects_remote_changes_through_a_feed() {
        let fs = Arc::new(MemFs {
            feed: true,
            ..Default::default()
        });
        check_change_detection(fs.clone()).await;
        // Only the OS's own two listings and the engine's `may_exist`-free
        // create: the feed replaces re-listing.
        assert_eq!(fs.lists.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn expired_feed_cursor_starts_a_new_snapshot() {
        let fs = Arc::new(MemFs {
            feed: true,
            ..Default::default()
        });
        fs.put("a", &ItemId::root(), "a.txt", Kind::File, b"one");
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        engine.list(&ItemId::root(), None).await.unwrap();
        let anchor = engine.anchor();
        engine.state.lock().unwrap().feed_cursor = Some("expired".into());
        assert!(engine.changes_since(&anchor).await.is_none());
        // The new snapshot is usable straight away.
        let anchor = engine.anchor();
        engine.list(&ItemId::root(), None).await.unwrap();
        fs.put("b", &ItemId::root(), "b.txt", Kind::File, b"two");
        assert_eq!(ids(&engine.changes_since(&anchor).await.unwrap()), (strs(&["b"]), vec![]));
    }

    #[tokio::test]
    async fn paged_listings_join_the_snapshot_when_complete() {
        let root = ItemId::root();
        let fs = Arc::new(MemFs {
            page_size: Some(2),
            ..Default::default()
        });
        for name in ["a", "b", "c", "d", "e"] {
            fs.put(name, &root, name, Kind::File, b"x");
        }
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        let anchor = engine.anchor();
        let mut cursor = None;
        let mut seen = 0;
        loop {
            let page = engine.list(&root, cursor).await.unwrap();
            assert!(page.items.len() <= 2);
            seen += page.items.len();
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(seen, 5);
        fs.del("e");
        fs.put("f", &root, "f", Kind::File, b"x");
        assert_eq!(ids(&engine.changes_since(&anchor).await.unwrap()), (strs(&["f"]), strs(&["e"])));
    }

    #[tokio::test]
    async fn interleaved_enumerations_of_one_directory_do_not_mix() {
        let root = ItemId::root();
        let fs = Arc::new(MemFs {
            page_size: Some(2),
            ..Default::default()
        });
        for name in ["a", "b", "c", "d"] {
            fs.put(name, &root, name, Kind::File, b"x");
        }
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        let anchor = engine.anchor();
        let first = engine.list(&root, None).await.unwrap();
        // A second enumeration runs to completion in between.
        let other = engine.list(&root, None).await.unwrap();
        engine.list(&root, other.next).await.unwrap();
        engine.list(&root, first.next).await.unwrap();
        // The snapshot holds all four: deleting one from the first page is noticed.
        fs.del("a");
        assert_eq!(ids(&engine.changes_since(&anchor).await.unwrap()), (vec![], strs(&["a"])));
    }

    #[tokio::test]
    async fn timestamp_jitter_is_not_a_change_when_there_is_a_version() {
        let root = ItemId::root();
        let fs = Arc::new(MemFs::default());
        fs.put("a", &root, "a.txt", Kind::File, b"one");
        let versioned = |secs| {
            let meta = Metadata::file(3)
                .with_version("v1".to_string())
                .with_modified(UNIX_EPOCH + Duration::from_secs(secs));
            (Entry::new(ItemId::new("a"), ItemId::root(), "a.txt", meta), b"one".to_vec())
        };
        fs.items.lock().unwrap().insert(ItemId::new("a"), versioned(10));
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        engine.list(&root, None).await.unwrap();
        let anchor = engine.anchor();
        fs.items.lock().unwrap().insert(ItemId::new("a"), versioned(11));
        assert!(engine.changes_since(&anchor).await.unwrap().changes.is_empty());
    }

    #[cfg(any(windows, target_os = "linux"))]
    #[tokio::test]
    async fn ranged_fetch_preserves_offsets_and_rejects_stale_placeholders() {
        let fs = Arc::new(MemFs::default());
        let bytes: Vec<u8> = (0..300_123).map(|i| (i % 251) as u8).collect();
        fs.put("a", &ItemId::root(), "file", Kind::File, &bytes);
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        let entry = engine.stat(&ItemId::new("a")).await.unwrap();
        let mut received = Vec::new();
        engine
            .fetch_range(&entry, 4096..300_123, |offset, data| {
                assert_eq!(offset as usize, received.len() + 4096);
                received.extend_from_slice(data);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(received, bytes[4096..]);
        fs.put("a", &ItemId::root(), "file", Kind::File, b"changed");
        assert!(engine.fetch_range(&entry, 0..1, |_, _| panic!("stale transfer")).await.is_err());
    }

    #[tokio::test]
    async fn fetch_reports_progress() {
        let fs = Arc::new(MemFs::default());
        fs.put("a", &ItemId::root(), "a.bin", Kind::File, &vec![7u8; 600_000]);
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        let dest = std::env::temp_dir().join(format!("cebolla-fetch-{}", std::process::id()));
        let last = Mutex::new((0, 0));
        let entry = engine
            .fetch(&ItemId::new("a"), &dest, &|done, total| *last.lock().unwrap() = (done, total))
            .await
            .unwrap();
        assert_eq!(entry.metadata.size, 600_000);
        assert_eq!(*last.lock().unwrap(), (600_000, 600_000));
        assert_eq!(std::fs::read(&dest).unwrap().len(), 600_000);
        let _ = std::fs::remove_file(&dest);
    }

    #[tokio::test]
    async fn snapshot_survives_a_restart() {
        let root = ItemId::root();
        let file = std::env::temp_dir().join(format!("cebolla-test-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&file);
        let fs = Arc::new(MemFs::default());
        fs.put("a", &root, "a.txt", Kind::File, b"one");
        fs.put("b", &root, "b.txt", Kind::File, b"two");

        let engine = Engine::new(Arc::new(fs.clone()), Some(file.clone()), Monitor::in_memory()).await;
        engine.list(&root, None).await.unwrap();
        let anchor = engine.anchor();
        drop(engine);

        // Changes made while nothing was running.
        fs.put("c", &root, "c.txt", Kind::File, b"new");
        fs.del("b");

        let engine = Engine::new(Arc::new(fs.clone()), Some(file.clone()), Monitor::in_memory()).await;
        let cs = engine.changes_since(&anchor).await.expect("anchor still valid after restart");
        assert_eq!(ids(&cs), (strs(&["c"]), strs(&["b"])));
        let _ = std::fs::remove_file(&file);
    }

    #[tokio::test]
    async fn status_follows_transfers_and_failures() {
        use crate::{ErrorKind, SyncState};
        let fs = Arc::new(MemFs::default());
        let root = ItemId::root();
        fs.put("d", &root, "docs", Kind::Dir, b"");
        fs.put("b", &ItemId::new("d"), "b.txt", Kind::File, &[7u8; 1000]);
        let engine = Engine::new(Arc::new(fs.clone()), None, Monitor::in_memory()).await;
        let status = || engine.monitor.status();
        engine.list(&root, None).await.unwrap();
        engine.list(&ItemId::new("d"), None).await.unwrap();
        assert_eq!((status().known.files, status().known.dirs, status().known.bytes), (1, 1, 1000));

        // A download shows up, with its path, while it runs.
        let dest = std::env::temp_dir().join(format!("cebolla-status-fetch-{}", std::process::id()));
        let during = Mutex::new(None);
        let watch = |_done: u64, _total: u64| *during.lock().unwrap() = Some(status());
        engine.fetch(&ItemId::new("b"), &dest, &watch).await.unwrap();
        let _ = std::fs::remove_file(&dest);
        let during = during.into_inner().unwrap().expect("progress was reported");
        assert_eq!(during.state(), SyncState::Syncing);
        assert_eq!(during.transfers[0].path, "docs/b.txt");
        assert_eq!((during.downloading().bytes_done, during.downloading().bytes_total), (1000, 1000));
        assert_eq!(status().state(), SyncState::Idle);

        // The backend goes away: polls and uploads fail.
        *fs.broken.lock().unwrap() = Some(|| Error::unavailable("no network"));
        engine.changes_since(&engine.anchor()).await;
        assert_eq!(status().state(), SyncState::Offline);
        assert!(status().last_checked.is_none());
        assert!(engine
            .create(&ItemId::new("d"), "new.txt", false, None, false, &|_, _| {})
            .await
            .is_err());
        let failure = status().failures.pop().expect("the failed upload is listed");
        assert_eq!(
            (failure.path.as_deref(), failure.kind),
            (Some("docs/new.txt"), ErrorKind::Unavailable)
        );

        // It comes back: the retry clears the failure, the poll the problem.
        *fs.broken.lock().unwrap() = None;
        engine
            .create(&ItemId::new("d"), "new.txt", false, None, false, &|_, _| {})
            .await
            .unwrap();
        engine.changes_since(&engine.anchor()).await;
        assert!(status().failures.is_empty());
        assert_eq!(status().state(), SyncState::Idle);
        assert!(status().last_checked.is_some());
    }

    #[tokio::test]
    async fn uploads_pass_on_the_progress_the_backend_reports() {
        /// Uploads in four steps, reporting each.
        struct Slow;
        impl Backend for Slow {
            async fn stat(&self, _: &ItemId) -> Result<Entry> {
                Err(Error::NotFound)
            }
            async fn list(&self, _: &ItemId, _: Option<String>) -> Result<Page<Entry>> {
                Ok(Page::all(vec![]))
            }
            async fn read(&self, _: &ItemId, _: Option<Range<u64>>) -> Result<Reader> {
                Err(Error::NotFound)
            }
            async fn create_file(&self, parent: &ItemId, name: &str, content: &Content) -> Result<Entry> {
                for step in 1..=4 {
                    tokio::time::sleep(UPLOAD_TICK * 2).await;
                    content.report_progress(content.len() * step / 4);
                }
                Ok(Entry::new(ItemId::new(name), parent.clone(), name, Metadata::file(content.len())))
            }
        }
        let engine = Engine::new(Arc::new(Slow), None, Monitor::in_memory()).await;
        let file = std::env::temp_dir().join(format!("cebolla-upload-{}", std::process::id()));
        std::fs::write(&file, [1u8; 400]).unwrap();
        let seen = Mutex::new(Vec::new());
        let during = Mutex::new(Vec::new());
        let report = |done: u64, total: u64| {
            seen.lock().unwrap().push((done, total));
            during.lock().unwrap().push(engine.monitor.status().uploading());
        };
        engine
            .create(&ItemId::root(), "a.bin", false, Some(&file), false, &report)
            .await
            .unwrap();
        let _ = std::fs::remove_file(&file);
        assert_eq!(*seen.lock().unwrap(), [(100, 400), (200, 400), (300, 400), (400, 400)]);
        let during = during.lock().unwrap();
        assert_eq!((during[1].bytes_done, during[1].bytes_total), (200, 400));
        assert_eq!(engine.monitor.status().uploading().files, 0);
    }
}
