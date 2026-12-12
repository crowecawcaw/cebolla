//! For storage addressed by path rather than by stable identifier: S3,
//! WebDAV, SFTP, a plain directory.
//!
//! Implement [`PathBackend`], then wrap it in [`ByPath`] to get a
//! [`Backend`](crate::Backend). `ByPath` hands the OS identifiers that survive
//! local renames and moves, and keeps the table from identifier to current
//! path on disk.
//!
//! Paths are relative, `/`-separated, with no leading or trailing slash. The
//! root directory is the empty string.

use crate::{Backend, Config, Content, Entry, Error, ItemId, Metadata, Notifier, Page, Reader, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::hash_map::RandomState, collections::HashMap, future::Future, hash::BuildHasher, hash::Hasher, ops::Range, path::PathBuf,
    sync::Mutex,
};

/// A child of a directory, as listed by a [`PathBackend`].
#[derive(Clone, PartialEq, Debug)]
pub struct DirEntry {
    pub name: String,
    pub metadata: Metadata,
}

impl DirEntry {
    pub fn new(name: impl Into<String>, metadata: Metadata) -> Self {
        DirEntry {
            name: name.into(),
            metadata,
        }
    }
}

/// Storage addressed by path.
///
/// Only `stat`, `list` and `read` are required; a backend that leaves the
/// rest at their defaults is read-only. Calls arrive concurrently.
pub trait PathBackend: Send + Sync + 'static {
    fn stat(&self, path: &str) -> impl Future<Output = Result<Metadata>> + Send;

    /// Direct children of a directory, one page at a time; see
    /// [`Backend::list`](crate::Backend::list).
    fn list(&self, dir: &str, cursor: Option<String>) -> impl Future<Output = Result<Page<DirEntry>>> + Send;

    /// Contents of a file: all of it, or just `range`.
    fn read(&self, path: &str, range: Option<Range<u64>>) -> impl Future<Output = Result<Reader>> + Send;

    /// The parent exists and `path` does not.
    fn create_dir(&self, path: &str) -> impl Future<Output = Result<Metadata>> + Send {
        let _ = path;
        async { Err(Error::Unsupported) }
    }

    /// Create a file or replace its contents.
    fn write(&self, path: &str, content: &Content) -> impl Future<Output = Result<Metadata>> + Send {
        let _ = (path, content);
        async { Err(Error::Unsupported) }
    }

    /// Move a file, or a directory and everything in it. `to` does not exist.
    fn rename(&self, from: &str, to: &str) -> impl Future<Output = Result<()>> + Send {
        let _ = (from, to);
        async { Err(Error::Unsupported) }
    }

    /// Delete a file, or a directory and everything in it.
    fn remove(&self, path: &str) -> impl Future<Output = Result<()>> + Send {
        let _ = path;
        async { Err(Error::Unsupported) }
    }

    /// See [`Backend::watch`](crate::Backend::watch).
    fn watch(&self, notifier: Notifier) {
        let _ = notifier;
    }
}

/// `dir` + `/` + `name`, minding the root.
pub fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() {
        name.to_string()
    } else {
        format!("{dir}/{name}")
    }
}

/// Splits a path into its parent directory and its name.
pub fn split(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

#[derive(Default, Serialize, Deserialize)]
struct Table {
    paths: HashMap<ItemId, String>,
    #[serde(skip)]
    ids: HashMap<String, ItemId>,
}

impl Table {
    fn path(&self, id: &ItemId) -> Result<String> {
        if id.is_root() {
            return Ok(String::new());
        }
        self.paths.get(id).cloned().ok_or(Error::NotFound)
    }

    /// The id for `path`, assigning one if it is new. Second value: whether
    /// the table changed.
    fn id(&mut self, path: &str) -> (ItemId, bool) {
        if path.is_empty() {
            return (ItemId::root(), false);
        }
        if let Some(id) = self.ids.get(path) {
            return (id.clone(), false);
        }
        // Random, never reused: an id the OS holds must not come to mean a
        // different item, even if this table is lost or fails to save.
        let id = loop {
            let id = ItemId::new(format!("{:016x}", RandomState::new().build_hasher().finish()));
            if !self.paths.contains_key(&id) {
                break id;
            }
        };
        self.paths.insert(id.clone(), path.to_string());
        self.ids.insert(path.to_string(), id.clone());
        (id, true)
    }

    /// Entries at `path` or below it.
    fn subtree(&self, path: &str) -> Vec<(ItemId, String)> {
        let below = format!("{path}/");
        self.paths
            .iter()
            .filter(|(_, p)| *p == path || p.starts_with(&below))
            .map(|(i, p)| (i.clone(), p.clone()))
            .collect()
    }

    fn forget(&mut self, path: &str) {
        for (id, p) in self.subtree(path) {
            self.paths.remove(&id);
            self.ids.remove(&p);
        }
    }

    fn moved(&mut self, from: &str, to: &str) {
        self.forget(to);
        for (id, p) in self.subtree(from) {
            let new = format!("{to}{}", &p[from.len()..]);
            self.ids.remove(&p);
            self.ids.insert(new.clone(), id.clone());
            self.paths.insert(id, new);
        }
    }
}

/// Adapts a [`PathBackend`] into a [`Backend`](crate::Backend).
///
/// Items renamed or moved on the remote by someone else look like a deletion
/// plus a new item, since a path is all there is to go on.
pub struct ByPath<P> {
    inner: P,
    table: Mutex<Table>,
    file: Option<PathBuf>,
}

impl<P: PathBackend> ByPath<P> {
    /// Keeps the identifier table in [`Config::state_dir`].
    pub fn new(inner: P, config: &Config) -> Self {
        let dir = config.state_dir();
        let _ = std::fs::create_dir_all(&dir);
        Self::with_table(inner, Some(dir.join("paths.json")))
    }

    /// Keeps the identifier table in memory only: identifiers change every
    /// run, so this is for tests.
    pub fn in_memory(inner: P) -> Self {
        Self::with_table(inner, None)
    }

    fn with_table(inner: P, file: Option<PathBuf>) -> Self {
        let mut table: Table = file
            .as_ref()
            .and_then(|f| std::fs::read(f).ok())
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default();
        table.ids = table.paths.iter().map(|(id, path)| (path.clone(), id.clone())).collect();
        ByPath {
            inner,
            table: Mutex::new(table),
            file,
        }
    }

    pub fn inner(&self) -> &P {
        &self.inner
    }

    fn update<T>(&self, change: impl FnOnce(&mut Table) -> (T, bool)) -> T {
        let mut table = self.table.lock().unwrap();
        let (out, dirty) = change(&mut table);
        if let (true, Some(file)) = (dirty, &self.file) {
            let tmp = file.with_extension("tmp");
            if serde_json::to_vec(&*table)
                .ok()
                .and_then(|b| std::fs::write(&tmp, b).ok())
                .is_some()
            {
                let _ = std::fs::rename(&tmp, file);
            }
        }
        out
    }

    fn path(&self, id: &ItemId) -> Result<String> {
        self.table.lock().unwrap().path(id)
    }

    fn entry(&self, path: &str, metadata: Metadata) -> Entry {
        let (dir, name) = split(path);
        self.update(|t| {
            let (parent, a) = t.id(dir);
            let (id, b) = t.id(path);
            (Entry::new(id, parent, name, metadata), a || b)
        })
    }

    /// The path for a new child, which must not exist yet.
    async fn vacant(&self, parent: &ItemId, name: &str) -> Result<String> {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(Error::PermissionDenied);
        }
        let path = join(&self.path(parent)?, name);
        match self.inner.stat(&path).await {
            Ok(_) => Err(Error::AlreadyExists),
            Err(Error::NotFound) => Ok(path),
            Err(e) => Err(e),
        }
    }
}

impl<P: PathBackend> Backend for ByPath<P> {
    async fn stat(&self, id: &ItemId) -> Result<Entry> {
        let path = self.path(id)?;
        match self.inner.stat(&path).await {
            Ok(metadata) => Ok(self.entry(&path, metadata)),
            Err(Error::NotFound) => {
                // Unless it was renamed while we were away, in which case the path is someone else's now.
                self.update(|t| {
                    (
                        if t.paths.get(id) == Some(&path) {
                            t.forget(&path)
                        },
                        true,
                    )
                });
                Err(Error::NotFound)
            }
            Err(e) => Err(e),
        }
    }

    async fn list(&self, dir: &ItemId, cursor: Option<String>) -> Result<Page<Entry>> {
        let path = self.path(dir)?;
        let page = self.inner.list(&path, cursor).await?;
        let items = self.update(|t| {
            let mut dirty = false;
            let items = page
                .items
                .into_iter()
                .map(|child| {
                    let (id, new) = t.id(&join(&path, &child.name));
                    dirty |= new;
                    Entry::new(id, dir.clone(), child.name, child.metadata)
                })
                .collect();
            (items, dirty)
        });
        Ok(Page { items, next: page.next })
    }

    async fn read(&self, id: &ItemId, range: Option<Range<u64>>) -> Result<Reader> {
        self.inner.read(&self.path(id)?, range).await
    }

    async fn create_dir(&self, parent: &ItemId, name: &str) -> Result<Entry> {
        let path = self.vacant(parent, name).await?;
        let metadata = self.inner.create_dir(&path).await?;
        Ok(self.entry(&path, metadata))
    }

    async fn create_file(&self, parent: &ItemId, name: &str, content: &Content) -> Result<Entry> {
        let path = self.vacant(parent, name).await?;
        let metadata = self.inner.write(&path, content).await?;
        Ok(self.entry(&path, metadata))
    }

    async fn write(&self, id: &ItemId, content: &Content) -> Result<Entry> {
        let path = self.path(id)?;
        let metadata = self.inner.write(&path, content).await?;
        Ok(self.entry(&path, metadata))
    }

    async fn rename(&self, id: &ItemId, new_parent: &ItemId, new_name: &str) -> Result<Entry> {
        let from = self.path(id)?;
        if join(&self.path(new_parent)?, new_name) != from {
            let to = self.vacant(new_parent, new_name).await?;
            if to.starts_with(&format!("{from}/")) {
                return Err(Error::PermissionDenied); // into itself
            }
            self.inner.rename(&from, &to).await?;
            self.update(|t| (t.moved(&from, &to), true));
        }
        let path = self.path(id)?;
        let metadata = self.inner.stat(&path).await?;
        Ok(self.entry(&path, metadata))
    }

    async fn remove(&self, id: &ItemId) -> Result<()> {
        let path = self.path(id)?;
        if path.is_empty() {
            return Err(Error::PermissionDenied);
        }
        self.inner.remove(&path).await?;
        self.update(|t| {
            (
                if t.paths.get(id) == Some(&path) {
                    t.forget(&path)
                },
                true,
            )
        });
        Ok(())
    }

    fn watch(&self, notifier: Notifier) {
        self.inner.watch(notifier)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Path -> contents; `None` is a directory.
    #[derive(Default)]
    struct MemPaths(Mutex<BTreeMap<String, Option<Vec<u8>>>>);

    impl PathBackend for MemPaths {
        async fn stat(&self, path: &str) -> Result<Metadata> {
            match self.0.lock().unwrap().get(path) {
                Some(Some(data)) => Ok(Metadata::file(data.len() as u64)),
                Some(None) => Ok(Metadata::dir()),
                None => Err(Error::NotFound),
            }
        }
        async fn list(&self, dir: &str, _cursor: Option<String>) -> Result<Page<DirEntry>> {
            let m = self.0.lock().unwrap();
            let items = m
                .iter()
                .filter(|(p, _)| split(p).0 == dir)
                .map(|(p, d)| DirEntry::new(split(p).1, d.as_ref().map_or(Metadata::dir(), |d| Metadata::file(d.len() as u64))))
                .collect();
            Ok(Page::all(items))
        }
        async fn read(&self, path: &str, _range: Option<Range<u64>>) -> Result<Reader> {
            let data = self.0.lock().unwrap().get(path).cloned().flatten().ok_or(Error::NotFound)?;
            Ok(Box::pin(std::io::Cursor::new(data)))
        }
        async fn create_dir(&self, path: &str) -> Result<Metadata> {
            self.0.lock().unwrap().insert(path.to_string(), None);
            Ok(Metadata::dir())
        }
        async fn write(&self, path: &str, content: &Content) -> Result<Metadata> {
            let data = tokio::fs::read(content.path()).await?;
            self.0.lock().unwrap().insert(path.to_string(), Some(data));
            Ok(Metadata::file(content.len()))
        }
        async fn rename(&self, from: &str, to: &str) -> Result<()> {
            let mut m = self.0.lock().unwrap();
            let below = format!("{from}/");
            let keys: Vec<String> = m.keys().filter(|p| *p == from || p.starts_with(&below)).cloned().collect();
            for key in keys {
                let value = m.remove(&key).unwrap();
                m.insert(format!("{to}{}", &key[from.len()..]), value);
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn ids_follow_items_through_renames() {
        let fs = ByPath::in_memory(MemPaths::default());
        let root = ItemId::root();
        let docs = fs.create_dir(&root, "docs").await.unwrap();
        fs.inner().0.lock().unwrap().insert("docs/a.txt".into(), Some(b"hello".to_vec()));
        fs.inner().0.lock().unwrap().insert("docs/sub".into(), None);
        fs.inner().0.lock().unwrap().insert("docs/sub/b.txt".into(), Some(b"b".to_vec()));

        let listed = fs.list(&docs.id, None).await.unwrap().items;
        let a = listed.iter().find(|e| e.name == "a.txt").unwrap().clone();
        let sub = listed.iter().find(|e| e.name == "sub").unwrap().clone();
        assert_eq!(a.parent, docs.id);
        let b = fs.list(&sub.id, None).await.unwrap().items.remove(0);

        // Rename the directory: it and everything below keep their ids.
        let renamed = fs.rename(&docs.id, &root, "papers").await.unwrap();
        assert_eq!((renamed.id.clone(), renamed.name.as_str()), (docs.id.clone(), "papers"));
        assert_eq!(fs.stat(&a.id).await.unwrap().parent, docs.id);
        assert_eq!(fs.stat(&b.id).await.unwrap().name, "b.txt");
        assert!(fs.inner().0.lock().unwrap().contains_key("papers/sub/b.txt"));

        // Move a file out, into a name that is taken, then a free one.
        fs.inner().0.lock().unwrap().insert("taken.txt".into(), Some(vec![]));
        assert!(matches!(fs.rename(&a.id, &root, "taken.txt").await, Err(Error::AlreadyExists)));
        let moved = fs.rename(&a.id, &root, "a2.txt").await.unwrap();
        assert_eq!(
            (moved.id, moved.parent, moved.name.as_str()),
            (a.id.clone(), root.clone(), "a2.txt")
        );

        // A new item at the old path is a different item.
        let again = fs.create_dir(&root, "docs").await.unwrap();
        assert_ne!(again.id, docs.id);
        assert!(matches!(fs.create_dir(&root, "docs").await, Err(Error::AlreadyExists)));
    }
}
