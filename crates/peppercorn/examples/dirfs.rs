//! Demo backend: serves a plain local directory (`~/PeppercornDemo`) as if it
//! were a remote drive. Edit files there to simulate remote changes.
//!
//! Items are identified by inode number, which survives renames and moves.
//!
//! This is a [`Backend`] rather than a `PathBackend` because inodes give it
//! real stable ids, so renames made in `~/PeppercornDemo` show up as renames.
use peppercorn::{Backend, Config, Content, Entry, Error, ItemId, Metadata, Page, Reader, Result};
use std::{
    collections::HashMap,
    fs, io,
    io::SeekFrom,
    ops::Range,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

struct DirFs {
    root: PathBuf,
    /// inode -> path, refreshed lazily.
    index: Mutex<HashMap<u64, PathBuf>>,
}

impl DirFs {
    fn new(root: PathBuf) -> Result<Self> {
        fs::create_dir_all(&root)?;
        Ok(DirFs {
            root,
            index: Mutex::new(HashMap::new()),
        })
    }

    fn path(&self, id: &ItemId) -> Result<PathBuf> {
        if id.is_root() {
            return Ok(self.root.clone());
        }
        let ino: u64 = id.as_str().parse().map_err(|_| Error::NotFound)?;
        let still_there = |p: &PathBuf| fs::symlink_metadata(p).map(|m| m.ino() == ino).unwrap_or(false);
        let mut index = self.index.lock().unwrap();
        if let Some(p) = index.get(&ino).filter(|p| still_there(p)) {
            return Ok(p.clone());
        }
        // Renamed behind our back, or never seen: rescan.
        index.clear();
        let mut stack = vec![self.root.clone()];
        while let Some(dir) = stack.pop() {
            for de in fs::read_dir(&dir).into_iter().flatten().flatten() {
                let Ok(meta) = de.metadata() else { continue };
                if meta.is_dir() {
                    stack.push(de.path());
                }
                index.insert(meta.ino(), de.path());
            }
        }
        index.get(&ino).cloned().ok_or(Error::NotFound)
    }

    fn id_of_dir(&self, dir: &Path) -> Result<ItemId> {
        if dir == self.root {
            return Ok(ItemId::root());
        }
        Ok(ItemId::new(fs::metadata(dir)?.ino().to_string()))
    }

    fn entry(&self, path: &Path) -> Result<Entry> {
        let meta = fs::symlink_metadata(path)?;
        let metadata = if meta.is_dir() {
            Metadata::dir()
        } else if meta.is_file() {
            Metadata::file(meta.len())
        } else {
            return Err(Error::Unsupported); // symlinks, sockets...
        };
        let metadata = Metadata {
            modified: meta.modified().ok(),
            created: meta.created().ok(),
            ..metadata
        };
        self.index.lock().unwrap().insert(meta.ino(), path.to_path_buf());
        Ok(Entry {
            id: ItemId::new(meta.ino().to_string()),
            parent: self.id_of_dir(path.parent().ok_or(Error::NotFound)?)?,
            name: path.file_name().ok_or(Error::NotFound)?.to_string_lossy().into_owned(),
            metadata,
        })
    }

    fn new_child(&self, parent: &ItemId, name: &str) -> Result<PathBuf> {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(Error::PermissionDenied);
        }
        let path = self.path(parent)?.join(name);
        if fs::symlink_metadata(&path).is_ok() {
            return Err(Error::AlreadyExists);
        }
        Ok(path)
    }
}

/// The filesystem calls here block, and backend methods run on Tokio's
/// worker threads, so tell Tokio before blocking one.
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

impl Backend for DirFs {
    async fn stat(&self, id: &ItemId) -> Result<Entry> {
        blocking(|| self.entry(&self.path(id)?))
    }

    async fn list(&self, dir: &ItemId, _cursor: Option<String>) -> Result<Page<Entry>> {
        blocking(|| {
            let mut out = Vec::new();
            for de in fs::read_dir(self.path(dir)?)? {
                match self.entry(&de?.path()) {
                    Ok(e) => out.push(e),
                    Err(Error::Unsupported | Error::NotFound) => {}
                    Err(e) => return Err(e),
                }
            }
            Ok(Page::all(out))
        })
    }

    async fn read(&self, id: &ItemId, range: Option<Range<u64>>) -> Result<Reader> {
        let mut file = tokio::fs::File::open(blocking(|| self.path(id))?).await?;
        match range {
            Some(range) => {
                file.seek(SeekFrom::Start(range.start)).await?;
                Ok(Box::pin(file.take(range.end.saturating_sub(range.start))))
            }
            None => Ok(Box::pin(file)),
        }
    }

    async fn create_dir(&self, parent: &ItemId, name: &str) -> Result<Entry> {
        blocking(|| {
            let path = self.new_child(parent, name)?;
            fs::create_dir(&path)?;
            self.entry(&path)
        })
    }

    async fn create_file(&self, parent: &ItemId, name: &str, content: &Content) -> Result<Entry> {
        blocking(|| {
            let path = self.new_child(parent, name)?;
            fs::copy(content.path(), &path)?;
            self.entry(&path)
        })
    }

    async fn write(&self, id: &ItemId, content: &Content) -> Result<Entry> {
        blocking(|| {
            let path = self.path(id)?;
            // In place, so the inode (our id) is preserved.
            io::copy(&mut fs::File::open(content.path())?, &mut fs::File::create(&path)?)?;
            self.entry(&path)
        })
    }

    async fn rename(&self, id: &ItemId, new_parent: &ItemId, new_name: &str) -> Result<Entry> {
        blocking(|| {
            let from = self.path(id)?;
            let to = self.path(new_parent)?.join(new_name);
            if from != to {
                if fs::symlink_metadata(&to).is_ok() {
                    return Err(Error::AlreadyExists);
                }
                fs::rename(&from, &to)?;
            }
            self.entry(&to)
        })
    }

    async fn remove(&self, id: &ItemId) -> Result<()> {
        blocking(|| {
            let path = self.path(id)?;
            if fs::symlink_metadata(&path)?.is_dir() {
                fs::remove_dir_all(&path)?;
            } else {
                fs::remove_file(&path)?;
            }
            Ok(())
        })
    }
}

/// The real home directory, even inside the extension's sandbox (where $HOME
/// points into ~/Library/Containers/<bundle id>/Data).
fn real_home() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    match home.find("/Library/Containers/") {
        Some(i) => PathBuf::from(&home[..i]),
        None => PathBuf::from(home),
    }
}

fn main() {
    let config = Config::new("demo", "Peppercorn Demo").poll_interval(Some(Duration::from_secs(2)));
    peppercorn::run(config, |_| async { DirFs::new(real_home().join("PeppercornDemo")) })
}
