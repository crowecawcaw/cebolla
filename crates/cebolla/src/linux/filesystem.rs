use crate::{engine::Engine, Entry, Error, ErrorKind, ItemId};
use fuser::{
    consts::FOPEN_DIRECT_IO, FileAttr, FileType, Filesystem, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry,
    ReplyOpen, ReplyWrite, Request, TimeOrNow,
};
use std::{
    collections::HashMap,
    ffi::OsStr,
    future::Future,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;
use tokio::runtime::Handle;

type Result<T> = std::result::Result<T, i32>;
const TTL: Duration = Duration::from_secs(1);

fn errno(e: Error) -> i32 {
    match e.kind() {
        ErrorKind::NotFound => libc::ENOENT,
        ErrorKind::AlreadyExists => libc::EEXIST,
        ErrorKind::PermissionDenied | ErrorKind::Unauthenticated => libc::EACCES,
        ErrorKind::Unsupported => libc::EOPNOTSUPP,
        ErrorKind::Unavailable => libc::EAGAIN,
        ErrorKind::QuotaExceeded => libc::EDQUOT,
        _ => libc::EIO,
    }
}
fn io(e: std::io::Error) -> i32 {
    e.raw_os_error().unwrap_or(libc::EIO)
}
fn name(s: &OsStr) -> Result<&str> {
    s.to_str().ok_or(libc::EILSEQ)
}
fn kind(e: &Entry) -> FileType {
    if e.is_dir() {
        FileType::Directory
    } else {
        FileType::RegularFile
    }
}
fn done(reply: ReplyEmpty, result: Result<()>) {
    match result {
        Ok(()) => reply.ok(),
        Err(e) => reply.error(e),
    }
}

// All writable descriptors of an inode share one image. Keep failed uploads
// on disk for recovery, including when a session stops with outstanding edits.
struct Edit {
    file: NamedTempFile,
    writers: usize,
    dirty: bool,
}

type Listing = Vec<(u64, FileType, String)>;
pub(super) struct Files {
    runtime: Handle,
    backend: Arc<OnceLock<Engine>>,
    state: PathBuf,
    ids: Vec<ItemId>,
    inodes: HashMap<ItemId, u64>,
    edits: HashMap<u64, Edit>,
    dirs: HashMap<u64, Listing>,
    next_dir: u64,
    // ls -l follows readdir with one lookup per entry. Reuse that page
    // set for metadata lookups only, never to resolve a mutation.
    listed: Option<(u64, Instant, HashMap<String, Entry>)>,
}

impl Files {
    pub(super) fn new(runtime: Handle, backend: Arc<OnceLock<Engine>>, state: PathBuf) -> Self {
        Self {
            runtime,
            backend,
            state,
            ids: vec![ItemId::root()],
            inodes: HashMap::from([(ItemId::root(), 1)]),
            edits: HashMap::new(),
            dirs: HashMap::new(),
            next_dir: 0,
            listed: None,
        }
    }
    fn engine(&self) -> Result<&Engine> {
        self.backend.get().ok_or(libc::EAGAIN)
    }
    fn run<T>(&self, f: impl Future<Output = crate::Result<T>>) -> Result<T> {
        self.runtime.block_on(f).map_err(errno)
    }
    fn id(&self, ino: u64) -> Result<&ItemId> {
        self.ids.get((ino - 1) as usize).ok_or(libc::ESTALE)
    }
    fn inode(&mut self, id: &ItemId) -> u64 {
        *self.inodes.entry(id.clone()).or_insert_with(|| {
            self.ids.push(id.clone());
            self.ids.len() as u64
        })
    }
    fn stat(&self, ino: u64) -> Result<Entry> {
        self.run(self.engine()?.stat(self.id(ino)?))
    }
    fn attr(&mut self, e: &Entry) -> Result<FileAttr> {
        let ino = self.inode(&e.id);
        let size = match self.edits.get(&ino) {
            Some(edit) => edit.file.as_file().metadata().map_err(io)?.len(),
            None => e.metadata.size,
        };
        let time = e.metadata.modified.unwrap_or(UNIX_EPOCH);
        let mut perm = if e.is_dir() { 0o500 } else { 0o400 };
        if !e.metadata.read_only {
            perm |= 0o200;
        }
        Ok(FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime: time,
            mtime: time,
            ctime: time,
            crtime: e.metadata.created.unwrap_or(time),
            kind: kind(e),
            perm,
            nlink: if e.is_dir() { 2 } else { 1 },
            // SAFETY: these calls take no arguments and always succeed.
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            rdev: 0,
            blksize: 4096,
            flags: 0,
        })
    }
    fn children(&self, parent: u64) -> Result<Vec<Entry>> {
        let mut cursor = None;
        let mut entries = Vec::new();
        loop {
            let page = self.run(self.engine()?.list(self.id(parent)?, cursor))?;
            for e in page.items {
                if e.name.is_empty() || e.name.contains(['/', '\0']) || matches!(e.name.as_str(), "." | "..") || e.id.is_root() {
                    return Err(libc::EIO);
                }
                entries.push(e);
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(entries);
            }
        }
    }
    fn child(&self, parent: u64, n: &OsStr) -> Result<Entry> {
        let n = name(n)?;
        self.children(parent)?.into_iter().find(|e| e.name == n).ok_or(libc::ENOENT)
    }
    fn lookup_attr(&mut self, parent: u64, n: &OsStr) -> Result<FileAttr> {
        let n = name(n)?;
        if let Some((dir, time, entries)) = &self.listed {
            if *dir == parent && time.elapsed() < TTL {
                if let Some(e) = entries.get(n).cloned() {
                    return self.attr(&e);
                }
            }
        }
        let e = self.child(parent, OsStr::new(n))?;
        self.attr(&e)
    }
    fn listing(&mut self, ino: u64) -> Result<Listing> {
        let parent = self.stat(ino)?.parent;
        let mut list = vec![
            (ino, FileType::Directory, ".".into()),
            (self.inode(&parent), FileType::Directory, "..".into()),
        ];
        let mut entries = HashMap::new();
        for e in self.children(ino)? {
            list.push((self.inode(&e.id), kind(&e), e.name.clone()));
            entries.insert(e.name.clone(), e);
        }
        self.listed = Some((ino, Instant::now(), entries));
        Ok(list)
    }
    fn remove(&mut self, parent: u64, n: &OsStr, dir: bool) -> Result<()> {
        let e = self.child(parent, n)?;
        if e.metadata.read_only {
            return Err(libc::EACCES);
        }
        if e.is_dir() != dir {
            return Err(if dir { libc::ENOTDIR } else { libc::EISDIR });
        }
        let ino = self.inode(&e.id);
        if self.edits.contains_key(&ino) {
            return Err(libc::EBUSY);
        }
        if dir && !self.children(ino)?.is_empty() {
            return Err(libc::ENOTEMPTY);
        }
        self.listed = None;
        self.run(self.engine()?.remove(&e.id))
    }
    fn rename_item(&mut self, parent: u64, old: &OsStr, to: u64, new: &OsStr, flags: u32) -> Result<()> {
        if flags & !libc::RENAME_NOREPLACE != 0 {
            return Err(libc::EOPNOTSUPP);
        }
        self.listed = None;
        let src = self.child(parent, old)?;
        if src.metadata.read_only {
            return Err(libc::EACCES);
        }
        match self.child(to, new) {
            Err(libc::ENOENT) => {
                self.run(
                    self.engine()?
                        .modify(&src.id, Some(name(new)?), Some(self.id(to)?), None, &|_, _| {}),
                )?;
                Ok(())
            }
            Err(e) => Err(e),
            Ok(_) if flags & libc::RENAME_NOREPLACE != 0 => Err(libc::EEXIST),
            Ok(dst) if dst.id == src.id => Ok(()),
            Ok(dst) => self.replace_file(&src, &dst),
        }
    }

    // A backend rename never overwrites. Preserve the document's remote ID,
    // then remove the temporary item only after the upload succeeds.
    fn replace_file(&mut self, src: &Entry, dst: &Entry) -> Result<()> {
        match (src.is_dir(), dst.is_dir()) {
            (true, true) => return Err(libc::EOPNOTSUPP),
            (false, true) => return Err(libc::EISDIR),
            (true, false) => return Err(libc::ENOTDIR),
            _ => {}
        }
        if dst.metadata.read_only {
            return Err(libc::EACCES);
        }
        let ino = self.inode(&src.id);
        let target = self.inode(&dst.id);
        if self.edits.contains_key(&target) {
            return Err(libc::EBUSY);
        }
        let engine = self.engine()?;
        let copy;
        let path = if let Some(edit) = self.edits.get(&ino) {
            edit.file.path()
        } else {
            copy = NamedTempFile::new_in(&self.state).map_err(io)?;
            let fetched = self.run(engine.fetch(&src.id, copy.path(), &|_, _| {}))?;
            if copy.as_file().metadata().map_err(io)?.len() != fetched.metadata.size {
                return Err(libc::EIO);
            }
            copy.path()
        };
        // Detect remote changes during the download and upload. The backend
        // has no conditional write/delete, so these are best-effort checks.
        let check = |entry: &Entry| {
            let current = self.run(engine.stat(&entry.id))?;
            if !crate::engine::same(entry, &current) {
                return Err(libc::EAGAIN);
            }
            Ok(())
        };
        check(src)?;
        check(dst)?;
        self.run(engine.modify(&dst.id, None, None, Some(path), &|_, _| {}))?;
        check(src)?;
        self.run(engine.remove(&src.id))?;

        // Linux moves the source dentry. Open descriptors and subsequent
        // lookups at the new name must now address the destination backend ID.
        self.inodes.remove(&src.id);
        self.inodes.insert(dst.id.clone(), ino);
        self.ids[(ino - 1) as usize] = dst.id.clone();
        if let Some(edit) = self.edits.get_mut(&ino) {
            edit.dirty = false;
            if edit.writers == 0 {
                self.edits.remove(&ino);
            }
        }
        Ok(())
    }

    fn stage(&mut self, ino: u64, empty: bool) -> Result<&mut Edit> {
        if !self.edits.contains_key(&ino) {
            let e = self.stat(ino)?;
            if e.metadata.read_only {
                return Err(libc::EACCES);
            }
            let file = NamedTempFile::new_in(&self.state).map_err(io)?;
            if !empty && e.metadata.size != 0 {
                let fetched = self.run(self.engine()?.fetch(&e.id, file.path(), &|_, _| {}))?;
                if file.as_file().metadata().map_err(io)?.len() != fetched.metadata.size {
                    return Err(libc::EIO);
                }
            }
            self.edits.insert(
                ino,
                Edit {
                    file,
                    writers: 0,
                    dirty: false,
                },
            );
        }
        Ok(self.edits.get_mut(&ino).unwrap())
    }
    fn upload(&mut self, ino: u64) -> Result<()> {
        if let Some(edit) = self.edits.get(&ino).filter(|e| e.dirty) {
            self.run(self.engine()?.modify(self.id(ino)?, None, None, Some(edit.file.path()), &|_, _| {}))?;
            self.listed = None;
            self.edits.get_mut(&ino).unwrap().dirty = false;
        }
        Ok(())
    }
    fn resize(&mut self, ino: u64, len: u64) -> Result<()> {
        let edit = self.stage(ino, len == 0)?;
        edit.file.as_file().set_len(len).map_err(io)?;
        edit.dirty = true;
        if edit.writers == 0 {
            self.upload(ino)?;
            self.edits.remove(&ino);
        }
        Ok(())
    }
    fn bytes(&self, ino: u64, offset: u64, size: u32) -> Result<Vec<u8>> {
        if offset > i64::MAX as u64 {
            return Err(libc::EINVAL);
        }
        if let Some(edit) = self.edits.get(&ino) {
            let mut buf = vec![0; size as usize];
            let n = edit.file.as_file().read_at(&mut buf, offset).map_err(io)?;
            buf.truncate(n);
            return Ok(buf);
        }
        let e = self.stat(ino)?;
        let end = (offset + size as u64).min(e.metadata.size);
        let mut buf = Vec::new();
        if end > offset {
            self.run(self.engine()?.fetch_range(&e, offset..end, |_, data| {
                buf.extend_from_slice(data);
                Ok(())
            }))?;
        }
        Ok(buf)
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        for (ino, edit) in self.edits.drain() {
            if edit.dirty {
                let path = edit.file.into_temp_path().keep();
                eprintln!("cebolla: unsaved changes for {:?} at {path:?}", self.ids[(ino - 1) as usize]);
            }
        }
    }
}

impl Filesystem for Files {
    fn init(&mut self, _: &Request, config: &mut fuser::KernelConfig) -> Result<()> {
        // On older kernels O_TRUNC arrives separately through setattr.
        let _ = config.add_capabilities(fuser::consts::FUSE_ATOMIC_O_TRUNC);
        Ok(())
    }
    fn lookup(&mut self, _: &Request, parent: u64, n: &OsStr, r: ReplyEntry) {
        match self.lookup_attr(parent, n) {
            Ok(a) => r.entry(&TTL, &a, 0),
            Err(e) => r.error(e),
        }
    }
    fn getattr(&mut self, _: &Request, ino: u64, _: Option<u64>, r: ReplyAttr) {
        match self.stat(ino).and_then(|e| self.attr(&e)) {
            Ok(a) => r.attr(&TTL, &a),
            Err(e) => r.error(e),
        }
    }
    fn opendir(&mut self, _: &Request, ino: u64, _: i32, r: ReplyOpen) {
        match self.listing(ino) {
            Ok(list) => {
                self.next_dir += 1;
                self.dirs.insert(self.next_dir, list);
                r.opened(self.next_dir, 0)
            }
            Err(e) => r.error(e),
        }
    }
    fn readdir(&mut self, _: &Request, _: u64, fh: u64, offset: i64, mut r: ReplyDirectory) {
        let Some(list) = self.dirs.get(&fh) else {
            return r.error(libc::EBADF);
        };
        for (i, (ino, ty, n)) in list.iter().enumerate().skip(offset as usize) {
            if r.add(*ino, (i + 1) as i64, *ty, n) {
                break;
            }
        }
        r.ok()
    }
    fn releasedir(&mut self, _: &Request, _: u64, fh: u64, _: i32, r: ReplyEmpty) {
        self.dirs.remove(&fh);
        r.ok()
    }
    fn mkdir(&mut self, _: &Request, p: u64, n: &OsStr, _: u32, _: u32, r: ReplyEntry) {
        self.listed = None;
        let result = (|| {
            let e = self.run(self.engine()?.create(self.id(p)?, name(n)?, true, None, false, &|_, _| {}))?;
            self.attr(&e)
        })();
        match result {
            Ok(a) => r.entry(&TTL, &a, 0),
            Err(e) => r.error(e),
        }
    }
    fn unlink(&mut self, _: &Request, p: u64, n: &OsStr, r: ReplyEmpty) {
        done(r, self.remove(p, n, false))
    }
    fn rmdir(&mut self, _: &Request, p: u64, n: &OsStr, r: ReplyEmpty) {
        done(r, self.remove(p, n, true))
    }
    fn rename(&mut self, _: &Request, p: u64, n: &OsStr, to: u64, new: &OsStr, flags: u32, r: ReplyEmpty) {
        done(r, self.rename_item(p, n, to, new, flags))
    }
    fn create(&mut self, _: &Request, p: u64, n: &OsStr, _: u32, _: u32, flags: i32, r: ReplyCreate) {
        self.listed = None;
        let result = (|| {
            let file = NamedTempFile::new_in(&self.state).map_err(io)?;
            let e = self.run(
                self.engine()?
                    .create(self.id(p)?, name(n)?, false, Some(file.path()), false, &|_, _| {}),
            )?;
            let attr = self.attr(&e)?;
            let writable = flags & libc::O_ACCMODE != libc::O_RDONLY;
            if writable {
                self.edits.insert(
                    attr.ino,
                    Edit {
                        file,
                        writers: 1,
                        dirty: false,
                    },
                );
            }
            Ok((attr, writable))
        })();
        match result {
            Ok((a, w)) => r.created(&TTL, &a, 0, w as u64, FOPEN_DIRECT_IO),
            Err(e) => r.error(e),
        }
    }
    fn open(&mut self, _: &Request, ino: u64, flags: i32, r: ReplyOpen) {
        let truncate = flags & libc::O_TRUNC != 0;
        if flags & libc::O_ACCMODE == libc::O_RDONLY {
            if truncate {
                if let Err(e) = self.resize(ino, 0) {
                    return r.error(e);
                }
            }
            return r.opened(0, FOPEN_DIRECT_IO);
        }
        match self.stage(ino, truncate) {
            Ok(edit) => {
                if truncate {
                    if let Err(e) = edit.file.as_file().set_len(0) {
                        return r.error(io(e));
                    }
                    edit.dirty = true;
                }
                edit.writers += 1;
                r.opened(1, FOPEN_DIRECT_IO)
            }
            Err(e) => r.error(e),
        }
    }
    fn read(&mut self, _: &Request, ino: u64, _: u64, offset: i64, size: u32, _: i32, _: Option<u64>, r: ReplyData) {
        match self.bytes(ino, offset as u64, size) {
            Ok(buf) => r.data(&buf),
            Err(e) => r.error(e),
        }
    }
    fn write(&mut self, _: &Request, ino: u64, _: u64, offset: i64, data: &[u8], _: u32, _: i32, _: Option<u64>, r: ReplyWrite) {
        let Some(edit) = self.edits.get_mut(&ino) else {
            return r.error(libc::EBADF);
        };
        match edit.file.as_file().write_at(data, offset as u64) {
            Ok(n) => {
                edit.dirty = true;
                r.written(n as u32)
            }
            Err(e) => r.error(io(e)),
        }
    }
    fn setattr(
        &mut self,
        _: &Request,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _: Option<TimeOrNow>,
        _: Option<TimeOrNow>,
        _: Option<SystemTime>,
        _: Option<u64>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<u32>,
        r: ReplyAttr,
    ) {
        if mode.is_some() || uid.is_some() || gid.is_some() {
            return r.error(libc::EOPNOTSUPP);
        }
        if let Some(len) = size {
            if let Err(e) = self.resize(ino, len) {
                return r.error(e);
            }
        }
        match self.stat(ino).and_then(|e| self.attr(&e)) {
            Ok(a) => r.attr(&TTL, &a),
            Err(e) => r.error(e),
        }
    }
    fn flush(&mut self, _: &Request, ino: u64, fh: u64, _: u64, r: ReplyEmpty) {
        if fh == 0 {
            return r.ok();
        }
        done(r, self.upload(ino))
    }
    fn fsync(&mut self, _: &Request, ino: u64, _: u64, _: bool, r: ReplyEmpty) {
        done(r, self.upload(ino))
    }
    fn release(&mut self, _: &Request, ino: u64, fh: u64, _: i32, _: Option<u64>, _: bool, r: ReplyEmpty) {
        if fh != 0 {
            if let Some(edit) = self.edits.get_mut(&ino) {
                edit.writers -= 1;
                if edit.writers == 0 && !edit.dirty {
                    self.edits.remove(&ino);
                }
            }
        }
        r.ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{status::Monitor, Backend, Content, Metadata, Page, Reader};
    use std::{ops::Range, sync::Mutex};

    struct Store(Arc<Mutex<Vec<u8>>>, Arc<Mutex<Vec<ItemId>>>);
    impl Backend for Store {
        async fn stat(&self, id: &ItemId) -> crate::Result<Entry> {
            Ok(if id.as_str() == "tmp" {
                Entry::new(id.clone(), ItemId::root(), "save.tmp", Metadata::file(0))
            } else if id.as_str() == "dir" {
                Entry::new(id.clone(), ItemId::root(), "folder", Metadata::dir())
            } else {
                Entry::new(
                    id.clone(),
                    ItemId::new("dir"),
                    "file",
                    Metadata::file(self.0.lock().unwrap().len() as u64),
                )
            })
        }
        async fn list(&self, id: &ItemId, cursor: Option<String>) -> crate::Result<Page<Entry>> {
            if cursor.is_none() {
                return Ok(Page {
                    items: vec![],
                    next: Some("next".into()),
                });
            }
            let child = ItemId::new(if id.is_root() { "dir" } else { "file" });
            Ok(Page::all(vec![self.stat(&child).await?]))
        }
        async fn read(&self, _: &ItemId, range: Option<Range<u64>>) -> crate::Result<Reader> {
            let data = self.0.lock().unwrap();
            let range = range.unwrap_or(0..data.len() as u64);
            Ok(Box::pin(std::io::Cursor::new(
                data[range.start as usize..range.end as usize].to_vec(),
            )))
        }
        async fn remove(&self, id: &ItemId) -> crate::Result<()> {
            self.1.lock().unwrap().push(id.clone());
            Err(Error::PermissionDenied)
        }
        async fn write(&self, id: &ItemId, content: &Content) -> crate::Result<Entry> {
            if content.len() > 6 {
                return Err(Error::QuotaExceeded);
            }
            let bytes = tokio::fs::read(content.path()).await?;
            *self.0.lock().unwrap() = bytes;
            self.stat(id).await
        }
    }

    #[test]
    fn failed_replacement_keeps_source_and_only_cleans_up_after_upload() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let data = Arc::new(Mutex::new(b"old".to_vec()));
        let removed = Arc::new(Mutex::new(Vec::new()));
        let store = Store(data.clone(), removed.clone());
        let engine = runtime.block_on(Engine::new(Arc::new(store), None, Monitor::in_memory()));
        let mut fs = Files::new(runtime.handle().clone(), Arc::new(OnceLock::from(engine)), dir.path().into());
        let ino = fs.inode(&ItemId::new("tmp"));
        let src = fs.stat(ino).unwrap();
        let target = fs.inode(&ItemId::new("file"));
        let dst = fs.stat(target).unwrap();
        let edit = fs.stage(ino, true).unwrap();
        edit.file.as_file().write_all_at(b"new text", 0).unwrap();
        edit.dirty = true;
        edit.writers = 1;
        assert_eq!(fs.replace_file(&src, &dst), Err(libc::EDQUOT));
        assert_eq!(*data.lock().unwrap(), b"old");
        assert!(removed.lock().unwrap().is_empty());
        assert_eq!(fs.bytes(ino, 0, 8).unwrap(), b"new text");
        fs.resize(ino, 3).unwrap();
        assert_eq!(fs.replace_file(&src, &dst), Err(libc::EACCES));
        assert_eq!(*data.lock().unwrap(), b"new");
        assert_eq!(removed.lock().unwrap().as_slice(), std::slice::from_ref(&src.id));
        assert_eq!(fs.id(ino).unwrap(), &src.id);
        assert!(fs.edits[&ino].dirty);
    }

    #[test]
    fn paged_listing_and_shared_staged_edits() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let data = Arc::new(Mutex::new(b"abcdef".to_vec()));
        let engine = runtime.block_on(Engine::new(
            Arc::new(Store(data.clone(), Arc::default())),
            None,
            Monitor::in_memory(),
        ));
        let mut fs = Files::new(runtime.handle().clone(), Arc::new(OnceLock::from(engine)), dir.path().into());
        let root = fs.listing(1).unwrap();
        let folder = root[2].0;
        assert_eq!(fs.remove(1, OsStr::new("folder"), true), Err(libc::ENOTEMPTY));
        let ino = fs.listing(folder).unwrap()[2].0;
        assert_eq!(fs.lookup_attr(folder, OsStr::new("file")).unwrap().ino, ino);
        assert_eq!(fs.bytes(ino, 3, 10).unwrap(), b"def");
        let edit = fs.stage(ino, false).unwrap();
        edit.writers = 2;
        edit.file.as_file().write_all_at(b"XYZ", 2).unwrap();
        edit.dirty = true;
        assert_eq!(fs.bytes(ino, 1, 4).unwrap(), b"bXYZ");
        assert_eq!(*data.lock().unwrap(), b"abcdef");
        fs.upload(ino).unwrap();
        assert_eq!(*data.lock().unwrap(), b"abXYZf");
        fs.resize(ino, 8).unwrap();
        assert_eq!(fs.upload(ino), Err(libc::EDQUOT));
        assert!(fs.edits[&ino].dirty);
        fs.resize(ino, 3).unwrap();
        fs.upload(ino).unwrap();
        assert_eq!(*data.lock().unwrap(), b"abX");
        assert!(!fs.edits[&ino].dirty);
    }
}
