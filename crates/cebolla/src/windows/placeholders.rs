use super::*;
use std::{
    os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use windows_sys::Win32::{Foundation::ERROR_NOT_A_CLOUD_FILE, Storage::FileSystem::*};

fn valid_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap().trim_end().to_ascii_uppercase();
    !name.is_empty()
        && !name.ends_with(['.', ' '])
        && !name.chars().any(|c| c < ' ' || r#"<>:"/\|?*"#.contains(c))
        && !matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
        && !["COM", "LPT"].iter().any(|p| {
            stem.strip_prefix(p)
                .is_some_and(|s| matches!(s, "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"))
        })
}

fn timestamp(time: Option<SystemTime>) -> i64 {
    time.and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| (d.as_nanos() / 100 + 116444736000000000).min(i64::MAX as u128) as i64)
}

// Own the buffers referenced by CF_PLACEHOLDER_CREATE_INFO until the native call returns.
pub(super) struct Placeholder {
    name: Vec<u16>,
    identity: Vec<u8>,
    metadata: CF_FS_METADATA,
}

impl Placeholder {
    pub fn new(entry: &Entry) -> Result<Self> {
        let identity = serde_json::to_vec(entry).map_err(Error::other)?;
        if !valid_name(&entry.name) || identity.len() > CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH as usize {
            return Err(Error::other(format!("unrepresentable Windows placeholder: {:?}", entry.name)));
        }
        let mut attrs = if entry.is_dir() {
            FILE_ATTRIBUTE_DIRECTORY
        } else {
            FILE_ATTRIBUTE_ARCHIVE
        };
        if entry.metadata.read_only {
            attrs |= FILE_ATTRIBUTE_READONLY;
        }
        let metadata = CF_FS_METADATA {
            BasicInfo: FILE_BASIC_INFO {
                FileAttributes: attrs,
                CreationTime: timestamp(entry.metadata.created),
                LastWriteTime: timestamp(entry.metadata.modified),
                ..Default::default()
            },
            FileSize: entry.metadata.size.try_into().map_err(Error::other)?,
        };
        Ok(Self {
            identity,
            metadata,
            name: wide(Path::new(&entry.name)),
        })
    }

    pub fn info(&self) -> CF_PLACEHOLDER_CREATE_INFO {
        CF_PLACEHOLDER_CREATE_INFO {
            RelativeFileName: self.name.as_ptr(),
            FsMetadata: self.metadata,
            FileIdentity: self.identity.as_ptr().cast(),
            FileIdentityLength: self.identity.len() as u32,
            Flags: CF_PLACEHOLDER_CREATE_FLAG_MARK_IN_SYNC,
            ..Default::default()
        }
    }

    fn create(&self, parent: &Path) -> Result<()> {
        let mut info = self.info();
        check(unsafe { CfCreatePlaceholders(wide(parent).as_ptr(), &mut info, 1, 0, null_mut()) })?;
        check(info.Result)
    }

    fn update(&self, path: &Path, replace_data: bool) -> Result<()> {
        let flags = CF_UPDATE_FLAG_VERIFY_IN_SYNC | CF_UPDATE_FLAG_MARK_IN_SYNC | if replace_data { CF_UPDATE_FLAG_DEHYDRATE } else { 0 };
        let mut handle = null_mut();
        check(unsafe {
            CfOpenFileWithOplock(
                wide(path).as_ptr(),
                CF_OPEN_FILE_FLAG_WRITE_ACCESS | CF_OPEN_FILE_FLAG_EXCLUSIVE,
                &mut handle,
            )
        })?;
        let hr = unsafe {
            let hr = CfUpdatePlaceholder(
                handle,
                &self.metadata,
                self.identity.as_ptr().cast(),
                self.identity.len() as u32,
                null(),
                0,
                flags,
                null_mut(),
                null_mut(),
            );
            CfCloseHandle(handle);
            hr
        };
        check(hr)
    }
}

fn open(path: &Path, access: u32, share: u32) -> Result<fs::File> {
    Ok(fs::OpenOptions::new()
        .access_mode(access)
        .share_mode(share)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?)
}

pub(super) struct Local {
    pub entry: Entry,
    clean: bool,
    modified: bool,
}

pub(super) fn identity(path: &Path) -> Result<Option<Local>> {
    let file = open(path, FILE_READ_ATTRIBUTES, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)?;
    identity_from_handle(&file)
}

fn identity_from_handle(file: &fs::File) -> Result<Option<Local>> {
    // STANDARD_INFO ends with a variable-sized, opaque byte array.
    const BYTES: usize = size_of::<CF_PLACEHOLDER_STANDARD_INFO>() + CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH as usize;
    let mut buf = [0u64; BYTES.div_ceil(8)];
    let hr = unsafe {
        CfGetPlaceholderInfo(
            file.as_raw_handle(),
            CF_PLACEHOLDER_INFO_STANDARD,
            buf.as_mut_ptr().cast(),
            size_of_val(&buf) as u32,
            null_mut(),
        )
    };
    if hr as u32 == 0x80070000 | ERROR_NOT_A_CLOUD_FILE {
        return Ok(None);
    }
    check(hr)?;
    let info = unsafe { &*buf.as_ptr().cast::<CF_PLACEHOLDER_STANDARD_INFO>() };
    if info.FileIdentityLength > CF_PLACEHOLDER_MAX_FILE_IDENTITY_LENGTH {
        return Err(Error::Unsupported);
    }
    let bytes = unsafe {
        std::slice::from_raw_parts(
            buf.as_ptr()
                .cast::<u8>()
                .add(std::mem::offset_of!(CF_PLACEHOLDER_STANDARD_INFO, FileIdentity)),
            info.FileIdentityLength as usize,
        )
    };
    Ok(Some(Local {
        entry: serde_json::from_slice(bytes).map_err(Error::other)?,
        clean: info.InSyncState == CF_IN_SYNC_STATE_IN_SYNC,
        modified: info.ModifiedDataSize != 0,
    }))
}

// Recheck under a handle denying writes and replacements, then remove
// exactly that object. A non-empty directory or an intervening edit wins.
fn remove_clean(path: &Path, expected: &Entry) -> Result<()> {
    let file = open(path, FILE_READ_ATTRIBUTES | DELETE, FILE_SHARE_READ)?;
    let current = identity_from_handle(&file)?.ok_or(Error::AlreadyExists)?;
    if !current.clean || current.entry != *expected {
        return Err(Error::AlreadyExists);
    }
    let disposition = FILE_DISPOSITION_INFO { DeleteFile: true };
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfo,
            (&disposition as *const FILE_DISPOSITION_INFO).cast(),
            size_of_val(&disposition) as u32,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

impl Provider {
    // Scan only populated directories. A missing local path is never evidence
    // of a remote delete: only the explicit Windows notification can do that.
    pub(super) async fn reconcile(&self) -> Result<()> {
        let mut stack = vec![(self.root.clone(), ItemId::root())];
        while let Some((dir, id)) = stack.pop() {
            if !self.engine.tracked(&id) {
                self.listing(&id).await?;
            }
            let Some(mut remote) = self.engine.children(&id) else { continue };
            let mut by_name = HashMap::new();
            for entry in remote.values() {
                if by_name.insert(entry.name.to_uppercase(), entry.id.clone()).is_some() {
                    return Err(Error::other("case-insensitive name collision"));
                }
            }
            for child in fs::read_dir(&dir)? {
                let child = child?;
                let path = child.path();
                let name = child.file_name().into_string().map_err(|_| Error::Unsupported)?;
                let existing = by_name.get(&name.to_uppercase()).and_then(|key| remote.remove(key));
                if let Err(error) = self.sync_child(&path, &id, &name, existing, &mut stack).await {
                    eprintln!("cebolla: {}: {error}", path.display());
                }
            }
            for entry in remote.values() {
                if let Err(error) = Placeholder::new(entry).and_then(|p| p.create(&dir)) {
                    eprintln!("cebolla: {}: {error}", entry.name);
                }
            }
        }
        Ok(())
    }

    async fn sync_child(
        &self,
        path: &Path,
        parent: &ItemId,
        name: &str,
        remote: Option<Entry>,
        stack: &mut Vec<(PathBuf, ItemId)>,
    ) -> Result<()> {
        let meta = fs::symlink_metadata(path)?;
        let local = identity(path)?;
        if local.is_none() && meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(Error::Unsupported);
        }
        let is_dir = meta.is_dir();
        if let Some(local) = &local {
            let old = &local.entry;
            // A successful Explorer rename clears InSync even though no bytes
            // changed. Refresh just the opaque identity under a write lock.
            if !local.clean && !local.modified && meta.len() == old.metadata.size {
                if let Some(entry) = &remote {
                    if entry.id == old.id && (old.name != entry.name || old.parent != entry.parent) {
                        let file = open(path, FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES, FILE_SHARE_READ)?;
                        if identity_from_handle(&file)?.is_some_and(|item| item.entry == *old && !item.modified)
                            && file.metadata()?.len() == meta.len()
                        {
                            // A remote write may already have followed the rename.
                            // Keep the old version so the next scan invalidates it.
                            let mut renamed = old.clone();
                            renamed.name.clone_from(&entry.name);
                            renamed.parent.clone_from(&entry.parent);
                            mark_uploaded(&file, &renamed, false)?;
                            if is_dir && self.engine.tracked(&entry.id) {
                                stack.push((path.to_owned(), entry.id.clone()));
                            }
                            return Ok(());
                        }
                        return Err(Error::AlreadyExists);
                    }
                }
            }
            if local.clean || is_dir {
                let Some(entry) = remote else {
                    return remove_clean(path, old);
                };
                if entry.is_dir() != is_dir {
                    return Err(Error::AlreadyExists);
                }
                if old.id != entry.id || !crate::engine::same(old, &entry) {
                    Placeholder::new(&entry)?.update(path, !is_dir)?;
                }
                if is_dir && self.engine.tracked(&entry.id) {
                    stack.push((path.to_owned(), entry.id));
                }
                return Ok(());
            }
        }

        // Deny concurrent writers and renames for the duration of an upload.
        let file = open(path, FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES, FILE_SHARE_READ)?;
        let entry = match remote {
            Some(entry) if !is_dir && !entry.is_dir() && !entry.metadata.read_only => {
                if let Some(local) = &local {
                    let old = &local.entry;
                    if old.id != entry.id || !crate::engine::same_content(old, &entry) {
                        return Err(Error::AlreadyExists);
                    }
                }
                self.engine.modify(&entry.id, None, None, Some(path), &|_, _| {}).await?
            }
            Some(_) => return Err(Error::AlreadyExists),
            None if local.is_some() => return Err(Error::NotFound),
            None => {
                self.engine
                    .create(parent, name, is_dir, (!is_dir).then_some(path), false, &|_, _| {})
                    .await?
            }
        };
        mark_uploaded(&file, &entry, local.is_none())?;
        if is_dir {
            stack.push((path.to_owned(), entry.id));
        }
        Ok(())
    }
}

fn mark_uploaded(file: &fs::File, entry: &Entry, convert: bool) -> Result<()> {
    let data = Placeholder::new(entry)?.identity;
    let handle = file.as_raw_handle();
    check(unsafe {
        if convert {
            CfConvertToPlaceholder(
                handle,
                data.as_ptr().cast(),
                data.len() as u32,
                CF_CONVERT_FLAG_MARK_IN_SYNC,
                null_mut(),
                null_mut(),
            )
        } else {
            CfUpdatePlaceholder(
                handle,
                null(),
                data.as_ptr().cast(),
                data.len() as u32,
                null(),
                0,
                CF_UPDATE_FLAG_MARK_IN_SYNC,
                null_mut(),
                null_mut(),
            )
        }
    })
}

#[test]
fn placeholder_names_are_single_windows_components() {
    for name in [
        "",
        ".",
        "..",
        "../escape",
        r"a\b",
        "file:stream",
        "NUL.txt",
        "COM1",
        "a.",
        "a ",
        "ab\0cd",
    ] {
        assert!(!valid_name(name), "{name:?}");
    }
    assert!(valid_name("report 2026.pdf"));
}
