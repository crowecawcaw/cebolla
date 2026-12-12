//! Cloud Files calls on Windows worker threads. Finish on the calling thread
//! so the OS-owned strings, identity and context never escape the callback.
use super::*;
use futures_util::future::{AbortHandle, Abortable};
use std::{
    ffi::OsString,
    future::Future,
    mem::{offset_of, size_of_val},
    os::windows::ffi::OsStringExt,
    panic::{catch_unwind, AssertUnwindSafe},
};
use windows_sys::Win32::Foundation::*;

const fn callback(kind: i32, function: CF_CALLBACK) -> CF_CALLBACK_REGISTRATION {
    CF_CALLBACK_REGISTRATION {
        Type: kind,
        Callback: function,
    }
}

pub(super) const TABLE: &[CF_CALLBACK_REGISTRATION] = &[
    callback(CF_CALLBACK_TYPE_FETCH_DATA, Some(fetch)),
    callback(CF_CALLBACK_TYPE_CANCEL_FETCH_DATA, Some(cancel)),
    callback(CF_CALLBACK_TYPE_FETCH_PLACEHOLDERS, Some(list)),
    callback(CF_CALLBACK_TYPE_CANCEL_FETCH_PLACEHOLDERS, Some(cancel)),
    callback(CF_CALLBACK_TYPE_NOTIFY_DELETE, Some(delete)),
    callback(CF_CALLBACK_TYPE_NOTIFY_RENAME, Some(rename)),
    callback(CF_CALLBACK_TYPE_NONE, None),
];

struct Request<'a>(&'a CF_CALLBACK_INFO, &'a Provider);

impl Request<'_> {
    unsafe fn new(info: *const CF_CALLBACK_INFO) -> Self {
        Self(&*info, &*(*info).CallbackContext.cast())
    }

    fn entry(&self) -> Result<Entry> {
        if self.0.FileIdentity.is_null() {
            return Err(Error::PermissionDenied);
        }
        let data = unsafe { std::slice::from_raw_parts(self.0.FileIdentity.cast(), self.0.FileIdentityLength as usize) };
        serde_json::from_slice(data).map_err(Error::other)
    }

    fn execute(&self, kind: i32, params: CF_OPERATION_PARAMETERS_0, size: usize) -> Result<()> {
        let op = CF_OPERATION_INFO {
            StructSize: size_of::<CF_OPERATION_INFO>() as u32,
            Type: kind,
            ConnectionKey: self.0.ConnectionKey,
            TransferKey: self.0.TransferKey,
            RequestKey: self.0.RequestKey,
            ..Default::default()
        };
        let mut params = CF_OPERATION_PARAMETERS {
            ParamSize: (offset_of!(CF_OPERATION_PARAMETERS, Anonymous) + size) as u32,
            Anonymous: params,
        };
        check(unsafe { CfExecute(&op, &mut params) })
    }

    fn key(&self) -> (i64, i64) {
        (self.0.TransferKey, self.0.RequestKey)
    }

    fn read(&self, task: impl Future<Output = Result<()>>) -> Result<()> {
        let (abort, token) = AbortHandle::new_pair();
        self.1.reads.lock().unwrap().insert(self.key(), abort);
        let result = protect(|| self.1.runtime.block_on(Abortable::new(task, token)).unwrap_or(Ok(())));
        self.1.reads.lock().unwrap().remove(&self.key());
        result
    }

    fn transfer(&self, offset: i64, length: i64, bytes: Option<&[u8]>, status: i32) -> Result<()> {
        let data = CF_OPERATION_PARAMETERS_0_0 {
            Offset: offset,
            Length: length,
            Buffer: bytes.map_or(null(), |b| b.as_ptr().cast()),
            CompletionStatus: status,
            Flags: 0,
        };
        self.execute(
            CF_OPERATION_TYPE_TRANSFER_DATA,
            CF_OPERATION_PARAMETERS_0 { TransferData: data },
            size_of_val(&data),
        )
    }

    fn populate(&self, entries: &[Entry], status: i32) -> Result<()> {
        let items = entries.iter().map(placeholders::Placeholder::new).collect::<Result<Vec<_>>>()?;
        let mut infos = items.iter().map(|p| p.info()).collect::<Vec<_>>();
        let data = CF_OPERATION_PARAMETERS_0_4 {
            Flags: if status == 0 {
                CF_OPERATION_TRANSFER_PLACEHOLDERS_FLAG_DISABLE_ON_DEMAND_POPULATION
            } else {
                0
            },
            CompletionStatus: status,
            PlaceholderTotalCount: infos.len() as i64,
            PlaceholderArray: if infos.is_empty() { null_mut() } else { infos.as_mut_ptr() },
            PlaceholderCount: infos.len() as u32,
            EntriesProcessed: 0,
        };
        self.execute(
            CF_OPERATION_TYPE_TRANSFER_PLACEHOLDERS,
            CF_OPERATION_PARAMETERS_0 {
                TransferPlaceholders: data,
            },
            size_of_val(&data),
        )
    }
}

fn protect(f: impl FnOnce() -> Result<()>) -> Result<()> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| Err(Error::other("backend panicked")))
}

fn failure(error: Error) -> i32 {
    eprintln!("cebolla: {error}");
    match error {
        Error::PermissionDenied | Error::Unsupported => STATUS_CLOUD_FILE_ACCESS_DENIED,
        Error::Unavailable(_) => STATUS_CLOUD_FILE_NETWORK_UNAVAILABLE,
        Error::Unauthenticated(_) => STATUS_CLOUD_FILE_AUTHENTICATION_FAILED,
        _ => STATUS_CLOUD_FILE_UNSUCCESSFUL,
    }
}

unsafe extern "system" fn cancel(info: *const CF_CALLBACK_INFO, _: *const CF_CALLBACK_PARAMETERS) {
    let req = Request::new(info);
    if let Some(handle) = req.1.reads.lock().unwrap().remove(&req.key()) {
        handle.abort();
    }
}

unsafe extern "system" fn fetch(info: *const CF_CALLBACK_INFO, params: *const CF_CALLBACK_PARAMETERS) {
    let req = Request::new(info);
    let data = (*params).Anonymous.FetchData;
    let mut offset = data.RequiredFileOffset;
    let end = offset.saturating_add(data.RequiredLength).min((*info).FileSize);
    if let Err(error) = req.read(async {
        let entry = req.entry()?;
        if offset < 0 || end <= offset || end as u64 > entry.metadata.size {
            return Err(Error::Unsupported);
        }
        req.1
            .engine
            .fetch_range(&entry, offset as u64..end as u64, |pos, bytes| {
                req.transfer(pos as i64, bytes.len() as i64, Some(bytes), 0)?;
                offset += bytes.len() as i64;
                Ok(())
            })
            .await
    }) {
        let _ = req.transfer(offset, end - offset, None, failure(error));
    }
}

unsafe extern "system" fn list(info: *const CF_CALLBACK_INFO, _: *const CF_CALLBACK_PARAMETERS) {
    let req = Request::new(info);
    if let Err(error) = req.read(async {
        let entries = req.1.listing(&req.entry()?.id).await?;
        req.populate(&entries, 0)
    }) {
        let _ = req.populate(&[], failure(error));
    }
}

unsafe extern "system" fn delete(info: *const CF_CALLBACK_INFO, params: *const CF_CALLBACK_PARAMETERS) {
    let req = Request::new(info);
    let result = protect(|| {
        let entry = req.entry()?;
        if entry.metadata.read_only || (*params).Anonymous.Delete.Flags & CF_CALLBACK_DELETE_FLAG_IS_UNDELETE != 0 {
            return Err(Error::PermissionDenied);
        }
        req.1.runtime.block_on(req.1.engine.remove(&entry.id))
    });
    let data = CF_OPERATION_PARAMETERS_0_7 {
        Flags: 0,
        CompletionStatus: result.err().map_or(0, failure),
    };
    let _ = req.execute(
        CF_OPERATION_TYPE_ACK_DELETE,
        CF_OPERATION_PARAMETERS_0 { AckDelete: data },
        size_of_val(&data),
    );
}

unsafe fn string(ptr: *const u16) -> OsString {
    let mut len = 0;
    while *ptr.add(len) != 0 {
        len += 1;
    }
    OsString::from_wide(std::slice::from_raw_parts(ptr, len))
}

unsafe extern "system" fn rename(info: *const CF_CALLBACK_INFO, params: *const CF_CALLBACK_PARAMETERS) {
    let req = Request::new(info);
    let rename = (*params).Anonymous.Rename;
    let result = protect(|| {
        let entry = req.entry()?;
        if entry.metadata.read_only || rename.Flags & CF_CALLBACK_RENAME_FLAG_TARGET_IN_SCOPE == 0 {
            return Err(Error::PermissionDenied);
        }
        let mut path = string((*info).VolumeDosName);
        path.push(string(rename.TargetPath));
        let path = Path::new(&path);
        let parent = path.parent().ok_or(Error::PermissionDenied)?;
        let name = path.file_name().and_then(|n| n.to_str()).ok_or(Error::Unsupported)?;
        let id = if parent == req.1.root {
            ItemId::root()
        } else {
            placeholders::identity(parent)?.ok_or(Error::PermissionDenied)?.entry.id
        };
        req.1
            .runtime
            .block_on(req.1.engine.modify(&entry.id, Some(name), Some(&id), None, &|_, _| {}))?;
        Ok(())
    });
    let data = CF_OPERATION_PARAMETERS_0_6 {
        Flags: 0,
        CompletionStatus: result.err().map_or(0, failure),
    };
    let _ = req.execute(
        CF_OPERATION_TYPE_ACK_RENAME,
        CF_OPERATION_PARAMETERS_0 { AckRename: data },
        size_of_val(&data),
    );
}
