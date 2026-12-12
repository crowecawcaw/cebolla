//! macOS backend: File Provider (NSFileProviderReplicatedExtension).
//!
//! The Objective-C facing classes live in `shim.swift`, compiled by build.rs
//! and linked into the same binary. The shim calls [`cebolla_call`] with a
//! method name and JSON arguments; the work runs as a Tokio task and the
//! reply comes back through a callback.

use crate::status::{Direction, Monitor, Operation, Pending};
use crate::{engine::Engine, lifecycle::Factory, Mount};
use crate::{Change, Config, Entry, Error, ErrorKind, ItemId, Notifier, Result};
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    ffi::{c_char, c_int, c_void, CStr, CString},
    future::Future,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{oneshot, OnceCell};

static CONFIG: OnceLock<Config> = OnceLock::new();
static FACTORY: OnceLock<Factory> = OnceLock::new();
static ENGINE: OnceCell<Arc<Engine>> = OnceCell::const_new();
static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
static MONITOR: OnceLock<Arc<Monitor>> = OnceLock::new();
/// How long to wait before trying again to build a backend that failed to start.
const RESTART_EVERY: Duration = Duration::from_secs(10);

extern "C" {
    fn cebolla_shim_signal();
    fn cebolla_shim_resolved(kind: c_int);
    fn cebolla_shim_log(msg: *const c_char);
    fn cebolla_shim_shared_dir() -> *mut c_char;
    fn cebolla_shim_control(cmd: *const c_char, domain_id: *const c_char, display_name: *const c_char) -> *mut c_char;
    fn dispatch_main() -> !;
    fn NSExtensionMain(argc: c_int, argv: *mut *mut c_char) -> c_int;
    fn _NSGetArgc() -> *mut c_int;
    fn _NSGetArgv() -> *mut *mut *mut c_char;
    fn free(p: *mut c_void);
}

fn log(msg: &str) {
    if let Ok(c) = CString::new(msg) {
        unsafe { cebolla_shim_log(c.as_ptr()) }
    }
}

fn signal() {
    unsafe { cebolla_shim_signal() }
}

/// The serving process's status, published for the app to read.
fn monitor() -> &'static Arc<Monitor> {
    MONITOR.get_or_init(|| {
        let config = CONFIG.get().expect("config is set before the extension starts");
        // The system holds work back after these errors; tell it they are over.
        Monitor::open(Some(config.state_dir().join("status.json")), |kind| {
            let code = match kind {
                ErrorKind::Unauthenticated => 0,
                ErrorKind::QuotaExceeded => 1,
                ErrorKind::Unavailable => 2,
                _ => 3,
            };
            unsafe { cebolla_shim_resolved(code) }
        })
    })
}

fn runtime() -> &'static tokio::runtime::Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("cebolla")
            .build()
            .expect("failed to start Tokio")
    })
}

/// The bundle's app group container.
pub(crate) fn shared_dir() -> Result<PathBuf> {
    // Asked for often (every status read), and each lookup is a round trip
    // to a system service.
    static FOUND: OnceLock<PathBuf> = OnceLock::new();
    if let Some(path) = FOUND.get() {
        return Ok(path.clone());
    }
    let raw = unsafe { cebolla_shim_shared_dir() };
    if raw.is_null() {
        return Err(Error::other(
            "no app group container: not running from a bundle built by cebolla-bundle",
        ));
    }
    let path = unsafe { CStr::from_ptr(raw) }.to_string_lossy().into_owned();
    unsafe { free(raw.cast()) };
    Ok(FOUND.get_or_init(|| PathBuf::from(path)).clone())
}

pub(crate) fn in_extension() -> bool {
    std::env::current_exe()
        .unwrap_or_default()
        .components()
        .any(|c| c.as_os_str().to_string_lossy().ends_with(".appex"))
}

pub(crate) fn extension(config: Config, factory: Factory) -> ! {
    let _ = CONFIG.set(config);
    let _ = FACTORY.set(factory);
    let code = unsafe { NSExtensionMain(*_NSGetArgc(), *_NSGetArgv()) };
    std::process::exit(code)
}

pub(crate) fn validate(_: &Config) -> Result<()> {
    shared_dir().map(|_| ())
}

// Agent launches own their main queue. Ordinary application launches do not.
pub(crate) fn agent_main(worker: impl FnOnce() + Send + 'static) -> ! {
    std::thread::spawn(worker);
    unsafe { dispatch_main() }
}

// launchd supervises the bundled agent. LaunchServices must launch the
// process that communicates with fileproviderd. -W ties the two lifetimes.
pub(crate) fn launch_worker() -> Result<()> {
    let exe = std::env::current_exe().expect("agent executable");
    let app = exe.ancestors().nth(3).expect("app bundle");
    std::process::Command::new("/usr/bin/open")
        .args(["-n", "-W", "-g"])
        .arg(app)
        .args(["--args", "--cebolla-agent"])
        .status()?;
    Ok(())
}

fn control(config: &Config, command: &str) -> Result<()> {
    let command = CString::new(command).map_err(Error::other)?;
    let id = CString::new(config.domain_id.as_str()).map_err(Error::other)?;
    let name = CString::new(config.display_name.as_str()).map_err(Error::other)?;
    let error = unsafe { cebolla_shim_control(command.as_ptr(), id.as_ptr(), name.as_ptr()) };
    if error.is_null() {
        return Ok(());
    }
    let message = unsafe { CStr::from_ptr(error) }.to_string_lossy().into_owned();
    unsafe { free(error.cast()) };
    Err(Error::other(message))
}

pub(crate) fn register(config: &Config) -> Result<()> {
    control(config, "connect")
}
pub(crate) fn disconnect(config: &Config) -> Result<()> {
    control(config, "disconnect")
}
pub(crate) fn login(config: &Config, enabled: bool) -> Result<()> {
    control(config, if enabled { "enable" } else { "disable" })
}
pub(crate) fn unregister(config: &Config) -> Result<()> {
    control(config, "remove")?;
    // A new domain starts with an empty snapshot. Keep the control files
    // locked until removal completes.
    for item in std::fs::read_dir(config.state_dir())? {
        let item = item?;
        if matches!(
            item.file_name().to_str(),
            Some("domain" | "control.lock" | "provider.lock" | "supervisor.lock")
        ) {
            continue;
        }
        if item.file_type()?.is_dir() {
            std::fs::remove_dir_all(item.path())?;
        } else {
            std::fs::remove_file(item.path())?;
        }
    }
    Ok(())
}

pub(crate) async fn serve(mount: &Mount, _: Factory) -> Result<()> {
    let mut next = Some(tokio::time::Instant::now());
    while mount.requested() {
        if next.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            if let Err(error) = control(&mount.config, "signal") {
                log(&error.to_string());
            }
            next = mount
                .config
                .poll_interval
                .map(|d| tokio::time::Instant::now() + d.max(Duration::from_secs(1)));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

/// Build the backend on first use (the system created an extension instance).
/// If that fails, the next call tries again.
async fn engine() -> Result<Arc<Engine>> {
    let engine = ENGINE
        .get_or_try_init(|| async {
            let factory = FACTORY.get().ok_or_else(|| Error::other("not running as the extension"))?;
            let fs = factory(CONFIG.get().expect("extension config").clone()).await.map_err(|e| {
                log(&format!("cebolla: backend failed to start: {e}"));
                monitor().failed(Operation::Start, None, &e);
                restart_later();
                match e {
                    // The system shows these differently, and waits to be told they are over.
                    Error::Unauthenticated(_) | Error::QuotaExceeded => e,
                    e => Error::Unavailable(format!("backend failed to start: {e}")),
                }
            })?;
            monitor().ok(Operation::Start, None);
            let config = CONFIG.get().expect("config is set before the extension starts");
            let engine = Arc::new(Engine::new(fs, Some(config.state_dir().join("snapshot.json")), monitor().clone()).await);

            // Have the system ask for changes now: this catches up on whatever
            // happened while we were not running, and if our snapshot was lost it
            // is how we find out (its anchor will not match) and trigger a re-import.
            signal();
            engine.backend().watch(Notifier(Arc::new(signal)));
            if let Some(interval) = config.poll_interval {
                let weak = Arc::downgrade(&engine);
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(interval).await;
                        let Some(engine) = weak.upgrade() else { break };
                        // Skipped when the OS asked for changes (and so polled) meanwhile.
                        if engine.poll_unless_newer_than(interval / 2).await {
                            signal();
                        }
                    }
                });
            }
            Ok::<_, Error>(engine)
        })
        .await?;
    Ok(engine.clone())
}

/// The system stops calling after some errors (not signed in, say) until it
/// hears they are resolved, so a backend that failed to start cannot wait
/// for the next call to try again.
fn restart_later() {
    static WAITING: AtomicBool = AtomicBool::new(false);
    // Spelled out so that `engine`'s future does not contain itself.
    fn start() -> Pin<Box<dyn Future<Output = bool> + Send>> {
        Box::pin(async { engine().await.is_ok() })
    }
    if WAITING.swap(true, Ordering::SeqCst) {
        return;
    }
    tokio::spawn(async {
        loop {
            tokio::time::sleep(RESTART_EVERY).await;
            if start().await {
                break;
            }
        }
        WAITING.store(false, Ordering::SeqCst);
    });
}

#[derive(Serialize)]
struct WireItem {
    id: String,
    parent: String,
    name: String,
    is_dir: bool,
    size: u64,
    mtime: Option<f64>,
    ctime: Option<f64>,
    content_version: String,
    meta_version: String,
    read_only: bool,
}

fn secs(t: Option<SystemTime>) -> Option<f64> {
    t?.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs_f64())
}

fn wire(e: &Entry) -> WireItem {
    let m = &e.metadata;
    let nanos = m
        .modified
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    WireItem {
        id: e.id.as_str().to_string(),
        parent: e.parent.as_str().to_string(),
        name: e.name.clone(),
        is_dir: e.is_dir(),
        size: m.size,
        mtime: secs(m.modified),
        ctime: secs(m.created),
        content_version: m.version.clone().unwrap_or_else(|| format!("{}:{}", m.size, nanos)),
        meta_version: format!("{}/{}/{}/{}", e.parent.as_str(), e.name, nanos, m.read_only),
        read_only: m.read_only,
    }
}

struct WireError {
    kind: &'static str,
    message: String,
    existing: Option<Box<WireItem>>,
}

impl From<Error> for WireError {
    fn from(e: Error) -> Self {
        let kind = match e.kind() {
            ErrorKind::NotFound => "not_found",
            ErrorKind::AlreadyExists => "already_exists",
            ErrorKind::PermissionDenied => "permission_denied",
            ErrorKind::Unsupported => "unsupported",
            ErrorKind::Unavailable => "unavailable",
            ErrorKind::Unauthenticated => "unauthenticated",
            ErrorKind::QuotaExceeded => "quota_exceeded",
            ErrorKind::CursorExpired | ErrorKind::Other => "other",
        };
        WireError {
            kind,
            message: e.to_string(),
            existing: None,
        }
    }
}

fn failure(kind: &'static str, message: impl Into<String>) -> WireError {
    WireError {
        kind,
        message: message.into(),
        existing: None,
    }
}

fn bad_request(what: &str) -> WireError {
    failure("other", format!("bad request: {what}"))
}

/// The root is the empty string on the wire; the shim maps it to `.rootContainer`.
fn id_arg(args: &Value, key: &str) -> std::result::Result<ItemId, WireError> {
    let s = args.get(key).and_then(Value::as_str).ok_or_else(|| bad_request(key))?;
    Ok(if s.is_empty() { ItemId::root() } else { ItemId::new(s) })
}

fn str_arg<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key).and_then(Value::as_str)
}

async fn dispatch(method: &str, args: &Value, progress: &(dyn Fn(u64, u64) + Send + Sync)) -> std::result::Result<Value, WireError> {
    let engine = engine().await?;
    dispatch_with(&engine, method, args, progress).await
}

async fn dispatch_with(
    engine: &Engine,
    method: &str,
    args: &Value,
    progress: &(dyn Fn(u64, u64) + Send + Sync),
) -> std::result::Result<Value, WireError> {
    let item = |e: Entry| serde_json::to_value(wire(&e)).unwrap();
    Ok(match method {
        "init" => json!({}),
        "item" => item(engine.stat(&id_arg(args, "id")?).await?),
        "list" => {
            let page = engine
                .list(&id_arg(args, "id")?, str_arg(args, "cursor").map(str::to_string))
                .await?;
            let items: Vec<WireItem> = page.items.iter().map(wire).collect();
            json!({ "items": items, "next": page.next })
        }
        "anchor" => json!({ "anchor": engine.anchor() }),
        "changes" => {
            let anchor = str_arg(args, "anchor").ok_or_else(|| bad_request("anchor"))?;
            let Some(set) = engine.changes_since(anchor).await else {
                return Err(failure("anchor_expired", "sync anchor expired"));
            };
            let mut updated = Vec::new();
            let mut deleted = Vec::new();
            for change in &set.changes {
                match change {
                    Change::Updated(e) => updated.push(wire(e)),
                    Change::Deleted(id) => deleted.push(id.as_str().to_string()),
                }
            }
            json!({ "updated": updated, "deleted": deleted, "anchor": set.anchor })
        }
        "fetch" => {
            let dest = str_arg(args, "dest").ok_or_else(|| bad_request("dest"))?;
            item(engine.fetch(&id_arg(args, "id")?, Path::new(dest), progress).await?)
        }
        "create" => {
            let parent = id_arg(args, "parent")?;
            let name = str_arg(args, "name").ok_or_else(|| bad_request("name"))?;
            let is_dir = args.get("is_dir").and_then(Value::as_bool).unwrap_or(false);
            let may_exist = args.get("may_exist").and_then(Value::as_bool).unwrap_or(false);
            match engine
                .create(&parent, name, is_dir, str_arg(args, "content").map(Path::new), may_exist, progress)
                .await
            {
                Ok(e) => item(e),
                Err(Error::AlreadyExists) => {
                    let mut err = WireError::from(Error::AlreadyExists);
                    err.existing = engine.find_child(&parent, name).await.as_ref().map(wire).map(Box::new);
                    return Err(err);
                }
                Err(e) => return Err(e.into()),
            }
        }
        "modify" => {
            let new_parent = match args.get("parent") {
                Some(Value::String(_)) => Some(id_arg(args, "parent")?),
                _ => None,
            };
            let id = id_arg(args, "id")?;
            item(
                engine
                    .modify(
                        &id,
                        str_arg(args, "name"),
                        new_parent.as_ref(),
                        str_arg(args, "content").map(Path::new),
                        progress,
                    )
                    .await?,
            )
        }
        "delete" => {
            engine.remove(&id_arg(args, "id")?).await?;
            json!({})
        }
        other => return Err(bad_request(other)),
    })
}

type Done = unsafe extern "C" fn(ctx: *mut c_void, reply: *const c_char);
type Progress = unsafe extern "C" fn(ctx: *mut c_void, done: u64, total: u64);

/// The shim's per-request context. It is only handed back to the shim, which
/// keeps it alive until `done` has been called.
#[derive(Clone, Copy)]
struct Ctx(*mut c_void);
impl Ctx {
    fn ptr(self) -> *mut c_void {
        self.0
    }
}
unsafe impl Send for Ctx {}
unsafe impl Sync for Ctx {}

static NEXT_REQUEST: AtomicU64 = AtomicU64::new(1);
static CANCEL: Mutex<Option<HashMap<u64, oneshot::Sender<()>>>> = Mutex::new(None);

/// Called by the Swift shim to start a request. `done` is called exactly once,
/// from another thread, with a JSON string (`{"ok": ...}` or `{"err": {...}}`)
/// that is only valid during the call. `progress` may be called any number of
/// times before that. Returns a handle for [`cebolla_cancel`].
#[no_mangle]
pub unsafe extern "C" fn cebolla_call(method: *const c_char, args: *const c_char, ctx: *mut c_void, done: Done, progress: Progress) -> u64 {
    let method = CStr::from_ptr(method).to_string_lossy().into_owned();
    let args = CStr::from_ptr(args).to_string_lossy().into_owned();
    let ctx = Ctx(ctx);
    let request = NEXT_REQUEST.fetch_add(1, Ordering::Relaxed);
    let (cancel, cancelled) = oneshot::channel();
    CANCEL.lock().unwrap().get_or_insert_with(HashMap::new).insert(request, cancel);

    let cancellable = matches!(method.as_str(), "item" | "list" | "fetch" | "changes" | "anchor");
    runtime().spawn(async move {
        let report = move |done: u64, total: u64| unsafe { progress(ctx.ptr(), done, total) };
        let work = AssertUnwindSafe(async {
            let args: Value = serde_json::from_str(&args).map_err(|e| bad_request(&e.to_string()))?;
            dispatch(&method, &args, &report).await
        })
        .catch_unwind();
        // Dropping `work` is what cancels the backend's future.
        let result = tokio::select! {
            r = work => r.unwrap_or_else(|_| Err(failure("other", format!("backend panicked in {method}")))),
            // Only reads are abandoned. A half-finished upload or rename would
            // leave the backend in a state the OS's retry then trips over.
            _ = cancelled, if cancellable => Err(failure("cancelled", "cancelled")),
        };
        if let Some(map) = CANCEL.lock().unwrap().as_mut() {
            map.remove(&request);
        }
        let reply = match result {
            Ok(v) => json!({ "ok": v }),
            Err(e) => {
                if !matches!(e.kind, "not_found" | "anchor_expired" | "cancelled") {
                    log(&format!("cebolla: {method} failed: {}", e.message));
                }
                json!({ "err": { "kind": e.kind, "message": e.message, "existing": e.existing } })
            }
        };
        let reply = CString::new(reply.to_string()).unwrap_or_default();
        unsafe { done(ctx.ptr(), reply.as_ptr()) }
    });
    request
}

/// The system no longer wants the result of a request.
#[no_mangle]
pub extern "C" fn cebolla_cancel(request: u64) {
    let sender = CANCEL.lock().unwrap().as_mut().and_then(|map| map.remove(&request));
    if let Some(sender) = sender {
        let _ = sender.send(());
    }
}

#[derive(Deserialize)]
struct WirePending {
    parent: String,
    name: String,
    size: u64,
    upload: bool,
    error: Option<String>,
}

#[derive(Deserialize)]
struct WirePendingSet {
    items: Vec<WirePending>,
    truncated: bool,
}

/// The shim read the system's queue of items waiting to sync.
#[no_mangle]
pub unsafe extern "C" fn cebolla_pending(json: *const c_char) {
    let Ok(set) = serde_json::from_slice::<WirePendingSet>(CStr::from_ptr(json).to_bytes()) else {
        return;
    };
    let engine = ENGINE.get();
    let pending = set
        .items
        .into_iter()
        .map(|item| {
            let parent = if item.parent.is_empty() {
                ItemId::root()
            } else {
                ItemId::new(item.parent)
            };
            Pending {
                path: match engine {
                    Some(engine) => engine.child_path(&parent, &item.name),
                    None => item.name,
                },
                direction: if item.upload { Direction::Upload } else { Direction::Download },
                size: item.size,
                error: item.error,
            }
        })
        .collect();
    monitor().set_pending(pending, set.truncated);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Backend, Content, Metadata, Page, Reader};

    struct Document(Mutex<Vec<u8>>);

    impl Backend for Document {
        async fn stat(&self, id: &ItemId) -> Result<Entry> {
            assert_eq!(id.as_str(), "doc");
            Ok(Entry::new(
                id.clone(),
                ItemId::root(),
                "document.txt",
                Metadata::file(self.0.lock().unwrap().len() as u64),
            ))
        }
        async fn list(&self, _: &ItemId, _: Option<String>) -> Result<Page<Entry>> {
            Ok(Page::all(vec![self.stat(&ItemId::new("doc")).await?]))
        }
        async fn read(&self, _: &ItemId, _: Option<std::ops::Range<u64>>) -> Result<Reader> {
            Ok(Box::pin(std::io::Cursor::new(self.0.lock().unwrap().clone())))
        }
        async fn write(&self, id: &ItemId, content: &Content) -> Result<Entry> {
            let bytes = tokio::fs::read(content.path()).await?;
            *self.0.lock().unwrap() = bytes;
            self.stat(id).await
        }
    }

    // The CI host lacks a signed domain. Use Foundation's atomic save, then
    // deliver the contents change that modifyItem sends over the wire.
    #[tokio::test]
    async fn editor_save_updates_existing_document() {
        let result = std::process::Command::new("swift")
            .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/editor-save.swift"))
            .arg(std::env::temp_dir())
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        let path = PathBuf::from(String::from_utf8(result.stdout).unwrap().trim());
        let doc = Arc::new(Document(Mutex::new(b"original".to_vec())));
        let engine = Engine::new(doc.clone(), None, Monitor::in_memory()).await;
        let args = json!({"id":"doc","content":path});
        let response = dispatch_with(&engine, "modify", &args, &|_, _| {})
            .await
            .map_err(|e| e.message)
            .unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(response["id"], "doc");
        assert_eq!(*doc.0.lock().unwrap(), b"second save");
    }
}
