//! Foreground Windows Cloud Files provider. The registered directory outlives
//! the connection, so hydrated data remains usable when the provider exits.
mod callbacks;
mod placeholders;

use crate::{engine::Engine, status::Monitor, Backend, Config, Entry, Error, ItemId, Notifier, Result};
use std::{
    collections::HashMap,
    fs,
    future::Future,
    mem::size_of,
    os::windows::{ffi::OsStrExt, fs::OpenOptionsExt},
    path::{Path, PathBuf},
    ptr::{null, null_mut},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{runtime::Handle, sync::Notify};
use windows_sys::Win32::Storage::CloudFilters::*;

fn wide(path: &Path) -> Vec<u16> {
    path.as_os_str().encode_wide().chain([0]).collect()
}

fn check(hr: i32) -> Result<()> {
    if hr < 0 {
        Err(Error::other(format!(
            "Cloud Files HRESULT {hr:#010x}: {}",
            std::io::Error::from_raw_os_error(hr & 0xffff)
        )))
    } else {
        Ok(())
    }
}

fn register(root: &Path, config: &Config) -> Result<()> {
    let name = wide(Path::new(&config.display_name));
    let version = wide(Path::new(env!("CARGO_PKG_VERSION")));
    let registration = CF_SYNC_REGISTRATION {
        StructSize: size_of::<CF_SYNC_REGISTRATION>() as u32,
        ProviderName: name.as_ptr(),
        ProviderVersion: version.as_ptr(),
        SyncRootIdentity: config.domain_id.as_ptr().cast(),
        SyncRootIdentityLength: config.domain_id.len() as u32,
        ..Default::default()
    };
    let policies = CF_SYNC_POLICIES {
        StructSize: size_of::<CF_SYNC_POLICIES>() as u32,
        Hydration: CF_HYDRATION_POLICY {
            Primary: CF_HYDRATION_POLICY_FULL,
            Modifier: 0,
        },
        Population: CF_POPULATION_POLICY {
            Primary: CF_POPULATION_POLICY_FULL,
            Modifier: 0,
        },
        InSync: CF_INSYNC_POLICY_TRACK_FILE_LAST_WRITE_TIME,
        ..Default::default()
    };
    let flags = CF_REGISTER_FLAG_DISABLE_ON_DEMAND_POPULATION_ON_ROOT | CF_REGISTER_FLAG_UPDATE;
    check(unsafe { CfRegisterSyncRoot(wide(root).as_ptr(), &registration, &policies, flags) })
}

struct Provider {
    root: PathBuf,
    engine: Engine,
    runtime: Handle,
    reads: Mutex<HashMap<(i64, i64), futures_util::future::AbortHandle>>,
}

// CfDisconnectSyncRoot waits for outstanding callbacks. Keep the callback
// context at a stable address until that point.
struct Connection {
    key: CF_CONNECTION_KEY,
    provider: Box<Provider>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        unsafe {
            CfDisconnectSyncRoot(self.key);
        }
    }
}

impl Provider {
    fn connect(self) -> Result<Connection> {
        let provider = Box::new(self);
        let mut key = 0;
        check(unsafe {
            CfConnectSyncRoot(
                wide(&provider.root).as_ptr(),
                callbacks::TABLE.as_ptr(),
                (&*provider as *const Provider).cast(),
                CF_CONNECT_FLAG_REQUIRE_FULL_FILE_PATH,
                &mut key,
            )
        })?;
        Ok(Connection { key, provider })
    }

    async fn listing(&self, dir: &ItemId) -> Result<Vec<Entry>> {
        let mut entries = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.engine.list(dir, cursor).await?;
            entries.extend(page.items);
            cursor = page.next;
            if cursor.is_none() {
                return Ok(entries);
            }
        }
    }

    async fn serve(&self, interval: Option<Duration>) -> Result<()> {
        let wake = Arc::new(Notify::new());
        let signal = wake.clone();
        self.engine.backend().watch(Notifier(Arc::new(move || signal.notify_one())));

        loop {
            self.engine.poll_unless_newer_than(Duration::ZERO).await;
            let next_poll = async {
                match interval {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(next_poll);
            loop {
                if let Err(error) = self.reconcile().await {
                    eprintln!("cebolla: {error}");
                }
                tokio::select! {
                    _ = wake.notified() => break,
                    _ = &mut next_poll => break,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
        }
    }
}

pub(super) fn run<B: Backend, F: Future<Output = Result<B>>>(config: Config, make: impl Fn(Config) -> F) -> Result<()> {
    let root = config.sync_root();
    let cmd = std::env::args().nth(1).unwrap_or_else(|| "run".into());
    if cmd == "status" {
        println!("{}\n{}", root.display(), crate::status(&config));
        return Ok(());
    }
    if !matches!(cmd.as_str(), "run" | "register" | "unregister") {
        return Err(Error::other("expected run, register, unregister or status"));
    }
    fs::create_dir_all(config.state_dir())?;
    let _lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .share_mode(0)
        .open(config.state_dir().join("provider.lock"))?;
    let owner = config.state_dir().join("windows-domain");
    if (cmd == "unregister" || owner.try_exists()?) && fs::read_to_string(&owner)? != config.domain_id {
        return Err(Error::other("another domain owns this sync root"));
    }
    if cmd == "unregister" {
        check(unsafe { CfUnregisterSyncRoot(wide(&root).as_ptr()) })?;
        fs::remove_file(owner)?;
        return Ok(());
    }
    fs::create_dir_all(&root)?;
    // Unregistration keeps hydrated files. Never mistake those (or an
    // unrelated directory) for new uploads on a later registration.
    if !owner.try_exists()? && fs::read_dir(&root)?.next().is_some() {
        return Err(Error::other(format!(
            "move existing files out of {} before registering",
            root.display()
        )));
    }
    register(&root, &config)?;
    fs::write(owner, &config.domain_id)?;
    println!("Sync root: {}", root.display());
    if cmd == "register" {
        return Ok(());
    }
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let monitor = Monitor::open(Some(config.state_dir().join("status.json")), |_| {});
        let backend = make(config.clone()).await?;
        let engine = Engine::new(Arc::new(backend), Some(config.state_dir().join("snapshot.json")), monitor).await;
        let connection = Provider {
            root,
            engine,
            runtime: Handle::current(),
            reads: Mutex::default(),
        }
        .connect()?;
        connection.provider.serve(config.poll_interval).await
    })
}
