//! Windows Cloud Files provider. The registered directory outlives
//! the connection, so hydrated data remains usable when the provider exits.
mod callbacks;
mod placeholders;

use crate::{
    engine::Engine,
    lifecycle::Factory,
    status::{Monitor, Operation},
    Config, Entry, Error, ItemId, Mount, Notifier, Result,
};
use std::{
    collections::HashMap,
    fs,
    mem::size_of,
    os::windows::{ffi::OsStrExt, process::CommandExt},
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

fn register_root(root: &Path, config: &Config) -> Result<()> {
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

    async fn connected(&self, mount: &Mount, key: CF_CONNECTION_KEY) -> Result<()> {
        check(unsafe { CfUpdateSyncProviderStatus(key, CF_PROVIDER_STATUS_IDLE) })?;
        let interval = mount.config.poll_interval;
        let wake = Arc::new(Notify::new());
        let signal = wake.clone();
        self.engine.backend().watch(Notifier(Arc::new(move || signal.notify_one())));

        loop {
            tokio::select! {
                _ = stopped(mount) => return Ok(()),
                _ = self.engine.poll_unless_newer_than(Duration::ZERO) => {}
            }
            let next_poll = async {
                match interval {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending().await,
                }
            };
            tokio::pin!(next_poll);
            loop {
                if !mount.requested() {
                    return Ok(());
                }
                let mut status = 0;
                check(unsafe { CfQuerySyncProviderStatus(key, &mut status) })?;
                if let Err(error) = self.reconcile().await {
                    eprintln!("cebolla: {error}");
                }
                tokio::select! {
                    _ = stopped(mount) => return Ok(()),
                    _ = wake.notified() => break,
                    _ = &mut next_poll => break,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
        }
    }
}

pub(crate) fn validate(config: &Config) -> Result<()> {
    let owner = config.state_dir().join("windows-domain");
    if owner.try_exists()? && fs::read_to_string(owner)? != config.domain_id {
        return Err(Error::other("another domain owns this sync root"));
    }
    Ok(())
}

pub(crate) fn unregister(config: &Config) -> Result<()> {
    let owner = config.state_dir().join("windows-domain");
    if fs::read_to_string(&owner)? != config.domain_id {
        return Err(Error::PermissionDenied);
    }
    check(unsafe { CfUnregisterSyncRoot(wide(&config.sync_root()).as_ptr()) })?;
    fs::remove_file(owner)?;
    Ok(())
}

// Dropping Connection disconnects without removing hydrated files.
pub(crate) fn disconnect(_: &Config) -> Result<()> {
    Ok(())
}

pub(crate) fn register(config: &Config) -> Result<()> {
    let root = config.sync_root();
    let owner = config.state_dir().join("windows-domain");
    fs::create_dir_all(&root)?;
    // Unregistration keeps hydrated files. Never mistake those (or an
    // unrelated directory) for new uploads on a later registration.
    if !owner.try_exists()? && fs::read_dir(&root)?.next().is_some() {
        return Err(Error::other(format!(
            "move existing files out of {} before registering",
            root.display()
        )));
    }
    register_root(&root, config)?;
    fs::write(owner, &config.domain_id)?;
    Ok(())
}

async fn stopped(mount: &Mount) {
    while mount.requested() {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn connect(mount: &Mount, make: &Factory, monitor: Arc<Monitor>) -> Result<Connection> {
    let config = &mount.config;
    let backend = make(config.clone()).await?;
    let engine = Engine::new(backend, Some(config.state_dir().join("snapshot.json")), monitor).await;
    Provider {
        root: config.sync_root(),
        engine,
        runtime: Handle::current(),
        reads: Mutex::default(),
    }
    .connect()
}

pub(crate) async fn serve(mount: &Mount, make: Factory) -> Result<()> {
    let monitor = Monitor::open(Some(mount.config.state_dir().join("status.json")), |_| {});
    let mut delay = Duration::from_secs(1);
    while mount.requested() {
        let result = tokio::select! {
            _ = stopped(mount) => return Ok(()),
            result = connect(mount, &make, monitor.clone()) => result,
        };
        let error = match result {
            Ok(connection) => {
                monitor.ok(Operation::Start, None);
                delay = Duration::from_secs(1);
                // Do not cancel a reconciliation in the middle of an upload.
                match connection.provider.connected(mount, connection.key).await {
                    Ok(()) => return Ok(()),
                    Err(error) => error,
                }
            }
            Err(error) => error,
        };
        monitor.failed(Operation::Start, None, &error);
        tokio::select! {
            _ = stopped(mount) => return Ok(()),
            _ = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(30));
    }
    Ok(())
}

pub(crate) fn launch_worker() -> Result<()> {
    std::process::Command::new(std::env::current_exe()?)
        .arg("--cebolla-agent")
        .creation_flags(0x08000000)
        .status()?;
    Ok(())
}

pub(crate) fn login(config: &Config, enable: bool) -> Result<()> {
    // Pass paths as data, never as part of the PowerShell program.
    let powershell =
        PathBuf::from(std::env::var_os("SystemRoot").ok_or(Error::NotFound)?).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
    let output = std::process::Command::new(powershell)
        .args(["-NoProfile", "-NonInteractive", "-Command", include_str!("login.ps1")])
        .env("CEBOLLA_EXE", std::env::current_exe()?)
        .env("CEBOLLA_DOMAIN", config.dir_name())
        .env("CEBOLLA_LOGIN", if enable { "enable" } else { "disable" })
        .creation_flags(0x08000000) // CREATE_NO_WINDOW
        .output()?;
    if !output.status.success() {
        return Err(Error::other(format!(
            "Task Scheduler: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}
