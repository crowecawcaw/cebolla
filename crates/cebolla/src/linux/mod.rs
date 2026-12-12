//! An owner-only FUSE session. The FUSE thread serializes requests while the
//! provider runtime handles connection retries and watches the session lease.
mod filesystem;
mod systemd;

use crate::{engine::Engine, lifecycle::Factory, status::Monitor, Config, Error, Mount, Operation, Result};
use std::{
    fs,
    os::unix::ffi::OsStrExt,
    sync::{Arc, OnceLock},
    time::Duration,
};
pub(crate) use systemd::login;
use tokio::runtime::{Handle, Runtime};

pub(crate) fn validate(config: &Config) -> Result<()> {
    if !config.sync_root().is_absolute() {
        return Err(Error::other("FUSE requires an absolute mount path"));
    }
    Ok(())
}

// The agent may start in a different environment from its controller.
// Require the same destination when attaching or serving a persistent mount.
pub(crate) fn check_path(config: &Config) -> Result<()> {
    if fs::read(config.state_dir().join("mount-path"))? != config.sync_root().as_os_str().as_bytes() {
        return Err(Error::other("stop the running mount before changing its path"));
    }
    Ok(())
}

pub(crate) fn register(config: &Config) -> Result<()> {
    prepare(config)?;
    fs::write(config.state_dir().join("mount-path"), config.sync_root().as_os_str().as_bytes())?;
    Ok(())
}

fn prepare(config: &Config) -> Result<()> {
    let root = config.sync_root();
    // A crashed process can leave a disconnected FUSE mount. Detach only
    // a dead mount with our domain's source name at the recorded location.
    if fs::metadata(&root).is_err_and(|e| e.raw_os_error() == Some(libc::ENOTCONN)) {
        check_path(config)?;
        // /proc/self/mounts octal-escapes whitespace and backslashes.
        let mut path = Vec::new();
        for &b in root.as_os_str().as_bytes() {
            match b {
                b' ' | b'\t' | b'\n' | b'\\' => path.extend_from_slice(format!("\\{b:03o}").as_bytes()),
                _ => path.push(b),
            }
        }
        let source = format!("cebolla-{}", config.dir_name());
        let mounts = fs::read("/proc/self/mounts")?;
        let ours = mounts.split(|b| *b == b'\n').any(|line| {
            let mut fields = line.split(|b| *b == b' ');
            fields.next() == Some(source.as_bytes()) && fields.next() == Some(path.as_slice()) && fields.next() == Some(b"fuse")
        });
        if !ours || !std::process::Command::new("fusermount3").arg("-u").arg(&root).status()?.success() {
            return Err(Error::other("cannot detach disconnected FUSE mount"));
        }
    }
    fs::create_dir_all(&root)?;
    if fs::read_dir(&root)?.next().transpose()?.is_some() {
        return Err(Error::other("FUSE mount directory must be empty"));
    }
    Ok(())
}

pub(crate) fn disconnect(_: &Config) -> Result<()> {
    Ok(())
}
pub(crate) use disconnect as unregister;

// systemd supervises --cebolla-agent directly.
pub(crate) fn launch_worker() -> Result<()> {
    Err(Error::Unsupported)
}

struct Provider {
    session: fuser::BackgroundSession,
    engine: Arc<OnceLock<Engine>>,
}

impl Provider {
    fn mount(config: &Config, handle: Handle) -> Result<Self> {
        use fuser::MountOption::*;
        check_path(config)?;
        prepare(config)?;
        let engine = Arc::new(OnceLock::new());
        let fs = filesystem::Files::new(handle, engine.clone(), config.state_dir());
        let session = fuser::spawn_mount2(
            fs,
            config.sync_root(),
            &[
                FSName(format!("cebolla-{}", config.dir_name())),
                DefaultPermissions,
                NoDev,
                NoSuid,
                NoExec,
            ],
        )
        .map_err(|e| {
            Error::other(format!(
                "cannot mount {} with FUSE (check /dev/fuse and fusermount3): {e}",
                config.sync_root().display()
            ))
        })?;
        Ok(Self { session, engine })
    }

    async fn run(self, mount: &Mount, make: Factory) -> Result<()> {
        let config = &mount.config;
        let monitor = Monitor::open(Some(config.state_dir().join("status.json")), |_| {});
        let connect = async {
            let mut delay = Duration::from_secs(1);
            loop {
                match make(config.clone()).await {
                    Ok(backend) => {
                        let engine = Engine::new(backend, None, monitor.clone()).await;
                        let _ = self.engine.set(engine);
                        monitor.ok(Operation::Start, None);
                        return;
                    }
                    Err(e) => monitor.failed(Operation::Start, None, &e),
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        };
        {
            let stopped = async {
                while mount.requested() && !self.session.guard.is_finished() {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            tokio::pin!(stopped);
            tokio::select! {
                _ = connect => stopped.await,
                _ = &mut stopped => {}
            }
        }
        // Drop the mount before waiting for any in-flight request to finish.
        fn unmount(session: fuser::BackgroundSession) -> std::thread::JoinHandle<std::io::Result<()>> {
            session.guard
        }
        let guard = unmount(self.session);
        guard.join().map_err(|_| Error::other("FUSE worker panicked"))??;
        Ok(())
    }
}

pub(crate) fn embedded(mount: Mount, make: Factory, worker: fs::File) -> Result<()> {
    let runtime = Runtime::new()?;
    let provider = Provider::mount(&mount.config, runtime.handle().clone())?;
    std::thread::Builder::new().name("cebolla-provider".into()).spawn(move || {
        let _lease = worker;
        if let Err(e) = runtime.block_on(provider.run(&mount, make)) {
            eprintln!("cebolla: {e}")
        }
    })?;
    Ok(())
}

pub(crate) async fn serve(mount: &Mount, make: Factory) -> Result<()> {
    let provider = Provider::mount(&mount.config, Handle::current())?;
    systemd::ready()?;
    provider.run(mount, make).await
}
