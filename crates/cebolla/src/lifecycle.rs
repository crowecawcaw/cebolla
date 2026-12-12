//! The control lock serializes start and stop across apps. A separate lease
//! held by the worker disappears on crash. The session survives a crash, so
//! the OS can relaunch a persistent worker, but never resurrect a stopped one.
#[cfg(target_os = "macos")]
use crate::macos as platform;
#[cfg(windows)]
use crate::windows as platform;
use crate::{engine::DynBackend, Backend, Config, Error, Result, Status};
use std::{
    fs::{self, File, TryLockError},
    future::Future,
    pin::Pin,
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) type Factory = Box<dyn Fn(Config) -> Pin<Box<dyn Future<Output = Result<Arc<dyn DynBackend>>> + Send>> + Send + Sync>;

fn factory<B: Backend, F: Future<Output = Result<B>> + Send + 'static>(make: impl Fn(Config) -> F + Send + Sync + 'static) -> Factory {
    Box::new(move |config| {
        let backend = make(config);
        Box::pin(async move { backend.await.map(|b| Arc::new(b) as Arc<dyn DynBackend>) })
    })
}

/// Control a single running session. Dropping the handle does not stop it.
/// A handle for an older session cannot stop a later start.
#[derive(Clone, Debug)]
pub struct Mount {
    pub(crate) config: Config,
    session: String,
}

impl Mount {
    pub fn status(&self) -> Status {
        crate::status(&self.config)
    }

    /// True while the provider (on macOS, the polling agent) holds its lease.
    /// This is independent of backend connectivity.
    pub fn is_running(&self) -> Result<bool> {
        Ok(self.requested() && lease(&self.config)?.is_none())
    }

    /// Stop serving and remove login registration, retaining local data.
    pub async fn stop(&self) -> Result<()> {
        let mount = self.clone();
        background(move || stop_inner(&mount.config, Some(&mount.session))).await
    }

    pub(crate) fn requested(&self) -> bool {
        fs::read_to_string(self.config.state_dir().join("session")).is_ok_and(|id| id == self.session)
    }
}

// Do not require a particular executor or put registration on the UI thread.
async fn background<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    thread::Builder::new().name("cebolla-control".into()).spawn(move || {
        let _ = tx.send(work());
    })?;
    rx.await.map_err(Error::other)?
}

/// Start or attach to this domain. The first factory owns the session.
/// Startup returns once the worker owns the mount. Backend connection errors
/// appear in [Mount::status] and are retried in the background.
pub async fn start<B, M, F>(config: Config, make: M) -> Result<Mount>
where
    B: Backend,
    M: Fn(Config) -> F + Send + Sync + 'static,
    F: Future<Output = Result<B>> + Send + 'static,
{
    background(move || start_inner(config, factory(make))).await
}

/// Stop a domain even when the application that started it has exited.
pub async fn stop(config: &Config) -> Result<()> {
    let config = config.clone();
    background(move || stop_inner(&config, None)).await
}

fn lock_file(config: &Config, name: &str) -> Result<File> {
    fs::create_dir_all(config.state_dir())?;
    Ok(File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(config.state_dir().join(name))?)
}

fn control(config: &Config) -> Result<File> {
    if config.domain_id.is_empty() || config.domain_id.contains('\0') || config.display_name.contains('\0') {
        return Err(Error::other("invalid domain identifier or display name"));
    }
    platform::validate(config)?;
    let lock = lock_file(config, "control.lock")?;
    lock.lock()?;
    let owner = config.state_dir().join("domain");
    if owner.try_exists()? {
        if fs::read_to_string(owner)? != config.domain_id {
            return Err(Error::other("domain name collision"));
        }
    } else {
        fs::write(owner, &config.domain_id)?;
    }
    Ok(lock)
}

fn lease(config: &Config) -> Result<Option<File>> {
    try_lock(config, "provider.lock")
}

fn try_lock(config: &Config, name: &str) -> Result<Option<File>> {
    let file = lock_file(config, name)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

fn wait(mut ready: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready()? {
        if Instant::now() >= deadline {
            return Err(Error::unavailable("timed out waiting for the Cebolla worker"));
        }
        thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

fn start_inner(config: Config, make: Factory) -> Result<Mount> {
    let _control = control(&config)?;
    let path = config.state_dir().join("session");
    let persistent = config.state_dir().join("login");
    // The worker may be between crash retries. An active supervisor still
    // owns that session, even while no provider is connected.
    let supervisor = try_lock(&config, "supervisor.lock")?;
    let worker = lease(&config)?;
    let (Some(worker), Some(supervisor)) = (worker, supervisor) else {
        let session = fs::read_to_string(path)?;
        if config.persistent != persistent.try_exists()? {
            return Err(Error::other("stop the running mount before changing persistence"));
        }
        return Ok(Mount { config, session });
    };
    if !config.persistent && persistent.try_exists()? {
        return Err(Error::other("stop the persistent mount before starting an embedded one"));
    }
    platform::register(&config)?;
    let session = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).map_err(Error::other)?.as_nanos()
    );
    let mount = Mount { config, session };
    fs::write(&path, &mount.session)?;
    let result = if mount.config.persistent {
        fs::write(&persistent, &mount.session)?;
        drop(worker);
        drop(supervisor);
        platform::login(&mount.config, true).and_then(|_| wait(|| mount.is_running()))
    } else {
        let serving = mount.clone();
        thread::Builder::new()
            .name("cebolla-provider".into())
            .spawn(move || {
                if let Err(error) = serve(serving, make, worker) {
                    eprintln!("cebolla: {error}");
                }
            })
            .map(|_| ())
            .map_err(Error::from)
    };
    if let Err(error) = result {
        let _ = fs::remove_file(path);
        if mount.config.persistent && platform::login(&mount.config, false).is_ok() {
            let _ = fs::remove_file(persistent);
        }
        let _ = platform::disconnect(&mount.config);
        return Err(error);
    }
    Ok(mount)
}

fn serve(mount: Mount, make: Factory, _worker: File) -> Result<()> {
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(platform::serve(&mount, make))
}

fn stop_inner(config: &Config, expected: Option<&str>) -> Result<()> {
    let _control = control(config)?;
    let path = config.state_dir().join("session");
    let login = config.state_dir().join("login");
    if let Some(id) = expected {
        if !path.try_exists()? && !login.try_exists()? {
            return Ok(());
        }
        if path.try_exists()? && fs::read_to_string(&path)? != id {
            return Ok(());
        }
    }
    if path.try_exists()? {
        fs::remove_file(&path)?;
    }
    wait(|| Ok(lease(config)?.is_some()))?;
    if login.try_exists()? {
        platform::login(config, false)?;
        wait(|| Ok(try_lock(config, "supervisor.lock")?.is_some()))?;
        fs::remove_file(login)?;
    }
    platform::disconnect(config)
}

fn agent(mut config: Config, make: Factory, supervise: bool) -> Result<()> {
    config.persistent = true;
    platform::validate(&config)?;
    let login = config.state_dir().join("login");
    if !login.try_exists()? {
        return Ok(());
    }
    let mount = Mount {
        session: fs::read_to_string(login)?,
        config,
    };
    if supervise {
        let supervisor = lock_file(&mount.config, "supervisor.lock")?;
        supervisor.lock()?;
        // A scheduled task can complete successfully from the scheduler's
        // perspective even if the executable returns a failure status.
        let mut delay = Duration::from_secs(1);
        while mount.requested() {
            let started = Instant::now();
            if let Err(error) = platform::launch_worker() {
                eprintln!("cebolla: {error}");
            }
            if started.elapsed() > Duration::from_secs(60) {
                delay = Duration::from_secs(1);
            }
            let until = Instant::now() + delay;
            while mount.requested() && Instant::now() < until {
                thread::sleep(Duration::from_millis(200));
            }
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    } else {
        let worker = lock_file(&mount.config, "provider.lock")?;
        worker.lock()?;
        if mount.requested() {
            serve(mount, make, worker)?;
        }
    }
    Ok(())
}

/// Call at the beginning of main before starting the UI. Ordinary launches
/// return immediately. OS launches run the File Provider extension or login
/// worker and exit. [crate::run] already calls this for CLI applications.
pub fn serve_if_needed<B, M, F>(config: &Config, make: M)
where
    B: Backend,
    M: Fn(Config) -> F + Send + Sync + 'static,
    F: Future<Output = Result<B>> + Send + 'static,
{
    #[cfg(target_os = "macos")]
    if platform::in_extension() {
        platform::extension(config.clone(), factory(make));
    }
    let arg = std::env::args_os().nth(1);
    let supervise = arg.as_deref() == Some("--cebolla-launch".as_ref());
    if supervise || arg.as_deref() == Some("--cebolla-agent".as_ref()) {
        let config = config.clone();
        run_process(move || agent(config, factory(make), supervise))
    }
}

// Only CLI and explicitly dispatched OS processes have an owned main loop.
pub(crate) fn run_process(work: impl FnOnce() -> Result<()> + Send + 'static) -> ! {
    let run = move || match work() {
        Ok(()) => std::process::exit(0),
        Err(error) => {
            eprintln!("cebolla: {error}");
            std::process::exit(1)
        }
    };
    #[cfg(target_os = "macos")]
    platform::run_cli(move || run());
    #[cfg(not(target_os = "macos"))]
    run()
}

pub(crate) fn cli<B, M, F>(command: &str, mut config: Config, make: M) -> Result<()>
where
    B: Backend,
    M: Fn(Config) -> F + Send + Sync + 'static,
    F: Future<Output = Result<B>> + Send + 'static,
{
    match command {
        "start" | "run" => {
            if command == "start" {
                config.persistent = true;
            }
            let mount = start_inner(config, factory(make))?;
            #[cfg(windows)]
            println!("Sync root: {}", mount.config.sync_root().display());
            if command == "run" && !mount.config.persistent {
                // A stop request clears the session before outstanding writes drain.
                // Keep the CLI alive until the worker releases its lease.
                while lease(&mount.config)?.is_none() {
                    thread::sleep(Duration::from_millis(250));
                }
            }
        }
        "stop" => stop_inner(&config, None)?,
        "register" => {
            let _control = control(&config)?;
            platform::register(&config)?;
        }
        "unregister" => {
            stop_inner(&config, None)?;
            let _control = control(&config)?;
            let _lease = lease(&config)?.ok_or_else(|| Error::other("provider still running"))?;
            platform::unregister(&config)?;
        }
        "status" => {
            #[cfg(windows)]
            println!("{}", config.sync_root().display());
            print!("{}", crate::status(&config));
        }
        _ => return Err(Error::other("expected run, start, stop, register, unregister or status")),
    }
    Ok(())
}

#[cfg(not(any(windows, target_os = "macos")))]
mod platform {
    use super::*;
    pub fn launch_worker() -> Result<()> {
        Err(Error::Unsupported)
    }
    pub fn validate(_: &Config) -> Result<()> {
        Err(Error::Unsupported)
    }
    pub use validate as register;
    pub use validate as disconnect;
    pub use validate as unregister;
    pub fn login(_: &Config, _: bool) -> Result<()> {
        Err(Error::Unsupported)
    }
    pub async fn serve(_: &Mount, _: Factory) -> Result<()> {
        Err(Error::Unsupported)
    }
}
