//! A real executable so the OS can relaunch it in worker mode. Login
//! registration is opt-in with cargo test -p cebolla --test mount -- --login.
#[cfg(not(windows))]
fn main() {}

#[cfg(windows)]
fn main() {
    use cebolla::{Backend, Config, Entry, Error, ItemId, Page, Reader, Result};
    use std::{
        fs,
        ops::Range,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    struct Empty;
    impl Backend for Empty {
        async fn stat(&self, _: &ItemId) -> Result<Entry> {
            Err(Error::NotFound)
        }
        async fn list(&self, _: &ItemId, _: Option<String>) -> Result<Page<Entry>> {
            Ok(Page::all(vec![]))
        }
        async fn read(&self, _: &ItemId, _: Option<Range<u64>>) -> Result<Reader> {
            Err(Error::NotFound)
        }
    }

    static ATTEMPTS: AtomicUsize = AtomicUsize::new(0);
    async fn connect(config: Config) -> Result<Empty> {
        if ATTEMPTS.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(Error::unavailable("temporary failure"));
        }
        // Only the explicitly requested login test simulates a crash.
        if config.persistent && config.state_dir().join("crash-once").is_file() {
            fs::remove_file(config.state_dir().join("crash-once"))?;
            std::process::exit(1);
        }
        fs::write(config.state_dir().join("worker"), std::process::id().to_string())?;
        Ok(Empty)
    }

    // Derive the same isolated state location in a login session, which
    // does not inherit any environment variables from the test controller.
    let exe = std::env::current_exe().unwrap();
    let base = exe.with_extension("state");
    std::env::set_var("XDG_STATE_HOME", &base);
    let config = Config::new(exe.file_stem().unwrap().to_string_lossy(), "Cebolla lifecycle test");
    cebolla::serve_if_needed(&config, connect);
    if std::env::args().nth(1).as_deref() == Some("unregister") {
        cebolla::run(config, connect);
    }
    let login = std::env::args().any(|arg| arg == "--login");
    let config = config.persistent(login);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let test = runtime.block_on(async {
        if login {
            fs::create_dir_all(config.state_dir())?;
            fs::write(config.state_dir().join("crash-once"), [])?;
        }
        let first = cebolla::start(config.clone(), connect).await?;
        let worker = config.state_dir().join("worker");
        tokio::time::timeout(Duration::from_secs(if login { 30 } else { 12 }), async {
            while !worker.exists() || first.status().problem.is_some() || first.status().last_checked.is_none() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(Error::other)?;
        let second = cebolla::start(config.clone(), connect).await?;
        let pid = fs::read_to_string(&worker)?;
        if (pid == std::process::id().to_string()) == login || !second.is_running()? {
            return Err(Error::other("expected one worker with the requested lifetime"));
        }
        if !login && ATTEMPTS.load(Ordering::SeqCst) != 2 {
            return Err(Error::other("unexpected backend attempts"));
        }
        second.stop().await?;
        if first.is_running()? {
            return Err(Error::other("duplicate start created another worker"));
        }
        if !login {
            let next = cebolla::start(config.clone(), connect).await?;
            first.stop().await?;
            if !next.is_running()? {
                return Err(Error::other("stale handle stopped a new session"));
            }
            next.stop().await?;
        }
        Ok::<_, Error>(())
    });
    let cleanup = std::process::Command::new(exe).arg("unregister").status().unwrap();
    if cleanup.success() {
        fs::remove_dir_all(base).unwrap();
    }
    test.unwrap();
    println!("Mount lifecycle passed (login and crash recovery: {login})");
    assert!(cleanup.success());
}
