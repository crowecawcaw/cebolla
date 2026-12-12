//! Commands shared by the dirfs and s3drive examples.
use cebolla::{Backend, Config, Error, Result};
use std::{future::Future, time::Duration};

pub fn command<B: Backend, F: Future<Output = Result<B>> + Send + 'static>(
    config: Config,
    connect: impl Fn(Config) -> F + Send + Sync + 'static,
) {
    let finish = move || {
        if let Err(error) = execute(config, connect) {
            eprintln!("{error}");
            std::process::exit(1);
        }
    };
    #[cfg(not(target_os = "macos"))]
    finish();
    #[cfg(target_os = "macos")]
    {
        // Leave the main queue available for File Provider completions.
        extern "C" {
            fn dispatch_main() -> !;
        }
        std::thread::spawn(move || {
            finish();
            std::process::exit(0)
        });
        unsafe { dispatch_main() }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn execute<B: Backend, F: Future<Output = Result<B>> + Send + 'static>(
    config: Config,
    connect: impl Fn(Config) -> F + Send + Sync + 'static,
) -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [cmd] if cmd == "stop" => cebolla::stop(&config).await?,
        [cmd] if cmd == "unregister" => cebolla::unregister(&config).await?,
        [cmd] if cmd == "status" => print!("{}", cebolla::status(&config)),
        [cmd, options @ ..] if cmd == "start" && (options.is_empty() || options == ["--persistent"]) => {
            let persistent = !options.is_empty();
            let mount = cebolla::start(config.clone().persistent(persistent), connect).await?;
            #[cfg(any(windows, target_os = "linux"))]
            println!("Sync root: {}", config.sync_root().display());
            while !persistent && mount.is_running()? {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        _ => return Err(Error::other("expected start [--persistent], stop, status or unregister")),
    }
    Ok(())
}
