//! An S3 bucket as a drive.
//!
//! ```sh
//! AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \
//!     s3drive configure --bucket my-bucket [--prefix photos] [--region us-east-1] [--endpoint http://...]
//! s3drive start --persistent
//! s3drive watch     # print what the drive is doing, as it changes
//! ```
//!
//! `configure` runs in the app; the bucket is served by the File Provider
//! extension, a separate sandboxed process that sees neither the app's
//! environment nor `~/.aws`. So the settings go into the directory the two
//! share. (A real app would put the secret in the keychain instead.)
#[path = "../../../crates/cebolla/examples/common/mod.rs"]
mod common;

use cebolla::{path::ByPath, Config, Error, Result};
use s3drive::s3::{Settings, S3};
use std::{env, path::PathBuf, time::Duration};

fn settings_file(config: &Config) -> Result<PathBuf> {
    Ok(config.shared_dir()?.join("settings.json"))
}

fn configure(config: &Config, args: &[String]) -> std::result::Result<PathBuf, String> {
    let flag = |name: &str| args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned();
    let var = |name: &str| env::var(name).map_err(|_| format!("{name} is not set"));
    let settings = Settings {
        bucket: flag("--bucket").ok_or("--bucket is required")?,
        prefix: flag("--prefix").unwrap_or_default(),
        region: flag("--region")
            .or_else(|| env::var("AWS_REGION").ok())
            .unwrap_or_else(|| "us-east-1".into()),
        endpoint: flag("--endpoint"),
        access_key_id: var("AWS_ACCESS_KEY_ID")?,
        secret_access_key: var("AWS_SECRET_ACCESS_KEY")?,
        session_token: env::var("AWS_SESSION_TOKEN").ok(),
        page_size: None,
        part_size: None,
    };
    let file = settings_file(config).map_err(|e| e.to_string())?;
    let io = |e: std::io::Error| format!("{}: {e}", file.display());
    std::fs::create_dir_all(file.parent().unwrap()).map_err(io)?;
    std::fs::write(&file, serde_json::to_vec_pretty(&settings).unwrap()).map_err(io)?;
    #[cfg(unix)]
    std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o600)).map_err(io)?;
    Ok(file)
}

async fn connect(config: Config) -> Result<ByPath<S3>> {
    let file = settings_file(&config)?;
    // Not configured yet: nothing can work until the user does something.
    let bytes = std::fs::read(&file).map_err(|e| Error::unauthenticated(format!("{}: {e}; run `s3drive configure`", file.display())))?;
    let settings: Settings = serde_json::from_slice(&bytes).map_err(Error::other)?;
    Ok(ByPath::new(S3::new(settings), &config))
}

fn main() {
    let config = Config::new("s3", "S3 Drive").poll_interval(Some(Duration::from_secs(10)));
    cebolla::serve_if_needed(&config, connect);
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(String::as_str) == Some("configure") {
        match configure(&config, &args[2..]) {
            Ok(file) => println!("saved {}", file.display()),
            Err(e) => {
                eprintln!("s3drive configure: {e}");
                std::process::exit(1)
            }
        }
        return;
    }
    if args.get(1).map(String::as_str) == Some("watch") {
        // What an app would drive its menu bar icon from.
        let _watcher = cebolla::watch_status(&config, |status| println!("{status}"));
        loop {
            std::thread::park();
        }
    }
    common::command(config, connect);
}
