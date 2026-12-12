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

use cebolla::{path::ByPath, Config, Result};
use s3drive::{configure, s3::S3};
use std::{env, time::Duration};

async fn connect(config: Config) -> Result<ByPath<S3>> {
    Ok(ByPath::new(S3::new(s3drive::load(&config)?), &config))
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
