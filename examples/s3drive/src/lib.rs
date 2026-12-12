//! Example cebolla application: an S3 bucket (or a prefix of one) as a drive.
pub mod s3;

use cebolla::{Config, Error, Result};
use s3::Settings;
use std::{env, path::PathBuf};

fn settings_file(config: &Config) -> Result<PathBuf> {
    Ok(config.shared_dir()?.join("settings.json"))
}

pub fn configure(config: &Config, args: &[String]) -> std::result::Result<PathBuf, String> {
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

pub fn load(config: &Config) -> Result<Settings> {
    let file = settings_file(config)?;
    let bytes = std::fs::read(&file).map_err(|e| Error::unauthenticated(format!("{}: {e}; run configure first", file.display())))?;
    serde_json::from_slice(&bytes).map_err(Error::other)
}
