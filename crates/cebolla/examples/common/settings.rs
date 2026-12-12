//! Demo credentials must be visible to the extension and the login worker.
use cebolla::{Config, Error, Result};
use serde::{de::DeserializeOwned, Serialize};
use std::io::Write;

pub fn save(config: &Config, value: &impl Serialize) -> Result<()> {
    let dir = config.shared_dir()?;
    std::fs::create_dir_all(&dir)?;
    let mut file = tempfile::NamedTempFile::new_in(&dir)?;
    file.write_all(&serde_json::to_vec_pretty(value).map_err(Error::other)?)?;
    file.persist(dir.join("settings.json")).map_err(|e| e.error)?;
    Ok(())
}

pub fn load<T: DeserializeOwned>(config: &Config) -> Result<T> {
    let path = config.shared_dir()?.join("settings.json");
    let bytes = std::fs::read(path).map_err(|e| Error::unauthenticated(format!("run configure first: {e}")))?;
    serde_json::from_slice(&bytes).map_err(Error::other)
}
