use crate::{Config, Error, Result};
use std::{env, fs, path::PathBuf, process::Command};

fn systemctl(args: &[&str]) -> Result<()> {
    let output = Command::new("systemctl")
        .arg("--user")
        .args(args)
        .output()
        .map_err(|e| Error::other(format!("persistent mounts require systemctl --user: {e}")))?;
    if !output.status.success() {
        return Err(Error::other(format!(
            "systemctl --user {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}

pub(super) fn ready() -> Result<()> {
    use std::os::{
        linux::net::SocketAddrExt,
        unix::{
            ffi::OsStrExt,
            net::{SocketAddr, UnixDatagram},
        },
    };
    let socket = env::var_os("NOTIFY_SOCKET").ok_or_else(|| Error::other("missing systemd notification socket"))?;
    let addr = match socket.as_bytes().strip_prefix(b"@") {
        Some(name) => SocketAddr::from_abstract_name(name)?,
        None => SocketAddr::from_pathname(socket)?,
    };
    UnixDatagram::unbound()?.send_to_addr(b"READY=1", &addr)?;
    Ok(())
}

fn unit(exe: &str) -> Result<String> {
    if exe.chars().any(char::is_control) {
        return Err(Error::other("invalid systemd executable path"));
    }
    let exe = exe.replace('\\', "\\\\").replace('"', "\\\"").replace('%', "%%").replace('$', "$$");
    Ok(format!(
        r#"[Unit]
Description=Cebolla FUSE mount

[Service]
Type=notify
TimeoutStartSec=30
ExecStart="{exe}" --cebolla-agent
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
"#
    ))
}

pub(crate) fn login(config: &Config, enable: bool) -> Result<()> {
    let name = format!("cebolla-{}.service", config.dir_name());
    let base = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|p| PathBuf::from(p).join(".config")))
        .ok_or_else(|| Error::other("missing HOME for systemd user unit"))?;
    let dir = base.join("systemd/user");
    let path = dir.join(&name);
    if path.try_exists()? && !fs::read_to_string(&path)?.starts_with("[Unit]\nDescription=Cebolla FUSE mount\n") {
        return Err(Error::other("another service already owns this systemd unit"));
    }
    if enable {
        systemctl(&["show-environment"])?;
        let exe = env::current_exe()?;
        let contents = unit(
            exe.to_str()
                .ok_or_else(|| Error::other("systemd requires a UTF-8 executable path"))?,
        )?;
        fs::create_dir_all(&dir)?;
        let tmp = tempfile::NamedTempFile::new_in(&dir)?;
        fs::write(tmp.path(), contents)?;
        tmp.persist(&path).map_err(|e| e.error)?;
        systemctl(&["daemon-reload"])?;
        systemctl(&["enable", "--now", &name])
    } else if path.try_exists()? {
        systemctl(&["disable", "--now", &name])?;
        fs::remove_file(path)?;
        systemctl(&["daemon-reload"])
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn escapes_unit_arguments() {
        assert!(unit("/tmp/a b%f\"test")
            .unwrap()
            .contains("ExecStart=\"/tmp/a b%%f\\\"test\" --cebolla-agent"));
        assert!(unit("/tmp/a\nExecStart=other").is_err());
    }
}
