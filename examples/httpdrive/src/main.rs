//! A small stable-ID sync client. See server.rs for the other end.
#[path = "../../../crates/cebolla/examples/common/mod.rs"]
mod common;
mod server;
#[path = "../../../crates/cebolla/examples/common/settings.rs"]
mod settings;

use cebolla::{Backend, Change, Changes, Config, Content, Entry, Error, ItemId, Notifier, Page, Reader, Result};
use reqwest::{RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, ops::Range, sync::Mutex, time::Duration};

#[derive(Serialize, Deserialize)]
struct Settings {
    url: String,
    token: String,
}

#[derive(Serialize, Deserialize)]
enum Op {
    Stat(ItemId),
    List(ItemId),
    Changes(Option<String>),
    Mkdir(ItemId, String),
    Rename(ItemId, ItemId, String),
    Remove(ItemId),
}

#[derive(Serialize, Deserialize)]
struct Download {
    id: ItemId,
    version: String,
    start: u64,
    end: u64,
}
#[derive(Serialize, Deserialize)]
struct Upload {
    id: Option<ItemId>,
    version: Option<String>,
    parent: Option<ItemId>,
    name: Option<String>,
}

struct Drive {
    http: reqwest::Client,
    settings: Settings,
    // Remember the version actually downloaded. A listing can be newer
    // than the bytes the editor has open.
    versions: Mutex<HashMap<ItemId, String>>,
}
impl Drive {
    fn new(settings: Settings) -> Self {
        Self {
            http: reqwest::Client::new(),
            settings,
            versions: Mutex::default(),
        }
    }
    fn request(&self, path: &str) -> RequestBuilder {
        self.http
            .post(format!("{}/{}", self.settings.url, path))
            .bearer_auth(&self.settings.token)
            .timeout(Duration::from_secs(30))
    }
    async fn rpc<T: serde::de::DeserializeOwned>(&self, op: Op) -> Result<T> {
        send(self.request("metadata").json(&op)).await?.json().await.map_err(Error::other)
    }
    async fn upload(&self, args: Upload, content: &Content) -> Result<Entry> {
        if content.len() > server::LIMIT as u64 {
            return Err(Error::QuotaExceeded);
        }
        let bytes = tokio::fs::read(content.path()).await?;
        let entry: Entry = send(self.request("upload").query(&args).body(bytes))
            .await?
            .json()
            .await
            .map_err(Error::other)?;
        self.versions.lock().unwrap().insert(
            entry.id.clone(),
            entry
                .metadata
                .version
                .clone()
                .ok_or_else(|| Error::other("missing upload version"))?,
        );
        Ok(entry)
    }
}
async fn send(req: RequestBuilder) -> Result<Response> {
    let response = req.send().await.map_err(Error::unavailable)?;
    match response.status() {
        s if s.is_success() => Ok(response),
        StatusCode::GONE => Err(Error::CursorExpired),
        StatusCode::NOT_FOUND => Err(Error::NotFound),
        StatusCode::UNAUTHORIZED => Err(Error::unauthenticated("invalid drive token")),
        StatusCode::FORBIDDEN => Err(Error::PermissionDenied),
        StatusCode::CONFLICT => Err(Error::AlreadyExists),
        StatusCode::PRECONDITION_FAILED => Err(Error::other("another client edited this file")),
        StatusCode::INSUFFICIENT_STORAGE | StatusCode::PAYLOAD_TOO_LARGE => Err(Error::QuotaExceeded),
        s if s.is_server_error() => Err(Error::unavailable(s)),
        s => Err(Error::other(s.to_string())),
    }
}
impl Backend for Drive {
    async fn stat(&self, id: &ItemId) -> Result<Entry> {
        self.rpc(Op::Stat(id.clone())).await
    }
    async fn list(&self, id: &ItemId, _: Option<String>) -> Result<Page<Entry>> {
        Ok(Page::all(self.rpc(Op::List(id.clone())).await?))
    }
    async fn read(&self, id: &ItemId, range: Option<Range<u64>>) -> Result<Reader> {
        let entry = self.stat(id).await?;
        let version = entry.metadata.version.ok_or(Error::Unsupported)?;
        let span = range.unwrap_or(0..entry.metadata.size);
        let query = Download {
            id: id.clone(),
            version: version.clone(),
            start: span.start,
            end: span.end,
        };
        let response = send(self.request("download").query(&query)).await?;
        let bytes = response.bytes().await.map_err(Error::unavailable)?;
        self.versions.lock().unwrap().insert(id.clone(), version);
        Ok(Box::pin(std::io::Cursor::new(bytes)))
    }
    async fn create_dir(&self, parent: &ItemId, name: &str) -> Result<Entry> {
        self.rpc(Op::Mkdir(parent.clone(), name.into())).await
    }
    async fn create_file(&self, parent: &ItemId, name: &str, content: &Content) -> Result<Entry> {
        self.upload(
            Upload {
                id: None,
                version: None,
                parent: Some(parent.clone()),
                name: Some(name.into()),
            },
            content,
        )
        .await
    }
    async fn write(&self, id: &ItemId, content: &Content) -> Result<Entry> {
        let known = self.versions.lock().unwrap().get(id).cloned();
        let version = match known {
            Some(v) => Some(v),
            None => self.stat(id).await?.metadata.version,
        };
        self.upload(
            Upload {
                id: Some(id.clone()),
                version,
                parent: None,
                name: None,
            },
            content,
        )
        .await
    }
    async fn rename(&self, id: &ItemId, parent: &ItemId, name: &str) -> Result<Entry> {
        self.rpc(Op::Rename(id.clone(), parent.clone(), name.into())).await
    }
    async fn remove(&self, id: &ItemId) -> Result<()> {
        self.rpc(Op::Remove(id.clone())).await
    }
    async fn changes(&self, cursor: Option<String>) -> Result<Changes> {
        let (changes, cursor, more): (Vec<Change>, String, bool) = self.rpc(Op::Changes(cursor)).await?;
        Ok(Changes { changes, cursor, more })
    }
    fn watch(&self, notifier: Notifier) {
        let request = self
            .http
            .get(format!("{}/events", self.settings.url))
            .bearer_auth(&self.settings.token);
        tokio::spawn(async move {
            loop {
                if let Ok(mut stream) = send(request.try_clone().unwrap()).await {
                    // Events are just wakeups. The cursor covers missed events on reconnect.
                    notifier.changed();
                    while let Ok(Some(_)) = stream.chunk().await {
                        notifier.changed()
                    }
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
    }
}
async fn connect(config: Config) -> Result<Drive> {
    Ok(Drive::new(settings::load(&config)?))
}
fn main() -> Result<()> {
    let config = Config::new("httpdrive", "HTTP Drive");
    cebolla::serve_if_needed(&config, connect);
    let args: Vec<_> = std::env::args().skip(1).collect();
    let token = || {
        std::env::var("DRIVE_TOKEN")
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or(Error::unauthenticated("set DRIVE_TOKEN"))
    };
    match args.as_slice() {
        [cmd, dir] if cmd == "server" => tokio::runtime::Runtime::new()?.block_on(server::run(dir, token()?))?,
        [cmd, url] if cmd == "configure" => settings::save(
            &config,
            &Settings {
                url: url.trim_end_matches('/').into(),
                token: token()?,
            },
        )?,
        _ => common::command(config, connect),
    }
    Ok(())
}
