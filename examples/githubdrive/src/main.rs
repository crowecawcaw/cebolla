//! One branch as a drive. Tree entries are cheap, blobs are fetched on demand.
#[path = "../../../crates/cebolla/examples/common/mod.rs"]
mod common;
#[path = "../../../crates/cebolla/examples/common/settings.rs"]
mod settings;
use base64::{engine::general_purpose::STANDARD, Engine};
use cebolla::{
    path::{split, ByPath, DirEntry, PathBackend},
    Config, Content, Error, Metadata, Page, Reader, Result,
};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    ops::Range,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

#[derive(Serialize, Deserialize)]
struct Settings {
    repo: String,
    branch: String,
    token: Option<String>,
    writable: bool,
}

#[derive(Deserialize, Clone)]
struct Node {
    path: String,
    mode: String,
    sha: String,
    size: Option<u64>,
}
impl Node {
    fn metadata(&self, writable: bool) -> Result<Metadata> {
        let mut meta = match self.mode.as_str() {
            "040000" => Metadata::dir(),
            "100644" | "100755" => Metadata::file(self.size.ok_or(Error::other("missing blob size"))?),
            _ => return Err(Error::NotFound), // symlink or submodule
        };
        meta.read_only = !writable;
        Ok(meta.with_version(Some(self.sha.clone())))
    }
    fn edit(&self, path: &str, sha: Option<&str>) -> Value {
        let kind = if self.mode == "040000" { "tree" } else { "blob" };
        json!({"type":kind,"path":path,"mode":self.mode,"sha":sha})
    }
}
#[derive(Deserialize)]
struct Tree {
    tree: Vec<Node>,
    truncated: bool,
}
struct Snapshot {
    head: String,
    tree: String,
    nodes: HashMap<String, Node>,
    checked: Instant,
}
#[derive(Default)]
struct State {
    snapshot: Option<Snapshot>,
    downloaded: HashMap<String, String>,
}
struct Github {
    client: reqwest::Client,
    api: String,
    settings: Settings,
    state: Mutex<State>,
    // Windows and Linux can issue many small reads of the same blob.
    last_blob: Mutex<Option<(String, bytes::Bytes)>>,
}
fn sha(value: &Value) -> Result<&str> {
    value["sha"].as_str().ok_or_else(|| Error::other("missing Git SHA"))
}
impl Github {
    fn new(settings: Settings) -> Self {
        Self {
            api: format!("https://api.github.com/repos/{}", settings.repo),
            settings,
            client: reqwest::Client::new(),
            state: Mutex::default(),
            last_blob: Mutex::default(),
        }
    }
    async fn request(&self, method: Method, path: &str, body: Option<Value>) -> Result<reqwest::Response> {
        let mut req = self
            .client
            .request(method, format!("{}/{path}", self.api))
            .header("User-Agent", "cebolla-githubdrive")
            .timeout(Duration::from_secs(60));
        if let Some(token) = &self.settings.token {
            req = req.bearer_auth(token)
        }
        if let Some(value) = body {
            req = req.json(&value)
        }
        if path.starts_with("git/blobs/") {
            req = req.header("Accept", "application/vnd.github.raw+json")
        }
        let res = req.send().await.map_err(Error::unavailable)?;
        match res.status() {
            s if s.is_success() => Ok(res),
            StatusCode::NOT_FOUND => Err(Error::NotFound),
            StatusCode::UNAUTHORIZED => Err(Error::unauthenticated("invalid GitHub token")),
            StatusCode::FORBIDDEN if res.headers().get("x-ratelimit-remaining").is_none_or(|v| v != "0") => Err(Error::PermissionDenied),
            StatusCode::CONFLICT | StatusCode::UNPROCESSABLE_ENTITY => {
                Err(Error::other("GitHub rejected change; check branch head and rules"))
            }
            s => Err(Error::unavailable(s)),
        }
    }
    async fn post(&self, path: &str, body: Value) -> Result<String> {
        let response = self.request(Method::POST, path, Some(body)).await?;
        Ok(sha(&response.json().await.map_err(Error::other)?)?.into())
    }
    async fn snapshot<'a>(&self, state: &'a mut State) -> Result<&'a Snapshot> {
        if state
            .snapshot
            .as_ref()
            .is_none_or(|s| s.checked.elapsed() >= Duration::from_secs(60))
        {
            let path = format!("commits/{}", self.settings.branch);
            let commit: Value = self.request(Method::GET, &path, None).await?.json().await.map_err(Error::other)?;
            let head = sha(&commit)?;
            if let Some(s) = state.snapshot.as_mut().filter(|s| s.head == head) {
                s.checked = Instant::now();
            } else {
                let tree = sha(&commit["commit"]["tree"])?;
                let path = format!("git/trees/{tree}?recursive=1");
                let result: Tree = self.request(Method::GET, &path, None).await?.json().await.map_err(Error::other)?;
                if result.truncated {
                    return Err(Error::other("repository exceeds the recursive tree limit"));
                }
                state.snapshot = Some(Snapshot {
                    head: head.into(),
                    tree: tree.into(),
                    checked: Instant::now(),
                    nodes: result.tree.into_iter().map(|n| (n.path.clone(), n)).collect(),
                });
            }
        }
        Ok(state.snapshot.as_ref().unwrap())
    }
    fn writable(&self) -> Result<()> {
        if self.settings.writable {
            Ok(())
        } else {
            Err(Error::PermissionDenied)
        }
    }
    // Keep the lock through the ref update. Concurrent local edits must
    // build on our last commit, not compete with it.
    async fn commit(&self, state: &mut State, edits: Vec<Value>, message: String) -> Result<()> {
        let base = state.snapshot.take().unwrap();
        let tree = self.post("git/trees", json!({"base_tree":base.tree,"tree":edits})).await?;
        let head = self
            .post("git/commits", json!({"message":message,"tree":tree,"parents":[base.head]}))
            .await?;
        let path = format!("git/refs/heads/{}", self.settings.branch);
        self.request(Method::PATCH, &path, Some(json!({"sha":head,"force":false}))).await?;
        Ok(())
    }
    async fn move_or_delete(&self, from: &str, to: Option<&str>) -> Result<()> {
        self.writable()?;
        let mut state = self.state.lock().await;
        let snapshot = self.snapshot(&mut state).await?;
        let node = snapshot.nodes.get(from).ok_or(Error::NotFound)?;
        node.metadata(true)?;
        let mut edits = vec![node.edit(from, None)];
        let mut message = format!("Delete {from}");
        if let Some(path) = to {
            if snapshot.nodes.contains_key(path) {
                return Err(Error::AlreadyExists);
            }
            edits.push(node.edit(path, Some(&node.sha)));
            message = format!("Move {from} to {path}");
        }
        self.commit(&mut state, edits, message).await?;
        let prefix = format!("{from}/");
        let old: Vec<_> = state
            .downloaded
            .keys()
            .filter(|p| *p == from || p.starts_with(&prefix))
            .cloned()
            .collect();
        for path in old {
            let value = state.downloaded.remove(&path).unwrap();
            if let Some(to) = to {
                state.downloaded.insert(format!("{to}{}", &path[from.len()..]), value);
            }
        }
        Ok(())
    }
}
impl PathBackend for Github {
    async fn stat(&self, path: &str) -> Result<Metadata> {
        if path.is_empty() {
            let mut root = Metadata::dir();
            root.read_only = !self.settings.writable;
            return Ok(root);
        }
        let mut state = self.state.lock().await;
        self.snapshot(&mut state)
            .await?
            .nodes
            .get(path)
            .ok_or(Error::NotFound)?
            .metadata(self.settings.writable)
    }
    async fn list(&self, dir: &str, _: Option<String>) -> Result<Page<DirEntry>> {
        let mut state = self.state.lock().await;
        let snapshot = self.snapshot(&mut state).await?;
        if !dir.is_empty() && !snapshot.nodes.get(dir).is_some_and(|n| n.mode == "040000") {
            return Err(Error::NotFound);
        }
        let mut items = vec![];
        for node in snapshot.nodes.values() {
            let (parent, name) = split(&node.path);
            if parent == dir {
                if let Ok(meta) = node.metadata(self.settings.writable) {
                    items.push(DirEntry::new(name, meta))
                }
            }
        }
        items.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Page::all(items))
    }
    async fn read(&self, path: &str, range: Option<Range<u64>>) -> Result<Reader> {
        let meta = self.stat(path).await?;
        if meta.is_dir() {
            return Err(Error::Unsupported);
        }
        let version = meta.version.unwrap();
        let mut cache = self.last_blob.lock().await;
        if cache.as_ref().is_none_or(|(sha, _)| sha != &version) {
            let res = self.request(Method::GET, &format!("git/blobs/{version}"), None).await?;
            let bytes = res.bytes().await.map_err(Error::unavailable)?;
            if bytes.len() as u64 != meta.size {
                return Err(Error::unavailable("wrong blob length"));
            }
            *cache = Some((version.clone(), bytes));
        }
        let bytes = &cache.as_ref().unwrap().1;
        let span = range.unwrap_or(0..meta.size);
        let end = span.end.min(meta.size);
        let data = bytes.slice(span.start.min(end) as usize..end as usize);
        drop(cache);
        self.state.lock().await.downloaded.insert(path.into(), version);
        Ok(Box::pin(std::io::Cursor::new(data)))
    }
    async fn write(&self, path: &str, content: &Content) -> Result<Metadata> {
        self.writable()?;
        if content.len() > 16 * 1024 * 1024 {
            return Err(Error::Unsupported);
        }
        let mut state = self.state.lock().await;
        let expected = state.downloaded.get(path).cloned();
        let snapshot = self.snapshot(&mut state).await?;
        let existing = snapshot.nodes.get(path);
        if expected.is_some() && expected.as_ref() != existing.map(|n| &n.sha) {
            return Err(Error::other("remote blob changed"));
        }
        let mode = match existing {
            Some(node) if matches!(node.mode.as_str(), "100644" | "100755") => &node.mode,
            Some(_) => return Err(Error::PermissionDenied),
            None => "100644",
        };
        let bytes = tokio::fs::read(content.path()).await?;
        let blob = self
            .post("git/blobs", json!({"encoding":"base64","content":STANDARD.encode(&bytes)}))
            .await?;
        let edit = json!({"path":path,"mode":mode,"type":"blob","sha":blob});
        self.commit(&mut state, vec![edit], format!("Save {path}")).await?;
        state.downloaded.insert(path.into(), blob.clone());
        Ok(Metadata::file(bytes.len() as u64).with_version(Some(blob)))
    }
    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.move_or_delete(from, Some(to)).await
    }
    async fn remove(&self, path: &str) -> Result<()> {
        self.move_or_delete(path, None).await
    }
    async fn create_dir(&self, path: &str) -> Result<Metadata> {
        self.writable()?;
        let mut state = self.state.lock().await;
        if self.snapshot(&mut state).await?.nodes.contains_key(path) {
            return Err(Error::AlreadyExists);
        }
        let edit = json!({"path":format!("{path}/.gitkeep"),"mode":"100644","type":"blob","content":""});
        self.commit(&mut state, vec![edit], format!("Create {path}")).await?;
        Ok(Metadata::dir())
    }
}
async fn connect(config: Config) -> Result<ByPath<Github>> {
    Ok(ByPath::new(Github::new(settings::load(&config)?), &config))
}
fn main() -> Result<()> {
    let config = Config::new("githubdrive", "GitHub Drive").poll_interval(Some(Duration::from_secs(90)));
    cebolla::serve_if_needed(&config, connect);
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [cmd, repo, branch, flags @ ..] = args.as_slice() {
        if cmd == "configure" {
            let writable = flags == ["--write"];
            let token = std::env::var("GITHUB_TOKEN").ok().filter(|v| !v.is_empty());
            let valid = |s: &str| {
                s.split('/')
                    .all(|p| !matches!(p, "" | "." | "..") && p.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)))
            };
            if !valid(repo) || repo.split('/').count() != 2 || !valid(branch) || (!flags.is_empty() && !writable) {
                return Err(Error::other("expected configure OWNER/REPO BRANCH [--write]"));
            }
            if writable && token.is_none() {
                return Err(Error::unauthenticated("set GITHUB_TOKEN for --write"));
            }
            return settings::save(
                &config,
                &Settings {
                    repo: repo.clone(),
                    branch: branch.clone(),
                    token,
                    writable,
                },
            );
        }
    }
    common::command(config, connect);
    Ok(())
}

#[cfg(test)]
mod tests;
