//! The S3 backend: a [`PathBackend`], since S3 addresses objects by key.
//!
//! Directories are key prefixes. An empty directory is kept alive by a
//! zero-byte object whose key ends in `/`, the same convention the S3 console
//! uses.
use aws_sdk_s3::{
    config::{BehaviorVersion, Credentials, Region},
    error::SdkError,
    primitives::ByteStream,
    types::{Delete, ObjectIdentifier},
    Client,
};
use peppercorn::{
    path::{split, DirEntry, PathBackend},
    Content, Error, Metadata, Page, Reader, Result,
};
use serde::{Deserialize, Serialize};
use std::{ops::Range, time::Duration, time::UNIX_EPOCH};

/// Everything needed to reach the bucket. The app collects this and stores it
/// where the file-serving process can read it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Settings {
    pub bucket: String,
    /// Serve only keys under this prefix.
    #[serde(default)]
    pub prefix: String,
    pub region: String,
    /// For S3-compatible stores; also switches to path-style addressing.
    #[serde(default)]
    pub endpoint: Option<String>,
    pub access_key_id: String,
    pub secret_access_key: String,
    #[serde(default)]
    pub session_token: Option<String>,
}

pub struct S3 {
    client: Client,
    bucket: String,
    /// Empty, or ends with `/`.
    prefix: String,
}

impl S3 {
    pub fn new(settings: Settings) -> Self {
        let credentials = Credentials::new(
            settings.access_key_id,
            settings.secret_access_key,
            settings.session_token,
            None,
            "settings",
        );
        let mut config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(settings.region))
            .credentials_provider(credentials);
        if let Some(endpoint) = settings.endpoint {
            config = config.endpoint_url(endpoint).force_path_style(true);
        }
        let prefix = settings.prefix.trim_matches('/');
        S3 {
            client: Client::from_conf(config.build()),
            bucket: settings.bucket,
            prefix: if prefix.is_empty() { String::new() } else { format!("{prefix}/") },
        }
    }

    fn key(&self, path: &str) -> String {
        format!("{}{path}", self.prefix)
    }

    /// The key prefix under which a directory's contents live.
    fn dir_key(&self, path: &str) -> String {
        if path.is_empty() {
            self.prefix.clone()
        } else {
            format!("{}{path}/", self.prefix)
        }
    }

    /// Every key under a prefix, however deep.
    async fn keys_under(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut token = None;
        loop {
            let out = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                .set_continuation_token(token)
                .send()
                .await
                .map_err(sdk)?;
            keys.extend(out.contents().iter().filter_map(|o| o.key().map(str::to_string)));
            token = out.next_continuation_token().map(str::to_string);
            if token.is_none() {
                return Ok(keys);
            }
        }
    }

    /// Write a directory's marker object. Also called after taking something
    /// out of a directory: a prefix with nothing under it does not exist, and
    /// the folder would vanish with its last file.
    async fn put_marker(&self, dir: &str) -> Result<()> {
        if !dir.is_empty() {
            let request = self
                .client
                .put_object()
                .bucket(&self.bucket)
                .key(self.dir_key(dir))
                .body(ByteStream::from_static(b""));
            request.send().await.map_err(sdk)?;
        }
        Ok(())
    }

    async fn copy(&self, from: &str, to: &str) -> Result<()> {
        // The copy source is a URL path, so it has to be percent-encoded.
        let source = format!("{}/{}", self.bucket, from).bytes().map(encode_byte).collect::<String>();
        self.client
            .copy_object()
            .bucket(&self.bucket)
            .copy_source(source)
            .key(to)
            .send()
            .await
            .map_err(sdk)?;
        Ok(())
    }

    async fn delete_keys(&self, keys: Vec<String>) -> Result<()> {
        for batch in keys.chunks(1000) {
            let objects = batch
                .iter()
                .map(|k| ObjectIdentifier::builder().key(k).build().map_err(Error::other))
                .collect::<Result<Vec<_>>>()?;
            let delete = Delete::builder()
                .set_objects(Some(objects))
                .quiet(true)
                .build()
                .map_err(Error::other)?;
            let out = self
                .client
                .delete_objects()
                .bucket(&self.bucket)
                .delete(delete)
                .send()
                .await
                .map_err(sdk)?;
            // The request succeeds even when individual keys could not be deleted.
            if let Some(failed) = out.errors().first() {
                let (key, why) = (failed.key().unwrap_or("?"), failed.message().unwrap_or("delete failed"));
                return Err(match failed.code() {
                    Some("AccessDenied") => Error::PermissionDenied,
                    _ => Error::other(format!("{key}: {why}")),
                });
            }
        }
        Ok(())
    }
}

impl PathBackend for S3 {
    async fn stat(&self, path: &str) -> Result<Metadata> {
        match self.client.head_object().bucket(&self.bucket).key(self.key(path)).send().await {
            Ok(head) => Ok(file(head.content_length(), head.last_modified(), head.e_tag())),
            Err(e) => match sdk(e) {
                // Not an object; a directory if anything lives under it.
                Error::NotFound => {
                    let probe = self
                        .client
                        .list_objects_v2()
                        .bucket(&self.bucket)
                        .prefix(self.dir_key(path))
                        .max_keys(1);
                    match probe.send().await.map_err(sdk)?.key_count() {
                        Some(n) if n > 0 => Ok(Metadata::dir()),
                        _ => Err(Error::NotFound),
                    }
                }
                e => Err(e),
            },
        }
    }

    async fn list(&self, dir: &str, cursor: Option<String>) -> Result<Page<DirEntry>> {
        let prefix = self.dir_key(dir);
        let continuing = cursor.is_some();
        let request = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(&prefix)
            .delimiter("/")
            .set_continuation_token(cursor);
        let out = request.send().await.map_err(sdk)?;
        let name = |key: Option<&str>| Some(key?.strip_prefix(&prefix)?.trim_end_matches('/').to_string()).filter(|n| !n.is_empty());
        let mut items = Vec::new();
        for sub in out.common_prefixes() {
            if let Some(name) = name(sub.prefix()) {
                items.push(DirEntry::new(name, Metadata::dir()));
            }
        }
        for object in out.contents() {
            // Skips the directory's own marker object, whose name is empty.
            if let Some(name) = name(object.key()).filter(|_| !object.key().unwrap_or_default().ends_with('/')) {
                items.push(DirEntry::new(name, file(object.size(), object.last_modified(), object.e_tag())));
            }
        }
        if !dir.is_empty() && !continuing && out.key_count().unwrap_or(0) == 0 {
            return Err(Error::NotFound); // no marker, no children: the directory is gone
        }
        Ok(Page {
            items,
            next: out.next_continuation_token().map(str::to_string),
        })
    }

    async fn read(&self, path: &str, range: Option<Range<u64>>) -> Result<Reader> {
        let mut request = self.client.get_object().bucket(&self.bucket).key(self.key(path));
        if let Some(range) = range {
            if range.is_empty() {
                return Ok(Box::pin(tokio::io::empty()));
            }
            request = request.range(format!("bytes={}-{}", range.start, range.end - 1));
        }
        Ok(Box::pin(request.send().await.map_err(sdk)?.body.into_async_read()))
    }

    async fn create_dir(&self, path: &str) -> Result<Metadata> {
        self.put_marker(path).await?;
        Ok(Metadata::dir())
    }

    async fn write(&self, path: &str, content: &Content) -> Result<Metadata> {
        // One PUT, so up to 5 GiB. From a path, so the SDK can retry.
        let body = ByteStream::from_path(content.path()).await.map_err(Error::other)?;
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(path))
            .body(body)
            .send()
            .await
            .map_err(sdk)?;
        // PUT does not return the modification time; ask, so that what we
        // report now matches what a listing will say later.
        self.stat(path).await
    }

    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        // S3 cannot rename: copy, then delete.
        let mut moved = Vec::new();
        match self.copy(&self.key(from), &self.key(to)).await {
            Ok(()) => moved.push(self.key(from)),
            Err(Error::NotFound) => {} // a directory
            Err(e) => return Err(e),
        }
        let (old, new) = (self.dir_key(from), self.dir_key(to));
        for key in self.keys_under(&old).await? {
            self.copy(&key, &format!("{new}{}", &key[old.len()..])).await?;
            moved.push(key);
        }
        if moved.is_empty() {
            return Err(Error::NotFound);
        }
        self.delete_keys(moved).await?;
        self.put_marker(split(from).0).await
    }

    async fn remove(&self, path: &str) -> Result<()> {
        let mut keys = self.keys_under(&self.dir_key(path)).await?;
        keys.push(self.key(path));
        self.delete_keys(keys).await?;
        self.put_marker(split(path).0).await
    }
}

fn file(size: Option<i64>, modified: Option<&aws_sdk_s3::primitives::DateTime>, etag: Option<&str>) -> Metadata {
    // Whole seconds: HEAD reports seconds while some stores list milliseconds,
    // and the two must agree or every file would look modified.
    let modified = modified
        .and_then(|t| u64::try_from(t.secs()).ok())
        .map(|s| UNIX_EPOCH + Duration::from_secs(s));
    Metadata::file(size.unwrap_or(0).max(0) as u64)
        .with_modified(modified)
        .with_version(etag.map(|e| e.trim_matches('"').to_string()))
}

fn encode_byte(b: u8) -> String {
    match b {
        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => (b as char).to_string(),
        _ => format!("%{b:02X}"),
    }
}

/// Translate an SDK failure into what the OS should do about it.
fn sdk<E: std::error::Error + Send + Sync + 'static, R: std::fmt::Debug + Send + Sync + 'static>(e: SdkError<E, R>) -> Error
where
    SdkError<E, R>: HttpStatus,
{
    match e.http_status() {
        Some(404) => Error::NotFound,
        Some(401 | 403) => Error::PermissionDenied,
        Some(429 | 500..=599) => Error::unavailable(DisplayChain(&e)),
        Some(_) => Error::other(DisplayChain(&e).to_string()),
        // No response at all: offline, DNS, timeout...
        None => Error::unavailable(DisplayChain(&e)),
    }
}

trait HttpStatus {
    fn http_status(&self) -> Option<u16>;
}

impl<E> HttpStatus for SdkError<E, aws_sdk_s3::config::http::HttpResponse> {
    fn http_status(&self) -> Option<u16> {
        self.raw_response().map(|r| r.status().as_u16())
    }
}

/// An error with its causes, which is where the SDK puts the useful part.
struct DisplayChain<'a>(&'a dyn std::error::Error);

impl std::fmt::Display for DisplayChain<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)?;
        let mut source = self.0.source();
        while let Some(cause) = source {
            write!(f, ": {cause}")?;
            source = cause.source();
        }
        Ok(())
    }
}
