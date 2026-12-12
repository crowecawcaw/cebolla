//! The S3 backend: a [`PathBackend`], since S3 addresses objects by key.
//!
//! Directories are key prefixes. An empty directory is kept alive by a
//! zero-byte object whose key ends in `/`, the same convention the S3 console
//! uses.
//!
//! Large files move in parts, several at a time: multipart upload, multipart
//! copy (S3 has no rename), and ranged GETs for downloads. That lifts the
//! 5 GiB limit of single requests, uses more than one connection, and a
//! failed part is retried on its own.
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::{
    config::{BehaviorVersion, Credentials, Region},
    error::SdkError,
    primitives::{ByteStream, Length},
    types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier},
    Client,
};
use cebolla::{
    path::{split, DirEntry, PathBackend},
    Content, Error, Metadata, Page, Reader, Result,
};
use futures_util::{stream, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::{
    io,
    ops::Range,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
    time::UNIX_EPOCH,
};
use tokio::io::AsyncReadExt;

const MIB: u64 = 1024 * 1024;
/// S3's smallest part (except the last) and its most parts per object.
const MIN_PART: u64 = 5 * MIB;
const MAX_PARTS: u64 = 10_000;
const DEFAULT_PART: u64 = 8 * MIB;
/// Parts in flight per file. Downloads hold this many parts in memory.
const UPLOAD_PARALLEL: usize = 8;
const DOWNLOAD_PARALLEL: usize = 6;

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
    /// Entries per listing page; the service's default (1000) when unset.
    #[serde(default)]
    pub page_size: Option<i32>,
    /// Files bigger than this move in parts of this size (larger for files
    /// that would need more than 10,000). 8 MiB when unset; at least 5 MiB.
    #[serde(default)]
    pub part_size: Option<u64>,
}

pub struct S3 {
    client: Client,
    bucket: String,
    /// Empty, or ends with `/`.
    prefix: String,
    page_size: Option<i32>,
    part_size: u64,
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
            page_size: settings.page_size,
            part_size: settings.part_size.unwrap_or(DEFAULT_PART).max(MIN_PART),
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

    /// Every key under a prefix, however deep, with its size.
    async fn keys_under(&self, prefix: &str) -> Result<Vec<(String, u64)>> {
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
            let size = |o: &aws_sdk_s3::types::Object| o.size().unwrap_or(0).max(0) as u64;
            keys.extend(out.contents().iter().filter_map(|o| Some((o.key()?.to_string(), size(o)))));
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

    /// Part size for an object of `len` bytes: the configured size, or
    /// bigger if that would take more than 10,000 parts.
    fn part_for(&self, len: u64) -> u64 {
        self.part_size.max(len.div_ceil(MAX_PARTS).next_multiple_of(MIB))
    }

    /// Copy an object inside the bucket; the data never leaves S3.
    async fn copy(&self, from: &str, to: &str, size: u64) -> Result<()> {
        // The copy source is a URL path, so it has to be percent-encoded.
        let source = format!("{}/{}", self.bucket, from).bytes().map(encode_byte).collect::<String>();
        if size <= self.part_size {
            let request = self.client.copy_object().bucket(&self.bucket).copy_source(source).key(to);
            request.send().await.map_err(sdk)?;
            return Ok(());
        }
        // In parts: a single copy stops at 5 GiB, and parts go in parallel.
        let part = self.part_for(size);
        self.multipart(to, size, part, |upload_id, number, range| {
            let request = self
                .client
                .upload_part_copy()
                .bucket(&self.bucket)
                .key(to)
                .copy_source(&source)
                .copy_source_range(format!("bytes={}-{}", range.start, range.end - 1))
                .upload_id(upload_id)
                .part_number(number);
            async move {
                let out = request.send().await.map_err(sdk)?;
                Ok(out.copy_part_result().and_then(|r| r.e_tag()).map(str::to_string))
            }
        })
        .await
    }

    /// Upload a file in parts, each read from disk when it is sent, so a
    /// retry can read it again and memory use stays at a few parts.
    async fn upload(&self, key: &str, content: &Content) -> Result<()> {
        let len = content.len();
        let done = AtomicU64::new(0);
        self.multipart(key, len, self.part_for(len), |upload_id, number, range| {
            let request = self
                .client
                .upload_part()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(upload_id)
                .part_number(number)
                .content_length((range.end - range.start) as i64);
            let done = &done;
            async move {
                let body = ByteStream::read_from()
                    .path(content.path())
                    .offset(range.start)
                    .length(Length::Exact(range.end - range.start))
                    .build()
                    .await
                    .map_err(Error::other)?;
                let out = request.body(body).send().await.map_err(sdk)?;
                let total = done.fetch_add(range.end - range.start, Ordering::Relaxed) + range.end - range.start;
                content.report_progress(total);
                Ok(out.e_tag().map(str::to_string))
            }
        })
        .await
    }

    /// A multipart upload of `len` bytes into `key`: `part` sends one part
    /// (for the given upload id, numbered from 1, covering `range`) and
    /// returns its ETag. Several run
    /// at once. If any fails, the upload is aborted so no parts linger (S3
    /// bills for them).
    async fn multipart<F, Fut>(&self, key: &str, len: u64, part_size: u64, part: F) -> Result<()>
    where
        F: Fn(&str, i32, Range<u64>) -> Fut,
        Fut: std::future::Future<Output = Result<Option<String>>>,
    {
        let created = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(sdk)?;
        let upload_id = created.upload_id().ok_or_else(|| Error::other("no upload id"))?.to_string();
        let ranges = (0..len.div_ceil(part_size)).map(|i| (i as i32 + 1, i * part_size..((i + 1) * part_size).min(len)));
        let finished: Result<()> = async {
            let mut parts: Vec<CompletedPart> = stream::iter(ranges)
                .map(|(number, range)| {
                    let sent = part(&upload_id, number, range);
                    async move {
                        let etag = sent.await?;
                        Ok::<_, Error>(CompletedPart::builder().part_number(number).set_e_tag(etag).build())
                    }
                })
                .buffer_unordered(UPLOAD_PARALLEL)
                .try_collect()
                .await?;
            parts.sort_by_key(|p| p.part_number());
            self.client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(&upload_id)
                .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
                .send()
                .await
                .map_err(sdk)?;
            Ok(())
        }
        .await;
        if finished.is_err() {
            let abort = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(&upload_id);
            let _ = abort.send().await;
        }
        finished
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

impl S3 {
    /// Pin the first GET to the quoted ETag from a prior HEAD, when supplied.
    pub async fn read_if_match(&self, etag: Option<String>, path: &str, range: Option<Range<u64>>) -> Result<Reader> {
        let key = self.key(path);
        let start = range.as_ref().map_or(0, |r| r.start);
        let wanted_end = range.as_ref().map_or(u64::MAX, |r| r.end);
        if start >= wanted_end {
            return Ok(Box::pin(tokio::io::empty()));
        }
        // The first part says how big the object is, and which version.
        let part = self.part_size;
        let first_end = wanted_end.min(start.saturating_add(part));
        let request = self.client.get_object().bucket(&self.bucket).key(&key).set_if_match(etag);
        let first = match request.range(format!("bytes={}-{}", start, first_end - 1)).send().await {
            Ok(first) => first,
            // A range starting at or past the end: an empty object, or reading past the end.
            Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 416) => {
                return Ok(Box::pin(tokio::io::empty()));
            }
            Err(e) => return Err(sdk(e)),
        };
        let size = first
            .content_range()
            .and_then(|r| r.rsplit_once('/'))
            .and_then(|(_, total)| total.parse::<u64>().ok())
            .ok_or_else(|| Error::other("no Content-Range in a ranged GET"))?;
        let end = wanted_end.min(size);
        let etag = first.e_tag().map(str::to_string);
        let head = first.body.into_async_read();
        if first_end >= end {
            return Ok(Box::pin(head));
        }
        // The rest in parallel, handed on in order. Each part must come from
        // the same version as the first, or the file would be a mix of two.
        let (client, bucket) = (self.client.clone(), self.bucket.clone());
        let ranges = (first_end..end)
            .step_by(part as usize)
            .map(move |from| from..(from + part).min(end));
        let rest = stream::iter(ranges)
            .map(move |range| {
                let request = client
                    .get_object()
                    .bucket(&bucket)
                    .key(&key)
                    .range(format!("bytes={}-{}", range.start, range.end - 1))
                    .set_if_match(etag.clone());
                async move {
                    let out = request.send().await.map_err(|e| io::Error::other(sdk(e)))?;
                    let bytes = out.body.collect().await.map_err(io::Error::other)?;
                    Ok::<_, io::Error>(bytes.into_bytes())
                }
            })
            .buffered(DOWNLOAD_PARALLEL);
        Ok(Box::pin(head.chain(tokio_util::io::StreamReader::new(rest))))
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
            .set_max_keys(self.page_size)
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
        self.read_if_match(None, path, range).await
    }

    async fn create_dir(&self, path: &str) -> Result<Metadata> {
        self.put_marker(path).await?;
        Ok(Metadata::dir())
    }

    async fn write(&self, path: &str, content: &Content) -> Result<Metadata> {
        if content.len() > self.part_size {
            self.upload(&self.key(path), content).await?;
        } else {
            // One PUT. From a path, so the SDK can retry it.
            let body = ByteStream::from_path(content.path()).await.map_err(Error::other)?;
            let request = self.client.put_object().bucket(&self.bucket).key(self.key(path)).body(body);
            request.send().await.map_err(sdk)?;
            content.report_progress(content.len());
        }
        // PUT does not return the modification time; ask, so that what we
        // report now matches what a listing will say later.
        self.stat(path).await
    }

    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        // S3 cannot rename: copy, then delete.
        let mut moved = Vec::new();
        let head = self.client.head_object().bucket(&self.bucket).key(self.key(from)).send().await;
        match head.map_err(sdk) {
            Ok(head) => {
                let size = head.content_length().unwrap_or(0).max(0) as u64;
                self.copy(&self.key(from), &self.key(to), size).await?;
                moved.push(self.key(from));
            }
            Err(Error::NotFound) => {} // a directory
            Err(e) => return Err(e),
        }
        let (old, new) = (self.dir_key(from), self.dir_key(to));
        let keys = self.keys_under(&old).await?;
        let copies: Vec<(String, String, u64)> = keys
            .iter()
            .map(|(key, size)| (key.clone(), format!("{new}{}", &key[old.len()..]), *size))
            .collect();
        stream::iter(copies)
            .map(|(from, to, size)| async move { self.copy(&from, &to, size).await })
            .buffer_unordered(UPLOAD_PARALLEL)
            .try_collect::<Vec<()>>()
            .await?;
        moved.extend(keys.into_iter().map(|(k, _)| k));
        if moved.is_empty() {
            return Err(Error::NotFound);
        }
        self.delete_keys(moved).await?;
        self.put_marker(split(from).0).await
    }

    async fn remove(&self, path: &str) -> Result<()> {
        let mut keys: Vec<String> = self.keys_under(&self.dir_key(path)).await?.into_iter().map(|(k, _)| k).collect();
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
    SdkError<E, R>: HttpStatus + ProvideErrorMetadata,
{
    // Bad or expired credentials come back as 403 like any other refusal;
    // the code tells them apart. (HEAD has no body, so no code: a HEAD with
    // bad credentials reads as a refusal, and the next listing says why.)
    const SIGN_IN: [&str; 5] = [
        "InvalidAccessKeyId",
        "SignatureDoesNotMatch",
        "ExpiredToken",
        "InvalidToken",
        "TokenRefreshRequired",
    ];
    match e.http_status() {
        Some(404) => Error::NotFound,
        // If-Match failed: the object changed while we were reading it.
        Some(412) => Error::unavailable("the file changed while it was being read"),
        Some(401) => Error::unauthenticated(DisplayChain(&e)),
        Some(403) if e.code().is_some_and(|code| SIGN_IN.contains(&code)) => Error::unauthenticated(DisplayChain(&e)),
        Some(403) => Error::PermissionDenied,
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
