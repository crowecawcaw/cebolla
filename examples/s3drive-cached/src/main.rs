//! Whole-object read-through cache. Writes always go straight to S3.
#[path = "../../../crates/cebolla/examples/common/mod.rs"]
mod common;
use cebolla::{
    path::{ByPath, DirEntry, PathBackend},
    Config, Content, Error, Metadata, Page, Reader, Result,
};
use s3drive::s3::S3;
use sha2::{Digest, Sha256};
use std::{future::Future, io::SeekFrom, ops::Range, path::PathBuf, time::SystemTime};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::Mutex,
};

struct Cached {
    store: S3,
    namespace: String,
    cache: Cache,
}

struct Cache {
    dir: PathBuf,
    budget: u64,
    // Bound lock memory even when millions of different keys are requested.
    fills: [Mutex<()>; 64],
    publish: Mutex<()>,
}
impl Cache {
    fn new(dir: PathBuf, budget: u64) -> Self {
        Self {
            dir,
            budget,
            fills: std::array::from_fn(|_| Mutex::new(())),
            publish: Mutex::new(()),
        }
    }

    async fn open(&self, key: &str, len: u64, download: impl Future<Output = Result<Reader>>) -> Result<fs::File> {
        let hash = Sha256::digest(key.as_bytes());
        let hex: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
        let path = self.dir.join(format!("{hex}.blob"));
        let _fill = self.fills[hash[0] as usize % self.fills.len()].lock().await;
        if let Ok(file) = fs::OpenOptions::new().read(true).write(true).open(&path).await {
            if file.metadata().await?.len() == len {
                // mtime is the last use, not the object's remote modification time.
                let file = file.into_std().await;
                let _ = file.set_modified(SystemTime::now());
                return Ok(fs::File::from_std(file));
            }
        }
        fs::create_dir_all(&self.dir).await?;
        let (tmp, name) = tempfile::NamedTempFile::new_in(&self.dir)?.into_parts();
        let mut tmp = fs::File::from_std(tmp);
        let mut reader = download.await?;
        if tokio::io::copy(&mut reader, &mut tmp).await? != len {
            return Err(Error::unavailable("incomplete cache fill"));
        }
        tmp.flush().await?;
        tmp.rewind().await?;
        let _publish = self.publish.lock().await;
        name.persist(&path).map_err(|e| e.error)?;
        self.trim(&path, len).await?;
        Ok(tmp)
    }

    async fn trim(&self, current: &std::path::Path, mut total: u64) -> Result<()> {
        let mut entries = fs::read_dir(&self.dir).await?;
        let mut older = vec![];
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if path == current || path.extension().is_none_or(|ext| ext != "blob") {
                continue;
            }
            let meta = entry.metadata().await?;
            total += meta.len();
            older.push((meta.modified()?, path, meta.len()));
        }
        older.sort_unstable();
        for (_, path, size) in older {
            if total <= self.budget {
                break;
            }
            if fs::remove_file(path).await.is_ok() {
                total -= size;
            }
        }
        Ok(())
    }
}
impl PathBackend for Cached {
    async fn read(&self, path: &str, range: Option<Range<u64>>) -> Result<Reader> {
        let meta = self.store.stat(path).await?;
        let Some(tag) = meta.version.filter(|_| meta.size > 0 && meta.size <= self.cache.budget) else {
            return self.store.read(path, range).await;
        };
        let key = serde_json::to_string(&(&self.namespace, path, &tag)).map_err(Error::other)?;
        let download = self.store.read_if_match(Some(format!("\"{tag}\"")), path, None);
        let mut file = self.cache.open(&key, meta.size, download).await?;
        let span = range.unwrap_or(0..meta.size);
        file.seek(SeekFrom::Start(span.start.min(meta.size))).await?;
        Ok(Box::pin(file.take(span.end.saturating_sub(span.start))))
    }
    async fn stat(&self, path: &str) -> Result<Metadata> {
        self.store.stat(path).await
    }
    async fn list(&self, dir: &str, cursor: Option<String>) -> Result<Page<DirEntry>> {
        self.store.list(dir, cursor).await
    }
    async fn create_dir(&self, path: &str) -> Result<Metadata> {
        self.store.create_dir(path).await
    }
    async fn write(&self, path: &str, content: &Content) -> Result<Metadata> {
        self.store.write(path, content).await
    }
    async fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.store.rename(from, to).await
    }
    async fn remove(&self, path: &str) -> Result<()> {
        self.store.remove(path).await
    }
}
async fn connect(config: Config) -> Result<ByPath<Cached>> {
    let s = s3drive::load(&config)?;
    let namespace = serde_json::to_string(&(&s.endpoint, &s.region, &s.bucket, &s.prefix)).map_err(Error::other)?;
    let cache = Cache::new(config.shared_dir()?.join("cache"), 256 * 1024 * 1024);
    Ok(ByPath::new(
        Cached {
            store: S3::new(s),
            namespace,
            cache,
        },
        &config,
    ))
}
fn main() {
    let config = Config::new("s3-cached", "Cached S3 Drive");
    cebolla::serve_if_needed(&config, connect);
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|a| a == "configure") {
        match s3drive::configure(&config, &args[2..]) {
            Ok(file) => println!("saved {}", file.display()),
            Err(e) => {
                eprintln!("{e}");
                std::process::exit(1)
            }
        }
    } else {
        common::command(config, connect)
    }
}

#[tokio::test]
async fn coalesce_invalidate_and_evict() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Cache::new(dir.path().into(), 3);
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let get = |key| {
        cache.open(key, 3, async {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(Box::pin(&b"abc"[..]) as Reader)
        })
    };
    let (a, b) = tokio::join!(get("v1"), get("v1"));
    drop((a.unwrap(), b.unwrap()));
    drop(get("v2").await.unwrap());
    drop(get("v1").await.unwrap());
    assert_eq!(calls.into_inner(), 3);
    assert!(cache.open("bad", 4, async { Ok(Box::pin(&b"x"[..]) as Reader) }).await.is_err());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[cfg(test)]
#[path = "../../s3drive/tests/support/mod.rs"]
mod support;

#[tokio::test]
async fn cached_ranges_follow_remote_overwrites() {
    use aws_sdk_s3::primitives::ByteStream;
    let (store, client) = support::bucket("cached", "").await;
    let dir = tempfile::tempdir().unwrap();
    let drive = Cached {
        store,
        namespace: "test".into(),
        cache: Cache::new(dir.path().into(), 1024),
    };
    for data in ["first", "other"] {
        client
            .put_object()
            .bucket("cached")
            .key("a")
            .body(ByteStream::from(data.as_bytes().to_vec()))
            .send()
            .await
            .unwrap();
        for range in [1..3, 0..5] {
            let mut buf = String::new();
            drive
                .read("a", Some(range.clone()))
                .await
                .unwrap()
                .read_to_string(&mut buf)
                .await
                .unwrap();
            assert_eq!(buf, &data[range.start as usize..range.end as usize]);
        }
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
}
