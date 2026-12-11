//! The S3 backend, through `ByPath`, against a local RustFS server.
//!
//! Needs the `rustfs` binary (https://github.com/rustfs/rustfs/releases):
//! on `PATH`, at `target/tools/rustfs` in this workspace, or wherever
//! `RUSTFS_BIN` points. The tests start it on a free port with a temporary
//! data directory and stop it when they finish.
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use peppercorn::{path::ByPath, Backend, Content, Entry, Error, ItemId};
use s3drive::s3::{Settings, S3};
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Mutex, OnceLock},
};
use tokio::io::AsyncReadExt;

const KEY: &str = "peppercorn-test";
const SECRET: &str = "peppercorn-test-secret";

struct Server {
    endpoint: String,
    data: PathBuf,
    child: Mutex<Child>,
}

/// One server for the whole test binary; each test uses its own bucket.
fn server() -> &'static Server {
    static SERVER: OnceLock<Server> = OnceLock::new();
    SERVER.get_or_init(|| {
        let local = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/tools/rustfs");
        let bin = std::env::var_os("RUSTFS_BIN")
            .map(PathBuf::from)
            .unwrap_or(if local.exists() { local } else { "rustfs".into() });
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let console = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let data = std::env::temp_dir().join(format!("s3drive-rustfs-{}", std::process::id()));
        std::fs::create_dir_all(&data).unwrap();
        let child = Command::new(&bin)
            .arg("server")
            .args(["--address", &format!("127.0.0.1:{port}")])
            .args(["--console-address", &format!("127.0.0.1:{console}")])
            .args(["--access-key", KEY, "--secret-key", SECRET])
            .arg(&data)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|e| panic!("could not start {}: {e}. Install rustfs or set RUSTFS_BIN.", bin.display()));
        for _ in 0..200 {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        // Statics are not dropped, so stop the server when the tests exit.
        extern "C" fn stop() {
            let server = server();
            let _ = server.child.lock().unwrap().kill();
            let _ = std::fs::remove_dir_all(&server.data);
        }
        extern "C" {
            fn atexit(f: extern "C" fn()) -> i32;
        }
        unsafe { atexit(stop) };
        Server {
            endpoint: format!("http://127.0.0.1:{port}"),
            data,
            child: Mutex::new(child),
        }
    })
}

async fn drive(bucket: &str, prefix: &str) -> ByPath<S3> {
    drive_and_client(bucket, prefix).await.0
}

/// The drive, and a plain client for poking at the bucket behind its back.
async fn drive_and_client(bucket: &str, prefix: &str) -> (ByPath<S3>, aws_sdk_s3::Client) {
    let server = server();
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(KEY, SECRET, None, None, "test"))
        .endpoint_url(&server.endpoint)
        .force_path_style(true)
        .build();
    // The server accepts connections a moment before it can serve requests.
    let client = aws_sdk_s3::Client::from_conf(config);
    let mut tries = 0;
    while let Err(e) = client.create_bucket().bucket(bucket).send().await {
        tries += 1;
        assert!(tries < 50, "could not create the test bucket: {e:?}");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let drive = ByPath::in_memory(S3::new(Settings {
        bucket: bucket.into(),
        prefix: prefix.into(),
        region: "us-east-1".into(),
        endpoint: Some(server.endpoint.clone()),
        access_key_id: KEY.into(),
        secret_access_key: SECRET.into(),
        session_token: None,
        // Two entries per page, so every listing below is paged.
        page_size: Some(2),
        // The smallest S3 allows, so a few MiB is already several parts.
        part_size: Some(5 * MIB),
    }));
    (drive, client)
}

const MIB: u64 = 1024 * 1024;

async fn upload(dir: &std::path::Path, data: &[u8]) -> Content {
    let path = dir.join(format!("upload-{}", data.len()));
    tokio::fs::write(&path, data).await.unwrap();
    Content::from_path(path).await.unwrap()
}

async fn list_all(fs: &ByPath<S3>, dir: &ItemId) -> Vec<Entry> {
    let (mut all, mut cursor) = (Vec::new(), None);
    loop {
        let page = fs.list(dir, cursor).await.unwrap();
        assert!(page.items.len() <= 2, "listings are paged at 2");
        all.extend(page.items);
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    all.sort_by(|a, b| a.name.cmp(&b.name));
    all
}

async fn contents(fs: &ByPath<S3>, id: &ItemId, range: Option<std::ops::Range<u64>>) -> Vec<u8> {
    let mut out = Vec::new();
    fs.read(id, range).await.unwrap().read_to_end(&mut out).await.unwrap();
    out
}

fn names(entries: &[Entry]) -> Vec<&str> {
    entries.iter().map(|e| e.name.as_str()).collect()
}

async fn roundtrip(bucket: &str, prefix: &str) {
    let tmp = std::env::temp_dir().join(format!("s3drive-test-{}-{}", std::process::id(), prefix.len()));
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let fs = drive(bucket, prefix).await;
    let root = ItemId::root();
    assert!(list_all(&fs, &root).await.is_empty());

    // Files and directories.
    let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let docs = fs.create_dir(&root, "docs").await.unwrap();
    assert!(docs.is_dir());
    let hello = fs
        .create_file(&root, "hello world.txt", &upload(&tmp, b"hello").await)
        .await
        .unwrap();
    assert_eq!(
        (
            hello.metadata.size,
            hello.metadata.version.is_some(),
            hello.metadata.modified.is_some()
        ),
        (5, true, true)
    );
    let data = fs.create_file(&docs.id, "data.bin", &upload(&tmp, &big).await).await.unwrap();
    for name in ["a", "b", "c"] {
        fs.create_file(&docs.id, name, &upload(&tmp, b"").await).await.unwrap();
    }
    assert!(matches!(
        fs.create_file(&root, "hello world.txt", &upload(&tmp, b"x").await).await,
        Err(Error::AlreadyExists)
    ));
    assert!(matches!(fs.create_dir(&root, "docs").await, Err(Error::AlreadyExists)));

    // Listings: paged, directories and files told apart, metadata equal to stat's.
    let listed = list_all(&fs, &root).await;
    assert_eq!(names(&listed), ["docs", "hello world.txt"]);
    assert_eq!(listed[0], docs);
    assert_eq!(listed[1], hello);
    assert_eq!(fs.stat(&hello.id).await.unwrap(), hello);
    assert_eq!(fs.stat(&docs.id).await.unwrap(), docs);
    assert_eq!(names(&list_all(&fs, &docs.id).await), ["a", "b", "c", "data.bin"]);

    // Reads: whole and ranged.
    assert_eq!(contents(&fs, &hello.id, None).await, b"hello");
    assert_eq!(contents(&fs, &data.id, None).await, big);
    assert_eq!(contents(&fs, &data.id, Some(1000..1010)).await, &big[1000..1010]);
    assert_eq!(contents(&fs, &data.id, Some(199_990..300_000)).await, &big[199_990..]);
    assert!(contents(&fs, &data.id, Some(5..5)).await.is_empty());

    // Overwrite: same id, new version.
    let rewritten = fs.write(&hello.id, &upload(&tmp, b"hello again").await).await.unwrap();
    assert_eq!((rewritten.id.clone(), rewritten.metadata.size), (hello.id.clone(), 11));
    assert_ne!(rewritten.metadata.version, hello.metadata.version);
    assert_eq!(contents(&fs, &hello.id, None).await, b"hello again");

    // Rename a file, then a directory with contents; ids hold.
    let renamed = fs.rename(&hello.id, &docs.id, "héllo & co.txt").await.unwrap();
    assert_eq!(
        (renamed.id.clone(), renamed.parent.clone(), renamed.name.as_str()),
        (hello.id.clone(), docs.id.clone(), "héllo & co.txt")
    );
    let papers = fs.rename(&docs.id, &root, "papers").await.unwrap();
    assert_eq!(papers.id, docs.id);
    assert_eq!(names(&list_all(&fs, &root).await), ["papers"]);
    assert_eq!(
        names(&list_all(&fs, &papers.id).await),
        ["a", "b", "c", "data.bin", "héllo & co.txt"]
    );
    assert_eq!(contents(&fs, &hello.id, None).await, b"hello again");
    assert_eq!(contents(&fs, &data.id, Some(0..4)).await, &big[..4]);

    // Removing the last files leaves the directory in place.
    for entry in list_all(&fs, &papers.id).await {
        fs.remove(&entry.id).await.unwrap();
    }
    assert!(matches!(fs.stat(&data.id).await, Err(Error::NotFound)));
    assert!(list_all(&fs, &papers.id).await.is_empty());
    assert_eq!(names(&list_all(&fs, &root).await), ["papers"]);

    // Removing a directory takes everything in it.
    let sub = fs.create_dir(&papers.id, "sub").await.unwrap();
    fs.create_file(&sub.id, "deep.txt", &upload(&tmp, b"deep").await).await.unwrap();
    fs.remove(&papers.id).await.unwrap();
    assert!(list_all(&fs, &root).await.is_empty());
    assert!(matches!(fs.list(&sub.id, None).await, Err(Error::NotFound)));
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}

#[tokio::test]
async fn whole_bucket() {
    roundtrip("whole-bucket", "").await;
}

#[tokio::test]
async fn under_a_prefix() {
    roundtrip("under-a-prefix", "some/prefix").await;
}

/// Files bigger than a part: multipart upload, parallel ranged reads,
/// multipart copy when renamed.
#[tokio::test]
async fn large_files_move_in_parts() {
    let tmp = std::env::temp_dir().join(format!("s3drive-test-{}-large", std::process::id()));
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let (fs, client) = drive_and_client("large-files", "").await;
    let root = ItemId::root();
    // Not a multiple of the part size, so the last part is short.
    let big: Vec<u8> = (0..(23 * MIB as usize + 12_345)).map(|i| (i * 7 % 253) as u8).collect();
    let len = big.len() as u64;

    let content = upload(&tmp, &big).await;
    let file = fs.create_file(&root, "big.bin", &content).await.unwrap();
    assert_eq!(file.metadata.size, len);
    // Multipart ETags end in -<parts>.
    assert!(
        file.metadata.version.as_deref().unwrap().ends_with("-5"),
        "{:?}",
        file.metadata.version
    );
    assert_eq!(contents(&fs, &file.id, None).await, big);

    // Ranges that start, end and span part boundaries.
    let part = 5 * MIB;
    for range in [
        0..10,
        part - 3..part + 3,
        3..3 * part + 17,
        2 * part..len,
        len - 1..len + 100,
        len..len + 5,
    ] {
        let expect = &big[range.start.min(len) as usize..range.end.min(len) as usize];
        assert_eq!(contents(&fs, &file.id, Some(range.clone())).await, expect, "range {range:?}");
    }

    // Rename copies in parts on the server, for a file and inside a directory.
    let moved = fs.rename(&file.id, &root, "moved.bin").await.unwrap();
    assert_eq!(contents(&fs, &moved.id, None).await, big);
    let dir = fs.create_dir(&root, "dir").await.unwrap();
    let inner = fs.create_file(&dir.id, "inner.bin", &upload(&tmp, &big).await).await.unwrap();
    let dir = fs.rename(&dir.id, &root, "renamed").await.unwrap();
    assert_eq!(fs.stat(&inner.id).await.unwrap().parent, dir.id);
    assert_eq!(contents(&fs, &inner.id, None).await, big);

    // Overwrite with a smaller file: back to a single PUT.
    let small = fs.write(&moved.id, &upload(&tmp, b"small now").await).await.unwrap();
    assert_eq!(small.metadata.size, 9);
    assert_eq!(contents(&fs, &moved.id, None).await, b"small now");

    // No parts left behind (S3 would bill for them).
    let uploads = client.list_multipart_uploads().bucket("large-files").send().await.unwrap();
    assert!(uploads.uploads().is_empty(), "{:?}", uploads.uploads());

    // Replaced between the first part and the rest: the read fails rather
    // than returning a mix of two versions.
    let mut reader = fs.read(&inner.id, None).await.unwrap();
    let other: Vec<u8> = big.iter().map(|b| b ^ 0xff).collect();
    client
        .put_object()
        .bucket("large-files")
        .key("renamed/inner.bin")
        .body(other.into())
        .send()
        .await
        .unwrap();
    let mut out = Vec::new();
    assert!(
        reader.read_to_end(&mut out).await.is_err(),
        "read {} bytes of a changed file",
        out.len()
    );
    let _ = tokio::fs::remove_dir_all(&tmp).await;
}
