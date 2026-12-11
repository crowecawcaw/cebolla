//! The S3 backend, through `ByPath`, against the in-memory fake.
use peppercorn::{path::ByPath, Backend, Content, Entry, Error, ItemId};
use s3drive::s3::{Settings, S3};
use tokio::io::AsyncReadExt;

async fn drive(prefix: &str) -> ByPath<S3> {
    // Two entries per page, so every listing below is paged.
    let addr = s3drive::fake::serve("127.0.0.1:0", 2).await.unwrap();
    ByPath::in_memory(S3::new(Settings {
        bucket: "test".into(),
        prefix: prefix.into(),
        region: "us-east-1".into(),
        endpoint: Some(format!("http://{addr}")),
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        session_token: None,
    }))
}

async fn upload(dir: &std::path::Path, data: &[u8]) -> Content {
    let path = dir.join(format!("upload-{}", data.len()));
    tokio::fs::write(&path, data).await.unwrap();
    Content::from_path(path).await.unwrap()
}

async fn list_all(fs: &ByPath<S3>, dir: &ItemId) -> Vec<Entry> {
    let (mut all, mut cursor) = (Vec::new(), None);
    loop {
        let page = fs.list(dir, cursor).await.unwrap();
        assert!(page.items.len() <= 2, "the fake pages at 2");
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

async fn roundtrip(prefix: &str) {
    let tmp = std::env::temp_dir().join(format!("s3drive-test-{}-{}", std::process::id(), prefix.len()));
    tokio::fs::create_dir_all(&tmp).await.unwrap();
    let fs = drive(prefix).await;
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
    roundtrip("").await;
}

#[tokio::test]
async fn under_a_prefix() {
    roundtrip("some/prefix").await;
}
