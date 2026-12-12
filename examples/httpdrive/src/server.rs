//! Loopback demo. Each mutation and its change records share a transaction.
//! Blob names are generated here, never taken from a client's path.
use super::{Download, Op, Upload};
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::StatusCode as Code,
    middleware::{self, Next},
    response::{sse::Event, Sse},
    routing::{get, post},
    Json, Router,
};
use cebolla::{Change, Entry, ItemId, Metadata};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::{
    convert::Infallible,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;
use tokio_stream::{wrappers::BroadcastStream, StreamExt};

pub const LIMIT: usize = 16 * 1024 * 1024;
type Result<T> = std::result::Result<T, Code>;
struct Store {
    db: Mutex<Connection>,
    dir: PathBuf,
    events: broadcast::Sender<()>,
}
type Shared = Arc<Store>;
fn internal(error: impl std::fmt::Display) -> Code {
    eprintln!("{error}");
    Code::INTERNAL_SERVER_ERROR
}

pub async fn run(dir: &str, token: String) -> cebolla::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8787").await?;
    axum::serve(listener, app(Path::new(dir), token)?).await?;
    Ok(())
}
fn app(dir: &Path, token: String) -> cebolla::Result<Router> {
    std::fs::create_dir_all(dir)?;
    let db = Connection::open(dir.join("drive.sqlite")).map_err(cebolla::Error::other)?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS items(
        id TEXT PRIMARY KEY, parent TEXT, name TEXT, version TEXT, size INTEGER,
        UNIQUE(parent,name));
        CREATE TABLE IF NOT EXISTS log(seq INTEGER PRIMARY KEY, change TEXT);
        CREATE TABLE IF NOT EXISTS feed(id TEXT PRIMARY KEY);
        INSERT INTO feed SELECT hex(randomblob(16)) WHERE NOT EXISTS(SELECT 1 FROM feed);",
    )
    .map_err(cebolla::Error::other)?;
    let state = Arc::new(Store {
        db: Mutex::new(db),
        dir: dir.into(),
        events: broadcast::channel(16).0,
    });
    let auth = format!("Bearer {token}");
    Ok(Router::new()
        .route("/metadata", post(metadata))
        .route("/upload", post(upload))
        .route("/download", post(download))
        .route("/events", get(events))
        .layer(DefaultBodyLimit::max(LIMIT))
        .layer(middleware::from_fn(move |req: Request, next: Next| {
            let valid = req.headers().get("authorization").is_some_and(|v| v.as_bytes() == auth.as_bytes());
            async move {
                if valid {
                    Ok(next.run(req).await)
                } else {
                    Err(Code::UNAUTHORIZED)
                }
            }
        }))
        .with_state(state))
}
async fn events(State(s): State<Shared>) -> impl axum::response::IntoResponse {
    Sse::new(BroadcastStream::new(s.events.subscribe()).map(|_| Ok::<_, Infallible>(Event::default().data("changed"))))
}
async fn transaction<T: Send + 'static>(s: Shared, work: impl FnOnce(&Connection, &Path) -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(move || {
        let mut db = s.db.lock().map_err(internal)?;
        let tx = db.transaction().map_err(internal)?;
        let count = tx.total_changes();
        let result = work(&tx, &s.dir)?;
        let changed = tx.total_changes() != count;
        tx.commit().map_err(internal)?;
        if changed {
            let _ = s.events.send(());
        }
        Ok(result)
    })
    .await
    .map_err(internal)?
}
fn row(r: &rusqlite::Row) -> rusqlite::Result<Entry> {
    let version: Option<String> = r.get(3)?;
    let meta = if version.is_some() {
        Metadata::file(r.get(4)?).with_version(version)
    } else {
        Metadata::dir()
    };
    let parent: String = r.get(1)?;
    Ok(Entry::new(
        ItemId::new(r.get::<_, String>(0)?),
        if parent.is_empty() { ItemId::root() } else { ItemId::new(parent) },
        r.get::<_, String>(2)?,
        meta,
    ))
}
fn stat(db: &Connection, id: &ItemId) -> Result<Entry> {
    if id.is_root() {
        return Ok(Entry::new(id.clone(), id.clone(), "", Metadata::dir()));
    }
    db.query_row("SELECT * FROM items WHERE id=?", [id.as_str()], row)
        .optional()
        .map_err(internal)?
        .ok_or(Code::NOT_FOUND)
}
fn children(db: &Connection, id: &ItemId) -> Result<Vec<Entry>> {
    if !stat(db, id)?.is_dir() {
        return Err(Code::BAD_REQUEST);
    }
    let mut stmt = db.prepare("SELECT * FROM items WHERE parent=? ORDER BY name").map_err(internal)?;
    let rows = stmt.query_map([id.as_str()], row).map_err(internal)?;
    rows.collect::<rusqlite::Result<_>>().map_err(internal)
}
fn log(db: &Connection, change: Change) -> Result<()> {
    db.execute("INSERT INTO log(change) VALUES (?)", [json!(change).to_string()])
        .map_err(internal)?;
    Ok(())
}
fn put(db: &Connection, entry: Entry) -> Result<Value> {
    if entry.id.is_root() || matches!(entry.name.as_str(), "" | "." | "..") || entry.name.contains(['/', '\\', '\0']) {
        return Err(Code::BAD_REQUEST);
    }
    let mut parent = stat(db, &entry.parent)?;
    if !parent.is_dir() {
        return Err(Code::BAD_REQUEST);
    }
    while !parent.id.is_root() {
        if parent.id == entry.id {
            return Err(Code::BAD_REQUEST);
        }
        parent = stat(db, &parent.parent)?;
    }
    let n = db
        .execute(
            "INSERT OR IGNORE INTO items VALUES (?,?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET parent=excluded.parent,name=excluded.name,version=excluded.version,size=excluded.size",
            params![
                entry.id.as_str(),
                entry.parent.as_str(),
                entry.name,
                entry.metadata.version,
                entry.metadata.size
            ],
        )
        .map_err(|e| {
            if e.sqlite_error_code() == Some(rusqlite::ErrorCode::ConstraintViolation) {
                Code::CONFLICT
            } else {
                internal(e)
            }
        })?;
    if n == 0 {
        return Err(Code::CONFLICT);
    }
    log(db, Change::Updated(entry.clone()))?;
    Ok(json!(entry))
}
fn new_id(db: &Connection) -> Result<ItemId> {
    db.query_row("SELECT hex(randomblob(16))", [], |r| r.get::<_, String>(0))
        .map(ItemId::new)
        .map_err(internal)
}
fn remove(db: &Connection, id: ItemId) -> Result<()> {
    if id.is_root() {
        return Err(Code::FORBIDDEN);
    }
    if stat(db, &id)?.is_dir() {
        for child in children(db, &id)? {
            remove(db, child.id)?;
        }
    }
    db.execute("DELETE FROM items WHERE id=?", [id.as_str()]).map_err(internal)?;
    log(db, Change::Deleted(id))
}
fn changes(db: &Connection, cursor: Option<String>) -> Result<Value> {
    let now: i64 = db
        .query_row("SELECT coalesce(max(seq),0) FROM log", [], |r| r.get(0))
        .map_err(internal)?;
    // A recreated store must not accept a cursor from the previous database.
    let feed: String = db.query_row("SELECT id FROM feed", [], |r| r.get(0)).map_err(internal)?;
    let mut pos = match cursor {
        None => now,
        Some(token) => token
            .split_once(':')
            .filter(|(id, _)| *id == feed)
            .and_then(|(_, position)| position.parse().ok())
            .filter(|n| (0..=now).contains(n))
            .ok_or(Code::GONE)?,
    };
    let mut stmt = db
        .prepare("SELECT seq,change FROM log WHERE seq>? ORDER BY seq LIMIT 100")
        .map_err(internal)?;
    let mut rows = stmt.query([pos]).map_err(internal)?;
    let mut out = Vec::<Change>::new();
    while let Some(r) = rows.next().map_err(internal)? {
        pos = r.get(0).map_err(internal)?;
        out.push(serde_json::from_str(&r.get::<_, String>(1).map_err(internal)?).map_err(internal)?);
    }
    Ok(json!((out, format!("{feed}:{pos}"), pos < now)))
}
async fn metadata(State(s): State<Shared>, Json(op): Json<Op>) -> Result<Json<Value>> {
    transaction(s, move |db, _| match op {
        Op::Stat(id) => Ok(json!(stat(db, &id)?)),
        Op::List(id) => Ok(json!(children(db, &id)?)),
        Op::Changes(cursor) => changes(db, cursor),
        Op::Mkdir(parent, name) => put(db, Entry::new(new_id(db)?, parent, name, Metadata::dir())),
        Op::Rename(id, parent, name) => put(db, Entry::new(id.clone(), parent, name, stat(db, &id)?.metadata)),
        Op::Remove(id) => {
            remove(db, id)?;
            Ok(Value::Null)
        }
    })
    .await
    .map(Json)
}
async fn upload(State(s): State<Shared>, Query(args): Query<Upload>, bytes: Bytes) -> Result<Json<Value>> {
    transaction(s, move |db, dir| {
        if dir.join(".full").exists() {
            return Err(Code::INSUFFICIENT_STORAGE);
        }
        let mut item = if let Some(id) = args.id {
            let old = stat(db, &id)?;
            if old.is_dir() || old.metadata.version != args.version {
                return Err(Code::PRECONDITION_FAILED);
            }
            old
        } else {
            Entry::new(
                new_id(db)?,
                args.parent.ok_or(Code::BAD_REQUEST)?,
                args.name.ok_or(Code::BAD_REQUEST)?,
                Metadata::file(0),
            )
        };
        let version = new_id(db)?.to_string();
        item.metadata = Metadata::file(bytes.len() as u64).with_version(Some(version.clone()));
        let result = put(db, item)?;
        let mut file = std::fs::File::create_new(dir.join(version)).map_err(internal)?;
        file.write_all(&bytes).and_then(|_| file.sync_all()).map_err(internal)?;
        Ok(Json(result))
    })
    .await
}
async fn download(State(s): State<Shared>, Query(args): Query<Download>) -> Result<Vec<u8>> {
    transaction(s, move |db, dir| {
        let item = stat(db, &args.id)?;
        let version = item.metadata.version.ok_or(Code::BAD_REQUEST)?;
        if version != args.version {
            return Err(Code::PRECONDITION_FAILED);
        }
        let mut file = std::fs::File::open(dir.join(version)).map_err(internal)?;
        file.seek(SeekFrom::Start(args.start.min(item.metadata.size))).map_err(internal)?;
        let mut bytes = vec![];
        file.take(args.end.saturating_sub(args.start))
            .read_to_end(&mut bytes)
            .map_err(internal)?;
        Ok(bytes)
    })
    .await
}

#[tokio::test]
async fn two_clients() {
    use super::{Drive, Settings};
    use cebolla::{Backend, Content, Error};
    use tokio::io::AsyncReadExt;
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = app(dir.path(), "secret".into()).unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = |token: &str| {
        Drive::new(Settings {
            url: url.clone(),
            token: token.into(),
        })
    };
    let (a, b) = (client("secret"), client("secret"));
    let root = ItemId::root();
    assert!(matches!(client("wrong").stat(&root).await, Err(Error::Unauthenticated(_))));
    let initial = b.changes(None).await.unwrap();
    assert!(initial.changes.is_empty());
    assert!(matches!(b.changes(Some("old:1".into())).await, Err(Error::CursorExpired)));
    let path = dir.path().join("local");
    std::fs::write(&path, "example").unwrap();
    let data = Content::from_path(&path).await.unwrap();
    let mut events = b.http.get(format!("{url}/events")).bearer_auth("secret").send().await.unwrap();
    let folder = a.create_dir(&root, "folder").await.unwrap();
    let event = tokio::time::timeout(std::time::Duration::from_secs(3), events.chunk())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&event).contains("changed"));
    let full = dir.path().join(".full");
    std::fs::write(&full, "").unwrap();
    assert!(matches!(a.create_file(&root, "a", &data).await, Err(Error::QuotaExceeded)));
    std::fs::remove_file(full).unwrap();
    let file = a.create_file(&root, "a", &data).await.unwrap();
    assert!(matches!(a.create_file(&root, "a", &data).await, Err(Error::AlreadyExists)));
    let mut buf = String::new();
    b.read(&file.id, Some(1..4)).await.unwrap().read_to_string(&mut buf).await.unwrap();
    assert_eq!(buf, "xam");
    let moved = a.rename(&file.id, &folder.id, "b").await.unwrap();
    assert_eq!(moved.id, file.id);
    assert_eq!(b.list(&folder.id, None).await.unwrap().items, std::slice::from_ref(&moved));
    let changes = b.changes(Some(initial.cursor)).await.unwrap();
    assert_eq!(changes.changes.last(), Some(&Change::Updated(moved)));
    a.write(&file.id, &data).await.unwrap();
    assert!(matches!(b.write(&file.id, &data).await, Err(Error::Other(_))));
    a.remove(&folder.id).await.unwrap();
    assert!(matches!(b.stat(&file.id).await, Err(Error::NotFound)));
    assert_eq!(
        b.changes(Some(changes.cursor)).await.unwrap().changes.last(),
        Some(&Change::Deleted(folder.id))
    );
    task.abort();
    let _ = task.await;
    drop(events);
    assert!(matches!(client("secret").stat(&root).await, Err(Error::Unavailable(_))));
}

#[test]
fn resume_change_pages_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("drive.sqlite");
    drop(app(dir.path(), "test".into()).unwrap());
    let db = Connection::open(&path).unwrap();
    let cursor = changes(&db, None).unwrap()[1].as_str().unwrap().to_owned();
    for n in 0..101 {
        log(&db, Change::Deleted(ItemId::new(n.to_string()))).unwrap();
    }
    let page = changes(&db, Some(cursor)).unwrap();
    assert_eq!(page[0].as_array().unwrap().len(), 100);
    assert_eq!(page[2], true);
    drop(db);
    let db = Connection::open(path).unwrap();
    let last = changes(&db, Some(page[1].as_str().unwrap().into())).unwrap();
    assert_eq!(last[0], json!([Change::Deleted(ItemId::new("100"))]));
    assert_eq!(last[2], false);
}
