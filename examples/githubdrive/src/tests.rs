use super::*;
use axum::{
    routing::{get, patch, post},
    Json, Router,
};
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn browse_save_and_race() {
    let app = Router::new()
        .route(
            "/commits/demo",
            get(|| async { Json(json!({"sha":"head","commit":{"tree":{"sha":"root"}}})) }),
        )
        .route(
            "/git/trees/root",
            get(|| async {
                Json(json!({"truncated":false,"tree":[
                    {"path":"src","mode":"040000","sha":"sub"},
                    {"path":"src/run","mode":"100755","size":4,"sha":"blob"},
                    {"path":"link","mode":"120000","sha":"link"}
                ]}))
            }),
        )
        .route("/git/blobs/blob", get(|| async { "abcd" }))
        .route(
            "/git/blobs",
            post(|Json(v): Json<Value>| async move {
                assert_eq!(v["content"], "YWJj");
                Json(json!({"sha":"updated"}))
            }),
        )
        .route(
            "/git/trees",
            post(|Json(v): Json<Value>| async move {
                assert_eq!(v["base_tree"], "root");
                let edits = &v["tree"];
                assert_eq!(edits[0]["mode"], "100755");
                assert_eq!(edits[0]["path"], "src/run");
                if edits[0]["sha"].is_null() {
                    assert_eq!(edits[1]["path"], "other");
                    assert_eq!(edits[1]["sha"], "blob");
                    return Json(json!({"sha":"moved"}));
                }
                assert_eq!(edits[0]["sha"], "updated");
                Json(json!({"sha":"saved"}))
            }),
        )
        .route(
            "/git/commits",
            post(|Json(v): Json<Value>| async move {
                assert_eq!(v["parents"], json!(["head"]));
                Json(json!({"sha":format!("commit-{}",v["tree"].as_str().unwrap())}))
            }),
        )
        .route(
            "/git/refs/heads/demo",
            patch(|Json(v): Json<Value>| async move {
                assert_eq!(v["force"], false);
                if v["sha"] == "commit-moved" {
                    return StatusCode::CONFLICT;
                }
                assert_eq!(v["sha"], "commit-saved");
                StatusCode::OK
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut drive = Github::new(Settings {
        repo: "owner/repo".into(),
        branch: "demo".into(),
        token: None,
        writable: false,
    });
    drive.api = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let root = drive.list("", None).await.unwrap();
    assert_eq!(root.items.len(), 1);
    assert!(root.items[0].metadata.read_only);
    assert!(matches!(drive.remove("src").await, Err(Error::PermissionDenied)));
    let mut buf = String::new();
    drive
        .read("src/run", Some(1..3))
        .await
        .unwrap()
        .read_to_string(&mut buf)
        .await
        .unwrap();
    assert_eq!(buf, "bc");
    drive.settings.writable = true;
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), "abc").unwrap();
    let content = Content::from_path(tmp.path()).await.unwrap();
    let meta = drive.write("src/run", &content).await.unwrap();
    assert_eq!(meta.version.as_deref(), Some("updated"));
    // The fixture still serves the previous blob after the save.
    assert!(matches!(drive.write("src/run", &content).await, Err(Error::Other(_))));
    assert!(matches!(drive.rename("src/run", "other").await, Err(Error::Other(_))));
    task.abort();
}
