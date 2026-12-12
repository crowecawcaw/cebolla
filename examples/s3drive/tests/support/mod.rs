use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};

use s3drive::s3::{Settings, S3};
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Mutex, OnceLock},
};

const KEY: &str = "cebolla-test";
const SECRET: &str = "cebolla-test-secret";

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

pub async fn bucket(bucket: &str, prefix: &str) -> (S3, aws_sdk_s3::Client) {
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
    let drive = S3::new(Settings {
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
    });
    (drive, client)
}

pub const MIB: u64 = 1024 * 1024;
