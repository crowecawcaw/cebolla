//! A tiny in-memory S3 look-alike, for tests and for trying the drive without
//! an AWS account. It implements only what the backend uses (path-style
//! requests against a single bucket) and checks no signatures.
use std::{
    collections::{BTreeMap, HashMap},
    hash::{Hash, Hasher},
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

struct Object {
    data: Vec<u8>,
    modified: u64,
}

impl Object {
    fn etag(&self) -> String {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        self.data.hash(&mut h);
        format!("\"{:016x}\"", h.finish())
    }
}

#[derive(Default)]
struct Store {
    objects: Mutex<BTreeMap<String, Object>>,
    /// Largest page a listing returns.
    page: usize,
}

/// Serve on `addr` (port 0 picks a free one) until the process exits.
/// Returns the address actually bound.
pub async fn serve(addr: &str, page: usize) -> std::io::Result<SocketAddr> {
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    let store = Arc::new(Store {
        objects: Mutex::default(),
        page,
    });
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let store = store.clone();
            tokio::spawn(async move {
                let _ = connection(socket, store).await;
            });
        }
    });
    Ok(bound)
}

struct Request {
    method: String,
    key: String,
    query: HashMap<String, String>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

struct Response {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl Response {
    fn new(status: u16) -> Self {
        Response {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }
    fn xml(status: u16, body: String) -> Self {
        let mut r = Response::new(status);
        r.headers.push(("Content-Type", "application/xml".into()));
        r.body = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>{body}").into_bytes();
        r
    }
    fn not_found() -> Self {
        Response::xml(
            404,
            "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>".into(),
        )
    }
    fn header(mut self, name: &'static str, value: String) -> Self {
        self.headers.push((name, value));
        self
    }
}

async fn connection(socket: TcpStream, store: Arc<Store>) -> std::io::Result<()> {
    let mut socket = BufReader::new(socket);
    loop {
        let mut line = String::new();
        if socket.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let mut parts = line.split_whitespace();
        let (method, target) = (
            parts.next().unwrap_or_default().to_string(),
            parts.next().unwrap_or_default().to_string(),
        );
        let mut headers = HashMap::new();
        loop {
            let mut h = String::new();
            socket.read_line(&mut h).await?;
            let Some((name, value)) = h.trim_end().split_once(':') else { break };
            headers.insert(name.to_ascii_lowercase(), value.trim().to_string());
        }
        if headers.get("expect").is_some_and(|v| v.eq_ignore_ascii_case("100-continue")) {
            socket.get_mut().write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        }
        let mut body = vec![0; headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0)];
        socket.read_exact(&mut body).await?;
        if headers.get("x-amz-content-sha256").is_some_and(|v| v.starts_with("STREAMING")) {
            body = unchunk(&body);
        }

        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        // Path-style: /bucket/key...
        let key = decode(path.trim_start_matches('/').split_once('/').map_or("", |(_, key)| key));
        let query = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| p.split_once('=').unwrap_or((p, "")))
            .map(|(k, v)| (decode(k), decode(v)))
            .collect();
        let head = method == "HEAD";
        let response = handle(
            &store,
            Request {
                method,
                key,
                query,
                headers,
                body,
            },
        );

        let reason = if response.status < 300 { "OK" } else { "Error" };
        let mut out = format!(
            "HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\n",
            response.status,
            response.body.len()
        );
        for (name, value) in &response.headers {
            out += &format!("{name}: {value}\r\n");
        }
        out += "\r\n";
        socket.get_mut().write_all(out.as_bytes()).await?;
        if !head {
            socket.get_mut().write_all(&response.body).await?;
        }
    }
}

fn handle(store: &Store, r: Request) -> Response {
    let mut objects = store.objects.lock().unwrap();
    let now = || SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    match r.method.as_str() {
        "GET" if r.key.is_empty() => list(store, &objects, &r.query),
        "GET" | "HEAD" => {
            let Some(object) = objects.get(&r.key) else {
                return Response::not_found();
            };
            let (mut status, mut from, mut to) = (200, 0, object.data.len());
            let mut content_range = None;
            if let Some((a, b)) = r
                .headers
                .get("range")
                .and_then(|v| v.strip_prefix("bytes="))
                .and_then(|v| v.split_once('-'))
            {
                from = a.parse().unwrap_or(0).min(object.data.len());
                to = b.parse::<usize>().map_or(to, |b| b + 1).min(object.data.len()).max(from);
                status = 206;
                content_range = Some(format!("bytes {from}-{}/{}", to.saturating_sub(1), object.data.len()));
            }
            let mut response = Response::new(status)
                .header("ETag", object.etag())
                .header("Last-Modified", http_date(object.modified));
            if let Some(range) = content_range {
                response = response.header("Content-Range", range);
            }
            // For HEAD the length is sent and the body dropped by the caller.
            response.body = object.data[from..to].to_vec();
            response
        }
        "PUT" => {
            let data = match r.headers.get("x-amz-copy-source") {
                Some(source) => {
                    let source = decode(source.trim_start_matches('/'));
                    let Some(from) = source.split_once('/').and_then(|(_, key)| objects.get(key)) else {
                        return Response::not_found();
                    };
                    from.data.clone()
                }
                None => r.body,
            };
            let copied = r.headers.contains_key("x-amz-copy-source");
            let object = Object { data, modified: now() };
            let etag = object.etag();
            let modified = iso_date(object.modified);
            objects.insert(r.key, object);
            if copied {
                Response::xml(
                    200,
                    format!(
                        "<CopyObjectResult><ETag>{}</ETag><LastModified>{modified}</LastModified></CopyObjectResult>",
                        escape(&etag)
                    ),
                )
            } else {
                Response::new(200).header("ETag", etag)
            }
        }
        "DELETE" => {
            objects.remove(&r.key);
            Response::new(204)
        }
        "POST" if r.query.contains_key("delete") => {
            let body = String::from_utf8_lossy(&r.body).into_owned();
            for part in body.split("<Key>").skip(1) {
                if let Some(key) = part.split("</Key>").next() {
                    objects.remove(&unescape(key));
                }
            }
            Response::xml(
                200,
                "<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></DeleteResult>".into(),
            )
        }
        _ => Response::xml(
            400,
            "<Error><Code>NotImplemented</Code><Message>not supported by the fake</Message></Error>".into(),
        ),
    }
}

fn list(store: &Store, objects: &BTreeMap<String, Object>, query: &HashMap<String, String>) -> Response {
    let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
    let delimiter = query.get("delimiter").map(String::as_str).unwrap_or("");
    let after = query.get("continuation-token").map(String::as_str).unwrap_or("");
    let limit = query
        .get("max-keys")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000)
        .min(store.page.max(1));

    let mut xml = String::new();
    let (mut count, mut last, mut truncated) = (0, String::new(), false);
    for (key, object) in objects.range(prefix.to_string()..) {
        let Some(rest) = key.strip_prefix(prefix) else { break };
        // A common prefix stands for every key below it.
        let group = (!delimiter.is_empty())
            .then(|| rest.find(delimiter))
            .flatten()
            .map(|i| &key[..prefix.len() + i + delimiter.len()]);
        let entry = group.unwrap_or(key);
        if entry <= after || entry == last {
            continue;
        }
        if count == limit {
            truncated = true;
            break;
        }
        count += 1;
        last = entry.to_string();
        if group.is_some() {
            xml += &format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", escape(entry));
        } else {
            xml += &format!(
                "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                escape(key),
                iso_date(object.modified),
                escape(&object.etag()),
                object.data.len()
            );
        }
    }
    if truncated {
        xml += &format!("<NextContinuationToken>{}</NextContinuationToken>", escape(&last));
    }
    if !after.is_empty() {
        xml += &format!("<ContinuationToken>{}</ContinuationToken>", escape(after));
    }
    Response::xml(
        200,
        format!(
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>fake</Name><Prefix>{}</Prefix><KeyCount>{count}</KeyCount>\
             <MaxKeys>{limit}</MaxKeys><IsTruncated>{truncated}</IsTruncated>{xml}</ListBucketResult>",
            escape(prefix)
        ),
    )
}

/// Undo the `aws-chunked` framing SDKs use for streamed uploads:
/// `<hex size>[;extensions]\r\n<data>\r\n`, ending with a zero-size chunk.
fn unchunk(mut body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(eol) = body.windows(2).position(|w| w == b"\r\n") {
        let header = String::from_utf8_lossy(&body[..eol]);
        let size = usize::from_str_radix(header.split(';').next().unwrap_or("0").trim(), 16).unwrap_or(0);
        let start = eol + 2;
        if size == 0 || start + size > body.len() {
            break;
        }
        out.extend_from_slice(&body[start..start + size]);
        body = &body[(start + size + 2).min(body.len())..];
    }
    out
}

fn decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = (bytes[i] == b'%')
            .then(|| s.get(i + 1..i + 3))
            .flatten()
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match hex {
            Some(b) => {
                out.push(b);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// (year, month, day, hour, minute, second, weekday) in UTC.
fn civil(secs: u64) -> (i64, u32, u32, u64, u64, u64, usize) {
    let days = (secs / 86400) as i64;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (
        year,
        month,
        day,
        secs % 86400 / 3600,
        secs % 3600 / 60,
        secs % 60,
        ((days + 4) % 7) as usize,
    )
}

fn iso_date(secs: u64) -> String {
    let (y, mo, d, h, mi, s, _) = civil(secs);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{mi:02}:{s:02}.000Z")
}

fn http_date(secs: u64) -> String {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let (y, mo, d, h, mi, s, wd) = civil(secs);
    format!(
        "{}, {d:02} {} {y:04} {h:02}:{mi:02}:{s:02} GMT",
        DAYS[wd],
        MONTHS[(mo - 1) as usize]
    )
}
