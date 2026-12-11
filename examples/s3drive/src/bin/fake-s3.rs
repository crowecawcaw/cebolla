//! `fake-s3 [port]`: an in-memory S3 look-alike on localhost, for trying the
//! drive without an AWS account. Everything is lost when it stops.
#[tokio::main]
async fn main() -> std::io::Result<()> {
    let port = std::env::args().nth(1).unwrap_or_else(|| "9310".into());
    let addr = s3drive::fake::serve(&format!("127.0.0.1:{port}"), 1000).await?;
    println!("fake S3 at http://{addr} (any bucket name, any credentials)");
    std::future::pending().await
}
