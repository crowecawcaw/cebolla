# Cached S3 Drive

Use [the original S3 backend](../s3drive/src/s3.rs) for storage and put
[a cache](src/main.rs) between its ranged reads and `ByPath`. The two
apps have separate settings and mount points. Writes go directly to S3.

Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, then run from the
workspace root. See [platform setup](../../README.md#examples) for macOS.

```sh
cargo run -p s3drive-cached -- configure --bucket my-bucket --prefix demo --region us-east-1
cargo run -p s3drive-cached -- start
# From another terminal
cargo run -p s3drive-cached -- status
cargo run -p s3drive-cached -- stop
```

For RustFS add `--endpoint http://127.0.0.1:9000` to `configure`.
Use test credentials. Settings and cached data are unencrypted.

## Follow a read

1. HEAD checks the current ETag. The cache key hashes the endpoint, region,
   bucket, prefix, path and ETag. A remote overwrite selects a new entry
   even if the size stays the same. Cache hits still require connectivity.
2. A miss downloads the whole object with If-Match. A striped lock lets
   concurrent reads share one fill in the worker. Only a complete download
   gets renamed into place. The reader seeks to the requested range.
3. Hits touch the file's modification time. After publishing, the cache
   scans for the oldest entries and evicts them to target 256 MiB. Active
   transfers can temporarily use extra space. Empty objects, objects over
   budget and objects without ETags bypass the cache.

A small range can trigger a large download. This tradeoff suits repeated
reads of modest files. Stop the worker before clearing the `cache` folder
next to `settings.json`. The OS keeps its own hydrated copies separately.

Run `cargo test -p s3drive-cached` with [RustFS installed](../../README.md#examples).
The tests cover concurrent fills, eviction, incomplete downloads and ranged
reads before and after an external overwrite.
