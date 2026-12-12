# HTTP Drive

[The client](src/main.rs) implements `Backend` directly. [The server](src/server.rs)
uses SQLite for IDs, names, versions and a change log. Each upload creates
an immutable blob on disk. Renaming a folder updates one row and leaves
the IDs of all its children intact.

## Run locally

Use the same disposable `DRIVE_TOKEN` in both terminals. Set it through
your shell, for example with `export DRIVE_TOKEN=local-test-only` in Bash.
The client saves the token in plain text. See [platform setup](../../README.md#examples)
for macOS. Keep the server data outside the mounted folder.

```sh
# Terminal 1, from the workspace root
cargo run -p httpdrive -- server /tmp/cebolla-http
```

```sh
# Terminal 2
cargo run -p httpdrive -- configure http://127.0.0.1:8787
cargo run -p httpdrive -- start
# In another terminal while the client is running
cargo run -p httpdrive -- status
cargo run -p httpdrive -- stop
```

The server binds to loopback and uses a single bearer token over HTTP.
Keep it local. It buffers up to 16 MiB per file and retains old blobs and
change records indefinitely. Use a disposable data directory.

## Exercise the interface

Run `cargo test -p httpdrive` to start an isolated server on a free port and
connect two clients without mounting. One creates a file, moves it and
saves it. The other reads a range, observes the move and tries a stale
save. The server checks the version inside the same transaction as the
update. A mismatch returns HTTP 412, surfaced as `Error::Other`.

The client remembers versions in memory. `Backend::write` gets no base
version from the OS. After restart or without a prior download the client
checks against the latest stat, so it can miss earlier competing edits.
A second read can also replace the remembered version.

On macOS and Windows a server-sent event wakes `Notifier`. The engine
resumes from its saved cursor and consumes up to 100 changes per page.
Reconnects also trigger a check. Linux looks up remote data on demand.

- Stop the server, try a new read, then restart it with the same directory
  and token to exercise `Unavailable` and recovery.
- Create an empty file named `.full` in the server data directory to make
  uploads return HTTP 507 (`QuotaExceeded`). Delete it to allow saves again.
- Configure a different token to exercise `Unauthenticated`.
