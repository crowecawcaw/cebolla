# GitHub Drive

Browse a branch as a folder. [The backend](src/main.rs) implements
`PathBackend` because a Git blob SHA identifies content and several paths
can share it. `ByPath` handles local identity across moves.

From the workspace root, try a public repo without credentials.
See [platform setup](../../README.md#examples) for macOS.

```sh
cargo run -p githubdrive -- configure crowecawcaw/cebolla main
cargo run -p githubdrive -- start
# In another terminal
cargo run -p githubdrive -- status
cargo run -p githubdrive -- stop
```

## Try saves on a disposable branch

**Each backend mutation can publish a commit**, including temporary files,
automatic metadata files and deletes. A directory delete removes the
whole subtree, including entries the drive hides. Use a test repository
and an existing scratch branch. Stop and unregister the previous drive
before switching repositories. Keep any local files you need.

Set `GITHUB_TOKEN` to a fine-grained token scoped to that repository
with Contents read/write permission. The example stores it in plain text.
For private browsing grant read access and omit `--write`.

```sh
cargo run -p githubdrive -- configure OWNER/REPO scratch --write
cargo run -p githubdrive -- start
```

A save uploads a blob, builds a tree and creates a commit with the observed
head as parent. A rename edits both paths in one tree. The final ref
update uses `force: false` so a competing non-fast-forward update fails.
A changed blob since the last download also blocks an overwrite. This
check is per process and per path. The API supplies no editor base
version. Inspect the branch and preserve your local edits on conflict.

The tree is refreshed on demand after 60 seconds. Truncated recursive
trees are rejected. The most recent blob stays in memory for range
reads. Public requests are rate limited, so use a token for heavy browsing.
Uploads are limited to 16 MiB. New folders get a visible `.gitkeep`.
Git drops empty directories. Symlinks and submodules are hidden, and
Git LFS pointers appear as ordinary files.

Run `cargo test -p githubdrive` to exercise lazy reads, read-only mode,
executable bits, saves and branch conflicts against a local mock API.
