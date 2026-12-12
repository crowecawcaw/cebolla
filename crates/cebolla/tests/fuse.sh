#!/usr/bin/env bash
# Run after cargo build -p cebolla --example dirfs on a FUSE-capable host.
set -euo pipefail
HOME="$(mktemp -d)"
export HOME
export XDG_STATE_HOME="$HOME/state" XDG_CONFIG_HOME="$HOME/config"
app=target/debug/examples/dirfs
root="$XDG_STATE_HOME/cebolla/demo/files"
store="$HOME/CebollaDemo"
cleanup() {
    "$app" stop || true
    if ! mountpoint -q "$root"; then rm -rf --one-file-system "$HOME"; fi
}
trap cleanup EXIT
mkdir "$store"
echo 'hello' > "$store/remote"
"$app" start &
pid=$!
for i in {1..100}; do
    kill -0 "$pid"
    if mountpoint -q "$root" && test -f "$root/remote"; then break; fi
    sleep .1
done
mountpoint -q "$root"
python3 - "$root" "$store" <<'PY'
import errno, sys
from pathlib import Path
mount, store = map(Path, sys.argv[1:])
assert [p.name for p in mount.iterdir()] == ["remote"]
with (mount / "remote").open("r+b", buffering=0) as f:
    import os
    f.seek(2)
    assert f.read(2) == b"ll"
    f.seek(1)
    f.write(b"i")
    assert (store / "remote").read_bytes() == b"hello\n"
    os.fsync(f.fileno())
    assert (store / "remote").read_bytes() == b"hillo\n"
    f.truncate(2)
assert (store / "remote").read_bytes() == b"hi"
folder = mount / "folder"
folder.mkdir()
file = folder / "new"
file.write_bytes(b"contents")
assert (store / "folder/new").read_bytes() == b"contents"
for op, code in [(folder.rmdir, errno.ENOTEMPTY), (lambda: file.rename(mount / "remote"), errno.EEXIST)]:
    try:
        op()
        raise AssertionError("unsafe operation succeeded")
    except OSError as e:
        assert e.errno == code, e
file.rename(mount / "moved")
folder.rmdir()
assert (store / "moved").read_bytes() == b"contents"
(mount / "moved").unlink()
assert not (store / "moved").exists()
PY
"$app" stop
wait "$pid"
if mountpoint -q "$root"; then exit 1; fi
