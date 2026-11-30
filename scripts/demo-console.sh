#!/bin/sh
set -eu
. ./scripts/replay-db.sh
runtime="$tmpdir/runtime"
mkdir -m 700 "$runtime"
config_file="$tmpdir/console.json"
python3 - "$config_file" "$tmpdir" <<'PY'
import json, os, pathlib, secrets, sys
path,root=map(pathlib.Path,sys.argv[1:])
cfg=json.loads(pathlib.Path('deploy/replay.json').read_text())
cfg['snapshot_dir']=str(root/'snapshots')
path.write_text(json.dumps(cfg))
for name in ('operator-token','read-token'):
    with open(root/name,'x',opener=lambda p,f: os.open(p,f,0o600)) as f:
        f.write(secrets.token_hex(32))
PY
bin/replay-demo "$config_file" "$tmpdir/venue.sock" "$runtime" &
worker=$!
server=
stop_demo() {
    if [ -n "$server" ]; then kill "$server" 2>/dev/null || true; fi
    kill "$worker" 2>/dev/null || true
    if [ -n "$server" ]; then wait "$server" 2>/dev/null || true; fi
    wait "$worker" 2>/dev/null || true
    cleanup
}
trap stop_demo EXIT
count=0
until [ -S "$tmpdir/venue.sock" ]; do
    kill -0 "$worker" || exit 1
    count=$((count+1))
    [ "$count" -lt 100 ] || exit 1
    sleep 0.1
done
FIN_API_TOKEN=$(cat "$tmpdir/read-token")
FIN_OPERATOR_TOKEN=$(cat "$tmpdir/operator-token")
export FIN_API_TOKEN FIN_OPERATOR_TOKEN
printf '操作页面 http://127.0.0.1:8080/console/\n本次演示令牌位于 %s/operator-token（仅本机用户可读）\n' "$tmpdir"
bin/fin-agent -config "$config_file" serve-operator "$tmpdir/venue.sock" "$runtime" &
server=$!
wait "$server"
