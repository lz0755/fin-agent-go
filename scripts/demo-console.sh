#!/bin/sh
set -eu
case "$#:${1-}" in 0:|1:--research) ;; *) exit 2 ;; esac
. ./scripts/replay-db.sh
runtime="$tmpdir/runtime"
mkdir -m 700 "$runtime"
config_file="$tmpdir/console.json"
python3 - "$config_file" "$tmpdir" <<'PY'
import json, os, pathlib, secrets, sys
path,root=map(pathlib.Path,sys.argv[1:])
cfg=json.loads(pathlib.Path('deploy/replay.json').read_text())
cfg['snapshot_dir']=str(root/'snapshots')
cfg['listen']=os.environ.get('FIN_DEMO_LISTEN') or cfg['listen']
path.write_text(json.dumps(cfg))
for name in ('operator-token','read-token'):
    with open(root/name,'x',opener=lambda p,f: os.open(p,f,0o600)) as f:
        f.write(secrets.token_hex(32))
PY
bin/replay-demo "$config_file" "$tmpdir/venue.sock" "$runtime" "$@" &
worker=$!
server=
compute=
stop_demo() {
    if [ -n "$server" ]; then kill "$server" 2>/dev/null || true; fi
    if [ -n "$compute" ]; then kill "$compute" 2>/dev/null || true; wait "$compute" 2>/dev/null || true; fi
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
if [ "${1-}" = --research ]; then
    mkdir -m 700 "$tmpdir/compute"
    bin/compute-executor -config "$config_file" -runtime-dir "$tmpdir/compute" &
    compute=$!
    count=0
    until [ -S "$tmpdir/compute/executor.sock" ]; do
        kill -0 "$compute" || exit 1
        count=$((count+1))
        [ "$count" -lt 100 ] || exit 1
        sleep 0.1
    done
    for sample in disagreement approval; do
        python3 - "$sample" "$tmpdir/bindings.json" <<'PY'
import json, pathlib, sys
scope = json.loads(pathlib.Path('deploy/research-replay.json').read_text())
scope['run_id'] = 'console-' + sys.argv[1]
pathlib.Path(sys.argv[2]).write_text(json.dumps(scope))
PY
        bin/fin-agent -config "$config_file" run-dual-research "$tmpdir/bindings.json" deploy/research-budget.json "evals/fixtures/dual-agent-$sample-v1.json" "$tmpdir/compute/executor.sock" > "$tmpdir/$sample-result.json"
    done
fi
FIN_API_TOKEN=$(cat "$tmpdir/read-token")
FIN_OPERATOR_TOKEN=$(cat "$tmpdir/operator-token")
export FIN_API_TOKEN FIN_OPERATOR_TOKEN
printf '操作页面 http://%s/console/\n本次演示令牌位于 %s/operator-token（仅本机用户可读）\n' "${FIN_DEMO_LISTEN:-127.0.0.1:8080}" "$tmpdir"
bin/fin-agent -config "$config_file" serve-operator "$tmpdir/venue.sock" "$runtime" &
server=$!
while kill -0 "$server" 2>/dev/null; do
    for child in "$worker" "$compute"; do
        if [ -n "$child" ] && ! kill -0 "$child" 2>/dev/null; then
            code=0
            wait "$child" || code=$?
            echo '演示发送器或计算进程已停止，正在关闭操作台。' >&2
            [ "$code" -ne 0 ] || code=1
            exit "$code"
        fi
    done
    sleep 0.2
done
wait "$server"
