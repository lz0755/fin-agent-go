#!/bin/sh
set -eu
image_id=$(cat bin/indicator.iid)
case "$image_id" in sha256:*) ;; *) exit 1 ;; esac
# Supply a fixed input. The runtime consumes only the locally prepared image ID.
result=$(docker run --rm --pull=never -i --network none --user 65532:65532 \
    --read-only --cap-drop ALL --security-opt no-new-privileges \
    --memory 1g --memory-swap 1g --cpus 1 --pids-limit 64 --tmpfs /tmp:rw,noexec,nosuid,size=128m \
    "$image_id" <<'EOF'
[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20]
EOF
)
python3 - "$result" <<'PY'
import json,math,sys
r=json.loads(sys.argv[1])
assert r["rows"]==20 and r["tool_version"]=="bollinger-probe/v1"
assert math.isclose(r["mean"],10.5) and math.isclose(r["upper"],22.032562594670797,abs_tol=1e-8) and math.isclose(r["lower"],-1.0325625946707966,abs_tol=1e-8)
print(json.dumps(r))
PY
