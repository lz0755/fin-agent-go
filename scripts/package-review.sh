#!/bin/sh
# Package the repaired checkout separately from the immutable offline-v1 kit.
set -eu
if [ "$(go env GOOS)/$(go env GOARCH)" != linux/amd64 ]; then
    echo 'review package requires Linux/amd64' >&2
    exit 1
fi
if ! git diff --exit-code --name-only HEAD --; then
    echo 'tracked files differ from the revision being packaged' >&2
    exit 1
fi
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
make build
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
name=fin-agent-go-review-linux-amd64
dest="$tmp/$name"
mkdir -p "$dest/bin" "$tmp/verify"
git archive --format=tar -o "$tmp/source.tar" HEAD
tar -xf "$tmp/source.tar" -C "$dest"
git rev-parse HEAD > "$dest/REVISION"
for app in capability compute-executor fin-agent fin-research-worker replay-demo; do
    install -m 755 "bin/$app" "$dest/bin/$app"
done
cp web/assets/console.js "$dest/web/assets/"
(cd "$dest" && sha256sum REVISION bin/* web/assets/console.js > SHA256SUMS)
tar -czf "$tmp/$name.tar.gz" -C "$tmp" "$name"
tar -xzf "$tmp/$name.tar.gz" -C "$tmp/verify"
(
    cd "$tmp/verify/$name"
    sha256sum -c SHA256SUMS
    python3 -I -B evals/tests/review_checks_test.py ReviewChecks.test_demo_supervisor
)
mv "$tmp/$name.tar.gz" bin/
(cd bin && sha256sum "$name.tar.gz" > "$name.tar.gz.sha256")
