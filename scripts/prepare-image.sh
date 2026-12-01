#!/bin/sh
set -eu
python3 -m pip download --disable-pip-version-check --index-url https://pypi.org/simple \
  --only-binary=:all: --require-hashes --no-deps --python-version 3.13 --implementation cp --abi cp313 \
  --platform manylinux_2_28_x86_64 --platform manylinux2014_x86_64 \
  --dest sandbox-image/wheels -r sandbox-image/requirements.lock
mkdir -p bin
docker build --network=none --platform linux/amd64 --target capability-probe --iidfile bin/indicator.iid -t fin-agent-indicators:m0 sandbox-image
docker build --network=none --platform linux/amd64 --target fixed-indicators --iidfile bin/fixed-indicators.iid -t fin-agent-indicators:m3-t01 sandbox-image
for target in contract-isolation contract-invalid lifecycle-fixture resource-fixture; do
    docker build --network=none --platform linux/amd64 --target "$target" --iidfile "bin/$target.iid" sandbox-image
done
