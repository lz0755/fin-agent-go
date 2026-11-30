GO ?= go
PG_IMAGE = postgres:17.6-bookworm@sha256:f3bd19c606e442c3d7bdfa8002e03fe260a1023351e0ea4598032022b68dd6e3
.PHONY: prepare fmt fmt-check build test-unit test-offline probe-image probe-proposal probe-capacity probe-drawdown probe-sender probe-reconciliation probe-fills probe-cancels probe-stream probe-restore probe-epochs probe-resume check

prepare:
	$(GO) mod download all
	docker pull $(PG_IMAGE)
	sh scripts/prepare-image.sh

fmt:
	gofmt -w cmd internal integration migrations/migrations.go

fmt-check:
	@test -z "$$(gofmt -l cmd internal integration migrations/migrations.go)" || (gofmt -l cmd internal integration migrations/migrations.go && exit 1)

build:
	mkdir -p bin
	$(GO) build -mod=readonly -o bin/ ./cmd/...

test-unit:
	GOPROXY=off GOTOOLCHAIN=local python3 scripts/go-tests.py ./...

test-offline: build
	sh scripts/test-offline.sh

probe-image:
	sh scripts/probe-image.sh

probe-proposal: build
	bin/capability preview-proposal evals/fixtures/proposal-v1.json

probe-capacity:
	sh scripts/test-offline.sh -run '^TestReplayCapacity'

probe-drawdown:
	sh scripts/test-offline.sh -run '^TestReplayDrawdown'

probe-sender:
	sh scripts/test-offline.sh -run '^TestReplaySender'

probe-reconciliation: build
	sh scripts/test-offline.sh -run '^TestReplayReconciliation'

probe-fills: build
	sh scripts/test-offline.sh -run '^TestReplayFill'

probe-cancels: build
	sh scripts/test-offline.sh -run '^TestReplayCancel'

probe-stream: build
	sh scripts/test-offline.sh -run '^TestReplayStream'

probe-restore: build
	sh scripts/test-offline.sh -run '^TestReplayRestore'

probe-epochs: build
	sh scripts/test-offline.sh -run '^TestReplayEpoch'

probe-resume: build
	sh scripts/test-offline.sh -run '^TestReplayRiskResume'

check: fmt-check build test-unit probe-proposal
	$(GO) vet -mod=readonly ./...
