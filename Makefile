GO ?= go
PG_IMAGE = postgres:17.6-bookworm@sha256:f3bd19c606e442c3d7bdfa8002e03fe260a1023351e0ea4598032022b68dd6e3
.PHONY: verify-offline-candidate package-offline-candidate test-offline-candidate test-bounded-run test-install-recovery prepare fmt fmt-check build test-unit test-offline test-matrix test-corpus test-agent-comparison test-performance probe-image probe-proposal probe-capacity probe-drawdown probe-sender probe-reconciliation probe-fills probe-cancels probe-stream probe-restore probe-epochs probe-resume probe-indicators test-indicators test-job-contract test-job-lifecycle test-sandbox test-research-tools test-evidence-replay test-single-agent test-research-reports test-dual-agent test-research-approval test-research-console web-build web-check demo-console demo-research-console demo-replay check

prepare:
	npm --prefix web ci --ignore-scripts --no-audit --no-fund
	$(GO) mod download all
	docker pull $(PG_IMAGE)
	sh scripts/prepare-image.sh

fmt:
	gofmt -w cmd internal integration migrations/migrations.go web/assets.go

fmt-check:
	@files=$$(gofmt -l cmd internal integration migrations/migrations.go web/assets.go) || exit $$?; \
	if [ -n "$$files" ]; then printf '%s\n' "$$files"; exit 1; fi

web-build:
	npm --prefix web run check
	npm --prefix web run build

test-research-console: build
	sh scripts/test-offline.sh -run '^TestReplayConsoleResearch'

web-check: build
	sh scripts/test-offline.sh -run '^TestReplayConsole'

demo-replay: build
	sh scripts/test-offline.sh -run '^Test(ReplayConsoleControlledDemo|ControlledDemoA22|ControlledDemoOpeningBaseline)$$'

demo-console: build
	sh scripts/demo-console.sh

demo-research-console: build
	sh scripts/demo-console.sh --research

build: web-build
	mkdir -p bin
	$(GO) build -mod=readonly -o bin/ ./cmd/...

test-unit:
	GOPROXY=off GOTOOLCHAIN=local python3 scripts/go-tests.py ./...

verify-offline-candidate:
	python3 -I -B scripts/candidate_evidence.py

package-offline-candidate:
	python3 -I -B scripts/package-candidate.py

test-offline-candidate:
	python3 -I -B scripts/package-candidate.py --demo

test-bounded-run: build
	python3 -I -B scripts/bounded-operations.py

test-install-recovery:
	python3 -I -B scripts/install-recovery.py

test-performance: build
	sh scripts/run-performance.sh

test-agent-comparison: build
	sh scripts/run-agent-comparison.sh

test-corpus: build
	sh scripts/run-corpus.sh

test-matrix: test-offline

test-offline: build
	python3 scripts/regression-matrix.py

test-indicators:
	python3 -I -B evals/reference/indicators_v1.py --check
	python3 -I -B evals/tests/fixed_indicators_test.py

probe-indicators: build test-indicators
	sh scripts/test-offline.sh -run '^TestFixedIndicators'

test-job-contract: build
	sh scripts/test-offline.sh -run '^TestComputeContract'

test-job-lifecycle: build
	sh scripts/test-offline.sh -run '^TestComputeLifecycle'

test-sandbox: build test-indicators
	sh scripts/test-offline.sh -run '^Test(FixedIndicators|Compute(Contract|Lifecycle|Resource))'

test-research-tools: build
	sh scripts/test-offline.sh -run '^TestResearchMCP'

test-evidence-replay: build
	sh scripts/test-offline.sh -run '^TestResearchEvidence'

test-single-agent: build
	sh scripts/test-offline.sh -run '^TestSingleAgent'

test-research-reports: build
	sh scripts/test-offline.sh -run '^TestResearchReport'

test-dual-agent: build
	sh scripts/test-offline.sh -run '^TestDualAgent'

test-research-approval: build
	sh scripts/test-offline.sh -run '^TestResearchApproval'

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

check: fmt-check build test-unit test-indicators probe-proposal
	$(GO) vet -mod=readonly ./...
	python3 -I -B evals/tests/regression_matrix_test.py
	python3 -I -B evals/tests/research_corpus_test.py
	python3 -I -B evals/tests/agent_comparison_test.py
	python3 -I -B evals/tests/performance_test.py
	python3 -I -B evals/tests/bounded_operations_test.py
	python3 -I -B evals/tests/replay_env_test.py
	python3 -I -B evals/tests/review_checks_test.py ReviewChecks.test_fmt ReviewChecks.test_retention_pins
	python3 -I -B evals/tests/offline_candidate_test.py
