.DEFAULT_GOAL := help

# Serial by default, even under make -j: the gates share the Go build cache and
# are kept to two procs so they stay predictable on a shared laptop.
.NOTPARALLEL:

GOFMT   ?= gofmt
GO_ENV  := GOMAXPROCS=2
TESTP   ?= 2

# Go applies -timeout per test binary. With the two wall-clock proofs now in the
# acceptance lane, the slowest package here measured 5.4 s without -race on an
# 8-core host (pkg/binance), so 30 s is the owner's cap with ~5.5x headroom. A
# package that cannot finish in 30 s is not a unit test: shrink it or move it to
# the soak/acceptance lane, never raise this. `make lane-report` prints every
# package's elapsed against this cap so a rise is visible.
TIMEOUT ?= 30s

# Chaos soak: the pkg/*/soak_test.go files are gated by CONNECTOR_SOAK=1 and
# take a bounded wall clock by construction. Not part of make check.
SOAK_SECONDS ?= 60

BUILD_OUT ?= $(HOME)/.hermes/cache/scratch/go-exchange-connector-build

.PHONY: help fmt-check vet test test-race lane-report acceptance soak build check

help: ## Show this list of targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

fmt-check: ## Fail if any .go file is not gofmt-clean (read-only)
	@bad="$$($(GOFMT) -l .)"; \
	if [ -n "$$bad" ]; then echo "fmt-check: not gofmt-clean:"; echo "$$bad"; exit 1; fi; \
	echo "fmt-check: ok"

vet: ## go vet ./... (GOMAXPROCS=2, -p 2)
	$(GO_ENV) go vet -p 2 ./...

test: ## Default lane: uncached tests, no race, -timeout $(TIMEOUT) per package
	$(GO_ENV) go test -count=1 -p $(TESTP) -timeout $(TIMEOUT) ./...

lane-report: ## Default lane with per-package elapsed; exits non-zero if any package exceeds $(TIMEOUT)
	@$(GO_ENV) bash scripts/lane-report.sh $(TIMEOUT)

test-race: ## Race lane: uncached tests with -race (slow; run before a release)
	$(GO_ENV) go test -count=1 -race -p $(TESTP) -timeout 300s ./...

# Acceptance lane: the two wall-clock proofs (reconnect latency after a stable
# drop, subscription pacing) that the default lane deliberately does not assert.
# Local lane, NOT a CI gate and not part of `make check`: it measures the
# scheduler of whatever host runs it, and a CI runner is the noisiest host there
# is. One package at a time (-p 1) so two timing suites never share the CPU, and
# 300 s per binary: the reconnect test waits up to 40 s for its 20 samples, and
# the pacing tests pace 20 frames at 50 ms, so the per-binary timeout must clear
# those deadlines with room to spare.
acceptance: ## Acceptance lane: wall-clock reconnect + pacing proofs (local, not a CI gate)
	$(GO_ENV) go test -count=1 -p 1 -timeout 300s -tags acceptance \
		./pkg/websocket ./pkg/hyperliquid

soak: ## Chaos soak lane: bounded soak tests, CONNECTOR_SOAK_SECONDS=$(SOAK_SECONDS)
	CONNECTOR_SOAK=1 CONNECTOR_SOAK_SECONDS=$(SOAK_SECONDS) \
		$(GO_ENV) go test -count=1 -p 1 -timeout 900s \
		./pkg/websocket ./pkg/hyperliquid ./pkg/binance ./pkg/polymarket

build: ## Compile every package into a scratch dir, never the repo
	@mkdir -p "$(BUILD_OUT)"
	$(GO_ENV) go build -p 2 -o "$(BUILD_OUT)/" ./...

check: fmt-check vet test build ## fmt-check -> vet -> test -> build (serial)
