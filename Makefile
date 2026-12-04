.DEFAULT_GOAL := help

# Serial by default, even under make -j: the gates share the Go build cache and
# are kept to two procs so they stay predictable on a shared laptop.
.NOTPARALLEL:

GOFMT   ?= gofmt
GO_ENV  := GOMAXPROCS=2
TESTP   ?= 2

# Go applies -timeout per test binary. The slowest package here measured 7.5 s
# without -race on an 8-core host (pkg/hyperliquid), so 30 s is the owner's cap
# with ~4x headroom. A package that cannot finish in 30 s is not a unit test:
# shrink it or move it to the soak/acceptance lane, never raise this.
TIMEOUT ?= 30s

# Chaos soak: the pkg/*/soak_test.go files are gated by CONNECTOR_SOAK=1 and
# take a bounded wall clock by construction. Not part of make check.
SOAK_SECONDS ?= 60

BUILD_OUT ?= $(HOME)/.hermes/cache/scratch/go-exchange-connector-build

.PHONY: help fmt-check vet test test-race soak build check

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

test-race: ## Race lane: uncached tests with -race (slow; run before a release)
	$(GO_ENV) go test -count=1 -race -p $(TESTP) -timeout 300s ./...

soak: ## Chaos soak lane: bounded soak tests, CONNECTOR_SOAK_SECONDS=$(SOAK_SECONDS)
	CONNECTOR_SOAK=1 CONNECTOR_SOAK_SECONDS=$(SOAK_SECONDS) \
		$(GO_ENV) go test -count=1 -p 1 -timeout 900s \
		./pkg/websocket ./pkg/hyperliquid ./pkg/binance ./pkg/polymarket

build: ## Compile every package into a scratch dir, never the repo
	@mkdir -p "$(BUILD_OUT)"
	$(GO_ENV) go build -p 2 -o "$(BUILD_OUT)/" ./...

check: fmt-check vet test build ## fmt-check -> vet -> test -> build (serial)
