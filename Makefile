# netbox-turbobulk-go — developer entry points.
#
# The repository holds three Go modules: the dependency-free client at the
# root, the optional Parquet helpers in ./parquet, and the end-to-end suite in
# ./e2e. Targets below fan out over all of them.

MODULES := . ./parquet ./e2e ./examples
GO      ?= go

.PHONY: all test test-race vet lint fmt fmt-check tidy tidy-check deps-check e2e e2e-require examples clean help

all: fmt-check vet lint test ## Format check, vet, lint and test everything

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

test: ## Unit tests for the client and parquet modules
	$(GO) test -count=1 ./...
	cd parquet && $(GO) test -count=1 ./...

test-race: ## Unit tests under the race detector
	$(GO) test -count=1 -race ./...
	cd parquet && $(GO) test -count=1 -race ./...

vet: ## go vet every module (the e2e suite with its build tag)
	$(GO) vet ./...
	cd parquet && $(GO) vet ./...
	cd e2e && $(GO) vet -tags e2e ./...
	cd examples && $(GO) vet ./...

lint: ## golangci-lint every module
	golangci-lint run ./...
	cd parquet && golangci-lint run ./...
	cd e2e && golangci-lint run --build-tags e2e ./...
	cd examples && golangci-lint run ./...

fmt: ## gofumpt all Go sources
	gofumpt -w .

fmt-check: ## Fail if any file is not gofumpt-formatted
	@out=$$(gofumpt -l .); if [ -n "$$out" ]; then echo "unformatted files:"; echo "$$out"; exit 1; fi

tidy: ## go mod tidy every module
	@for m in $(MODULES); do (cd $$m && $(GO) mod tidy); done

tidy-check: ## Fail if go mod tidy would change anything
	@for m in $(MODULES); do (cd $$m && $(GO) mod tidy && git diff --exit-code -- go.mod go.sum) || exit 1; done

deps-check: ## Guard: the root module must stay free of third-party dependencies
	@deps=$$($(GO) list -m all | grep -v '^github.com/netboxlabs/netbox-turbobulk-go$$' || true); \
	if [ -n "$$deps" ]; then echo "root module acquired dependencies:"; echo "$$deps"; exit 1; fi; \
	echo "root module has zero dependencies"

e2e: ## End-to-end suite against a real NetBox (needs TURBOBULK_E2E_CREDS or NETBOX_URL/NETBOX_TOKEN)
	cd e2e && $(GO) test -tags e2e -count=1 -timeout 30m -v ./...

e2e-require: ## Like e2e, but a missing or unreachable target fails instead of skipping
	cd e2e && TURBOBULK_E2E_REQUIRE=1 $(GO) test -tags e2e -count=1 -timeout 30m -v ./...

examples: ## Build the examples
	cd examples && $(GO) build ./...

clean: ## Remove build artifacts
	$(GO) clean ./...
	rm -f coverage.out
