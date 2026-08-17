# Task runner for the turbobulk Go library. Run `just` with no arguments to
# list every recipe.
#
# The check recipes track .github/workflows/ci.yml job for job, so `just ci`
# fails locally on anything CI would fail on. When you change a check here,
# change it there too.
#
# Two checks currently run stricter than CI rather than mirroring it: formatting
# uses gofumpt where CI still uses gofmt, and `lint` runs golangci-lint, which
# CI has no job for. Both fail locally before they can reach a pull request,
# which is the harmless direction, but neither is enforced on anyone who does
# not run `just`.
#
# This repo is two Go modules -- the dependency-free library at the root and
# the examples module that pulls in parquet-go -- so most checks have to run
# twice. `modules` is the single list every loop iterates.

set shell := ["bash", "-euo", "pipefail", "-c"]

modules := ". examples"

# Pinned by name rather than vendored: the library module must stay
# dependency-free, and `go run pkg@version` builds in module-independent mode,
# so neither go.mod is touched. `latest` matches what staticcheck-action uses.
staticcheck := "honnef.co/go/tools/cmd/staticcheck@latest"
govulncheck := "golang.org/x/vuln/cmd/govulncheck@latest"

# Pinned to an exact version, unlike the two above, because a formatter's
# output is itself under version control: on `@latest`, a teammate who happened
# to install a newer gofumpt would reformat files everyone else left alone.
gofumpt := "mvdan.cc/gofumpt@v0.11.0"

# Pinned for the same reason: golangci-lint enables and retires linters between
# releases, so an unpinned version means a clean run on one machine and a wall
# of findings on another.
golangci_lint := "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.12.2"

# The checksum CI pins LICENSE to. It must stay byte-identical to upstream.
license_sha := "03253d4817321bdfe19db4159555ea2bf3cddfb6c839e71926bb747c67096ba6"

# List available recipes.
default:
    @just --list --unsorted

# ---------------------------------------------------------------------------
# Build and test
# ---------------------------------------------------------------------------

# Build both modules.
build:
    #!/usr/bin/env bash
    set -euo pipefail
    for m in {{ modules }}; do
        echo "==> build ($m)"
        (cd "$m" && go build ./...)
    done

# Run both test suites under the race detector, with library coverage.
test:
    go test -race -coverprofile=coverage.txt ./...
    cd examples && go test -race ./...

# Run only the library tests matching a -run pattern, e.g. `just test-run Export`.
test-run pattern:
    go test -race -run '{{ pattern }}' -v ./...

# Print per-function coverage for the library, worst-covered first.
cover: test
    @go tool cover -func=coverage.txt | sort -k3 -n | head -20
    @go tool cover -func=coverage.txt | tail -1

# Render library coverage as a browsable HTML report.
cover-html: test
    go tool cover -html=coverage.txt -o coverage.html
    @echo "wrote coverage.html"

# ---------------------------------------------------------------------------
# Lint -- mirrors the `lint` CI job
# ---------------------------------------------------------------------------

# gofumpt walks the tree rather than the module graph, so the single invocation
# below covers both modules. Its ruleset is a strict superset of gofmt's, which
# makes this pair stricter than the plain `gofmt -l` gate in CI: a gofumpt-clean
# tree always satisfies CI, so `just fmt` can never fail the pipeline, but the
# reverse does not hold and CI will not catch what `fmt-check` rejects.

# Rewrite files that do not match gofumpt's style in place.
fmt: install-gofumpt
    gofumpt -l -w .

# Fail if anything is not gofumpt-formatted (use `just fmt` to fix).
fmt-check: install-gofumpt
    #!/usr/bin/env bash
    set -euo pipefail
    unformatted=$(gofumpt -l .)
    if [ -n "$unformatted" ]; then
        echo "These files are not gofumpt-formatted:"
        echo "$unformatted"
        exit 1
    fi
    echo "OK: all files are gofumpt-formatted"

# golangci-lint walks up from its working directory to find config, so invoking
# it per module is what lets each module carry its own .golangci.yaml -- the
# house convention. Neither module has one yet, so this runs golangci-lint's own
# defaults for now.

# Run golangci-lint over both modules.
lint: install-golangci-lint fmt-check
    #!/usr/bin/env bash
    set -euo pipefail
    for m in {{ modules }}; do
        echo "==> golangci-lint ($m)"
        (cd "$m" && golangci-lint run ./...)
    done

# ---------------------------------------------------------------------------
# Module hygiene -- mirrors the `dependencies` CI job
# ---------------------------------------------------------------------------

# Enforce the zero-dependency promise and that `go mod tidy` is a no-op.
deps:
    #!/usr/bin/env bash
    set -euo pipefail

    if grep -qE '^\s*require' go.mod; then
        echo "The root module must stay dependency-free, but go.mod has a require directive:"
        grep -nE '^\s*require' -A5 go.mod
        exit 1
    fi
    echo "OK: root go.mod declares no dependencies"

    # Only go.mod is diffed for the library: a dependency-free module has no
    # go.sum in the repo, and naming a path that does not exist makes git exit
    # 128 instead of reporting a difference. An empty go.sum is what `go mod
    # tidy` leaves behind when there is nothing to record, so emptiness is the
    # real test that no dependency crept in.
    go mod tidy
    git diff --exit-code -- go.mod || {
        echo "go mod tidy changed the library module; commit the result"
        exit 1
    }
    if [ -s go.sum ]; then
        echo "go mod tidy wrote a non-empty go.sum, so the root module gained a dependency:"
        cat go.sum
        exit 1
    fi
    echo "OK: go mod tidy is a no-op and the root module records no checksums"

    (cd examples && go mod tidy)
    git diff --exit-code -- examples/go.mod examples/go.sum || {
        echo "go mod tidy changed the examples module; commit the result"
        exit 1
    }
    echo "OK: go mod tidy is a no-op in the examples module"

# Tidy both modules, writing any changes.
tidy:
    #!/usr/bin/env bash
    set -euo pipefail
    for m in {{ modules }}; do
        echo "==> go mod tidy ($m)"
        (cd "$m" && go mod tidy)
    done

# Show which dependencies of the examples module have newer releases.
outdated:
    cd examples && go list -u -m all

# ---------------------------------------------------------------------------
# Release gates -- mirror the `minimum-go` and `license` CI jobs
# ---------------------------------------------------------------------------

# CI gets the floor toolchain from setup-go and pins GOTOOLCHAIN=local so the
# go command cannot quietly upgrade past it. There is no setup-go locally, so
# instead each module's own `go` directive is turned into an exact GOTOOLCHAIN
# request -- the go command fetches that toolchain and nothing newer, which is
# the same guarantee by a different route. A two-component directive like
# `go 1.24` needs a patch level appended before it names a real toolchain.

# Build and test each module on the oldest Go it claims to support.
min-go:
    #!/usr/bin/env bash
    set -euo pipefail
    for m in {{ modules }}; do
        floor=$(awk '$1 == "go" { print $2; exit }' "$m/go.mod")
        if [ "$(tr -cd . <<<"$floor" | wc -c)" -eq 1 ]; then
            floor="$floor.0"
        fi
        echo "==> Go $floor ($m)"
        # No -race here; `just test` covers that on the current toolchain.
        (cd "$m" && GOTOOLCHAIN="go$floor" go build ./... && GOTOOLCHAIN="go$floor" go test ./...)
    done

# Verify LICENSE is byte-identical to the upstream file.
license:
    #!/usr/bin/env bash
    set -euo pipefail
    # sha256sum on Linux, shasum on macOS.
    if command -v sha256sum >/dev/null 2>&1; then
        actual=$(sha256sum LICENSE)
    else
        actual=$(shasum -a 256 LICENSE)
    fi
    actual=${actual%% *}
    if [ "$actual" != "{{ license_sha }}" ]; then
        echo "LICENSE has been modified; it must be byte-identical to the upstream file"
        echo "  expected {{ license_sha }}"
        echo "  actual   $actual"
        exit 1
    fi
    echo "OK: LICENSE checksum matches"

# Report known vulnerabilities in both modules. Not a CI job -- advisory only.
vuln:
    #!/usr/bin/env bash
    set -euo pipefail
    for m in {{ modules }}; do
        echo "==> govulncheck ($m)"
        (cd "$m" && go run {{ govulncheck }} ./...)
    done

# Every check CI runs, in roughly cheapest-first order.
ci: build lint deps license test min-go
    @echo "All CI checks passed."

# ---------------------------------------------------------------------------
# Examples -- these talk to a live NetBox, so none of them run in `just ci`
# ---------------------------------------------------------------------------

# Check that a NetBox instance is reachable and has TurboBulk installed.
verify *args:
    cd examples && go run ./verify {{ args }}

# Run one example by directory name, e.g. `just example 01-hello-turbobulk --count 10`.
example name *args:
    cd examples && go run ./{{ name }} {{ args }}

# Run the whole example suite end to end against a live NetBox.
examples *args:
    cd examples && go run ./run-all {{ args }}

# ---------------------------------------------------------------------------
# Misc
# ---------------------------------------------------------------------------

# Show the library's public API, or one symbol: `just doc Client.Load`.
doc *args="-all .":
    @go doc {{ args }}

# Remove coverage output, generated example data, and the test cache.
clean:
    rm -f coverage.txt coverage.html
    find examples/data -type f ! -name .gitkeep -delete
    go clean -testcache

# ---------------------------------------------------------------------------
# Tool installation
# ---------------------------------------------------------------------------

# Install the pinned gofumpt unless that exact version is already on PATH.
install-gofumpt: (_install-tool "gofumpt" gofumpt)

# Install the pinned golangci-lint unless that exact version is already on PATH.
install-golangci-lint: (_install-tool "golangci-lint" golangci_lint)

# Shared body behind the two recipes above. `bin` is the command to look for on
# PATH, `pkg` the pinned module@version to install it from.
#
# The check is on version and not merely presence: an older tool reports
# different findings, so treating any build as good enough would quietly undo
# the whole point of pinning one.
[private]
_install-tool bin pkg:
    #!/usr/bin/env bash
    set -euo pipefail

    want="{{ pkg }}"
    want="${want#*@}"
    want="${want#v}"

    # Both tools embed their version in `--version` but word it differently --
    # "v0.11.0 (go1.26.5)" against "golangci-lint has version 2.12.2 built
    # with ..." -- so match the first semver in the line rather than a fixed
    # field. The `|| true` keeps a missing binary from tripping `set -e` before
    # it can be reported: an uninstalled tool is the normal case here.
    version() {
        {{ bin }} --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || true
    }

    have="$(version)"
    if [ "$have" = "$want" ]; then
        exit 0
    fi

    echo "==> installing {{ pkg }} (found ${have:-no {{ bin }} on PATH})"
    # `go install pkg@version` builds in module-independent mode, so this
    # cannot add a dependency to the library's dependency-free go.mod.
    go install {{ pkg }}

    bindir="$(go env GOBIN)"
    [ -n "$bindir" ] || bindir="$(go env GOPATH)/bin"

    # Catches both "GOBIN is not on PATH" and "an older build shadows it".
    got="$(version)"
    if [ "$got" != "$want" ]; then
        found="$(command -v {{ bin }} || true)"
        echo "installed $want into $bindir, but PATH resolves {{ bin }} to ${got:-nothing}" >&2
        echo "at ${found:-<not found>} -- put $bindir earlier on PATH" >&2
        exit 1
    fi
    echo "OK: {{ bin }} $want installed in $bindir"
