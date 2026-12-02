# Rocky monorepo orchestration — install `just` from https://github.com/casey/just

default:
    @just --list

# --- Build ---

# Build all subprojects (release mode)
build: build-engine build-sdk build-dagster build-vscode

build-engine:
    cd engine && cargo build --release

# The browser UI `rocky serve --ui` embeds. Plain `cargo build` needs none of this.
build-ui:
    cd engine/ui && npm ci && npm run build

# The release shape: the SPA built, then the binary with it embedded.
build-engine-ui: build-ui
    cd engine && cargo build --release --features ui

# rocky-sdk is built before dagster-rocky, which depends on it.
build-sdk:
    cd sdk/python && uv build --wheel

build-dagster:
    cd integrations/dagster && uv build --wheel

build-vscode:
    cd editors/vscode && npm install && npm run compile

# --- Test ---

# Run all test suites
test: test-engine test-sdk test-dagster test-vscode test-ui

# --all-features matches CI (engine-ci.yml runs `cargo nextest run --all-features`).
# Some adapter code sits behind a feature; a default-feature run can pass while CI fails.
# Needs cmake on PATH, as in CI.
test-engine:
    cd engine && cargo test --all-features

test-sdk:
    cd sdk/python && uv run pytest

test-dagster:
    cd integrations/dagster && uv run pytest

# Note: `npm test` runs the VS Code integration tests which download a full
# Electron under .vscode-test/ (~344 MB). Use vitest unit tests by default
# and reserve the electron suite for CI.
test-vscode:
    cd editors/vscode && npm run test:unit

test-vscode-electron:
    cd editors/vscode && npm test

test-ui:
    cd engine/ui && npm run typecheck && npm test

# --- Agent conformance evals ---

# Run the agent conformance eval suite (needs a `rocky` build + $ANTHROPIC_API_KEY
# + the claude/duckdb CLIs; skips cleanly without them). Label-gated in CI.
evals *ARGS:
    cd engine/evals && uv run python run_evals.py {{ARGS}}

# Creds-free plumbing check for the eval harness (no model key needed).
evals-selftest:
    cd engine/evals && uv run python run_evals.py --selftest

# --- Lint ---

lint: lint-engine lint-sdk lint-dagster lint-vscode lint-ui

lint-engine:
    cd engine && cargo clippy --all-targets --all-features -- -D warnings && cargo fmt --check

lint-sdk:
    cd sdk/python && uv run ruff check && uv run ruff format --check

lint-dagster:
    cd integrations/dagster && uv run ruff check && uv run ruff format --check

lint-vscode:
    cd editors/vscode && npm run lint

lint-ui:
    cd engine/ui && npm run lint

# The server below is a debug build of this checkout, started in `dir` on
# loopback with NO token and without `--ui` (the page comes from Vite). A
# loopback server with no token asks no request for one, so the page needs no
# sign-in; the session cookie and `/login` exist only under `--ui`, which a
# debug build without the embedded page refuses. `/api/v1/meta` then reports
# `token_scope: null` and the page offers its write controls. Vite starts only
# once `/api/v1/health` answers. Ctrl-C stops both; if either process dies the
# other is stopped and the recipe fails. The API port is the ONE source for
# Vite's proxy target: `engine/ui/vite.config.ts` reads it from `ROCKY_API`,
# which this recipe sets. Override with ROCKY_UI_DEV_PORT.

# The UI development loop in one command: `rocky serve` + `npm run dev`.
ui-dev dir="examples/playground/pocs/00-foundations/00-playground-default":
    #!/usr/bin/env bash
    set -euo pipefail
    # Job control: each child gets its own process group, so a Ctrl-C reaches
    # this script alone and the trap below stops both groups deliberately —
    # `npm run dev` and `cargo`-built `rocky` alike, with every child they
    # spawned. Without it a killed `npm` can leave Vite's node process behind.
    set -m
    root="$(pwd)"
    port="${ROCKY_UI_DEV_PORT:-8080}"
    target="${CARGO_TARGET_DIR:-$root/engine/target}"
    (cd engine && cargo build --quiet --bin rocky)
    # `</dev/null` on BOTH jobs. Under job control a background job keeps the
    # terminal as its stdin; Vite reads stdin for its keyboard shortcuts, and a
    # background read of the terminal stops the process (SIGTTIN) on the first
    # Enter — a frozen dev server with no message. With no terminal on stdin
    # the shortcuts stay off and nothing reads.
    (cd "{{dir}}" && exec "$target/debug/rocky" serve --port "$port") </dev/null &
    server=$!
    vite=""
    stop() {
        # TERM, then CONT: a stopped process group only sees the TERM once it
        # is continued. Without the CONT a stopped job would hold `wait` forever.
        kill -TERM -- "-$server" 2>/dev/null || true
        kill -CONT -- "-$server" 2>/dev/null || true
        if [ -n "$vite" ]; then
            kill -TERM -- "-$vite" 2>/dev/null || true
            kill -CONT -- "-$vite" 2>/dev/null || true
        fi
        wait 2>/dev/null || true
    }
    # Ctrl-C: under job control the terminal delivers it to the foreground
    # child (the `sleep` in the watch loop), `set -e` then ends this script on
    # the interrupted `sleep`, and the EXIT trap stops both groups. The INT and
    # TERM traps cover a signal sent to this script itself; each ENDS the
    # recipe, so bash never carries on to a `wait` on a pid it already reaped.
    trap stop EXIT
    trap 'stop; exit 130' INT
    trap 'stop; exit 143' TERM
    for _ in $(seq 1 60); do
        # The liveness check FIRST: a health answer from a server that is not
        # ours (the port already held) must not read as ours coming up.
        if ! kill -0 "$server" 2>/dev/null; then
            echo "ui-dev: rocky serve exited before it answered on :$port (is the port already in use?)" >&2
            exit 1
        fi
        curl -sf "http://127.0.0.1:$port/api/v1/health" >/dev/null 2>&1 && break
        sleep 0.5
    done
    curl -sf "http://127.0.0.1:$port/api/v1/health" >/dev/null 2>&1 || {
        echo "ui-dev: rocky serve did not answer on :$port within 30s" >&2
        exit 1
    }
    echo "ui-dev: API on http://127.0.0.1:$port — open http://localhost:5173/ui/"
    (cd engine/ui && ROCKY_API="http://127.0.0.1:$port" exec npm run dev -- --strictPort --port 5173) </dev/null &
    vite=$!
    # Watch both. Whichever dies first ends the loop; the trap stops the other.
    while kill -0 "$server" 2>/dev/null && kill -0 "$vite" 2>/dev/null; do
        sleep 1
    done
    if kill -0 "$vite" 2>/dev/null; then
        echo "ui-dev: rocky serve exited (is :$port already in use?); stopping Vite" >&2
        exit 1
    fi
    wait "$vite"

# --- Phase 2 schema codegen ---

# Run the full codegen pipeline: rust → JSON schemas → Pydantic + TypeScript + VS Code project schema
#
# Use `just codegen` when editing Rust *Output structs or adding new CLI
# commands. For release cuts — and any change that bumps version strings
# or output shapes that show up in dagster fixtures — use `just codegen-all`
# instead, which also runs `regen-fixtures`. Release CI fails
# (codegen-drift.yml) if either side is stale.
codegen: codegen-rust codegen-sdk codegen-vscode codegen-vscode-project-schema codegen-openapi

# Bundle `codegen` + `regen-fixtures` for release cuts and any change that
# alters the shape of command output (e.g. new fields on MaterializationOutput,
# a version bump). Fixture regen takes 1-2 min vs. codegen's ~30s — so
# `codegen` stays as the fast dev loop and `codegen-all` is the "about to
# land a release PR" loop.
codegen-all: codegen regen-fixtures

# Export JSON schemas from the engine's typed CLI output structs.
#
# Builds the rocky binary with the DEV profile deliberately. Codegen output is
# serialized `schemars` JSON — no optimization pass can change it — and a
# two-profile byte-diff (schemas + openapi + dagster fixtures) confirmed the
# release and debug binaries produce identical bytes. The release build cost
# ~7 minutes against ~40 seconds for debug over the same warm dependencies,
# and it was the single largest step in the codegen-drift CI job.
#
# The binary is shared with `regen-fixtures` (which resolves it the same way),
# so `just codegen && just regen-fixtures` compiles the engine once.
codegen-rust:
    cd engine && cargo run --quiet --bin rocky -- export-schemas ../schemas

# Generate the OpenAPI 3.1 document for the `rocky serve` HTTP API from the
# same typed schema registry as `codegen-rust` plus the `/api/v1` route table.
#
# Reuses the binary built by `codegen-rust` (it runs after it in the
# `codegen` aggregate), so a `just codegen` run compiles the engine only once.
# The document is validated against the OpenAPI 3.1 meta-schema offline before
# it is written; a structurally invalid or dangling-ref document fails here.
# The artifact lives under `docs/public/` so it is both servable and outside
# `schemas/` (avoiding the export-schemas count-guard). codegen-drift CI fails
# if the committed document is stale.
codegen-openapi:
    cd engine && cargo run --quiet --bin rocky -- export-openapi ../docs/public/openapi.json

# Regenerate Pydantic v2 models in the rocky-sdk package from schemas/
# (writes to sdk/python/src/rocky_sdk/types_generated/). dagster-rocky
# re-exports these via its dagster_rocky.types shim.
#
# Self-healing: datamodel-code-generator overwrites __init__.py with an
# empty stub on every run. We restore the committed curated barrel via
# `git checkout` after the codegen step so the package's public API
# survives regenerations.
codegen-sdk:
    #!/usr/bin/env bash
    set -euo pipefail
    TMP=$(mktemp -d)
    trap 'rm -rf "$TMP"' EXIT
    cp schemas/*.schema.json "$TMP/"
    cd sdk/python
    rm -rf src/rocky_sdk/types_generated
    uv run datamodel-codegen \
        --input "$TMP" \
        --input-file-type jsonschema \
        --output src/rocky_sdk/types_generated \
        --output-model-type pydantic_v2.BaseModel \
        --use-standard-collections \
        --use-union-operator \
        --target-python-version 3.11 \
        --use-schema-description \
        --use-field-description \
        --collapse-root-models \
        --use-double-quotes \
        --disable-timestamp
    # Restore the curated __init__.py barrel from git (datamodel-codegen
    # overwrote it with a stub).
    cd ../..
    git checkout HEAD -- sdk/python/src/rocky_sdk/types_generated/__init__.py

# Regenerate TypeScript interfaces in editors/vscode from schemas/
# (writes to editors/vscode/src/types/generated/)
#
# Self-healing:
#   1. Auto-runs `npm install` if editors/vscode/node_modules is missing.
#      Without this guard the recipe used to fail silently on fresh
#      worktrees and release PR merges — codegen-rust + codegen-sdk
#      had already written their outputs by the time json2ts failed, so
#      a partial codegen would leak into main and trigger
#      codegen-drift.yml on the next PR. The install is ~15s on a warm
#      npm cache, skipped entirely when deps are present.
#   2. Like the dagster recipe, nukes the generated dir and restores the
#      curated index.ts barrel from git after json2ts runs.
codegen-vscode:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ ! -d editors/vscode/node_modules ]; then
        echo "==> installing editors/vscode/ deps (required for json2ts codegen)"
        (cd editors/vscode && npm install --silent)
    fi
    rm -rf editors/vscode/src/types/generated
    mkdir -p editors/vscode/src/types/generated
    for schema in schemas/*.schema.json; do
        base=$(basename "$schema" .schema.json)
        out="editors/vscode/src/types/generated/${base}.ts"
        npx --yes --prefix editors/vscode json2ts -i "$schema" -o "$out" \
            --bannerComment "$(printf '/* eslint-disable */\n/**\n * AUTO-GENERATED — do not edit by hand.\n * Source: schemas/%s.schema.json\n * Run `just codegen` from the monorepo root to regenerate.\n */' "$base")"
    done
    # Restore the curated index.ts barrel from git.
    git checkout HEAD -- editors/vscode/src/types/generated/index.ts

# Copy the schemars-generated rocky_project schema into the VS Code
# extension's schemas/ directory. The extension's package.json points
# `jsonValidation` at `editors/vscode/schemas/rocky-project.schema.json`,
# which is now a generated artifact (PR-a of the schema-autogen arc).
# Pipelines pass through a permissive placeholder until PR-b lands.
codegen-vscode-project-schema:
    python3 scripts/copy_project_schema.py

# Regenerate dagster-rocky test fixtures from live `rocky --output json`
# Captures the JSON output of every relevant command against the
# 00-playground-default POC and writes it to
# integrations/dagster/tests/fixtures_generated/. The committed fixtures
# at integrations/dagster/tests/fixtures/ remain the test source of
# truth; fixtures_generated/ is a parallel corpus for drift detection
# and a future migration. Pass `--in-place` to overwrite the committed
# fixtures (destructive — only do this when you are ready to migrate).
regen-fixtures *args:
    ./scripts/regen_fixtures.sh {{args}}

# --- Release (local builds → GitHub Release) ---

# Release the engine binary (all platforms built in CI; local fallback via scripts/release.sh)
release-engine version:
    ./scripts/release.sh engine {{version}}

# Release rocky-sdk wheel (pass --publish to also push to PyPI). Release the SDK
# before any dagster-rocky release that raises its rocky-sdk floor.
release-sdk version *args:
    ./scripts/release.sh sdk {{version}} {{args}}

# Release dagster-rocky wheel (pass --publish to also push to PyPI)
release-dagster version *args:
    ./scripts/release.sh dagster {{version}} {{args}}

# Release VS Code extension (pass --publish to also push to Marketplace)
release-vscode version *args:
    ./scripts/release.sh vscode {{version}} {{args}}

# --- Demo recording ---

# Record a VS Code extension demo GIF (Playwright drives a real VS Code).
# Output lands in editors/vscode/recording/out/<scenario>.gif. The recorder
# rebuilds the extension bundle first (it loads dist/, not src/).
#   just record-demo quickstart
record-demo scenario="quickstart":
    #!/usr/bin/env bash
    set -euo pipefail
    (cd editors/vscode && npm install)
    (cd editors/vscode/recording && npm install && npm run record {{scenario}})

# Copy a recorded GIF into editors/vscode/media/ (where Marketplace-referenced
# media lives). Embedding it still means adding an <img> to editors/vscode/README.md.
publish-demo scenario:
    cp editors/vscode/recording/out/{{scenario}}.gif editors/vscode/media/demo-{{scenario}}.gif
    @echo "Published editors/vscode/media/demo-{{scenario}}.gif — now embed it in editors/vscode/README.md"

# Record a CLI/terminal demo GIF (vhs renders a .tape against local DuckDB).
# Output lands in cli-recording/out/<demo>.gif. Requires `vhs` (brew install vhs).
#   just record-cli-demo quickstart
record-cli-demo demo="quickstart":
    (cd cli-recording && ./record.sh {{demo}})

# Copy a recorded CLI GIF into docs/public/ (where the root README's <img> tags
# point). Only do this after eyeballing the reproduction — it overwrites the
# hand-made GIF.
publish-cli-demo demo:
    cp cli-recording/out/{{demo}}.gif docs/public/demo-{{demo}}.gif
    @echo "Published docs/public/demo-{{demo}}.gif"

# --- Convenience ---

# Install the monorepo-root git hooks (.git-hooks/) as the active hooksPath.
#
# pre-commit: cargo fmt, ruff format, eslint, codegen drift (fast, per-subproject)
# pre-push:   cargo clippy, ruff check (heavier, per-subproject)
# commit-msg: the attribution and local-path leak check
#
# Skip all hooks except commit-msg: ROCKY_SKIP_HOOKS=1
# Skip codegen only: ROCKY_SKIP_CODEGEN_HOOK=1
install-hooks:
    git config core.hooksPath .git-hooks
    @echo "Installed hooksPath=.git-hooks"
    @echo "Hooks: pre-commit (fmt + codegen) and pre-push (clippy + ruff check)"
    @echo "Skip with ROCKY_SKIP_HOOKS=1 if needed."

# Install only the commit-msg leak check (.git-hooks/commit-msg), not the other
# hooks. It refuses agent attribution, agent session links, local paths and an
# agent author identity. One install covers every worktree of the clone.
install-leak-hook:
    bash scripts/install-leak-hook.sh

clean:
    cd engine && cargo clean
    cd integrations/dagster && rm -rf dist .pytest_cache .ruff_cache
    cd editors/vscode && rm -rf out node_modules .vscode-test
    rm -rf vendor

# Needs a release binary from THIS branch: cd engine && cargo build --release -p rocky
# 24h soak for `rocky serve --scheduler` (promotion gate — NOT wired into CI)
soak-scheduler *ARGS:
    bash scripts/soak-scheduler.sh {{ARGS}}

# A 20-minute run that proves the soak harness end to end (not a memory result).
soak-selfcheck *ARGS:
    bash scripts/soak-scheduler.sh --self-check {{ARGS}}

# Finish a soak whose harness was killed before its end step.
soak-finish DIR:
    bash scripts/soak-scheduler.sh --finish {{DIR}}

# Both soak arms in Docker from a published engine image (run on the host).
soak-docker VERSION *ARGS:
    bash scripts/soak-docker.sh {{VERSION}} {{ARGS}}

# Re-run the verdict over an existing soak directory.
soak-verdict DIR:
    python3 scripts/soak_verdict.py {{DIR}}

# Exercise the verdict's gate classification against synthetic fixtures.
soak-verdict-selftest:
    python3 scripts/soak_verdict.py --self-test

# Pin mutation-check.sh's three verdicts (killed / survived / inconclusive).
mutation-check-selftest:
    bash scripts/tests/mutation-check.test.sh

# Replay engine-ci and codegen-drift's change detectors against scratch repos.
ci-change-detector-selftest:
    bash scripts/tests/ci-change-detector.test.sh
