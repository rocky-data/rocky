## Summary

<!-- Brief description of what this PR does -->

## Subproject(s) touched

<!-- Tick all that apply -->

- [ ] `engine/` (Rust CLI / crates)
- [ ] `engine/ui/` (browser UI for `rocky serve --ui`)
- [ ] `sdk/python/` (`rocky-sdk` Python client)
- [ ] `integrations/dagster/` (Python package)
- [ ] `editors/vscode/` (TypeScript extension)
- [ ] `docs/` (documentation site)
- [ ] `examples/playground/` (sample project / benchmarks)
- [ ] `schemas/` (canonical CLI JSON schema)
- [ ] Cross-project (CI, scripts, root docs)

## Changes

<!-- List the key changes -->

-

## Test Plan

<!-- How were these changes tested? -->

-

If this is your first pull request from a fork, CI waits for a maintainer to approve its workflow runs. You do not need to take action. A new push needs new run approval.

## Checklist

- [ ] Commit messages follow [conventional commits](https://www.conventionalcommits.org/), scoped by subproject when relevant (e.g. `feat(engine/rocky-databricks): ...`, `fix(dagster): ...`)
- [ ] No `Co-Authored-By` trailers (the squash merge credits outside contributors)
- [ ] If this is a CLI JSON schema or DSL syntax change, all consumers (`sdk/python/`, `integrations/dagster/`, `engine/ui/`, `editors/vscode/`) are updated in this same PR

### Engine (`engine/`)
- [ ] `cargo nextest run --all-features` (what CI runs) or `cargo test --all-features` passes
- [ ] `cargo clippy --all-targets --all-features -- -D warnings` is clean
- [ ] `cargo fmt --check` passes
- [ ] Behaviour change: added an `engine/CHANGELOG.md` entry under `[Unreleased]`, or, if none is needed, said why in this body with a line shaped like "Changelog: none - test-only refactor, no behaviour change" (10+ character reason, `because` also accepted)

### Browser UI (`engine/ui/`)
- [ ] `npm run lint` is clean
- [ ] `npm run typecheck` passes
- [ ] `npm test` passes
- [ ] `npm run build` succeeds

### Python SDK (`sdk/python/`)
- [ ] `uv run pytest` passes
- [ ] `uv run ruff check src/ tests/ examples/` is clean
- [ ] `uv run ruff format --check src/ tests/ examples/` passes

### Dagster (`integrations/dagster/`)
- [ ] `uv run pytest` passes
- [ ] `uv run ruff check` is clean
- [ ] `uv run ruff format --check` passes

### VS Code (`editors/vscode/`)
- [ ] `npm run compile` succeeds
- [ ] `npm run test:unit` passes (electron tests run in CI)
- [ ] `npm run lint` is clean
