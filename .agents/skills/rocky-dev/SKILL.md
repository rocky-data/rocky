---
name: rocky-dev
description: Top-level router for Rocky development tasks. Use this FIRST for any request to change Rocky — it points at the right subskill based on what's being touched. Also use for quick monorepo orientation (build, test, lint, install, where-is-what).
---

# Rocky dev router

Rocky is a monorepo with four shipping subprojects + a playground catalog. Most non-trivial changes cross subproject boundaries, and the cascade rules are easy to forget. Use this skill as a router.

## The subprojects at a glance

| Path | Language | Ships as | Build | Test |
|---|---|---|---|---|
| `engine/` | Rust | `rocky` + `rocky-lsp` binaries | `cargo build --release` | `cargo nextest run --all-features` (what CI runs; plain `cargo test` skips feature-gated code) |
| `sdk/python/` | Python | `rocky-sdk` wheel | `uv build` | `uv run pytest` |
| `integrations/dagster/` | Python | `dagster-rocky` wheel | `uv build --wheel` | `uv run pytest` |
| `editors/vscode/` | TypeScript | Rocky VSIX | `npm run compile` | `npm run test:unit` |
| `examples/playground/` | Config | (not published) | `./run.sh` per POC | `./scripts/run-all-duckdb.sh` |

Each has its own `AGENTS.md` with subproject-specific coding standards and commands. **Read the subproject `AGENTS.md` before editing it** — they're kept current.

## Monorepo commands (from root)

```bash
just build       # cargo build --release + uv build --wheel + npm compile
just test        # cargo test --all-features + pytest + vitest + engine/ui tests
just lint        # cargo clippy/fmt + ruff + eslint
just codegen     # Rust → JSON schemas → Pydantic + TypeScript
just --list      # all recipes
```

Each subproject's native tool (`cargo`, `uv`, `npm`) also works directly from inside the subproject dir. The `justfile` is convenience, not a requirement.

## Route by task

### "Change the CLI's JSON output" (add field, new command, rename)
→ **`rocky-codegen`** skill. You'll edit Rust in `engine/crates/rocky-cli/src/output.rs` then run `just codegen`. The CI drift check will fail the PR if you skip this.

### "Add a new `rocky <command>` subcommand"
→ **`rocky-new-cli-command`** skill. This is the superset that walks through engine impl + codegen + dagster resource method + vscode command registration.

### "Change Rocky DSL syntax (`.rocky` files)"
→ **`rocky-dsl-change`** skill. Lockstep change across `engine/crates/rocky-lang`, `engine/crates/rocky-compiler`, `editors/vscode/syntaxes/rocky.tmLanguage.json`, `editors/vscode/snippets/rocky.json`, `docs/src/content/docs/concepts/rocky-dsl.md`, and `docs/rocky-lang-spec.md`.

### "Add a new warehouse or source adapter"
→ **`rocky-new-adapter`** skill. New crate under `engine/crates/rocky-<name>/`, implementing traits from `rocky-adapter-sdk`, with conformance tests. Template crates: `rocky-databricks`, `rocky-snowflake`, `rocky-duckdb`, `rocky-fivetran`.

### "Demo a feature with a POC"
→ **`rocky-poc`** skill. Scaffold with `examples/playground/scripts/new-poc.sh <category> <id-name>`. Defaults to DuckDB; credential-gated POCs must fail fast. Do NOT duplicate anything from `engine/examples/` (official starter set).

### "Write or review a `rocky.toml`"
→ **`rocky-config`** skill. Covers the 4 pipeline types (replication / transformation / quality / snapshot), adapter variants (duckdb / databricks / snowflake / fivetran), minimal-config defaults, env-var substitution (`${VAR:-default}`), governance, checks, contracts, state backends, hooks. Also lists the legacy keys that no longer work (`[source]`, `[warehouse]`, `[replication]`, `[checks]` at top level).

### "Cut a release"
→ **`rocky-release`** skill. Tag-namespaced (`engine-v*`, `sdk-v*`, `dagster-v*`, `vscode-v*`). All four artifacts are CI-driven — land a release PR with the version bump + CHANGELOG entry, tag the merged commit, push the tag, and the matching release workflow handles the build and publish. Release `rocky-sdk` before any `dagster-rocky` release that raises its `rocky-sdk>=` floor. `scripts/release.sh` remains as a local-build hotfix fallback. Convenience recipes: `just release-engine`, `just release-sdk`, `just release-dagster`, `just release-vscode`.

### "Change Databricks / Snowflake / Fivetran integration behavior"
→ Use the engine-local `databricks`, `fivetran`, or `rocky` skill when the active agent client exposes it. If it is not available, start with `engine/AGENTS.md` and the referenced adapter source and API documentation.

### "Is this change done?" (fix, guard, test, or a corrected claim)
→ **`rocky-prove-change`** skill. How to show that a test catches the bug, that a clean check really ran, and that a guard covers every path.

### "Something Dagster-specific"
→ Also use an up-to-date Dagster specialist skill when one is available in the active agent client. The integration at `integrations/dagster/` leans on Dagster's current component/pipes/asset model, which evolves quickly.

## Cross-cascade reference table

When a change touches X, what else moves?

| You change | Also touch |
|---|---|
| `engine/crates/rocky-cli/src/output.rs` (any `*Output` struct) | Run `just codegen` — auto-regenerates `schemas/`, `sdk/python/src/rocky_sdk/types_generated/`, `editors/vscode/src/types/generated/`. Then in `sdk/python/src/rocky_sdk/types.py`: re-export the new type and add a `parse_rocky_output()` dispatch entry (the hand-written runtime models there are gated by `test_schema_parity.py`, not codegen); `dagster_rocky.types` re-exports from `rocky_sdk`. |
| A `.rocky` keyword or operator | `engine/crates/rocky-lang/src/{token,parser,lower}.rs`, `engine/crates/rocky-compiler/src/`, `editors/vscode/syntaxes/rocky.tmLanguage.json`, `editors/vscode/snippets/rocky.json`, `docs/src/content/docs/concepts/rocky-dsl.md`, `docs/rocky-lang-spec.md` |
| A new CLI command | Follow the **`rocky-new-cli-command`** skill (the single checklist): engine impl + `rocky-cli/src/output.rs` struct + `commands/export_schemas.rs` registration + `just codegen` + `rocky-sdk` `types.py`/`RockyClient` + dagster `RockyResource` + vscode `src/commands/<group>.ts` + `package.json` contribution |
| A new adapter | New crate in `engine/crates/` + `engine/Cargo.toml` members + conformance test hookup + append the type string to `KNOWN_ADAPTER_TYPES` and add its dispatch arm in `rocky-cli/src/registry.rs` + its connection locators in `AdapterConfig::endpoint_identity` (`rocky-core/src/config.rs`; a missing arm falls to a generic `_ =>`) |
| `rocky.toml` config schema | `engine/crates/rocky-core/src/config.rs` + `editors/vscode/schemas/rocky-config.schema.json` (for IDE autocompletion) |
| Test fixture for dagster | `just regen-fixtures` (writes to `integrations/dagster/tests/fixtures_generated/` for drift detection) or `./scripts/regen_fixtures.sh --in-place` to promote to `fixtures/` (destructive) |

## Install the leak check

```bash
just install-leak-hook
```

This installs only the commit-msg hook, once per clone; every worktree shares it. It refuses a commit whose message carries agent attribution, an agent session link or a local path, or whose author is an agent identity. Commit under the human owner's git identity: a squash merge credits every commit author as a co-author on public `main`.

## Optional: install local hooks

```bash
just install-hooks
```

This sets `core.hooksPath` to `.git-hooks/`. The pre-commit hook runs `just codegen` and fails the commit if `engine/crates/rocky-cli/src/output.rs`, `commands/doctor.rs`, or `commands/export_schemas.rs` is staged and the regenerated bindings differ from what's staged — same invariant as the CI drift check, caught locally. It also checks formatting (`cargo fmt --check`, `ruff format --check`); it does not rewrite files. Skip only codegen with `ROCKY_SKIP_CODEGEN_HOOK=1 git commit …`, or every hook with `ROCKY_SKIP_HOOKS=1`, in emergencies.

## Key invariants

- **Never** commit a Rust `*Output` change without the regenerated bindings — `codegen-drift.yml` will fail the PR.
- **Never** include `Co-Authored-By` trailers in commit messages (the squash merge adds a `Co-authored-by:` line for each outside contributor). Use conventional commits (`feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `chore:`), scoped by crate or subproject.
- **Every PR that touches `engine/`** needs an `engine/CHANGELOG.md` entry under `[Unreleased]`, or a PR-body line `Changelog: none - <reason of 10+ characters>`. `changelog-gate.yml` fails the PR otherwise.
- **Never** `format!()` untrusted input into SQL — use `rocky-sql/validation.rs` to validate identifiers first.
- **Never** hand-edit files under `*/types_generated/` or `*/types/generated/` except the curated `__init__.py` / `index.ts` barrels (those are protected by `git checkout` in the codegen recipes).
- **Never** skip hooks (`--no-verify`). The dagster integration has git hooks under `integrations/dagster/.git-hooks/` for ruff + conventional commit validation + pytest.

## Release cadence

Four artifacts, four tag namespaces, independent release schedules:
- `engine-v*` → GitHub Releases (all 5 platform targets built in CI by `engine-release.yml`)
- `sdk-v*` → PyPI (`rocky-sdk`) — ships before any dagster release that raises its floor
- `dagster-v*` → GitHub Releases + PyPI
- `vscode-v*` → GitHub Releases + VS Code Marketplace

See the `rocky-release` skill for the full checklist.

## Reference files worth remembering

- `AGENTS.md` (root) — monorepo-wide cascade rules
- `engine/AGENTS.md` — engine coding standards, JSON output schema table, Databricks SQL patterns, auth flows
- `integrations/dagster/AGENTS.md` — dagster layer architecture and test layout (the new-command checklist is the `rocky-new-cli-command` skill)
- `editors/vscode/AGENTS.md` — vscode extension architecture + command table
- `examples/playground/AGENTS.md` — POC authoring conventions
- `justfile` (root) — orchestration recipes (build, test, lint, codegen, release, fixtures)
- `.github/workflows/` — path-filtered CI per subproject
