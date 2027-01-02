# Contributing to Rocky

Rocky is a monorepo. Every subproject shares one repository, one issue tracker, and one pull-request flow. Each subproject keeps its own build system.

| Subproject | Path | Language | Build |
|---|---|---|---|
| Rocky CLI engine | `engine/` | Rust (multi-crate Cargo workspace) | `cargo` |
| Browser UI (`rocky serve --ui`) | `engine/ui/` | TypeScript (React, Vite) | `npm` |
| Python SDK | `sdk/python/` | Python | `uv` |
| Dagster integration | `integrations/dagster/` | Python | `uv` |
| VS Code extension | `editors/vscode/` | TypeScript | `npm` |
| Documentation site | `docs/` | Astro | `npm` |
| POC catalog | `examples/playground/` | TOML / SQL config | none |

## Share a first attempt

You can contribute without code. Use the [first-run feedback form](https://github.com/rocky-data/rocky/issues/new?template=first_run_feedback.yml) to describe a completed workflow or where you stopped. Include your goal, Rocky version, installation method, and the step that helped or blocked you. A small example with synthetic data is enough.

The form creates a public issue only when you submit it. Remove credentials, private data, and internal addresses first. Use [private security reporting](https://github.com/rocky-data/rocky/security/advisories/new) for vulnerabilities.

## Getting started

Clone once, then work anywhere in the tree.

```bash
git clone https://github.com/rocky-data/rocky.git
cd rocky
```

The top-level `justfile` runs one task across the code subprojects: the engine, the browser UI, the SDK, the Dagster integration, and the VS Code extension. It does not cover `docs/` or the playground. Install [`just`](https://github.com/casey/just), then:

```bash
just build       # engine, sdk wheel, dagster wheel, vscode extension
just test        # cargo test, both pytest suites, vscode unit tests, UI typecheck + tests
just lint        # cargo clippy/fmt + ruff + eslint (vscode and UI)
just --list      # every recipe
```

Three gaps:

- `just build` does not build the browser UI. `just build-engine-ui` builds it and embeds it in a release binary.
- `just test` runs the VS Code unit tests only. The electron suite is `just test-vscode-electron`.
- `just build` compiles the extension but does not bundle it, so it does not produce the `dist/extension.js` that debugging needs.

You can also build one subproject directly. The sections below give the commands.

### Git hooks (optional)

Run `just install-leak-hook` at least once per clone. It installs only the commit-msg leak check, and one install covers every worktree. The check refuses a commit whose message carries an agent attribution line, an agent session link or a local path, or whose author is an agent identity. It also refuses staged lines that add your real home directory. Cloud agent sessions install it through `scripts/setup-agent-tools.sh`. `attribution-gate.yml` is the real gate; the hook catches a leak before it is pushed.

Run `just install-hooks` to point `core.hooksPath` at `.git-hooks/` and turn on every hook, the leak check included. A check runs only when the change touches the subproject it covers.

- **pre-commit:** `cargo fmt --check` for `engine/`, `ruff format --check` for `integrations/dagster/`, eslint for `editors/vscode/`.
- **pre-commit, codegen drift:** runs only when you stage `output.rs`, `commands/doctor.rs`, or `commands/export_schemas.rs` under `engine/crates/rocky-cli/src/`.
- **pre-push:** `cargo clippy` for `engine/`, `ruff check` for `integrations/dagster/`.
- **post-checkout:** a warning only. `git checkout <branch>` carries a dirty worktree across, and the changes end up committed on the branch you landed on. git has no pre-checkout hook, so the hook makes the carry loud.

Neither hook checks `sdk/python/` or lints `engine/ui/`. A check skips silently when its tool is missing, so no `uv` turns the ruff check into a pass. The drift check compares fewer paths than `codegen-drift.yml`, so a commit can pass the hook and still fail CI. Treat the hooks as a fast first pass, not the gate. `ROCKY_SKIP_HOOKS=1` skips every hook. `ROCKY_SKIP_CODEGEN_HOOK=1` skips the drift check alone.

To start a branch, run `scripts/new-branch.sh <name> [base]`. It refuses on a dirty tree and defaults the base to a freshly fetched `origin/main`. A branch cut from another feature branch inherits its commits, and a squash-merge can land the parent's work, including its `Closes #NNN` trailers, under the child's number.

### Engine (`engine/`)

```bash
cd engine
cargo build --release
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

CI is stricter than the `cargo test` and `cargo clippy` lines above. It runs `cargo nextest run --all-features` and `cargo clippy --all-targets --all-features -- -D warnings`. Some adapter code sits behind a Cargo feature, so a default-feature run can pass while CI fails.

The engine is a Cargo workspace: the library crates under `engine/crates/` plus the `rocky` and `rocky-lsp` binary crates. It targets Rust edition 2024 with an MSRV of 1.88. Test one crate with `cargo test -p rocky-core`. The end-to-end tests in `crates/rocky-core/tests/e2e.rs` run against DuckDB and need no credentials.

### Python SDK (`sdk/python/`)

```bash
cd sdk/python
uv sync --dev
uv run pytest -v
uv run ruff check src/ tests/ examples/ && uv run ruff format --check src/ tests/ examples/
```

`rocky-sdk` is the standalone typed client (`RockyClient`) that `dagster-rocky` builds on. The unit tests patch the subprocess layer, so they need no `rocky` binary and no credentials. `examples/quickstart.py` runs against a real binary, and the `sdk-ci` smoke job installs one. `just codegen` writes the Pydantic models in `src/rocky_sdk/types_generated/`; do not hand-edit them.

### Dagster integration (`integrations/dagster/`)

```bash
cd integrations/dagster
uv sync --dev
uv run pytest -v
uv run ruff check && uv run ruff format --check
```

Every test runs without the `rocky` binary and without credentials. Hand-written scenario data lives in `tests/scenarios.py` as Python dicts. Captures from a real binary live in `tests/fixtures_generated/`, and `just regen-fixtures` refreshes them.

### Browser UI (`engine/ui/`)

```bash
cd engine/ui
npm ci
npm run build      # writes dist/, then refuses any external load
npm test           # vitest
npm run typecheck
npm run lint
```

`cargo build --features ui` (from `engine/`) embeds `engine/ui/dist/` in the binary. Plain `cargo build` needs no Node toolchain. For local development, run `just ui-dev` from the repository root. It starts `rocky serve` on port 8080 and Vite on 5173; open `http://localhost:5173/ui/`. [`engine/ui/README.md`](engine/ui/README.md) has the details.

### VS Code extension (`editors/vscode/`)

```bash
cd editors/vscode
npm install
npm run compile                # tsc, writes out/
npm run bundle                 # esbuild, writes dist/extension.js
npm run test:unit              # vitest unit tests (fast)
npm test                       # electron integration tests (~344 MB download)
```

Run `npm run bundle` before you debug. `package.json` loads the extension from `dist/extension.js`, which esbuild produces; `npm run compile` writes only `out/`. Then open `editors/vscode/` in VS Code and press <kbd>F5</kbd> to launch the Extension Development Host.

### Documentation site (`docs/`)

```bash
cd docs
npm ci
npm run dev      # local preview
npm run build    # the same build CI runs
```

`docs-build.yml` builds the site on every pull request that touches `docs/`. `engine-docs.yml` deploys it on push to `main`.

### POC catalog (`examples/playground/`)

A catalog of small POCs, one per Rocky feature. Each POC is a complete project you run with `./run.sh`. Most need only DuckDB. The weekly `poc-smoke` job runs the credential-free POCs against a fresh binary. It skips any POC that needs credentials, Docker, or a Rust toolchain. A second step parse-checks the credential-gated POCs, but it is `continue-on-error` and cannot fail the job. `just regen-fixtures` captures the Dagster test fixtures from specific POCs here. The catalog has no build step.

## Cross-project changes

A change to the CLI JSON output, or to the DSL, reaches every consumer. Land it in one pull request.

**When you change CLI JSON output**, edit the typed `*Output` struct in `engine/crates/rocky-cli/src/output.rs`. The doctor types live in `engine/crates/rocky-cli/src/commands/doctor.rs`. Then run `just codegen` from the repo root.

```
 engine/crates/rocky-cli/src/output.rs  (the typed *Output structs)
                 │
                 │ just codegen — builds the rocky binary, then runs:
       ┌─────────┴──────────┐
       │ export-schemas     │ export-openapi
       ▼                    ▼
 schemas/*.schema.json   docs/public/openapi.json
       │
       ├────────────► Pydantic models       (rocky-sdk)
       ├────────────► TypeScript interfaces (VS Code)
       └────────────► project-file schema   (VS Code)
```

The OpenAPI document comes straight from the engine's schema registry and its route table, not from the committed schema files. The other three read `schemas/`:

- `sdk/python/src/rocky_sdk/types_generated/` — Pydantic v2 models
- `editors/vscode/src/types/generated/` — TypeScript interfaces
- `editors/vscode/schemas/rocky-project.schema.json` — copied from `schemas/rocky_project.schema.json`

Commit everything the cascade writes, `schemas/` included, in the same PR as the Rust change. `codegen-drift.yml` re-runs `just codegen` and `just regen-fixtures` on your PR, then fails it on any diff. Use `just codegen-all` locally when your change also alters the shape of command output; it bundles both steps.

Three shims keep older imports working: `dagster_rocky.types` and `dagster_rocky.types_generated` re-export the models from `rocky_sdk`, and `editors/vscode/src/types/rockyJson.ts` re-exports the generated TypeScript.

**When you change Rocky DSL syntax** (`.rocky` files), update all five in lockstep:

1. `engine/crates/rocky-lang/` (parser + lexer)
2. `engine/crates/rocky-compiler/` (type checking)
3. `editors/vscode/syntaxes/rocky.tmLanguage.json` (TextMate grammar)
4. `editors/vscode/snippets/rocky.json` (snippets)
5. `docs/src/content/docs/concepts/rocky-dsl.md` + `docs/rocky-lang-spec.md` (published DSL page + full spec)

## Releases

Releases are CI-driven. Land a release PR (version bump + CHANGELOG entry), tag the merge commit `<prefix>-v<x.y.z>`, and push the tag. The matching workflow builds, creates a GitHub Release and publishes. Git refuses a tag that exists, so a stale version fails loudly.

```bash
git tag -a engine-v0.2.0 -m "Release engine-v0.2.0"
git push origin engine-v0.2.0
```

| Artifact | Tag pattern | Workflow | Also published to |
|---|---|---|---|
| Rocky CLI binaries | `engine-v*` | `engine-release.yml` | nothing else |
| `rocky-sdk` wheel | `sdk-v*` | `sdk-release.yml` | PyPI, via OIDC |
| `dagster-rocky` wheel | `dagster-v*` | `dagster-release.yml` | PyPI, via OIDC |
| Rocky VSIX | `vscode-v*` | `vscode-release.yml` | VS Code Marketplace |

- The engine matrix builds five targets: macOS ARM64, macOS Intel, Linux x86_64, Linux ARM64, Windows x86_64. Each gets a `rocky` and a `rocky-lsp` archive.
- When a `dagster-v*` release raises its `rocky-sdk` floor, push the `sdk-v*` tag first. The published dagster wheel resolves the SDK from PyPI, not the path source.
- `engine-wasm-release.yml` builds the compiler to WebAssembly on an `engine-wasm-v*` tag. Nothing has shipped from it: `@rocky-data/compiler` is not on npm, and the publish step exits early without an `NPM_TOKEN` secret. Treat it as unreleased.
- `scripts/release.sh engine|sdk|dagster|vscode <version>` is a local fallback for a hotfix when CI is down. Run the engine path on an Apple Silicon Mac: it packages the host build as the macOS ARM64 archive without checking the architecture, and builds Linux x86_64 in Docker.
- Recipes that wrap it: `just release-engine <version>`, `just release-sdk <version> [--publish]`, `just release-dagster <version> [--publish]`, `just release-vscode <version> [--publish]`. Without `--publish`, the GitHub Release stays a draft and nothing reaches PyPI or the Marketplace; the tag push's CI run publishes it. The engine has no `--publish`: it ships to GitHub Releases only.

Prefer the tag-driven flow. The `rocky-release` skill (`.agents/skills/rocky-release/`) has the full checklist. For live-warehouse checks, see [`RELEASE_SMOKE.md`](RELEASE_SMOKE.md).

## Pull requests

- Branch from `main`.
- One logical change per PR. Cross-project PRs are welcome when they ship a coordinated schema or DSL change; otherwise keep a PR inside one subproject.
- Conventional commits required: `feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `chore:`. Scope by subproject or crate where it helps: `feat(engine/rocky-databricks): add OAuth M2M auth`, `fix(dagster): handle partial-success exit codes`, `docs(vscode): update README screenshots`.
- **Never** include `Co-Authored-By` trailers in commit messages. The one exception is added at merge, not by you: the maintainer's squash merge credits each outside contributor whose commits it carries. The PR author is the squash commit's author; any other contributor with a GitHub account gets a `Co-authored-by:` line under their GitHub noreply address.

On a first pull request from a fork, GitHub holds the CI runs until a maintainer approves them. Required checks may be missing meanwhile. Each new push needs approval again. You do nothing.

### What CI runs

CI is path-filtered. The paths your PR touches decide which workflows run. Every required check must pass before merge.

| What you touch | Workflow | What it runs |
|---|---|---|
| `engine/**` | `engine-ci.yml` | nextest, clippy, `cargo fmt --check`, an adapter-boundary lint, the browser UI's lint, typecheck, tests and build, a release-build smoke test with the UI embedded |
| `sdk/python/**` | `sdk-ci.yml` | pytest, ruff, and a smoke job driving the SDK against a real `rocky` |
| `integrations/dagster/**` | `dagster-ci.yml` | pytest and ruff |
| `editors/vscode/**` | `vscode-ci.yml` | compile, vitest unit tests, the electron integration tests, eslint |
| `docs/**` | `docs-build.yml` | an Astro build of the docs site |
| `scripts/**` | `scripts-ci.yml` | shellcheck, and the self-tests of the soak-verdict, automatic review and merge check scripts |
| `.agents/skills/**` or `.claude/skills/**` (root, `engine/`, `editors/vscode/`) | `skills-mirror-drift.yml` | diffs each `.agents/skills` tree against its `.claude/skills` twin and fails unless every pair is byte-identical |
| `engine/**`, `schemas/**`, `justfile`, `examples/playground/pocs/**`, or a generated binding | `codegen-drift.yml` | re-runs `just codegen` and `just regen-fixtures`, then fails on any diff |
| `examples/playground/pocs/**` | `poc-counts-drift.yml` | recounts the POCs and fails on any diff |
| every PR to `main` | `attribution-gate.yml` | fails if the PR title, body or a commit message carries an agent attribution line, an agent session trailer, an agent session link or a local path, or if a commit author or committer is an agent identity (a squash merge would credit it as a co-author on `main`). One exception: the PR body may end with the exact footer of Claude Code's cloud |
| every issue, comment and review, plus every 6 hours | `attribution-comment-gate.yml` | fails if the posted text carries the same lines, links or paths. One exception: the body of an issue or a PR may end with the exact footer of Claude Code's cloud. It cannot stop the post. A per-post run fails in the Actions tab; the 6-hourly sweep of recent posts notifies the maintainer. Fix the post by editing it |
| every open PR to `main`, after a comment by the maintainer, a push to `main` or a timer | `merge-checks.yml` | reports `Review verdict` and `Held for the maintainer` on the head commit. Both are report-only and always neutral |
| `engine/evals/**` or `engine/crates/rocky-mcp/**` | `engine-evals.yml` | the eval harness self-test and the structured-error contract |
| the recipe-manifest surface (`rocky-verify`, `recipe_identity.rs`, `history.rs`, `examples/audit-sample/**`) | `manifest-conformance.yml` | builds `rocky` and `rocky-verify`, then runs the conformance script |

The table covers the common cases. Each workflow in `.github/workflows/` holds its exact `paths:` list. Most PRs trigger several workflows:

- `engine/**` triggers at least `engine-ci.yml` and `codegen-drift.yml`.
- `schemas/**` triggers `engine-ci.yml`, `sdk-ci.yml`, `dagster-ci.yml`, `vscode-ci.yml` and `codegen-drift.yml`.
- `sdk/python/**` also triggers `dagster-ci.yml`, because Dagster depends on the SDK.
- The credential-containment policy checks run on every PR.

Benchmarks run only on a PR labelled `perf` (`engine-bench.yml`). Coverage, the dependency audit, and a POC smoke run happen weekly (`engine-weekly.yml`).

### Maintainer: the merge checks

`merge-checks.yml` writes two check runs on the head commit of each open PR to `main`. They are report-only: the title says what each one would do, and neither blocks a merge.

| Check | Would pass when |
|---|---|
| `Review verdict` | the newest review record is CLEAN and covers the head, and no BLOCK stands |
| `Held for the maintainer` | nothing in the PR needs the maintainer |

A review record is a PR comment by the maintainer's account. Its first two lines have exactly this form:

```
Verdict: CLEAN · ruling: none
Head <the full SHA, 40 lower-case characters>
Reviewer: ...
```

- The verdict is `CLEAN`, `CLEAN with nits` or `BLOCK`.
- The ruling is `none`, or one or more kinds such as `behaviour, public-api`. A kind is lower-case letters, digits and hyphens.
- After the `Head` line comes a blank line, a `Reviewer:` line, a `Rests on:` line or the end.

How comments are read:

- **Rest of a record:** it is not read, with two exceptions. A kind after `ruling:` counts, also in a quoted line. A second line that starts with the word "verdict", or that has "verdict" followed by CLEAN or BLOCK, makes the record unclear. Quoted lines do not count for that.
- **Unclear record:** any other comment by the maintainer that has "verdict" with a `:` or a dash within 40 characters, or a line that starts with `ruling:`, or a kind after `ruling:`. Quoted text counts here. The check waits until a newer proper record.
- **Ordinary comment:** all others. They do nothing, also with the word BLOCK. To stop a PR, post a record with `Verdict: BLOCK`, or add a label that holds.
- **Order:** the newest record counts. For a CLEAN the time of posting counts, so an edit does not make it newer. For every other record the time of the last edit counts. In the same second, the stricter one counts.
- **Two reviews that disagree:** a BLOCK stands until a commit changes the PR, also when a newer record says CLEAN. An update from `main` is no such change. A second verdict in the text of the BLOCK does not end it. Neither does a slip in its form: a comment whose first line that starts with "verdict" says BLOCK counts as one, for each full SHA in it. Without a full SHA it holds the PR until the comment is corrected. If the BLOCK was wrong, or was about the title or body alone, delete the comment, or change its word to `CLEAN` and then post a new record. Do the same when it names a commit that does not exist: the check waits until then.
- **Kinds:** a kind after `ruling:` in any comment by the maintainer holds the PR, also in another form, on the next line, in a quote, and after a newer record without one. The maintainer then merges. If a fix made the kind wrong, edit the record that names it, then post a new record.
- **Reviews:** a review made with GitHub's review feature is not a record. One case counts: `Review verdict` would block while the maintainer's last review requests changes and is not dismissed.

A record covers the head when it names it. It also covers the head when the commit it names, merged with the PR's point of `main`, gives the same files. `engine/CHANGELOG.md` is left out while later commits only add lines under `[Unreleased]` and add no heading that starts with `## `.

The results:

- With no covering record, `Review verdict` waits.
- A Dependabot PR without a record gets "not decided: not reviewed" and is held.
- A PR is held when it changes a held path (all of `scripts/`, `docs/scripts/` and `.github/` are) or a release version, or marks a breaking change in its title. It is also held when it adds or changes a symbolic link or a submodule, or when the merge would put a changelog entry under a released version. The same goes for a PR that comes from another account or a fork, shares its head with another open PR, or has the label `blocked-decision` or `needs-hugo`. An issue that it closes holds it with the same labels. `decide()` and the lists in `scripts/merge_checks/merge_checks.py` have every reason.
- A read that fails holds the PR, and the note names the read. The run ends green with a warning. When a result cannot be written, the old one stays until the next run.

When a result refreshes:

| At once | At the next run of the timer |
|---|---|
| the maintainer's PR comment is created, edited or deleted | a new or reopened PR, a new commit |
| a push to `main` | a label on the PR |
| a label that holds, on an issue | an edited title or body |
| `gh workflow run merge-checks.yml -f pr=<number>` | a GitHub review |

"At once" means after the run in progress. The timer is set to every 10 minutes. GitHub skips most of these runs: on the first day it ran twice in 15 hours. After a change in the right column, start the workflow by hand.

One run works at a time and one waits. GitHub drops a waiting run when a newer one arrives. So a run for one PR also takes every PR updated in the last 30 minutes.

To see both results without writing them, run `python3 -I scripts/merge_checks/merge_checks.py --pr <number>`.

`MODE` in `merge-checks.yml` stays `report`. The script refuses to run with `enforce`, because that mode is not built yet. Do not require these checks in a ruleset before then: GitHub accepts a neutral result as a pass.

### Maintainer: approve CI for a first-time fork contributor

Match each held run to the pull request and current head commit before you approve it. Approve again after each push.

```bash
gh api 'repos/rocky-data/rocky/actions/runs?status=action_required'
gh api --method POST repos/rocky-data/rocky/actions/runs/<id>/approve
```

A fork adds no separate approving-review requirement. The ruleset's extra approval for unattributed Copilot pull requests is a different rule.

### Merge strategy

The repository allows squash and rebase, and disables merge commits. Squash is the default.

| PR shape | Strategy | Why |
|---|---|---|
| Single commit; docs, chore, tooling, small fixes; WIP-heavy branches | **Squash** | One atomic revert point and the `(#N)` suffix on `main`. For WIP noise, you can also clean up with an interactive rebase first. |
| Multi-commit feature crossing subprojects (DSL cascade, new adapter, new CLI command) | **Rebase** | Keeps per-subproject scopes in `git log` (`feat(engine/rocky-lang):`, `feat(vscode):`), so `git log --grep` by crate works |
| Refactor series where intermediate states build | **Rebase** | Keeps the step-by-step narrative and `git bisect` granular |

Rebase when every commit carries a distinct, meaningful scope. Otherwise squash.

## Code style

Each subproject follows its language's idioms. The linter is the source of truth.

- **Rust** (`engine/`): edition 2024, `cargo fmt`, `cargo clippy --all-targets -- -D warnings`. Use `tracing` for logs. Use `thiserror` for library errors and `anyhow` for binary and CLI errors. Validate SQL identifiers through `engine/crates/rocky-sql/src/validation.rs` before you interpolate them.
- **Python** (`sdk/python/`, `integrations/dagster/`): Python 3.11+, `from __future__ import annotations`. Model every parsed Rocky payload with Pydantic; a frozen dataclass is fine for internal value types. Line length 100. Ruff rules: E, F, I, N, UP, B, SIM.
- **TypeScript** (`editors/vscode/`): ES2022 target, strict mode, `cp.execFile()` (never `cp.exec()`), escape HTML in webview content.

## Reporting issues

File issues against `rocky-data/rocky`. Five labels name a subproject: `engine`, `sdk`, `dagster`, `vscode`, and `playground`. There is no `docs` label, so use the `documentation` label for a documentation issue. Include the subproject's version, your platform, and minimal steps to reproduce.
