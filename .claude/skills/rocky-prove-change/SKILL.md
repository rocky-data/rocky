---
name: rocky-prove-change
description: How to prove a Rocky change works before you call it done. Use when writing or reviewing a fix, a guard or a test, when correcting a claim in code or docs, when a check comes back clean or empty, or before you report that the gates pass.
---

# Prove a change

Each rule here comes from a mistake made more than once in this repository. In each case the tests were green.

## When you correct a claim

- **Search for the phrase, not the places you remember.** Comments, docs and tests copy each other's reasons. Search the whole repository: `git grep -n "<distinctive phrase>"`. Then search again for the same claim in different words.
- **"Safe because it goes through helper H" is a claim about the callers of H.** Reading H proves nothing. List every path that reaches the same result, and check that each one calls H.

## When a check comes back clean

- **An empty result is not a pass.** A tool that never started also prints nothing. Make the check print how many items it read. Do not hide stderr.
- **Read the right exit code.** `cmd | tail` returns the exit code of `tail`. Use `set -o pipefail`, or run the command alone.
- **Run the gate that CI runs.** From `engine/`, in full, without `-p`:

  ```bash
  cargo fmt -- --check
  cargo clippy --all-targets --all-features -- -D warnings
  cargo nextest run --all-features
  ```

  `-p <crate>` is fine while you work. It skips the tests of every other crate, and the CLI's end-to-end tests are in `engine/rocky/tests/`.
- **Know which binary ran.** Most POC scripts call `rocky` from `$PATH`, which can be an older release. Before you call a feature broken, run `rocky --version` and repeat the command with your own build. Some `run.sh` files do not stop on an error, so exit 0 is not proof. Read the output.

## When you write a test

- **Break the code and watch the test fail.** `scripts/mutation-check.sh` does this and restores the file. Exit 0 means the test failed on the broken code, which is what you want. Exit 1 means it still passed. Commit first: it refuses a dirty worktree. Do not undo a trial edit with `git restore`, because that also deletes your uncommitted work in the file.
- **Break the place where the code is used, not a constant.** A test that reads the same constant changes with it, and still passes.
- **If the test passes with the fix removed, look for a second guard.** Another check on the same condition can hide the missing one. Or the test never built the state it names.
- **Test what a guard accepts, not only what it refuses.** A guard that refuses everything passes every refusal test.
- **Let the real producer feed the real consumer.** When two parts exchange a string or JSON, one test must pass the producer's own output to the consumer. A payload typed by hand only proves what its author believed.
- **Run the SQL.** A test that compares SQL text cannot see that the warehouse refuses it. For DuckDB, run it on `DuckDbConnector::in_memory()` and check the rows. For other warehouses, add an `#[ignore]` live test.

## When you add a guard or a helper

- **Put the guard where the work runs.** `rocky apply` can run a saved plan that an older version wrote. A guard that exists only where the plan is built does not see it. `run_promote_apply` in `rocky-cli/src/commands/branch.rs` checks again at apply time.
- **Prove that production code calls it.** `git grep -n "<fn name>" -- engine` must show a caller outside the tests. Add a test that goes through the real command and fails when that call is removed.
- **Before you make a shared function stricter, read its tolerant callers.** Look for `if let Ok(..)`, `.ok()`, `let Ok(..) = .. else` and `unwrap_or_default()`. A caller that used a partial result now gets nothing, and may skip a safety check.

## Related

- [`AGENT_REVIEW.md`](../../../AGENT_REVIEW.md): what a reviewer looks for, and the test evidence a core change needs.
- `rocky-codegen` and `rocky-test-fixtures`: mistakes specific to generated files and fixtures.
