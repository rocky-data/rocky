#!/usr/bin/env bash
#
# Pin .git-hooks/commit-msg and scripts/install-leak-hook.sh end to end, in a
# throwaway repository: the installed shim, the worktree fallback, the staged
# home-directory check, environment identities and the installer's refusals.
# attribution-gate.test.sh pins the patterns; this pins the wiring.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
readonly SCRIPT_DIR
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
readonly REPO_ROOT

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# Fixture strings are assembled from pieces so this file does not itself
# trip a scan for attribution lines.
readonly C="Claude"

# A fake home with regex metacharacters: the hook must match it literally.
FAKE_HOME="$WORK/home.x+y"
mkdir -p "$FAKE_HOME"

export GIT_CONFIG_GLOBAL="$WORK/gitconfig" GIT_CONFIG_NOSYSTEM=1
unset GIT_AUTHOR_NAME GIT_AUTHOR_EMAIL GIT_COMMITTER_NAME GIT_COMMITTER_EMAIL
git config --global user.name "Alice"
git config --global user.email "1+alice@users.noreply.github.com"
git config --global init.defaultBranch main

repo="$WORK/repo"
git init -q "$repo"
mkdir -p "$repo/scripts" "$repo/.git-hooks"
cp "$REPO_ROOT/scripts/attribution_gate.sh" "$REPO_ROOT/scripts/install-leak-hook.sh" "$repo/scripts/"
cp "$REPO_ROOT/.git-hooks/commit-msg" "$repo/.git-hooks/"
git -C "$repo" add -A
git -C "$repo" commit -q --no-verify -m "init"

pass=0
expect() {
    local name="$1" want="$2" got
    shift 2
    set +e
    "$@" > "$WORK/out" 2>&1
    got=$?
    set -e
    if [[ "$got" -ne "$want" ]]; then
        echo "FAIL: $name: want exit $want, got $got" >&2
        sed 's/^/    /' "$WORK/out" >&2
        exit 1
    fi
    pass=$((pass + 1))
}

commit() {
    (cd "$1" && echo "$RANDOM$RANDOM" >> f && git add f \
        && HOME="$FAKE_HOME" git commit -q -m "${2:-fix: x}")
}

# --- Installer ---------------------------------------------------------------

expect "install writes the shim" 0 bash -c "cd '$repo' && bash scripts/install-leak-hook.sh"
expect "install is idempotent" 0 bash -c "cd '$repo' && bash scripts/install-leak-hook.sh"

expect "install refuses a global core.hooksPath" 1 \
    bash -c "cd '$repo' && git -c core.hooksPath='$WORK/global-hooks' rev-parse >/dev/null \
        && GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=core.hooksPath GIT_CONFIG_VALUE_0='$WORK/global-hooks' \
           bash scripts/install-leak-hook.sh"
[[ ! -e "$WORK/global-hooks/commit-msg" ]] || { echo "FAIL: wrote into a global hooks dir" >&2; exit 1; }

other="$WORK/other"
git init -q "$other"
printf '#!/bin/sh\nexit 0\n' > "$other/.git/hooks/commit-msg"
mkdir -p "$other/scripts" && cp "$repo/scripts/install-leak-hook.sh" "$other/scripts/"
expect "install refuses to overwrite a foreign hook" 1 \
    bash -c "cd '$other' && bash scripts/install-leak-hook.sh"

# --- Hook --------------------------------------------------------------------

expect "a clean commit passes" 0 commit "$repo"
expect "a co-author trailer is refused" 1 commit "$repo" "fix: x

Co-Authored-By: ${C} <noreply@anthropic.com>"

expect "an agent author from the environment is refused" 1 \
    env GIT_AUTHOR_NAME="$C" GIT_AUTHOR_EMAIL="noreply@anthropic.com" bash -c "$(declare -f commit); commit '$repo'"
expect "an agent committer from the environment is refused" 1 \
    env GIT_COMMITTER_NAME="$C" GIT_COMMITTER_EMAIL="noreply@anthropic.com" bash -c "$(declare -f commit); commit '$repo'"

expect "a staged line with the real home dir is refused" 1 \
    bash -c "cd '$repo' && echo 'see $FAKE_HOME/notes' > g && git add g && HOME='$FAKE_HOME' git commit -q -m 'fix: y'"
git -C "$repo" reset -q --hard

expect "a home-like path that differs is allowed" 0 \
    bash -c "cd '$repo' && echo 'see $WORK/homeXx+y/notes' > g && git add g && HOME='$FAKE_HOME' git commit -q -m 'fix: y'"

expect "ROCKY_SKIP_HOOKS does not skip the leak check" 1 \
    env ROCKY_SKIP_HOOKS=1 bash -c "$(declare -f commit); commit '$repo' 'see https://${C}.ai/x'"

# A worktree on a branch from before the hook existed: the shared shim warns
# and lets the commit through.
git -C "$repo" worktree add -q -b old "$WORK/old" HEAD
git -C "$WORK/old" rm -q --cached .git-hooks/commit-msg scripts/attribution_gate.sh
rm -f "$WORK/old/.git-hooks/commit-msg" "$WORK/old/scripts/attribution_gate.sh"
expect "an old branch without the hook commits with a warning" 0 commit "$WORK/old"
grep -q "leak check skipped" "$WORK/out" || { echo "FAIL: no skip warning" >&2; exit 1; }
pass=$((pass + 1))

echo "leak-hook: all $pass cases passed"
