#!/bin/bash
# Agent environment setup, usable by any agent client or CI-like container.
#
#   bash scripts/setup-agent-tools.sh
#
# Run it from your agent's setup or session-start step. The Claude Code hook
# .claude/hooks/session-start.sh calls it in cloud sessions.
#
# Installs the two tools AGENTS.md and the justfile assume but many agent
# containers lack: `just` (the monorepo task runner) and `cargo-nextest`
# (what engine-ci.yml runs). Versions are pinned and checksum-verified.
#
# It always exits 0: a failed install prints a warning, and the
# fallback in AGENTS.md ("run the commands inside the justfile recipe
# directly") still applies. It does not enable .git-hooks/: pre-push runs a
# cold clippy build, which is too slow for an agent's `git push`. It does
# install the commit-msg leak check alone (scripts/install-leak-hook.sh).
#
# When git's author identity is an agent's, it sets the clone's identity to
# the GitHub account `gh` is signed in as. A squash merge credits every commit
# author as a co-author on public main, so agent-authored commits leak an
# agent trailer (attribution-gate.yml refuses them).
#
# To bump a tool: change its version, download the x86_64 Linux tarball from
# the URL below, take `sha256sum` of it, cross-check it against the
# publisher's checksum file, and replace the SHA256 value.
set -uo pipefail

warn() { echo "setup-agent-tools: $*" >&2; }

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# Runs on every platform, before the tool installs below.
setup_git_leak_guards() {
  if ! git -C "$REPO_ROOT" rev-parse --git-dir >/dev/null 2>&1; then
    return
  fi
  (cd "$REPO_ROOT" && bash scripts/install-leak-hook.sh) \
    || warn "could not install the commit-msg leak check"

  local ident
  ident="$(git -C "$REPO_ROOT" var GIT_AUTHOR_IDENT 2>/dev/null || true)"
  if ! printf '%s' "$ident" | grep -qiE 'claude|anthropic'; then
    return
  fi
  local login id name
  if command -v gh >/dev/null 2>&1 \
    && login="$(gh api user --jq .login 2>/dev/null)" && [ -n "$login" ] \
    && id="$(gh api user --jq .id 2>/dev/null)" && [ -n "$id" ]; then
    name="$(gh api user --jq '.name // .login' 2>/dev/null)"
    git -C "$REPO_ROOT" config user.name "${name:-$login}"
    git -C "$REPO_ROOT" config user.email "${id}+${login}@users.noreply.github.com"
    echo "setup-agent-tools: git identity set to the GitHub account $login"
  else
    warn "git author is an agent identity and gh cannot name the owner;"
    warn "set git user.name and user.email to the owner's GitHub identity"
    warn "before committing (attribution-gate.yml refuses agent authors)"
  fi
}
setup_git_leak_guards

# The pinned tarballs are x86_64 Linux builds.
if [ "$(uname -sm)" != "Linux x86_64" ]; then
  echo "setup-agent-tools: not Linux x86_64, skipping tool install" >&2
  exit 0
fi

JUST_VERSION="1.40.0"
JUST_SHA256="181b91d0ceebe8a57723fb648ed2ce1a44d849438ce2e658339df4f8db5f1263"
NEXTEST_VERSION="0.9.140"
NEXTEST_SHA256="4ee9aaa0d0171a985a5d0eb735b87355894c1c455972e9674fb9fdbd1387c9a3"

BIN_DIR="${CARGO_HOME:-$HOME/.cargo}/bin"
mkdir -p "$BIN_DIR"
CALLER_PATH="$PATH"
export PATH="$BIN_DIR:$PATH"

# install_tool NAME VERSION_CMD WANT URL SHA256 MEMBER
install_tool() {
  local name="$1" have_cmd="$2" want="$3" url="$4" sha="$5" member="$6"
  # Never replace a copy that is already installed, whatever its version: on
  # a developer machine it may be newer than the pin. Only a missing tool is
  # installed.
  local have
  have="$(bash -c "$have_cmd" 2>/dev/null | head -n1)"
  if [ -n "$have" ]; then
    case "$have" in
      "$want"|"$want "*) ;;
      *) warn "$name: found '$have', leaving it (pin is '$want')" ;;
    esac
    return 0
  fi
  local tmp
  tmp="$(mktemp -d)" || { warn "$name: mktemp failed"; return 0; }
  if ! curl -sSLf --retry 3 --max-time 120 -o "$tmp/pkg.tgz" "$url"; then
    warn "$name: download failed ($url)"; rm -rf "$tmp"; return 0
  fi
  if ! echo "$sha  $tmp/pkg.tgz" | sha256sum -c --status; then
    warn "$name: checksum mismatch, not installing"; rm -rf "$tmp"; return 0
  fi
  if tar -xzf "$tmp/pkg.tgz" -C "$tmp" "$member" && install -m 0755 "$tmp/$member" "$BIN_DIR/$member"; then
    echo "setup-agent-tools: installed $want"
  else
    warn "$name: unpack failed"
  fi
  rm -rf "$tmp"
  return 0
}

install_tool just "just --version" "just $JUST_VERSION" \
  "https://github.com/casey/just/releases/download/${JUST_VERSION}/just-${JUST_VERSION}-x86_64-unknown-linux-musl.tar.gz" \
  "$JUST_SHA256" just

install_tool cargo-nextest "cargo nextest --version" "cargo-nextest $NEXTEST_VERSION" \
  "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-${NEXTEST_VERSION}/cargo-nextest-${NEXTEST_VERSION}-x86_64-unknown-linux-gnu.tar.gz" \
  "$NEXTEST_SHA256" cargo-nextest

# Persist PATH for the agent's later shells. AGENT_ENV_FILE is generic;
# CLAUDE_ENV_FILE is what Claude Code provides to SessionStart hooks.
env_file="${AGENT_ENV_FILE:-${CLAUDE_ENV_FILE:-}}"
line="export PATH=\"$BIN_DIR:\$PATH\""
if [ -n "$env_file" ]; then
  grep -qxF "$line" "$env_file" 2>/dev/null || echo "$line" >> "$env_file"
else
  case ":$CALLER_PATH:" in *":$BIN_DIR:"*) ;; *) echo "setup-agent-tools: add $BIN_DIR to PATH: $line" >&2 ;; esac
fi
exit 0
