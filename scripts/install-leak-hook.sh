#!/usr/bin/env bash
# Install the commit-msg leak check (.git-hooks/commit-msg) into the active
# hooks directory, without turning on the other .git-hooks/ (pre-push runs a
# cold clippy build).
#
#   bash scripts/install-leak-hook.sh      # or: just install-leak-hook
#
# It writes a small shim, not a copy. The shim runs the commit-msg hook of
# whichever worktree is committing, so every worktree of a clone shares one
# install and always runs its own branch's patterns. A worktree on a branch
# that predates the hook prints a warning and commits.
#
# Idempotent. Refuses to overwrite a commit-msg hook it did not write.
# Exits 0 when the hook is installed or already active, 1 otherwise.
set -uo pipefail

readonly MARKER="rocky-leak-hook-shim"

if ! hooks_dir="$(git rev-parse --path-format=absolute --git-path hooks 2>/dev/null)"; then
    echo "install-leak-hook: not inside a git repository" >&2
    exit 1
fi
root="$(git rev-parse --show-toplevel)"

# core.hooksPath already points at .git-hooks/: the hook is active as is.
if [[ "$hooks_dir" == "$root/.git-hooks" ]]; then
    echo "install-leak-hook: core.hooksPath is .git-hooks; commit-msg is already active"
    exit 0
fi

# Write only into this clone's own hooks directory. A global core.hooksPath
# points somewhere every repository shares; installing there would run this
# repository's check in all of them.
common_hooks="$(git rev-parse --path-format=absolute --git-common-dir)/hooks"
if [[ "$hooks_dir" != "$common_hooks" ]]; then
    echo "install-leak-hook: core.hooksPath points at $hooks_dir, outside this clone;" >&2
    echo "  not installing. Run 'just install-hooks' to use .git-hooks/ instead." >&2
    exit 1
fi

target="$hooks_dir/commit-msg"
if [[ -e "$target" ]] && ! grep -q "$MARKER" "$target"; then
    echo "install-leak-hook: $target exists and is not ours; not overwriting" >&2
    exit 1
fi

mkdir -p "$hooks_dir"
cat > "$target" <<SHIM
#!/usr/bin/env bash
# $MARKER: installed by scripts/install-leak-hook.sh. Runs the commit-msg
# hook of the worktree that is committing.
hook="\$(git rev-parse --show-toplevel)/.git-hooks/commit-msg"
if [ -f "\$hook" ]; then
    exec bash "\$hook" "\$@"
fi
echo "commit-msg: .git-hooks/commit-msg is missing on this branch; leak check skipped" >&2
exit 0
SHIM
chmod +x "$target"
echo "install-leak-hook: installed $target"
