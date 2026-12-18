#!/usr/bin/env bash
# Fail text that carries agent attribution or a private local path: a
# "Generated with/by" agent line, a session trailer, an agent co-author
# trailer, a link to an agent session site, or a path into a home directory
# or an agent scratch directory. In PR mode it also fails a commit authored
# or committed under an agent identity: GitHub's squash merge turns that
# author into a co-author trailer on main.
#
# The repository is public and squash merges copy commit messages onto
# main, where a leaked line cannot be removed without rewriting history.
# Some agent tools append these lines on their own, so a written rule is
# not enough; this gate is the backstop. See AGENTS.md "Git conventions".
#
# Callers:
#   .github/workflows/attribution-gate.yml           PR mode
#   .github/workflows/attribution-comment-gate.yml   text mode
#   .git-hooks/commit-msg                            commit mode
#
# Inputs (environment):
#   GATE_MODE     pr (default), text or commit
#   PR_TITLE      a title to check (pr and text mode; may be empty)
#   PR_BODY       a body to check (pr and text mode; may be empty)
#   COMMITS_FILE  pr mode: every commit message in the PR (required)
#                 commit mode: the message file git passes to commit-msg
#   AUTHORS_FILE  pr mode, optional: one "name <email>" line per commit
#                 author and committer
#   AUTHOR_IDENT  commit mode, optional: "name <email>" lines for the
#                 commit's author and committer
#   EXTRA_PATTERN commit mode, optional: one more extended regex to refuse,
#                 such as the user's real home directory
#
# Exit 0 when clean, 1 when a pattern matches, 2 on a usage error.
set -uo pipefail

mode="${GATE_MODE:-pr}"
case "$mode" in
    pr | commit)
        if [[ -z "${COMMITS_FILE:-}" || ! -r "${COMMITS_FILE}" ]]; then
            echo "attribution-gate: COMMITS_FILE is unset or unreadable" >&2
            exit 2
        fi
        ;;
    text) ;;
    *)
        echo "attribution-gate: unknown GATE_MODE '$mode'" >&2
        exit 2
        ;;
esac

# Extended regexes, matched case-insensitively. Built from pieces so this
# file does not itself look like an attribution line to a naive scan.
readonly CLAUDE="claude"
# Any mention of the agent's session site counts, link or bare host: the
# rule is strict on purpose, so prose that names the host fails too.
PATTERNS=(
    "${CLAUDE}\\.ai([^[:alnum:]-]|$)"
    "${CLAUDE}\\.com/${CLAUDE}-code"
    "generated[[:space:]]+(with|by)[[:space:]]+\\[?${CLAUDE}"
    "^${CLAUDE}-session:"
    "^co-authored-by:.*(${CLAUDE}|anthropic)"
    # A real checkout or agent-memory path. Placeholder paths such as
    # /Users/me/project do not match: they name neither directory.
    "/(users|home)/[^/[:space:]]+/(developer|\\.${CLAUDE})/"
    # An agent's per-session scratch directory (/tmp or /private/tmp).
    "/tmp/${CLAUDE}-"
    # An agent-memory directory, named after the home path it belongs to.
    "\\.${CLAUDE}/projects/-"
)
if [[ "$mode" == "commit" && -n "${EXTRA_PATTERN:-}" ]]; then
    PATTERNS+=("$EXTRA_PATTERN")
fi
# Agent git identities. Anchored so a person named Claude Dupont passes: the
# agent's own name alone, the Anthropic mail domain, or a known coding-agent
# bot. A squash merge credits each of them as a co-author on main.
readonly AGENT_IDENTITY="(^(${CLAUDE}|${CLAUDE} code)[[:space:]]*<|@anthropic\\.com>|copilot-swe-agent|devin-ai-integration|^cursor agent[[:space:]]*<)"

found=0
check() {
    local label="$1" text="$2" pattern hits
    for pattern in "${PATTERNS[@]}"; do
        hits="$(printf '%s\n' "$text" | grep -inE -- "$pattern" || true)"
        if [[ -n "$hits" ]]; then
            echo "::error::${label} matches /${pattern}/:"
            if [[ "$mode" == "text" ]]; then
                # Public CI logs outlive an edit of the post: print where,
                # never the leaked text itself.
                printf '%s\n' "$hits" | cut -d: -f1 | sed 's/^/    line /'
            else
                printf '%s\n' "$hits" | sed 's/^/    /'
            fi
            found=1
        fi
    done
}

identity_found=0
check_identity() {
    local label="$1" text="$2" hits
    hits="$(printf '%s\n' "$text" | grep -iE -- "$AGENT_IDENTITY" | sort -u || true)"
    if [[ -n "$hits" ]]; then
        echo "::error::${label} is an agent identity:"
        printf '%s\n' "$hits" | sed 's/^/    /'
        identity_found=1
    fi
}

case "$mode" in
    pr)
        check "PR title" "${PR_TITLE:-}"
        check "PR body" "${PR_BODY:-}"
        check "a commit message" "$(cat "$COMMITS_FILE")"
        if [[ -n "${AUTHORS_FILE:-}" ]]; then
            if [[ ! -r "$AUTHORS_FILE" ]]; then
                echo "attribution-gate: AUTHORS_FILE is unreadable" >&2
                exit 2
            fi
            check_identity "a commit author or committer" "$(cat "$AUTHORS_FILE")"
        fi
        ;;
    text)
        check "the title" "${PR_TITLE:-}"
        check "the body" "${PR_BODY:-}"
        ;;
    commit)
        # With `commit -v`, git puts a diff below a scissors line and cuts it
        # off before committing, so it cannot leak. Other `#` lines stay in:
        # `commit -m` keeps them.
        check "the commit message" "$(sed '/^# -* >8 -*$/,$d' "$COMMITS_FILE")"
        check_identity "the commit author or committer" "${AUTHOR_IDENT:-}"
        ;;
esac

if [[ "$found" -ne 0 ]]; then
    echo ""
    echo "Remove agent attribution lines, agent session links and local paths"
    echo "(AGENTS.md, Git conventions). The rule is strict: naming the session"
    echo "host in prose fails too."
    case "$mode" in
        pr) echo "Edit the PR title or body, or reword the commits, then push." ;;
        text) echo "Edit the comment, issue or review and remove the matching lines." ;;
        commit) echo "Edit the commit message and commit again." ;;
    esac
fi
if [[ "$identity_found" -ne 0 ]]; then
    echo ""
    echo "A squash merge credits every commit author on main as a co-author,"
    echo "so commits must carry the human owner's git identity. Set it, then"
    echo "re-author the commits:"
    echo "    git config user.name  '<name>'"
    echo "    git config user.email '<id>+<login>@users.noreply.github.com'"
    if [[ "$mode" == "pr" ]]; then
        echo "    git rebase --exec 'git commit --amend --no-edit --reset-author' origin/main"
        echo "    git push --force-with-lease"
    fi
fi
if [[ "$found" -ne 0 || "$identity_found" -ne 0 ]]; then
    exit 1
fi
echo "attribution-gate: clean"
