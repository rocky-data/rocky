#!/usr/bin/env python3
"""Compute the two merge checks of open pull requests: `Review verdict` and `Held for the maintainer`.

    merge_checks.py [--pr N]                dry run: reads only, prints the results of one pull request or of all open ones
    merge_checks.py [--pr N] --write        also writes the check runs, always `neutral`

`decide()` holds the whole table of results. Every gap in the facts is a reason to hold.
Nothing from the pull request is checked out, built or run: its git objects are only compared.
Titles, bodies, comments and branch names never reach the output. It holds numbers, SHAs, paths of
safe characters, and the fixed words of this file.
"""
import argparse
import itertools
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]  # git prints some paths relative to the folder it runs in
REPO = "rocky-data/rocky"
OWNER_ID = 15011339  # the maintainer's account; an id stays when a login changes
DEPENDABOT_ID = 49699333
ACTIONS_APP_ID = 15368
REVIEW, HELD = "Review verdict", "Held for the maintainer"
EXTERNAL_ID = "merge-checks"  # marks the check runs that this script wrote
HOLD_LABELS = {"blocked-decision", "needs-hugo"}
MAX_FILES, MAX_CLOSED_ISSUES = 3000, 30
RUN_SECONDS = 480  # no new work after this; the workflow's own time limits are longer
RECENT = timedelta(minutes=30)  # longer than any run, see choose()
CHANGELOG = "engine/CHANGELOG.md"

HELD_PATH = re.compile(
    r"^(engine/install\.(sh|ps1)"  # served from main by the install line of the README
    # What agents read or run.
    r"|(.*/)?(AGENTS|CLAUDE|CLAUDE\.local|GEMINI|AGENT_REVIEW)\.md"
    r"|(.*/)?\.(agents|claude|cursor|codex)/.*|(.*/)?\.mcp\.json|(.*/)?\.vscode/tasks\.json"
    # What judges a pull request, or runs on a maintainer's machine.
    r"|\.git-hooks/.*|\.github/.*|(.*/)?CODEOWNERS|(docs/)?scripts/.*|justfile)$",
    re.S | re.I,
)
MANIFEST = re.compile(
    r"^(engine/(.*/)?Cargo\.toml|sdk/python/pyproject\.toml|integrations/dagster/pyproject\.toml|editors/vscode/package\.json)$"
)
VERSION_LINE = re.compile(r"""^[+-]\s*["']?(\w+\.)*version["']?\s*[=:]""", re.M)
RELEASE_TITLE = re.compile(r"^(chore(\([^)]*\))?!?:.*\b(releases?|cut)\b|releases?\b)", re.I)
RELEASE_BRANCH = re.compile(r"release|(^|[-/_.])cut([-/_.]|$)", re.I)
CLOSES = re.compile(
    r"\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?):?\s+[\[(*_`<]*(?:https?://github\.com/)?([\w.-]+/[\w.-]+)?(?:#|/issues/|/pull/|\bGH-)(\d+)\b", re.I
)
WORK_BRANCH = re.compile(r"^(?:issue|fix)/(\d+)-", re.I)

KIND = r"(?!none\b)[a-z0-9]+(?:-[a-z0-9]+)*"
# The whole format of a review record. Nothing else is one.
RECORD = re.compile(rf"Verdict: (CLEAN|BLOCK|CLEAN with nits) \u00b7 ruling: (none|{KIND}(?:, {KIND})*)\nHead ([0-9a-f]{{40}})(?:\n(?:[ \t]*\n|Reviewer:|Rests on:|[ \t]*\Z)|\Z)")
MARKUP = re.compile(r"\[x\]|</?\w[^<>]*>", re.I)  # a ticked task and an HTML tag: markup that holds letters
VERDICT_LINE = re.compile(r"[\W\d_]*verdict", re.I)
RULING_LINE = re.compile(r"[\W\d_]*ruling[*_`]*:", re.I)
# A kind after `ruling:`, in any form. Reading one too many only holds the pull request. On the same line any word is
# one, also after `none,`. After a line break, or after `none` and another separator, only a known kind is.
GAP, WRAP = r"[ \t*_`\"'(\[]*", r"[ \t*_`>-]*(?:\n[ \t*_`>-]*)?"
NAMED_KIND = re.compile(
    rf"\bruling[*_`]*:(?:{GAP}(?:none{GAP},{GAP})?(?!none\b)\w"
    rf"|{WRAP}(?:none{WRAP}(?:[,;/+&|]|\b(?:and|or|plus|but)\b){WRAP})?(?:behaviou?r|schema|persisted|security|public[- ]api)\b)",
    re.I,
)
SECOND_VERDICT = re.compile(r"\bverdict[\W_]{1,10}(?:clean|block)\b", re.I)  # anywhere in a line
LOOSE_BLOCK = re.compile(r"[\W\d_]*verdict[\W_]*block", re.I)  # the start of a line
ANY_SHA = re.compile(r"(?<![0-9a-f])[0-9a-f]{40}(?![0-9a-f])", re.I)
VERDICT_LIKE = re.compile(r"verdict.{0,40}?[:\u2013\u2014-]", re.I | re.S)
SAFE_PATH = re.compile(r"[\w./+-]{1,200}", re.A)
SHA = re.compile(r"[0-9a-f]{40}")


class Unread(Exception):
    """A read failed. The message is one of the fixed names in this file."""


class Missing(Unread):
    """GitHub answered that the thing does not exist."""


# ---- facts from text ----


def parse_record(body):
    """One comment as {word, sha, ruling, blocks, blocked}, or None for an ordinary comment.

    `word` is CLEAN, BLOCK or None. None is an unclear record: a verdict in another form, or a second verdict beside
    a proper one. It counts as the newest record, so the check waits. `blocks` is True when the first verdict line says
    BLOCK, in any form: a slip in the form, or a second verdict later, never ends a BLOCK. `blocked` holds the commit
    that a proper BLOCK names, and every full SHA of another one: a base can stand before the head there, and a commit
    of main never matches. `ruling` is True when the comment names a kind, in any form: a record in an older form still
    holds the pull request.
    """
    body = (body or "").replace("\r\n", "\n")
    match = RECORD.match(body)
    ruling = bool(NAMED_KIND.search(body))
    lines = [MARKUP.sub("", line) for line in body.split("\n")]
    first = next((line for line in lines if VERDICT_LINE.match(line) and not line.lstrip().startswith(">")), "")
    blocks = bool(LOOSE_BLOCK.match(first))
    block = {"blocks": blocks, "blocked": ({match[3]} if match else {sha.lower() for sha in ANY_SHA.findall(body)}) if blocks else set()}
    if match:
        # Quoted lines are the words of another text. A line in a code block or an HTML comment counts.
        second = any(VERDICT_LINE.match(line) or SECOND_VERDICT.search(line) for line in lines[1:] if not line.lstrip().startswith(">"))
        return {"word": None if second else match[1][:5], "sha": match[3], "ruling": ruling, **block}
    if ruling or blocks or VERDICT_LIKE.search(body) or any(map(RULING_LINE.match, lines)):
        return {"word": None, "sha": None, "ruling": ruling, **block}
    return None


def read_records(comments):
    """The newest review record, the commits that any record blocks (None for a BLOCK without a readable commit), and
    whether any record names a ruling kind. Only the
    maintainer's comments count. An edit makes a record newer only when it does not say CLEAN: an edit must never let an
    old CLEAN win over a later BLOCK."""
    records = [(c["created_at" if record["word"] == "CLEAN" else "updated_at"], record)
               for c in comments if account(c) == OWNER_ID and (record := parse_record(c["body"]))]  # fmt: skip
    # Two in the same second: the stricter one counts.
    _, last = max(records, key=lambda r: (r[0], ["CLEAN", None, "BLOCK"].index(r[1]["word"])), default=(None, {"word": None, "sha": None}))
    return {"word": last["word"], "sha": last["sha"], "ruling": any(record["ruling"] for _, record in records),
            "blocked": sorted({sha for _, record in records if record["blocks"] for sha in record["blocked"] or {None}}, key=str)}  # fmt: skip


def keeps_lines(before, after):
    """True when every line of the list `before` is in the list `after`, in the same order."""
    rest = iter(after)
    return all(line in rest for line in before)


def closed_issues(texts, branch):
    """Numbers of the issues that a merge closes. GitHub ignores a negation, and so does this."""
    found = {int(n) for text in texts for repo, n in CLOSES.findall(text or "") if repo.lower() in ("", REPO)}
    match = WORK_BRANCH.match(branch or "")
    return found | ({int(match[1])} if match else set())


def bumps_a_version(paths, patches):
    """True or False, or None when the patch of a changed manifest is missing or has no lines."""
    bumped = False
    for path in filter(MANIFEST.match, paths):
        patch = patches.get(path)
        if not patch or "\n@@ " not in patch:
            return None
        bumped = bumped or bool(VERSION_LINE.search(patch))
    return bumped


def names_a_release(title, branch):
    return bool(RELEASE_TITLE.search(title or "") or RELEASE_BRANCH.search(branch or ""))


def show(path):
    return path if SAFE_PATH.fullmatch(path) else "a path with unusual characters"


# ---- the table of results ----


def decide(facts):
    """{check name: (state, [notes])} with state `pass`, `fail` or `waiting`. The only place that decides."""
    holds = [f"could not read {name}" for name in facts["unread"]]
    paths = facts["paths"]
    if paths is not None and (len(paths) >= MAX_FILES or facts["changed_files"] >= MAX_FILES):
        holds.append(f"{MAX_FILES} or more changed files")
    if not paths:
        holds.append("the list of changed files is empty or missing")
    held = [p for p in paths or [] if HELD_PATH.match(p)]
    holds += [f"changes {show(p)}" for p in held[:5]]
    if len(held) > 5:
        holds.append(f"changes {len(held) - 5} more held paths")
    if facts["links"]:  # it can put a held folder or file in place under a path that is not held
        holds.append(f"{show(facts['links'][0])} is a symbolic link or a submodule")
    if facts["release"] is not False:
        holds.append("a release" if facts["release"] else "cannot tell if it is a release")
    if facts["author"] != OWNER_ID:
        holds.append("written by another account")
    if facts["head_repo"] != REPO:
        holds.append("comes from a fork")
    if facts["breaking"]:
        holds.append("the title marks a breaking change")
    if facts["base"] != "main":
        holds.append("the base branch is not main")
    if facts["same_head"]:
        holds.append(facts["same_head"])
    holds += [f"has the label {name}" for name in sorted(HOLD_LABELS & facts["labels"])]
    holds += [f"closes #{n}, which has a label that holds" for n in sorted(facts["waiting_issues"])]
    if None in facts["blocked"]:
        holds.append("a review that blocks names no commit with its full SHA: correct that comment")
    if facts["misplaced"]:
        holds.append("the merge would put a changelog entry under a released version: update the branch and move the entry")
    if facts["ruling"]:
        holds.append("a review names a ruling that the maintainer decides")

    word = facts["word"] if facts["covers"] is True else None
    if facts["changes_requested"]:
        review = ("fail", ["the maintainer requested changes"])
    elif word == "BLOCK":
        review = ("fail", ["a review of this change blocks"])
    elif word == "CLEAN":
        review = ("pass", ["not decided"] if facts["ruling"] else [])
    elif facts["author"] == DEPENDABOT_ID:
        review = ("pass", ["not decided: not reviewed"])
    else:
        review = ("waiting", [])
    return {REVIEW: review, HELD: ("fail", holds) if holds else ("pass", [])}


def payload(state, notes, head):
    """The body of one check run. It is always `neutral`; the title says what the check would do."""
    title = {"pass": "would pass", "fail": "would block", "waiting": "waiting for a review"}[state] + (f": {notes[0]}" if notes else "")
    if len(notes) > 1:
        title += f" (and {len(notes) - 1} more)"
    summary = "\n".join([f"- {note}" for note in notes] + [f"- evaluated at {head}", "", "Report only: this check blocks nothing."])
    return {"output": {"title": title, "summary": summary}, "external_id": EXTERNAL_ID, "status": "completed", "conclusion": "neutral"}


# ---- requests and git ----

deadline = float("inf")  # main() sets it
used = {"requests": 0, "left": {}}  # `left`: x-ratelimit-remaining of each budget


def request(method, path, what, body=None):
    """(the JSON answer, True when there is a next page), after at most three tries."""
    command = ["gh", "api", "-i", "--method", method, path] + (["--input", "-"] if body else [])
    for attempt in range(3):
        if attempt:
            time.sleep(3 * attempt)
        if time.monotonic() >= deadline:
            break
        used["requests"] += 1
        try:
            out = subprocess.run(command, input=json.dumps(body).encode() if body else None, capture_output=True, timeout=60)
            head, _, text = out.stdout.decode().replace("\r\n", "\n").partition("\n\n")
            headers = dict(re.findall(r"^([\w-]+): (.*)$", head.lower(), re.M))
            used["left"][headers.get("x-ratelimit-resource", "?")] = headers.get("x-ratelimit-remaining", "?")
            if re.match(r"http/\S+ (404|410)\b", head, re.I):
                raise Missing(what)
            if out.returncode == 0:
                return json.loads(text), 'rel="next"' in headers.get("link", "")
        except (subprocess.TimeoutExpired, ValueError):
            continue
    raise Unread(what)


def read_all(path, what, key=None):
    """Every page of a list. `key`: the name of the list in the answer, None when the answer is the list."""
    items = []
    for page in itertools.count(1):
        answer, more = request("GET", f"repos/{REPO}/{path}per_page=100&page={page}", what)
        items += answer[key] if key else answer
        if not more:
            return items


def git(*args, what, accept=(0,)):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "LC_ALL": "C"}
    if time.monotonic() >= deadline:
        raise Unread(what)
    try:
        out = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, timeout=60, env=env)
    except subprocess.TimeoutExpired:
        raise Unread(what) from None
    if out.returncode not in accept:
        raise Unread(what)
    return out.stdout


DIFF = ("diff", "-U0", "--no-ext-diff", "--no-textconv", "--no-color")


def fetch(ref, what):
    """Fetch one ref or commit as objects only: no branch moves and no file is checked out."""
    git("fetch", "--quiet", "--no-tags", "--no-recurse-submodules", "origin", ref, what=what)


def merge_base(main, sha, what):
    return git("merge-base", main, sha, what=what).decode().strip()


def heading(line):
    return re.match(rb"##[ \t]", line) is not None


def changelog_change(start, end, what):
    """What `end` changes in engine/CHANGELOG.md against `start`: (any change, added lines, removed lines, the added
    lines that are in the section of a released version). Blank lines do not count."""
    diff = git(*DIFF, "--no-renames", "--text", start, end, "--", f":(top,literal){CHANGELOG}", what=what)
    hunks = diff.partition(b"\n@@ ")[2]
    added, removed, number = {}, [], 0  # `added`: line number in the new file -> text
    for line in (b"@@ " + hunks).split(b"\n") if hunks else []:
        if line.startswith(b"@@ "):
            number = int(re.match(rb"@@ -\S+ \+(\d+)", line)[1])
        elif line.startswith(b"+"):
            added[number] = line[1:]
            number += 1
        elif line.startswith(b"-") and line[1:].strip():
            removed.append(line[1:])
    added = {n: line for n, line in added.items() if line.strip()}
    text = git("cat-file", "blob", f"{end}:{CHANGELOG}", what=what) if added else b""
    section, released = b"", []
    for n, line in enumerate(text.split(b"\n"), 1):
        section = line.lower() if heading(line) else section
        if n in added and section and not re.match(rb"##[ \t]+\[unreleased\]", section):
            released.append(line)
    return bool(diff), list(added.values()), removed, released


def changelog_grew(main, head, reviewed, what):
    """True when engine/CHANGELOG.md is a regular file that keeps every line the reviewed change added to it, the head
    removes no more lines of main than the reviewed change did, and no release heading came after the review. An entry
    that was under `## [Unreleased]` must still be there: a merge of main after a release can leave it under the
    released version."""
    (before, added, removed, released), (after, added_now, removed_now, released_now) = (
        changelog_change(merge_base(main, sha, what), sha, what) for sha in (reviewed, head))  # fmt: skip
    if not before and not after:
        return True
    if not git("ls-tree", head, "--", CHANGELOG, what=what).startswith(b"100644 blob "):
        return False
    text = git("cat-file", "blob", f"{head}:{CHANGELOG}", what=what)
    return (removed == removed_now and released == released_now and keeps_lines(added, text.split(b"\n"))
            and list(filter(heading, added)) == list(filter(heading, added_now)))  # fmt: skip


def merge_misplaces_an_entry(main, head, what):
    """True when the merge into main would put a changelog entry under a released version, and the change itself does
    not. That happens when main was released after the branch last took main in."""
    start = merge_base(main, head, what)
    if start == main:
        return False
    tree, conflicts = merged(head, main, what)
    # GitHub refuses a merge with a conflict.
    return not conflicts and changelog_change(main, tree, what)[3] != changelog_change(start, head, what)[3]


def merged(one, other, what):
    """(the tree of a merge of two commits, the set of files with a conflict)"""
    # Exit 1 is a conflict.
    out = git("merge-tree", "--write-tree", "-z", "--name-only", "--no-messages", one, other, what=what, accept=(0, 1))
    tree, *conflicts = [part.decode("utf-8", "replace") for part in out.split(b"\0") if part]
    if not SHA.fullmatch(tree):
        raise Unread(what)
    return tree, set(conflicts)


def same_place(start, head, reviewed, what, exact=False):
    """True when a clean merge of `start`, the point of main that the head has, into the reviewed commit gives the files
    of the head, changelog aside. `exact`: the changelog counts too, unless the merge has a conflict in it."""
    tree, conflicts = merged(reviewed, start, what)
    differ = git("diff", "--name-only", "-z", "--no-renames", tree, head, what=what).decode("utf-8", "replace").split("\0")
    return conflicts | set(differ) - {""} <= (conflicts & {CHANGELOG} if exact else {CHANGELOG})


def covers(main, head, reviewed, exact=False):
    """True when a record for `reviewed` speaks for `head`: the same commit, or the same change in the same place.
    `exact`: new changelog lines end it too. A BLOCK ends with any fix, a CLEAN does not end with an entry."""
    if reviewed in (None, head):
        return reviewed == head
    what = "the reviewed commit"
    fetch(reviewed, what)
    base, start = merge_base(main, reviewed, what), merge_base(main, head, what)
    # A commit of main is no change. A review on a newer main than the head has did not see the head's own difference.
    if base == reviewed or merge_base(start, reviewed, what) != base:
        return False
    if exact:
        return same_place(start, head, reviewed, what, exact=True)
    return same_place(start, head, reviewed, what) and changelog_grew(main, head, reviewed, what)


def same_change(main, one, other):
    """True when two commits hold the same change, each on its own point of main. Every file counts, the changelog too."""
    return covers(main, one, other, exact=True) or covers(main, other, one, exact=True)


# ---- facts from GitHub ----


def linked(number):
    """What one GraphQL read gives: the issues that a merge closes (with links that no text shows), two counts, and
    whether the maintainer's last review requests changes. A dismissed review has another state."""
    what = "the linked issues"
    fields = ("changedFiles comments{totalCount} latestOpinionatedReviews(first:100){totalCount nodes{state author{... on User{databaseId}}}} "
              "closingIssuesReferences(first:50){totalCount nodes{number repository{nameWithOwner} labels(first:100){totalCount nodes{name}}}}")  # fmt: skip
    owner, name = REPO.split("/")
    # GitHub takes a query only as a POST. It changes nothing.
    answer, _ = request("POST", "graphql", what, {"query": f'{{repository(owner:"{owner}",name:"{name}"){{pullRequest(number:{number}){{{fields}}}}}}}'})
    try:
        pr = answer["data"]["repository"]["pullRequest"]
        issues, reviews = pr["closingIssuesReferences"], pr["latestOpinionatedReviews"]
        if answer.get("errors") or any(part["totalCount"] > len(part["nodes"]) for part in [issues, reviews] + [n["labels"] for n in issues["nodes"]]):
            raise Unread(what)
        return {
            "waiting": {n["number"] for n in issues["nodes"] if HOLD_LABELS & label_names(n)},
            "read": {n["number"] for n in issues["nodes"] if n["repository"]["nameWithOwner"].lower() == REPO},
            "changes_requested": any(r["state"] == "CHANGES_REQUESTED" and (r["author"] or {}).get("databaseId") == OWNER_ID for r in reviews["nodes"]),
            "comments": pr["comments"]["totalCount"], "files": pr["changedFiles"],
        }  # fmt: skip
    except (KeyError, TypeError):
        raise Unread(what) from None


def label_names(item):
    labels = item["labels"]
    return {label["name"].lower() for label in (labels["nodes"] if isinstance(labels, dict) else labels)}


def from_here(pr):
    return (pr["head"]["repo"] or {}).get("full_name") == REPO


def account(item):
    return (item["user"] or {}).get("id")


def twins(pr, rows):
    """The other open pull requests with the same head. They share one pair of check runs."""
    return [r for r in rows if r["head"]["sha"] == pr["head"]["sha"] and r["number"] != pr["number"]]


def gather(pr, rows):
    """Every fact that decide() needs. A failed read is named in `unread`; its facts stay on the holding side.
    `rows`: the open pull requests."""
    head, number, author, others = pr["head"]["sha"], pr["number"], account(pr), twins(pr, rows)
    facts = {
        "unread": [], "paths": None, "links": [], "changed_files": 0, "release": None, "breaking": "!:" in (pr["title"] or ""), "author": author,
        "head_repo": (pr["head"]["repo"] or {}).get("full_name"), "base": pr["base"]["ref"], "labels": label_names(pr), "waiting_issues": set(),
        "same_head": "" if not others else "another open pull request has the same head" if all(map(from_here, others)) else "an open pull request from a fork has the same head",
        "word": None, "sha": None, "covers": None, "blocked": [], "misplaced": False, "ruling": False, "changes_requested": False,
    }  # fmt: skip
    messages, main, links = "", None, None

    def step(read):
        try:
            read()
        except Unread as error:
            facts["unread"].append(str(error))

    def links_and_counts():
        nonlocal links
        links = linked(number)
        facts.update(changed_files=links["files"], waiting_issues=links["waiting"], changes_requested=links["changes_requested"])

    def records():
        comments = read_all(f"issues/{number}/comments?", "the comments")
        if links and len(comments) < links["comments"]:
            raise Unread("the comments")
        facts.update(read_records(comments))

    def files():
        nonlocal messages, main
        what = "the changed files"
        fetch("refs/heads/main", what)
        tip = git("rev-parse", "FETCH_HEAD", what=what).decode().strip()
        fetch(head, what)
        start = merge_base(tip, head, what)
        # Without rename detection, a renamed file shows its old and its new path.
        # Each file gives two parts: `:<old mode> <new mode> <old blob> <new blob> <status>` and its path.
        parts = git("diff", "--raw", "-z", "--no-renames", start, head, what=what).decode("utf-8", "replace").split("\0")[:-1]
        paths = parts[1::2]
        facts["links"] = [path for entry, path in zip(parts[::2], paths) if entry.split()[1] in ("120000", "160000")]
        patches = {p: git(*DIFF, "--no-renames", "--text", start, head, "--", f":(top,literal){p}", what="a release manifest").decode("utf-8", "replace")
                   for p in paths if MANIFEST.match(p)}  # fmt: skip
        messages = git("log", "--format=%B", f"{start}..{head}", what="the commit messages").decode("utf-8", "replace")
        main, facts["paths"] = tip, paths
        facts["release"] = True if names_a_release(pr["title"], pr["head"]["ref"]) else bumps_a_version(paths, patches)

    def coverage():
        if main is None:
            raise Unread("the commits to compare")
        facts["covers"] = covers(main, head, facts["sha"])
        # Two reviewers can disagree: a BLOCK stands until the change is fixed, also when a CLEAN is newer. It is compared
        # with the commit that the CLEAN names too: a changelog line after both is no fix.
        if facts["word"] == "CLEAN" and facts["covers"]:
            facts["covers"] = None  # until each BLOCK is compared
            facts["word"] = "BLOCK" if any([same_change(main, commit, sha) for sha in facts["blocked"] if sha for commit in {head, facts["sha"]}]) else "CLEAN"
            facts["covers"] = True

    def changelog():
        if main is not None:
            facts["misplaced"] = merge_misplaces_an_entry(main, head, "the changelog after a merge")

    def issues():
        # A squash merge puts the title and the commit messages on main, so they close issues too.
        numbers = closed_issues([pr["body"], pr["title"], messages], pr["head"]["ref"]) - {number} - (links["read"] if links else set())
        if len(numbers) > MAX_CLOSED_ISSUES:
            raise Unread("the closed issues")
        for n in sorted(numbers):
            try:
                if HOLD_LABELS & label_names(request("GET", f"repos/{REPO}/issues/{n}", f"issue #{n}")[0]):
                    facts["waiting_issues"].add(n)
            except Missing:  # no such issue: a merge closes nothing
                pass

    step(links_and_counts)
    step(records)
    step(files)
    step(coverage)
    step(changelog)
    if author == OWNER_ID:  # any other pull request is held already
        step(issues)
    return facts


# ---- writes ----


def written(head):
    """The check runs on this head that this script wrote."""
    rows = read_all(f"commits/{head}/check-runs?filter=all&", "the check runs", "check_runs")
    return [r for r in rows if r["external_id"] == EXTERNAL_ID and (r["app"] or {}).get("id") == ACTIONS_APP_ID]


def same(run, body):
    output = run.get("output") or {}
    return ((run["status"], run["conclusion"], output.get("title"), output.get("summary"))
            == (body["status"], body["conclusion"], body["output"]["title"], body["output"]["summary"]))  # fmt: skip


def publish(name, head, body, runs):
    """Update the check run of this name in place, so no older result stays beside it, or write the first one."""
    own, what = [r for r in runs if r["name"] == name], "the answer to a check run write"
    if not own:
        request("POST", f"repos/{REPO}/check-runs", what, {"name": name, "head_sha": head, **body})
    for run in own:
        if not same(run, body):
            request("PATCH", f"repos/{REPO}/check-runs/{run['id']}", what, body)


def write_order(results):
    """A result that does not pass is written first. A crash after it then never leaves two passes behind."""
    return sorted((REVIEW, HELD), key=lambda name: results[name][0] == "pass")


def warn(text):
    print(f"::warning::{text}")


def evaluate(pr, rows, write):
    number, head, runs = pr["number"], pr["head"]["sha"], []
    if write and not from_here(pr) and any(map(from_here, twins(pr, rows))):
        # A fork can open a pull request with the head of another one. It must not write over that result.
        print(f"#{number}: nothing to write")
        return
    try:
        facts = gather(pr, rows)
        try:
            runs = written(head)
        except Unread as error:  # then a new pair is written
            facts["unread"].append(str(error))
        for name in facts["unread"]:
            warn(f"#{number}: could not read {name}")
        results = decide(facts)
    except Exception:  # an unknown state must hold, never leave an old result in place
        warn(f"#{number}: the evaluation failed")
        results = {name: ("fail", ["the evaluation failed"]) for name in (REVIEW, HELD)}
    print(f"#{number} head {head}")
    bodies = {name: payload(state, notes, head) for name, (state, notes) in results.items()}
    for name, body in bodies.items():
        print(f"  {name}: {body['output']['title']}")
        print("".join(f"    - {note}\n" for note in results[name][1]), end="")
    if write:
        for name in write_order(results):
            publish(name, head, bodies[name], runs)


def choose(rows, number, now):
    """The pull requests to evaluate, the maintainer's first. Without a number: every open one against main.

    With a number: that one, and each one updated lately. GitHub keeps one waiting run and drops the one before it,
    so a run must also do the work of the runs that it replaced. A new or edited comment moves `updated_at`.
    """
    since = (now - RECENT).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [r for r in rows if r["base"]["ref"] == "main" and (not number or r["number"] == int(number) or r["updated_at"] >= since)]
    return sorted(rows, key=lambda r: (str(r["number"]) != number, account(r) != OWNER_ID, -r["number"]))


def run(number, write):
    rows = read_all("pulls?state=open&", "the open pull requests")
    if write or not number:
        chosen = choose(rows, number, datetime.now(timezone.utc))
    else:
        chosen = [request("GET", f"repos/{REPO}/pulls/{number}", "the pull request")[0]]  # a dry run also takes a closed one
    for pr in chosen:
        if time.monotonic() >= deadline:
            warn("out of time: the other pull requests keep their old results until the next run")
            break
        try:
            evaluate(pr, rows, write)
        except Exception as error:  # one pull request never stops the others
            warn(f"#{pr['number']}: {problem(error)}, so an old result can stay until the next run")


def problem(error):
    """Fixed words only: the text of another exception could hold text of the pull request."""
    return f"could not read {error}" if isinstance(error, Unread) else "the run failed"


def main():
    global deadline
    parser = argparse.ArgumentParser(description="Compute the merge checks of open pull requests.")
    parser.add_argument("--pr", default="", help="a pull request number; empty means every open one")
    parser.add_argument("--mode", choices=("report", "enforce"), default="report")
    parser.add_argument("--write", action="store_true", help="write the check runs; without it nothing is written")
    args = parser.parse_args()
    if args.mode != "report":
        print("::error::enforce mode is not built yet, so nothing ran. Set MODE back to report")
        return 2
    if not re.fullmatch(r"[0-9]{0,9}", args.pr):
        print("::error::--pr takes a number")
        return 2
    deadline = time.monotonic() + RUN_SECONDS
    try:
        run(args.pr, args.write)
    except Exception as error:  # a failed run must not turn main red; the timer tries again
        warn(f"{problem(error)}, so every old result stays until the next run")
    print(f"API requests: {used['requests']}. x-ratelimit-remaining: {', '.join(f'{k} {v}' for k, v in sorted(used['left'].items())) or 'unknown'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
