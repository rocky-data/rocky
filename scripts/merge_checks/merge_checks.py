#!/usr/bin/env python3
"""Compute the two merge checks of a pull request: `Review verdict` and `Held for the maintainer`.

    merge_checks.py pick                                        reads only; prints prs=[...], those to evaluate (EVENT_PR: only that one)
    merge_checks.py evaluate --pr N                             dry run: reads only, prints both results
    merge_checks.py evaluate --pr N --mode report --write       writes both check runs, always `neutral`
    merge_checks.py evaluate --pr N --mode enforce --write      writes both check runs with real conclusions

`decide()` holds the whole table of results. Every gap in the facts is a reason to hold.
Nothing from the pull request is checked out, built or run: its git objects are only compared.
Titles, bodies, comments and branch names never reach the output. It holds numbers, SHAs, paths of
safe characters, and the fixed words of this file.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]  # git prints some paths relative to the folder it runs in
REPO = "rocky-data/rocky"
OWNER_ID = 15011339  # the maintainer's account; an id stays when a login changes
DEPENDABOT_ID = 49699333
ACTIONS_APP_ID = 15368
REVIEW, HELD = "Review verdict", "Held for the maintainer"
EXTERNAL_ID = "merge-checks"  # marks the check runs that this script wrote
CHECK_RUNS = "the check runs"
OTHER_WRITER = "another writer used the name of a merge check on this head"
DECISION_LABEL = "blocked-decision"
MAX_FILES, MAX_CLOSED_ISSUES, MAX_PRS = 3000, 30, 250
CHANGELOG = "engine/CHANGELOG.md"

HELD_PATH = re.compile(
    r"^(engine/install\.(sh|ps1)"  # served from main by the install line of the README
    # What agents read or run.
    r"|(.*/)?(AGENTS|CLAUDE|CLAUDE\.local|GEMINI|AGENT_REVIEW)\.md"
    r"|(.*/)?\.(agents|claude|cursor|codex)/.*|(.*/)?\.mcp\.json|(.*/)?\.vscode/tasks\.json"
    r"|\.git-hooks/.*|scripts/setup-agent-tools\.sh"
    # What judges a pull request.
    r"|\.github/.*|(.*/)?CODEOWNERS|scripts/(red_team|merge_checks|tests)/.*|justfile"
    r"|scripts/(attribution_gate|changelog_gate|lint-adapter-boundary|setup-rulesets)\.sh)$",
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

RECORD_LINE = re.compile(r"^(?:[^\w>]|_)*verdict[*_`]*:", re.I)
# A verdict in another place or form. It is never clean, but it may be newer than a clean one.
LOOSE_RECORD = re.compile(r"\bverdict\W{0,8}(?:CLEAN|BLOCK|incomplete)\b|\bred[- ]team\b[^\n:]{0,40}:\W{0,8}(?:CLEAN|BLOCK)\b", re.I)
VERDICT = re.compile(r"^(?:[^\w>]|_)*Verdict[*_`]*:[\s*_`]*(CLEAN(?: with nits)?|BLOCK)(?![A-Za-z0-9])(.*)$")
NAMED_SHA = r"(?:\(\s*head|(?:for|at)(?:\s+head)?)[\s*_`:]+[0-9a-f]{7,40}[*_`]*\)?"
# Nothing else may follow CLEAN: "CLEAN once ..." and "CLEAN. Do not ..." are conditions.
CLEAN_TAIL = re.compile(rf"^[\s*_`]*(?:{NAMED_SHA}[\s*_`]*)?(?:\u00b7[\s*_`]*ruling[*_`]*:.*)?$", re.I)
TAIL_SHA = re.compile(r"\b(?:for|at|head)\W+([0-9a-f]{7,40})\b", re.I)
HEAD_LINE = re.compile(r"^(?:[^\w>]|_)*Head\W+([0-9a-f]{7,40})\b", re.I)
RULING = re.compile(r"(?:^|[.;,(|\u2014\u00b7-]\s*)\W*ruling[*_`]*:([^\n]*)", re.I | re.M)
SAFE_PATH = re.compile(r"[\w./+-]{1,200}", re.A)
SHA = re.compile(r"[0-9a-f]{40}")


class Unread(Exception):
    """A read failed. The message is one of the fixed names in this file."""


class Missing(Unread):
    """GitHub answered that the thing does not exist."""


# ---- facts from text ----


def split_visible(body):
    """(visible lines, lines in a fenced block or an HTML comment, lines indented like a code block)."""
    comments = re.findall(r"<!--.*?(?:-->|\Z)", body, re.S)
    out, code, indented, fence = [], [], [], None
    for line in re.sub(r"<!--.*?(?:-->|\Z)", "", body, flags=re.S).splitlines():
        mark = re.match(r" {0,3}(`{3,}|~{3,})", line)
        if mark and (fence is None or mark[1].startswith(fence)):
            fence = mark[1] if fence is None else None
        elif fence is not None:
            code.append(line)
        else:
            (indented if line.expandtabs(4).startswith("    ") else out).append(line)
    return out, code + [re.sub(r"^\s*<!--", "", line) for text in comments for line in text.splitlines()], indented


def rulings(text):
    """What follows each `ruling:`, to the end of its line. Only the exact word `none` is no ruling. "" is a bare line."""
    return {re.sub(r"\.$", "", value.strip(" \t\r*_`")).strip(" \t*_`").lower() for value in RULING.findall(text)}


def parse_record(body):
    """One review record as {word, sha, ruling, proper}, or None when the text says nothing about a review.

    `word` is CLEAN, BLOCK or None. None cannot be read as one of the two: another word, a condition, a verdict in
    a code block, or two that differ. It still counts as the newest record. A text without a `Verdict:` line but with
    the word BLOCK, a loose verdict or a bare `ruling:` is such a record too, until a newer record replaces it.
    """
    body = body or ""
    lines, hidden, indented = split_visible(body)
    found = [line for line in lines if RECORD_LINE.match(line)]
    unclear = any(RECORD_LINE.match(line) for line in hidden + (indented if found else []))
    if not found and not unclear:
        loose = any(LOOSE_RECORD.search(line) for line in lines if not line.lstrip().startswith(">"))
        if not loose and not re.search(r"\bBLOCK\b", body) and "" not in rulings(body):
            return None
        return {"word": None, "sha": None, "ruling": set()}
    words, shas = set(), []
    for line in found:
        match = VERDICT.match(line)
        word, tail = (match[1][:5], match[2]) if match else (None, "")
        words.add(None if word == "CLEAN" and not CLEAN_TAIL.match(tail) else word)
        shas += TAIL_SHA.findall(tail)
    shas += [match[1] for line in lines if (match := HEAD_LINE.match(line))]
    longest = max(shas, key=len, default=None)
    if longest and not all(longest.lower().startswith(s.lower()) for s in shas):
        longest = None  # two different commits
    word = "BLOCK" if "BLOCK" in words else "CLEAN" if words == {"CLEAN"} and not unclear else None
    return {"word": word, "sha": longest and longest.lower(), "ruling": rulings("\n".join(lines))}


def read_records(texts):
    """What the review records say, from [{author, at, body, dismissed}]. Only the maintainer's count."""
    own = [t for t in texts if t["author"] == OWNER_ID]
    records = []
    for text in own:
        record = parse_record(text["body"])
        if record:
            if not text["at"]:
                raise Unread("the date of a review")
            records.append((text["at"], {**record, **({"word": None} if text.get("dismissed") else {})}))
    newest = [record for at, record in records if at == max(at for at, _ in records)]
    # Two in the same second: the stricter one counts.
    last = next((r for r in newest if r["word"] == "BLOCK"), newest[0] if newest and all(r == newest[0] for r in newest) else None)
    last = last or {"word": None, "sha": None, "ruling": set()}
    named = set().union(*[rulings(t["body"] or "") for t in own]) - {""}
    # The newest record must say `ruling: none` itself, and no text of the maintainer may name a kind.
    return {"word": last["word"], "sha": last["sha"], "ruling_none": last["ruling"] == {"none"} and named <= {"none"}}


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
        holds.append("another open pull request has the same head")
    clash = {True: OTHER_WRITER, None: f"could not read {CHECK_RUNS}", False: ""}[facts["other_writer"]]
    if clash:
        holds.insert(0, clash)
    if DECISION_LABEL in facts["labels"]:
        holds.append(f"has the label {DECISION_LABEL}")
    holds += [f"closes #{n}, which has the label {DECISION_LABEL}" for n in sorted(facts["waiting_issues"])]

    word = facts["word"] if facts["covers"] is True else None
    if clash:
        review = ("fail", [clash])
    elif word == "BLOCK":
        review = ("fail", ["the newest review blocks"])
    elif word == "CLEAN" and facts["ruling_none"] is not True:
        review = ("pass", ["not decided"])
        holds.append("the review leaves the decision to the maintainer")
    elif word == "CLEAN":
        review = ("pass", [])
    elif facts["author"] == DEPENDABOT_ID:
        review = ("pass", ["not decided: not reviewed"])
        holds.append("not reviewed")
    else:
        review = ("waiting", [])
    return {REVIEW: review, HELD: ("fail", holds) if holds else ("pass", [])}


def broken(note):
    """The results when there are no facts to decide on."""
    return {REVIEW: ("fail", [note]), HELD: ("fail", [note])}


def payload(state, notes, mode, head):
    """The body of one check run. In report mode it is always `neutral`."""
    prefix = {"pass": "would pass", "fail": "would block"} if mode == "report" else {"pass": "passed", "fail": "blocked"}
    title = "waiting for a review" if state == "waiting" else prefix[state] + (f": {notes[0]}" if notes else "")
    if len(notes) > 1:
        title += f" (and {len(notes) - 1} more)"
    summary = "\n".join([f"- {note}" for note in notes] + [f"- evaluated at {head}"])
    if mode == "report":
        summary += "\n\nReport only: this check blocks nothing."
    body = {"output": {"title": title, "summary": summary}, "external_id": EXTERNAL_ID}
    if mode == "report":
        return {**body, "status": "completed", "conclusion": "neutral"}
    if state == "waiting":
        return {**body, "status": "in_progress"}
    return {**body, "status": "completed", "conclusion": "success" if state == "pass" else "failure"}


# ---- reads ----


def get(path, what, pages=None, query=None):
    """One read. `pages`: read every page and join the lists ("" for a bare list, else the key that holds it).
    `query`: a GraphQL query, which GitHub takes only as a POST. It changes nothing."""
    command = ["gh", "api", "--method", "POST" if query else "GET", path] + (["--paginate"] if pages is not None else [])
    if query:
        command += ["-f", f"query={query}"]
    for attempt in range(3):
        if attempt:
            time.sleep(3 * attempt)
        try:
            out = subprocess.run(command, capture_output=True, timeout=120)
            decoder, items, text = json.JSONDecoder(), [], out.stdout.decode().strip()
            if out.returncode:
                if pages is None and not query and str(json.loads(text).get("status")) in ("404", "410"):
                    raise Missing(what)
                continue
            if pages is None:
                return json.loads(text)
            if not text:
                continue
            while text:
                page, end = decoder.raw_decode(text)
                items += page[pages] if pages else page
                text = text[end:].strip()
            return items
        except (subprocess.TimeoutExpired, ValueError, KeyError, TypeError, AttributeError):
            continue
    raise Unread(what)


def git(*args, what, accept=(0,)):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "LC_ALL": "C"}
    try:
        out = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, timeout=300, env=env)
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


def changed_lines(main, sha, what):
    """The change of `sha` against its merge base: file headers and every added or removed line.

    No context lines, no `index` or hunk lines, no engine/CHANGELOG.md. The content of a binary file counts.
    """
    diff = git(*DIFF, "-M", "--binary", merge_base(main, sha, what), sha, "--", ":/", f":(top,exclude){CHANGELOG}", what=what)
    return [line for line in diff.split(b"\n") if not line.startswith((b"index ", b"@@ "))]


def changelog_grew(main, head, reviewed, what):
    """True when engine/CHANGELOG.md is a regular file that keeps every line the reviewed change added to it, and the
    head removes no more lines of main than the reviewed change did. Blank lines do not count."""
    def change(sha):
        diff = git(*DIFF, "--no-renames", "--text", merge_base(main, sha, what), sha, "--", f":(top,literal){CHANGELOG}", what=what)
        lines = diff.partition(b"\n@@ ")[2].split(b"\n")[1:]
        return bool(diff), *([x[1:] for x in lines if x.startswith(sign) and x[1:].strip()] for sign in (b"+", b"-"))

    (before, added, removed), (after, _, removed_now) = change(reviewed), change(head)
    if not before and not after:
        return True
    if not git("ls-tree", head, "--", CHANGELOG, what=what).startswith(b"100644 blob "):
        return False
    text = git("cat-file", "blob", f"{head}:{CHANGELOG}", what=what)
    return removed == removed_now and keeps_lines(added, text.split(b"\n"))


def same_place(main, head, reviewed, what):
    """True when a clean merge of main into the reviewed commit gives the files of the head, changelog aside.
    The changed lines alone have no position, so a moved block would look the same."""
    start = merge_base(main, head, what)
    # Exit 1 is a conflict. One in the changelog is judged by changelog_grew().
    out = git("merge-tree", "--write-tree", "-z", "--name-only", "--no-messages", reviewed, start, what=what, accept=(0, 1))
    tree, *conflicts = [part.decode("utf-8", "replace") for part in out.split(b"\0") if part]
    if not SHA.fullmatch(tree):
        raise Unread(what)
    differ = git("diff", "--name-only", "-z", "--no-renames", tree, head, what=what).decode("utf-8", "replace").split("\0")
    return set(conflicts) | set(differ) - {""} <= {CHANGELOG}


def full_sha(main, head, named, what):
    """The commit that a record names. A short name must fit exactly one commit of the pull request itself."""
    if len(named) == 40:
        fetch(named, what)
        return named
    commits = git("rev-list", f"{main}..{head}", what=what).decode().split()
    fits = [sha for sha in commits if sha.startswith(named)]
    return fits[0] if len(fits) == 1 else None


def covers(main, head, named):
    """True when a record that names `named` speaks for `head`: the same commit, or the same change in the same place."""
    what = "the reviewed commit"
    if named == head:
        return True
    reviewed = full_sha(main, head, named, what) if named else None
    if reviewed in (None, head):
        return reviewed == head
    lines = changed_lines(main, reviewed, what)
    return (any(lines) and lines == changed_lines(main, head, what) and same_place(main, head, reviewed, what)
            and changelog_grew(main, head, reviewed, what))  # fmt: skip


def linked(number):
    """GitHub's own list of the issues that a merge closes, with links that no text shows, and two counts."""
    what = "the linked issues"
    fields = "changedFiles comments{totalCount} closingIssuesReferences(first:50){totalCount nodes{number repository{nameWithOwner} labels(first:100){totalCount nodes{name}}}}"
    owner, name = REPO.split("/")
    answer = get("graphql", what, query=f'{{repository(owner:"{owner}",name:"{name}"){{pullRequest(number:{number}){{{fields}}}}}}}')
    try:
        pr = answer["data"]["repository"]["pullRequest"]
        issues = pr["closingIssuesReferences"]
        if answer.get("errors") or any(part["totalCount"] > len(part["nodes"]) for part in [issues] + [n["labels"] for n in issues["nodes"]]):
            raise Unread(what)
        waiting = {n["number"] for n in issues["nodes"] if DECISION_LABEL in label_names(n)}
        read = {n["number"] for n in issues["nodes"] if n["repository"]["nameWithOwner"].lower() == REPO}
        return {"waiting": waiting, "read": read, "comments": pr["comments"]["totalCount"], "files": pr["changedFiles"]}
    except (KeyError, TypeError):
        raise Unread(what) from None


def label_names(item):
    labels = item["labels"]
    return {label["name"].lower() for label in (labels["nodes"] if isinstance(labels, dict) else labels)}


def twins(pr, rows):
    """Open pull requests of this repository's own branches with the same head. A fork cannot touch the result of another one."""
    return [r for r in rows if r["head"]["sha"] == pr["head"]["sha"] and r["number"] != pr["number"] and from_here(r)]


def from_here(pr):
    return (pr["head"]["repo"] or {}).get("full_name") == REPO


def account(item):
    return (item["user"] or {}).get("id")


def gather(pr, rows, runs):
    """Every fact that decide() needs. A failed read is named in `unread`; its facts stay on the holding side.
    `rows`: the open pull requests. `runs`: the check runs with the name of a merge check, None when unread."""
    head, base, number, author = pr["head"]["sha"], f"repos/{REPO}", pr["number"], account(pr)
    facts = {
        "unread": [], "paths": None, "changed_files": 0, "release": None, "breaking": "!:" in (pr["title"] or ""), "author": author,
        "head_repo": (pr["head"]["repo"] or {}).get("full_name"), "base": pr["base"]["ref"], "same_head": bool(twins(pr, rows)),
        "other_writer": None if runs is None else any(foreign(r) for r in runs), "labels": label_names(pr), "waiting_issues": set(),
        "word": None, "sha": None, "covers": None, "ruling_none": None,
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
        facts.update(changed_files=links["files"], waiting_issues=links["waiting"])

    def reviews():
        comments = get(f"{base}/issues/{number}/comments?per_page=100", "the comments", pages="")
        if links and len(comments) < links["comments"]:
            raise Unread("the comments")
        texts = [{"author": account(c), "at": c["created_at"], "body": c["body"]} for c in comments]
        for r in get(f"{base}/pulls/{number}/reviews?per_page=100", "the reviews", pages=""):
            texts.append({"author": account(r), "at": r.get("submitted_at"), "body": r["body"], "dismissed": r["state"] == "DISMISSED"})
        facts.update(read_records(texts))

    def files():
        nonlocal messages, main
        what = "the changed files"
        fetch("refs/heads/main", what)
        tip = git("rev-parse", "FETCH_HEAD", what=what).decode().strip()
        fetch(head, what)
        start = merge_base(tip, head, what)
        # Without rename detection, a renamed file shows its old and its new path.
        names = git("diff", "--name-only", "-z", "--no-renames", start, head, what=what)
        paths = [p.decode("utf-8", "replace") for p in names.split(b"\0") if p]
        patches = {p: git(*DIFF, "--no-renames", "--text", start, head, "--", f":(top,literal){p}", what="a release manifest").decode("utf-8", "replace")
                   for p in paths if MANIFEST.match(p)}  # fmt: skip
        messages = git("log", "--format=%B", f"{start}..{head}", what="the commit messages").decode("utf-8", "replace")
        main, facts["paths"] = tip, paths
        facts["release"] = True if names_a_release(pr["title"], pr["head"]["ref"]) else bumps_a_version(paths, patches)

    def coverage():
        if main is None:
            raise Unread("the commits to compare")
        facts["covers"] = covers(main, head, facts["sha"])

    def issues():
        # A squash merge puts the title and the commit messages on main, so they close issues too.
        numbers = closed_issues([pr["body"], pr["title"], messages], pr["head"]["ref"]) - {number} - (links["read"] if links else set())
        if len(numbers) > MAX_CLOSED_ISSUES:
            raise Unread("the closed issues")
        for n in sorted(numbers):
            try:
                if DECISION_LABEL in label_names(get(f"{base}/issues/{n}", f"issue #{n}")):
                    facts["waiting_issues"].add(n)
            except Missing:  # no such issue: a merge closes nothing
                pass

    step(links_and_counts)
    step(reviews)
    step(files)
    step(coverage)
    if author == OWNER_ID:  # any other pull request is held already
        step(issues)
    return facts


# ---- writes ----


def send(method, path, body):
    for attempt in range(3):
        if attempt:
            time.sleep(3 * attempt)
        try:
            out = subprocess.run(["gh", "api", "--method", method, path, "--input", "-"], input=json.dumps(body).encode(), capture_output=True, timeout=120)
            if out.returncode == 0:
                return json.loads(out.stdout)
        except (subprocess.TimeoutExpired, ValueError):
            continue
    raise Unread("the answer to a check run write")


def named_runs(head):
    """The check runs of GitHub Actions on this head that have the name of a merge check, whoever wrote them."""
    rows = get(f"repos/{REPO}/commits/{head}/check-runs?filter=all&per_page=100", CHECK_RUNS, pages="check_runs")
    return [r for r in rows if r["name"] in (REVIEW, HELD) and (r["app"] or {}).get("id") == ACTIONS_APP_ID]


def foreign(run):
    return run["external_id"] != EXTERNAL_ID


def same(run, body):
    output = run.get("output") or {}
    return ((run["status"], run["conclusion"], output.get("title"), output.get("summary"))
            == (body["status"], body.get("conclusion"), body["output"]["title"], body["output"]["summary"]))  # fmt: skip


def publish(name, head, body, runs):
    """Update the check run of this name in place, so no older result stays beside it. Write a new one when there is
    none, when the present ones could not be read (`runs` is None), or when another writer used the name."""
    here = sorted((r for r in runs or [] if r["name"] == name), key=lambda r: r["id"])
    own = [r for r in here if not foreign(r)]
    if not own or (len(own) < len(here) and not (here[-1] is own[-1] and same(own[-1], body))):
        send("POST", f"repos/{REPO}/check-runs", {"name": name, "head_sha": head, **body})
    for run in own:
        if same(run, body):
            continue
        path = f"repos/{REPO}/check-runs/{run['id']}"
        answer = send("PATCH", path, body)
        if answer["status"] != body["status"] or answer["conclusion"] != body.get("conclusion"):
            # A finished run that did not reopen must not keep its old conclusion.
            answer = send("PATCH", path, {**body, "status": "completed", "conclusion": "action_required"})
            if answer["conclusion"] != "action_required":
                raise Unread("the answer to a check run write")


def write_order(results):
    """A result that does not pass is written first. A crash after it then never leaves two passes behind."""
    return sorted((REVIEW, HELD), key=lambda name: results[name][0] == "pass")


def find(number, write):
    """(pull request, the open ones), or (None, rows) when there is nothing to write."""
    rows = get(f"repos/{REPO}/pulls?state=open&per_page=100", "the open pull requests", pages="")
    pr = next((r for r in rows if r["number"] == number), None)
    if not write:
        return pr or get(f"repos/{REPO}/pulls/{number}", "the pull request"), rows
    if not pr or pr["base"]["ref"] != "main":
        return None, rows
    # A fork can open a pull request with the head of another one. It must not write over that result.
    return None if not from_here(pr) and twins(pr, rows) else pr, rows


def evaluate(number, mode, write):
    try:
        pr, rows = find(number, write)
        if pr is None:
            print(f"#{number}: nothing to write")
            return
        head, results = pr["head"]["sha"], None
    except Unread as error:
        # Git still knows the head, so the pull request can show why it is held.
        head = git("ls-remote", "origin", f"refs/pull/{number}/head", what="the head").decode()[:40]
        if not SHA.fullmatch(head):
            raise Unread("the head") from None
        results = broken(f"could not read {error}")
    try:
        runs = named_runs(head)
    except Unread:
        runs = None
    if results is None:
        try:
            results = decide(gather(pr, rows, runs))
        except Exception:  # an unknown state must hold, never leave an old result in place
            results = broken("the evaluation failed")
    print(f"#{number} head {head}")
    bodies = {name: payload(state, notes, mode, head) for name, (state, notes) in results.items()}
    for name, body in bodies.items():
        print(f"  {name}: {body['output']['title']}")
        print("".join(f"    - {note}\n" for note in results[name][1]), end="")
    if write:
        for name in write_order(results):
            publish(name, head, bodies[name], runs)


def pick(number):
    """The open pull requests against main: the one with this number, or all of them without a number."""
    rows = get(f"repos/{REPO}/pulls?state=open&per_page=100", "the open pull requests", pages="")
    rows = [r for r in rows if r["base"]["ref"] == "main" and (not number or r["number"] == int(number))]
    rows.sort(key=lambda r: (account(r) != OWNER_ID, -r["number"]))
    return [r["number"] for r in rows[:MAX_PRS]]


def main():
    parser = argparse.ArgumentParser(description="Compute the merge checks of a pull request.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("pick")
    one = commands.add_parser("evaluate")
    one.add_argument("--pr", required=True, type=int)
    one.add_argument("--mode", choices=("report", "enforce"), default="report")
    one.add_argument("--write", action="store_true", help="write the check runs; without it nothing is written")
    args = parser.parse_args()
    try:
        if args.command == "pick":
            number = os.environ.get("EVENT_PR", "")
            if number and not re.fullmatch(r"[0-9]{1,9}", number):
                raise Unread("the event")
            try:
                prs = pick(number)
            except Unread:  # one failed read must not fail a run on main; the timer tries again
                print("::warning::could not read the open pull requests", file=sys.stderr)
                prs = []
            print(f"prs={json.dumps(prs)}")
        else:
            evaluate(args.pr, args.mode, args.write)
    except Exception as error:  # no traceback: it could print text of the pull request
        print(f"::error::{'could not read ' + str(error) if isinstance(error, Unread) else 'the run failed'}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
