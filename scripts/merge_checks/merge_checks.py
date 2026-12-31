#!/usr/bin/env python3
"""Compute the two merge checks of a pull request: `Review verdict` and `Held for the maintainer`.

    merge_checks.py pick                                        GET only; prints prs=[...], those to evaluate (EVENT_PR: only that one)
    merge_checks.py evaluate --pr N                             dry run: GET only, prints both results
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

HERE = Path(__file__).resolve().parent
REPO = "rocky-data/rocky"
OWNER_ID = 15011339  # the maintainer's account; an id stays when a login changes
DEPENDABOT_ID = 49699333
ACTIONS_APP_ID = 15368
REVIEW, HELD = "Review verdict", "Held for the maintainer"
EXTERNAL_ID = "merge-checks"  # marks the check runs that this script wrote
DECISION_LABEL = "blocked-decision"
MAX_FILES, MAX_CLOSED_ISSUES, MAX_PRS = 3000, 30, 250

HELD_PATH = re.compile(
    r"^(engine/install\.(sh|ps1)"  # served from main by the install line of the README
    r"|(.*/)?AGENTS\.md|(.*/)?CLAUDE\.md|AGENT_REVIEW\.md"
    r"|(.*/)?\.agents/skills/.*|(.*/)?\.claude/skills/.*"
    r"|(.*/)?\.claude/settings[^/]*\.json"
    r"|(.*/)?\.claude/(hooks|agents|commands|rules)/.*|(.*/)?\.mcp\.json"
    r"|\.git-hooks/.*|scripts/setup-agent-tools\.sh"
    # What judges a pull request.
    r"|\.github/.*|scripts/red_team/.*|scripts/attribution_gate\.sh|scripts/merge_checks/.*)$",
    re.S,
)
MANIFEST = re.compile(
    r"^(engine/(.*/)?Cargo\.toml|sdk/python/pyproject\.toml|integrations/dagster/pyproject\.toml|editors/vscode/package\.json)$"
)
VERSION_LINE = re.compile(r"""^[+-]\s*["']?(\w+\.)*version["']?\s*[=:]""", re.M)
RELEASE_TITLE = re.compile(r"^(chore(\([^)]*\))?!?:.*\b(releases?|cut)\b|releases?\b)", re.I)
RELEASE_BRANCH = re.compile(r"release|(^|[-/_.])cut([-/_.]|$)", re.I)
CLOSES = re.compile(
    r"\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?):?\s+(?:https?://github\.com/)?([\w.-]+/[\w.-]+)?(?:#|/issues/|/pull/|\bGH-)(\d+)\b", re.I
)
WORK_BRANCH = re.compile(r"^(?:issue|fix)/(\d+)-", re.I)

RECORD_LINE = re.compile(r"^(?:[^\w>]|_)*verdict[*_`]*:", re.I)
# A verdict in another place or form. It is never clean, but it may be newer than a clean one.
LOOSE_RECORD = re.compile(r"\bverdict\W{0,8}(?:CLEAN|BLOCK|incomplete)\b|\bred[- ]team\b[^\n:]{0,40}:\W{0,8}(?:CLEAN|BLOCK)\b", re.I)
RECORD_ANYWHERE = re.compile(r"\bverdict\W{0,4}:", re.I)
VERDICT = re.compile(r"^(?:[^\w>]|_)*Verdict[*_`]*:[\s*_`]*(CLEAN(?: with nits)?|BLOCK)(?![A-Za-z0-9])(.*)$")
CLEAN_TAIL = re.compile(r"^[\s*_`]*($|[·|.(]|for\b|at\b)")  # "CLEAN if ..." is not a clean verdict
TAIL_SHA = re.compile(r"\b(?:for|at|head)\W+([0-9a-f]{7,40})\b", re.I)
HEAD_LINE = re.compile(r"^(?:[^\w>]|_)*Head\W+([0-9a-f]{7,40})\b", re.I)
RULING = re.compile(r"(?:^|[.;,(|\u2014\u00b7-]\s*)[\W]*ruling[*_`]*:[\s*_`]*([^\n.;,()|`*\u00b7]+)", re.I | re.M)
SAFE_PATH = re.compile(r"[\w./+-]{1,200}", re.A)
SHA = re.compile(r"[0-9a-f]{40}")


class Unread(Exception):
    """A read failed. The message is one of the fixed names in this file."""


# ---- facts from text ----


def split_visible(body):
    """(visible lines, lines in a code block or an HTML comment)."""
    hidden = re.findall(r"<!--.*?(?:-->|\Z)", body, re.S)
    out, code, fence = [], [], None
    for line in re.sub(r"<!--.*?(?:-->|\Z)", "", body, flags=re.S).splitlines():
        mark = re.match(r"\s*(`{3,}|~{3,})", line)
        if mark and (fence is None or mark[1].startswith(fence)):
            fence = mark[1] if fence is None else None
        else:
            (out if fence is None else code).append(line)
    inside = [re.sub(r"^\s*<!--", "", line) for text in hidden for line in text.splitlines()]
    return out, code + inside


def kinds(text):
    return {k.strip(" _\t\r").lower() for k in RULING.findall(text)} - {""}


def parse_record(body):
    """One review record as {word, sha, ruling}, or None when the text is not a record.

    `word` is CLEAN, BLOCK or None. None is a record that cannot be read as one of the two, for example
    another word, a verdict in a code block, or two that differ. It still counts as the newest record.
    """
    lines, hidden = split_visible(body or "")
    found = [line for line in lines if RECORD_LINE.match(line)]
    unclear = any(RECORD_LINE.match(line) for line in hidden)
    unclear = unclear or not found and any(LOOSE_RECORD.search(line) for line in lines if not line.lstrip().startswith(">"))
    if not found and not unclear:
        return None
    words, shas = set(), []
    for line in found:
        match = VERDICT.match(line)
        word, tail = (match[1][:5], match[2]) if match else (None, "")
        if word == "CLEAN" and (not CLEAN_TAIL.match(tail) or re.search(r"\bBLOCK\b", tail)):
            word = None
        words.add(word)
        shas += TAIL_SHA.findall(tail)
    shas += [match[1] for line in lines if (match := HEAD_LINE.match(line))]
    longest = max(shas, key=len, default=None)
    if longest and not all(longest.lower().startswith(s.lower()) for s in shas):
        longest = None  # two different commits
    word = "BLOCK" if "BLOCK" in words else "CLEAN" if words == {"CLEAN"} and not unclear else None
    return {"word": word, "sha": longest and longest.lower(), "ruling": kinds("\n".join(lines))}


def read_records(texts):
    """What the review records say, from [{author, at, body, dismissed}]. Only the maintainer's count."""
    own = [t for t in texts if t["author"] == OWNER_ID]
    records = []
    for text in own:
        record = parse_record(text["body"])
        if record:
            if not text["at"]:
                raise Unread("the date of a review")
            records.append({**record, "at": text["at"], **({"word": None} if text.get("dismissed") else {})})
    newest = [r for r in records if r["at"] == max(x["at"] for x in records)]
    last = newest[0] if len(newest) == 1 else {"word": None, "sha": None, "ruling": set()}
    named = set().union(*[kinds(t["body"] or "") for t in own if RECORD_ANYWHERE.search(t["body"] or "")])
    # The newest record must say `ruling: none` itself, and no record may name a kind.
    return {"word": last["word"], "sha": last["sha"], "ruling_none": last["ruling"] == {"none"} and named <= {"none"}}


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
    if facts["base"] != "main":
        holds.append("the base branch is not main")
    if facts["same_head"]:
        holds.append("another open pull request has the same head")
    if facts["other_writer"]:
        holds.append("another check run on this head uses the name of a merge check")
    labeled = DECISION_LABEL in facts["labels"]
    if labeled:
        holds.append(f"has the label {DECISION_LABEL}")
    holds += [f"closes #{n}, which has the label {DECISION_LABEL}" for n in sorted(facts["waiting_issues"])]

    word = facts["word"] if facts["covers"] is True else None
    needs_ruling = word == "CLEAN" and facts["ruling_none"] is not True
    if word == "BLOCK":
        review = ("fail", ["the newest review blocks"])
    elif labeled or facts["author"] == DEPENDABOT_ID or needs_ruling:
        review = ("pass", ["not decided"])
        holds.append("the review leaves the decision to the maintainer")
    elif word == "CLEAN":
        review = ("pass", [])
    else:
        review = ("waiting", [])
    return {REVIEW: review, HELD: ("fail", holds) if holds else ("pass", [])}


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


def get(path, what, pages=None):
    """One GET. `pages`: read every page and join the lists ("" for a bare list, else the key that holds it)."""
    command = ["gh", "api", "--method", "GET", path] + (["--paginate"] if pages is not None else [])
    for attempt in range(3):
        if attempt:
            time.sleep(3 * attempt)
        try:
            out = subprocess.run(command, capture_output=True, timeout=120)
            if out.returncode:
                continue
            decoder, items, text = json.JSONDecoder(), [], out.stdout.decode().strip()
            if pages is None:
                return json.loads(text)
            if not text:
                continue
            while text:
                page, end = decoder.raw_decode(text)
                items += page[pages] if pages else page
                text = text[end:].strip()
            return items
        except (subprocess.TimeoutExpired, ValueError, KeyError, TypeError):
            continue
    raise Unread(what)


def git(*args, what):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "LC_ALL": "C"}
    try:
        out = subprocess.run(["git", "-C", str(HERE), *args], capture_output=True, timeout=300, env=env)
    except subprocess.TimeoutExpired:
        raise Unread(what) from None
    if out.returncode:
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
    diff = git(*DIFF, "-M", "--binary", merge_base(main, sha, what), sha, "--", ":/", ":(top,exclude)engine/CHANGELOG.md", what=what)
    return [line for line in diff.split(b"\n") if not line.startswith((b"index ", b"@@ "))]


def full_sha(short):
    """The commit that a record names. A name that fits two commits is not accepted."""
    what = "the reviewed commit"
    names = git("rev-parse", f"--disambiguate={short}", what=what).decode().split()
    commits = [n for n in names if git("cat-file", "-t", n, what=what).strip() == b"commit"]
    if len(commits) > 1:
        raise Unread(what)
    if commits:
        return commits[0]
    sha = get(f"repos/{REPO}/commits/{short}", what).get("sha") or ""
    if not SHA.fullmatch(sha) or not sha.startswith(short):
        raise Unread(what)
    fetch(sha, what)
    return sha


def covers(main, head, named):
    """True when a record that names `named` speaks for `head`: the same commit, or the same changed lines."""
    if not named:
        return False
    if head.startswith(named):
        return True
    what = "the reviewed commit"
    reviewed = changed_lines(main, full_sha(named), what)
    return any(reviewed) and reviewed == changed_lines(main, head, what)


def gather(pr):
    """Every fact that decide() needs. A failed read is named in `unread`; its facts stay on the holding side."""
    head, base = pr["head"]["sha"], f"repos/{REPO}"
    author = (pr["user"] or {}).get("id")
    facts = {
        "unread": [], "paths": None, "changed_files": pr["changed_files"], "release": None, "author": author,
        "head_repo": (pr["head"]["repo"] or {}).get("full_name"), "base": pr["base"]["ref"], "same_head": True,
        "other_writer": True, "labels": {label["name"].lower() for label in pr["labels"]}, "waiting_issues": set(),
        "word": None, "sha": None, "covers": None, "ruling_none": None, "runs": None,
    }  # fmt: skip
    messages, main = "", None

    def step(read):
        try:
            read()
        except Unread as error:
            facts["unread"].append(str(error))

    def reviews():
        comments = get(f"{base}/issues/{pr['number']}/comments?per_page=100", "the comments", pages="")
        if len(comments) < pr["comments"]:
            raise Unread("the comments")
        texts = [{"author": (c["user"] or {}).get("id"), "at": c["created_at"], "body": c["body"]} for c in comments]
        for r in get(f"{base}/pulls/{pr['number']}/reviews?per_page=100", "the reviews", pages=""):
            texts.append({"author": (r["user"] or {}).get("id"), "at": r.get("submitted_at"), "body": r["body"], "dismissed": r["state"] == "DISMISSED"})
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
        bumped = bumps_a_version(paths, patches)
        facts["release"] = True if names_a_release(pr["title"], pr["head"]["ref"]) else bumped

    def coverage():
        if main is None:
            raise Unread("the commits to compare")
        facts["covers"] = covers(main, head, facts["sha"])

    def issues():
        # A squash merge puts the title and the commit messages on main, so they close issues too.
        numbers = closed_issues([pr["body"], pr["title"], messages], pr["head"]["ref"]) - {pr["number"]}
        if len(numbers) > MAX_CLOSED_ISSUES:
            raise Unread("the closed issues")
        for number in sorted(numbers):
            issue = get(f"{base}/issues/{number}", f"issue #{number}")
            if DECISION_LABEL in {label["name"].lower() for label in issue["labels"]}:
                facts["waiting_issues"].add(number)

    def neighbours():
        rows = get(f"{base}/pulls?state=open&per_page=100", "the open pull requests", pages="")
        facts["same_head"] = any(r["head"]["sha"] == head and r["number"] != pr["number"] for r in rows)

    def runs():
        rows = get(f"{base}/commits/{head}/check-runs?filter=all&per_page=100", "the check runs", pages="check_runs")
        rows = [r for r in rows if r["name"] in (REVIEW, HELD) and r["app"]["id"] == ACTIONS_APP_ID]
        facts["other_writer"] = any(r["external_id"] != EXTERNAL_ID for r in rows)
        facts["runs"] = [r for r in rows if r["external_id"] == EXTERNAL_ID]

    step(reviews)
    step(files)
    step(coverage)
    if author == OWNER_ID:  # any other pull request is held already
        step(issues)
    step(neighbours)
    step(runs)
    return facts


# ---- writes ----


def send(method, path, body):
    out = subprocess.run(["gh", "api", "--method", method, path, "--input", "-"], input=json.dumps(body).encode(), capture_output=True, timeout=120)
    if out.returncode:
        raise Unread("the answer to a check run write")
    return json.loads(out.stdout)


def same(run, body):
    output = run.get("output") or {}
    return ((run["status"], run["conclusion"], output.get("title"), output.get("summary"))
            == (body["status"], body.get("conclusion"), body["output"]["title"], body["output"]["summary"]))  # fmt: skip


def publish(name, head, body, runs):
    """Keep one check run for each name on a head, and update it in place. Then no older result stays beside it."""
    if not runs:
        send("POST", f"repos/{REPO}/check-runs", {"name": name, "head_sha": head, **body})
    for run in runs:
        if same(run, body):
            continue
        path = f"repos/{REPO}/check-runs/{run['id']}"
        answer = send("PATCH", path, body)
        if answer["status"] != body["status"] or answer["conclusion"] != body.get("conclusion"):
            # A finished run that did not reopen must not keep its old conclusion.
            answer = send("PATCH", path, {**body, "status": "completed", "conclusion": "action_required"})
            if answer["conclusion"] != "action_required":
                raise Unread("the answer to a check run write")


def evaluate(number, mode, write):
    pr = get(f"repos/{REPO}/pulls/{number}", "the pull request")
    head = pr["head"]["sha"]
    if write and (pr["state"] != "open" or pr["base"]["ref"] != "main"):
        print(f"#{number}: not open against main, nothing to write")
        return
    try:
        facts = gather(pr)
        results = decide(facts)
        runs = facts["runs"]
    except Exception:  # an unknown state must hold, never leave an old result in place
        results = {REVIEW: ("waiting", []), HELD: ("fail", ["the evaluation failed"])}
        runs = None
    print(f"#{number} head {head}")
    bodies = {name: payload(state, notes, mode, head) for name, (state, notes) in results.items()}
    for name, body in bodies.items():
        print(f"  {name}: {body['output']['title']}")
        print("".join(f"    - {note}\n" for note in results[name][1]), end="")
    if not write:
        return
    if runs is None:
        rows = get(f"repos/{REPO}/commits/{head}/check-runs?filter=all&per_page=100", "the check runs", pages="check_runs")
        runs = [r for r in rows if r["app"]["id"] == ACTIONS_APP_ID and r["external_id"] == EXTERNAL_ID]
    # The held check first: if the second write fails, the stricter result is already there.
    for name in (HELD, REVIEW):
        publish(name, head, bodies[name], [r for r in runs if r["name"] == name])


def pick(number):
    """The open pull requests against main: the one with this number, or all of them without a number."""
    rows = get(f"repos/{REPO}/pulls?state=open&per_page=100", "the open pull requests", pages="")
    rows = [r for r in rows if r["base"]["ref"] == "main" and (not number or r["number"] == int(number))]
    rows.sort(key=lambda r: ((r["user"] or {}).get("id") != OWNER_ID, -r["number"]))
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
            print(f"prs={json.dumps(pick(number))}")
        else:
            evaluate(args.pr, args.mode, args.write)
    except Exception as error:  # no traceback: it could print text of the pull request
        print(f"::error::{'could not read ' + str(error) if isinstance(error, Unread) else 'the run failed'}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
