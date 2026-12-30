#!/usr/bin/env python3
"""Red-team trial: collect one pull request as data, then turn a model's verdict into a comment.

    red_team.py pick                                             needs GH_TOKEN; the next change to review, if any
    red_team.py collect --pr N [--head SHA] --out input.json     needs GH_TOKEN, no model credential
    red_team.py prompt  --in input.json --out prompt.txt         no network
    red_team.py verdict --result raw.json --out result.json      no network; keeps only the verdict
    red_team.py report  --in input.json --result result.json     no network; prints the comment
    red_team.py post    --pr N --body report.md                  needs GH_TOKEN that may comment

Nothing from the pull request is ever checked out, built or run. The verdict is advice in a trial:
no other script or rule may read it as a review record.
"""
import argparse
import hashlib
import json
import re
import secrets
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

HERE = Path(__file__).resolve().parent
REPO = "rocky-data/rocky"
OWNER_ID = 15011339  # the maintainer's account: only its pull requests and issues are read
BOT_ID = 41898282  # github-actions[bot]
TITLE = "**Automatic review, trial: "  # the start of every comment this posts
DAILY_LIMIT = 8  # no run starts by itself after this many reviews in 24 hours; those started by hand count too
SHA_RE = re.compile(r"[0-9a-f]{40}")
SAFE_PATH_RE = re.compile(r"[\w./+-]+", re.A)  # the only paths printed as they are
HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@", re.M)
CLOSES_RE = re.compile(r"\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s+#(\d+)", re.I)
# Generated or vendored text: its diff is named, its content is left out.
GENERATED_RE = re.compile(
    r"^schemas/|^sdk/python/src/rocky_sdk/types_generated/|^editors/vscode/src/types/generated/"
    r"|^integrations/dagster/tests/fixtures_generated/|(^|/)(Cargo\.lock|package-lock\.json|uv\.lock)$"
)
MAX_DIFF = 300_000  # characters
MAX_FILES = 250_000
WHOLE_FILE = 40_000  # a file up to this size is shown whole, when there is room
WINDOWS = (120, 60, 30, 15)  # lines kept on each side of a changed block: the widest that lets every file in
SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["findings", "owner_decision", "owner_reason", "not_checked"],
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["severity", "file", "line", "problem", "fix"],
                "properties": {
                    "severity": {"enum": ["blocking", "nit"]},
                    "file": {"type": "string"},
                    "line": {"type": "integer"},
                    "problem": {"type": "string"},
                    "fix": {"type": "string"},
                },
            },
        },
        "owner_decision": {"type": "boolean"},
        "owner_reason": {"type": "string"},
        "not_checked": {"type": "string"},
    },
}


class Refused(Exception):
    pass


def gh(path, accept="application/vnd.github+json", pages=False):
    cmd = ["gh", "api", "-H", f"Accept: {accept}", path] + (["--paginate"] if pages else [])
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if out.returncode:
        raise Refused(f"cannot read {path.split('?')[0]}")
    return out.stdout


def pages(text, key=None):
    decoder, items, text = json.JSONDecoder(), [], text.strip()
    while text:
        page, end = decoder.raw_decode(text)
        items.extend(page[key] if key else page)
        text = text[end:].strip()
    return items


def check_pr(pr, head, commits):
    """The commit to review, or Refused. Only the maintainer's own branches in this repository pass."""
    if (pr.get("user") or {}).get("id") != OWNER_ID:
        raise Refused("the pull request is by another account")
    if ((pr.get("head") or {}).get("repo") or {}).get("full_name") != REPO:
        raise Refused("the pull request comes from a fork")
    if (pr.get("base") or {}).get("ref") != "main":
        raise Refused("the base branch is not main")
    head = head or pr["head"]["sha"]
    if not SHA_RE.fullmatch(head):
        raise Refused("the head must be a full 40-character SHA")
    if head != pr["head"]["sha"] and head not in commits:
        raise Refused("the commit is not part of the pull request")
    return head


def split_diff(diff):
    """[(path, text)] for each file in a unified diff."""
    parts = re.split(r"(?m)^(?=diff --git )", diff)
    out = []
    for part in parts:
        match = re.match(r"diff --git a/.+? b/(.+)", part)
        if match:
            out.append((match.group(1), part))
    # Git quotes an unusual file name, and such a header does not match. Never drop a file in silence.
    if len(out) != len(re.findall(r"(?m)^diff --git ", diff)):
        raise Refused("a file name in the diff cannot be read")
    return out


def change_id(diff):
    """One id for one change: the file headers and the added and removed lines.

    Merging `main` into the branch changes line numbers and the unchanged lines around a change
    (often in a changelog), so those are left out. The same lines moved elsewhere in a file keep the id.
    """
    kept = []
    for part in re.split(r"(?m)^(?=diff --git )", diff):
        # The `index` line is the only trace of a binary file's new content.
        drop = ("@@", " ", "\\", "similarity index ") + (() if "\nBinary files " in part else ("index ",))
        kept += [line for line in part.split("\n") if line and not line.startswith(drop)]
    return hashlib.sha256("\n".join(kept).encode()).hexdigest()[:16]


def from_main(artifacts):
    """Artifacts of runs on this repository's `main`. A run on any other branch or on a fork could fake one."""
    runs = [(a, a.get("workflow_run") or {}) for a in artifacts]
    return [a for a, run in runs
            if run.get("head_branch") == "main" and run.get("repository_id") is not None
            and run.get("head_repository_id") == run["repository_id"]]


def artifacts(name):
    # Every page: a fork can upload many artifacts of one name and push the real ones off the first page.
    # Too many to read in time stops the run, so no review starts.
    return from_main(pages(gh(f"repos/{REPO}/actions/artifacts?per_page=100&name={name}", pages=True), "artifacts"))


def pick(now=None):
    """(number, head, marker) of the next open engine change that has no review yet, or None."""
    since = (now or datetime.now(timezone.utc)) - timedelta(days=1)
    recent = [a for a in artifacts("input") if datetime.fromisoformat(a["created_at"].replace("Z", "+00:00")) > since]
    if len(recent) >= DAILY_LIMIT:
        print(f"the limit of {DAILY_LIMIT} reviews in 24 hours is reached", file=sys.stderr)
        return None
    query = "state=open&base=main&sort=updated&direction=desc&per_page=100"
    for pr in pages(gh(f"repos/{REPO}/pulls?{query}", pages=True)):
        if pr.get("draft"):
            continue
        try:
            head = check_pr(pr, "", set())
            diff = gh(f"repos/{REPO}/compare/main...{head}", accept="application/vnd.github.diff")
        except (Refused, UnicodeDecodeError):
            continue  # another account, a fork, or a diff that cannot be read
        if not re.search(r"(?m)^diff --git (?:\"?a/|.* \"?b/)engine/", diff):
            continue
        marker = f"reviewed-{int(pr['number'])}-{change_id(diff)}"
        if not artifacts(marker):
            return int(pr["number"]), head, marker
    return None


def post(number, body):
    """Update this trial's comment on the pull request, or add the first one."""
    if not Path(body).read_text().startswith(TITLE):
        raise Refused("the text is not a trial report")
    comments = pages(gh(f"repos/{REPO}/issues/{number}/comments?per_page=100", pages=True))
    mine = [c["id"] for c in comments
            if (c.get("user") or {}).get("id") == BOT_ID and (c.get("body") or "").startswith(TITLE)]
    target = ["-X", "PATCH", f"repos/{REPO}/issues/comments/{mine[-1]}"] if mine else [f"repos/{REPO}/issues/{number}/comments"]
    out = subprocess.run(["gh", "api", *target, "-F", f"body=@{body}"], capture_output=True, text=True, timeout=120)
    if out.returncode:
        raise Refused("cannot post the comment")


def excerpt(text, diff_part, window, whole=WHOLE_FILE):
    """The whole file when it is small, else numbered windows around each changed block."""
    lines = text.splitlines()
    if len(text) <= whole:
        keep = set(range(len(lines)))
    else:
        keep = set()
        for match in HUNK_RE.finditer(diff_part):
            start, count = int(match.group(1)), int(match.group(2) or 1)
            keep.update(range(max(0, start - 1 - window), min(len(lines), start + count + window)))
    out, last = [], -1
    for i in sorted(keep):
        if i != last + 1:
            out.append("...")
        out.append(f"{i + 1}: {lines[i]}")
        last = i
    if lines and last < len(lines) - 1:
        out.append("...")
    return "\n".join(out)


def fit(items):
    """([(path, shown text)], [paths left out]). Every file gets the same treatment, so no big file is dropped first."""
    for whole in (WHOLE_FILE, 0):
        for window in WINDOWS:
            shown = [(path, excerpt(text, part, window, whole)) for path, text, part in items]
            if sum(len(text) for _, text in shown) <= MAX_FILES:
                return shown, []
    kept, dropped, used = [], [], 0
    for path, text in shown:
        if used + len(text) <= MAX_FILES:
            used += len(text)
            kept.append((path, text))
        else:
            dropped.append(path)
    return kept, dropped


def collect(number, head):
    pr = json.loads(gh(f"repos/{REPO}/pulls/{number}"))
    commits = {c["sha"] for c in pages(gh(f"repos/{REPO}/pulls/{number}/commits?per_page=100", pages=True))}
    head = check_pr(pr, head, commits)
    parts = split_diff(gh(f"repos/{REPO}/compare/main...{head}", accept="application/vnd.github.diff"))
    if not parts:
        raise Refused("the diff is empty")
    if head == pr["head"]["sha"] and pr.get("changed_files") not in (None, len(parts)):
        raise Refused("the diff does not hold every changed file")
    left_out, diff = [], []
    for path, part in parts:
        if GENERATED_RE.search(path):
            left_out.append(f"{path} (generated)")
        else:
            diff.append(part)
    if sum(map(len, diff)) > MAX_DIFF:
        raise Refused("the diff is too large to review in one pass; split the pull request")
    wanted = [(path, part) for path, part in parts
              if not GENERATED_RE.search(path) and "\ndeleted file mode" not in part and "\nBinary files" not in part]

    def read(path):
        try:
            return gh(f"repos/{REPO}/contents/{quote(path)}?ref={head}", accept="application/vnd.github.raw+json")
        except (Refused, UnicodeDecodeError):
            return None

    with ThreadPoolExecutor(8) as pool:
        texts = list(pool.map(read, [path for path, _ in wanted]))
    left_out += [f"{path} (could not be read)" for (path, _), text in zip(wanted, texts) if text is None]
    files, dropped = fit([(path, text, part) for (path, part), text in zip(wanted, texts) if text is not None])
    left_out += [f"{path} (no room; its diff is included)" for path in dropped]
    issue = None
    closes = CLOSES_RE.search(pr.get("body") or "")
    if closes:
        found = json.loads(gh(f"repos/{REPO}/issues/{closes.group(1)}"))
        if (found.get("user") or {}).get("id") == OWNER_ID:
            issue = {"title": found["title"], "body": (found.get("body") or "")[:20_000]}
    return {
        "pr": int(number),
        "head": head,
        "paths": [p for p, _ in parts],
        "diff": "".join(diff),
        "files": [{"path": path, "text": text} for path, text in files],
        "issue": issue,
        "left_out": left_out,
    }


def build_prompt(data, nonce=None):
    nonce = nonce or secrets.token_hex(8)

    def block(name, text):
        return f"BEGIN {name} {nonce}\n{text}\nEND {name} {nonce}\n"

    out = [f"Review pull request #{data['pr']} at commit {data['head']}.\n"]
    if data["issue"]:
        out.append(block("ISSUE", f"{data['issue']['title']}\n\n{data['issue']['body']}"))
    out.append(block("DIFF", data["diff"]))
    out += [block(f"FILE {f['path']}", f["text"]) for f in data["files"]]
    if data["left_out"]:
        out.append("Left out of this text:\n" + "\n".join(f"- {x}" for x in data["left_out"]) + "\n")
    out.append("Give the review as the JSON the schema asks for.")
    return "\n".join(out)


def plain(text, limit):
    """Model text as harmless one-line public text: no links, mentions, HTML or Markdown structure."""
    text = re.sub(r"[\x00-\x1f\x7f\u200b-\u200f\u2028-\u202e\u2060-\u2069\ufeff]+", " ", str(text))
    text = re.sub(r"(?i)\b(?:[a-z][a-z0-9+.-]*://|www\.)\S+", "(link removed)", text)
    text = text.replace("&", "＆").replace("<", "‹").replace(">", "›").replace("@", "(at)")
    text = re.sub(r"[\[\]|]", " ", text)
    text = re.sub(r"#(?=\d)", "no. ", text)  # a review must not link or close anything
    text = re.sub(r"(?i)\bGH-(?=\d)", "no. ", text)
    # A commit id would become a link. It has a letter and a digit; a plain number stays as it is.
    text = re.sub(r"(?i)\b(?=[0-9a-f]*[a-f])(?=[0-9a-f]*[0-9])[0-9a-f]{7,40}\b", "(commit)", text)
    # Never read like a review record, which other tools look for.
    text = re.sub(r"\b(CLEAN|BLOCK)\b", lambda m: m.group(0).lower(), text)
    text = re.sub(r"(?i)\bverdict\b", "result", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def verdict_only(result):
    """The verdict without the rest of the tool's output: run artifacts of a public repository are public."""
    if result.get("is_error") or not isinstance(result.get("structured_output"), dict):
        raise Refused("the model returned no usable verdict")
    return {"structured_output": result["structured_output"]}


def report(data, result, model):
    verdict = verdict_only(result)["structured_output"]
    blocking, nits = [], []
    for finding in verdict["findings"]:
        # The path is taken from the diff, never from the model.
        path = finding["file"] if finding["file"] in data["paths"] and SAFE_PATH_RE.fullmatch(finding["file"]) else None
        where = f"`{path}:{int(finding['line'])}`" if path else "(place not in the diff)"
        line = f"- {where}: {plain(finding['problem'], 700)} Fix: {plain(finding['fix'], 350)}"
        (blocking if finding["severity"] == "blocking" else nits).append(line)
    word = "BLOCK" if blocking else "CLEAN with nits" if nits else "CLEAN"
    out = [
        f"{TITLE}{word}**",
        "",
        f"Head {data['head'][:9]}. Reviewer: {plain(model, 20)}, read-only, sees the diff and the changed files only. "
        "This is a trial. It does not count as a review and blocks nothing.",
        "",
        *blocking[:6],
        *nits[:3],
    ]
    hidden = max(0, len(blocking) - 6) + max(0, len(nits) - 3)
    if hidden:
        out.append(f"- {hidden} more not shown.")
    if data["left_out"]:
        names = "; ".join(plain(name, 120) for name in data["left_out"][:5])
        more = f"; and {len(data['left_out']) - 5} more" if len(data["left_out"]) > 5 else ""
        out += ["", f"Not shown in full to the reviewer: {names}{more}."]
    if verdict["owner_decision"]:
        out += ["", f"Needs the maintainer's decision: {plain(verdict['owner_reason'], 500)}"]
    if verdict["not_checked"].strip():
        out += ["", f"Not checked: {plain(verdict['not_checked'], 500)}"]
    return "\n".join(out) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("collect", "prompt", "report"):
        p = sub.add_parser(name)
        if name == "collect":
            p.add_argument("--pr", required=True)
            p.add_argument("--head", default="")
        else:
            p.add_argument("--in", dest="input", required=True)
        if name != "report":
            p.add_argument("--out", required=True)
        else:
            p.add_argument("--result", required=True)
            p.add_argument("--model", required=True)
    p = sub.add_parser("verdict")
    p.add_argument("--result", required=True)
    p.add_argument("--out", required=True)
    sub.add_parser("schema")
    sub.add_parser("pick")
    p = sub.add_parser("post")
    p.add_argument("--pr", required=True)
    p.add_argument("--body", required=True)
    args = parser.parse_args(argv)
    try:
        if "pr" in args and not re.fullmatch(r"[1-9][0-9]{0,6}", args.pr):
            raise Refused("the pull request must be a number")
        if args.cmd == "schema":
            print(json.dumps(SCHEMA))
        elif args.cmd == "pick":
            found = pick()
            if found:
                print("pr={}\nhead={}\nmarker={}".format(*found))
        elif args.cmd == "post":
            post(args.pr, args.body)
        elif args.cmd == "verdict":
            Path(args.out).write_text(json.dumps(verdict_only(json.loads(Path(args.result).read_text()))))
        elif args.cmd == "collect":
            data = collect(args.pr, args.head)
            Path(args.out).write_text(json.dumps(data))
            print(f"#{data['pr']} at {data['head']}: {len(data['paths'])} files, {len(data['diff'])} diff characters, "
                  f"{sum(len(f['text']) for f in data['files'])} context characters, {len(data['left_out'])} left out")
        else:
            data = json.loads(Path(args.input).read_text())
            if args.cmd == "prompt":
                Path(args.out).write_text(build_prompt(data))
            else:
                print(report(data, json.loads(Path(args.result).read_text()), args.model), end="")
    except (Refused, KeyError, TypeError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"red-team trial stopped: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
