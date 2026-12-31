"""Tests of merge_checks.py. No network: `gh` is replaced, and git runs in scratch repositories."""
import contextlib
import copy
import io
import itertools
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import merge_checks as mc

HEAD, OTHER = "a1" * 20, "b2" * 20
SECRET = "zz-sentinel-text"  # stands for any text of a title, a body, a comment or a branch name


def facts(**changes):
    return {
        "unread": [], "paths": ["docs/a.md"], "changed_files": 1, "release": False, "author": mc.OWNER_ID, "head_repo": mc.REPO,
        "base": "main", "same_head": False, "other_writer": False, "labels": set(), "waiting_issues": set(),
        "word": "CLEAN", "sha": HEAD, "covers": True, "ruling_none": True, "runs": [], **changes,
    }  # fmt: skip


def comment(body, author=mc.OWNER_ID, at="2026-01-01T00:00:00Z", **more):
    return {"author": author, "at": at, "body": body, **more}


def states(f):
    return tuple(mc.decide(f)[name][0] for name in (mc.REVIEW, mc.HELD))


class Table(unittest.TestCase):
    def test_every_combination(self):
        """Both pass only for a clean covering verdict, an explicit `ruling: none`, and nothing that holds."""
        count = passed = 0
        holds = [{}, {"labels": {mc.DECISION_LABEL}}, {"author": mc.DEPENDABOT_ID}, {"author": 1}, {"author": None}, {"head_repo": "x/rocky"}, {"head_repo": None},
                 {"release": True}, {"release": None}, {"paths": [".github/x"]}, {"paths": []}, {"paths": None}, {"changed_files": 3000}, {"base": "dev"},
                 {"same_head": True}, {"other_writer": True}, {"waiting_issues": {7}}, {"unread": ["the comments"]}]  # fmt: skip
        for word, covering, ruling, hold in itertools.product(("CLEAN", "BLOCK", None), (True, False, None), (True, False, None), holds):
            count += 1
            with self.subTest(word=word, covers=covering, ruling_none=ruling, hold=hold):
                result = mc.decide(facts(word=word, covers=covering, ruling_none=ruling, **hold))
                (review, review_notes), (held, _) = result[mc.REVIEW], result[mc.HELD]
                clean = word == "CLEAN" and covering is True
                undecided = hold.get("author") == mc.DEPENDABOT_ID or "labels" in hold or (clean and ruling is not True)
                if word == "BLOCK" and covering is True:
                    self.assertEqual(review, "fail")
                elif undecided:
                    self.assertEqual((review, review_notes, held), ("pass", ["not decided"], "fail"))
                else:
                    self.assertEqual((review, review_notes), ("pass" if clean else "waiting", []))
                self.assertEqual((review, held) == ("pass", "pass"), clean and ruling is True and not hold)
                if hold:
                    self.assertEqual(held, "fail")
                passed += (review, held) == ("pass", "pass")
        self.assertEqual((count, passed), (3 * 3 * 3 * len(holds), 1))

    def test_file_count(self):
        self.assertEqual(states(facts(paths=["docs/a"] * 2999)), ("pass", "pass"))
        self.assertEqual(states(facts(paths=["docs/a"] * 3000)), ("pass", "fail"))

    def test_report_mode_is_always_neutral(self):
        for state, notes in itertools.product(("pass", "fail", "waiting"), ([], ["a", "b"])):
            body = mc.payload(state, notes, "report", HEAD)
            self.assertEqual((body["status"], body["conclusion"]), ("completed", "neutral"))
        self.assertEqual(mc.payload("pass", [], "report", HEAD)["output"]["title"], "would pass")
        self.assertEqual(mc.payload("fail", ["a", "b"], "report", HEAD)["output"]["title"], "would block: a (and 1 more)")
        self.assertEqual(mc.payload("waiting", [], "report", HEAD)["output"]["title"], "waiting for a review")

    def test_enforce_mode(self):
        self.assertEqual(mc.payload("pass", [], "enforce", HEAD)["conclusion"], "success")
        self.assertEqual(mc.payload("fail", ["a"], "enforce", HEAD)["conclusion"], "failure")
        waiting = mc.payload("waiting", [], "enforce", HEAD)
        self.assertEqual(waiting["status"], "in_progress")
        self.assertNotIn("conclusion", waiting)


class Records(unittest.TestCase):
    def read(self, *texts):
        r = mc.read_records([t if isinstance(t, dict) else comment(t) for t in texts])
        return r["word"], r["sha"], r["ruling_none"]

    def test_forms(self):
        for text, want in {
            "Verdict: CLEAN with nits · ruling: none\nHead b42b576ea. Reviewer: x": ("CLEAN", "b42b576ea", True),
            "**Verdict: CLEAN**\r\n**Head b42b576ea**\r\nruling: none": ("CLEAN", "b42b576ea", True),
            "**Verdict:** CLEAN for b42b576ea\nruling: none.": ("CLEAN", "b42b576ea", True),
            "__Verdict: BLOCK__\nHead b42b576ea\nruling: none": ("BLOCK", "b42b576ea", True),
            "note\nVerdict: BLOCK for " + HEAD: ("BLOCK", HEAD, False),
            "Verdict: CLEAN with nits (head b42b576ea)": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN · ruling: persisted\nHead b42b576ea": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN · ruling: none needed\nHead b42b576ea": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN\nHead b42b576ea\nruling:": ("CLEAN", "b42b576ea", False),
            # Records that say neither.
            "Verdict: incomplete · ruling: none\nHead b42b576ea": (None, "b42b576ea", True),
            "Verdict: CLEAN if the typo goes · ruling: none\nHead b42b576ea": (None, "b42b576ea", True),
            "Verdict: ~~CLEAN~~ · ruling: none\nHead b42b576ea": (None, "b42b576ea", True),
            "Verdict: CLEAN | CLEAN with nits | BLOCK\nHead b42b576ea\nruling: none | <kind>": (None, "b42b576ea", True),
            "Verdict: clean\nHead b42b576ea\nruling: none": (None, "b42b576ea", True),
            # Two verdicts, two commits, no commit, a short commit.
            "Verdict: CLEAN\nVerdict: BLOCK\nHead b42b576ea\nruling: none": ("BLOCK", "b42b576ea", True),
            "Verdict: CLEAN for b42b576ea\nHead c42b576ea\nruling: none": ("CLEAN", None, True),
            "Verdict: CLEAN · ruling: none": ("CLEAN", None, True),
            "Verdict: CLEAN · ruling: none\nHead b42b57": ("CLEAN", None, True),
        }.items():  # fmt: skip
            with self.subTest(text=text):
                self.assertEqual(self.read(text), want)

    def test_not_a_record(self):
        for text in ("> Verdict: CLEAN\n> Head b42b576ea\n> ruling: none", "the verdict is fine", "", None):
            with self.subTest(text=text):
                self.assertIsNone(mc.parse_record(text))

    def test_hidden_or_loose_verdict_is_never_clean(self):
        for text in ("```\nVerdict: CLEAN · ruling: none\nHead b42b576ea\n```", "<!-- Verdict: CLEAN -->\nHead b42b576ea\nruling: none",
                     "~~~\nVerdict: CLEAN", f"Verdict: CLEAN for {HEAD}\nruling: none\n```\nVerdict: BLOCK\n```", "Red-team verdict: BLOCK", "Red team, head b42b576ea: CLEAN"):  # fmt: skip
            with self.subTest(text=text):
                self.assertIsNone(mc.parse_record(text)["word"])

    def test_the_newest_record_decides(self):
        clean = comment(f"Verdict: CLEAN · ruling: none\nHead {HEAD}", at="2026-01-02T00:00:00Z")
        for body in (f"Verdict: BLOCK · ruling: none\nHead {HEAD}", "Verdict: BLOCK", "Verdict: incomplete", "Red-team verdict: BLOCK"):
            later, earlier = (comment(body, at=f"2026-01-0{day}T00:00:00Z") for day in (3, 1))
            with self.subTest(body=body):
                self.assertNotEqual(self.read(clean, later)[0], "CLEAN")
                self.assertEqual(self.read(later, clean), self.read(clean, later))
                self.assertEqual(self.read(clean, earlier)[0], "CLEAN")
                self.assertIsNone(self.read(clean, {**later, "at": clean["at"]})[0])

    def test_a_stranger_changes_nothing(self):
        for author in (1, 41898282, mc.DEPENDABOT_ID, None):
            self.assertEqual(self.read(comment(f"Verdict: CLEAN · ruling: none\nHead {HEAD}", author=author)), (None, None, False))
        block = comment("Verdict: BLOCK · ruling: schema", author=1, at="2026-02-01T00:00:00Z")
        self.assertEqual(self.read(f"Verdict: CLEAN · ruling: none\nHead {HEAD}", block), ("CLEAN", HEAD, True))

    def test_a_kind_in_any_record_counts(self):
        old = comment("Verdict: BLOCK · ruling: schema\nHead c42b576ea", at="2025-01-01T00:00:00Z")
        self.assertEqual(self.read(old, f"Verdict: CLEAN · ruling: none\nHead {HEAD}"), ("CLEAN", HEAD, False))

    def test_dismissed_and_undated(self):
        text = f"Verdict: CLEAN · ruling: none\nHead {HEAD}"
        self.assertIsNone(self.read(comment(text, dismissed=True))[0])
        with self.assertRaises(mc.Unread):
            self.read(comment(text, at=None))


class HoldRules(unittest.TestCase):
    def test_paths(self):
        for path in ("engine/install.sh", "AGENTS.md", "docs/CLAUDE.md", "AGENT_REVIEW.md", ".claude/skills/a/SKILL.md", "engine/.agents/skills/x",
                     ".claude/settings.json", "x/.claude/hooks/a.sh", ".mcp.json", ".git-hooks/commit-msg", "scripts/setup-agent-tools.sh", ".github/CODEOWNERS",
                     ".github/workflows/merge-checks.yml", "scripts/red_team/prompt.md", "scripts/attribution_gate.sh",
                     "scripts/merge_checks/merge_checks.py", "scripts/merge_checks/test_merge_checks.py", ".github/a\nb"):  # fmt: skip
            with self.subTest(path=path):
                self.assertEqual(states(facts(paths=["docs/a.md", path])), ("pass", "fail"))
        for path in ("engine/CHANGELOG.md", "docs/github/a", "scripts/red_team.md", "engine/crates/a/install.sh"):
            with self.subTest(path=path):
                self.assertEqual(states(facts(paths=[path])), ("pass", "pass"))

    def test_release(self):
        for title, branch in (("chore: release engine 2.0.0", "x"), ("chore(sdk): cut 0.40", "x"), ("Release 2.0", "x"), ("fix: a", "release/engine-2.0"), ("fix: a", "chore/engine-2-cut")):
            self.assertTrue(mc.names_a_release(title, branch), (title, branch))
        for title, branch in (("fix(engine): release the lock", "fix/lock"), ("docs: a shortcut", "docs/shortcut"), (None, None)):
            self.assertFalse(mc.names_a_release(title, branch), (title, branch))
        toml, js = "engine/Cargo.toml", "editors/vscode/package.json"
        for path, line, want in ((toml, '+version = "2.0.0"', True), (js, '-  "version": "1.0"', True), (toml, 'workspace.package.version = "2"', False),
                                 (toml, '+workspace.package.version = "2"', True), (toml, '+rust-version = "1.90"', False), (toml, '+serde = { version = "1" }', False)):  # fmt: skip
            self.assertIs(mc.bumps_a_version([path], {path: f"--- a\n+++ b\n@@ -1 +1 @@\n{line}\n"}), want, line)
        self.assertIs(mc.bumps_a_version(["docs/a", "engine/Cargo.lock"], {}), False)
        for patches in ({}, {toml: ""}, {toml: "old mode 100644\nnew mode 100755\n"}):
            self.assertIsNone(mc.bumps_a_version([toml], patches))

    def test_closed_issues(self):
        for text in ("Closes #12", "this does NOT close #12", "fixes: #12", "Resolved rocky-data/rocky#12", "fix https://github.com/rocky-data/rocky/issues/12", "closes GH-12"):
            self.assertEqual(mc.closed_issues([text], "x"), {12}, text)
        for text in ("see #12", "Closes other/repo#12", "encloses #12", None):
            self.assertEqual(mc.closed_issues([text], None), set(), text)
        self.assertEqual(mc.closed_issues([None, "closes #1", "fixes #2"], "issue/3-a"), {1, 2, 3})
        self.assertEqual(mc.closed_issues([], "fix/4-a"), {4})
        self.assertEqual(mc.closed_issues([], "docs/4-a"), set())


class Scratch(unittest.TestCase):
    """A scratch origin and a clone of it, with the script's git calls pointed at the clone."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.origin, self.clone = Path(folder.name, "origin"), Path(folder.name, "clone")
        self.origin.mkdir()
        self.sh("init", "-q", "-b", "main")
        self.sh("config", "uploadpack.allowAnySHA1InWant", "true")
        self.base = self.commit({"a.rs": "".join(f"line {i}\n" for i in range(40)), "engine/CHANGELOG.md": "old\n", "engine/Cargo.toml": 'version = "1"\n'})
        subprocess.run(["git", "clone", "-q", str(self.origin), str(self.clone)], check=True, capture_output=True)
        patch = mock.patch.object(mc, "HERE", self.clone)
        patch.start()
        self.addCleanup(patch.stop)
        self.sh("checkout", "-q", "-b", "work")

    def sh(self, *args):
        config = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null"]
        return subprocess.run(["git", "-C", str(self.origin), *config, *args], check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, files, message="m"):
        for name, text in files.items():
            path = self.origin / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text if isinstance(text, bytes) else text.encode())
        self.sh("add", "-A")
        self.sh("commit", "-q", "-m", message)
        return self.sh("rev-parse", "HEAD")

    def edit(self, line, text, name="a.rs"):
        lines = (self.origin / name).read_text().splitlines()
        lines[line] = text
        return {name: "\n".join(lines) + "\n"}

    def move_main(self, files=None):
        self.sh("checkout", "-q", "main")
        sha = self.commit(files or self.edit(1, "from main"))
        self.sh("checkout", "-q", "work")
        return sha

    def covers(self, head, named):
        mc.fetch("refs/heads/main", "x")
        tip = mc.git("rev-parse", "FETCH_HEAD", what="x").decode().strip()
        mc.fetch(head, "x")
        return mc.covers(tip, head, named)


class Coverage(Scratch):
    def test_same_commit(self):
        head = self.commit(self.edit(5, "new"))
        self.assertTrue(self.covers(head, head[:9]))
        self.assertFalse(self.covers(head, None))

    def test_clean_merge_and_changelog_keep_the_verdict(self):
        reviewed = self.commit(self.edit(20, "new"))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        head = self.commit({"engine/CHANGELOG.md": "an entry\n"})
        self.assertTrue(self.covers(head, reviewed[:9]))

    def test_a_merge_commit_that_carries_a_code_change(self):
        reviewed = self.commit(self.edit(20, "new"))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), reviewed[:9]))
        self.sh("reset", "-q", "--hard", reviewed)
        self.sh("merge", "-q", "--no-commit", "--no-ff", "main")
        head = self.commit(self.edit(30, "slipped in"))
        self.assertEqual(len(self.sh("rev-list", "--parents", "-n1", head).split()), 3)  # it is a merge
        self.assertFalse(self.covers(head, reviewed[:9]))

    def test_later_changes(self):
        reviewed = self.commit({**self.edit(20, "new"), "logo.png": b"\0one"})
        for files in (self.edit(21, "more"), {"logo.png": b"\0two"}, {"new.txt": "x\n"}, {"docs/engine/CHANGELOG.md": "x\n"}):
            self.assertFalse(self.covers(self.commit(files), reviewed[:9]))
            self.sh("reset", "-q", "--hard", reviewed)
        (self.origin / "a.rs").chmod(0o755)
        self.assertFalse(self.covers(self.commit({}), reviewed[:9]))

    def test_a_reviewed_commit_that_left_the_branch(self):
        reviewed = self.commit(self.edit(20, "new"), "first message")
        self.sh("commit", "-q", "--amend", "-m", "second message")
        head = self.sh("rev-parse", "HEAD")
        with mock.patch.object(mc, "get", return_value={"sha": reviewed}):
            self.assertTrue(self.covers(head, reviewed[:9]))
        for answer in ({"sha": OTHER}, {}):
            with mock.patch.object(mc, "get", return_value=answer), self.assertRaises(mc.Unread):
                self.covers(head, "c" * 9)

    def test_an_empty_comparison_covers_nothing(self):
        head = self.commit({"engine/CHANGELOG.md": "entry\n"})
        self.assertFalse(self.covers(head, self.base[:9]))


class WholeRun(Scratch):
    """evaluate() from the pull request to the output, with a fake GitHub."""

    def setUp(self):
        super().setUp()
        self.head = self.commit(self.edit(20, "new"), SECRET)
        self.pr = {"number": 5, "state": "open", "title": f"fix: {SECRET}", "body": f"{SECRET}. Closes #9", "comments": 1, "changed_files": 1,
                   "labels": [{"name": SECRET}], "user": {"id": mc.OWNER_ID}, "base": {"ref": "main"},
                   "head": {"sha": self.head, "ref": f"fix/8-{SECRET}", "repo": {"full_name": mc.REPO}}}  # fmt: skip
        self.comments = [{"user": {"id": mc.OWNER_ID}, "created_at": "2026-01-01T00:00:00Z", "body": f"Verdict: CLEAN · ruling: none\nHead {self.head}\n{SECRET}"}]
        self.issue_labels, self.runs, self.sent, self.fails = [], [], [], ()

    def review(self, head):
        """Make `head` the head of the pull request, with a clean record for it."""
        self.pr["head"]["sha"] = head
        self.comments[0]["body"] = f"Verdict: CLEAN · ruling: none\nHead {head}"

    def get(self, path, what, pages=None):
        if any(part in path for part in self.fails):
            raise mc.Unread(what)
        for part, answer in (("/comments", self.comments), ("/reviews", []), ("/check-runs", self.runs), ("/pulls?", [self.pr, {"number": 7, "head": {"sha": OTHER}}]), ("/pulls/5", self.pr),
                             ("/issues/", {"labels": self.issue_labels})):  # fmt: skip
            if part in path:
                return copy.deepcopy(answer)
        raise AssertionError(path)

    def send(self, method, path, body):
        self.sent.append((method, path, body))
        return {"status": body["status"], "conclusion": body.get("conclusion")}

    def evaluate(self, mode="enforce", write=True):
        self.sent = []
        out = io.StringIO()
        with mock.patch.object(mc, "get", self.get), mock.patch.object(mc, "send", self.send), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            mc.evaluate(5, mode, write)
        self.assertNotIn(SECRET, out.getvalue() + json.dumps(self.sent))
        return {body["name"]: body.get("conclusion", body["status"]) for _, _, body in self.sent if "name" in body}

    def assert_held(self, reason, review="success"):
        """Held, and for this reason: a crash of the evaluation holds too, and would hide a missing rule."""
        self.assertEqual(self.evaluate(), {mc.REVIEW: review, mc.HELD: "failure"})
        held = next(body["output"] for _, _, body in self.sent if body["name"] == mc.HELD)
        self.assertRegex(held["summary"], rf"(?m)^- {reason}")

    def test_both_pass(self):
        self.assertEqual(self.evaluate(), {mc.REVIEW: "success", mc.HELD: "success"})
        self.assertTrue(all(body["head_sha"] == self.head for _, _, body in self.sent))
        self.assertEqual(self.evaluate("report"), {mc.REVIEW: "neutral", mc.HELD: "neutral"})

    def test_dry_run_writes_nothing(self):
        self.assertEqual(self.evaluate(write=False), {})

    def test_each_failed_read_holds(self):
        for part, review in (("/comments", "in_progress"), ("/reviews", "in_progress"), ("/issues/9", "success"), ("/issues/8", "success"), ("/pulls?", "success")):
            with self.subTest(part=part):
                self.fails = (part,)
                self.assert_held("could not read ", review)

    def test_each_failed_git_read_holds(self):
        real = mc.git
        self.comments[0]["body"] = f"Verdict: CLEAN · ruling: none\nHead {self.base}"
        for command, review in (("fetch", "in_progress"), ("merge-base", "in_progress"), ("log", "in_progress"), ("diff", "in_progress"), ("cat-file", "in_progress"), ("rev-parse", "in_progress")):
            def broken(*args, what, stop=command):
                if args[0] == stop:
                    raise mc.Unread(what)
                return real(*args, what=what)

            with self.subTest(command=command), mock.patch.object(mc, "git", broken):
                self.assert_held("could not read ", review)

    def test_unreadable_check_runs_never_pass(self):
        self.fails = ("/check-runs",)
        with self.assertRaises(mc.Unread):
            self.evaluate()
        self.assertEqual(self.sent, [])

    def test_a_short_comment_list_and_a_surprise_hold(self):
        self.pr["comments"] = 2
        self.assert_held("could not read the comments", "in_progress")
        with mock.patch.object(mc, "decide", side_effect=KeyError(SECRET)):
            self.assert_held("the evaluation failed", "in_progress")

    def test_old_name_of_a_rename(self):
        self.move_main({".mcp.json": "{}\n" * 30})
        self.sh("reset", "-q", "--hard", "main")
        self.sh("mv", ".mcp.json", "plain.json")
        self.review(self.commit({}))
        self.assert_held(r"changes \.mcp\.json")

    def test_version_line(self):
        self.review(self.commit({"engine/Cargo.toml": 'version = "2"\n'}))
        self.assert_held("a release")

    def test_commit_message_closes_an_issue(self):
        self.pr.update(body="", title="fix: a")
        self.pr["head"]["ref"] = "x"
        self.issue_labels = [{"name": mc.DECISION_LABEL}]
        self.assertEqual(self.evaluate()[mc.HELD], "success")
        self.review(self.commit({"b": "b\n"}, "closes #9"))
        self.assert_held("closes #9, ")

    def test_an_issue_that_waits(self):
        self.issue_labels = [{"name": "Blocked-Decision"}]
        self.assert_held("closes #8, ")

    def test_skips_a_closed_pull_request_and_another_base(self):
        self.pr["state"] = "closed"
        self.assertEqual(self.evaluate(), {})
        self.pr.update(state="open", base={"ref": "dev"})
        self.assertEqual(self.evaluate(), {})

    def written(self, name, body, **more):
        return {"id": 1, "name": name, "app": {"id": mc.ACTIONS_APP_ID}, "external_id": mc.EXTERNAL_ID, "conclusion": None, **body, **more}

    def test_an_existing_result_is_updated_in_place(self):
        old = mc.payload("pass", [], "enforce", self.head)
        self.runs = [self.written(mc.REVIEW, old, id=1), self.written(mc.HELD, old, id=2)]
        self.evaluate()
        self.assertEqual(self.sent, [])  # nothing changed, nothing is written
        self.comments, self.pr["comments"] = [], 0  # the review was deleted
        self.evaluate()
        self.assertEqual([(m, p.rsplit("/")[-1], b["status"]) for m, p, b in self.sent], [("PATCH", "1", "in_progress")])

    def test_a_finished_result_that_does_not_reopen(self):
        run = self.written(mc.REVIEW, mc.payload("pass", [], "enforce", self.head))
        answers = [{"status": "completed", "conclusion": "success"}, {"status": "completed", "conclusion": "action_required"}]
        with mock.patch.object(mc, "send", side_effect=answers) as send:
            mc.publish(mc.REVIEW, self.head, mc.payload("waiting", [], "enforce", self.head), [run])
        self.assertEqual(send.call_args[0][2]["conclusion"], "action_required")

    def test_another_writer_of_the_same_name(self):
        self.runs = [self.written(mc.REVIEW, mc.payload("pass", [], "enforce", self.head), external_id="job")]
        self.assert_held("another check run")

    def test_same_head_in_another_pull_request(self):
        real = self.get
        twin = {**self.pr, "number": 6}
        with mock.patch.object(self, "get", lambda path, what, pages=None: [self.pr, twin] if "/pulls?" in path else real(path, what, pages)):
            self.assert_held("another open pull request")


class Commands(unittest.TestCase):
    def run_main(self, *args, env=(), **patches):
        out = io.StringIO()
        with mock.patch.multiple(mc, REPO=mc.REPO, **patches), mock.patch.dict(os.environ, dict(env)), mock.patch("sys.argv", ["x", *args]), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            return mc.main(), out.getvalue()

    def test_pick(self):
        row = {"base": {"ref": "main"}, "user": {"id": mc.OWNER_ID}, "head": {"sha": HEAD}}
        rows = [{**row, "number": 1}, {**row, "number": 2, "user": None}, {**row, "number": 3, "base": {"ref": "dev"}}, {**row, "number": 4}]
        for number, want in (("", "prs=[4, 1, 2]\n"), ("1", "prs=[1]\n"), ("3", "prs=[]\n"), ("9", "prs=[]\n")):
            self.assertEqual(self.run_main("pick", env={"EVENT_PR": number}, get=lambda *a, **k: rows), (0, want))
        self.assertEqual(self.run_main("pick", env={"EVENT_PR": SECRET}), (1, "::error::could not read the event\n"))

    def test_an_error_prints_fixed_words(self):
        def surprise(*args):
            raise ValueError(SECRET)

        self.assertEqual(self.run_main("evaluate", "--pr", "5", evaluate=surprise), (1, "::error::the run failed\n"))

    def test_get_reads_every_page_and_only_reads(self):
        done = subprocess.CompletedProcess([], 0, b'[{"a": 1}][{"a": 2}]', b"")
        with mock.patch.object(subprocess, "run", return_value=done) as run:
            self.assertEqual(mc.get("p", "x", pages=""), [{"a": 1}, {"a": 2}])
        self.assertEqual(run.call_args[0][0][:4], ["gh", "api", "--method", "GET"])
        for bad in (subprocess.CompletedProcess([], 1, b"", SECRET.encode()), subprocess.CompletedProcess([], 0, b"{", b""), subprocess.CompletedProcess([], 0, b"", b"")):
            with mock.patch.object(subprocess, "run", return_value=bad), mock.patch.object(mc.time, "sleep"), self.assertRaisesRegex(mc.Unread, "^the comments$"):
                mc.get("p", "the comments", pages="")

    def test_unusual_path_is_not_printed(self):
        notes = mc.decide(facts(paths=[f".github/{SECRET} $(x)\n"]))[mc.HELD][1]
        self.assertEqual(notes, ["changes a path with unusual characters"])


if __name__ == "__main__":
    unittest.main()
