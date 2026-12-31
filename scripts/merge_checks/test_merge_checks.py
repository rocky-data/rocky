"""Tests of merge_checks.py. No network: `gh` is replaced, and git runs in scratch repositories."""
import contextlib
import copy
import io
import itertools
import json
import os
import shutil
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
        "breaking": False, "word": "CLEAN", "sha": HEAD, "covers": True, "ruling_none": True, **changes,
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
                 {"same_head": True}, {"breaking": True}, {"other_writer": True}, {"other_writer": None}, {"waiting_issues": {7}}, {"unread": ["the comments"]}]  # fmt: skip
        for word, covering, ruling, hold in itertools.product(("CLEAN", "BLOCK", None), (True, False, None), (True, False, None), holds):
            count += 1
            with self.subTest(word=word, covers=covering, ruling_none=ruling, hold=hold):
                result = mc.decide(facts(word=word, covers=covering, ruling_none=ruling, **hold))
                (review, review_notes), (held, _) = result[mc.REVIEW], result[mc.HELD]
                clean = word == "CLEAN" and covering is True
                if "other_writer" in hold or (word == "BLOCK" and covering is True):
                    self.assertEqual(review, "fail")
                elif clean and ruling is not True:
                    self.assertEqual((review, review_notes, held), ("pass", ["not decided"], "fail"))
                elif clean:
                    self.assertEqual((review, review_notes), ("pass", []))
                elif hold.get("author") == mc.DEPENDABOT_ID:
                    self.assertEqual((review, review_notes, held), ("pass", ["not decided: not reviewed"], "fail"))
                else:
                    self.assertEqual((review, review_notes), ("waiting", []))
                self.assertEqual((review, held) == ("pass", "pass"), clean and ruling is True and not hold)
                if hold:
                    self.assertEqual(held, "fail")
                passed += (review, held) == ("pass", "pass")
        self.assertEqual((count, passed), (3 * 3 * 3 * len(holds), 1))

    def test_no_facts(self):
        self.assertEqual([state for state, _ in mc.broken("x").values()], ["fail", "fail"])

    def test_file_count(self):
        self.assertEqual(states(facts(changed_files=3000)), ("pass", "fail"))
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
            "Verdict: **CLEAN with nits** at head `b42b576ea`\n**ruling:** `none`": ("CLEAN", "b42b576ea", True),
            "Verdict: CLEAN · **ruling: none**\nHead b42b576ea": ("CLEAN", "b42b576ea", True),
            "__Verdict: BLOCK__\nHead b42b576ea\nruling: none": ("BLOCK", "b42b576ea", True),
            "note\nVerdict: BLOCK for " + HEAD: ("BLOCK", HEAD, False),
            "Verdict: CLEAN with nits (head b42b576ea)": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN · ruling: persisted\nHead b42b576ea": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN · ruling: none needed\nHead b42b576ea": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN\nHead b42b576ea\nruling:": ("CLEAN", "b42b576ea", False),
            **{f"Verdict: CLEAN · ruling: {kind}\nHead b42b576ea": ("CLEAN", "b42b576ea", False)
               for kind in ("none, default", "none; schema", "none | schema", "none (but ask)", "none. Then ask", "none · ask", "nonesuch", "n/a")},
            "Verdict: CLEAN\nHead b42b576ea\n```\nruling: none\n```": ("CLEAN", "b42b576ea", False),
            "Verdict: CLEAN\nHead b42b576ea\n<!-- ruling: none -->": ("CLEAN", "b42b576ea", False),
            # A condition is not a verdict.
            **{f"Verdict: CLEAN{tail}\nHead b42b576ea\nruling: none": (None, "b42b576ea", True)
               for tail in (". Do not merge before Friday", " (once the test is in)", " for docs, block for engine", " with nits, after the fix", " with doubts", " - almost", " | BLOCK")},
            "Verdict: CLEAN for b42b576ea once the test is in\nruling: none": (None, "b42b576ea", True),
            # Records that say neither.
            "Verdict: incomplete · ruling: none\nHead b42b576ea": (None, "b42b576ea", True),
            "Verdict: CLEAN if the typo goes · ruling: none\nHead b42b576ea": (None, "b42b576ea", True),
            "Verdict: ~~CLEAN~~ · ruling: none\nHead b42b576ea": (None, "b42b576ea", True),
            "Verdict: CLEAN | CLEAN with nits | BLOCK\nHead b42b576ea\nruling: none | <kind>": (None, "b42b576ea", False),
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
        for text in ("> Verdict: CLEAN\n> Head b42b576ea\n> ruling: none", "the verdict is fine", "    Verdict: CLEAN\n    ruling: none", "\tVerdict: CLEAN", "Decision on the open choice: keep the default.",
                     "The new head only blocks a typo. Blocks merge: no", "", None):
            with self.subTest(text=text):
                self.assertIsNone(mc.parse_record(text))

    def test_hidden_or_loose_verdict_is_never_clean(self):
        for text in ("```\nVerdict: CLEAN · ruling: none\nHead b42b576ea\n```", "<!-- Verdict: CLEAN -->\nHead b42b576ea\nruling: none",
                     "~~~\nVerdict: CLEAN", f"Verdict: CLEAN for {HEAD}\nruling: none\n```\nVerdict: BLOCK\n```", "Red-team verdict: BLOCK", "Red team, head b42b576ea: CLEAN"):  # fmt: skip
            with self.subTest(text=text):
                self.assertIsNone(mc.parse_record(text)["word"])

    def test_an_indented_verdict_beside_a_record_is_unclear(self):
        self.assertIsNone(mc.parse_record(f"Verdict: CLEAN for {HEAD}\n\n    Verdict: BLOCK")["word"])

    def test_a_later_text_is_unclear_until_a_newer_record(self):
        def at(day, body):
            return comment(body, at=f"2026-01-0{day}T00:00:00Z")

        clean = f"Verdict: CLEAN · ruling: none\nHead {HEAD}"
        for body in ("This is a BLOCK.", "> Verdict: BLOCK\nnot fixed", "Wait.\nruling:", "Wait. **ruling:**", "    a BLOCK in code"):
            with self.subTest(body=body):
                self.assertEqual(self.read(at(1, clean), at(2, body)), (None, None, False))
                self.assertEqual(self.read(at(1, clean), at(2, body), at(3, clean)), ("CLEAN", HEAD, True))
        for body in ("Decision on the open choice: keep it.", "The branch is updated."):
            self.assertEqual(self.read(at(1, clean), at(2, body)), ("CLEAN", HEAD, True))

    def test_a_kind_in_an_ordinary_text_counts(self):
        for body in ("ruling: schema", "Note. Ruling: schema", "> ruling: schema", "```\nruling: schema\n```"):
            self.assertEqual(self.read(comment(body, at="2025-01-01T00:00:00Z"), f"Verdict: CLEAN · ruling: none\nHead {HEAD}"), ("CLEAN", HEAD, False), body)

    def test_two_in_the_same_second(self):
        clean, block, odd = (f"Verdict: {word} · ruling: none\nHead {HEAD}" for word in ("CLEAN", "BLOCK", "later"))
        self.assertEqual(self.read(clean, clean)[0], "CLEAN")
        for texts, want in (((clean, block), "BLOCK"), ((odd, clean, block), "BLOCK"), ((clean, odd), None), ((clean, clean.replace(HEAD, OTHER)), None), ((clean, "Verdict: CLEAN for " + HEAD), None)):
            self.assertEqual({self.read(*order)[0] for order in itertools.permutations(texts)}, {want})

    def test_the_newest_record_decides(self):
        clean = comment(f"Verdict: CLEAN · ruling: none\nHead {HEAD}", at="2026-01-02T00:00:00Z")
        for body in (f"Verdict: BLOCK · ruling: none\nHead {HEAD}", "Verdict: BLOCK", "Verdict: incomplete", "Red-team verdict: BLOCK"):
            later, earlier = (comment(body, at=f"2026-01-0{day}T00:00:00Z") for day in (3, 1))
            with self.subTest(body=body):
                self.assertNotEqual(self.read(clean, later)[0], "CLEAN")
                self.assertEqual(self.read(later, clean), self.read(clean, later))
                self.assertEqual(self.read(clean, earlier)[0], "CLEAN")
                self.assertNotEqual(self.read(clean, {**later, "at": clean["at"]})[0], "CLEAN")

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
                     "scripts/merge_checks/merge_checks.py", "scripts/merge_checks/test_merge_checks.py", ".github/a\nb",
                     ".GitHub/workflows/a.yml", "agents.md", "Justfile", "justfile", "CLAUDE.local.md", "x/GEMINI.md", ".claude/new/a", "x/.agents/a", ".cursor/rules/a", "x/.codex/a",
                     ".vscode/tasks.json", "docs/CODEOWNERS", "scripts/changelog_gate.sh", "scripts/lint-adapter-boundary.sh", "scripts/setup-rulesets.sh", "scripts/tests/a.test.sh"):  # fmt: skip
            with self.subTest(path=path):
                self.assertEqual(states(facts(paths=["docs/a.md", path])), ("pass", "fail"))
        for path in ("engine/CHANGELOG.md", "docs/github/a", "scripts/red_team.md", "engine/crates/a/install.sh", ".vscode/settings.json", "docs/justfile.md"):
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
        for text in ("Closes #12", "this does NOT close #12", "fixes: #12", "Resolved rocky-data/rocky#12", "fix https://github.com/rocky-data/rocky/issues/12", "closes GH-12", "Closes [#12](https://example.com)", "Closes [rocky-data/rocky#12](x)", "fixes **#12**"):
            self.assertEqual(mc.closed_issues([text], "x"), {12}, text)
        for text in ("see #12", "Closes other/repo#12", "encloses #12", None):
            self.assertEqual(mc.closed_issues([text], None), set(), text)
        self.assertEqual(mc.closed_issues([None, "closes #1", "fixes #2"], "issue/3-a"), {1, 2, 3})
        self.assertEqual(mc.closed_issues([], "fix/4-a"), {4})
        self.assertEqual(mc.closed_issues([], "docs/4-a"), set())


class Scratch(unittest.TestCase):
    """A scratch origin and a clone of it, with the script's git calls pointed at the clone."""

    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.template = Path(folder.name)
        one = cls()
        one.origin = cls.template / "origin"
        one.origin.mkdir()
        one.sh("init", "-q", "-b", "main")
        one.sh("config", "uploadpack.allowAnySHA1InWant", "true")
        cls.base = one.commit({"a.rs": "".join(f"line {i}\n" for i in range(40)), mc.CHANGELOG: "old\n", "engine/Cargo.toml": 'version = "1"\n'})
        one.sh("clone", "-q", ".", "../clone")
        one.sh("checkout", "-q", "-b", "work")

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        shutil.copytree(self.template, folder.name, dirs_exist_ok=True)
        self.origin, clone = Path(folder.name, "origin"), Path(folder.name, "clone")
        subprocess.run(["git", "-C", str(clone), "remote", "set-url", "origin", str(self.origin)], check=True)
        patch = mock.patch.object(mc, "ROOT", clone)
        patch.start()
        self.addCleanup(patch.stop)

    def sh(self, *args, check=True):
        env = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
        config = ["-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "core.hooksPath=/dev/null", "-c", "maintenance.auto=false"]
        return subprocess.run(["git", "-C", str(self.origin), *config, *args], check=check, capture_output=True, text=True, env=env).stdout.strip()

    def commit(self, files, message="m"):
        for name, text in files.items():
            path = self.origin / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(text if isinstance(text, bytes) else text.encode())
        self.sh("add", "-A")
        self.sh("commit", "-q", "--allow-empty", "-m", message)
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
        head = self.commit({"engine/CHANGELOG.md": "old\nan entry\n"})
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

    def test_a_moved_block(self):
        lines = (self.origin / "a.rs").read_text().splitlines()
        def at(place):
            return self.commit({"a.rs": "\n".join(lines[:place] + ["moved()"] + lines[place:]) + "\n"})

        reviewed, moved = at(5), at(30)
        self.assertEqual(*(mc.changed_lines(self.base, self.fetched(sha), "x") for sha in (reviewed, moved)))
        self.assertFalse(self.covers(moved, reviewed))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), moved))
        self.assertFalse(self.covers(self.sh("rev-parse", "HEAD"), reviewed))

    def fetched(self, sha):
        mc.fetch(sha, "x")
        return sha

    def test_a_renamed_file(self):
        self.sh("mv", "a.rs", "b.rs")
        reviewed = self.commit(self.edit(20, "new", "b.rs"))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), reviewed[:9]))

    def test_the_changelog(self):
        """Only added lines are free, and only while it stays a regular file."""
        reviewed = self.commit({**self.edit(20, "new"), mc.CHANGELOG: "old\nmine\n"})
        for text, want in (("old\nmine\nmore\n", True), ("first\nold\n\nmine\n", True), ("old\n", False), ("old\nMINE\n", False), ("mine\n", False), ("", False)):
            with self.subTest(text=text):
                self.assertIs(self.covers(self.commit({mc.CHANGELOG: text}), reviewed[:9]), want)
                self.sh("reset", "-q", "--hard", reviewed)
        path = self.origin / mc.CHANGELOG
        path.unlink()
        self.assertFalse(self.covers(self.commit({}), reviewed[:9]))
        self.sh("reset", "-q", "--hard", reviewed)
        path.unlink()
        path.symlink_to("old\nmine\n")
        self.assertFalse(self.covers(self.commit({}), reviewed[:9]))
        self.sh("reset", "-q", "--hard", reviewed)
        path.chmod(0o755)
        self.assertFalse(self.covers(self.commit({}), reviewed[:9]))

    def test_a_conflict_in_the_changelog(self):
        reviewed = self.commit({**self.edit(20, "new"), mc.CHANGELOG: "old\nmine\n"})
        self.move_main({mc.CHANGELOG: "old\ntheirs\n"})
        for text, want in (("old\ntheirs\nmine\n", True), ("old\nmine\n", False), ("old\ntheirs\n", False)):
            with self.subTest(text=text):
                self.sh("reset", "-q", "--hard", reviewed)
                self.sh("merge", "-q", "main", check=False)
                self.assertIs(self.covers(self.commit({mc.CHANGELOG: text}), reviewed[:9]), want)

    def test_a_conflict_that_was_committed(self):
        reviewed = self.commit(self.edit(1, "mine"))
        main = self.move_main()
        tree = self.sh("merge-tree", "--write-tree", "--no-messages", reviewed, main, check=False).split()[0]
        head = self.sh("commit-tree", tree, "-p", reviewed, "-p", main, "-m", "with conflict markers")
        for sha in (main, reviewed, head):
            mc.fetch(sha, "x")
        self.assertFalse(mc.same_place(main, head, reviewed, "x"))

    def test_binary_content_is_a_changed_line(self):
        one, two = (self.commit({"logo.png": b"\0" + text}) for text in (b"one", b"two"))
        self.assertNotEqual(*(mc.changed_lines(self.base, self.fetched(sha), "x") for sha in (one, two)))

    def test_a_name_of_a_commit(self):
        reviewed = self.commit(self.edit(20, "new"), "first message")
        self.sh("commit", "-q", "--amend", "-m", "second message")
        head = self.sh("rev-parse", "HEAD")
        self.assertTrue(self.covers(head, reviewed))  # all 40 characters: the same change
        self.assertFalse(self.covers(head, reviewed[:9]))  # a short name must be in the pull request
        for named in (head[1:10], head[-9:], self.base[:9], "c" * 9):
            self.assertFalse(self.covers(head, named), named)
        with self.assertRaises(mc.Unread):
            self.covers(head, "c" * 40)

    def test_a_short_name_that_fits_two_commits(self):
        one, two = "abcdef123" + "0" * 31, "abcdef123" + "1" * 31
        for commits, want in (([one], one), ([one, two], None), ([], None), (["0" + one[1:]], None)):
            with mock.patch.object(mc, "git", return_value="\n".join(commits).encode()):
                self.assertEqual(mc.full_sha(OTHER, two, "abcdef123", "x"), want)
        with mock.patch.object(mc, "full_sha", return_value=None):
            self.assertFalse(mc.covers(OTHER, two, "abcdef123"))

    def test_a_git_failure_is_a_failed_read(self):
        with self.assertRaisesRegex(mc.Unread, "^x$"):
            mc.git("rev-parse", "--verify", "no-such-ref", what="x")

    def test_an_empty_comparison_covers_nothing(self):
        head = self.commit({"engine/CHANGELOG.md": "old\nentry\n"})
        self.assertFalse(self.covers(head, self.base))


class WholeRun(Scratch):
    """evaluate() from the pull request to the output, with a fake GitHub."""

    def setUp(self):
        super().setUp()
        self.head = self.commit(self.edit(20, "new"), SECRET)
        self.pr = {"number": 5, "state": "open", "title": f"fix: {SECRET}", "body": f"{SECRET}. Closes #9", "comments": 1,
                   "labels": [{"name": SECRET}], "user": {"id": mc.OWNER_ID}, "base": {"ref": "main"},
                   "head": {"sha": self.head, "ref": f"fix/8-{SECRET}", "repo": {"full_name": mc.REPO}}}  # fmt: skip
        self.comments = [{"user": {"id": mc.OWNER_ID}, "created_at": "2026-01-01T00:00:00Z", "body": f"Verdict: CLEAN · ruling: none\nHead {self.head}\n{SECRET}"}]
        self.issue_labels, self.runs, self.sent, self.fails, self.reviews, self.links, self.rows, self.missing = [], [], [], (), [], [], [], ()
        self.asked = []

    def review(self, head):
        """Make `head` the head of the pull request, with a clean record for it."""
        self.pr["head"]["sha"] = head
        self.comments[0]["body"] = f"Verdict: CLEAN · ruling: none\nHead {head}"

    def link(self, number, *labels, repo=mc.REPO):
        return {"number": number, "repository": {"nameWithOwner": repo}, "labels": {"totalCount": len(labels), "nodes": [{"name": n} for n in labels]}}

    def get(self, path, what, pages=None, query=None):
        self.asked.append(path)
        if any(part in path for part in self.fails):
            raise mc.Unread(what)
        if any(part in path for part in self.missing):
            raise mc.Missing(what)
        links = {"changedFiles": 1, "comments": {"totalCount": self.pr["comments"]}, "closingIssuesReferences": {"totalCount": len(self.links), "nodes": self.links}}
        away = {"number": 7, "head": {"sha": OTHER, "repo": {"full_name": mc.REPO}}, "base": {"ref": "main"}, "user": None}
        for part, answer in (("graphql", {"data": {"repository": {"pullRequest": links}}}), ("/comments", self.comments), ("/reviews", self.reviews), ("/check-runs", self.runs),
                             ("/pulls?", [*([self.pr] if self.pr["state"] == "open" else []), away, *self.rows]), ("/pulls/5", self.pr), ("/issues/", {"labels": self.issue_labels})):  # fmt: skip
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
        self.pr["state"] = "closed"
        self.assertEqual(self.evaluate(write=False), {})
        self.assertIn(f"repos/{mc.REPO}/pulls/5", self.asked)

    def test_each_failed_read_holds(self):
        for part, review in (("/comments", "in_progress"), ("/reviews", "in_progress"), ("/issues/9", "success"), ("/issues/8", "success"), ("graphql", "success")):
            with self.subTest(part=part):
                self.fails = (part,)
                self.assert_held("could not read ", review)

    def test_each_failed_git_read_holds(self):
        real = mc.git
        self.pr["head"]["sha"] = self.commit({mc.CHANGELOG: "old\nmore\n"})  # the record names the commit before it
        self.comments[0]["body"] = f"Verdict: CLEAN · ruling: none\nHead {self.head[:9]}"
        self.assertEqual(self.evaluate(), {mc.REVIEW: "success", mc.HELD: "success"})
        for command, review in (("fetch", "in_progress"), ("merge-base", "in_progress"), ("log", "in_progress"), ("diff", "in_progress"), ("rev-list", "in_progress"), ("rev-parse", "in_progress"), ("merge-tree", "in_progress")):
            def broken(*args, what, stop=command, accept=(0,)):
                if args[0] == stop:
                    raise mc.Unread(what)
                return real(*args, what=what, accept=accept)

            with self.subTest(command=command), mock.patch.object(mc, "git", broken):
                self.assert_held("could not read ", review)

    def test_unreadable_check_runs(self):
        """A new failing pair is written, because an old pass may be there."""
        self.fails = ("/check-runs",)
        self.assertEqual(self.evaluate(), {mc.REVIEW: "failure", mc.HELD: "failure"})
        self.assertEqual([m for m, _, _ in self.sent], ["POST", "POST"])

    def test_an_unreadable_pull_request_is_held(self):
        self.sh("update-ref", "refs/pull/5/head", self.head)
        self.fails = ("/pulls?",)
        self.assertEqual(self.evaluate(), {mc.REVIEW: "failure", mc.HELD: "failure"})
        self.assertEqual({b["head_sha"] for _, _, b in self.sent}, {self.head})
        self.assertIn("could not read the open pull requests", self.sent[0][2]["output"]["title"])
        self.sh("update-ref", "-d", "refs/pull/5/head")
        with self.assertRaises(mc.Unread):
            self.evaluate()

    def test_reviews_count_like_comments(self):
        def review(state):
            return [{"user": {"id": mc.OWNER_ID}, "submitted_at": "2026-01-02T00:00:00Z", "state": state, "body": self.comments[0]["body"]}]

        self.reviews = review("COMMENTED")
        self.assertEqual(self.evaluate()[mc.REVIEW], "success")
        self.reviews = review("DISMISSED")
        self.assertEqual(self.evaluate()[mc.REVIEW], "in_progress")

    def test_the_label(self):
        self.pr["labels"] = [{"name": "Blocked-Decision"}]
        self.assert_held("has the label blocked-decision")
        self.comments, self.pr["comments"] = [], 0  # the label is no review
        self.assert_held("has the label blocked-decision", "in_progress")

    def test_title_and_branch(self):
        title, branch = self.pr["title"], self.pr["head"]["ref"]
        for new_title, new_branch, reason in (("chore: release 2.0", branch, "a release"), (title, "release/2.0", "a release"), ("fix!: drop it", branch, "the title marks a breaking change")):
            self.pr["title"], self.pr["head"]["ref"] = new_title, new_branch
            self.assert_held(reason)

    def test_a_short_comment_list_and_a_surprise_hold(self):
        self.pr["comments"] = 2
        self.assert_held("could not read the comments", "in_progress")
        with mock.patch.object(mc, "decide", side_effect=KeyError(SECRET)):
            self.assert_held("the evaluation failed", "failure")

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
        self.pr["title"] = "fix: closes #9"
        self.assert_held("closes #9, ")
        self.pr["title"] = "fix: a"
        self.pr["body"] = "closes #5"  # its own number
        self.assertEqual(self.evaluate()[mc.HELD], "success")
        self.review(self.commit({"b": "b\n"}, "closes #9"))
        self.assert_held("closes #9, ")

    def test_an_issue_that_waits(self):
        self.issue_labels = [{"name": "Blocked-Decision"}]
        self.assert_held("closes #8, ")

    def test_linked_issues(self):
        self.pr["body"] = ""
        self.links = [self.link(9, "bug")]
        self.assertEqual(self.evaluate()[mc.HELD], "success")
        for link in (self.link(9, "Blocked-Decision"), self.link(9, mc.DECISION_LABEL, repo="other/repo")):
            self.links = [self.link(3), link]
            self.assert_held("closes #9, ")
        self.links = [self.link(9)]
        self.links[0]["labels"]["totalCount"] = 101
        self.assert_held("could not read the linked issues")
        with mock.patch.object(mc, "get", return_value={"data": {"repository": None}, "errors": [SECRET]}), self.assertRaises(mc.Unread):
            mc.linked(5)

    def test_which_issues_are_read(self):
        self.missing = ("/issues/9", "/issues/8")  # they do not exist: nothing to close
        self.assertEqual(self.evaluate()[mc.HELD], "success")
        self.pr["body"] = " ".join(f"closes #{n}" for n in range(100, 131))
        self.assert_held("could not read the closed issues")
        self.pr["user"], self.pr["body"] = {"id": 1}, "closes #9"
        self.asked = []
        self.assert_held("written by another account")
        self.assertFalse([p for p in self.asked if p.rsplit("/", 1)[-1].isdigit()])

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
        with mock.patch.object(mc, "send", side_effect=[answers[0], answers[0]]), self.assertRaises(mc.Unread):
            mc.publish(mc.REVIEW, self.head, mc.payload("waiting", [], "enforce", self.head), [run])

    def test_only_the_conclusion_differs(self):
        body = mc.payload("pass", [], "enforce", self.head)
        self.assertTrue(mc.same(self.written(mc.REVIEW, body), body))
        self.assertFalse(mc.same(self.written(mc.REVIEW, body, conclusion="stale"), body))

    def test_another_writer_of_the_same_name(self):
        """Then a fresh failing pair is newer than the other result. The next run does not write it again."""
        old = mc.payload("pass", [], "enforce", self.head)
        self.runs = [self.written(mc.REVIEW, old, id=1), self.written(mc.HELD, old, id=2), self.written(mc.REVIEW, old, id=3, external_id="job")]
        self.evaluate()
        self.assertEqual([(m, p.rsplit("/")[-1], b["conclusion"], b["output"]["title"]) for m, p, b in self.sent],
                         [(m, p, "failure", f"blocked: {mc.OTHER_WRITER}") for m, p in (("POST", "check-runs"), ("PATCH", "1"), ("PATCH", "2"))])  # fmt: skip
        failing = mc.payload("fail", [mc.OTHER_WRITER], "enforce", self.head)
        self.runs = [self.written(mc.REVIEW, old, id=3, external_id="job"), self.written(mc.REVIEW, failing, id=4), self.written(mc.HELD, failing, id=5)]
        self.evaluate()
        self.assertEqual(self.sent, [])

    def test_a_check_of_another_app_is_not_ours(self):
        old = mc.payload("pass", [], "enforce", self.head)
        self.runs = [self.written(name, old, external_id=ours, app={"id": 1}) for name in (mc.REVIEW, mc.HELD) for ours in ("job", mc.EXTERNAL_ID)]
        self.runs.append(self.written("Clippy", old, external_id="job"))
        self.assertEqual(self.evaluate(), {mc.REVIEW: "success", mc.HELD: "success"})

    def test_a_crash_between_the_writes_leaves_no_false_pass(self):
        for old, new in itertools.product(itertools.product(("pass", "fail", "waiting"), repeat=2), repeat=2):
            shown = dict(zip((mc.REVIEW, mc.HELD), old))
            results = dict(zip((mc.REVIEW, mc.HELD), ((state, []) for state in new)))
            for name in mc.write_order(results)[:1]:  # the second write never happens
                shown[name] = results[name][0]
            if set(shown.values()) == {"pass"}:
                self.assertTrue(new == ("pass", "pass"), (old, new))

    def test_the_order_reaches_the_writes(self):
        self.pr["labels"] = [{"name": mc.DECISION_LABEL}]
        self.evaluate()
        self.assertEqual([b["name"] for _, _, b in self.sent], [mc.HELD, mc.REVIEW])
        self.pr["labels"], self.comments, self.pr["comments"] = [], [], 0
        self.evaluate()
        self.assertEqual([b["name"] for _, _, b in self.sent], [mc.REVIEW, mc.HELD])

    def test_same_head_in_another_pull_request(self):
        self.rows = [{**self.pr, "number": 6}]
        self.assert_held("another open pull request")

    def test_a_fork_with_the_same_head(self):
        own, fork = self.pr, {**self.pr, "number": 6, "user": {"id": 1}, "head": {**self.pr["head"], "repo": {"full_name": "x/rocky"}}}
        self.rows = [fork]
        self.assertEqual(self.evaluate(), {mc.REVIEW: "success", mc.HELD: "success"})
        self.pr, self.rows = {**fork, "number": 5}, [{**own, "number": 6}]
        self.assertEqual(self.evaluate(), {})
        self.rows = []
        self.assertEqual(self.evaluate()[mc.HELD], "failure")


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

    def test_a_failed_list_ends_green(self):
        code, text = self.run_main("pick", env={"EVENT_PR": ""}, get=mock.Mock(side_effect=mc.Unread("x")))
        self.assertEqual((code, text), (0, "::warning::could not read the open pull requests\nprs=[]\n"))

    def test_an_error_prints_fixed_words(self):
        def surprise(*args):
            raise ValueError(SECRET)

        self.assertEqual(self.run_main("evaluate", "--pr", "5", evaluate=surprise), (1, "::error::the run failed\n"))

    def test_get_reads_every_page_and_only_reads(self):
        done = subprocess.CompletedProcess([], 0, b'[{"a": 1}][{"a": 2}]', b"")
        with mock.patch.object(subprocess, "run", return_value=done) as run:
            self.assertEqual(mc.get("p", "x", pages=""), [{"a": 1}, {"a": 2}])
        self.assertEqual(run.call_args[0][0][:4], ["gh", "api", "--method", "GET"])
        self.assertIn("--paginate", run.call_args[0][0])
        gone = subprocess.CompletedProcess([], 1, b'{"message": "Not Found", "status": "404"}', b"")
        with mock.patch.object(subprocess, "run", return_value=gone), mock.patch.object(mc.time, "sleep"):
            with self.assertRaises(mc.Missing):
                mc.get("p", "x")
            with self.assertRaises(mc.Unread) as caught:
                mc.get("p", "x", pages="")
            self.assertNotIsInstance(caught.exception, mc.Missing)
        for bad in (subprocess.CompletedProcess([], 1, b"", SECRET.encode()), subprocess.CompletedProcess([], 0, b"{", b""), subprocess.CompletedProcess([], 0, b"", b"")):
            with mock.patch.object(subprocess, "run", return_value=bad), mock.patch.object(mc.time, "sleep"), self.assertRaisesRegex(mc.Unread, "^the comments$"):
                mc.get("p", "the comments", pages="")

    def test_unusual_path_is_not_printed(self):
        notes = mc.decide(facts(paths=[f".github/{SECRET} $(x)\n"]))[mc.HELD][1]
        self.assertEqual(notes, ["changes a path with unusual characters"])


if __name__ == "__main__":
    unittest.main()
