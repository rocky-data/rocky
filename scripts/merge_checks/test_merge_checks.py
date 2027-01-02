"""Tests of merge_checks.py. No network: `request` is replaced, and git runs in scratch repositories."""
import contextlib
import copy
import io
import itertools
import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import merge_checks as mc

HEAD, OTHER = "a1" * 20, "b2" * 20
SECRET = "zz-sentinel-text"  # stands for any text of a title, a body, a comment or a branch name
WORKFLOW = (mc.ROOT / ".github/workflows/merge-checks.yml").read_text()


def facts(**changes):
    return {
        "unread": [], "paths": ["docs/a.md"], "links": [], "changed_files": 1, "release": False, "author": mc.OWNER_ID, "head_repo": mc.REPO,
        "base": "main", "same_head": "", "labels": set(), "waiting_issues": set(), "breaking": False,
        "word": "CLEAN", "sha": HEAD, "covers": True, "blocked": [], "misplaced": False, "ruling": False, "changes_requested": False, **changes,
    }  # fmt: skip


def record(word="CLEAN", ruling="none", head=HEAD, rest=""):
    return f"Verdict: {word} \u00b7 ruling: {ruling}\nHead {head}{rest}"


def comment(body, day=1, author=mc.OWNER_ID):
    return {"user": {"id": author}, "created_at": f"2026-01-{day:02}T00:00:00Z", "updated_at": f"2026-01-{day:02}T00:00:00Z", "body": body}


def states(f):
    return tuple(mc.decide(f)[name][0] for name in (mc.REVIEW, mc.HELD))


class Table(unittest.TestCase):
    def test_every_combination(self):
        """Both pass only for a clean covering record without a kind, and nothing that holds."""
        count = passed = 0
        holds = [{}, {"labels": {"blocked-decision"}}, {"labels": {"needs-hugo"}}, {"author": mc.DEPENDABOT_ID}, {"author": 1}, {"author": None}, {"head_repo": "x/rocky"},
                 {"head_repo": None}, {"release": True}, {"release": None}, {"paths": [".github/x"]}, {"paths": []}, {"paths": None}, {"links": ["a"]}, {"misplaced": True}, {"blocked": [None]}, {"changed_files": 3000}, {"base": "dev"},
                 {"same_head": "x"}, {"breaking": True}, {"waiting_issues": {7}}, {"unread": ["the comments"]}, {"changes_requested": True}]  # fmt: skip
        for word, covering, ruling, hold in itertools.product(("CLEAN", "BLOCK", None), (True, False, None), (True, False), holds):
            count += 1
            with self.subTest(word=word, covers=covering, ruling=ruling, hold=hold):
                result = mc.decide(facts(word=word, covers=covering, ruling=ruling, **hold))
                review, (held, _) = result[mc.REVIEW], result[mc.HELD]
                if "changes_requested" in hold:
                    want = ("fail", ["the maintainer requested changes"])
                elif word == "BLOCK" and covering is True:
                    want = ("fail", ["a review of this change blocks"])
                elif word == "CLEAN" and covering is True:
                    want = ("pass", ["not decided"] if ruling else [])
                elif hold.get("author") == mc.DEPENDABOT_ID:
                    want = ("pass", ["not decided: not reviewed"])
                else:
                    want = ("waiting", [])
                self.assertEqual(review, want)
                self.assertEqual(held, "fail" if ruling or (hold and "changes_requested" not in hold) else "pass")
                passed += (review[0], held) == ("pass", "pass")
        self.assertEqual((count, passed), (3 * 3 * 2 * len(holds), 1))

    def test_file_count(self):
        self.assertEqual(states(facts(changed_files=3000)), ("pass", "fail"))
        self.assertEqual(states(facts(paths=["docs/a"] * 2999)), ("pass", "pass"))
        self.assertEqual(states(facts(paths=["docs/a"] * 3000)), ("pass", "fail"))

    def test_every_result_is_neutral(self):
        for state, notes in itertools.product(("pass", "fail", "waiting"), ([], ["a", "b"])):
            body = mc.payload(state, notes, HEAD)
            self.assertEqual((body["status"], body["conclusion"], body["external_id"]), ("completed", "neutral", "merge-checks"))
        self.assertEqual(mc.payload("pass", [], HEAD)["output"]["title"], "would pass")
        self.assertEqual(mc.payload("fail", ["a", "b"], HEAD)["output"]["title"], "would block: a (and 1 more)")
        self.assertEqual(mc.payload("waiting", [], HEAD)["output"]["title"], "waiting for a review")


class Records(unittest.TestCase):
    def read(self, *comments):
        r = mc.read_records([c if isinstance(c, dict) else comment(c) for c in comments])
        return r["word"], r["sha"], r["ruling"]

    def test_the_strict_format(self):
        for text, want in {
            record(): ("CLEAN", HEAD, False),
            record("CLEAN with nits", rest="\n"): ("CLEAN", HEAD, False),
            record("BLOCK", rest="\n\nA long report. BLOCK. Head " + OTHER): ("BLOCK", HEAD, False),
            record(rest="\nReviewer: x\nRests on: y\nruling: schema"): ("CLEAN", HEAD, True),
            record(rest="\n\nThe ruling: none. No ruling needed."): ("CLEAN", HEAD, False),
            record(rest="\nRests on: y").replace("\n", "\r\n"): ("CLEAN", HEAD, False),
            record(ruling="schema"): ("CLEAN", HEAD, True),
            record("BLOCK", "behaviour, public-api"): ("BLOCK", HEAD, True),
        }.items():
            with self.subTest(text=text):
                self.assertEqual(self.read(text), want)

    def test_every_other_form_is_unclear(self):
        good = record()
        for text in (
            " " + good, "\n" + good, "Note.\n" + good, "**Verdict: CLEAN** \u00b7 ruling: none\nHead " + HEAD, good + " ", good + ".", good + ". Reviewer: x", good + "\nRests upon",
            good + "\nReviewer x", record(head=HEAD[:9]), record(head=HEAD[:39]), record(head=HEAD + "a"), record(head=HEAD.upper()), record(head="`" + HEAD + "`"), "Verdict: CLEAN \u00b7 ruling: none",
            good.replace("Verdict: ", "Verdict:"), good.replace("Verdict: ", "Verdict:  "),
            good.replace("Head", "head"), good.replace("\nHead", "\n\nHead"), good.replace("Verdict", "verdict"), good.replace("\u00b7", "-"), good.replace(" \u00b7 ruling: none", ""),
            *(record(word) for word in ("clean", "CLEAN_", "CLEAN with doubts", "CLEAN with nits, after the fix", "CLEAN. Wait", "BLOCKED", "incomplete", "~~CLEAN~~", "CLEAN | BLOCK")),
            *(record(ruling=kind) for kind in ("", "none.", "None", "none needed", "<kind>")),
            "```\n" + good + "\n```", "<!-- " + good + " -->", "> " + good, "    " + good, "- [x] " + good,
        ):  # fmt: skip
            with self.subTest(text=text):
                self.assertEqual(self.read(text), (None, None, False))
                self.assertEqual(self.read(comment(good), comment(text, 2)), (None, None, False))
                self.assertEqual(self.read(comment(good), comment(text, 2), comment(good, 3)), ("CLEAN", HEAD, False))

    def test_a_kind_in_any_form_holds(self):
        good = record()
        for text in (
            *(record(ruling=kind) for kind in ("none, schema", "schema, none", "schema,behaviour", "schema or default", "schema, ", "Schema", "`schema`")),
            f"Verdict: BLOCK\nHead {HEAD}\nruling: behaviour", "Verdict: CLEAN - ruling: schema", record(ruling="schema", head=HEAD[:9]), "**Ruling:** schema",
            "the ruling: schema", "> ruling: schema",
            # Wrapped, or after `none` and another separator.
            *(record(ruling=kind) for kind in ("none; schema", "none / security", "none and behaviour", "none or schema", "none plus schema", "none but schema", "none + persisted", "none & schema", "none | schema", "[security]", "(schema)", '"schema"', "\npublic api", "none, \nschema", "\nbehavior", "none;\n  public-api", "**none**; **schema**")),
            "> ruling:\n> schema",
        ):  # fmt: skip
            with self.subTest(text=text):
                self.assertEqual(self.read(comment(good), comment(text, 2)), (None, None, True))
                self.assertEqual(self.read(comment(text), comment(good, 2)), ("CLEAN", HEAD, True))

    def test_no_kind_after_none(self):
        for rest in ("none. Schema is as before", "none (schema as before)", "none\n\nSchema: as before", "none; all tests pass", "\n\nschema"):
            with self.subTest(rest=rest):
                self.assertEqual(self.read(f"Text. The ruling: {rest}")[2], False)

    def test_a_second_verdict_line_is_unclear(self):
        for line in ("Verdict: BLOCK", "verdicts differ", "**Verdict** later", "- [x] Verdict: BLOCK", "- [ ] verdict", "1. Verdict", "## _Verdict_", "<b>Verdict</b>", "<!-- Verdict: BLOCK -->",
                     "```\nVerdict: BLOCK\n```", "    Verdict: BLOCK", "- After the fix, **verdict:** BLOCK", "The new verdict is below. Verdict - clean"):  # fmt: skip
            with self.subTest(line=line):
                self.assertEqual(self.read(record(rest=f"\n\nText.\n{line}")), (None, HEAD, False))
        # Its kind still counts after a newer clean record.
        self.assertEqual(self.read(record(ruling="schema", rest="\n\nVerdict: BLOCK"), comment(record(), 2)), ("CLEAN", HEAD, True))
        for line in ("The verdict: fine", "> Verdict: BLOCK", "  > **Verdict:** BLOCK", "> My verdict: BLOCK", "No verdict-blocking issue", "the verdict: cleanup later", "The first verdict was BLOCK.", "This is a BLOCK."):
            self.assertEqual(self.read(record(rest=f"\n\n{line}")), ("CLEAN", HEAD, False), line)

    def test_ordinary_and_unclear_comments(self):
        def after(text):
            return self.read(comment(record()), comment(text, 2))[0]

        for text in ("This is a BLOCK.", "Do not merge.", "The verdict is fine", "the ruling: none", "Decision on the choice: keep it", f"Head {OTHER}", "verdict" + "x" * 41 + ":", "Verdict", "", None):
            self.assertEqual(after(text), "CLEAN", text)
        for text in ("Red-team verdict: BLOCK", "The VERDICT of this round - later", "verdict\n: BLOCK", "Verdict \u2014 BLOCK", "Verdict \u2013 BLOCK", "> Verdict: CLEAN", "verdict" + "x" * 40 + ":",
                     "ruling: schema", "Wait.\n**Ruling:** none", "- [x] ruling:", "> ruling: schema"):  # fmt: skip
            self.assertIsNone(after(text), text)

    def test_an_edit_never_helps(self):
        """An edited CLEAN keeps its old place. Anything else that is edited after a CLEAN becomes the newest."""
        first = {"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-03T00:00:00Z"}
        for text, later, want in ((record(), record("BLOCK", head=OTHER), ("BLOCK", OTHER)), (record("BLOCK", head=OTHER, rest="\n\nStill there."), record(), ("BLOCK", OTHER)),
                                  ("Verdict \u2014 BLOCK: a bug", record(), (None, None)), (record(), record(head=OTHER), ("CLEAN", OTHER))):  # fmt: skip
            edited = {**comment(text), **first}
            for order in ((edited, comment(later, 2)), (comment(later, 2), edited)):
                self.assertEqual(self.read(*order)[:2], want, text)

    def test_every_blocked_commit_is_listed(self):
        texts = record("BLOCK", head=OTHER), record("BLOCK"), record("BLOCK"), "Verdict: BLOCK", record()
        self.assertEqual(mc.read_records(list(map(comment, texts)))["blocked"], [None, HEAD, OTHER])
        for later in ("The earlier verdict: CLEAN missed this.", "Verdict stands until the crash is fixed."):  # an unclear text never ends a BLOCK
            self.assertEqual(mc.read_records([comment(record("BLOCK", rest=f"\n\n{later}")), comment(record(), 2)])["blocked"], [HEAD])
        for text in (record(rest="\n\nThe earlier verdict: BLOCK is fixed."), record(rest="\n\nVerdict: BLOCK"), "> " + record("BLOCK"), "The verdict: BLOCK of " + HEAD + " is fixed.", "This is a BLOCK."):
            self.assertEqual(mc.read_records([comment(text)])["blocked"], [], text)

    def test_a_slip_in_the_form_never_ends_a_block(self):
        good = record("BLOCK")
        for text in (good + " ", good + "\nIt crashes.", "**Verdict: BLOCK**\nHead `" + HEAD + "`", "## " + good, "Note.\n\n" + good, "  " + good, good.replace("\u00b7", "-"), good.replace(" \u00b7 ruling: none", ""),
                     good.replace("Verdict: BLOCK", "verdict: blocked"), record("BLOCK with nits"), record("BLOCK", head=HEAD.upper()), good.replace("Head ", "Head: "), "```\n" + good + "\n```", "- " + good,
                     "Verdict BLOCK\nHead " + HEAD, "**Verdict** BLOCK\n\nHead `" + HEAD + "`", good + f"\n\nFixed in {OTHER}."):  # fmt: skip
            with self.subTest(text=text):
                self.assertEqual(mc.read_records([comment(text), comment(record(), 2)])["blocked"], [HEAD])
        # Another form can name a base first, so each commit counts.
        self.assertEqual(mc.read_records([comment(f"Verdict: BLOCK\nBase {OTHER}\nHead {HEAD}")])["blocked"], [HEAD, OTHER])
        for text in (record("BLOCK", head=HEAD[:12]), "Verdict: BLOCK", record("BLOCK", head=HEAD + "a")):
            self.assertEqual(mc.read_records([comment(text), comment(record(), 2)])["blocked"], [None], text)

    def test_two_in_the_same_second(self):
        clean, block, odd = record(), record("BLOCK"), "Verdict: later"
        for texts, want in (((clean, clean), "CLEAN"), ((clean, block), "BLOCK"), ((odd, clean, block), "BLOCK"), ((clean, odd), None)):
            self.assertEqual({self.read(*order)[0] for order in itertools.permutations(texts)}, {want})

    def test_a_kind_in_any_record_counts(self):
        self.assertEqual(self.read(comment(record("BLOCK", "schema", OTHER)), comment(record(), 2)), ("CLEAN", HEAD, True))

    def test_a_stranger_changes_nothing(self):
        for author in (1, 41898282, mc.DEPENDABOT_ID, None):
            self.assertEqual(self.read(comment(record(), author=author)), (None, None, False))
            self.assertEqual(self.read(record(), comment(record("BLOCK", "schema"), 2, author)), ("CLEAN", HEAD, False))


class HoldRules(unittest.TestCase):
    def test_paths(self):
        for path in ("engine/install.sh", "engine/install.ps1", "AGENTS.md", "docs/CLAUDE.md", "AGENT_REVIEW.md", ".claude/skills/a/SKILL.md", "engine/.agents/skills/x", ".mcp.json",
                     ".git-hooks/commit-msg", ".github/CODEOWNERS", ".github/workflows/merge-checks.yml", ".github/a\nb", ".GitHub/workflows/a.yml", "agents.md", "Justfile", "justfile",
                     "CLAUDE.local.md", "x/GEMINI.md", "x/.agents/a", ".cursor/rules/a", "x/.codex/a", ".vscode/tasks.json", "docs/CODEOWNERS",
                     "scripts/release.sh", "scripts/new/a.py", "scripts/merge_checks/merge_checks.py", "docs/scripts/count-pocs.mjs"):  # fmt: skip
            with self.subTest(path=path):
                self.assertEqual(states(facts(paths=["docs/a.md", path])), ("pass", "fail"))
        for path in ("engine/CHANGELOG.md", "docs/github/a", "docs/scripts.md", "engine/scripts/a", "engine/crates/a/install.sh", ".vscode/settings.json", "docs/justfile.md"):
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
        cls.base = one.commit({"a.rs": "".join(f"line {i}\n" for i in range(40)), mc.CHANGELOG: "old\n\n", "engine/Cargo.toml": 'version = "1"\n'})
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
        self.assertTrue(self.covers(head, head))
        self.assertFalse(self.covers(head, None))

    def test_clean_merge_and_changelog_keep_the_verdict(self):
        reviewed = self.commit(self.edit(20, "new"))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        head = self.commit({"engine/CHANGELOG.md": "old\nan entry\n"})
        self.assertTrue(self.covers(head, reviewed))

    def test_a_merge_commit_that_carries_a_code_change(self):
        reviewed = self.commit(self.edit(20, "new"))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), reviewed))
        self.sh("reset", "-q", "--hard", reviewed)
        self.sh("merge", "-q", "--no-commit", "--no-ff", "main")
        head = self.commit(self.edit(30, "slipped in"))
        self.assertEqual(len(self.sh("rev-list", "--parents", "-n1", head).split()), 3)  # it is a merge
        self.assertFalse(self.covers(head, reviewed))

    def test_later_changes(self):
        reviewed = self.commit({**self.edit(20, "new"), "logo.png": b"\0one"})
        for files in (self.edit(21, "more"), {"logo.png": b"\0two"}, {"new.txt": "x\n"}, {"docs/engine/CHANGELOG.md": "x\n"}):
            self.assertFalse(self.covers(self.commit(files), reviewed))
            self.sh("reset", "-q", "--hard", reviewed)
        (self.origin / "a.rs").chmod(0o755)
        self.assertFalse(self.covers(self.commit({}), reviewed))

    def test_a_moved_block(self):
        lines = (self.origin / "a.rs").read_text().splitlines()
        def at(place):
            return self.commit({"a.rs": "\n".join(lines[:place] + ["moved()"] + lines[place:]) + "\n"})

        reviewed, moved = at(5), at(30)
        self.assertFalse(self.covers(moved, reviewed))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), moved))
        self.assertFalse(self.covers(self.sh("rev-parse", "HEAD"), reviewed))

    def test_a_renamed_file(self):
        self.sh("mv", "a.rs", "b.rs")
        reviewed = self.commit(self.edit(20, "new", "b.rs"))
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), reviewed))

    def test_the_changelog(self):
        """Only added lines are free, and only while it stays a regular file."""
        reviewed = self.commit({**self.edit(20, "new"), mc.CHANGELOG: "old\nmine\n"})
        for text, want in (("old\nmine\nmore\n", True), ("first\nold\n\nmine\n", True), ("old\nmine\n## [2.0]\n", False), ("old\nmine\n##\t[2.0]\n", False), ("old\nmine\n### Fixed\n", True), ("old\n", False), ("old\nMINE\n", False), ("mine\n", False), ("", False)):
            with self.subTest(text=text):
                self.assertIs(self.covers(self.commit({mc.CHANGELOG: text}), reviewed), want)
                self.sh("reset", "-q", "--hard", reviewed)
        path = self.origin / mc.CHANGELOG
        path.unlink()
        self.assertFalse(self.covers(self.commit({}), reviewed))
        self.sh("reset", "-q", "--hard", reviewed)
        path.unlink()
        path.symlink_to("old\nmine\n")
        self.assertFalse(self.covers(self.commit({}), reviewed))
        self.sh("reset", "-q", "--hard", reviewed)
        path.chmod(0o755)
        self.assertFalse(self.covers(self.commit({}), reviewed))

    def test_a_conflict_in_the_changelog(self):
        reviewed = self.commit({**self.edit(20, "new"), mc.CHANGELOG: "old\nmine\n"})
        self.move_main({mc.CHANGELOG: "old\ntheirs\n"})
        for text, want in (("old\ntheirs\nmine\n", True), ("old\nmine\n", False), ("old\ntheirs\n", False)):
            with self.subTest(text=text):
                self.sh("reset", "-q", "--hard", reviewed)
                self.sh("merge", "-q", "main", check=False)
                self.assertIs(self.covers(self.commit({mc.CHANGELOG: text}), reviewed), want)

    def test_a_conflict_that_was_committed(self):
        reviewed = self.commit(self.edit(1, "mine"))
        main = self.move_main()
        tree = self.sh("merge-tree", "--write-tree", "--no-messages", reviewed, main, check=False).split()[0]
        head = self.sh("commit-tree", tree, "-p", reviewed, "-p", main, "-m", "with conflict markers")
        for sha in (main, reviewed, head):
            mc.fetch(sha, "x")
        self.assertFalse(mc.same_place(main, head, reviewed, "x"))

    def test_a_blank_line_does_not_count(self):
        reviewed = self.commit(self.edit(20, "new"))
        self.assertTrue(self.covers(self.commit({mc.CHANGELOG: "old\n"}), reviewed))

    def test_release_headings(self):
        """One that was there at the review, or that came from main, is free. A second equal one is not."""
        reviewed = self.commit({**self.edit(20, "new"), mc.CHANGELOG: "old\n\n## [2.0]\n"})
        self.assertTrue(self.covers(self.commit({mc.CHANGELOG: "more\nold\n\n## [2.0]\n"}), reviewed))
        self.assertFalse(self.covers(self.commit({mc.CHANGELOG: "old\n\n## [2.0]\nmore\n## [2.0]\n"}), reviewed))
        self.sh("reset", "-q", "--hard", self.base)
        reviewed = self.commit(self.edit(20, "new"))
        self.move_main({mc.CHANGELOG: "## [2.0]\nold\n\n"})
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), reviewed))

    def test_an_entry_that_ends_under_a_released_version(self):
        """Main is released after the review. A clean merge then leaves the entry under the released version."""
        top, rest = "# Changelog\n\n## [Unreleased]\n\n", "### Fixed\n\n- one\n- two\n- three\n"
        self.sh("reset", "-q", "--hard", self.move_main({mc.CHANGELOG: top + rest}))
        reviewed = self.commit({**self.edit(20, "new"), mc.CHANGELOG: top + rest + "- mine\n"})
        released = top + "## [2.0]\n\n" + rest
        self.move_main({mc.CHANGELOG: released})
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertEqual((self.origin / mc.CHANGELOG).read_text(), released + "- mine\n")  # git put it there
        self.assertFalse(self.covers(self.sh("rev-parse", "HEAD"), reviewed))
        self.assertTrue(self.covers(self.commit({mc.CHANGELOG: released.replace("## [2.0]", "### Fixed\n\n- mine\n\n## [2.0]")}), reviewed))
        # A correction of a released version that the review saw keeps its verdict.
        reviewed = self.commit({mc.CHANGELOG: released + "- late\n"})
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        self.assertTrue(self.covers(self.sh("rev-parse", "HEAD"), reviewed))
        self.assertFalse(self.covers(self.commit({mc.CHANGELOG: released + "- late\n- more\n"}), reviewed))

    def test_a_new_commit_with_the_same_files(self):
        reviewed = self.commit({**self.edit(20, "new"), "logo.png": b"\0one"}, "first message")
        self.sh("commit", "-q", "--amend", "-m", "second message")
        head = self.sh("rev-parse", "HEAD")
        self.assertNotEqual(head, reviewed)
        self.assertTrue(self.covers(head, reviewed))
        with self.assertRaises(mc.Unread):
            self.covers(head, "c" * 40)

    def test_a_commit_of_main_is_no_review(self):
        head = self.commit({mc.CHANGELOG: "old\n\nentry\n"})
        self.assertFalse(self.covers(head, self.base))

    def test_a_review_on_a_newer_main(self):
        """The head has the files of the reviewed commit on an older main, so it carries changes of main as its own."""
        newer = self.move_main()
        self.sh("reset", "-q", "--hard", newer)
        reviewed = self.commit(self.edit(20, "new"))
        head = self.sh("commit-tree", f"{reviewed}^{{tree}}", "-p", self.base, "-m", "m")
        self.sh("branch", "keep", head)
        self.assertFalse(self.covers(head, reviewed))

    def test_a_git_failure_is_a_failed_read(self):
        with self.assertRaisesRegex(mc.Unread, "^x$"):
            mc.git("rev-parse", "--verify", "no-such-ref", what="x")
        with mock.patch.object(mc, "deadline", 0), self.assertRaises(mc.Unread):
            mc.git("version", what="x")


class WholeRun(Scratch):
    """run() from the list of pull requests to the output, with a fake GitHub."""

    def setUp(self):
        super().setUp()
        self.head = self.commit(self.edit(20, "new"), SECRET)
        self.pr = {"number": 5, "state": "open", "title": f"fix: {SECRET}", "body": f"{SECRET}. Closes #9", "updated_at": "2026-01-01T00:00:00Z",
                   "labels": [{"name": SECRET}], "user": {"id": mc.OWNER_ID}, "base": {"ref": "main"},
                   "head": {"sha": self.head, "ref": f"fix/8-{SECRET}", "repo": {"full_name": mc.REPO}}}  # fmt: skip
        self.comments = [comment(record(head=self.head, rest=f"\n\n{SECRET}"))]
        self.count, self.issue_labels, self.runs, self.sent, self.fails, self.links, self.reviews, self.rows, self.missing, self.asked = None, [], [], [], (), [], [], [], (), []

    def review(self, head):
        """Make `head` the head of the pull request, with a clean record for it."""
        self.pr["head"]["sha"] = head
        self.comments = [comment(record(head=head))]

    def link(self, number, *labels, repo=mc.REPO):
        return {"number": number, "repository": {"nameWithOwner": repo}, "labels": {"totalCount": len(labels), "nodes": [{"name": n} for n in labels]}}

    def request(self, method, path, what, body=None):
        self.asked.append(path)
        if any(part in path for part in self.fails):
            raise mc.Unread(what)
        if any(part in path for part in self.missing):
            raise mc.Missing(what)
        if path != "graphql" and method != "GET":
            self.sent.append((method, path, body))
            return {}, False
        links = {"changedFiles": 1, "comments": {"totalCount": len(self.comments) if self.count is None else self.count},
                 "latestOpinionatedReviews": {"totalCount": len(self.reviews), "nodes": self.reviews}, "closingIssuesReferences": {"totalCount": len(self.links), "nodes": self.links}}  # fmt: skip
        for part, answer in (("graphql", {"data": {"repository": {"pullRequest": links}}}), ("/comments", self.comments), ("/check-runs", {"check_runs": self.runs}),
                             ("/pulls?", [*([self.pr] if self.pr["state"] == "open" else []), *self.rows]), ("/pulls/5", self.pr), ("/issues/", {"labels": self.issue_labels})):  # fmt: skip
            if part in path:
                return copy.deepcopy(answer), False
        raise AssertionError(path)

    def run_main(self, *args):
        """main() with these arguments: the text it printed. It always ends green."""
        self.sent, self.asked, out = [], [], io.StringIO()
        with mock.patch.object(mc, "request", self.request), mock.patch("sys.argv", ["x", *args]), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            self.assertEqual(mc.main(), 0)
        self.assertNotIn(SECRET, out.getvalue() + json.dumps(self.sent))
        return out.getvalue()

    def evaluate(self):
        """What pull request 5 shows after a run: (review, held), each `would pass`, `would block` or `waiting for a review`."""
        self.text = self.run_main("--write", "--pr", "5")
        titles = {body["name"]: body["output"]["title"].split(":")[0].split(" (")[0] for _, _, body in self.sent if body["head_sha"] == self.pr["head"]["sha"]}
        return tuple(titles.get(name) for name in (mc.REVIEW, mc.HELD))

    def assert_held(self, reason, review="would pass"):
        """Held, and for this reason: a crash of the evaluation holds too, and would hide a missing rule."""
        self.assertEqual(self.evaluate(), (review, "would block"))
        held = next(body["output"] for _, _, body in self.sent if body["name"] == mc.HELD)
        self.assertRegex(held["summary"], rf"(?m)^- {reason}")

    BOTH, WAITING = ("would pass", "would pass"), "waiting for a review"

    def test_both_pass(self):
        self.assertEqual(self.evaluate(), self.BOTH)
        self.assertEqual({(body["head_sha"], body["conclusion"]) for _, _, body in self.sent}, {(self.head, "neutral")})

    def test_dry_run_writes_nothing(self):
        for number in ("5", ""):
            self.assertIn("Review verdict: would pass", self.run_main("--pr", number))
            self.assertEqual(self.sent, [])
        self.pr["state"] = "closed"
        self.assertIn("Review verdict: would pass", self.run_main("--pr", "5"))

    def test_each_failed_read_holds(self):
        for part, name, review in (("/comments", "the comments", self.WAITING), ("/issues/9", "issue #9", "would pass"), ("/issues/8", "issue #8", "would pass"), ("graphql", "the linked issues", "would pass")):
            with self.subTest(part=part):
                self.fails = (part,)
                self.assert_held(f"could not read {name}", review)
                self.assertIn(f"::warning::#5: could not read {name}\n", self.text)

    def test_each_failed_git_read_holds(self):
        real = mc.git
        self.pr["head"]["sha"] = self.commit({mc.CHANGELOG: "old\n\nmore\n"})  # the record names the commit before it
        self.assertEqual(self.evaluate(), self.BOTH)
        for command in ("fetch", "merge-base", "log", "diff", "rev-parse", "merge-tree", "ls-tree", "cat-file"):
            def broken(*args, what, stop=command, accept=(0,)):
                if args[0] == stop:
                    raise mc.Unread(what)
                return real(*args, what=what, accept=accept)

            with self.subTest(command=command), mock.patch.object(mc, "git", broken):
                self.assert_held("could not read ", self.WAITING)

    def test_unreadable_check_runs(self):
        real = self.request
        with mock.patch.object(self, "request", lambda method, path, *rest: real(method, path + ("#" if "/check-runs?" in path else ""), *rest)):
            self.fails = ("#",)
            self.assert_held("could not read the check runs")

    def test_an_unreadable_list_ends_green_and_writes_nothing(self):
        self.fails = ("/pulls?",)
        self.assertIn("::warning::could not read the open pull requests, so every old result stays", self.run_main("--write"))
        self.assertEqual(self.sent, [])

    def test_a_failed_write_ends_green(self):
        real = self.request

        def request(method, path, what, body=None):
            if method == "POST" and path != "graphql" and body["head_sha"] == self.head:
                raise mc.Unread(what)
            return real(method, path, what, body)

        self.rows = [self.other(4)]
        with mock.patch.object(self, "request", request):
            self.assertIn("::warning::#5: could not read the answer to a check run write", self.run_main("--write"))
        self.assertEqual({body["head_sha"] for _, _, body in self.sent}, {OTHER})  # the next one is still written

    def other(self, number, **changes):
        return {**self.pr, "number": number, "head": {"sha": OTHER, "ref": "x", "repo": {"full_name": mc.REPO}}, **changes}

    def test_one_failure_never_stops_the_others(self):
        self.rows = [self.other(9)]
        real = mc.evaluate
        for error, note in ((KeyError(SECRET), "the run failed"), (mc.Unread("x"), "could not read x")):
            def broken(pr, rows, write, error=error):
                if pr["number"] == 9:
                    raise error
                real(pr, rows, write)

            with mock.patch.object(mc, "evaluate", broken):
                self.assertIn(f"::warning::#9: {note}", self.run_main("--write"))
            self.assertEqual(len(self.sent), 2)

    def test_a_surprise_holds(self):
        with mock.patch.object(mc, "decide", side_effect=KeyError(SECRET)):
            self.assert_held("the evaluation failed", "would block")

    def test_out_of_time(self):
        with mock.patch.object(mc, "RUN_SECONDS", -1):
            self.assertIn("::warning::out of time", self.run_main("--write"))
        self.assertEqual(self.sent, [])

    def test_changes_requested(self):
        mine = {"databaseId": mc.OWNER_ID}
        self.reviews = [{"state": "CHANGES_REQUESTED", "author": mine}]
        self.assertEqual(self.evaluate(), ("would block", "would pass"))
        self.reviews = [{"state": "DISMISSED", "author": mine}, {"state": "CHANGES_REQUESTED", "author": {"databaseId": 1}}, {"state": "CHANGES_REQUESTED", "author": None}]
        self.assertEqual(self.evaluate(), self.BOTH)
        self.assertFalse([path for path in self.asked if "/reviews" in path])

    def test_a_ruling_holds(self):
        self.comments.insert(0, comment(record("BLOCK", "schema", self.base)))
        self.comments[1]["created_at"] = "2026-01-02T00:00:00Z"
        self.assert_held("a review names a ruling")
        self.assertIn("Review verdict: would pass: not decided\n", self.text)
        self.comments.pop()
        self.assert_held("a review names a ruling", self.WAITING)

    def test_the_labels(self):
        for name in ("Blocked-Decision", "needs-hugo"):
            self.pr["labels"] = [{"name": name}]
            self.assert_held(f"has the label {name.lower()}")
        self.comments = []  # the label is no review
        self.assert_held("has the label needs-hugo", self.WAITING)

    def test_title_and_branch(self):
        title, branch = self.pr["title"], self.pr["head"]["ref"]
        for new_title, new_branch, reason in (("chore: release 2.0", branch, "a release"), (title, "release/2.0", "a release"), ("fix!: drop it", branch, "the title marks a breaking change")):
            self.pr["title"], self.pr["head"]["ref"] = new_title, new_branch
            self.assert_held(reason)

    def test_a_short_comment_list(self):
        self.count = 2
        self.assert_held("could not read the comments", self.WAITING)

    def test_old_name_of_a_rename(self):
        self.move_main({".mcp.json": "{}\n" * 30})
        self.sh("reset", "-q", "--hard", "main")
        self.sh("mv", ".mcp.json", "plain.json")
        self.review(self.commit({}))
        self.assert_held(r"changes \.mcp\.json")

    def block(self, sha, day=1):
        return comment(record("BLOCK", head=sha), day)

    def test_a_block_stands_until_a_fix(self):
        """A newer CLEAN does not end a BLOCK on the same change. A fix does, also one in the changelog alone."""
        blocked = self.head
        self.move_main()
        self.sh("merge", "-q", "--no-edit", "main")
        updated = self.sh("rev-parse", "HEAD")
        entry = self.commit({mc.CHANGELOG: "old\n\nentry\n"})
        self.sh("reset", "-q", "--hard", updated)
        fixed = self.commit(self.edit(20, "fixed"))
        self.sh("reset", "-q", "--hard", blocked)
        line = self.commit({mc.CHANGELOG: "old\n\nentry\n"})
        more = self.commit({mc.CHANGELOG: "old\n\nentry\nmore\n"})
        for head, clean, want in ((line, blocked, "would block"), (more, line, "would pass"), (blocked, blocked, "would block"), (updated, updated, "would block"), (updated, blocked, "would block"), (entry, entry, "would pass"), (fixed, fixed, "would pass")):
            with self.subTest(head=head, clean=clean):
                self.pr["head"]["sha"] = head
                self.comments = [self.block(blocked), comment(record(head=clean), 2)]
                self.assertEqual(self.evaluate(), (want, "would pass"))
        # A BLOCK for the head, about its new changelog line, and a late CLEAN for the commit before it.
        self.pr["head"]["sha"] = line
        self.comments = [self.block(line), comment(record(head=blocked), 2)]
        self.assertEqual(self.evaluate(), ("would block", "would pass"))
        # A slip in the form of the BLOCK. Without a readable commit it holds until the comment is corrected.
        self.comments[0] = comment(f"**Verdict: BLOCK**\nHead {line}\nIt crashes.")
        self.assertEqual(self.evaluate(), ("would block", "would pass"))
        self.comments[0] = comment(f"Verdict: BLOCK\nHead {line[:9]}")
        self.assert_held("a review that blocks names no commit")
        # The same change on an older main is no fix.
        self.pr["head"]["sha"] = blocked
        self.comments = [self.block(updated), comment(record(head=blocked), 2)]
        self.assertEqual(self.evaluate(), ("would block", "would pass"))
        self.comments.insert(0, self.block("c" * 40))  # it cannot be fetched
        self.assert_held("could not read the reviewed commit", self.WAITING)

    def test_a_conflict_in_the_changelog_ends_no_block(self):
        """Two pull requests add an entry at the same place, and the update keeps both. The code is as it was."""
        blocked = self.commit({mc.CHANGELOG: "old\nmine\n"})
        self.move_main({mc.CHANGELOG: "old\ntheirs\n"})
        for files, want in (({}, "would block"), (self.edit(20, "fixed"), "would pass")):
            self.sh("reset", "-q", "--hard", blocked)
            self.sh("merge", "-q", "main", check=False)
            self.review(self.commit({mc.CHANGELOG: "old\ntheirs\nmine\n", **files}))
            self.comments = [self.block(blocked), comment(record(head=self.pr["head"]["sha"]), 2)]
            self.assertEqual(self.evaluate(), (want, "would pass"))

    def test_a_merge_that_misplaces_an_entry(self):
        """Main is released after the branch was made, and nobody updates the branch."""
        top, rest = "# Changelog\n\n## [Unreleased]\n\n", "- one\n- two\n- three\n"
        self.sh("reset", "-q", "--hard", self.move_main({mc.CHANGELOG: top + rest}))
        self.review(self.commit({mc.CHANGELOG: top + rest + "- mine\n"}))
        self.assertEqual(self.evaluate(), self.BOTH)
        self.move_main()
        self.assertEqual(self.evaluate(), self.BOTH)  # main moved, no release
        self.move_main({mc.CHANGELOG: top + "## [2.0]\n\n" + rest})
        self.assert_held("the merge would put a changelog entry under a released version")
        self.move_main({mc.CHANGELOG: top + "## [2.0]\n\n" + rest + "- theirs\n"})
        self.assertEqual(self.evaluate(), self.BOTH)  # a conflict: GitHub refuses the merge
        self.sh("reset", "-q", "--hard", "main")
        self.review(self.commit({mc.CHANGELOG: top + "## [2.0]\n\n" + rest + "- theirs\n- a correction\n"}))
        self.move_main()
        self.assertEqual(self.evaluate(), self.BOTH)  # the change itself corrects a released version

    def test_a_link_holds(self):
        """A link can put a held folder in place, and its own path is not held."""
        for path in (".claude", "docs/x"):
            self.sh("reset", "-q", "--hard", self.base)
            (self.origin / path).parent.mkdir(exist_ok=True)
            (self.origin / path).symlink_to("engine")
            self.review(self.commit({}))
            self.assert_held(rf"{re.escape(path)} is a symbolic link or a submodule")
        self.sh("reset", "-q", "--hard", self.base)
        self.sh("update-index", "--add", "--cacheinfo", f"160000,{OTHER},sub")
        self.sh("commit", "-q", "-m", "m")
        self.review(self.sh("rev-parse", "HEAD"))
        self.assert_held("sub is a symbolic link or a submodule")

    def test_removing_a_link_is_free(self):
        self.sh("checkout", "-q", "main")
        (self.origin / "x").symlink_to("engine")
        main = self.commit({})
        self.sh("checkout", "-q", "work")
        self.sh("reset", "-q", "--hard", main)
        self.sh("rm", "-q", "x")
        self.review(self.commit({}))
        self.assertEqual(self.evaluate(), self.BOTH)

    def test_version_line(self):
        self.review(self.commit({"engine/Cargo.toml": 'version = "2"\n'}))
        self.assert_held("a release")

    def test_commit_message_closes_an_issue(self):
        self.pr.update(body="", title="fix: a")
        self.pr["head"]["ref"] = "x"
        self.issue_labels = [{"name": "blocked-decision"}]
        self.assertEqual(self.evaluate(), self.BOTH)
        self.pr["title"] = "fix: closes #9"
        self.assert_held("closes #9, ")
        self.pr["title"] = "fix: a"
        self.pr["body"] = "closes #5"  # its own number
        self.assertEqual(self.evaluate(), self.BOTH)
        self.review(self.commit({"b": "b\n"}, "closes #9"))
        self.assert_held("closes #9, ")

    def test_an_issue_that_waits(self):
        for name in ("Blocked-Decision", "needs-hugo"):
            self.issue_labels = [{"name": name}]
            self.assert_held("closes #8, ")

    def test_linked_issues(self):
        self.pr["body"] = ""
        self.links = [self.link(9, "bug")]
        self.assertEqual(self.evaluate(), self.BOTH)
        for link in (self.link(9, "Needs-Hugo"), self.link(9, "blocked-decision", repo="other/repo")):
            self.links = [self.link(3), link]
            self.assert_held("closes #9, ")
        self.links = [self.link(9)]
        self.links[0]["labels"]["totalCount"] = 101
        self.assert_held("could not read the linked issues")
        self.links = []
        full, more = self.request("POST", "graphql", "x")
        with mock.patch.object(mc, "request", return_value=({**full, "errors": [SECRET]}, more)), self.assertRaises(mc.Unread):
            mc.linked(5)
        with mock.patch.object(mc, "request", return_value=({"data": {"repository": None}, "errors": [SECRET]}, False)), self.assertRaises(mc.Unread):
            mc.linked(5)

    def test_which_issues_are_read(self):
        self.missing = ("/issues/9", "/issues/8")  # they do not exist: nothing to close
        self.assertEqual(self.evaluate(), self.BOTH)
        self.pr["body"] = " ".join(f"closes #{n}" for n in range(100, 131))
        self.assert_held("could not read the closed issues")
        self.pr["user"], self.pr["body"] = {"id": 1}, "closes #9"
        self.assert_held("written by another account")
        self.assertFalse([p for p in self.asked if p.rsplit("/", 1)[-1].isdigit()])

    def test_skips_a_closed_pull_request_and_another_base(self):
        self.pr["base"] = {"ref": "dev"}
        self.assertEqual(self.evaluate(), (None, None))
        self.pr.update(state="closed", base={"ref": "main"})
        self.assertEqual(self.evaluate(), (None, None))

    def test_an_existing_result_is_updated_in_place(self):
        def run(number, name, **more):
            return {"id": number, "name": name, "app": {"id": mc.ACTIONS_APP_ID}, **mc.payload("pass", [], self.head), **more}

        self.runs = [run(1, mc.REVIEW), run(2, mc.HELD)]
        self.evaluate()
        self.assertEqual(self.sent, [])  # nothing changed, nothing is written
        self.comments = []  # the record was deleted
        self.run_main("--write", "--pr", "5")
        self.assertEqual([(method, path.rsplit("/")[-1]) for method, path, _ in self.sent], [("PATCH", "1")])
        for more in ({"app": {"id": 1}}, {"app": None}, {"external_id": "job"}):  # not written by this script
            self.runs = [run(1, mc.REVIEW, **more), run(2, mc.HELD, **more)]
            self.run_main("--write", "--pr", "5")
            self.assertEqual([method for method, _, _ in self.sent], ["POST", "POST"])
        body = mc.payload("pass", [], self.head)
        self.assertFalse(mc.same({**body, "conclusion": "stale"}, body))

    def test_a_crash_between_the_writes_leaves_no_false_pass(self):
        for old, new in itertools.product(itertools.product(("pass", "fail", "waiting"), repeat=2), repeat=2):
            shown = dict(zip((mc.REVIEW, mc.HELD), old))
            results = dict(zip((mc.REVIEW, mc.HELD), ((state, []) for state in new)))
            for name in mc.write_order(results)[:1]:  # the second write never happens
                shown[name] = results[name][0]
            if set(shown.values()) == {"pass"}:
                self.assertTrue(new == ("pass", "pass"), (old, new))
        self.pr["labels"] = [{"name": "needs-hugo"}]
        self.evaluate()
        self.assertEqual([body["name"] for _, _, body in self.sent], [mc.HELD, mc.REVIEW])

    def test_the_same_head_twice(self):
        own, fork = self.pr, {**self.pr, "number": 6, "user": {"id": 1}, "head": {**self.pr["head"], "repo": {"full_name": "x/rocky"}}}
        self.rows = [{**own, "number": 6}]
        self.assert_held("another open pull request has the same head")
        self.rows = [fork]
        self.assert_held("an open pull request from a fork has the same head")
        self.pr, self.rows = {**fork, "number": 5}, [{**own, "number": 6}]
        self.assertIn("#5: nothing to write", self.run_main("--write", "--pr", "5"))
        self.assertEqual(self.sent, [])
        self.rows = []
        self.assert_held("written by another account")

    def test_the_request_count_is_printed(self):
        mc.used.update(requests=7, left={"graphql": "9", "core": "8"})
        self.addCleanup(mc.used.update, requests=0, left={})
        self.assertTrue(self.run_main().endswith("API requests: 7. x-ratelimit-remaining: core 8, graphql 9\n"))


class Commands(unittest.TestCase):
    def test_which_pull_requests(self):
        now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
        rows = [{"number": n, "base": {"ref": base}, "user": user, "updated_at": f"2026-01-01T{at}:00Z"} for n, base, user, at in
                ((1, "main", {"id": mc.OWNER_ID}, "08:00"), (2, "main", None, "11:40"), (3, "dev", None, "11:59"), (4, "main", {"id": mc.OWNER_ID}, "11:29"), (6, "main", {"id": mc.OWNER_ID}, "11:31"))]  # fmt: skip
        for number, want in (("", [6, 4, 1, 2]), ("1", [1, 6, 2]), ("2", [2, 6]), ("3", [6, 2]), ("99", [6, 2])):
            self.assertEqual([r["number"] for r in mc.choose(rows, number, now)], want)
        self.assertGreater(mc.RECENT.total_seconds(), 60 * int(re.search(r"\n    timeout-minutes: (\d+)", WORKFLOW)[1]))

    def test_refusals(self):
        for args, text in ((("--mode", "enforce", "--write"), "::error::enforce mode is not built yet"), (("--pr", SECRET), "::error::--pr takes a number\n")):
            out = io.StringIO()
            with mock.patch.object(mc, "run") as run, mock.patch("sys.argv", ["x", *args]), contextlib.redirect_stdout(out):
                self.assertEqual(mc.main(), 2)
            run.assert_not_called()
            self.assertIn(text, out.getvalue())

    def answers(self, *outs):
        done = [out if isinstance(out, Exception) else subprocess.CompletedProcess([], out[0], out[1], SECRET.encode()) for out in outs]
        return mock.patch.object(subprocess, "run", side_effect=done), mock.patch.object(mc.time, "sleep"), mock.patch.dict(mc.used, requests=0, left={})

    def head(self, status="200 OK", link=""):
        return f"HTTP/2.0 {status}\nX-Ratelimit-Remaining: 41\r\nX-Ratelimit-Resource: core\r\n{link}\r\n".encode()

    def test_a_list_is_read_to_its_last_page(self):
        more = self.head(link='Link: <https://example.com?page=2>; rel="next"\r\n')
        run, sleep, used = self.answers((0, more + b'{"rows": [1]}'), (0, self.head(link='Link: <x>; rel="prev"\r\n') + b'{"rows": [2]}'))
        with run as called, sleep, used:
            self.assertEqual(mc.read_all("p?", "x", "rows"), [1, 2])
            self.assertEqual(mc.used, {"requests": 2, "left": {"core": "41"}})
        self.assertEqual(called.call_args[0][0], ["gh", "api", "-i", "--method", "GET", f"repos/{mc.REPO}/p?per_page=100&page=2"])

    def test_failed_requests(self):
        bad = [(1, b""), (0, self.head() + b"{"), subprocess.TimeoutExpired("x", 1), (1, self.head("502 Bad") + b"{}")]
        for out in bad:
            run, sleep, used = self.answers(out, out, out)
            with run, sleep, used, self.assertRaisesRegex(mc.Unread, "^the comments$"):
                mc.request("GET", "p", "the comments")
            run, sleep, used = self.answers(out, (0, self.head() + b"[]"))
            with run, sleep, used:
                self.assertEqual(mc.request("GET", "p", "x"), ([], False))
                self.assertEqual(mc.used["requests"], 2)  # a second try counts
        for status in ("404 Not Found", "410 Gone"):
            run, sleep, used = self.answers((1, self.head(status) + b"{}"))
            with run, sleep, used, self.assertRaises(mc.Missing):
                mc.request("GET", "p", "x")
        with mock.patch.object(subprocess, "run") as run, mock.patch.object(mc, "deadline", 0), self.assertRaises(mc.Unread):
            mc.request("GET", "p", "x")
        run.assert_not_called()

    def test_unusual_path_is_not_printed(self):
        notes = mc.decide(facts(paths=[f".github/{SECRET} $(x)\n"]))[mc.HELD][1]
        self.assertEqual(notes, ["changes a path with unusual characters"])


class Workflow(unittest.TestCase):
    """What the script relies on in merge-checks.yml."""

    def test_the_workflow(self):
        for text in ("\n  MODE: report\n", "cron: '3-59/10 * * * 0-6'", f"github.event.comment.user.id == {mc.OWNER_ID})", "ref: main\n", "python3 -I scripts/merge_checks/merge_checks.py ",
                     "    concurrency:\n      group: merge-checks\n      cancel-in-progress: false\n", f"fromJSON('{json.dumps(sorted(mc.HOLD_LABELS))}')"):  # fmt: skip
            self.assertEqual(WORKFLOW.count(text), 1, text)
        self.assertEqual(re.findall(r"(?m)^  (\w+):$", WORKFLOW[WORKFLOW.index("\njobs:"):]), ["evaluate"])
        self.assertNotIn("matrix", WORKFLOW)
        self.assertEqual(re.findall(r"(?m)^ *permissions:.*\n((?: {6}\S.*\n)*)", WORKFLOW), ["", "      checks: write\n      contents: read\n      issues: read\n      pull-requests: read\n"])
        for text in ("permissions: {}\n", "      github.ref == 'refs/heads/main'\n      && (", "persist-credentials: false\n", '        run: python3 -I scripts/merge_checks/merge_checks.py --pr "$PR" --mode "$MODE" --write\n', "run: "):
            self.assertEqual(WORKFLOW.count(text), 1, text)
        self.assertNotIn("pull_request_target", WORKFLOW)

    def test_whole_blocks(self):
        """Each line that says when the job runs, and on what. A changed or an added line fails here."""
        def block(start, end):
            lines = WORKFLOW.split(start, 1)[1].split(end, 1)[0].split("\n")
            return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]

        self.assertEqual(block("\non:\n", "\npermissions:"), [
            "issue_comment:", "types: [created, edited, deleted]", "issues:", "types: [labeled, unlabeled]", "push:", "branches: [main]", "schedule:", "- cron: '3-59/10 * * * 0-6'",
            "workflow_dispatch:", "inputs:", "pr:", "description: Pull request number. Empty means every open one", "required: false", 'default: ""', "type: string"])  # fmt: skip
        self.assertEqual(block("\n    if: >-\n", "\n    concurrency:"), [
            "github.ref == 'refs/heads/main'",
            f"&& (github.event_name != 'issue_comment' || (github.event.issue.pull_request && github.event.comment.user.id == {mc.OWNER_ID}))",
            f"&& (github.event_name != 'issues' || contains(fromJSON('{json.dumps(sorted(mc.HOLD_LABELS))}'), github.event.label.name))"])  # fmt: skip
        self.assertEqual(WORKFLOW.count("\n    if: "), 1)
        self.assertEqual(WORKFLOW.count("uses: "), 1)
        self.assertRegex(WORKFLOW, r"\n      - uses: actions/checkout@[0-9a-f]{40} # v")
        self.assertEqual(block("\n        with:\n", "\n      - name:"), ["ref: main", "persist-credentials: false", "fetch-depth: 0", "filter: blob:none", "sparse-checkout: scripts/merge_checks"])
        self.assertEqual(block("\n        env:\n", "\n        run:"), ["GH_TOKEN: ${{ github.token }}", "PR: ${{ github.event_name == 'issue_comment' && github.event.issue.number || inputs.pr }}"])

    def test_no_step_can_turn_main_red(self):
        steps = WORKFLOW.split("    steps:\n")[1].split("\n      - ")[1:]
        self.assertEqual([step.count("        continue-on-error: true\n") for step in steps], [1, 1])
        job, *limits = (int(n) for n in re.findall(r"timeout-minutes: (\d+)", WORKFLOW))
        self.assertLess(sum(limits), job)
        self.assertGreater(60 * limits[1], mc.RUN_SECONDS + 120)  # one last read and one last git call


if __name__ == "__main__":
    unittest.main()
