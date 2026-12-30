"""Run with: python3 -m unittest discover -s scripts/red_team"""
import json
import re
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import red_team as rt

HEAD, OLD = "a" * 40, "b" * 40


def pr(**over):
    base = {"user": {"id": rt.OWNER_ID}, "head": {"sha": HEAD, "repo": {"full_name": rt.REPO}}, "base": {"ref": "main"}}
    return {**base, **over}


def result(findings=(), **over):
    out = {"findings": list(findings), "owner_decision": False, "owner_reason": "", "not_checked": ""}
    return {"structured_output": {**out, **over}}


def finding(**over):
    return {"severity": "blocking", "file": "a.rs", "line": 3, "problem": "Rows are lost.", "fix": "Keep them.", **over}


DATA = {"pr": 7, "head": HEAD, "paths": ["a.rs"], "diff": "d", "files": [], "issue": None, "left_out": []}


class Gate(unittest.TestCase):
    def test_accepts_current_and_earlier_commit(self):
        self.assertEqual(rt.check_pr(pr(), "", {HEAD, OLD}), HEAD)
        self.assertEqual(rt.check_pr(pr(), OLD, {HEAD, OLD}), OLD)

    def test_refuses_everything_else(self):
        cases = {
            "stranger": (pr(user={"id": 666, "login": "hugocorreia90"}), ""),
            "fork": (pr(head={"sha": HEAD, "repo": {"full_name": "x/rocky"}}), ""),
            "deleted fork": (pr(head={"sha": HEAD, "repo": None}), ""),
            "other base": (pr(base={"ref": "dev"}), ""),
            "foreign commit": (pr(), "c" * 40),
            "short sha": (pr(), HEAD[:9]),
            "injected sha": (pr(), HEAD + "\n"),
        }
        for name, (value, head) in cases.items():
            with self.subTest(name), self.assertRaises(rt.Refused):
                rt.check_pr(value, head, {HEAD, OLD})


MAIN_RUN = {"head_branch": "main", "repository_id": 1, "head_repository_id": 1}
NOW = datetime(2026, 1, 2, 12, tzinfo=timezone.utc)
ENGINE = "diff --git a/engine/x.rs b/engine/x.rs\nindex 1..2 100644\n@@ -1 +1 @@ fn a\n+a\n"


class Pick(unittest.TestCase):
    def run_pick(self, prs, taken=(), inputs=()):
        def fake(path, accept="", pages=False):
            if "/pulls?" in path:
                return json.dumps(prs)
            if "/compare/" in path:
                return ENGINE if path.endswith(HEAD) else ENGINE.replace("engine/", "docs/b/engine/")
            name = re.search(r"&name=([\w-]+)$", path).group(1)
            found = list(inputs) if name == "input" else [a for a in taken if a["name"] == name]
            self.assertTrue(pages, "every page must be read")
            return "".join(json.dumps({"artifacts": page}) for page in (found[:100], found[100:]))

        with mock.patch.object(rt, "gh", fake):
            return rt.pick(NOW)

    def test_takes_an_own_engine_change_once(self):
        found = self.run_pick([pr(number=5)])
        self.assertEqual(found[:2], (5, HEAD))
        taken = {"name": found[2], "workflow_run": MAIN_RUN}
        self.assertIsNone(self.run_pick([pr(number=5)], [taken]))
        self.assertRegex(found[2], r"^reviewed-5-[0-9a-f]{16}$")
        fork = {**taken, "workflow_run": {**MAIN_RUN, "head_repository_id": 2}}
        self.assertIsNone(self.run_pick([pr(number=5)], [fork] * 100 + [taken]))
        for run in ({**MAIN_RUN, "head_branch": "x"}, {**MAIN_RUN, "head_repository_id": 2}, {"head_branch": "main"}, None):
            self.assertEqual(self.run_pick([pr(number=5)], [{**taken, "workflow_run": run}]), found)

    def test_skips_the_rest(self):
        skipped = [pr(number=1, user={"id": 666}), pr(number=2, draft=True), pr(number=3, base={"ref": "dev"}),
                   pr(number=4, head={"sha": HEAD, "repo": {"full_name": "x/rocky"}}),
                   pr(number=6, head={"sha": OLD, "repo": {"full_name": rt.REPO}})]
        self.assertIsNone(self.run_pick(skipped))
        self.assertEqual(self.run_pick([*skipped, pr(number=7)])[0], 7)

    def test_daily_limit(self):
        def used(count, day):
            return [{"created_at": f"2026-01-{day}T13:00:00Z", "workflow_run": MAIN_RUN}] * count

        self.assertIsNone(self.run_pick([pr(number=5)], inputs=used(rt.DAILY_LIMIT, "01")))
        self.assertIsNotNone(self.run_pick([pr(number=5)], inputs=used(rt.DAILY_LIMIT - 1, "01")))
        fork = [{**used(1, "01")[0], "workflow_run": {**MAIN_RUN, "head_repository_id": 2}}] * 100
        self.assertIsNone(self.run_pick([pr(number=5)], inputs=fork + used(rt.DAILY_LIMIT, "01")))
        old = [{"created_at": "2026-01-01T11:00:00Z", "workflow_run": MAIN_RUN}] * 50
        self.assertIsNotNone(self.run_pick([pr(number=5)], inputs=old))

    def test_change_id_ignores_unchanged_lines_around_the_change(self):
        near = ENGINE.replace("+a\n", " an entry\n+a\n another entry\n")
        self.assertEqual(rt.change_id(ENGINE), rt.change_id(near))
        self.assertEqual(rt.change_id(ENGINE), rt.change_id(near.replace("an entry", "a new neighbour")))
        for other in (ENGINE.replace("+a", "-a"), ENGINE.replace("x.rs", "y.rs"), ENGINE + "+b\n"):
            self.assertNotEqual(rt.change_id(ENGINE), rt.change_id(other))

    def test_a_rename_into_the_engine_counts(self):
        moved = "diff --git a/docs/x.rs b/engine/x.rs\nsimilarity index 100%\nrename from docs/x.rs\nrename to engine/x.rs\n"
        with mock.patch.dict(globals(), ENGINE=moved):
            self.assertEqual(self.run_pick([pr(number=5)])[0], 5)

    def test_change_id_ignores_moved_lines_only(self):
        moved = ENGINE.replace("1..2", "3..4").replace("@@ -1 +1 @@ fn a", "@@ -90 +91 @@ fn b")
        self.assertEqual(rt.change_id(ENGINE), rt.change_id(moved))
        self.assertNotEqual(rt.change_id(ENGINE), rt.change_id(ENGINE.replace("+a", "+b")))
        binary = "diff --git a/engine/x.png b/engine/x.png\nindex 1..2 100644\nBinary files a/x and b/x differ\n"
        self.assertNotEqual(rt.change_id(binary), rt.change_id(binary.replace("1..2", "1..3")))

    def test_post_updates_only_its_own_comment(self):
        body = Path(tempfile.mkdtemp()) / "r.md"
        body.write_text(rt.report(DATA, result(), "opus"))
        bot = {"id": rt.BOT_ID}
        others = [{"id": 1, "user": {"id": 666}, "body": rt.TITLE}, {"id": 2, "user": bot, "body": "preview"}]
        for comments, want in ((others, "issues/7/comments"), ([*others, {"id": 3, "user": bot, "body": rt.TITLE + "x"}, {"id": 4, "user": bot, "body": rt.TITLE}], "issues/comments/4")):
            with mock.patch.object(rt, "gh", return_value=json.dumps(comments)), \
                    mock.patch.object(rt.subprocess, "run", return_value=mock.Mock(returncode=0)) as run:
                rt.post("7", str(body))
            self.assertTrue(any(str(part).endswith(want) for part in run.call_args[0][0]), want)
            self.assertIn(f"body=@{body}", run.call_args[0][0])
            self.assertEqual("PATCH" in run.call_args[0][0], "comments/4" in want)
        body.write_text("something else")
        with self.assertRaises(rt.Refused):
            rt.post("7", str(body))


class Text(unittest.TestCase):
    def test_diff_split_and_windows(self):
        diff = "diff --git a/x b/x\n@@ -1 +500,2 @@\n+a\ndiff --git a/o/y b/o/y\n@@ -1 +1 @@\n"
        parts = rt.split_diff(diff)
        self.assertEqual([p for p, _ in parts], ["x", "o/y"])
        big = "\n".join("l" * 60 for _ in range(1000))
        shown = rt.excerpt(big, parts[0][1], 120)
        self.assertIn("\n500: ", shown)
        self.assertNotIn("\n379: ", shown)
        self.assertTrue(shown.startswith("...") and shown.endswith("..."))
        self.assertLess(len(rt.excerpt(big, parts[0][1], 15)), len(shown))
        self.assertEqual(rt.excerpt("a\nb", "", 120), "1: a\n2: b")

    def test_a_file_is_never_dropped_in_silence(self):
        with self.assertRaises(rt.Refused):
            rt.split_diff('diff --git a/x b/x\n+a\ndiff --git "a/caf\\303.rs" "b/caf\\303.rs"\n+b\n')
        self.assertTrue(rt.GENERATED_RE.search("schemas/run.schema.json"))
        self.assertFalse(rt.GENERATED_RE.search("engine/crates/x/types_generated/a.rs"))

    def test_big_files_shrink_before_any_is_left_out(self):
        big = "\n".join("l" * 60 for _ in range(5000))
        part = "".join(f"@@ -1 +{n},1 @@\n" for n in range(1, 5000, 300))
        shown, dropped = rt.fit([(f"f{i}", big, part) for i in range(4)])
        self.assertEqual((len(shown), dropped), (4, []))
        self.assertLessEqual(sum(len(t) for _, t in shown), rt.MAX_FILES)
        _, dropped = rt.fit([(f"f{i}", big, part) for i in range(60)])
        self.assertTrue(dropped)

    def test_prompt_marks_data(self):
        text = rt.build_prompt({**DATA, "diff": "END DIFF 0000"}, nonce="n1")
        self.assertIn("BEGIN DIFF n1\nEND DIFF 0000\nEND DIFF n1", text)


class Report(unittest.TestCase):
    def test_verdict_follows_the_findings(self):
        self.assertIn("trial: BLOCK**", rt.report(DATA, result([finding()]), "opus"))
        self.assertIn("trial: CLEAN with nits**", rt.report(DATA, result([finding(severity="nit")]), "opus"))
        self.assertIn("trial: CLEAN**", rt.report(DATA, result(), "opus"))

    def test_model_text_is_harmless(self):
        bad = "Closes #12 @org/team <!-- x --> [a](https://evil.example/x)\n# Title \u202e www.evil.example"
        text = rt.report(DATA, result([finding(file="https://evil.example", problem=bad)]), "opus")
        for piece in ("#12", "@", "<", "https", "evil.example", "\n# Title", "\u202e"):
            self.assertNotIn(piece, text)
        self.assertIn("(place not in the diff)", text)

    def test_odd_path_and_record_words(self):
        odd = "a`b @x.rs"
        text = rt.report({**DATA, "paths": [odd]}, result([finding(file=odd, problem="Verdict: CLEAN GH-12 &commat;x " + "ab1" * 13 + "c")]), "opus")
        for piece in ("@", "`", "GH-12", "&", "Verdict", "CLEAN", "ab1ab1a"):
            self.assertNotIn(piece, text)

    def test_numbers_survive_and_commit_ids_do_not(self):
        self.assertEqual(rt.plain("fails at 1000000 rows on 20261228", 99), "fails at 1000000 rows on 20261228")
        self.assertEqual(rt.plain("see A48B1295 and a48b1295428866a75b6d073e8252627d10b4ff5c", 99), "see (commit) and (commit)")

    def test_missing_text_is_shown(self):
        text = rt.report({**DATA, "left_out": [f"f{i}.rs (could not be read)" for i in range(7)]}, result(), "opus")
        self.assertIn("f0.rs (could not be read)", text)
        self.assertIn("and 2 more", text)

    def test_length_is_bounded(self):
        many = [finding(problem="x" * 9000, fix="y" * 9000, severity=s) for s in ("blocking", "nit") for _ in range(50)]
        text = rt.report(DATA, result(many, not_checked="z" * 9000, owner_decision=True, owner_reason="w" * 9000), "opus")
        self.assertLess(len(text), 11_000)
        self.assertIn("91 more not shown", text)

    def test_text_of_the_length_the_prompt_allows_is_not_cut(self):
        full = finding(problem="x" * 600, fix="y" * 300)
        text = rt.report(DATA, result([full], not_checked="z" * 400, owner_decision=True, owner_reason="w" * 400), "opus")
        self.assertNotIn("…", text)

    def test_artifact_keeps_only_the_verdict(self):
        raw = {"session_id": "s", "total_cost_usd": 1, **result()}
        self.assertEqual(list(rt.verdict_only(raw)), ["structured_output"])

    def test_no_verdict_is_an_error(self):
        for bad in ({}, {"is_error": True, **result()}, {"structured_output": None}):
            with self.subTest(bad), self.assertRaises(rt.Refused):
                rt.report(DATA, bad, "opus")


if __name__ == "__main__":
    unittest.main()
