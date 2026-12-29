"""Run with: python3 -m unittest discover -s scripts/red_team"""
import unittest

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
        many = [finding(problem="x" * 9000, fix="y" * 9000) for _ in range(50)]
        text = rt.report(DATA, result(many, not_checked="z" * 9000), "opus")
        self.assertLess(len(text), 6000)
        self.assertIn("44 more not shown", text)

    def test_artifact_keeps_only_the_verdict(self):
        raw = {"session_id": "s", "total_cost_usd": 1, **result()}
        self.assertEqual(list(rt.verdict_only(raw)), ["structured_output"])

    def test_no_verdict_is_an_error(self):
        for bad in ({}, {"is_error": True, **result()}, {"structured_output": None}):
            with self.subTest(bad), self.assertRaises(rt.Refused):
                rt.report(DATA, bad, "opus")


if __name__ == "__main__":
    unittest.main()
