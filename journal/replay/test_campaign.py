"""Small deterministic tests. No LAN credentials needed."""

import csv
import tempfile
import unittest
from pathlib import Path

import campaign as app


class TestCampaign(unittest.TestCase):
    def test_grid(self):
        opts = app.args(["--profile", "full", "--plan"])
        cases = app.plan(opts)
        self.assertEqual(len(cases), 60)
        self.assertEqual(cases, app.plan(opts))
        self.assertEqual(len({case["case"] for case in cases}), 60)
        for rep in range(1, 6):
            block = [x for x in cases if x["rep"] == rep]
            self.assertEqual(len(block), 12)
            self.assertEqual({x["seed"] for x in block}, {2025 + rep})

    def test_invalid_window(self):
        with self.assertRaises(ValueError):
            app.plan(app.args(["--seconds", "15", "--modes", "batch", "--plan"]))

    def test_summary_excludes_failures(self):
        cases = app.plan(
            app.args(["--sizes", "10", "--modes", "raw", "--reps", "3", "--plan"])
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            app.aggregate(
                root,
                cases,
                {
                    cases[0]["case"]: {"status": "ok", "packets": 200},
                    cases[1]["case"]: {"status": "failed", "packets": 900},
                },
            )
            with (root / "comparison.csv").open() as f:
                row = next(csv.DictReader(f))
            self.assertEqual(
                [row[k] for k in ("planned", "ok", "failed", "packets_median")],
                ["3", "1", "1", "200"],
            )
            with (root / "summary.csv").open() as f:
                self.assertEqual(
                    [x["status"] for x in csv.DictReader(f)],
                    ["ok", "failed", "pending"],
                )


if __name__ == "__main__":
    unittest.main()
