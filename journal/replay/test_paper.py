"""Protocol and accounting tests. No broker, generators, Docker or device required."""

import csv
import json
import math
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest.mock import patch

import numpy as np

import campaign
from allocator import Action, Feedback
from controller import FEATURES, Meter, choose
from cost_fit import calibrate, load_prices
from edge_features import extract, unpack
from evaluate_capture import assess
from optimisation import exact, solve
from paper_report import audit, compare, interval, report
from quota import Disturbance
from spectral import describe


def cases(*args):
    return campaign.plan(campaign.args(["--study", "--plan", *args]))


def readings(**kw):
    return {f: kw.get(f, 0) for f in FEATURES}


def decision(arm, fleet, predicted=None, feed=None, **params):
    c = cases("--profile", "iot-pilot", "--arms", arm)[0]
    c.update(params)
    report = {}
    now = readings(meters=len(fleet))
    _, options = choose(c, fleet, 100000, now, predicted or now, feed, report)
    return options, report


class PaperTests(unittest.TestCase):
    def test_profiles(self):
        plan = cases("--profile", "full")
        self.assertEqual(len(plan), 345)
        self.assertEqual({c["arm"] for c in plan}, set(campaign.ARMS))
        self.assertTrue(
            all(c["speed"] == 1 and c["peak_feedback"] and c["holdout"] for c in plan)
        )
        self.assertEqual(len({c["case"] for c in plan}), len(plan))
        paired = cases("--profile", "screen", "--burst-fraction", "0.25")
        self.assertEqual(len(paired), 30)
        self.assertTrue(all(c["burst_fraction"] == 0.25 for c in paired))
        self.assertEqual(len(cases("--profile", "e17", "--quota", "cpu")), 25)
        with self.assertRaises(ValueError):
            cases("--profile", "e17", "--quota", "ram", "--seconds", "1800")
        with self.assertRaises(ValueError):
            cases("--profile", "screen", "--speed", "60")
        with self.assertRaises(ValueError):
            cases("--profile", "full", "--oracle")
        self.assertEqual(cases("--profile", "iot-pilot", "--shelly")[0]["meters"], 1)

    def test_exact_merge_and_forecast(self):
        x = np.tile(np.arange(600, dtype=float), 12)
        x[17] = 700
        for seq in [np.ones(600), x[:600], np.roll(x[:600], 35)]:
            parts = np.split(seq, [1, 17, 18, 89, 500, 594])
            reference = describe({"p_w": seq})
            frame = describe(
                {
                    "frames": [
                        {"features": extract(a)} if j % 2 == 0 else {"p_w": a}
                        for j, a in enumerate(parts)
                    ]
                }
            )
            for name in ("mean", "peak", "proxy", "sd", "slope_rms"):
                self.assertAlmostEqual(getattr(frame, name), getattr(reference, name))
        rows = list(assess(x, 0, [4], controls=True))
        by = {(r["method"], r["origin_unix"]): r["prediction_w"] for r in rows}
        for (m, t), v in by.items():
            if m == "features30":
                self.assertAlmostEqual(v, by["raw", t], places=6)
        with self.assertRaises(ValueError):
            describe({"features": {**extract(x[:600]), "s": -1}})
        with self.assertRaises(ValueError):
            unpack({"n": 0, "data": "bad"})

    def test_training_split(self):
        x = np.tile(np.arange(600, dtype=float), 14)
        x[8 * 600 :] = np.nan
        result = calibrate(x)
        self.assertEqual(result["training_seconds"], 8 * 600)
        self.assertEqual(result["labelled_origins"], 6)
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "model.json"
            f.write_text(json.dumps(result, allow_nan=False))
            self.assertIn("features@30", load_prices(f))
            with self.assertRaises(ValueError):
                cases("--profile", "iot-pilot", "--shelly", "--cost-model", str(f))

    def test_control_ablations(self):
        fleet = {str(i): Meter(at=99999, end=1, variation=i) for i in range(12)}
        fleet["0"].at = 60000
        a, _ = decision("E10", fleet, capacity=5)
        b, _ = decision("E13", fleet, capacity=5)
        self.assertEqual(Counter(a.values()), Counter(b.values()))
        self.assertEqual(b["0"], Action())
        self.assertNotEqual(a, b)
        fleet["0"].variation = 0
        e, _ = decision("E14", fleet, capacity=5)
        self.assertGreater(e["0"].interval, 1)
        fleet["0"].end = 558
        self.assertEqual(decision("E14", fleet, capacity=5)[0]["0"], Action())
        without = decision("E15", fleet, capacity=5)[0]
        fleet["3"].peak_error = 10000
        self.assertEqual(without, decision("E15", fleet, capacity=5)[0])
        self.assertEqual(decision("E10", fleet, capacity=5)[0]["3"], Action())

    def test_gotin_uses_departures_and_recovers(self):
        f = Feedback()
        fleet = {str(i): Meter() for i in range(5)}
        c = cases("--profile", "iot-pilot", "--arms", "E16")[0]
        for rate, lag, expected in [(0.2, 4000, 30), (5, 0, 10), (5, 0, 1)]:
            x = readings(backlog=lag)
            x.update(ingress_backlog=lag, departures=rate)
            actions = choose(c, fleet, 123456, x, readings(cpu=200), f)[1]
            self.assertEqual(set(actions.values()), {expected})
            for m in fleet.values():
                m.requested = expected

    def test_opt_limits_and_reactive_pair(self):
        f = {str(i): Meter(at=99000, end=17 + i, variation=i * 3) for i in range(30)}
        f["2"].end = 599
        forecast = readings(meters=len(f), cpu=100)
        predictive, stats = decision("OPT", f, forecast)
        reactive, _ = decision("OPT-R", f, forecast)
        self.assertTrue(stats["solver_feasible"])
        self.assertLessEqual(
            sum(a.rate for a in predictive.values()), stats["effective_msg_limit"]
        )
        self.assertEqual(set(reactive.values()), {Action()})
        self.assertEqual(predictive["2"], Action())
        f["2"].end = 50
        chosen, metrics = decision("OPT-F", f, payload_budget=450, error_budget_w=0)
        self.assertTrue(any(a.features for a in chosen.values()))
        self.assertTrue(metrics["solver_feasible"], metrics)
        self.assertLessEqual(sum(a.bytes_s for a in chosen.values()), 450)
        self.assertTrue(all(not a.k and not a.summary for a in chosen.values()))
        _, metrics = decision("OPT", f, payload_budget=1)
        self.assertFalse(metrics["solver_feasible"])
        self.assertTrue(metrics["solver_fallback"])
        json.dumps(metrics, allow_nan=False)
        _, cpu = decision("OPT", f, cpu_budget_ms=1.6)
        self.assertTrue(cpu["solver_feasible"])
        self.assertLessEqual(cpu["planned_cpu_ms_s"], 1.6)

    def test_oracle_and_timeout(self):
        price = np.array([[0.0, 2.0], [0.0, 3.0], [0.0, 4.0]])
        work = np.array([[[1.0, 5.0], [0.0, 1.0]]] * 3)
        cap = np.array([1.0, 7.0])
        actual, valid, timeout = solve(price, work, cap)
        self.assertTrue(valid and not timeout)
        correct, status = exact(price, work, cap)
        self.assertEqual(status, 0)
        np.testing.assert_array_equal(actual, correct)
        self.assertTrue(solve(price, work, cap, 0)[2])
        f = Feedback()
        fleet = {"a": Meter(at=99999, end=12)}
        _, info = decision("OPT", fleet, feed=f, meters=1, oracle=True)
        self.assertIn("problem", info)
        json.dumps(info, allow_nan=False)

    def test_e17_restore_on_error(self):
        events = []
        calls = []
        state = {"NanoCpus": 2000000000, "Memory": 4096 << 20}

        def cmd(*args):
            calls.append(args)
            if args[0] == "ps":
                return "lab"
            if args[0] == "inspect":
                return json.dumps(state)
            state["NanoCpus"] = int(1e9 * float(args[2]))

        with patch("quota.docker", side_effect=cmd):
            guard = Disturbance(
                {"quota": "cpu", "disturb_after": 0, "disturb_for": 1}, events.append
            )
            guard.start.set()
            with (
                patch.object(
                    guard.stop, "wait", side_effect=[False, RuntimeError("aborted")]
                ),
                self.assertRaises(RuntimeError),
            ):
                guard.run()
            self.assertEqual([e["limited"] for e in events], [1, 0])
            self.assertEqual(state["NanoCpus"], 2000000000)
            self.assertFalse(guard.changed)

    def test_failure_accounting_and_retry(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            c = cases(
                "--profile",
                "iot-pilot",
                "--sizes",
                "1",
                "--seconds",
                "1800",
                "--arms",
                "E10",
            )[0]
            (root / "plan.json").write_text(json.dumps([c]))
            p = root / c["case"] / "attempt_1"
            p.mkdir(parents=True)
            data = [
                {
                    "event": "forecasts",
                    "meter": "simgo00001",
                    "window": j,
                    "peak_prediction_w": 123,
                    "epoch_ms": 1000 + delay,
                    "generated_ms": 1000,
                }
                for j, delay in [(0, 5000), (0, 6000), (1, 5001)]
            ]
            (p / "platform.jsonl").write_text(
                "".join(json.dumps(r) + "\n" for r in data)
            )
            (p / "result.json").write_text('{"status":"failed"}')
            stats = audit(c, p)
            self.assertEqual(stats["duplicate_commits"], 1)
            self.assertEqual(stats["late_or_missing_fraction"], 2 / 3)
            self.assertEqual(stats["observed_late_lower_bound"], 1 / 3)
            q = p.with_name("attempt_2")
            q.mkdir()
            (q / "result.json").write_text('{"status":"ok","expected_windows":3}')
            report(root)
            with (root / "delivery.csv").open() as f:
                out = next(csv.DictReader(f))
            self.assertEqual(out["failed"], "1")
            with (root / "attempts.csv").open() as f:
                self.assertEqual(len(list(csv.DictReader(f))), 2)

    def test_pairs_by_seed_and_status(self):
        self.assertNotIn("low95", interval([1.0]))
        common = {"status": "ok", "meters": 1, "stream_sha256": "same"}
        rows = [
            dict(common, arm=a, seed=s, late_or_missing_fraction=x / 10, peak_mae_w=x)
            for a, x in [("E10", 1), ("E10R", 2)]
            for s in range(4)
        ]
        rows[0]["status"] = "failed"
        out = {p["metric"]: p for p in compare(rows)}
        self.assertEqual(out["late_or_missing_fraction"]["failed_pairs"], 1)
        self.assertEqual(out["peak_mae_w"]["pairs"], 3)
        self.assertTrue(math.isclose(out["peak_mae_w"]["high95"], -1))


if __name__ == "__main__":
    unittest.main()
