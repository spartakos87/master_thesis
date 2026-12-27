import math
import unittest

import numpy as np

import campaign
from controller import FEATURES, Meter, choose
from energy_live import EPOCH, Energy
from resource_fit import build, examples, forward, gradients, predictor


def example(arm):
    c = campaign.plan(
        campaign.args(["--study", "--profile", "pilot", "--arms", arm, "--plan"])
    )[0]
    c["capacity"] = 100
    return c


def readings(messages):
    return {f: messages if f == "messages" else 0 for f in FEATURES}


class Tests(unittest.TestCase):
    def test_plans(self):
        for profile, n in [
            ("classic-full", 120),
            ("full", 15 * len(campaign.PAPER)),
            ("smoke", 8),
            ("accuracy", 8),
            ("calibration", 8),
        ]:
            plan = campaign.plan(
                campaign.args(["--study", "--profile", profile, "--plan"])
            )
            self.assertEqual(len(plan), n)
            self.assertEqual(len({t["case"] for t in plan}), n)
            if profile == "accuracy":
                self.assertTrue(all(c["holdout"] for c in plan))
        with self.assertRaises(ValueError):
            campaign.plan(campaign.args(["--study", "--seconds", "180", "--plan"]))

    def test_pressure_ablation(self):
        fleet = {str(i): Meter(at=99999, end=1, variation=i * 2) for i in range(10)}

        def decide(arm, now=100000, current=45, future=135):
            return choose(
                example(arm), fleet, now, readings(current), readings(future)
            )[1]

        self.assertFalse(decide("E1"))
        self.assertEqual(set(decide("E4").values()), {1})
        self.assertEqual(set(decide("E5").values()), {60})
        self.assertNotIn(600, decide("E7").values())
        self.assertLessEqual(max(decide("E7").values()), 30)
        fleet["0"].at = 60000
        fleet["1"].end = 599
        targets = decide("E8")
        self.assertEqual((targets["0"], targets["1"]), (1, 1))
        self.assertEqual([k for k, v in targets.items() if v == 600], ["2", "3"])
        self.assertEqual(set(decide("E8", future=30).values()), {1})
        self.assertLess(sum(v != 1 for v in decide("E6").values()), len(fleet))
        self.assertEqual(decide("E6")["0"], 60)

    def test_aggregate_and_energy(self):
        x = [0.0, 200.0] * 300
        info = {"mean_w": 100.0, "sd_w": math.sqrt(6000000 / 599), "n": 600}
        raw, summary = Energy(), Energy()
        for i in range(12):
            p = {
                "meter": "a",
                "t0_s": EPOCH + i * 600,
                "dt_s": 1,
                "generated_unix_ms": 1000 * i,
            }
            (a,) = raw.accept(dict(p, p_w=x))
            (b,) = summary.accept(dict(p, summary=info))
            for field in (
                "mean_w",
                "sd_w",
                "prediction_wh",
                "matured_error_wh",
                "energy_wh",
            ):
                self.assertEqual(a[field], b[field])
            self.assertIsNone(b["peak_w"])
            self.assertEqual(a["peak_w"], 200.0)
            self.assertEqual(i < 5, b["prediction_wh"] is None)
        self.assertIsNotNone(b["matured_error_wh"])
        self.assertEqual(a["matured_error_wh"], a["prediction_wh"] - 100.0)
        with self.assertRaises(ValueError):
            list(raw.accept(dict(p, p_w=x)))

    def test_bypass_order(self):
        power = Energy()
        p = {"meter": "a", "dt_s": 1, "generated_unix_ms": 1, "p_w": [1] * 600}
        self.assertEqual(list(power.accept(dict(p, t0_s=EPOCH + 600))), [])
        self.assertEqual(
            [r["window"] for r in power.accept(dict(p, t0_s=EPOCH))], [0, 1]
        )
        with self.assertRaises(ValueError):
            list(power.accept(dict(p, t0_s=EPOCH + 1200, summary={"n": 600})))

    def test_no_training_leakage(self):
        rows = [dict(epoch_ms=5000 * i, **readings(i)) for i in range(25)]
        x, y, _ = examples(rows)[0]
        self.assertEqual((x[-1][2], y[2]), (5, 17))
        rows[0]["epoch_ms"] = -5000
        self.assertEqual(len(examples(rows)), 7)
        self.assertFalse(examples(rows[:12]))

    def test_gradient_and_fit(self):
        rnd = np.random.default_rng(77)
        x = rnd.normal(size=(8, 6, len(FEATURES)))
        y = x[:, -1, :]
        model = build(x, y, "gru")
        predict = predictor(model)
        self.assertTrue(np.all(np.isfinite(predict(x))))
        w = {k: np.asarray(v) for k, v in model["weights"].items()}
        grad = gradients(x, y, w)
        for k in ("Z", "R", "G", "O"):
            base = w[k][0, 0]
            w[k][0, 0] = base + 1e-5
            plus = np.mean((forward(x, w)[0] - y) ** 2)
            w[k][0, 0] = base - 1e-5
            minus = np.mean((forward(x, w)[0] - y) ** 2)
            w[k][0, 0] = base
            self.assertAlmostEqual(grad[k][0, 0], (plus - minus) / 2e-5, places=6)


if __name__ == "__main__":
    unittest.main()
