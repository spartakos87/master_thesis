"""Small algebraic and protocol fixtures. No services, random data or timers."""

import csv
import hashlib
import json
import math
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

import campaign
from allocator import Action, Feedback, estimates
from capture_input import read_capture, slice_capture
from controller import FEATURES, Meter, choose
from energy_live import EPOCH, Energy
from evaluate_capture import assess, summarize
from spectral import PeakForecaster, describe
from study_analysis import score, score_peaks


def fixed_frame(n=600):
    return {"fft": {"n": n, "mean_w": 120, "bins": [[0, -5], [10, 0]]}}


def plan(*options):
    return campaign.plan(
        campaign.args(["--study", "--plan", "--profile", "spectral", *options])
    )


def readings(**kw):
    return {k: kw.get(k, 0) for k in FEATURES}


class TestSpectral(unittest.TestCase):
    def test_planner(self):
        cases = plan()
        self.assertEqual(
            {c["arm"] for c in cases}, {"E3", "E7", "E8", "E9", "E10", "E10R", "E11"}
        )
        self.assertTrue(all(c["peak_feedback"] and c["holdout"] for c in cases))
        self.assertTrue(
            all(c["meters"] == 1 and not c["holdout"] for c in plan("--shelly"))
        )
        with self.assertRaises(ValueError):
            plan("--seconds", "1200")
        with self.assertRaises(ValueError):
            plan("--fft-period", "10", "--fft-k", "6")

    def test_inverse_and_direct(self):
        t = np.arange(600)
        x = 120 + 10 * np.sin(2 * np.pi * t / 600) + 20 * np.cos(4 * np.pi * t / 600)
        original = describe({"p_w": x})
        wire = fixed_frame()
        reconstructed = describe(wire)
        with patch("numpy.fft.irfft", side_effect=AssertionError):
            direct = describe(wire, direct=True)
        for f in ["mean", "sd", "slope_rms"]:
            self.assertAlmostEqual(
                getattr(original, f), getattr(reconstructed, f), places=10
            )
            self.assertAlmostEqual(
                getattr(direct, f), getattr(reconstructed, f), places=10
            )
        self.assertIsNone(direct.peak)
        self.assertAlmostEqual(reconstructed.peak, x.max())
        self.assertEqual(reconstructed.encoding, "fft-600-2")

    def test_nyquist_and_mixed_frames(self):
        fft = {
            "fft": {"n": 10, "mean_w": 100.0, "bins": [[0.0, 0.0]] * 4 + [[10.0, 0.0]]}
        }
        obj = {
            "frames": [
                fft,
                {"p_w": [320.0] * 560},
                {"summary": {"mean_w": 50.0, "sd_w": 0.0, "n": 30}},
            ]
        }
        x = [110.0, 90.0] * 5 + [320.0] * 560 + [50.0] * 30
        for direct in (True, False):
            w = describe(obj, direct=direct)
            self.assertEqual((w.summary_samples, w.fft_samples, w.bins), (30, 10, 5))
            self.assertIsNone(w.peak)
            self.assertIsNone(w.encoding)
            self.assertAlmostEqual(w.mean, np.mean(x))
            self.assertAlmostEqual(w.sd, np.std(x, ddof=1))
            self.assertAlmostEqual(w.slope_rms, 20 * math.sqrt(10 / 600))

    def test_invalid_frame(self):
        for part in [
            {"bins": []},
            {"bins": [[0, math.nan]]},
            {"n": 599},
            {"bins": [[1, 1]] * 300},
        ]:
            with self.assertRaises(ValueError):
                describe({"fft": dict(fixed_frame()["fft"], **part)})
        with self.assertRaises(ValueError):
            describe(dict(fixed_frame(), p_w=[1] * 600))
        with self.assertRaises(ValueError):
            describe({"frames": [fixed_frame(30)]})

    def test_forecast_sensitivity_and_delay(self):
        forecaster = PeakForecaster()
        window = describe(fixed_frame())
        other = describe({"p_w": [120] * 600})
        a, err = forecaster.step(window, None)
        self.assertIsNone(err)
        b, _ = forecaster.step(other, None)
        self.assertGreater(a, b)
        self.assertEqual(other.mean, window.mean)
        with self.assertRaises(ValueError):
            forecaster.step(other, None)
        _, error = forecaster.step(other, 230.0)
        self.assertAlmostEqual(error, a - 230.0)
        with self.assertRaises(ValueError):
            PeakForecaster().step(other, 1)

    def test_matching_labels_and_metrics(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            source = {}
            forecast = []
            live = Energy("E9", True)
            for i in range(3):
                # The last five minutes of window 2 hold the largest peak.
                # It does not belong to the target issued after window 0.
                x = [100.0] * 600
                if i == 1:
                    x[-1] = 700.0
                if i == 2:
                    x[299:301] = [800.0, 5000.0]
                z = np.fft.rfft(x, norm="forward")
                packet = {
                    "meter": "a",
                    "dt_s": 1,
                    "generated_unix_ms": 100 + i,
                    "t0_s": EPOCH + 600 * i,
                    "frames": [
                        {
                            "fft": {
                                "n": 600,
                                "mean_w": float(z[0].real),
                                "bins": [
                                    [float(v.real), float(v.imag)] for v in z[1:3]
                                ],
                            }
                        }
                    ],
                }
                if i == 2:
                    packet["label_peak_w"] = 800.0
                (r,) = live.accept(packet)
                forecast.append(r)
                source["a", i] = {
                    "meter": "a",
                    "window": i,
                    "generated_ms": 100 + i,
                    "n": 600,
                    "mean_w": np.mean(x),
                    "sd_w": np.std(x, ddof=1),
                    "peak_w": max(x),
                    "first_300_peak_w": max(x[:300]),
                    "summary": "false",
                    "summary_samples": 0,
                    "fft_samples": 600,
                    "fft_frames": 1,
                    "fft_bins": 2,
                    "encode_ns": 500,
                    "uncompressed_json_bytes": 2400,
                    "json_bytes": 450,
                }
            with (root / "reference.csv").open("w") as file:
                writer = csv.DictWriter(file, fieldnames=source["a", 0])
                writer.writeheader()
                writer.writerows(source.values())
            case = plan(
                "--arms",
                "E9",
                "--fft-k",
                "2",
                "--seconds",
                "1800",
                "--sizes",
                "1",
                "--speed",
                "2",
            )[0]
            src = {
                "packets": 3,
                "samples": 1800,
                "payload_bytes": 1350,
                "fft_samples": 1800,
                "summarized_samples": 0,
            }
            data = {
                "pipeline": [
                    {
                        "forwarded": 3,
                        "committed": 3,
                        "control_bytes": 0,
                        "policy_meters": 0,
                    }
                ],
                "forecasts": forecast,
                "resources": [{"meters": 1}],
            }
            failures = []
            stats = score(case, src, data, root, failures)
            self.assertFalse(failures)
            self.assertEqual(stats["peak_evaluations"], 1)
            self.assertEqual(stats["raw_coverage"], 0)
            self.assertAlmostEqual(stats["peak_mae_w"], 700.0)
            self.assertGreater(stats["fft_discarded_rms_w"], 0)
            self.assertNotIn("peak_deadline_miss_ratio", stats)
            forecast[2]["label_peak_w"] = 5000.0
            with self.assertRaises(ValueError):
                score_peaks(
                    case, source, {("a", i): r for i, r in enumerate(forecast)}, root
                )

    def test_policy_and_age(self):
        c = plan("--arms", "E10")[0]
        meters = {str(i): Meter(at=99999, end=10, variation=20 * i) for i in range(8)}
        meters["0"].at = 60000
        meters["1"].end = 599
        _, actions = choose(c, meters, 100000, readings(), readings(backlog=3900))
        _, reactive = choose(
            dict(c, arm="E10R"), meters, 100000, readings(), readings(backlog=3900)
        )
        self.assertEqual(set(reactive.values()), {Action()})
        self.assertTrue(any(a.k for a in actions.values()))
        self.assertTrue(all(a.interval <= 30 for a in actions.values()))
        self.assertEqual(actions["0"], Action())
        self.assertEqual(actions["1"], Action())
        self.assertEqual(actions["7"], Action())
        c.update(payload_budget=1)
        _, actions = choose(c, meters, 100000, readings(), readings())
        self.assertEqual(estimates(actions, c)["plan_over_budget"], 1)
        self.assertFalse(any(a.summary for a in actions.values()))

    def test_budget_and_priority(self):
        c = plan("--arms", "E10", "--payload-budget", "380")[0]
        fleet = {str(i): Meter(at=99999, end=10, peak_error=200 * i) for i in range(4)}
        _, actions = choose(c, fleet, 100000, readings(), readings())
        self.assertLessEqual(estimates(actions, c)["planned_payload_bytes_s"], 380)
        self.assertEqual(actions["3"], Action())
        self.assertNotEqual(actions["0"], Action())

    def test_feedback_belongs_to_origin(self):
        feedback = Feedback()
        for i, k in enumerate(("fft-30-4", "raw", "summary", "fft-30-4")):
            feedback.observe(
                {
                    "meter": "a",
                    "window": i,
                    "encoding": k,
                    "compute_ms": 3.0 if i == 0 else 0.2,
                    "peak_prediction_w": 200.0,
                    "matured_peak_error_w": [None, None, -900, 5][i],
                }
            )
        self.assertEqual(feedback.errors, {"fft-30-4": 900.0, "raw": 5.0})
        self.assertGreater(
            feedback.penalty(Action(30, 4), 1.0), feedback.penalty(Action(30, 4), 0.0)
        )
        self.assertEqual(len(feedback.waiting), 2)

    def test_measured_only_windows_and_gap_reset(self):
        x = np.full(600 * 12, 150.0)
        x[1499] = 800.0
        x[1500] = 5000.0
        x[2300] = np.nan
        rows = list(assess(x, EPOCH, [1, 300]))
        self.assertEqual(len(rows), 7 * (1 + 6))
        self.assertEqual(
            {r["actual_w"] for r in rows if r["origin_unix"] == EPOCH + 600}, {800}
        )
        self.assertNotIn(EPOCH + 2400, [r["origin_unix"] for r in rows])
        self.assertTrue(any(r["split"] == "test" for r in rows))
        self.assertEqual(sum(r["n"] for r in summarize(rows)), len(rows))
        self.assertLess(max(abs(r["energy_delta_wh"]) for r in rows), 1e-8)

    def test_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "power.npy"
            x = np.arange(1800, dtype=float)
            x[100] = np.nan
            np.save(p, x)
            meta = {
                "start_unix": EPOCH,
                "seconds": 1800,
                "units": "active power W",
                "src": "em1",
                "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
            }
            p.with_suffix(".json").write_text(json.dumps(meta))
            with self.assertRaises(ValueError):
                slice_capture(*read_capture(p), 0, 600)
            manifest, buf = slice_capture(*read_capture(p), 600, 1200)
            self.assertEqual(manifest["start_unix"], EPOCH + 600)
            np.testing.assert_array_equal(np.frombuffer(buf, dtype="<f8"), x[600:])
            p.with_suffix(".json").write_text(json.dumps(dict(meta, sha256="wrong")))
            with self.assertRaises(ValueError):
                read_capture(p)


if __name__ == "__main__":
    unittest.main()
