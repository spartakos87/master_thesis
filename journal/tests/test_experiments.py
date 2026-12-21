import json
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import numpy as np

from analytics import Errors, first_commits, paired, score, table, write_json
from forecast import Models, Predict, Registry
from monitoring import parse_stats, resource_report
from offline import batches, deltas, split
from run import fits, parse
from spec import Case, plan
from traces import TRAIN, H, Traces, Windows, fill, prepare_ukdale, schedule


class Planning(unittest.TestCase):
    def test_schedule(self):
        cases = plan(parse(["all"]))
        self.assertEqual(len({c.slug for c in cases}), len(cases))
        self.assertEqual(len(cases), 705)
        self.assertEqual(sum(fits(c, 20) for c in cases), 685)
        self.assertEqual(plan(parse(["all"])), cases)
        self.assertEqual({c.seed for c in cases}, {2026, 2027, 2028, 2029, 2030})
        self.assertTrue(
            all(c.arm == "A0" and c.devices > 20 for c in cases if not fits(c, 20))
        )

    def test_ramp_and_warmup(self):
        c = plan(parse(["ramp", "--reps", "1"]))[0]
        self.assertEqual(len(list(c.keys())), 630)
        self.assertEqual(len([1 for d, t in c.keys() if d == 20]), 3)
        c = Case("baseline", "A1")
        self.assertEqual(next(c.keys()), (1, 660))
        self.assertEqual(len(list(c.keys())), 20)

    def test_smoke(self):
        cases = plan(parse(["smoke", "--arms", "B", "A1"]))
        self.assertEqual(len(cases), 2)
        self.assertEqual(cases[0].seed, cases[1].seed)
        self.assertGreater(cases[0].speed, 1)
        self.assertEqual(cases[0].epochs, 1)


class Inputs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.c = Case("quality", "C", devices=21, minutes=2, warmup=0)
        cls.traces = Traces(cls.c)

    def test_original_and_heldout(self):
        t = self.traces
        self.assertEqual(len(t.files), 20)
        self.assertEqual(t.index(21), 0)
        self.assertTrue(all(len(a) == 3600 for _, a in t.files))
        self.assertEqual(t.at(1, 0), t.array(1)[600])
        self.assertEqual(t.truth(1, 60)[0], t.array(1)[660])
        self.assertEqual(t.truth(1, 3000), [None] * 60)

    def test_pairing_and_wait(self):
        c = replace(self.c, condition="delay05", wait=5)
        events = list(schedule(c, self.traces))
        self.assertEqual(events, list(schedule(replace(c, arm="B"), self.traces)))
        w = Windows()
        n = 0
        for sec, d, t, v in events:
            batch = w.push([d, t, v])
            if batch:
                n += 1
                self.assertEqual(fill(*batch)[1], 60)
        self.assertEqual(n, 42)
        self.assertEqual(w.late, 0)
        w = Windows()
        for sec, d, t, v in schedule(replace(c, wait=0), self.traces):
            w.push([d, t, v])
        self.assertGreater(w.late, 0)

    def test_missing_duplicated_delayed(self):
        w = Windows()
        for t in (58, 0, 58):
            self.assertIsNone(w.push([1, t, float(t)]))
        batch = w.push([1, 60, None])
        x, n = fill(*batch)
        self.assertEqual(n, 2)
        self.assertEqual(x[59], 29.0)
        self.assertIsNone(w.push([1, 59, 14.0]))
        self.assertEqual(w.late, 1)
        self.assertIsNone(w.push([1, 60, None]))
        with self.assertRaises(ValueError):
            fill(1, 60, [[2, 1, 1.0]])
        with self.assertRaises(ValueError):
            fill(1, 60, [[1, 60, 1.0]])

    def test_count_rejects_mixed_origins(self):
        w = Windows(True)
        for t in range(1, 61):
            self.assertIsNone(w.push([1, t, 1.0]))
        self.assertEqual(w.mixed, 1)

    def test_import(self):
        with TemporaryDirectory() as td:
            p = Path(td)
            with ZipFile(p / "data.zip", "w") as archive:
                for i in (1, 2, 5):
                    archive.writestr(
                        f"uk/house_{i}/mains.dat",
                        "".join(f"{n} {n + 1} 0 230\n" for n in range(1000) if n != 57),
                    )
            prepare_ukdale(p / "data.zip", p / "converted", 1)
            a = np.load(p / "converted/house_2.npy")
            self.assertEqual(len(a), 1000)
            self.assertTrue(np.isnan(a[57]))
            self.assertEqual(a[58], 59.0)

    def test_calibration_and_retraining(self):
        c = replace(self.c, devices=1, model="ridge", retrain=10)
        registry = []
        models = Models(c, self.traces, Registry(None, "test", registry.append))
        for end in range(60, 601, 60):
            saved = models.infer(
                1, end, self.traces.array(1)[TRAIN + end - H : TRAIN + end]
            )
            self.assertEqual(len(saved[1]), 60)
        self.assertEqual(len(registry), 2)
        self.assertGreater(saved[3], 0)
        self.assertNotEqual(registry[0]["model_id"], registry[1]["model_id"])

    def test_holdout_windows(self):
        a, b, c = split(3600, "repo")
        self.assertEqual((a, b, c), (600, 1260, 3600))
        data = np.arange(3600, dtype=float)
        data[b - 1] = np.nan
        data[b + 1] = np.nan
        ends, x, y = next(batches(data, b, c))
        self.assertEqual(len(ends), 39)
        self.assertLess(x[0].max(), b)
        self.assertTrue(np.isnan(y[0, 1]))
        self.assertEqual(y[0, 0], b)
        self.assertEqual(Predict("mean")(x, None).shape, (39, 60))
        self.assertEqual(Predict("persistence")(x, None)[0, 1], x[0, -1])


class Statistics(unittest.TestCase):
    def test_coverage_and_deadlines(self):
        r = dict(lag_ms=6300, commit_ms=7300, pred=[1] * 60, observed=57)
        truth = {(1, 60): {"truth": [1] * 60}, (2, 60): {"truth": [2] * 60}}
        z = score(truth, truth, {(1, 60): r}, True, 7000)
        self.assertEqual(z["coverage_pct"], 50)
        self.assertEqual(z["coverage_at_stop_pct"], 0)
        self.assertEqual(z["future_pct"], 45)
        self.assertEqual(z["future_n_targets"], 54)
        self.assertEqual(z["mae"], 0)
        z = score(truth, truth, {(1, 60): dict(r, lag_ms=1000)}, True, 9000)
        self.assertEqual(z["future_n_targets"], 59)
        self.assertIsNone(score(truth, truth, {}, False, 9000)["lag_p99_ms"])

    def test_pairing_first_commit(self):
        with TemporaryDirectory() as td:
            ps = [Path(td) / name for name in ("A1", "B")]
            for i, path in enumerate(ps):
                path.mkdir()
                write_json(path / "summary.json", dict(speed=1))
                (path / "plan.jsonl").write_text(
                    json.dumps(dict(device=1, end_s=60, truth=[1] * 60))
                )
                r = dict(
                    device=1,
                    end_s=60,
                    pred=[i + 1] * 60,
                    observed=60,
                    warmup=False,
                    input_id="a",
                    model_id="c",
                    lag_ms=i * 1000,
                    commit_ms=4000 + i * 1000,
                )
                data = [dict(r, commit_ms=6000), r, dict(r, device=3)]
                (path / "windows.jsonl").write_text(
                    "".join(json.dumps(obj) + "\n" for obj in data)
                )
            first, n, e = first_commits(ps[0], {(1, 60)})
            self.assertEqual((first[(1, 60)]["commit_ms"], n, e), (4000, 1, 1))
            report = list(paired(ps))
            self.assertEqual(report[0]["common_future_n"], 59)
            self.assertEqual(report[0]["unequal_output_windows"], 1)
            self.assertEqual(report[1]["mae"], 1.0)

    def test_stats_integration(self):
        stats = json.dumps(
            dict(
                Name="varis-journal-worker-1",
                NetIO="1kB / 2MiB",
                CPUPerc="150%",
                MemUsage="1.5GiB / 10GiB",
            )
        )
        with TemporaryDirectory() as td:
            folder = Path(td)
            rows = (
                parse_stats(stats, 2000)
                + parse_stats(stats, 4000)
                + parse_stats(stats, 7000)
            )
            self.assertEqual(rows[0]["service"], "worker")
            self.assertEqual(rows[0]["net_tx_bytes"], 2097152)
            table(folder / "resources.csv", rows)
            write_json(folder / "clock.json", dict(measure_ms=1000, stop_ms=5000))
            write_json(folder / "counters.json", dict(measure_samples=2000))
            r = resource_report(folder)
            self.assertEqual(r["cpu_core_s_per_1k"], 3.0)
            self.assertEqual(r["stats_samples"], 2)
            self.assertEqual(r["memory_mib_peak"], 1536.0)

    def test_paired_daily_bootstrap(self):
        days = {}
        for m in ("persistence", "ridge", "lstm", "mean"):
            days[m] = {}
            for day in range(6):
                days[m][day] = Errors()
                days[m][day].add(10.0, 10.0 if m == "ridge" else 8.0)
        d = next(x for x in deltas(days, 12) if x["model"] == "ridge")
        self.assertEqual((d["delta_mae"], d["ci025"], d["ci975"]), (-2.0, -2.0, -2.0))


if __name__ == "__main__":
    unittest.main()
