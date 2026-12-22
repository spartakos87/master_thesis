import gzip
import sqlite3
import tempfile
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from meter_import import export
from meter_lab import (
    Point,
    analyze,
    examples,
    exposition,
    forecast,
    load_data,
    partition,
    replay,
    resource_summary,
    schedule_recovery,
    select_model,
)
from meter_mqtt import bursts, commit, schema
from run import parse


def synthetic(n=500):
    return [Point(i, 900 * i, 900, 20.0 + i % 9, i + 4.0) for i in range(n)]


class MeterImport(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = self.root / "source.db"
        self.dest = self.root / "export"
        with closing(sqlite3.connect(self.source)) as db:
            db.executescript("""
            CREATE TABLE Shelly_metrics(start_time text,next_time text,device text,forecast real,current_consumption real);
            CREATE TABLE device_metrics(time text,device text,cpu_usage real,ram_usage real,temperature real,script_name text);
            """)
            for r in synthetic():
                start = datetime(2021, 1, 1, tzinfo=timezone.utc) + timedelta(
                    seconds=r.stamp
                )
                for name in ("unit", "unit2", "UNIT"):
                    db.execute(
                        "INSERT INTO Shelly_metrics VALUES(?,?,?,?,?)",
                        (
                            str(start),
                            str(start + timedelta(minutes=15)),
                            name,
                            None if r.seq == 8 else -5.0,
                            r.wh if name == "unit" else 9876543,
                        ),
                    )
                    db.execute(
                        "INSERT INTO device_metrics VALUES(?,?,?,?,?,?)",
                        (
                            str(start),
                            name,
                            12 if name == "unit" else 54321,
                            None,
                            37.0,
                            "hidden-script",
                        ),
                    )
            db.commit()

    def test_exact_device_only(self):
        original = self.source.read_bytes()
        meta = export(self.source, "unit", self.dest, raw=True)
        self.assertEqual(self.source.read_bytes(), original)
        data, info = load_data(self.dest)
        self.assertEqual(info, meta)
        self.assertEqual(len(data), 500)
        self.assertEqual(data[0].stamp, 0)
        self.assertEqual(data[0].wh, 20.0)
        self.assertEqual(data[1].wh, 21.0)
        self.assertIsNone(data[8].logged)
        self.assertEqual(meta["energy"]["negative_forecasts"], 499)
        summary = resource_summary(self.dest, meta)
        self.assertEqual(summary[0]["samples"], 500)
        self.assertEqual(summary[0]["cpu_max"], 12.0)
        self.assertIsNone(summary[0]["ram_mean"])
        for f in self.dest.iterdir():
            content = (
                gzip.decompress(f.read_bytes()) if f.suffix == ".gz" else f.read_bytes()
            )
            for word in (b"2021-", b"hidden-script", b"unit2", b"9876543", b"54321"):
                self.assertNotIn(word, content)
        with self.assertRaises(ValueError):
            export(self.source, "unit", self.dest)

    def test_bad_selectors(self):
        for name in ("", "unit' OR 1=1 --"):
            with self.assertRaises(ValueError):
                export(self.source, name, self.dest)
            self.assertFalse(self.dest.exists())

    def test_incomplete_copy(self):
        data = self.source.read_bytes()
        self.source.write_bytes(data[:-1])
        with self.assertRaises(ValueError):
            export(self.source, "unit", self.dest, recover=True)
        self.assertEqual(self.source.read_bytes(), data[:-1])
        self.assertFalse(self.dest.exists())

    def test_stale_size_fails_closed(self):
        data = bytearray(self.source.read_bytes())
        count = int.from_bytes(data[28:32], "big")
        data[28:32] = (count - 1).to_bytes(4, "big")
        self.source.write_bytes(data)
        with self.assertRaisesRegex(ValueError, "Stale"):
            export(self.source, "unit", self.dest)
        self.assertEqual(self.source.read_bytes(), data)

    def test_campaign_exposition_and_hash(self):
        export(self.source, "unit", self.dest)
        report, scores, paired, cases = analyze(self.dest, self.root / "out")
        self.assertEqual(len(cases), 108)
        self.assertTrue(all(r["model"] != "logged" for r in scores))
        self.assertEqual(len(paired), 2)
        text = exposition(report, scores, cases)
        self.assertIn("meter15_sim_recovery_p95_seconds", text)
        self.assertNotIn("meter15_mqtt_", text)
        self.assertNotIn("hidden-script", text)
        (self.dest / "intervals.csv").write_text("replaced")
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            load_data(self.dest)


class MeterAnalysis(unittest.TestCase):
    def test_no_leakage(self):
        data = synthetic()
        groups, a, b = partition(data)
        sample = groups["test"][0]
        self.assertEqual(sample.target, b)
        self.assertEqual(sample.inputs, tuple(r.wh for r in data[b - 4 : b]))
        model = select_model(groups)
        data[b] = replace(data[b], wh=99999.0)
        updated, _, _ = partition(data)
        self.assertEqual(model, select_model(updated))
        original = next(forecast(data, groups["test"], model, "unknown"))
        changed = next(forecast(data, updated["test"], model, "unknown"))
        self.assertEqual(original["ridge4"], changed["ridge4"])
        self.assertNotEqual(original["actual_wh"], changed["actual_wh"])

    def test_logged_alignment_is_explicit(self):
        data = synthetic()
        groups, _, _ = partition(data)
        m = select_model(groups)
        for alignment, shift in (("same", 0), ("next", 1), ("unknown", None)):
            row = next(forecast(data, groups["test"], m, alignment))
            if shift is None:
                self.assertNotIn("logged", row)
            else:
                self.assertEqual(row["logged"], data[row["target_seq"] - shift].logged)

    def test_gaps_duplicates_and_invalid_durations(self):
        data = synthetic(40)
        data[6] = replace(data[6], stamp=data[5].stamp)
        data[15] = replace(data[15], duration=899)
        data[25] = replace(data[25], stamp=data[25].stamp + 100)
        data[31] = replace(data[31], wh=0.0)
        ids = {e.target for e in examples(data)}
        self.assertFalse(
            ids.intersection(
                {5, 6, 7, 8, 9, 10, 15, 16, 17, 18, 19, 25, 26, 27, 28, 29}
            )
        )
        self.assertTrue({4, 11, 20, 30, 31}.issubset(ids))

    def test_recovery(self):
        data = synthetic(1000)
        groups, _, _ = partition(data)
        rows = list(forecast(data, groups["test"], select_model(groups), "unknown"))
        self.assertEqual(len(list(bursts(groups["test"]))), 2)
        fifo = replay(rows, "fifo", 16, 1000, 5000)
        latest = replay(rows, "latest_only", 16, 1000, 5000)
        dual = replay(rows, "deadline_first", 16, 1000, 5000)
        self.assertEqual(fifo["post_recovery_hits"], 0)
        self.assertEqual(dual["post_recovery_hits"], 2)
        self.assertEqual(latest["lost_from_archive"], 32)
        self.assertEqual(dual["lost_from_archive"], 0)
        self.assertEqual(dual["backfilled"], 32)
        self.assertEqual(
            dual["decisions"], dual["fresh_by_deadline"] + dual["fallbacks"]
        )
        self.assertEqual(schedule_recovery([1, 2], "deadline_first", 100, 200), [1, 2])
        self.assertEqual(schedule_recovery([1, 2], "deadline_first", 100, 199), [2, 1])
        self.assertEqual(schedule_recovery([1, 2], "fresh_first", 100, 500), [2, 1])
        with self.assertRaises(ValueError):
            replay(rows, "fifo", 16, 900000, 5)

    def test_idempotent_archive(self):
        with closing(sqlite3.connect(":memory:")) as db:
            schema(db)
            model = dict(weights=[0.0, 0.0, 0.0, 1.0], intercept=0.0)
            item = dict(run="Q", origin=9, kind="live", inputs=[1.0, 2.0, 3.0, 4.0])
            self.assertEqual(commit(db, item, model), (False, 4.0))
            self.assertEqual(commit(db, item, model), (True, 4.0))
            self.assertEqual(
                commit(db, dict(item, origin=8, kind="history"), model), (False, None)
            )
            with self.assertRaises(ValueError):
                commit(db, dict(item, inputs=[0.0, 0.0, 0.0, 0.0]), model)
            self.assertEqual(
                db.execute("select count(*),count(pred) from ledger").fetchone(), (2, 1)
            )

    def test_cli_separation(self):
        cfg = parse(["shelly", "--mqtt", "compose", "--deadline-ms", "5000"])
        self.assertEqual((cfg.deadline_ms, cfg.logged_target), (5000, "unknown"))
        self.assertEqual(parse(["smoke"]).dataset, "repo")


class BalanceChecks(unittest.TestCase):
    def records(self, values):
        return [
            dict(zip(("epoch", "slot", "total_wh", "interval_wh"), v)) for v in values
        ]

    def test_rollover_and_gaps(self):
        from meter_balance import balance

        rows = self.records(
            [
                (0, 0, "100", ""),
                (0, 1, "", "5"),
                (0, 3, "119", "3"),
                (0, 7, "170", "1"),
                (0, 8, "1", "2"),
                (1, 9, "2", ""),
                (1, 10, "3", "1"),
            ]
        )
        out = list(balance(rows + rows[::-1]))
        self.assertEqual(
            [x["status"] for x in out],
            ["single_gap", "unallocated_gap", "counter_decreased", "balanced"],
        )
        self.assertEqual(out[0]["unallocated_wh"], 11)
        self.assertEqual(out[1]["unallocated_wh"], 50)
        self.assertIsNone(out[2]["delta_wh"])
        self.assertEqual(out[3]["observed_wh"], 1)

    def test_contradictions(self):
        from meter_balance import balance

        rows = self.records([(0, 0, "100", ""), (0, 1, "110", "400")])
        self.assertEqual(next(balance(rows))["status"], "inconsistent")
        with self.assertRaises(ValueError):
            list(balance(rows + self.records([(0, 1, "105", "400")])))

    def test_separate_epochs(self):
        from meter_balance import balance

        self.assertEqual(
            list(balance(self.records([(0, 0, "100", ""), (1, 1, "3", "")]))), []
        )
