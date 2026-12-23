import csv
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from hourly import build, dataset, utc
from hourly_score import evaluate


def reading(slot, wh=None, dev="meter", offset=0):
    t = 1700000000 + slot * 900 + offset
    return (dev, utc(t), utc(t + 900), float(slot) if wh is None else wh)


def with_id(rows):
    return [(i, *r) for i, r in enumerate(rows, 1)]


class Hourly(unittest.TestCase):
    def make(self, rows, priority=None):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        dataset(db, with_id(rows), priority, {})
        return db

    def test_completed_at_start_and_no_stored_model_field(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "source.db"
            with closing(sqlite3.connect(src)) as db:
                # The input table does not even need a model-output column.
                db.execute(
                    "CREATE TABLE Shelly_metrics(device TEXT,start_time TEXT,next_time TEXT,current_consumption REAL)"
                )
                db.executemany(
                    "INSERT INTO Shelly_metrics VALUES(?,?,?,?)",
                    [reading(i) for i in range(120)],
                )
                db.commit()
            original = src.read_bytes()
            out = Path(tmp) / "data"
            build(src, out, score=False)
            self.assertEqual(original, src.read_bytes())
            with (out / "Shelly_next_hour.csv").open(newline="") as f:
                row = next(csv.DictReader(f))
            self.assertEqual(row["origin_utc"], reading(3)[1])
            self.assertEqual(row["target_end_utc"], reading(7)[1])
            self.assertEqual(float(row["lag_01_wh"]), 3.0)
            self.assertEqual(float(row["last_hour_wh"]), 6.0)
            self.assertEqual(float(row["q1_wh"]), 4.0)
            self.assertEqual(float(row["next_hour_wh"]), 22.0)
            self.assertNotIn("forecast", row)
            with self.assertRaises(FileExistsError):
                build(src, out, score=False)

    def test_equal_and_conflicting_repeats(self):
        rows = [reading(i) for i in range(90)]
        rows.insert(3, reading(2))
        rows.insert(10, reading(8, wh=1000))
        db = self.make(rows)
        self.assertEqual(
            dict(db.execute("SELECT status,n FROM quality")),
            {"repeat": 1, "conflict": 2, "ok": 89},
        )
        self.assertEqual(db.execute("SELECT count(*) FROM intervals").fetchone()[0], 89)
        self.assertFalse(
            db.execute(
                "SELECT * FROM examples WHERE origin_utc<? AND target_end_utc>=?",
                [reading(8)[1]] * 2,
            ).fetchall()
        )

    def test_alias_overlap_priority_gap_and_reversal(self):
        a = [reading(i) for i in range(25) if i != 10]
        b = [
            reading(i, wh=42 if i == 7 else i, dev="backup", offset=1)
            for i in range(25)
        ]
        with self.assertRaises(ValueError):
            self.make(a + b)
        with self.assertRaises(ValueError):
            self.make(a + b, ["meter"])
        db = self.make(a + b, ["meter", "backup"])
        self.assertEqual(db.execute("SELECT count(*) FROM intervals").fetchone()[0], 24)
        self.assertEqual(
            db.execute(
                "SELECT current_consumption FROM intervals WHERE selection='observed_gap'"
            ).fetchall(),
            [(10.0,)],
        )
        self.assertEqual(
            db.execute(
                "SELECT count(*) FROM measurements WHERE selection='cross_conflict'"
            ).fetchone()[0],
            2,
        )
        with self.assertRaises(ValueError):
            self.make([reading(1), reading(0)])

    def test_lags_partitions_and_scores(self):
        db = self.make([reading(i) for i in range(900)])
        self.assertEqual(
            db.execute(
                "SELECT lag_96_wh,lag_01_wh,q1_wh,q4_wh FROM examples_24h ORDER BY origin_utc LIMIT 1"
            ).fetchone(),
            (0, 95, 96, 99),
        )
        bounds = db.execute(
            "SELECT split,min(origin_utc),max(target_end_utc) FROM examples GROUP BY split ORDER BY min(origin_utc)"
        ).fetchall()
        self.assertEqual([x[0] for x in bounds], ["train", "validation", "test"])
        self.assertEqual(bounds[0][2], bounds[1][1])
        self.assertEqual(bounds[1][2], bounds[2][1])
        self.assertEqual(
            db.execute("SELECT targets_crossing_split FROM overview").fetchone()[0], 6
        )
        evaluate(db)
        self.assertEqual(
            db.execute("SELECT sum(selected_on_validation) FROM scores").fetchone()[0],
            2,
        )
        self.assertEqual(
            db.execute(
                "SELECT test_mae_wh,nonoverlap_mae_wh FROM scores WHERE model='repeat_hour' AND cohort='all'"
            ).fetchone(),
            (16, 16),
        )

    def test_gap_tolerance_and_invalid_readings(self):
        db = self.make(
            [
                reading(i, wh=-2 if i == 2 else i, offset=0 if i < 9 else 3)
                for i in range(28)
            ]
        )
        self.assertEqual(db.execute("SELECT segments FROM overview").fetchone()[0], 3)
        self.assertEqual(
            db.execute("SELECT min(lag_04_wh) FROM examples").fetchone()[0], 9
        )
