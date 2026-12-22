import io
import json
import os
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import numpy as np

from collect_1hz import TOPIC, compare, export, ingest, recorder, series
from run import input_hash, parse
from spec import Case
from traces import Traces, load

T0 = 1800000000
SOURCE = "em1:0.act_power"


class Shelly1Hz(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = recorder(self.root / "meter.sqlite3")
        self.addCleanup(self.db.close)

    def send(self, offset, p, kind="raw", **fields):
        record = dict(
            v=1,
            mode=kind,
            meter="m01",
            src=SOURCE,
            t0_s=T0 + offset,
            dt_s=1,
            window_s=600,
            p_w=p,
        )
        record.update(fields)
        return ingest(
            self.db, "m01", TOPIC + "m01/" + kind, json.dumps(record).encode(), 987
        )

    def test_validate_stream(self):
        for fields in (
            {"src": "em1:0.aprt_power"},
            {"src": "switch:0.aenergy.total"},
            {"meter": "other"},
            {"v": 2},
            {"t0_s": 0},
            {"dt_s": 2},
            {"mode": "batch"},
        ):
            with self.assertRaises(ValueError):
                self.send(0, [42], **fields)
        for values in ([], ["1"], [True], [float("inf")], [float("nan")], [0, 1]):
            with self.assertRaises(ValueError):
                self.send(0, values)
        with self.assertRaises(ValueError):
            self.send(1, [2] * 600, "batch")
        with self.assertRaises(ValueError):
            self.send(0, [2] * 599, "batch")
        self.send(0, [1])
        with self.assertRaisesRegex(ValueError, "Different source"):
            self.send(1, [10], src="em1:1.act_power")
        self.assertIsNone(series(self.db, "batch"))

    def test_no_interpolation_and_retransmission(self):
        self.send(3, [-4.5])
        self.send(0, [0])
        self.send(3, [-4.5])
        self.send(2, [None])
        info, arr = series(self.db, "raw")
        np.testing.assert_equal(arr, [0, np.nan, np.nan, -4.5])
        self.assertEqual(info["duplicates"], 1)
        self.assertEqual(info["missing"], 2)
        self.send(3, [7.8])
        info, arr = series(self.db, "raw")
        self.assertEqual(info["conflicts"], 1)
        self.assertTrue(np.isnan(arr[3]))
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            export(self.db, self.root, "raw", "m01", SOURCE)

    def test_partial_and_missing_batch(self):
        self.send(0, [None] * 598 + [3, 4], "batch")
        self.send(1200, [30] * 600, "batch")
        self.send(598, [3])
        self.send(599, [10])
        self.send(611, [0])
        stats = compare(series(self.db, "raw"), series(self.db, "batch"))
        self.assertEqual(
            stats,
            dict(
                batch_windows=3,
                full_equal_windows=0,
                matched_watts=1,
                different_watts=1,
                raw_only=1,
                batch_only=600,
                missing_both=1197,
            ),
        )

    def test_paired_window(self):
        self.send(0, list(range(600)), "batch")
        self.send(-1, [-4])
        for i in range(600):
            self.send(i, [i])
        self.send(600, [123])
        pair = compare(series(self.db, "raw"), series(self.db, "batch"))
        self.assertEqual(pair["full_equal_windows"], 1)
        self.assertEqual(pair["matched_watts"], 600)
        self.assertEqual(pair["raw_only"], 0)

    def test_export_and_replay(self):
        dest = self.root / "data" / "shelly1hz"
        self.send(0, [None] + [2] * 599, "batch")
        self.send(600, [100] * 600, "batch")
        with self.assertRaisesRegex(ValueError, "20 minutes"):
            export(self.db, dest, "batch", "m01", SOURCE)
        self.send(1200, [-200] * 598 + [None, 0], "batch")
        with redirect_stdout(io.StringIO()):
            meta = export(self.db, dest, "batch", "m01", SOURCE)
        self.assertEqual(meta["start_unix"], T0 + 600)
        self.assertEqual(meta["seconds"], 1200)
        self.assertEqual(meta["missing"], 1)
        with self.assertRaisesRegex(ValueError, "Archive"):
            export(self.db, dest, "batch", "m01", SOURCE)
        dataset = parse(["baseline", "--dataset", "shelly1hz"]).dataset
        with (
            patch.dict(os.environ, VARIS_DATA=str(dest.parent)),
            patch("run.BASE", self.root),
        ):
            self.assertEqual(len(input_hash(dataset)), 64)
            traces = Traces(Case("baseline", "B", dataset=dataset, minutes=9, warmup=0))
            np.testing.assert_equal(traces.initial(1), [100] * 600)
            self.assertEqual(traces.at(1, 0), -200)
            self.assertIsNone(traces.at(1, 598))
            self.assertEqual(traces.at(1, 599), 0)
            with self.assertRaisesRegex(ValueError, "Collect"):
                Traces(Case("baseline", "A1", dataset=dataset))
            with (dest / "power.npy").open("ab") as f:
                f.write(b"x")
            with self.assertRaisesRegex(ValueError, "hash"):
                load(dataset)
