import io
import json
import os
import unittest
from contextlib import closing, redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import numpy as np

from collect_1hz import TOPIC, decode, ingest, recorder, series
from run import input_hash
from simulate_meters import (
    DEFAULT_START,
    Audit,
    Packetizer,
    encode,
    export,
    identities,
    parse,
    signal,
    simulate,
)
from spec import Case
from traces import Traces, load


def args(line=""):
    return parse(line.split())


class Fleet(unittest.TestCase):
    def test_paired_77(self):
        opts = args("--three-phase 20")
        names = dict(identities(opts))
        self.assertEqual(len(names), 77)
        self.assertEqual(list(names.values()).count("em:0.total_act_power"), 20)
        self.assertEqual(names["sim0077"], "em1:0.act_power")
        rows = {r["mode"]: r for r in simulate(opts)}
        self.assertEqual(len({r["stream_sha256"] for r in rows.values()}), 1)
        self.assertEqual({r["valid"] for r in rows.values()}, {46200})
        self.assertEqual(rows["raw"]["packets"], 46200)
        self.assertEqual(rows["batch"]["packets"], 77)
        self.assertEqual(rows["micro"]["packets"], 770)
        self.assertTrue(770 < rows["hybrid"]["packets"] < 46200)
        self.assertEqual(rows["hybrid"]["jump_wait_p95_s"], 0)
        self.assertGreater(rows["micro"]["jump_wait_p95_s"], 0)
        self.assertEqual(rows["batch"]["sample_wait_p95_s"], 570)

    def test_same_input_across_runs_and_loss_mask(self):
        plain = args("--meters 2")
        a = list(signal(plain, 1))
        self.assertEqual(a, list(signal(plain, 1)))
        self.assertNotEqual(a, list(signal(plain, 2)))
        self.assertNotEqual(a, list(signal(args("--seed 1"), 1)))
        opts = args("--meters 2 --missing .25 --minutes 20 --chunk-s 37")
        b = list(signal(opts, 1))
        self.assertTrue(any(x is None for x in b))
        self.assertTrue(all(x is None or x == y for x, y in zip(b, a)))
        rows = simulate(opts)
        self.assertEqual(len({r["stream_sha256"] for r in rows}), 1)
        self.assertTrue(all(r["missing"] + r["valid"] == 2 * 1200 for r in rows))
        for row in rows:
            opts.mode = row["mode"]
            self.assertEqual(simulate(opts), [row])

    def test_causal_flush_and_optional_burst(self):
        trigger = Packetizer("hybrid", 60, 0)
        self.assertIsNone(trigger.step(0, 100, False))
        self.assertEqual(trigger.step(1, 600, True), (0, 1, [100, 600], [1]))
        self.assertIsNone(trigger.step(2, 610, False))
        burst = Packetizer("hybrid", 60, 2)
        emits = [burst.step(t, t, t in {598, 599}) for t in range(597, 603)]
        self.assertEqual(
            emits,
            [
                None,
                (597, 598, [597, 598], [598]),
                (599, 599, [599], [599]),
                (600, 600, [600], []),
                (601, 601, [601], []),
                None,
            ],
        )
        self.assertEqual(burst.values, [602])

    def test_clock_boundaries_and_gaps(self):
        p = Packetizer("micro", 60, 0)
        self.assertIsNone(p.step(598, 10, False))
        self.assertEqual(p.step(599, None, False), (598, 599, [10, None], []))
        self.assertIsNone(p.step(600, 0, False))
        opts = args("--meters 1 --missing 1")
        for r in simulate(opts):
            self.assertEqual(r["missing"], 600)
            self.assertEqual(r["jumps"], 0)
            self.assertIsNone(r["jump_wait_p95_s"])
            self.assertIsNone(r["sample_wait_p95_s"])

    def test_audit_rejects_repeated_missing_and_misaligned_samples(self):
        audit = Audit(args("--meters 1"))
        audit.add("sim0001", DEFAULT_START, [0])
        for offset in (0, 2):
            with self.assertRaises(ValueError):
                audit.add("sim0001", DEFAULT_START + offset, [42])
        with self.assertRaises(ValueError):
            audit.finish()
        with self.assertRaisesRegex(ValueError, "crosses"):
            decode(
                "sim0001",
                TOPIC + "sim0001/hybrid",
                encode(
                    "sim0001", "em1:0.act_power", "hybrid", DEFAULT_START + 599, [1, 2]
                ),
            )

    def test_collector_variable_batches(self):
        meter = "sim0001"
        with (
            TemporaryDirectory() as tmp,
            closing(recorder(Path(tmp) / "test.db")) as db,
        ):

            def packet(t, values):
                body = encode(
                    meter, "em1:0.act_power", "hybrid", DEFAULT_START + t, values
                )
                ingest(db, meter, TOPIC + meter + "/hybrid", body, 100)

            packet(4, [8.0, 0.0, None])
            packet(0, [10, -10])
            packet(4, [8.0, 0.0, None])
            info, values = series(db, "hybrid")
            self.assertEqual(info["duplicates"], 1)
            np.testing.assert_equal(values, [10, -10, np.nan, np.nan, 8, 0, np.nan])
            packet(1, [-10])
            with self.assertRaisesRegex(ValueError, "Overlapping"):
                series(db, "hybrid")

    def test_export_is_the_same_signal_used_by_replay(self):
        opts = args("--mode export --meters 2 --three-phase 1 --missing .01")
        with (
            TemporaryDirectory() as tmp,
            patch.dict(os.environ, VARIS_DATA=str(Path(tmp) / "data")),
            patch("run.BASE", Path(tmp)),
        ):
            dest = Path(tmp) / "data/simulated"
            with self.assertRaisesRegex(ValueError, "export"):
                input_hash("simulated")
            with redirect_stdout(io.StringIO()):
                export(opts, dest)
            with self.assertRaises(FileExistsError):
                export(opts, dest)
            before = input_hash("simulated")
            traces = Traces(Case("scale", "A1", devices=2, dataset="simulated"))
            for d in (1, 2):
                np.testing.assert_equal(
                    traces.array(d), np.array(list(signal(opts, d)), dtype=float)
                )
            self.assertEqual(len(set(x["sha256"] for x in traces.meta)), 2)
            with self.assertRaisesRegex(ValueError, "distinct"):
                Traces(Case("scale", "B", devices=3, dataset="simulated"))
            with self.assertRaisesRegex(ValueError, "Collect"):
                Traces(Case("scale", "B", minutes=50, dataset="simulated"))
            meta = json.loads((dest / "manifest.json").read_text())
            (dest / meta["files"][0]["file"]).write_bytes(b"corrupt")
            self.assertNotEqual(before, input_hash("simulated"))
            with self.assertRaisesRegex(ValueError, "Check synthetic"):
                load("simulated")

    def test_validate(self):
        for bad in (
            "--meters 0",
            "--minutes 1",
            "--chunk-s 0",
            "--jump-w nan",
            "--prefix m",
            "--mode export --host localhost",
            "--three-phase 78",
            "--speed 2",
            "--verify",
            "--host localhost --clients 78",
            "--burst-s -1",
            "--missing 1.5",
        ):
            with (
                self.subTest(bad=bad),
                redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                args(bad)
