"""Audit *future* cumulative energy checkpoints for one channel, in Wh."""

import argparse
import csv
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

FIELDS = ["epoch", "slot", "total_wh", "interval_wh"]


def energy(text):
    if text is None or text == "":
        return None
    d = Decimal(text)
    if not d.is_finite() or d < 0:
        raise ValueError("Checkpoints and imported consumption must be nonnegative Wh")
    return d


def balance(rows, tolerance=Decimal("0.02")):
    """Compare cumulative readings at boundaries a,b with energy of slots (a,b].
    Leave multiple missing slots unresolved even when their sum is known.
    """
    if not tolerance.is_finite() or tolerance < 0:
        raise ValueError("Use a nonnegative tolerance")
    groups = defaultdict(dict)
    for row in rows:
        epoch, slot = int(row["epoch"]), int(row["slot"])
        if min(epoch, slot) < 0:
            raise ValueError("Nonnegative integer epoch and slot required")
        pair = (energy(row["total_wh"]), energy(row["interval_wh"]))
        prior = groups[epoch].get(slot, (None, None))
        if any(a is not None and b is not None and a != b for a, b in zip(prior, pair)):
            raise ValueError(f"Conflicting readings in epoch {epoch}, slot {slot}")
        groups[epoch][slot] = tuple(
            a if a is not None else b for a, b in zip(prior, pair)
        )
    for epoch, entries in sorted(groups.items()):
        start = base = None
        known = Decimal("0")
        count = 0
        for slot, (total, wh) in sorted(entries.items()):
            if start is not None and wh is not None:
                known += wh
                count += 1
            if total is None:
                continue
            if start is not None:
                missing = slot - start - count
                diff = total - base
                residual = diff - known
                if diff < 0:
                    status = "counter_decreased"
                elif residual < -tolerance or (
                    not missing and abs(residual) > tolerance
                ):
                    status = "inconsistent"
                elif missing:
                    status = "unallocated_gap" if missing > 1 else "single_gap"
                else:
                    status = "balanced"
                yield dict(
                    epoch=epoch,
                    from_slot=start,
                    to_slot=slot,
                    status=status,
                    missing_intervals=missing,
                    observed_wh=known,
                    delta_wh=diff if diff >= 0 else None,
                    unallocated_wh=max(Decimal(0), residual)
                    if status in ("single_gap", "unallocated_gap")
                    else None,
                )
            start, base = slot, total
            known, count = Decimal("0"), 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--tolerance-wh", type=Decimal, default=Decimal("0.02"))
    a = parser.parse_args()
    with a.source.open(newline="") as src:
        data = csv.DictReader(src)
        if data.fieldnames != FIELDS:
            raise ValueError("Expected " + ",".join(FIELDS))
        pairs = list(balance(data, a.tolerance_wh))
    if not pairs:
        raise ValueError("Need at least two cumulative readings in the same epoch")
    a.out.parent.mkdir(parents=True, exist_ok=True)
    with a.out.open("x", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=pairs[0])
        writer.writeheader()
        writer.writerows(pairs)


if __name__ == "__main__":
    main()
