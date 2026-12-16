#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Size equal data drives for the busiest set. No provider calls or inferred EC defaults."""

import argparse
from fractions import Fraction
import json
from math import ceil
import re


def quantity(value):
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
        raise argparse.ArgumentTypeError("Use a nonnegative decimal")
    return Fraction(value)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("layout", help="NxD[+NxD...] or K*NxD for independent sites")
    p.add_argument("--width", type=int, required=True, help="Verified drives per set")
    p.add_argument("--parity", type=int, required=True)
    p.add_argument("--peak-set-gib", type=quantity, required=True, help="Peak retained logical GiB on the busiest set")
    p.add_argument("--extra-gib", type=quantity, required=True, help="Per-drive filesystem, repair and temporary GiB")
    p.add_argument("--reserve-pct", type=quantity, required=True, help="Free space to keep, percent")
    p.add_argument("--min-gib", type=int, required=True, help="First provider size satisfying capacity and performance floors")
    p.add_argument("--step-gib", type=int, required=True, help="Increment from the provider minimum")
    a = p.parse_args()
    if not re.fullmatch(r"(?:[1-9][0-9]*\*)?[1-9][0-9]*x[1-9][0-9]*(?:\+[1-9][0-9]*x[1-9][0-9]*)*", a.layout):
        p.error("Expected a positive layout such as 4x4+8x8")
    copies, _, layout = a.layout.rpartition("*")
    if copies and "+" in layout:
        p.error("Size one multi-pool site at a time")
    copies = int(copies or 1)
    if not 1 <= a.width <= 16 or not 0 <= a.parity <= a.width // 2:
        p.error("Invalid set width or parity")
    if a.reserve_pct >= 100 or min(a.min_gib, a.step_gib) < 1:
        p.error("Check reserve and provider limits")
    nodes = drives = 0
    for pool in layout.split("+"):
        n, d = map(int, pool.split("x"))
        if n * d % a.width or (a.width == 1 and layout != "1x1"):
            p.error("All pools must accommodate the selected width. Single-drive nodes cannot form width-1 pools.")
        nodes += n
        drives += n * d

    need = (a.peak_set_gib / (a.width - a.parity) + a.extra_gib) * 100 / (100 - a.reserve_pct)
    increments = max(0, ceil((need - a.min_gib) / a.step_gib))
    size = a.min_gib + increments * a.step_gib
    print(json.dumps({"storage_nodes": nodes * copies, "data_drives": drives * copies,
                      "per_drive_gib": size, "raw_gib": size * drives * copies}))


if __name__ == "__main__":
    main()
