#!/usr/bin/env python3
# Copyright 2026 RustFS Team
# SPDX-License-Identifier: Apache-2.0
"""Compare eligible placements offline. A recommendation never authorizes spending."""

import argparse
from decimal import Decimal, localcontext
import json
import re
import sys


def amount(text):
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", text):
        raise argparse.ArgumentTypeError("Expected a nonnegative decimal in the budget currency")
    return Decimal(text)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--remaining-seconds", type=int, required=True)
    parser.add_argument("--local-seconds", type=int, help="Omit unless local execution satisfies this task")
    parser.add_argument("--cloud-seconds", type=int, help="End to end, including verified teardown")
    parser.add_argument("--budget", type=amount)
    parser.add_argument("--spent", type=amount)
    parser.add_argument("--committed", type=amount, help="Outstanding costs across all active workers")
    parser.add_argument("--stage-ceiling", type=amount, action="append", help="Repeat for each new parallel batch")
    parser.add_argument("--cleanup-reserve", type=amount)
    args = parser.parse_args()
    if any(t is not None and t <= 0 for t in (args.remaining_seconds, args.local_seconds, args.cloud_seconds)):
        parser.error("Use positive whole seconds")

    if args.local_seconds is not None and args.local_seconds <= args.remaining_seconds:
        print(json.dumps({"route": "local"}))
        return 0

    costs = [args.spent, args.committed, args.cleanup_reserve]
    if args.cloud_seconds is None or args.budget is None or None in costs or not args.stage_ceiling:
        print(json.dumps({"route": "quote-only", "reason": "incomplete cloud estimate"}))
        return 1
    if args.cloud_seconds > args.remaining_seconds:
        print(json.dumps({"route": "quote-only", "reason": "insufficient time including cleanup"}))
        return 1

    costs.extend(args.stage_ceiling)
    with localcontext() as ctx:
        # Keep small charges exact even when the budget has many integer digits.
        ctx.prec = sum(len(format(v, "f")) for v in [args.budget, *costs])
        headroom = args.budget - sum(costs)
    route = "cloud-preflight" if headroom >= 0 else "quote-only"
    print(json.dumps({"route": route, "headroom": format(headroom, "f")}))
    return int(headroom < 0)


if __name__ == "__main__":
    sys.exit(main())
