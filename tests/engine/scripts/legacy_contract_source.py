#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = ["pytrilogy"]
#
# # Resolved from this checkout so the fixture exercises the current contract.
# [tool.uv.sources]
# pytrilogy = { path = "../../../", editable = true }
# ///
"""A source built against contract 1: it knows only that contract's flags.

argparse refuses anything newer (``--filter-b64``, ``--arg-b64``) with exit 2,
which is how every source predating a flag answers it. Each invocation is
appended to ``$TRILOGY_TEST_INVOCATION_LOG`` when set, so a test can count runs.
"""

import argparse
import os
import sys

from trilogy.io.adapters import to_reader
from trilogy.io.contract import apply, request_from_strings
from trilogy.io.sinks import Format, write

STATES = ["CA", "NY", "TX", "WA"]
LABELS = ["north side", "south side"]

if __name__ == "__main__":
    log = os.environ.get("TRILOGY_TEST_INVOCATION_LOG")
    if log:
        with open(log, "a", encoding="utf-8") as f:
            f.write(" ".join(sys.argv[1:]) + "\n")
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int)
    parser.add_argument("--columns")
    parser.add_argument("--filter", action="append", default=[], dest="filters")
    parser.add_argument("--order-by", dest="order_by")
    parser.add_argument("--since")
    parser.add_argument("--partition", action="append", default=[])
    parser.add_argument("--format", dest="fmt", default="arrow")
    parser.add_argument("--output")
    parsed = parser.parse_args()
    request = request_from_strings(
        limit=parsed.limit,
        columns=parsed.columns,
        filters=parsed.filters,
        order_by=parsed.order_by,
    )
    rows = [
        {"id": i, "state": STATES[i % 4], "label": LABELS[i % 2]} for i in range(40)
    ]
    write(apply(to_reader(rows), request, ()), Format(parsed.fmt), parsed.output)
