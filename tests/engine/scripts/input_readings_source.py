#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = ["pytrilogy"]
#
# # Resolved from this checkout so the fixture exercises the current contract.
# [tool.uv.sources]
# pytrilogy = { path = "../../../", editable = true }
# ///
"""Fixture taking one input argument (``file `x.py`(threshold)``) and
returning fixed readings, in an order a pushed-down limit would truncate."""

from trilogy.io import run


def readings(args: tuple[str, ...]) -> list[dict]:
    return [{"reading": 5}, {"reading": 20}]


if __name__ == "__main__":
    raise SystemExit(run(readings))
