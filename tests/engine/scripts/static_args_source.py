#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = ["pytrilogy"]
#
# # Resolved from this checkout so the fixture exercises the current contract.
# [tool.uv.sources]
# pytrilogy = { path = "../../../", editable = true }
# ///
"""Fixture echoing its static argument (``file `x.py` args ('a')``) as a column."""

import sys

from trilogy.io import run

if __name__ == "__main__":
    city, *rest = sys.argv[1:]

    def cities() -> list[dict]:
        return [{"city": city}]

    raise SystemExit(run({"cities": cities}, argv=rest))
