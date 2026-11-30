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

from trilogy.io import run


def cities(args: tuple[str, ...]) -> list[dict]:
    return [{"city": args[0]}]


if __name__ == "__main__":
    raise SystemExit(run({"cities": cities}))
