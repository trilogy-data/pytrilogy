"""Scoped-join queries the oracle sweep's `joins` generator does not build, run
on the working tree and on a base commit and compared. No oracle: it reports a
query the base answers and the tree does not, and one the tree answers with
more joins; other row differences are listed unjudged.

    python -m local_scripts.fuzzer.scoped_joins --base origin/main --queries 1500
"""

import argparse
import hashlib
import json
import random
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path
from typing import Any

from local_scripts.oracle_sweep import runner

KEYS = ["city", "tag", "tree_form", "species"]
MODELS = ("base", "summary")
AGGREGATES = ["min", "max", "sum", "count", "avg"]
Record = dict[str, Any]


def _columns(name: str, key: str) -> list[str]:
    v = "v" if name == "r" else "w"
    return [
        f"max(height) as {v}0",
        f"sum(height) as {v}0",
        f"count(tree_id) as {v}0",
        f"min(height) by * as {v}1",
        f"sum(height) by {key} as {v}1",
        f"species ? species in (species ? height between 3 and 7) as {v}2",
        f"{key} ? max(height) by * is not null as {v}2",
        f"count(tree_id) ? tree_form is null as {v}3",
    ]


def _side(name: str, key: str, rng: random.Random) -> tuple[str, list[str], list[str]]:
    """One joined rowset: its definition, its dimensions and its values."""
    other = rng.choice([k for k in KEYS if k != key])
    extra = rng.choice(["", "", other, "tree_id"])
    picked: dict[str, str] = {}
    for column in rng.sample(_columns(name, key), rng.randint(1, 3)):
        picked.setdefault(column.rsplit(" as ", 1)[1], column)
    values = sorted(picked)
    tail = rng.choice(
        [
            "",
            "",
            " where city = 'A'",
            " where height > 2",
            " where tag = 'x'",
            f" having {values[0]} is not null",
        ]
    )
    dims = [key, *([extra] if extra else [])]
    body = ", ".join([*dims, *picked.values()])
    form = rng.choice(["rowset {n} <- select {b}{t};", "with {n} as select {b}{t};"])
    return (
        form.format(n=name, b=body, t=tail),
        [f"{name}.{d}" for d in dims],
        [f"{name}.{v}" for v in values],
    )


def _by(columns: list[str], rng: random.Random) -> str:
    one, two = rng.choice(columns), rng.choice(columns)
    return rng.choice([f" by {one}", f" by {one}, {two}", " by *", ""])


def _aggregate(columns: list[str], rng: random.Random) -> str:
    return f"{rng.choice(AGGREGATES)}({rng.choice(columns)}){_by(columns, rng)}"


def _output(columns: list[str], rng: random.Random) -> str:
    a, b = rng.choice(columns), rng.choice(columns)
    agg = _aggregate(columns, rng)
    return rng.choice(
        [
            agg,
            _aggregate(columns, rng),
            f"rank {a} over {b} order by {agg} desc nulls last",
            f"rank {a} over {b} order by {rng.choice(columns)} asc nulls last",
            f"row_number {a} order by {agg} desc",
        ]
    )


def _atom(dims: list[str], values: list[str], rng: random.Random) -> str:
    columns = dims + values
    agg = _aggregate(columns, rng)
    return rng.choice(
        [
            f"{rng.choice(columns)} is null",
            f"{rng.choice(columns)} is not null",
            f"coalesce({rng.choice(values)}, 0) = 0",
            f"{agg} > 1",
            f"{agg} is null",
            f"{rng.choice(dims)} = 'A'",
            f"{rng.choice(values)} > 2",
            f"{rng.choice(dims)} is null",
            f"not ({agg} < 5)",
        ]
    )


def _where(dims: list[str], values: list[str], rng: random.Random) -> str:
    a, b = _atom(dims, values, rng), _atom(dims, values, rng)
    return rng.choice(
        ["", f" where {a}", f" where {b}", f" where {a} and {b}", f" where {a} or {b}"]
    )


def query(rng: random.Random) -> str:
    key = rng.choice(KEYS)
    r_def, r_dims, r_values = _side("r", key, rng)
    t_def, t_dims, t_values = _side("t", key, rng)
    dims, values = r_dims + t_dims, r_values + t_values
    columns = dims + values
    shown = rng.sample(columns, rng.randint(1, min(4, len(columns))))
    outputs = [f"{_output(columns, rng)} as p{i}" for i in range(rng.randint(0, 2))]
    left, right = rng.choice([("r", "t"), ("t", "r")])
    kind = rng.choice(["subset", "subset", "union", "equal"])
    select = ", ".join(shown + outputs)
    join = f"{kind} join {left}.{key} = {right}.{key}"
    return f"{r_def}\n{t_def}\nselect {select} {join}{_where(dims, values, rng)};"


def queries(seed: int, count: int) -> list[str]:
    rng = random.Random(seed)
    return [query(rng) for _ in range(count)]


def _run(text: str, model: str) -> Record:
    from tests.discovery.test_oracle_sweep_laws import executor, normalize

    try:
        ex = executor(model)
        sql = ex.generate_sql(text)[-1]
    except Exception as e:
        return {"status": "raise", "error": repr(e)[:160]}
    record: Record = {"joins": sql.count(" JOIN ")}
    try:
        rows = sorted(map(repr, normalize(ex.execute_raw_sql(sql).fetchall())))
    except Exception as e:
        return {**record, "status": "invalid", "error": repr(e)[:160]}
    digest = hashlib.sha1(repr(rows).encode()).hexdigest()[:10]
    return {**record, "status": "ok", "rows": digest}


def worker(root: str, source: Path, out: Path) -> None:
    """Every (query, model) of `source` on the `trilogy` under `root`."""
    runner._init_worker(root or None)
    texts: list[str] = json.loads(source.read_text())
    out.write_text(
        json.dumps([[_run(text, model) for model in MODELS] for text in texts])
    )


def _sweep(root: str, texts: list[str], jobs: int, scratch: Path) -> list[list[Record]]:
    """`texts` on one tree, in `jobs` processes: a process holds one `trilogy`."""
    tag = hashlib.sha1(root.encode()).hexdigest()[:8]
    chunks = [texts[i::jobs] for i in range(jobs)]
    running = []
    for i, chunk in enumerate(chunks):
        source, out = scratch / f"{tag}-{i}.in", scratch / f"{tag}-{i}.out"
        source.write_text(json.dumps(chunk))
        command = [
            sys.executable,
            "-m",
            __spec__.name,
            "--worker",
            root,
            str(source),
            str(out),
        ]
        running.append((subprocess.Popen(command, stderr=subprocess.DEVNULL), out))
    results: list[list[Record]] = [[] for _ in texts]
    for i, (process, out) in enumerate(running):
        if process.wait():
            raise RuntimeError(f"worker {i} failed on {root or 'the working tree'}")
        results[i::jobs] = json.loads(out.read_text())
    return results


def verdict(base: Record, new: Record) -> str:
    if base["status"] != "ok":
        return "fixed" if new["status"] == "ok" else "bad_on_both"
    if new["status"] != "ok":
        return "broken"
    if base["rows"] != new["rows"]:
        return "rows_differ"
    if new["joins"] > base["joins"]:
        return "more_joins"
    return "fewer_joins" if new["joins"] < base["joins"] else "same"


def compare(
    texts: list[str], base: list[list[Record]], new: list[list[Record]]
) -> dict[str, list[str]]:
    found: dict[str, list[str]] = defaultdict(list)
    for text, before, after in zip(texts, base, new):
        for model, b, n in zip(MODELS, before, after):
            found[verdict(b, n)].append(f"-- {model}\n{text}")
    return found


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", nargs=3, metavar=("ROOT", "IN", "OUT"))
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--queries", type=int, default=1500)
    parser.add_argument("--seed", type=int, default=11)
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--show", type=int, default=3)
    args = parser.parse_args()
    if args.worker:
        worker(args.worker[0], Path(args.worker[1]), Path(args.worker[2]))
        return 0
    texts = queries(args.seed, args.queries)
    with tempfile.TemporaryDirectory() as scratch:
        base_root = str(runner.extract_ref(args.base)[1])
        base = _sweep(base_root, texts, args.jobs, Path(scratch))
        new = _sweep("", texts, args.jobs, Path(scratch))
    found = compare(texts, base, new)
    print({name: len(cases) for name, cases in sorted(found.items())})
    for name in ("broken", "more_joins", "rows_differ"):
        for case in found[name][: args.show]:
            print(f"## {name}\n{case}\n")
    return 1 if found["broken"] or found["more_joins"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
