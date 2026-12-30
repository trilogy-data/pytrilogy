# Oracle sweep

Runs the random selects of `tests/discovery/test_oracle_sweep_laws.py`
(`--family first`), `test_oracle_spellings_laws.py` (`--family spellings`),
`test_oracle_expressions_laws.py` (`--family expressions`) and their later
siblings (`compositions`, `windows`, `filters`, `rowsets`, `nested`, `joins`,
`scalars`, `named`, `streams`, `models`) past the seeds the suites commit, checks each against the
raw-row oracle, and records what the plan cost. It replaces the scratchpad scripts each
formalization round rewrote (`effsweep.py` and its kin).

```bash
# A/B the working tree against main: correctness, summary reads, scans, JOINs
python -m local_scripts.oracle_sweep ab --seeds 0:90000
python -m local_scripts.oracle_sweep ab --family first --seeds 0:20000

# one side only, to a file; `diff` compares two files
python -m local_scripts.oracle_sweep run --seeds 60000:90000 --out new.jsonl
python -m local_scripts.oracle_sweep run --ref 71b9508 --seeds 60000:90000 --out old.jsonl
python -m local_scripts.oracle_sweep diff old.jsonl new.jsonl --family spellings

# one seed: the query, the oracle's rows, and each model's SQL and rows
python -m local_scripts.oracle_sweep show 38477 [--ref origin/main]
```

`streams` has a model of its own (its module's `MODEL`, one model where the
others have `base` and `summary`): two facts that each miss some customers. It
checks which rows each aggregate reads, a named value or the same expression
inline. `test_a_family_model_holds_what_it_declares` validates every family's
data against its declarations: a key bound without `~` must have no gaps, or
its rows prove nothing.

`models` varies the model too: a seed's query is its model, data and select. A
round of 1,000 seeds (`len(SHAPES)`) reaches every shape once: one to three
facts, a product dimension on one fact or two, regions off the customers, each
key complete, `~` with gaps or `~` without. A later round pairs each shape with
its next group keys, eleven at most. Each query declares its model, so
`--carry-state` does not apply.

## A full-range A/B: do not sweep main here

Planning is 95% of a sweep and filters costs 60 ms a query, so its 0-380,000
on both models is 3.2 hours a side on four cores. A round needs main's side
once and the branch's after each batch of fixes; CI takes the first off the
round.

**Main's records come from CI.** The nightly run sweeps `RECORDS_FAMILY` over `RECORDS_SEEDS`
(`.github/workflows/oracle_sweep.yml`; raise them with the round) and uploads
a `main-records` artifact. Download it from the latest scheduled `Oracle
sweep` run (the Actions API gives an artifact a download URL), unzip it, and:

```bash
python -m local_scripts.oracle_sweep import <unzipped dir>   # prints the commit
python -m local_scripts.oracle_sweep ab --family filters --seeds 0:380000 --base <commit>
```

`import` caches the records as that commit's, so `--base <commit>` sweeps
nothing, and refuses an export whose generators wrote other queries than this
checkout's. Cut the branch from that commit, or merge it in, so the A/B
compares the branch with its own base.

Sweep here only what a fix needs between full passes: `--seeds @file` of the
seeds a report named, or a slice.

`--seeds` takes ranges and lists (`5,17,100:200`) or `@file` of seeds, so a
round can replay only the seeds a diff named. `ab` and `run` exit 1 when a
query is newly wrong, raising or invalid.

## The nightly sweep

`.github/workflows/oracle_sweep.yml` runs `run --no-cache` over every seed the
rounds have swept clean (`SWEPT_TO`), both families, on main each night, in
four shards a family. `run` prints each wrong, raising or invalid seed with its
query and exits 1, and a failing shard uploads its records. A pull request
that touches the sweep runs the first 4,000 seeds, and 1,000 filters seeds
through the records jobs, and 500 seeds of each family through `determinism`
(below).

## Killed, repeated and concurrent runs

Every side's records are cached under `.cache/oracle_sweep/results/`: per
commit for a `--ref`, per state of the `trilogy/` sources for the working tree
(the last six states are kept). They are written as each 250-seed chunk
finishes, so:

- a sweep that is killed (a 2-hour background limit, a container restart)
  continues from its last chunk when the same command is run again;
- a second run on unchanged sources costs nothing, and a wider range runs only
  the seeds it is missing;
- two sweeps cannot write one side's records: the second exits at once.

A plan that takes more than 30 seconds is recorded as a raise (`TimeoutError:
no plan in 30s`): a planner loop is a failing seed, where it used to stall the
pool until the sweep was killed. Workers outlive a killed sweep; `pkill -f
multiprocessing` before starting the next.

`--no-cache` runs every seed again. The cache key also holds the generator
files (the two older families' and the model's for every family, plus a
newer family's own: editing a seed list in one of the older suites invalidates
every family's records, so edit them before a round's sweeps), `RECORD_VERSION` and the built native extension, which every side
shares: a ref's Python runs on the working tree's Rust, so in a round that
changes the Rust search the base side is not quite main.

## What it costs

Spellings seeds 0-90,000 x 2 models (180,000 queries), 4 cores:

| | before | now |
|---|---|---|
| one side | 1.7 h at seed-0 speed, slowing ~5x by seed 20,000 | 20 min (16 with the base cached) |
| an A/B | both sides, every time | the base once per commit, then one side |

Where the time went, and what each fix is:

- **One process.** Planning is ~25 ms of CPU a query and nothing else was
  running. The sweep fans 250-seed chunks over every core (`--jobs`).
- **The 5x slowdown was CTE naming, not concepts.** An environment keeps every
  CTE name it has handed out, and `generate_cte_name` rebuilt the list of
  free names against all of them on each call: 7% of planning at seed 0 and
  most of it by seed 20,000. It now takes the first free name. The sweep also
  plans each query on a copy of the parsed model (1 ms), which gives the SQL a
  fresh executor would, byte for byte, so a record no longer depends on what
  ran before it or on `--jobs`.
- **Both sides of an A/B were run every time.** A `--ref`'s package is
  extracted once (`git archive`, as recipe step 4 does by hand) and its
  records are cached per commit. Main is paid for once.
- **11% of the spellings seeds repeat a query**; each is planned once.
- **Unchanged SQL is not run again.** In `ab`, a query whose SQL hashes to the
  base's, where the base matched the oracle, is right without executing it
  (DuckDB is 15% of a query).

## Reading the output

One record per seed and model: `status` (`ok`, `wrong`, `raise`, `invalid` for
SQL the engine rejects, `rejected` for the one error the families accept), the
SQL's hash, and counts of `tree_summary` reads, `trees` scans, JOINs and CTEs.

`ab` and `diff` print both sides' totals and then, over the queries both
planned, the seeds that moved: `broken`, `fixed`, `still_bad`, `sql_changed`,
`summary_gained`, `summary_lost`, `more_joins`, `fewer_joins`, `more_scans`.
`summary_lost_more_scans` is the subset of lost reads that also scan the trees
more: a read lost beside the same scans is not a cost.

Both exit 1 on a `broken` seed and on a regression: a seed in `more_joins`,
`more_scans` or `summary_lost_more_scans`, where the working tree does more
work than the base on a query both answer right (a seed the base got wrong
pays for its fix). A regression is a bug to fix, not a
cost to report: remove the extra work, or find the exact condition it is
needed under. One that must stay goes in `accepted_regressions.json` with the
reason, keyed by family and seed, where review sees it:

```json
{"joins": {"49910": "FINAL re-checks t's NULL test: no barrier holds r.city"}}
```

An entry with an empty reason does not count. Entries stop mattering once the
change lands and the base moves past it; prune them in the next round.

## State between statements

A select defines its outputs in the environment, and some bugs need an earlier
statement's definition to show. The default plans every seed on a
clean model and cannot see those. `--carry-state` keeps one environment per
250-seed chunk, as the suites' shared executor does; it skips the repeat-query
shortcut, and its records are cached apart from the clean ones. Its chunks
are cut at multiples of 250 whatever seeds are asked for, and a chunk missing
any seed is run whole, so a record does not depend on the range requested.

## Determinism

Users diff the SQL trilogy writes, so a plan must not follow set or dict
order, which changes with `PYTHONHASHSEED`. `determinism` plans each seed
under several hash seeds (never cached, `--hash-seeds 0,1` by default) and
exits 1 naming each query whose SQL or outcome differs; a wrong seed is the
correctness sweep's to report, not this one's.

```bash
python -m local_scripts.oracle_sweep determinism --family joins --seeds 0:20000
PYTHONHASHSEED=7 python -m local_scripts.oracle_sweep show 439 --family joins
```

The nightly workflow runs it on every family over `DETERMINISM_SEEDS`, against
hash seed 0 and the run's number, so each night tries another order.
