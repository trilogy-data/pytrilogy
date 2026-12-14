# Deterministic Trilogy fuzzer

This is a bounded differential fuzzer: it generates small, readable Trilogy
programs and compares them with independent DuckDB SQL oracles over the same
query-backed rows. It is deterministic, has no network or LLM dependency, and
does not generate arbitrary syntax.

The fixed datasets deliberately include:

- nullable and required attributes, `is null`, `is not null`, and boolean `not`;
- duplicate and null join keys plus side-exclusive key domains;
- different many-to-many fanout ratios across two facts;
- zero, negative, and repeated measures;
- a fact with two independent keys (`group_id`, `site_id`), each with a coarser
  attribute several of its keys share (`group_class`, sometimes null;
  `site_zone`).

The generated families cover scalar filters, grouped aggregates, WHERE/HAVING,
nested and membership rowsets, filtered/statistical functions, ROLLUP/CUBE,
aggregate and partitioned windows, relational `union(...)`, derived
`subset join`/`union join`, multiway and composite domain joins, offset join
expressions, nested parent-grain aggregates, chasm/fanout aggregation,
subordinate keys crossing rowset boundaries, and named grouping-derived
window partitions under ROLLUP/CUBE. Independent filtered rowset joins include
single-key fanout and plain/derived composite keys. Complex WHERE predicates
cover nested boolean trees, three-valued null logic, derived expressions,
membership, and filters crossing join, window, and chasm boundaries.
Coalescing-join presence cases assert per-side NULL markers under plain,
cast, and concat keys of a `union join` (the only coalescing query-scoped
join — `full join a = b` is rejected at hydration in favour of it).
The `grouping_placement` family varies where the grouped node lands relative to
everything around it — a leaf dimension, nullable property, `grouping()`
indicator or `having` outside the grouping key list; ROLLUP over a rowset, a
subset join, and one or both keys of a two-key `union join`. Its oracles spell
out the contract for a projection outside the grouping: group at the key list,
then LEFT JOIN the leaf dims back on it, so both a backing key leaking into the
grouped CTE and a join-back that drops subtotal/grand-total rows show up.
Derived-rowset controls distinguish base-model WHERE enrichment from equivalent
no-WHERE and rowset-output-WHERE forms.
The `summary_rollup` family is the corpus's only PRE-AGGREGATED source: a
summary derived in SQL from the same `events` rows, keyed (group, active) and
therefore one level finer than the requests that read it. Its oracles read
`events` alone, so whichever source the planner picks owes the same answer, and
a plan that SUM-rolls the summary wrongly shows up as wrong rows rather than as
a shape difference. The sharp cases group by a dimension PROPERTY while
filtering on `active`, the grain component the roll drops: the summary's own key
then leaves the output too, condition routing has somewhere other than the
summary to put the predicate, and a roll that happens before the filter is both
unfiltered and fannable. Grouping by `group_id` cannot expose that -- the
summary binds that key itself, so the filter lands on the summary scan anyway --
which is why the whole class went unexercised until a planner bug that inflated
`count` past the table's own row count still passed 238/238.

The `site_rollup` family aggregates over that two-key fact, each shape once over
the raw rows and once beside a summary keyed (group, site) that it must roll up:
one aggregate at several grains, grains built from both keys' attributes, a
total beside per-class rows, windows ordered by a coarser aggregate, and nested
and HAVING reads of a rolled value. A fact with one key cannot express these: a
coarser aggregate beside finer rows needs a select at two keys, and an attribute
unique per key folds "by class" into "by group". Its oracles read `events`,
`groups` and `sites` only. It reaches wrong answers the single-key schema could
not: a window ranking fact rows instead of its own, a total read off a summary
at the select's grain, a partial deduplicated by value instead of re-summed.

The `partition_cover` family reads a column only two `complete where` arms bind,
so each case must first prove the pair covers the domain. The arms exhaust one
discriminator and pin the other, which makes the proof depend on the statement's
row gate; the cases move that gate between stages, since rows reaching any stage
have passed the ones before it and the read is bounded the same way either way.

Run everything from the repository root:

```powershell
.venv/Scripts/python.exe -m local_scripts.fuzzer
```

Useful slices:

```powershell
# Inspect the corpus without running it
.venv/Scripts/python.exe -m local_scripts.fuzzer --list

# Deterministic ten-case sample
.venv/Scripts/python.exe -m local_scripts.fuzzer --seed 17 --limit 10

# Add 20 reproducible randomized datasets, each with roughly 40 event rows
.venv/Scripts/python.exe -m local_scripts.fuzzer `
  --random-only --random-datasets 20 --data-seed 5000 --random-rows 40

# Specific coverage
.venv/Scripts/python.exe -m local_scripts.fuzzer --family join --dataset edge
.venv/Scripts/python.exe -m local_scripts.fuzzer --tag rowset --tag nullable
.venv/Scripts/python.exe -m local_scripts.fuzzer --case rank_in_having
```

Random dataset `N` is named `random_00NNNN`. Its rows depend only on
`--data-seed`, its offset, and `--random-rows`; rerunning those arguments
recreates the same programs exactly. `--seed` only controls case ordering and
sampling by `--limit`.

Every run writes `summary.json` and `metrics.csv` beneath `runs/`. Per-case
metrics include oracle, compilation, and execution time plus generated SQL
character and byte counts; the JSON also rolls timing and SQL size up by family.

Any failure gets a stable directory beneath `repros/<case-id>/` containing:

- `repro.preql`: complete query-backed data model and Trilogy query;
- `oracle.sql`: standalone expected-result query;
- `generated.sql`: Trilogy's SQL, when compilation succeeded;
- `result.json`: rows, error stage, timings, and sizes;
- `README.md`: concise handoff instructions.

Both output directories are ignored by Git. Copy a repro elsewhere when it
should become a committed regression test or bug handoff.

## Scoped joins against a base commit

`scoped_joins.py` is a second, oracle-free fuzzer. It builds two-rowset
`subset`/`union`/`equal` join queries from templates the oracle sweep's
`joins` generator does not reach (an unpartitioned `row_number`, filtered-key
columns, a `having` on a rowset, windows over a partner's columns), runs each
on the working tree and on a base commit, and compares them:

```powershell
.venv/Scripts/python.exe -m local_scripts.fuzzer.scoped_joins --base origin/main --queries 1500 --seed 11
```

It exits non-zero on `broken` (the base answers, the tree does not) or
`more_joins`. `rows_differ` is listed unjudged: there is no oracle here, the
base is wrong on some of these shapes, and a `row_number` ordered by a tied
value numbers its rows differently from one plan to the next. Work one by hand
against the fixture rows before calling it a regression or a fix.
