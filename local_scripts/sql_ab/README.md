# SQL A/B

Two oracles for "did this planner change move any SQL", and one diff for both.
A green suite says nothing raised and the rows asserted still match; these say
which plans changed, including the ones no test asserts a shape for.

| oracle | covers | cost |
|---|---|---|
| `corpus_sql.py` | every SELECT of the `.preql` files you glob (202 statements over `tests/modeling`, `tests/engine`, `tests/complex`, `tests/discovery`) | 20s |
| `sqlcap.py` | every statement any test compiles, per test id (about 31,800) | one suite run, 20 min; 7 min under `-n 4` |

The base is a detached worktree, never a stash or a checkout in the shared
tree. The main tree's venv python runs it: the Rust extension is in
site-packages, and cwd puts the worktree's `trilogy` first.

```bash
git worktree add --detach ../pytrilogy-ab <base sha>
G='tests/modeling/**/*.preql tests/engine/**/*.preql tests/complex/**/*.preql tests/discovery/**/*.preql'

# corpus: once in each tree
cd ../pytrilogy-ab && ../pytrilogy/.venv/Scripts/python.exe local_scripts/sql_ab/corpus_sql.py /tmp/base.json $G
cd ../pytrilogy    && .venv/Scripts/python.exe local_scripts/sql_ab/corpus_sql.py /tmp/new.json $G
.venv/Scripts/python.exe local_scripts/sql_ab/sqldiff.py /tmp/base.json /tmp/new.json --show 40

# suite: once at each commit, both in the worktree so the main tree stays editable
cd ../pytrilogy-ab
SQLCAP_OUT=/tmp/base.jsonl PYTHONPATH=../pytrilogy/local_scripts/sql_ab \
  ../pytrilogy/.venv/Scripts/python.exe -m pytest -p sqlcap tests -q -p no:cacheprovider \
  -m "not adventureworks_execution and not clickhouse_server and not bigquery_execution and not cloud_live"
git checkout --detach <branch sha>   # and run again with SQLCAP_OUT=/tmp/new.jsonl
```

Under xdist (`-n 4`) each worker writes `<SQLCAP_OUT>.gwN.jsonl` beside the
named path, and `sqldiff.py` given the named path reads them as one capture.

The corpus is a small sample: it is blind to plans only the suite compiles.
Dropping one of the five `preserve_keys` sources (join-axis audit, part 33)
moved 0 corpus statements and well over a hundred suite ones.

If the base predates `local_scripts/sql_ab`, run the scripts from the main
tree's copy by path; they import `trilogy` from cwd.

## Reading the diff

`MOVED <key>: n gone, m new` is a test or file whose set of statements
changed. Each pair is summarized as CTE count, JOIN count and length, and
marked `LARGER` when any of the three grew. `OUTCOME` is a test that passed on
one side and failed on the other.

Some tests move between two runs of the same code. Known ones:

- `tests/modeling/gcat/test_gcat.py::test_environment` and
  `tests/scripts/test_config.py::test_config_bootstrap*`: column order of a
  validation query.
- `tests/scripts`: `test_cli_consistency`, `test_execution_report`,
  `test_ingest`, `test_validate_agent`, and `test_trilogy`'s parallel and
  dry-run tests, which compile a varying number of statements.
- `tests/test_mocking.py::test_mock_composite_grain_fills_combination_space`.
- `tests/execution/validation/test_validation_laws.py::test_grain_check_exact`,
  `tests/core/test_fixed_value_lifecycle_laws.py::test_persisted_value_reads_back` and
  `tests/scripts/test_ingest.py::test_ingest_output_round_trips`: column order
  of the grain check.
- `tests/windows/test_window_laws.py` and
  `tests/engine/test_rowset_declared_join_pairing.py`: GROUP BY and column
  order under xdist.
- `tests/modeling/tree_reporting/test_dashboard_queries.py::test_dashboard_served_from`:
  the number of statements a worker compiles.

Run a moved test twice on one tree before reading it as a plan change.

A moved plan still needs its rows checked. The modeling suites compare rows
against reference SQL; a plan that moved only in a test asserting nothing
about rows needs a look.

## Join census

`join_census.py` answers a different question from the two oracles above: not
"did the SQL move" but "where did each merge's join keys come from". It
compiles the globbed corpus with the planner instrumented and reports, per
statement, the FINAL merge's side count, which stage-2 and stage-3 join-key
paths fired (preserve keys, fresh ROOT re-source, widening, bridging, regraft),
the keys `get_node_joins` actually used, and whether the planner's own FINAL
join plan (`v4_helper/join_plan.py`) stated the same keys. `join_census_plugin.py`
runs the same check over every statement a suite compiles: it resolves each
planned FINAL merge twice, unrestricted and restricted, and writes one line
per merge whose unrestricted keys leave the plan's permitted set (with the
plan and each side's resolved columns). Its double resolve can trip module
fixtures, so confirm a failure without the plugin before reading it.

```bash
CENSUS_OUT=/tmp/census.jsonl PYTHONPATH=local_scripts/sql_ab   python -m pytest -p join_census_plugin tests -q -p no:cacheprovider -m "..."
```

```bash
python local_scripts/sql_ab/join_census.py /tmp/census.json "tests/modeling/**/*.preql" "tests/engine/**/*.preql" "tests/complex/**/*.preql" "tests/discovery/**/*.preql"
```

## Rank census

`rank_census_plugin.py` asks which terms of the order the join walk reads
(`join_resolution._stated_order`) decide a walk. It walks every merge of three
or more sides again once per term, with that term held constant, and counts
the merges whose join order moves: the terms of the key placement
(the key's shape: `authored`, `solid`, `held`, `max_held`, `holders`), the holders' shape places
(`holder_shape`) and the shape terms (`binding_tiers`, `plan_order`, `hosts`).
Sum the per-worker files' `counts`.

```bash
RANK_OUT=/tmp/rank PYTHONPATH=local_scripts/sql_ab python -m pytest -p rank_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

## Walk flip

`walk_flip_plugin.py` asks whether the shape of the join walk's order decides
rows. It reverses the shape terms (`shape`: each key's authored, solid,
held span, most-held and holder count, and each side's `~` tiers, plan
order and hosting) and the side name that breaks their ties (`name`),
through `tests/helpers/walk_order.py`. No term is left out: the order has
no row term. A test that fails only under the flip either pins a shape (read its
assertion) or has rows that depend on the shape, which is a bug.

```bash
WALK_FLIP=shape,name PYTHONPATH=local_scripts/sql_ab python -m pytest -p walk_flip_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

## Narrowing census

`upgrade_census_plugin.py` records every firing of the optimizer's
`UpgradeOuterFromKeySetEquivalence` (seam 2 of
`docs/query_gen_simplification_audit_2026_10.md`): the method (`inner`,
`narrow`, `narrow_veto` under an authored FULL key), the join types before and
after, and the proof helpers that held while it was decided. Grouping firings
by proof set names the class a plan-time proof would have to take over.

```bash
UPGRADE_CENSUS=/tmp/up.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p upgrade_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

`null_safe_census_plugin.py` does the same for `SimplifyNullSafeJoins`: every
key it strips the null-safe form from, the `proven_non_null` layer that proved
it on each side, and whether the planner already had the proof (the planned
merge's own condition, and the type it planned the join).

```bash
NULL_SAFE_CENSUS=/tmp/ns.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p null_safe_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

`twins_census_plugin.py` traces each equivalence upgrade back to the planned
merge: per key, the planner's twin proof (`_twins`) and the first test of it
that failed, with the joins that dropped a side's last key provider and the
left an earlier INNER join equated the key with (the optimizer's witness).
Group the verdicts to name the class a plan-time proof has to take over next.

```bash
TWINS_CENSUS=/tmp/tw.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p twins_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

## Region census

`domain_kind_plugin.py` records, per test, each region domain the planner
decides (`region_domains.DomainKind`, with the note of a PADDED one) and each
extent election, marking a span `domain` when a region domain owns it, `leaf`
when the group a bucketless domain names owns it (seam 63), and `elected` when
one of the election's other rules named its owner (seam 1).

```bash
DOMAIN_CENSUS=/tmp/kinds.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p domain_kind_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

`election_census_plugin.py` records, per election, the completion spans each
source pads alone (`completions`, seam 83; seams 66 to 82 sank them where the
copies met). A demanded span a group exposes that no rule elects (seam 84
retired `ExtentOwnership.unowned`, which only restated that) has no owner and
each branch pads it. Each record lists those `unowned` spans with their shape (a region with rows of its
own, a region a completion keeps, a base-region completion) and every
exposer's derivation, root reason and depth, the shapes a new rule would have
to name.

```bash
ELECTION_CENSUS=/tmp/election.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p election_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

## Collapse census

`collapse_census_plugin.py` records each filter collapse
(`CTE.filter_collapses_to_grain` true): the site that asked (render, GROUP BY,
HAVING placement, an aggregate over it), whether the filter is computed here or
read from a parent, whether the CTE was born grouping at its grain, and the
optimizer module that regrouped or re-grained it (`reshaped`). `collapse_stamp_shadow_plugin.py` shadows the
planner's stamp (`CTE.collapsed_filters`, seam 49) against a grain check on
the CTE's final shape, and records where they disagree.

```bash
COLLAPSE_CENSUS=/tmp/c.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p collapse_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
STAMP_SHADOW=/tmp/s.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p collapse_stamp_shadow_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

`migb_census_plugin.py` records each `MergeIrrelevantGroupBy` fusion: the
branch that licensed it (`identity` or `regroup`), the planner origins of
both CTEs, including every CTE an earlier rule merged into them, and the
filters each collapsed before the fusion (seam 48).

```bash
MIGB_CENSUS=/tmp/m.jsonl PYTHONPATH=local_scripts/sql_ab python -m pytest -p migb_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```

## Decision census

`decision_census_plugin.py` counts which boolean clauses of the planner and
optimizer ever decide anything (seam 93). The modules in `DECISION_MODULES`
(default: `trilogy.core.processing`, `trilogy.core.optimizations`,
`trilogy.core.optimization`, `trilogy.core.query_processor`) are rewritten as
they are imported, so every `and`/`or` operand, `if` test and function return
is counted. `decision_census.py` reads the counts back onto the source.

```bash
DECISIONS=/tmp/dc PYTHONPATH=local_scripts/sql_ab python -m pytest -p decision_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
python local_scripts/sql_ab/decision_census.py /tmp/dc --decisions                # everything
python local_scripts/sql_ab/decision_census.py /tmp/dc join_resolution --decisions # one module
```

| line | means | evidence |
|---|---|---|
| `CONSTANT` | an operand reached and never short-circuiting | exact |
| `DEAD ARM` | a test with one outcome over the run | exact |
| `UNREACHED` | an operand or test never evaluated | exact |
| `FIXED` | a function returning one kind of value | exact |
| `RESTATED` | an operand that short-circuited where another would have too | the first `DECISION_SAMPLES` (25) evaluations only |

It costs a third on top of a suite run, and moves no SQL (run it with
`-p sqlcap` to check). A clause it calls constant is a candidate, never a
verdict. Most are a veto that never vetoes or a fallback that never rescues,
which no suite can show to be unneeded; a proof that never fires and an arm
no caller can reach are the ones to ablate and gate.

## Set-term census

The decision census counts booleans, so a term of a set expression that
never adds or removes anything is invisible to it (seam 98).
`set_term_census_plugin.py` rewrites the same modules (`SET_TERM_MODULES`
overrides them) so that each `|`, `-`, `&` and its augmented form, where both
sides are sets at run time, counts whether a side changed the result.
`set_term_census.py` reads the counts back onto the source.

```bash
SET_TERMS=/tmp/terms PYTHONPATH=local_scripts/sql_ab python -m pytest -p set_term_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
python local_scripts/sql_ab/set_term_census.py /tmp/terms                  # everything
python local_scripts/sql_ab/set_term_census.py /tmp/terms extent_ownership # one module
```

| line | means |
|---|---|
| `IDLE RIGHT` | the right term never added to a `\|`, removed from a `-` or restricted a `&` |
| `IDLE LEFT` | the left term of a `\|` or `&` never did |

A site never evaluated on two sets is left out. As with the decision census,
an idle term is a candidate: a term that is empty over the suite may be a
case the suite does not hold.

## Cover rank census

`cover_rank_census_plugin.py` asks which terms of the FINAL cover's rank
(`final_cover.ranked`, the tuple `elect_cover` orders each concept's
candidates by) ever pick a winner. Each election of two or more candidates is
ranked again once per term with that term dropped; a term `decides` an
election when the winner moves. Sum the per-worker files (audit, seam 113).

```bash
COVER_RANK=/tmp/cover PYTHONPATH=local_scripts/sql_ab python -m pytest -p cover_rank_census_plugin tests -q -p no:cacheprovider -n 4 -m "not adventureworks_execution"
```
