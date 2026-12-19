# Query-generation simplification (2026-10 to 2026-12): retrospective

**Closed.** 246 seams, each landed or measured and recorded. The seam-by-seam
log (every measurement, ablation and kept case) is in git history:
`git log -p -- docs/query_gen_simplification_audit_2026_10.md`.

## Aim and method

Simplify query generation (`trilogy/core/processing`,
`trilogy/core/optimizations`, `query_processor.py`, the dialect renderer) under
two invariants:

1. **The engine trusts the model.** A declared fact (`~`, `?`, grain, `merge`,
   `complete where`) is true; code that re-verifies one, or stays conservative
   in case it lies, is a deletion candidate.
2. **A rowset is an opaque row source with a declared grain.** A rowset branch
   restating what a generic rule already gives is a deletion candidate.

Every candidate site was instrumented, counted, ablated and gated (below). A
change landed only with byte-identical SQL or row-verified moves, green pins
and a clean fuzzer.

## What it did

- **Harvest and design seams (1 to 121).** Model-distrust guards and rowset
  special cases deleted across the domain graph, nullability, partial
  bindings and rowset discovery and assembly. One owner each for a filter's
  rendered form, a zero-filled COUNT, a coalesced key read and NULL
  provenance. The planner narrows joins on its own WHERE and on its
  consumers' filters and joins. Grouping sets
  became a relational TVF. Extent ownership went from a ranked election over
  routed spans to holders the plan reads as leaves (`docs/extent_ownership.md`).
- **Structural phase (122 to 235).** The planner, optimizer, SQL renderer,
  build and execute models and the parser's semantic tier were cut into
  modules by the question each answers; `BaseDialect`, `MergeNode`,
  `DomainGraph`, `Factory` and `Environment` became layer chains; the models'
  runtime cycles were broken by design changes, not moves.
- **Length tier (236 to 244).** No function on the query path in
  `trilogy/core`, `trilogy/parsing` or the dialects' query rendering is over
  100 lines. 100 lines is the cutoff; nothing under it is a lead.
- **Layering** (245 and earlier), held by `tests/core/test_model_layering.py`:
  no model imports the planner, `trilogy/core` imports only the parser's
  leaves and runs no executor, and the optimizer reads the dialect layer only
  through `optimizations/render_probe`.

## Kept on purpose

Each was measured; removing one needs a rule that answers its question first.

- **Seam 1's three clauses** (`region_reads.fed_gate`,
  `group_build._lookup_spans`, `group_parent_slices._slice_scope`). Re-ablated
  at the end (seam 246): each still fails rows or grows plans. They decide
  when the padded rows, or a parent's own, are the cheaper or the only right
  source.
- **The render probes** (`optimizations/render_probe`): a base dialect on
  purpose, so no planning decision depends on the target engine.
- **The other upward reads**: the plan trace's display renderer,
  `Address.static_arg_tokens` (the IO contract's spelling) and `Environment`'s
  parse entry points.
- **Corpus-silent but pinned sites.** A coverage- or corpus-only argument for
  deleting a site is void: many fire only under a unit pin, a law seed or the
  fuzzer (union-TVF arms with an optional binder elsewhere in the model, the
  multiselect align padding, the passthrough elisions, `lower_full_joins` on
  MySQL). Check the site's pins before re-opening it.

## Lessons

- **The corpus is a sample.** It missed plans only the suite compiles, two
  keyless-join-guard raises, and a silent cross join the fuzzer caught behind
  a byte-identical corpus and a green suite.
- **Measure before redesigning.** Most "redesign" leads became small rules
  once ablated; the ones left are the rules.
- **More work than `main` is a bug**, not a cost to write up (`AGENTS.md`,
  planner regressions).

## Gate

```
python local_scripts/sql_ab/corpus_sql.py <out.json> "tests/modeling/**/*.preql" "tests/engine/**/*.preql" "tests/complex/**/*.preql" "tests/discovery/**/*.preql"
python local_scripts/sql_ab/sqldiff.py base.json new.json --show 40
python -m local_scripts.fuzzer
python -m local_scripts.oracle_sweep ab --seeds 0:1000 --base <sha>
python -m pytest tests -m "not adventureworks_execution and not clickhouse_server and not bigquery_execution and not cloud_live"
```

For a plan-level change, also capture the suite's SQL (`-p sqlcap`, see
`local_scripts/sql_ab/README.md`): the corpus misses
`tests/modeling/tpc_ds_duckdb/aggregates/` and every shape only a unit test
builds.
