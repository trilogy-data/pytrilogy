# Plan debugger

A step-through viewer for one statement's discovery, built to read the keyspace
implementation in human form.
The planner records each phase into a JSON trace
(`trilogy/core/processing/plan_trace.py`); `viewer.html` renders the trace and
lets you step through it.

```bash
# record the last SELECT of a file, write <stem>.trace.json + <stem>.trace.html, open it
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_query.py local_scripts/plan_debugger/examples/customers_orders.preql --rows --open

# an ad-hoc statement over a model file
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_query.py --model m.preql --text "select name, count(order_id) as n;"

# a model whose tables come from a fixture: seed them before --rows executes
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_query.py tests/modeling/thelook_duckdb/adhoc04.preql --rows --setup tests.modeling.thelook_duckdb.db_build:seed

# a specific SELECT (0-based) and another dialect
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_query.py q.preql --index 2 --dialect bigquery

# any process_query, anywhere (tests included): one trace file per top-level statement
TRILOGY_PLAN_TRACE=plan.json .venv/Scripts/python.exe -m pytest tests/engine/test_derived_key_domain.py -k "some_case"
```

`*.trace.html` is the viewer with the trace embedded; it opens from disk with
no server. `viewer.html` alone loads any trace through its file picker, by drag
and drop, or with `?trace=<url>` when served.

## What is recorded, in order

| phase | one step per | shows |
|---|---|---|
| `request` | plan | the requested concepts (purpose, derivation, keys, lineage), the WHERE, the span scope entering the plan, every datasource with its `~`/`?` columns, the elected partial sources; a `summary roots fallback` step when a plan over summary roots built nothing (the roots dropped, and why it failed) |
| `concept_graph` | plan | the concept DAG: nodes colored by depth label, edges by kind (lineage / constraint / existence / relation) |
| `keyspace` | plan | the regions (present keys, spans, own rows, witnesses, reach and own reach, completions, emptied-by, filtered), the outputs × regions matrix (defined / carried / absent), demanded and in-play spans, value-null spans, axis arms, null-on-padding, families, span reach |
| `grouping` | grouping pass | the buckets after assignment, then after each decision of the root partition (existence-only roots, region domains, entity clusters, condition scans), each bucket with the reason it is sourced apart, and on the region step where each demanded region's rows come from (own bucket, row stream, rowset boundary, relation, padded plan), then the carried-only row streams split; each card diffed against the previous pass (added / changed / removed, member-level); then the condition placements (atom, hosts, reason) |
| `group_graph` | group-graph pass | the group DAG after each pass: materialized, FINAL added, concept sets / window folds / grouping providers elected and projections placed, folds absorbed, sources regrafted, conditions injected, then phases + contracts + extent owners; and before the build, the build plan (order, inline folds, aggregate inputs, FINAL cover, bridges). Each is diffed against the previous pass, what a pass elected is listed above the graph, and region domains are outlined |
| `source` | source request | the network search (candidates × terminals binding table with the chosen cover, cost axes, assignments, join keys, partial terminals, completions) and the planned node for each `plan_source` call with its span scope |
| `node` | built group | the group's outputs, needed set, atoms injected, parent groups, join keys, the span scope during the build, and the node tree (merges with their planned pairs, lookups and gates); a filter rebuilt to be read as a value is marked `value form` |
| `join` | join typed | one `get_join_type` decision: the two sides, connecting keys, the sides already joined, the resulting type, the rule that decided it (`full_join_keys`, `region_contract`, `extent_free`, `partial_domain`, `rollup_padding`, `nullable`), both sides' `SideFacts` and the merge-wide `JoinFacts` |
| `final` | plan | the FINAL contract, the extent ownership, the built groups and the assembled tree, then the tree as published (passthroughs elided, existence wired); a union, rollup or multiselect's arms, planned apart, as stitched |
| `strategy` | plan | the plan's returned node, or why it built nothing |
| `resolve` | statement | the resolved `QueryDatasource` tree: every join with its type and pairs, `region_spans`, `zero_filled`, `extent_free_spans` |
| `ctes` | before / after optimization | every CTE with outputs, parents, joins, WHERE, GROUP BY; after optimization each has its rendered SQL |
| `domain` | statement | the domain graph the optimizer narrows joins with: its edges, functional dependencies, canonical map and the merge map with the statement's labels |
| `optimizer` | optimization phase | the rule, its loop count, and its effect on the CTE list: CTEs added, CTEs removed (merged into another, or swept), and per CTE the fields that changed (before / after); the step's time is the phase's |
| `sql` | statement | the compiled statement and, with `--rows`, the result |

A rowset body, a multiselect arm or a condition feeder is planned as its own
plan: the plan selector in the header filters to one, and the step list indents
by nesting depth. Steps after discovery (`resolve`, `ctes`, `sql`) are
statement-level.

## Timing

Each step carries the planner time since the previous step (`ms`) and the
planner clock at the step (`at_ms`); the trace carries `total_ms`. The clock
stops while the recorder snapshots (anything decorated `plan_trace.off_clock`,
including `--rows` execution), so the numbers are planning cost, not tracing
cost. A step that only records inputs or a result (`requested concepts`,
`strategy node`) has no duration; the time before the first step is statement
setup and is in `total_ms` only.

The step list shows each duration with a light tint scaled to the slowest
visible step; a `building …` header shows its block's total, nested plans
included, and each phase button its phase's total.

These steps are the planner's phase/span events. The intent is for the
recorder to become one subscriber on the hooks framework (`trilogy/hooks`),
beside others such as stats collection for export, rather than its own
module-global seam.

Click any graph node, tree node, bucket card or CTE card to see all of its
fields in the inspector. `←`/`→` (or `k`/`j`) step; the URL hash holds the
current step, so a link to a step can be pasted into a note.

## Reading a `~` plan

The story a keyspace plan should tell, phase by phase:

1. `keyspace`: the extension region exists, has own rows, and the outputs that
   should be NULL on it read "absent"; its span is output-demanded.
2. `grouping` ("region domain buckets added"): a `grp:root:root:∅:extent:<span>`
   bucket appears (outlined), carrying the members the domain owns.
3. `group_graph`: the domain feeds the aggregate (lineage) and FINAL (merge).
4. `node` for the domain: a `SelectNode` on the dimension scan; its span scope
   shows the other groups built `extent_free` of the span.
5. `final` / `resolve`: the merge holding the region carries `region <span>`,
   and the join preserves it (LEFT toward the holder), never INNER.
6. `ctes` after optimization: the `LEFT OUTER JOIN` survives the optimizer, a
   padded COUNT is `0-fill`.

## Comparing two traces

`trace_diff.py` compares two traces of one statement, e.g. before and after a
planner change. Steps align by plan, phase, build context and title (the n-th
occurrence against the n-th); it lists the steps only one trace has, the
field-level changes in the steps both have, the SQL diff, and planner time per
phase. It exits 1 when the plans differ, so it can gate a refactor that must
not move a plan.

```bash
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_query.py q.preql --out before.trace.json --no-html
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_query.py q.preql --out after.trace.json --no-html
.venv/Scripts/python.exe local_scripts/plan_debugger/trace_diff.py before.trace.json after.trace.json
```

## Files

- `trace_query.py`: records a statement and writes the JSON and the embedded viewer.
- `trace_diff.py`: compares two traces (`plan_trace_diff.py`).
- `viewer.html`: the viewer. `trace_query.py` replaces its `<!--TRACE-->` marker.
- `examples/`: `customers_orders.preql` (the oracle model, one `~` region),
  `rowset_region.preql` (the same model through a rowset: a nested plan and a
  rowset witness). Generated `*.trace.*` files are git-ignored.
- Guards: `tests/core/processing/test_plan_trace.py`, `test_plan_trace_diff.py`.
  `test_serializers_cover_every_planner_field` fails when a planner model
  (keyspace, region, span scope, merge node, query datasource, CTE) gains a
  field its hand-written serializer does not record: trace it, or list it in
  `_UNTRACED` with the reason.
