# Query-generation simplification: remaining work

What is left of the 2026-08 simplification audit. Everything that landed has
been removed from this file; the git history is the record of that. The
correctness items are closed: seam 50 stopped a WHERE reading a pinned value
as NULL-strict on its anchors, seam 51 closed its residual region shape and a
long-standing WHERE over an aggregate-derived value, and seam 52 closed the
last listed shape (an unpinned value absent on an extension row, tested by
`is null`). Seam 54 closed the two leads it turned up (a CASE over a window),
and a lead/lag WHERE now drops rows before the window, as every other
cross-row value does. Seam 53 closed a WHERE gate
beside a row filter (a no-key total showed its every-row value, and a
WHERE-scope rank was ranked over the filtered rows). 2.3(b) closed with seam 49 (the
planner stamps the filter collapse's grain half). 2.1 step 4 landed, and the
key-set join rule's planner debt is one model-fact firing. 2.7 is optional
with 0 firings. The grouping-set TVF (4) is done (seam 100 closed its last lead),
and seam 55 closed 2.3(b)'s last plan-size lead (a rowset boundary). Seam 56
took base-region completions out of seam 1's owner election, seam 57
made the rank structural and took lookups out of completion-kept spans, and
seam 58 made the election a partial order (no step counts) and fixed a sum
padded beside a domain reader. Seam 59 closed seam 58's lead (a per-flight
sum read padding through its slice of the ROOT) and the class the
extension-row sweep found behind it: a `group ... by` whose values are absent
on a region pads none of it, whoever owns the extent. Seam 60 gave the
keyspace a region for a `~` on a unique property (a tail no flight names),
padding seam 59 found no region for. Seam 61 closed the same padding where
every binding of a key is `~` (peer bindings), with the region built only
where a per-row grouping reads it. Seam 62 closed both row defects seam 61
re-traced: a FINAL that pairs a region's row on a key absent there, and an
INNER that read a join key off a side an earlier join padded. Seam 63
carried each region's `DomainKind` to the election: a ROW_STREAM or
BOUNDARY region is owned by the group holding its rows, as a domain group
owns its spans, and is no longer ranked. Seam 64 took the completion half out
of the ranking: a completion-kept span is owned where its partial source
joins (`_completion_owner`), and ranking elections fell from 1,733 to 340,
every one but one a span of a region with rows of its own. Seam 65 took most
of the rest: twin regions share their domain, and a span one exposer reads
every other of is owned by that sink (`_sink`). Ranking elections fell from
340 to 39, and the order's members and domain steps, which then decided
none, are deleted. Seam 66 deleted the order: a span no other rule names is
owned where its sources' copies meet (`_meet`), which also replaces the sink
rule, and a span whose sources nothing reads together has no owner. The
election ranks nothing. Seam 67 began the plumbing harvest: every reader
of the routing past the merge (the optimizer's veto, the WHERE-population
test, the boundary carry test, the coalesced-key proof) is deleted, with
`deep_extent_free_spans` and `QueryDatasource.extent_free_carried`, and no
plan moves. The cover no longer reads a domain's carried column off the
domain, which takes 33 dimension-chain plans down a CTE and a join. Seam 68
retired the carried channel (the keyspace says what an extension row carries;
the election supplies only the spans a domain holds, `held_elsewhere`) and
closed seed 526: a peer-bound key whose aggregates split on it builds its
region. Seam 70 took the election's last span set out of the merge's
carried marks: a group declines a span either because another group holds
its region's rows or because its own grouping's values are absent there
(`SpanScope.absent`), and only the first carries. `held_elsewhere` and
`ExtentOwnership.domain_spans` are gone. Seam 71 re-ablated what reads the
election past the scope and the extent-free set below it: the fold guard,
the contributor fold's owner set, `base_only_completes`
(a base-region completion is elected like any span) and the merge's
hosting and demanded-domain reads (`SpanScope.extendable`) are deleted,
with no plan moved. Seam 72 made the owner's kind the permission rule: a
holder's readers extend and a sink's feeders do (`ExtentOwnership.holders`,
`sinks`, `extends`), read off the group graph at build time, so the stored
`permitted` sets are gone; and extent routing left source identity, which
lets two groupings of one padded join share its CTE (21 plans lose two joins,
20 trade two joins for a CTE). Seam 73 re-ablated every seam-1 term after
that identity change: none is free (each fails rows or grows plans alone),
so what is left is redesign, not harvest. It kept a statement-wide gate's
padded plan only beside an atom testing a value absent on the region (q22's
`orders.id is null`), which takes 14 statements down 36 CTEs and 24 joins. Seam
74 closed seam 73's two plan-size leads and the unowned spans (each is
load-bearing or by design) and fixed what measuring them found: pushdown
now drops a set feeder it pushed below (4 corpus statements a CTE fewer),
and an unflown model enters a region beside a key its own source binds
partially, so the dimension-chain laws assert its row. Seam 75 closed
that law's last seeds: an aggregate below a region domain also groups by
the key its grouping implies and the region holds
(`key_aggregates_apart`), and a region's own keys count as present beside
an absent one (`_absent_beside`), so FINAL pairs the model's row on
`model_code`. It also made a span spelled by a unique property (`tail_num`
of aircraft sourced at `aircraft_id`) reach its key and carry the row's
outputs, so the unflown-tail law asserts the tail's presence too. Seam 76
folded seam 64's completion owner into the meet, so one sink rule owns every
elected span; the three unnest draws that had kept the two apart were an
extent-free join anchoring an unnest (a slice of the trees' rows, partial on
`tree_id`) as if it were a fact referencing the span.
Seam 77 began the merge side: a `~` key the merge
does not extend (a span another group owns, a span of an undemanded region,
a key the merge never emits) is typed by one rule (`_unextended_join`), and
`_partial_domain_join`'s grain anchor is gone. Seam 78 took the source
search half: a fact's `~` column on a span the group does not extend
(`SpanScope.declined`) is one promotion, so the search's `partial_ok`
channel for undemanded spans is gone, and join typing reads the demanded
domains alone for them (`JoinFacts.unextended_keys` is gone).
Seam 79 moved what only means "this group does not extend the span" onto
`declined` below source search too: the merge's partial marks
(`_declined_partials`), the rowset boundary's handed-over regions (one list,
the same as its body's) and the solid-slice test. Join typing takes the
merge's `SpanScope` whole. No plan moved.
Seam 80 gave the rows another group holds a carrier of their own:
`SpanScope` is the keyspace and two sets, `held` (another group, or the
plan reading this one, holds the span's rows) and `unextended` (no row of
the span's region is this scope's to make: nothing demands it, or the
group's grouping is absent on it). `extent_free`, `absent` and `owned` are
gone; the carriers (`carries`, `_side_facts`, `JoinFacts.held_keys`) read
`held`, and absence types joins as an undemanded region does. No plan moved.
Seam 81 made the first region kinds leaves rather than routed spans: the
group a ROW_STREAM or BOUNDARY region names holds its rows as any source
does, so the election routes nothing for it (`ExtentOwnership.leaves` is a
span map the cover reads). The holders are the region domains alone. A
domain's span is not also met for a region without a domain
(`padded_elsewhere` is gone), and a span only lookups expose is not elected
(`ExtentOwnership.unpadded` is gone). No plan moved.
Seam 82 found the leaves without their `DomainKind`: a span whose copies
meet at an exposer reading no other has one group padding it, and where its
region has rows of its own that lone source holds them as a domain does.
Leaves are holders (`ExtentOwnership.leaves`, `_region_leaves` and the
election's `bucketless` argument are gone), a RELATION or PADDED region's
lone source included. The sinks are the completions and the copies two
sources pad.
Seam 83 retired the meet. A region with rows of its own and no domain is
held by its lone source or, among several, the statement's row stream
(`_region_source`), and FINAL reads its span off the reader furthest down.
A completion (kept, or a base-region one) has no owner: each source pads its
own copy, alone (`ExtentOwnership.completions`), and its readers pair on
solid keys. `_meet` and `ExtentOwnership.sinks` are gone.
Seam 84 re-ablated every seam-1 term after seam 83 over the 110 files that
elect a span. One was free: the solid merge below a region domain added the
domain's spans to `held`, and its 5,664 firings move no plan. It is gone, as
is `ExtentOwnership.unowned` (read by nothing), and FINAL re-sources a ROOT
under the scope its request was built under. Every other term fails rows
alone, so what is left of seam 1 is redesign, not harvest.
Seam 85 began the redesign: a holder (a region domain or a lone source) is a
leaf its readers read. A group's scope reads the holders at or above it
(`SpanScope.reads`) and holds every other holder's span (`SpanScope.holds`);
the election's held set is only the completion spans a group is no source of.
`ExtentOwnership.extends` and `held_from` are gone. No plan moved.
Seam 86 put completions on the same read: a group reading a completion's
source reads its copy, bar a scan, which reads only the copy it pads (a peel
below the source re-scans its table). `padded_elsewhere` and the scope's
`holders`, `reads` and `holds` are gone; the scope holds one set, `held`
(`ExtentOwnership.unread`). Domains sharing a span each hold it, which takes
one dimension-chain plan down two joins.
Seam 87 took completions out of the election: a completion's rows are a
complete source's, so whatever pads one holds every member, and no group
holds its span. A lookup FINAL joins onto a source's rows still does not
complete it: the election names its completion-kept spans
(`ExtentOwnership.lookups`) and its scope reads them as `unextended`, so
`held` is only another group's region rows. `ExtentOwnership.completions`,
`_row_sources`, `_without_completion_lookups`, the scan rule and
`ROW_SOURCES` are gone. No plan moved.
Seam 88 read the holders off the built leaves: a lone source's node is
stamped as a domain's is, and a group holds every holder span no parent
node it is built from reads (`region_reads`). `ExtentOwnership.reads` and
`unread`, the group-graph walk, are gone. No plan moved.
Seam 89 read the holder off a merge's own sides: a span the group reads is
extended only by a merge joining a side that reads the holder's stamp or
binds the span whole (a re-scan of the holder's table), and is held by
every other merge in the group (`merge_node_joins.joined_scope`). No plan moved.
Re-measured after seam 89, every carrier still fails rows alone. Seam 87's
`_side_facts` on the plan's half and seam 88's slice on `unextended` are
row-green, but the suite capture moves 5 and 79 dimension-chain plans
wider, so neither is landed.
Seam 90 moved the whole-binding test into source search: a scan binding a
span the group reads whole is marked as it is built
(`StrategyNode.holder_rescans`), and the merge reads its sides' holder rows
(`holder_rows`), not their bindings. `_whole_bindings` is gone. The mark is
the merge's alone: stamped as a region (`region_spans`) it reaches the
resolved sources' region reads, and a rowset-pairing plan types two joins
wider. Re-ablated after seam 89 over 4,428 tests and the dimension-chain
laws, no carrier is free (audit, seam 90): the harvest is done, and the
group-graph region walk (`_group_region_reads`) stays because the cover
predicts with it before anything is built.
Seam 92 closed seam 2: `UpgradeOuterFromKeySetEquivalence` is deleted, the
planner proves its narrowings (the 2.1 item below is history).
Seam 93 counted what every boolean clause of the planner and optimizer
decided over the suite (`local_scripts/sql_ab/decision_census_plugin.py`)
and removed five mechanisms that decided nothing. Most never-deciding clauses
left are vetoes, which a suite cannot clear: read the census before picking
an ablation set, take a proof or an unreachable arm, not a guard, and hold
it to the oracle A/B (a sixth, suite-dead, narrowed two sweep statements).
A set of verdicts exists to stop them being re-opened.
Seam 94 took seam 90's named cut: a ROOT reads the holder's built node
where it would re-scan the holder's table. Source search swaps the node in
for a scan binding a read span whole (`source_planning._read_holders`), and
a ROOT re-asking what the holder answered under a row WHERE is the holder's
node, filtered (`strategy_builder._holder_read`).
`StrategyNode.holder_rescans`, `holder_rows` and the select cache's read-span
key are gone: a merge extends a span only where a side reads the holder
(`region_reads`). The rowset-pairing plans seam 90 could only re-type lose
two CTEs and three joins. The group's half of the scope (`SpanScope.held`,
`reads`) stays: source search still declines a span before any side exists.

Seam 95 fixed a row bug seam 94's variants found on `main`: a filtered
union join dropped the customer with no order. A padded column was called
nullable when each of its sources was padded; it renders coalesced, so it
is nullable only where a row can lack all of them at once
(`utility.can_lack_all`). A union key both sides hold is solid, and anchors
the null-safe pair on the padded key beside it (`get_modifiers`).

Seams 96 to 98 finished the election: it returns holders and nothing else.
A lookup's completion-kept spans are read off the group
(`strategy_builder._lookup_spans`), a relation-only key leaves the spans the
election runs over, and a solid slice leaves out only the `~` a witness
binds (`_absent_witness_spans`). A set-term census
(`local_scripts/sql_ab/set_term_census_plugin.py`) counts the operands of
`|`, `-` and `&` that never change a result, which the decision census
cannot see; nine were removed. Four clauses of the extent code were left,
each pinned to a row or a plan size: `fed_gate`, `_lookup_spans`,
`_slice_scope` and `relation_only` (retired by seam 115).

Seam 99 gave a rowset handle's rowset one owner (`build_rowsets.rowset_of`,
`rowsets_read_by`, `BuildEnvironment.rowset_of`, `rowsets_of`,
`rowset_relation_keys`) in place of ten private helpers and eleven inline
copies. Seam 100 closed the grouping-set TVF's last lead (section 4): the
fold's only saving is an alias. Seam 101 re-ran the decision census over the
code since seam 93 and took the one fallback that restated its own first
call; it also measured moving `relation_only` into the keyspace (a domain
still holds the span, so it stays the election's).

Seams 102 and 103 closed seam 9 of the audit (the boundary tag): a handle's
body column has one owner (`build_rowsets.handle_content`, `body_column`,
`body_address`) in place of 44 inline unwraps, and a rowset boundary is a
field decided once, for a concept node (`ConceptAttrs.boundary`,
`concept_graph._node_boundary`) and for a group (`GroupBucket.boundary`),
so no reader parses a discriminator or guesses a rowset from a namespace.

Seams 104 to 106 gave the condition questions one owner each in
`condition_utility`: `null_test`, `holds_at_zero` and `zero_rejections`
(two owners that disagreed), `membership_set_addresses` (six spellings),
`holds_on_absent_group`, `args_holding_on_absent` and `non_null_proofs`.
They also moved what the physical layer read out of the planner below it:
the environment's functional dependencies
(`trilogy/core/models/build/functional_dependency.py` since seam 219), the authored key
groups (`join_key_groups`) and `BuildEnvironment.rowset_row_identity`.
Join resolution and the merge node no longer import the planner, and the
planner's in-function imports fall from 36 to 11. Exact twins an AST scan
found are one function each. One case stays apart:
`args_holding_on_absent` does not read a literal `in` list as rejecting 0.
The precise answer moves the final cover's election to a costlier plan
(seam 104, measured in seam 107).

Seam 107 measured that case. The cost is not the membership answer's:
a lone gate's group supplies the select's key and the merge bridges it back
through the row-grain join (`= 3` takes the costlier plan on `main` too).
Demoting a lone gate grows other law plans, where it is the cheapest holder
of its key. The fix is in the cover's election (which group a gate's key
bridges through), and it is open. Seams 108 to 111 gave the sub-graph label
(`labels.py`, `Labelled`) and the source-search node names (`graph_models`)
one owner each. They also made near twins one function each (`where_of`,
`split_where`, `lineage_reads_any`, `equivalent_addresses`,
`datasource_providing`), and the planner's in-function imports fall to 9.

Seam 112 closed seam 107's lead. The election was right; the cost was the
FINAL's bridge: `join_plan.elect_bridges` picked the ROOT holding both keys,
built at row grain, and the FINAL joined it whole and regrouped. A ROOT bridge
is now re-sourced to the keys it pairs on where one unfiltered scan of its own
binds them (`strategy_builder._resourced_root_bridge`), as a ROOT contributor
already was. With that, seam 104's kept case lands: a literal `in` list
rejects 0 as `=` does (`zero_rejections` lost its `membership` flag). Seam 113
censused the cover's rank (`local_scripts/sql_ab/cover_rank_census_plugin.py`):
every one of its ten terms decides some election, and the absent-atom
demotion now applies only where the gate's grain does not determine the
select's row values. Together they take 33 CTEs and 9 joins out of 28 law
plans and grow none. Seam 114 corrected the status: seam 98's three bad seeds
match on `main` today, and seam 11's planner-owned collapse was closed by
seam 49.

Seam 115 retired `relation_only` from the election: a region whose every
span is a key carried only to pair with a rowset handle gets no domain
(`region_domains.decide_region_domains`), so the election has nothing to
subtract, and the pinned plan loses 3 CTEs and 2 joins. Seam 116 fixed a
planner error on `main` (`where order_id is null select count(customer_id)`
raised): `fed_gate` is asked of the selected values as well as the WHERE's
inputs, so a keyless count the region feeds keeps the padded plan beside an
absence atom. Three wider rules that would have deleted `fed_gate` fail rows
or grow plans (audit, seam 116). Seam 117 re-measured the other two clauses.

What remains of any size is seam 1 of the audit (extension rows as a
first-class row source), section 5 below: three clauses (`fed_gate`,
`_lookup_spans`, `_slice_scope`), each pinned to a row or a plan size, which
a redesign rather than a harvest would retire. The structural work is done
(seams 122 to 212): no query-generation module is over 1,000 lines, no
function in the path is over 100, and none of the three model packages
(`author/`, `build/`, `execute/`) has a runtime cycle but the model's own
(a concept with its grain, the boolean expressions, a recursion). Seams 211
and 212 took the last one: the author concept asks its lineage what it
tested with `isinstance` (`ConceptArgs.unwrapped`, `pinned_grain`,
`alias_arguments`, `is_aggregate_lineage`), select-grain resolution is
`author/select_grain`, derivation and granularity are `models/derivation`,
and `models/author.py` is the `author/` package.

Seams 213 to 220 took the tail of the model tier. `models/environment.py`,
`models/datasource.py` and `core/functions.py` are packages cut by domain,
with `Environment` a chain of layers over its fields (`EnvironmentFields`,
then `definitions`, `bindings`, `builds`, `importing`). The condition
libraries and the functional dependencies read only the built model and are
in `models/build/` (`condition_atoms`, `condition_implication`,
`condition_domains`, `condition_utility`, `condition_null_proofs`,
`functional_dependency`); the one reader of a CTE among them is
`processing/opaque_bindings.py`. No module under `trilogy/core/models`
imports the planner, which `tests/core/test_model_layering.py` holds.

Seams 221 to 235 took the lead seam 220 named. `parsing/common.py` is
`core/construction/` (`concepts`, `functions`, `nullability`, `parents`,
`windows`, `arguments`, `selects`), and what of it read only the author model
is the author model's: `grain_reduction` (what `Grain.from_concepts` reduces
to), `nested_windows`, `naming` and `membership` in `models/author/`.
`trilogy/core` imports only the parser's leaves (`helpers`, `exceptions`,
`render`) and no model loads construction at module level, both held by
`tests/core/test_model_layering.py`. The parser's semantic tier got the same
treatment: `parsing/v2/select_finalize/` is a package (`finalize`,
`undefined`, `aliases`, `clauses`, `grouping`), and the construction,
select, multiselect, rowset, derivation and set-op functions over 100 lines
are owned steps. The structural work has no lead left on the query path;
`parsing/render.py` (2,203 lines) is one class of `singledispatchmethod`
registrations the split tooling cannot move, and not query generation.

Pipeline stages as used below:

- LOGICAL: v4 discovery (`concept_strategies_v4.search_concepts`,
  `v4_helper/*`, `v4_node_generators/*`) builds the StrategyNode tree.
- PHYSICAL: `StrategyNode.resolve()` (`processing/nodes/*`,
  `join_resolution.py`) produces `QueryDatasource`s; `query_processor`
  turns them into CTEs (`models/execute/`: `CTE` in `cte`, over its layers
  `cte_sources`, `cte_reads` and `cte_grouping`, above `datasource`'s
  `QueryDatasource` and `joins`' `Join`; its leaves beside them).
- MODELS: the environment (`models/environment/`: `Environment` in
  `environment`, over its layers from `fields` up to `importing`, with the
  concept dictionary in `concepts` and import records in `imports`), its
  datasources (`models/datasource/`) and the function registry
  (`core/functions/`: `registry`, `output_types`, `factory`); the author model (`models/author/`: `concept`, `functions`,
  `conditions`, `lineage`, the `expressions` unions and `custom`, with
  `select_grain` resolving a concept's grain in a select and
  `grain_reduction` the grain a set of concepts reduces to); concept
  construction above it (`core/construction/`, from an author expression
  to a concept: `arbitrary_to_concept` in `concepts`), and
  `models/derivation` above it and the built model, which answers what a
  lineage of either derives. The `Factory` (`models/build/factory/`, over
  its layers from `pins` up to `environment`) builds the author model into
  the built classes in
  `models/build/`, layered by runtime import: `concept` (`BuildConcept`,
  `BuildGrain`, what every lineage answers), `conditions`, `rollups`,
  `functions` (the expressions and their items), `lineage` and `naming`;
  `domain_graph` (over `domain_graph_keys` and
  `domain_graph_proofs`) holds the value-set relations. What a built
  condition says (`condition_atoms` up to `condition_null_proofs`) and what
  the built environment's bindings determine (`functional_dependency`) are
  beside the classes, below `models/execute/` and the planner. Before the build,
  `having_normalization/` (`normalize` over `aggregates`, `substitution`
  and `promotion`) rewrites a select's HAVING, and after planning
  `scope_diagnostics/` (`extract` over `scopes` and `render`, with
  `value_warnings`) reports each derived value's scope.
- OPTIMIZED: `core/optimization.py` rule phases over CTEs.
- RENDER: `dialect/base.py` (`BaseDialect`, over its layers from
  `base_settings` up to `base_partitions`) and per-backend subclasses.

House rules that shaped the verdicts: a provably-omittable join is a PLANNER
fix; optimizer rules are for post-multi-node state only; a missing join key is
fixed at discovery, never re-injected late; no `getattr`; never call code dead
on inspection or coverage alone.

## Gate recipe

Every item below is gated the same way: render SQL only (no DB) for every
`query*.preql` under `tpc_ds_duckdb`, `tpc_ds_duckdb/aggregates` (working_path
stays `tpc_ds_duckdb`) and `tpc_h`, and diff per statement against a
base worktree with `local_scripts/sql_ab` (`corpus_sql.py` + `sqldiff.py`; see
its README). Glob `tpc_ds_duckdb/aggregates` too: they are the
`partial ... complete where` summary-table shapes a source-selection change
re-routes first, and a per-directory glob skips them. A corpus-only
gate is not sufficient on its own: it missed two keyless-join-guard raises in
this stack that the full suite caught, so run `-m "not adventureworks_execution"`
before landing anything here.

Also run `python -m local_scripts.fuzzer` (fixed seed, deterministic, a few
minutes). Neither corpus nor unit suite covers a union-TVF arm whose key has an
optional (`?`) binder elsewhere in the model; the fuzzer does, and one item in
this stack shipped a silent cross join through a byte-identical corpus and a
green suite. Any change to what a group's consumers see as their parent needs
this gate.

## 1. 2.3(b) Filter-virtual wrapping (landed)

Filed as a RENDER decision that should be a planner decision. 2.3(a), the
ORDER BY `min(leaf)` wrapping, landed: the planner emits it, and
`query_node._scalar_order_leaves` is the surviving owner. 2.3(c), the
passthrough-group gate, landed: `MergeNode._resolve` clears `force_group`
when any output passes a ROLLUP/CUBE/GROUPING SETS row through.

The collapse (`MAX(CASE ...)` for a filter virtual whose keys a grouping
CTE's grain holds but whose predicate reads outside it) has two halves:

- **The grain half is the planner's (seam 49).** `CTE.collapsed_filters` is
  decided when the CTE is built, on the planned grain. It is re-decided where
  the optimizer regroups (`CTE.regroup`) and carried where it folds a child
  in (`carry_child_state`, the copy merge). `CTE.filter_collapses_to_grain`
  reads it. `MergeIrrelevantGroupBy` refuses a fusion whose grain would drop
  a collapse the parent planned. Seams 47 and 48 measured why a stamp had gone stale. Seam 49
  found the cause in the other half: once pushdown moved a guarantee into a
  parent's HAVING, `filter_case_elided` stopped seeing it.
- **The WHERE and elision half stays CTE-level on purpose.** Whether the
  CTE's own WHERE reads the filter, and whether its predicate is guaranteed
  (`execute.filter_case_elided`, per AND-atom: the CTE's WHERE, or INNER-
  joined parents where it holds, recursively), are facts about conditions that
  predicate pushdown moves after planning. This is the same verdict as the
  join-key COALESCE (Closed, below).

The renderer, GROUP BY exclusion (`CTE.group_concepts`), HAVING placement
(`CTE.condition_placement`) and `_aggregate_over_collapsed_filter` all read
`filter_collapses_to_grain`. Gate any change to either half with the oracle
law files (`tests/discovery/test_oracle_*laws.py`): they hold most of the
collapse decisions in the suite, and `collapse_stamp_shadow_plugin.py`
shows where the stamp and the final grain disagree.

- **Closed by seam 55: a rowset boundary hid its uniqueness.** A handle in a
  boundary's declared grain now covers its content's spellings
  (`unique_at_declared_grain`), so
  `test_a_folded_group_keeps_its_rollup` drops the identity regroup seam 48
  had kept.

## 2. 2.1 step 4: the planner owns WHERE-driven join narrowing (landed)

`UpgradeJoinOnGuards` is deleted: seam 29 of
`docs/query_gen_simplification_audit_2026_10.md` took its consumer channel
and early pass, seam 30 its last pass (on a CTE's own WHERE once pushdown
has run); seams 14 to 28 are the path there. The planner narrows every outer
join a WHERE, HAVING or consumer join rejects the padding of
(`grain_utility.downgrade_join_for_proofs`,
`consumer_proofs.narrow_for_consumers`). With the last pass went the pushdown
refire after it, the `after_join_upgrades` deferral of atom removal and the
`upgrade_condition_joins` flag. The one plan only the last pass narrowed,
`test_window_expression_join`, is planned by a value-domain proof (seam 31):
a consumer key held to the concept's own values (`ConsumerProofs.keys`,
`join_rejections`) lets the merge force a side that carries every value of
the concept (`grain_utility.force_domain_sides`). Nothing else narrows less but
`test_fixpoint_contract_laws::test_ungated_pushdown_cycles`, which ungates
pushdown on purpose.

What is left of 2.1:

- `UpgradeOuterFromKeySetEquivalence` (seam 2 of the audit): its proof
  branches were ablated one by one (eleventh slice), and each branch kept
  names the plans or the test that move without it, so do not re-ablate them
  without a new premise. Its vetoes were not ablated, since turning one off
  makes the rule narrow more. Re-measured after seam 31 (seam 33): 82
  firings in 72 tests outside the tpc-ds and tpc-h files (which need the
  DuckDB extensions), 61 of them the equivalence upgrade. Seam 33 plans 8
  (twin aggregates of one stream through an INNER join on the key). Seam 34
  plans 15 more (a key the shared stream computes or keeps, and a join onto
  lefts an earlier INNER equated): 60 firings in 54 tests, 39 of them
  equivalence. Seam 35 plans 11 more keys (a split-key gate beside the
  totals it gates, INNER under the merge's own WHERE): 28 equivalence
  firings in 26 tests, 34 keys. Seam 36 plans 11 more keys of the
  different-streams class (twins of one stream each beside the one-row
  total over it, or beside the set a subselect of its filter reads): 22
  equivalence firings in 20 tests, 25 keys. Seam 37 plans 3 of the 4
  proved-but-not-narrowed keys (a side covered on the keys the right's
  grain keeps of the ON, which the walk now states): 20 firings in 19 tests,
  23 keys, counting the tpc-ds file's one firing. Seam 38 plans 3 more: a
  relation rollup's joins left to the walk (its forced FULL had overwritten
  668 joins the walk typed LEFT, and one INNER), and a split-key gate whose
  witnessing INNER is walked after the join it proves. 17 firings in 16
  tests, 20 keys. 9 are joins no planned merge holds (5 hand-built unit
  CTEs, 4 an optimizer rule built or moved), which is the rule's own
  post-multi-node work. The planner's debt is the other 8 firings (9 keys),
  none of them a modeling-suite shape: 6 different-streams keys in single
  fuzz shapes, which need a proof over two joins together; 2 split-key keys
  that need the padding NULL told apart from the value NULL (the grain-pin
  question below); and the pair whose addresses differ. See seam 38's
  "What is left". The rule's directional half (`_narrow_directionally`),
  re-measured in seam 39 at 25 firings, fell to 10: a restored join keeps
  a side only where its own and its narrowed type both keep it (q64), and
  a multi-left ON reads as one stream when a LEFT or RIGHT joined one left
  onto the other, or when the lefts are the whole stream and each is
  covered. The 5 dimension-chain laws seam 39 suspected of an optimizer
  overreach were planner debt (seam 40): a row test shows the planner's
  FULL kept a `~` model table's row that no extension licenses, so the
  answer changed with the optimizer off. A covered lookup now drops its
  preservation past a left an earlier join thinned. What is left there is
  3 single shapes and 2 hand-built unit CTEs. Seam 41 closes the 3: a
  relation's `~` stamped on a scan no longer reads as the scan lacking
  values (a rowset of the subset side's own key pairs INNER), and a left
  joined onto the lead need not cover the right itself. q44's `equal join`
  of two rank rowsets was an optimizer overreach: a rowset boundary is
  complete for its own handle, not for the domain EQUAL merges it into,
  and under ties the optimizer's narrowing dropped a rank. The optimizer
  now refuses that shortcut on an EQUAL or `union join` key, as the
  planner does, and q44 keeps the planner's RIGHT join. The directional
  half is closed: its 2 remaining firings are hand-built CTEs. Seam 42
  plans hackernews adhoc05, which the census had put among the
  optimizer-built joins: a gate a consumer applies above the merge now
  narrows the gated join as the merge's own WHERE does
  (`ConsumerProofs.atoms`), and a gated join onto INNER-equated lefts
  reads its lead, both ways. A filtered read is within an unfiltered read
  of the same table (`_within_stream`), the gap seam 36 named, which
  narrows 24 law and dashboard plans the optimizer never narrowed. The
  rule now fires 17 times over the whole suite. Seam 43 plans law 4104 on
  both models: a join onto a group of the source's own gated rows drops
  only rows the gate drops (`_regroups_own_rows`), which also narrows
  compositions law 30, a LEFT the optimizer never narrowed. The rule now
  fires 15 times. Seam 44 plans 152426 on both models: a lookup INNER a
  gated group drops no row a filter over the rows keeps when that filter is
  null-rejecting on a column only the group provides
  (`_padding_rejected`), and a source not emitting a key binds none of
  it. A merge whose consumers, re-resolved over it, stop pairing on one key
  narrows on the keys they still reject instead of being barred from the
  consumer channel (`consumer_proofs._capped`). Seam 45 plans the two
  split-key firings (`test_derived_key_domain`'s absent-key query, both
  twins). Re-traced, the LEFT was never past the gate's INNER. The walk
  joins the rows LEFT onto a count grouped from the rows the gate keeps,
  and `_gated_twins` refused two things: a gate reading an aggregate by
  the rows' own key (`count(customer_id) by status`, `_determined_within`),
  and a COUNT, whose padding reads 0, not NULL (`_null_rejecting` now
  takes `zero_rejections`). That also subsumes seam 38's
  `_narrow_late_gated`, which is deleted: it changed no join over the whole
  suite once the walk narrows 11884 itself. The rule fires 13
  times. Most is its own post-multi-node work (hand-built CTEs, and the
  optimizer-built joins of `test_where_clause_inputs` and 260615). The
  planner's debt was 185880 and filters law 326039 on both models. Seam
  46 plans 326039: the gated rows were grouped from a merge that joined
  the per-`tree_form` count INNER, null-safely, so each of their keys, the
  NULL one included, is one it matched (`_joined_within`), though the
  WHERE passes the count's 0 padding. The rule fires 11 times. 10 are its
  own post-multi-node work (7 hand-built CTEs in
  `test_value_set_join_upgrade`, `test_where_clause_inputs`, and 260615 on
  both models). The one planner firing left is 185880 (summary): an
  undeclared summary cover, a model fact no planner proof supplies. The
  planner half of 2.1 is closed (the grain-pin item below is seam 50).
- `SimplifyNullSafeJoins` (`null_safe_join.py`) is closed as a
  post-multi-node rule (seam 32). Its premise, stale `NULLABLE` modifiers
  from join types that change after planning, does not hold: of the 112 keys
  it strips (82 tests), 2 sit on a join planned FULL; on 7 the planned
  merge's own WHERE held the proof. The rest read a WHERE that predicate
  pushdown or a parent collapse put on a CTE after planning. Do not move it
  into the planner.
- The grain-pin render is settled by seam 50: the render was right and the
  planner was not. A pinned value is evaluated on the select's row, so its
  fallback fires on a row padded on its anchors (the `grain_pin` docstring,
  and the row pins `test_grain_pin`, `test_two_fact_derivations` and
  `test_forked_with_status`). Seam 28 had read it as NULL-strict on its
  anchors, and a WHERE over a pin then dropped rows the unfiltered select
  shows it on. The planner now reads a pin's NULL-strictness through its
  expression only. Seam 51 closed its residual (the forked user-3 row under
  `where order_status is not null`): a pinned value restates where a region
  domain's rows join back, and an aggregate the atom's own value reads never
  takes the atom on its input. It also fixed a WHERE over an aggregate-derived
  value on `main` since before 0.3.400 (`select user_id, order_status where
  order_status = 'LATER'` returned `(1, 'FIRST')`).
- **Closed by seam 52: an unpinned value absent on an extension row.**
  `select user_id, order_status` in the forked model shows user 3 with a NULL
  `order_status`, but `where order_status is null` kept the padded plan and
  evaluated the CASE over the LEFT-joined padding, whose ELSE fired. A
  row-stream value reading a row the region lacks is computed on the solid
  rows (`solid_groups`) and is NULL on the extension row whatever else it
  reads, so `_filters_region_domain` restates it at the join back
  (`_reads_absent_rows`, which subsumes `reads_rows_only` there). A pinned
  value's anchors are not its reads, and a pinned value past a span with a
  value-NULL member keeps the padded plan (`test_padded_null_pairing`).
- **Closed by seam 54: a CASE over a window.** `rank_flag <- case when
  amt_rank = 1 ... else 'rest' end` is a pinned CASE, so the extension row
  shows its ELSE, filtered or not (the decision this item asked for). Three
  defects are fixed: a row key the WHERE's merge hides reaches the window's
  grouping (`_show_hidden`); FINAL's passthrough fold no longer re-derives a
  window in a sibling (`_crosses_unsourced_barrier`); and over a region
  domain the atom also filters the select-phase windows' input
  (`_window_hosts`). The navigation shortcut is gone: a WHERE over a lead or
  lag drops rows before the window reads its neighbours, as for every other
  window and aggregate; HAVING tests the value shown.

## 3. 2.7 symmetric coverage (optional, 0 firings today)

`outputs_with_scoped_join_mates` (`v4_node_generators/aggregate.py`) is
generator-agnostic and wired into `gen_aggregate` and the ROOT generator
(`v4_node_generators/root.py`). Wire it into `gen_basic` / `gen_filter` /
`gen_window` only if a test shape needs it. Nothing fires today.

## 4. Grouping sets as a relational TVF (every keyed read landed)

Multi-level grouping is written as a call, `rollup((select ...), keys)`
(`cube`, `grouping_sets`), and lowers to a one-arm TVF (`RollupSelectLineage`,
`gen_rollup_select`): named (`with r as rollup(...)`), inline
(`from rollup(...) -> (names) select ...`), or spread into a query
(`select *rollup(...)`), which hydrates to a select over an anonymous rowset's
handles, shown under the arm's names through `SelectStatement.labels` exactly
as a signed spread is (no authored/planned statement pair). The `by rollup|cube|grouping sets`
select clause is gone: it still parses, to raise a migration error. Every read
of a keyed rollup is of new key and property concepts, so nothing above the arm
tracks grouping-set padding. Below the planner the pass is the group's:
`GroupNode` decides its `BuildGroupingSets` once and the datasource, CTE,
renderer and optimizer read that, never an aggregate's mode. The arm is
pure: windows, scalars over measures, HAVING, ORDER BY and LIMIT are lifted
into a select over its relation (`rollup_lift.py`), and the arm is planned
as a standard select: no aggregate carries a grouping mode. The pass is the
select's, `BuildEnvironment.grouping` on the arm's build environment, and
every reader asks `BuildEnvironment.pass_of`. The readers were ablated one by
one (seam 10, seventh slice, of `docs/query_gen_simplification_audit_2026_10.md`):
14 of 28 toggles are deleted. Each of the 12 sites kept names a test or a set of
plans that moves without it: 7 for rows, 5 for plan size (the other two toggles
were unions of kept sites). The plan-size half's
lead, `_fold_rollup_key_dims`, is closed (audit, seam 100): without it 10 law
reads lose a 32-character alias and 4 plans gain a CTE, a join or a regroup.
Do not re-ablate the others without a new premise.

Gate any change here with `tests/engine/test_duckdb_rollup_tvf_laws.py`
(rowset reads against the statement) and
`tests/engine/test_duckdb_rollup_statement_laws.py` (the statement against
DuckDB): the suite's own rollup-in-rowset coverage is about twenty tests and
passed two render defects the laws caught.

## 5. Seam 1: extension rows as a first-class row source (re-measured)

The one large item left: about 2,000 lines across `region_domains.py`,
`extent_ownership.py`, `region_reads.py` and the extent-free plumbing. The
ranked owner election that blocked it is gone (seam 66), and seam 67
harvested what read the routing past the merge.

**Where it stands after seam 76.** Nothing is ranked, and there is one sink
rule. Each elected span is owned by its domain or leaf, or where its sources'
copies meet (`_meet`): the first exposer that is or reads every ROOT exposer
of the span. Seam 76 retired the completion owner (`_completion_owner`, seam
64) into the meet. Over the extent tests the election census before it read
4,683 elections: 3,075 with a holder, 1,031 with a completion sink, 1,037
with a meet, 156 with an unowned span. The rest of this paragraph is seam 66's
census. The 39 elections the order still ranked after seam
65 split 27 met and 12 unowned (two row streams nothing reads together:
`test_derived_key_domain`'s statement-wide gates, `test_scalar_aggregate_over_region`,
`test_row_preserving_grain_invariant`'s tpc-h query). An unowned span is padded
by each branch, as one no group exposes is. No plan moved. The meet also
replaced seam 65's sink rule (131 tests): it names the group where the copies
first meet, the sink the group below every exposer, and the groups between
them padded too. One statement moves (an INNER where a LEFT was), rows green.
Seam 66 found `_completion_owner` would not fold into the meet (three
unnest-filter laws lose rows); seam 76 traced those to the extent-free join
typing and folded it. `election_census_plugin` lists each election's `met`
and `unowned` spans, with the shape and exposers of the unowned.

What seam 1 needs next:

- **The unowned spans (closed, seam 74).** Each is a PADDED absence-test
  gate seam 73 kept: two independent row streams pad it (the statement's,
  and the WHERE's own scan). A domain there is larger, so they stay.
- **The dimension-chain laws' presence (closed, seam 75).** No xfails
  remain: the aircraftless-model law asserts the model's row, the
  unflown-tail law the tail's. Seam 75 measured a fold re-sourcing its
  sink's row stream under its own scope as a candidate cause and found it
  not needed; do not land it without a draw it decides.
- **The plumbing (seam 67 harvested the dead half).** Every consumer of the
  routing was ablated alone (audit, seam 67). Past the merge nothing reads it
  now. What is left fails rows alone, so it is a redesign, not a harvest:
  - the routing's inputs to the merge: `SpanScope.extent_free` in source
    planning (33 law failures), source search's partial exclusion and
    network build's promotion (10 and 16, seam 71), select-merge's
    promotion (rows green, 104 plans both ways), the join typing's own
    `extent_free_spans`, `MergeNode._extent_free_partials` (the
    columns it marks with a span come off the keyspace, seam 68, and the
    spans it carries them for off the group's own absence, seam 70; the
    election feeds it only `suppressed_for`), the domain read's widening of
    its solid parents' scope (17 plans grow by two joins without it, seam 72)
    and an absent reader's solid-slice test (`absent - asked.scope.extent_free`,
    68 plans both ways, seam 72). `QueryDatasource.extent_free_spans` is
    gone (seam 72: a preserving join is identity on its own);
  - `_without_completion_lookups` in the election (54 plans grow without
    it, seam 81; `padded_elsewhere` and the unpadded spans are gone);
  - every `region_reads` term (`filtered_beside`, `fed_gate`, the held and
    `zero_on_empty` terms of `evaluated_over_region`, the unfed narrowing
    of `restated_over_region`).

  Seam 81 re-took the map after seams 77 to 80 (audit, seam 81): every
  `region_reads` term, `_slice_scope` and `_absent_witness_spans` still
  fails rows alone, an OWN domain's holding fails 157 tests, and the
  sinks' holding fails a row and moves 110 plans. Seam 73's map (each
  alone, after seam 72) holds for the rest; read both before re-ablating
  any of these. Its two plan-size leads are closed
  (seam 74): select-merge's promotion saved CTEs only through a stale set
  feeder pushdown left behind (fixed); with that gone, dropping it grows
  10 statements and shrinks 2. `_side_facts`' clearing of inherited
  padding is the rule: without it gcat's RIGHT join turns FULL.

  The carried channel is closed. Seam 68 took its per-address map (the
  keyspace answers which columns ride a span, `Keyspace.carried_on`) and
  seam 70 its span set: every declined span carries but those the group's
  own grouping's absence declines (`SpanScope.absent`). What the election
  still feeds the merge is the extent-free set itself (`suppressed_for`),
  and since seam 72 that is a rule over the owner's kind, not a stored set:
  a holder (a domain, or since seam 82 a leaf) and its readers extend, a sink (completion join
  or meet) and its feeders do. A span with both (`padded_elsewhere`:
  `order_id`, the customer domain's span and the key `returns` completes
  `lines` on) now says so, two owners on one key, rather than a sink the
  holder overwrote. Dropping that term lost the unordered customer's row
  at seam 70; after seams 77 to 80 it moves no plan, and seam 81 deleted
  it. The next cut is the merge side:
  what `extent_free` decides in source search and join typing, each of
  which fails rows alone (seam 71's map), so it is a redesign of how a
  merge learns it is off the owner's line, not a deletion. Seam 77 took
  the join typing's half: extent-free and undemanded keys are one rule.
  Measured there and not to re-try without a new premise: promoting
  extent-free `~` bindings at the scan (4,300 typings go INNER, peer FULLs
  lost) and reading `unextended` in `_side_facts` (17 row failures). Seam
  78 took source search's half: network build and select merge promote
  `declined`, which retired the search's `partial_ok` channel, and the
  merge's demanded domains already leave out `unextended`, which retired
  `JoinFacts.unextended_keys`. Measured there and load-bearing: dropping
  `_complete_partial_requested`'s `declined` filter (45 row failures) and
  the undemanded spans' removal from the demanded domains (25). Seam 79
  found the carriers' own span marks were not another group's rows: the
  merge's partial marks and the rowset's handed-over regions read
  `declined` with no plan moved. Seam 80 then split the scope by reason
  instead of by reader: `held` (rows another group holds) and
  `unextended` (rows no one makes for this scope, a group's absent spans
  included), with `declined` their union. Every reader that meant "another
  group holds these rows" reads `held`: `carries` (less `unextended`),
  `_side_facts`' held spans and inherited padding, and join typing's
  `held_keys`. A group's absence is typed as an undemanded region is,
  through the demanded domains. Measured there, each alone over the extent
  files: `_side_facts` on `held` (both terms), join typing on `declined` (rows
  green, but gcat's authored `test_join_discovery_two` fails: an authored
  relation must still type an undemanded span) and on `held` with absence
  left out of the demanded domains (9 row failures). So the scope is now
  the carrier seam 73 named; what is left of seam 1 is making the held rows
  a source the merge joins (the region domain as a leaf) rather than a span
  set the merge reads, and that is the election and `region_domains`.
  Seam 81 did that for the two bucketless kinds whose rows one group
  already holds: the ROW_STREAM and BOUNDARY leaves route nothing, and the
  cover reads them (`ExtentOwnership.leaves`). An OWN domain is a ROOT leaf
  already, and its holding is what a leaf's is: its spans held from every
  group off its line (157 failures without), which seam 81 measured free
  for a bucketless leaf. Seam 82 therefore went the other way: a leaf is a
  holder, found as the lone source the meet names for a region with rows of
  its own, so every group holding a region's rows is routed one way. What
  is left of the election is the sinks: completion-kept and base-region
  completion spans (a complete source's rows, so a lookup reading the
  stream must hold them, or it completes its partial source again), and
  the copies two sources pad (dropping the meet there loses a row:
  `TWO_REGIONS`' padded bucket pairs with the value-NULL bucket's sum).
  The next cut is that multi-source meet.

The history, seam 55 on (whole suite, laws included):

- 2,175 elections (1,183 tests) rank an owner for some span (1,616 after
  seams 56 and 57).
- 1,932 of them (997 tests) rank only **completions**: a span of an
  extension region a completion alone keeps, or of the base region
  (`returns` beside `lines`). They have no rows of their own, so a region
  leaf cannot hold them. Their padding is load-bearing
  (`test_completion_keeps_its_padding_beside_a_domain_on_its_span`); taking
  them out of the election fails it and moves nothing over the
  dimension-chain laws.
- 243 (188 tests) rank a span of a region with rows of its own whose domain
  has no bucket: ROW_STREAM, BOUNDARY, RELATION, PADDED. Naming these leaves
  is the half the audit originally described.
- A domain's span is ranked too when it also pads where a region without a
  domain needs it (`padded_elsewhere`): the domain overwrites the ranked
  owner in `owner_by_span`, but the owner's ancestors keep their permission
  to pad. A census reading `owner_by_span` alone misses these, and an
  ablation judged that way passed the joint rule, which decides 7
  `join_matrix` plans.

Seam 56 took the base-region completions out of the election
(`Keyspace.base_only_completes`): a row their padding keeps is a row of the
complete source every branch holds, so each branch pads them. 509 elections
(234 tests) stop ranking and 1,113 lose a span; 1,666 still rank. The span
still counts as a member held (taking it out of the exposed spans breaks the
completion pin). A region kept only by a completion keeps its owner: padding
it in every branch is row-correct but grows 41 plans by a CTE and a join.

The rank's terms each decide some plan (most downstream; the statement's row
stream over a WHERE scan, for rows; members held, for plan size in
`test_unnest_filter_laws`), and so does the joint rule. The exposed-span count
decided none and is gone.

Seam 57 made the rank structural. "Most downstream" is the exposers' own
order (how many other exposers a group reads), not its ancestor count. A
region domain outranks the row stream beside it, so the id decides no plan
(reversed, it moves none). A lookup (a ROOT group only FINAL reads) no longer
owns a completion-kept span (`Keyspace.completion_kept_spans`): it completed
its partial source against the complete one, where FINAL left-joins the bare
partial source. A span only lookups expose is padded nowhere
(`ExtentOwnership.unpadded`). 50 elections stop ranking; 1,616 still do,
1,373 of them a completion-kept span.

What is measured about the rest of the completion-kept spans (seam 57's
"What did not work"): padding them everywhere grows 41 plans; suppressing
them everywhere loses rows (a row-stream merge stops padding); permitting
every non-lookup group grows plans where two sibling aggregates both pad. So
such a span needs one padder among the groups that are not lookups, and when
those groups form a chain the exposer order picks it without a count.

Seam 58 made the election a partial order (`_ExposerOrder`,
`ELECTION_STEPS`). Downstream is inclusion of the exposers each group reads,
members held is inclusion of the spans each holds, and a group that is or
reads a region domain outranks one that does not. Nothing counts, and the id
moves no plan (reversed: 21 elections, 0 plans). Each step and the joint rule
still decide plans when dropped (downstream 1,311 elections, members 214,
row stream 4, domain 1, the joint rule 9 plans, all larger). The domain
step's one plan was a row bug: a per-flight sum beside `max(seats)` summed
the padding's seats under a NULL flight (`test_extent_owner_partial_order`).

Seam 59 gave the dimension-chain law its extension rows. A `group ... by`
whose values are all undefined on a live region is extent-free for its spans
(`absent_spans`). Where its ROOT parent emits one of its `by` keys NULL by
padding (`_pads_keys`), it reads a slice of that parent planned under the
parent's scope less those spans (`_slice_scope`), even when it prunes
nothing: grouped over the padding it made
one NULL group of every extension member's values, which the reader paired
back null-safely. That held with an owner (seam 58's lead) and without one
(no group holds `model_code`, so every branch padded its own copy). An
aggregate stays as it was: its row on the region is the region's own.
`test_an_aircraftless_model_adds_no_flight_values` holds the values over 600
draws, each with the unflown model (`main` fails 66, the branch 10, all
strict xfails of defects `main` shares).

Seam 64 closed the completion half. A completion-kept span has no rows of
its own: every row is the complete source's, and its padding is the partial
source's join onto them. So it is owned where that join is
(`_completion_owner`): the exposer reading every other (true of 371 of the
387 such elections in the two laws that hold most of them), else the top
reading a column only the partial source binds (`Completion.supplies`), else
the top reading the span off a source binding it. Before, the id decided 16
of them. No plan moved (suite, corpus, fuzzer).

Seam 65 retired the twin and sink elections. No row moved; 44 plans did
(41 dimension-chain laws and 3 pins), 35 smaller and 9 larger by CTEs, joins
or length:

- **Twin regions share their domain.** A domain is built from its spans'
  dimension, so it holds every region those spans keep apart
  (`Keyspace.regions_of`). The twin was read as a region without a domain,
  so its spans were ranked as `padded_elsewhere`. Two OWN domains for twins
  share a bucket id and were feared to overwrite each other: across the
  dimension-chain laws the 52 such pairs have identical members, so they are
  one domain.
- **A sink owns its span** (`_sink`, `ExtentOwnership.sunk`). Where one
  exposer reads every other, the downstream step already picked it without a
  count. A domain's span padded elsewhere is sunk among its other exposers.
- **Two steps deleted.** Once those were out, the members and domain steps
  decided no election in the suite, alone or together.

What is left of seam 1:

- **Twin regions (closed by seam 65 in the election; the naming remains).** The dimension-chain keyspace can hold `{model_code}` and
  `{model_code, tail_num}`, both `~[model_code, tail_num]`. Three facts:
  - A domain is named by its spans (`Keyspace.region_of`, five call sites),
    which gives the first. A domain built for the second is read as the
    first's, and the second is ranked as a region without a domain
    (`padded_elsewhere`).
  - Two OWN domains for twins share one bucket id (`extent:<spans>`), so the
    second overwrites the first in `buckets` (2 of 272 unflown-tail seeds).
  - Carrying each domain's own region (`GroupBucket.extent_region`) fixes
    the naming but grows 26 dimension-chain plans (rows green) and retires
    no ranking: the other twin is then the one ranked.

  Seam 65 wrote the rule down: one domain holds both regions' rows. The
  election reads it (`regions_of`). The other four `region_of` call sites
  (the domain feed, span carrying, condition placement) still name the first
  twin. They decide the domain's own wiring, not ownership, so they were left;
  moving them is what grew the 26 plans.

- **Closed by seam 60: a unique property's span.** A lookup now enters a
  source through a unique property of its grain key that it holds `~`
  (`flight.tail_num: ~tail_num` enters `aircraft (aircraft_id, tail_num)`),
  so the tail no flight names is a region's row. An extent-free merge keeps the fact side over a span's
  dimension (`_extent_free_join`), and a per-flight slice leaves out the `~`
  the absent regions' witnesses bind (`Region.witness_spans`). The unflown
  tail is a law now (600 draws; `main` fails 118, seam 60 the 28 peer-bound
  draws seam 61 closed).
- **Closed by seam 61: peer bindings.** Where every source binding a key binds
  it `~` (the model table and the aircraft both `~model_code`), a binder's own
  `~` no longer keeps its rows out of a region (`_peer_bound`,
  `_extension_spans`), but only where a `group ... by` value is absent on them
  (`_absent_grouping`): the README's `select aircraft.model.name, count` keeps
  its 3-CTE plan. A lookup also enters a source binding a peer key through a
  unique property held whole (`_entry`), the only path carrying the key onto
  the flights. `PEER_BOUND_TAIL` and `PEER_BOUND_MODEL` are gone (62 strict
  xfails), and the unit pins pass.
- **Closed by seam 62: a twice-padded unflown model.** FINAL paired the
  count, the model attributes and `max(seats)` on `tail_num`, which
  determines `model_code` on every flight and is absent on the unflown
  model's row. The model's row showed twice, and the tailless flight took its
  attributes. Where a live region lacks a pairing key and holds a key the
  pairing implies, that key pairs too (`join_plan._keyed_apart`). The absent
  key then pairs null-safely where both sides pad it for one span
  (`_padded_alike`), so FD pruning keeps the present key.
- **Closed by seam 62: flight groups dropped beside `max(seats)`.** The
  handoff's trace was one step downstream of the cause. FINAL right-joined the
  model table onto the `max(seats)` groups, then joined the count on
  `model_code`, which both earlier sides carry. `reduce_concept_pairs` kept
  the pair read off the model table, which that RIGHT join had padded. Its
  INNER equality rejected the value-NULL models' groups,
  `narrow_joins_read_by_inner` narrowed the RIGHT to INNER, and the consumer
  proofs then narrowed the `max(seats)` input's own join. A left that an
  earlier join of the merge pads now comes after every other left holding
  the key (`_padded_before`), so the unpadded one speaks for both.
- **Closed by seam 68: an unregioned twice-padded model** (seed 526 of the
  unaircrafted-model law). Every binding of `model_code` is `~` and no
  `group ... by` reads it, so seam 61's gate built no region, and FINAL
  paired the two aggregates' padded copies of the model's row on a
  `tail_num` both padded. A peer-bound region is now also built where the
  aggregates split on it (`keyspace_regions._split_aggregates`: one's arguments held
  on the row, another's not). Seam 62's FINAL definedness test was not
  needed, and the seed-220 pin seam 63 traced to a re-anchored row stream
  passes since seams 63-67. Seam 69 narrowed the gate to the defect's
  shape: the region is built only where the aggregates pair on a key absent
  on the row that the held aggregate reaches without the other's rows
  (`tail_num` off the aircraft; `_reached_without`). Paired on a key the row
  holds, or one only the flights reach, the base plan pairs the copies
  already, and seam 68's region there only grew it (45 plans).
- **Which extension rows show (closed, seams 74 and 75).** The laws assert
  presence now: a select showing a model attribute shows the aircraftless
  model (seam 74, its last seeds seam 75), and one showing `tail_num` shows
  the unflown tail (seam 75).
- **A region leaf per bucketless domain (seam 63 landed the first half).**
  The election reads each region's `DomainKind`
  (`elect_extent_owners(bucketless=...)`). The scope's row stream owns a
  ROW_STREAM region, and the rowset boundary a BOUNDARY one
  (`_region_leaves`). Each owns the region's spans as a domain group does:
  readers extend, and nothing ranks it. Where the kind names more than one
  exposer, or none, the span stays elected. FINAL's cover takes a span off a
  leaf's reader where one is a candidate (`elect_cover`). Over the 212
  tests with a bucketless domain, ranked spans of those regions fall from
  257 to 113: ROW_STREAM 86 to 0, BOUNDARY 66 to 8. RELATION (18) and
  PADDED (87) are still ranked:
  - A RELATION leaf (the row stream or the boundary) grows two
    `test_rowset_declared_join_pairing` plans by 2 CTEs each, because the
    union machinery builds those rows. Look there for its owner.
  - PADDED means the padded plan stands in for the domain, so it has no
    leaf until it is modelled.
  - The 8 BOUNDARY spans are a base key (`local.customer_id`, under a
    `subset join` to a rowset). Its exposers are the row stream, a WHERE
    scan and pinned BASICs. No rowset exposes it, so the boundary cannot
    be its leaf.

  Seam 66 owns every span left there by the meet, or leaves it unowned.

  Closed by seam 67: a region with an OWN domain in one scope and a
  bucketless one in another no longer arises with a leaf (twins share their
  domain since seam 65), so the exclusion that kept it from `_region_leaves`
  is gone. Applied now, seam 63's first cut (the leaf owning the span too)
  moves no plan.

  Closed by seam 82: the leaf is the meet that reads no other exposer, for a
  region with rows of its own, not the group a bucketless `DomainKind`
  names. That is the same group for ROW_STREAM and BOUNDARY, and also the
  lone source of a RELATION or PADDED region; a RELATION whose copies meet
  past every source stays sunk.

  Closed by seam 83: where several sources pad a region (a RELATION whose
  copies meet past every source, a PADDED region the WHERE scans too), the
  statement's row stream holds it, and nothing is sunk.

## Closed: do not re-chase

Verified during the audit, kept here only so the next pass does not re-open
them.

- **The review's three "known gaps" are fixed**, each pinned by a DuckDB row
  test: ORDER BY CASE/comparison over an unprojected leaf
  (`_scalar_order_leaves` walks CASE arms and comparisons;
  `tests/engine/test_duckdb_order_by_case_unprojected_leaf.py`);
  `narrow_keyless_joins` ignoring the explicit left after a keyed or unnest
  join; scoped joins on expression keys between rowsets consumed through
  projection wrappers (`_widen_merge_join_keys` second pass carries the
  unprojected expression mates;
  `tests/engine/test_duckdb_scoped_join_expression_keys_through_wrappers.py`).
  That mate rule must stay restricted to BASIC-over-rowset-handle members:
  environment `merge` declarations fold into the same key groups, and
  widening those re-plans hackernews adhoc05 and breaks the canonical
  collision merge test.

- **2.6 site B** (`source_planning` bridge merge, 57 relocations) is not a
  construction-time decision: `InlineDatasource` runs before pushdown and
  refuses a filtered root scan unless sole-consumer and all-INNER, so
  planner-hosted scan atoms split scans that are inlined today (75 statements
  changed, 6 new errors in the prototype). The other 30 are union-arm
  pushes/prunes that belong in the optimizer.
- **Not deletable, pinned by a named test**:
  `strategy_builder._hide_final_only_grain_keys` (multiselect align NULL
  padding, `test_v4_nested_select_parity::test_multiselect_arm_limit_applies`;
  `HideUnusedConcepts` does not cover it); the `_elide_passthrough_tree` pass
  (`test_non_benchmark_queries::test_or_membership_with_projected_aggregate`,
  `::test_membership_in_having_auto_concept_renders_valid_subselect`) AND the
  per-group `_elide_single_parent_passthrough` call in the build loop, which is
  not redundant with that pass: consumers copy a group's node as it is built, so
  a passthrough the tree pass would later collapse is already the shared parent
  two consumers regroup over
  (`test_duckdb_fuzzer_regressions::test_union_arm_partition_with_optional_fk_sibling`).
  Nor do the two collapse into one call: the publish seam needs one level, the
  tree pass is recursive and separately pinned, and calling the recursive form
  at the seam renders identical SQL for 2.6x the walk (9282 vs 3558 helper
  calls on the corpus, same 6 collapses). Also the
  second existence-attach loop (new errors on ds:query08, adhoc01,
  adhoc01_imports); `value_set_join_upgrade._upgrade_to_inner` (live under 46
  tests).
- **Corpus-silent but pinned elsewhere**, so a coverage- or corpus-only argument
  for deleting them is void: LOGICAL `resolve_alternatives` and hub helpers,
  `_fold_rollup_key_dims`, `_bound_column_components`, `group_rules._lineage_layers`,
  `partition_roots` single-row arms, `_post_aggregation_producers`, the
  `source_planning` `_plan_*` family, `then where` stage labels, `_seed_cover`,
  `_fold_covered_contributors`, `_carry_order_by_concepts`, `_bridge_pseudonyms`;
  PHYSICAL `gen_multiselect`, `gen_union`, `gen_subselect`, `gen_recursive`,
  `_interpose_limit_node`, the `condition_utility` predicates, `validate_stack`,
  `select_merge_node`'s `covered_conditions` retry; OPTIMIZED `JoinHoist`,
  `_push_having_into_group_parent`, `UnionDimPushdown`, `_narrow_directionally`,
  `OrderInnerJoinsFirst`, `StripRedundantNotNull`,
  `_optimization_visit_order`, `lower_full_joins` (MySQL only); RENDER
  `_canonical_render_siblings`, `_aggregate_collapse_safe`,
  `_render_expression_membership_exists`, `_constant_output_group_by_fallback`,
  the `base_alias` / `source_address` fallback chains.
- **Wrong stage, now one owner each.** COUNT to `coalesce(..., 0)`: the
  source decides it (`QueryDatasource.zero_filled`, seam 12 of the audit)
  and the CTE, renderer and pushdown read it. Do not move the decision back
  into the CTE: an optimizer that changes a CTE's grouping re-decides it
  through `CTE.regroup`, and that is the only place the CTE recomputes it.
  Outer-join key, multi-source and join-key COALESCE: `CTE.column_reads`
  decides which parent columns a key reads and `coalesced_key_groups` which
  ON pairs coalesce (seam 13); the renderer only formats them. These stay
  CTE-level on purpose: the optimizer changes join types after planning,
  and an outer join's key class is a fact about the final joins.
- **`_narrow_directionally` is closed as planner debt (seams 39-41)**: the
  handoff's "448 planner FULLs in 59 statements" is stale. Over the whole
  suite it fires twice, both on hand-built CTEs; see 2.1 above. An EQUAL
  key is one identity, not one value set: no rowset boundary proves it
  complete (seam 41's tied ranks).
