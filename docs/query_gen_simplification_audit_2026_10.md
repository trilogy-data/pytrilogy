# Query-generation simplification audit (2026-10)

Scope: `trilogy/core/processing`, `trilogy/core/optimizations`,
`query_processor.py`, `dialect/base.py`. Five axes were audited in parallel
against `main` c9a96ac66, each with the same method: instrument every
candidate site, count corpus firings (204 statements over `tests/modeling`,
`tests/engine`, `tests/complex`, `tests/discovery`), ablate, diff the rendered
SQL, run the pinning test files, and run the fuzzer. A site landed only when
the ablation was byte-identical or every moved statement was row-verified,
the pins stayed green and the fuzzer stayed 260/260.

Two invariants framed the audit:

1. The engine trusts the model. A declared fact (`~`, `?`, grain, `merge`,
   `complete where`) is true; code that re-verifies one from physical
   evidence or stays conservative in case the declaration lies is a
   deletion candidate.
2. A rowset is an opaque row source with a declared grain. A rowset branch
   that restates what a ROOT scan or an AGGREGATE barrier already gets from
   the generic rule is a deletion candidate.

## Status: closed (2026-12)

The audit is finished. Seams 1 to 246 below are its record, kept so the next
reader does not re-measure what is already measured; nothing in it is open.

**What it left.**
- **One owner per decision.** The planner, the optimizer, the SQL renderer,
  the build and execute models and the parser's semantic tier are cut into
  modules by the question each answers (seams 122 to 235), and no function on
  the query path in `trilogy/core`, `trilogy/parsing` or the dialects' query
  rendering is over 100 lines (seams 202 to 244). 100 lines is the cutoff: a
  function under it is not a lead.
- **Layering held by tests** (`tests/core/test_model_layering.py`): no model
  imports the planner, `trilogy/core` imports only the parser's leaves and runs
  no executor, and the optimizer reads the dialect layer only through
  `optimizations/render_probe`.

**Kept on purpose, each measured.**
- **Seam 1's three clauses** (`fed_gate`, `_lookup_spans`, `_slice_scope`):
  re-ablated after the structural work (seam 246), each still fails rows or
  grows plans `main` answers. Each decides when the padded rows, or a
  parent's own, are the cheaper or the only right source; removing one needs
  a rule that answers that question in its place.
- **The optimizer's render probes** (seam 245): a base dialect on purpose, so
  no planning decision depends on the target engine.
- **The other upward reads** (seam 241): the plan trace's display renderer,
  `Address.static_arg_tokens` (the IO contract's spelling) and
  `Environment`'s parse entry points are entry points or debug tooling.

**Before re-opening any of it**, read the seam that measured it and run the
gate at the end of this file; `Closed: do not re-chase` lists the sites a
corpus-only argument gets wrong.

## What landed

| axis | files | lines | corpus effect |
|---|---|---|---|
| domain graph consumers | 9 | +105 / -312 | byte-identical |
| nullability | 6 | +58 / -63 | 6 tpc_ds statements smaller (5 fewer `is not distinct from`, 2 fewer `coalesce(count, 0)`), rows verified |
| partial bindings and region domains | 8 | +15 / -241 | byte-identical |
| rowset discovery | 2 | +41 / -231 | q54 INNER JOIN operand order, rows identical |
| rowset assembly | 5 | +34 / -262 | byte-identical |
| follow-up review | 12 | +172 / -231 | byte-identical (206 statements incl. tpc_ds aggregates) |

Per-axis detail:

**Domain graph.** The PROPERTY-beside-its-keys prune in `reduce_concept_pairs`
was a special case of the FD-closure prune (every one of its 16 corpus firings
was also FD-pruned). `_concept_covers_grain` and the two
`grain_satisfied_by_pregrain` fast paths were implied by the coverage test
after them. The `_relative_key_subset` proof family in
`value_set_join_upgrade` never fired; with it went the `subset_join_map` and
`scoped_canonical` parameters threaded through four functions. Two
model-distrust guards are gone: `_authoritative_scan` evidence no longer
requires an EQUAL declaration (a binding without `~` declares the full
domain), and a resolved EQUAL at a rowset boundary is accepted whether
declared or structural (`DomainGraph.declared_equal` deleted; a new join
matrix cell pins the self-filtered rowset anchor). `scoped_join_key_groups` is
a property over `domain_graph.join_key_groups()` instead of a copied field.

**Nullability.** `find_nullable_concepts` marked a join's right side nullable
whenever the join was keyed on a nullable column; only outer-join padding
introduces NULLs, so that was a pure over-approximation. Intrinsic and
argument-propagated nullability are now stamped once at the producer
(`with_propagated_nulls` at the four resolve sites) and `side_nullable` is a
single stamp lookup. Of the five NULL provenances (`value`, `extent`, `guest`,
`span`, `rollup`), only `extent` ever decides a join type on the corpus, but
each of the others has engine row pins and none is deletable.

**Partial bindings.** `membership_complete_grain_keys`,
`SelectNode.complete_proofs` and the `exempt` argument of `scan_stamps` were
superseded by `partial_bridging.decide_heal` (0 corpus, 0 pin firings). The
`deep_extent_free_spans` subtraction in `MergeNode._join_proofs` was dead. The
rowset-content term in `get_node_joins`' host test restated the boundary's own
stamp. The `solid_groups` subtraction in `elect_extent_owners` restated what
`feed_region_domains_to_present_scalars` already decides. The three
`scan_partial_addresses` readers agree on every shared key (27 of 27).

**Rowset discovery.** `_relation_crosses_rowset_boundary` tests the row-shape
barrier derivations instead of rowset lineage. `_scoped_group_sides` keys by
namespace. The ancestor-rowset clause of `_constraint_crosses_rowset` was
subsumed by the boundary clause. The licensed-only grain override in
`_add_rowset_handle_relations`, the collapsed-origin rowset skip, the
`keys`/select-grain lookup in `_lineage_pinned_grain`, the rowset exclusion
and authored-relation pin in `_final_merge_grain`,
`_final_gate_rowset_base_keys`, `gate_pair_keys`, the FINAL-deferred rowset
filter exposure and the rowset carried-spans capability are deleted.

**Rowset assembly.** Three generic facts cover almost every rowset branch in
assembly: a handle is a leaf whose value exists only on its own boundary; a
boundary is a row source with its own grain; a rowset-side scoped-join member
is partial by relation, not by binding. Sites that only restated one of them
are gone: `_relation_licenses_handle` and the mangled body-local guards in
`_carry_join_keys` and the FINAL preserve-key carry (`_synthesizes_handle`
already refuses to compute a handle a scan does not carry),
`_rowset_base_join_keys` and the FINAL gate widening on rowset base keys,
`_drop_unadvertised_rowset_handles`, the ROWSET-only filters on completion
contributors and ROOT preserve keys, the region-domain RowsetNode skip, the
ROWSET exemption from `satisfiable_outputs`, the ROWSET host deferral under
a global merge and the ROOT-mate-via-keys lookup in condition placement, the
body-WHERE exemption from the disconnected-gate error, the `MergeNode`
rowset/TVF `force_group` carve-out, the "ROWSET stamps are not genuine" test
in `_genuine_partial_stamp`, and the handle-content term in `_extent_free`.

**Follow-up review.** Argument-null propagation is folded once in
`QueryDatasource._fold_inferred_nullables`, beside intrinsic nullability,
instead of at four node resolve sites. `partition_rowsets`,
`partition_constants` and `partition_unions` share one scope-keyed rule
(`_partition_by_scope`; seam 9 below, first half). `_upstream_concepts` no
longer splices a rowset's `derived_concepts` in: a handle is a leaf.
`output_rowset_grain_keys` lost its last callers in the assembly axis.

**Bugs the veto probe found** (all present on `main`; pinned by
`test_outer_padding_null_not_a_value.py::test_address_only_rows_stay_their_own`,
corpus byte-identical). Hand-built variants of the q30 shape turned up three
defects in how an address-only region (an address no customer has) is read:

- `_pairs_region_padding` read every join's padding, including the padding
  the current join itself adds, so two FULL-joined value-NULL aggregates
  paired null-safely with the padded addresses (`(2, NULL, 15, 50)`). It now
  reads only the joins before the one it types.
- A region's `reach` included spans absent on its rows: the address-only
  region listed `cust_sk`, so a `cust_sk` output counted as carried there
  and a WHERE on `state` manufactured `(NULL, NULL)` rows. `Region.own_reach`
  is the reach of the spans present on the rows (or valued by a coalescing
  relation); a region is demanded through an output only when its rows hold
  one (`Keyspace.carries_output`).
- `evaluated_over_region` let an aggregate grouped by an absent span read the
  region, so `count(ret_id) by cust_sk` folded the address-only rows into the
  unknown-customer group. It now asks whether the grouping key is HELD there
  (`Keyspace.held_on`); `reach` keeps grouping a region's rows under the
  absent span's NULL for aggregates that do count it (`count(addr_sk) by
  cust_sk`).

## Not deletable (corpus-silent, unit-pinned)

Check this register before calling anything here dead. Each entry fired in
zero corpus statements or was corpus-identical under ablation, and a named
pin caught the ablation.

Domain graph:
- `_complete_values` passthrough recursion: a 1:1 rename CTE carries its
  parent's completeness. `tests/test_scoped_derived_rowset_join_matrix.py::test_composite_mixed_key_subset_join_should_not_widen`.
- `_complete_values` BASIC/ROWSET lineage transfer: a derived key's domain is
  the image of its inputs. `tests/join_matrix/test_composite_matrix.py::test_composite_key_join[plain_derived-subset]`.
- `scoped_partial_derived`: a `subset join f(x) = y` has no column binding to
  carry `~`; this set is the only carrier. 7 join-matrix cells
  (`test_two_source_single_key[derived-subset-*]`, `test_three_way_derived_key[subset-*]`).
- Stamp heuristics beside `_proven_subset_of`: a `~` binding is a population
  fact on ONE address, which a two-concept domain edge cannot express
  (graph proves 10 of 69 evidence hits, stamps 59).

Nullability:
- `get_modifiers` asymmetric-provenance veto: zero firings across the
  corpus, fuzzer and suites once q30's own plan stopped reaching it, yet a
  padded address beside an unknown-customer NULL group pairs without it
  (`test_outer_padding_null_not_a_value.py::test_padded_key_does_not_pair_with_a_value_null_group`,
  4 cells). The clearest case of a corpus gap reading as dead code.
- `guest_padded`: `tests/engine/test_duckdb_rowset_null_group_rejoin.py`.
- `rollup_padded` and the `rollup_padding` join rule: six engine tests in
  `test_duckdb.py`, `test_duckdb_fuzzer_regressions.py`,
  `test_duckdb_rollup_rowset_binding.py`. Re-ablated behind the TVF (seam 10,
  seventh slice): the rule and `_null_alike`'s term still hold a pin each;
  the keyless guard's exclusion is gone.
- `span_padding` modifier path: four engine tests. Its type-rule branch in
  `_nullable_join` is reached by its unit pin alone (instrumented over 3,044
  engine, join matrix and processing tests): a side that span-pads a key
  normally carries it partial and routes to `_partial_domain_join` first.
  Kept until that is proven, not merely unobserved.
- `_pairs_region_padding`: `tests/engine/test_padded_null_pairing.py`.
- `value_nullables` as a fact distinct from `nullables`: 26 engine tests flip
  LEFT/RIGHT to FULL without it.
- `extent_nullables`: the only provenance that decides on the corpus (q51,
  q98, tpc_h adhoc07). `test_multi_fact_nullable_fk_extent.py`.
- `nulls_are_values` "no carriers" branch: reachable (127 calls, 20
  statements) and correct; it is the self-computed-derivation case, not
  conservatism. The comment was the defect.

Partial bindings and region domains:
- Resolve-time partial stamp recompute in `SelectNode`: covers scans widened
  after construction (2 plans move without it). DESIGN: re-stamp on output
  widening would make the construction stamp authoritative.
- `partial_binding_sources` rowset fallback: `test_duckdb_rowset_null_group_rejoin.py::test_unsold_item_counts_no_lines`.
- `_extent_free_join` both-sides branch and `_partial_domain_join` host
  branch: 8 plans move, 2 row failures each.
- `_partial_domain_join` fact-to-dimension grain anchor: deleted by seam 77.
  An undemanded `~` key is typed by the one rule for keys a merge does not
  extend (`_unextended_join`), and its pins
  (`tests/engine/test_duckdb_partial_key_assembly.py::test_forked_full_column_set`,
  tpc_h adhoc03) stay green.
- `absence_atoms`: `tests/generators/test_condition_routing.py`; an `x is
  null` atom over a `~` scan's own column must stay a merge-level test.
- `split_carried_only_row_streams`, `detach_final_span_domain_producers`,
  `carry_region_spans` condition-scan loop, `Keyspace.unread_spans`,
  null-member domains: 8, 21, 1 (`FULL JOIN on 1=1`), 5 and 5 row failures
  respectively; pins in `test_derived_key_domain*.py`,
  `test_padded_null_pairing.py`, `test_unmodelled_regions.py`,
  `test_rowset_unread_region.py`, `test_null_member_domain_filtered.py`.
- `DomainKind.BOUNDARY`: a rowset boundary already padded the region in its
  body; building an OWN domain beside it pads twice (15 row pins). The other
  non-OWN kinds are trace-only labels (DESIGN below).

Rowset discovery:
- `partition_rowsets` (one bucket per rowset, keyed by scope not label):
  6 corpus statements break outright under the default rule; 11 pins under
  label keying.
- The presence-probe and multiselect-output `rowset_name` tags: 21 and 1
  pins (`test_duckdb_rowset.py::test_tvf_union_order_by_grouped_away_column`).
- `_constraint_crosses_rowset` boundary clause and ROWSET as a D0 barrier:
  q29 replans, q64 cycles or doubles its CTE count, q77 errors.
- `_add_rowset_handle_relations` RELATION edges: 9 pins.
- `_rowset_relation_keys`, `_arg_rowset_populations`, the scan-advertisable
  rowset exclusion, the `_walk_aggregate_grain_inputs` ROWSET leaf, the
  scoped grain-identity cluster (`BuildEnvironment.rowset_row_identity`,
  `_rowset_local_grain_identity`, `_aggregate_authored_grain`): 1 to 5 pins
  each; q64 goes from 8 to 16 CTEs without the grain-identity cluster.
- `RowsetWitness` sources in the keyspace: 24 pins, 0 corpus moves.
- `island_rowsets_for_connectivity`: q29 reports disconnected without it.
- `_unsourced_relation_mates` SUBSET-anchor request: 0 corpus firings, but a
  demanded raw `~` member stays partial without its anchor rowset
  (`test_filtered_rowset_anchor.py::test_filtered_rowset_anchor_subset_join_narrows`).
- `join_plan.row_identity` returning the merge axes for a ROWSET (was
  `_group_final_grain_contribution`): q44, q46 and q68 gain a redundant
  `GROUP BY` without it.

Rowset assembly:
- Two rowset boundaries flowing straight to FINAL defer their WHERE to FINAL
  (`rowset_final_groups`): a derived-key union join leaks next-year-only rows
  (`test_independent_rowset_matrix.py::test_union_join_derived_key_filtered_on_derived_side`).
- A handle is computable only on its own boundary: 3 row pins. Was
  `_synthesizes_handle`, an after-the-fact refusal; now the leaf rule and
  `projection.renders_at` (seam 3).
- The passthrough fold veto for a rowset-bearing side, the partial stamps on
  keys carried onto a rowset-bearing parent and on a licensed handle over a
  coalescing scan, rowset islanding and the bridge-rowset diagnosis, the
  boundary-handles-first ordering, and the region-domain dedup over a
  boundary: 1 to 13 red pins each.
- Condition placement: the ROWSET host deferral with a non-FINAL consumer,
  own-side keys by rowset identity, and the active-relation survival and
  FINAL routing of ROWSET hosts: q77 moves and 2 to 28 pins go red.
- Optimizer: the unbound-rowset-rename and aggregate-arg re-exposure fold
  vetoes in `collapse_single_parent`: 1 to 20 row pins each. (The
  subset-anchor-boundary veto and `value_set_join_upgrade` were deleted in
  seam 92.)
- `resolve_rowset` obligations: subset-source and owned-span partial stamps,
  presence-probe and derived outer-relation member materialization,
  undemanded pseudonym handles, the multiselect align grain, coalesced
  content re-exposure and nullability through handle content: 1 to 54 row
  pins each; dropping the pseudonym handles also raises 5 keyless-join
  errors.
- `query_processor`: ORDER BY on a non-projected rowset measure carried as
  hidden grain (1 pin).

## Design seams (not built unless marked landed)

Ranked by lines a seam would free, across the axes. Status as of seam 2's
ninth slice: 3, 4, 6 and 7 landed (6 smaller than estimated, its planner half
folded into 2), 5 landed its ownership half, 2 landed its plan-time EQUAL,
`~`-subset, graph-subset, twin, unnested-element, recursion-walk, per-key
subset and rule-B proofs, decided NULL membership and retired its first
optimizer helper, `_unnested_parent`, and the recursion-seed branch (the
optimizer rule's firings over the non-law suite: 912 before the first slice,
796 after it, 522 after the second, 407 after the third, 377 after the
fourth, 299 after the fifth, most of that drop refusals of unsound
narrowings, 256 after the sixth, measured from 324 once the null-group
matrix joined the suite, 101 after the seventh, from 255, 53 after the
eighth, 46 after the ninth and 35 after the tenth, measured from 40; the eleventh deleted the nine proof branches of the rule the planner already owns, moving no firing; over the whole suite, laws included, its CTE
rewrites fell from 1,045 to 496 in the fourth) and lost its per-side origin premise, 8 closed,
9 closed (seams 99, 102, 103), 10 landed every keyed read (rowset, subquery, statement), the group-owned grouping sets below the planner, a pure arm (step (a)), a standard arm whose pass is the select's, with the per-aggregate mode deleted (step (b)), and the reader ablation (step (c): 14 of 28 sites deleted, the rest pinned to a row or plan-size test); 11 landed its first slice, 12 landed (the zero-filled COUNT owned by its source) and 13 landed (one owner for a coalesced key read), 14 landed (the planner narrows on its own WHERE: `UpgradeJoinOnGuards` flips 1,539 to 1,080), 15 landed its first slice (the planner narrows on its consumers' filters: 1,059 to 608); 2 closed in seam 92 (the planner proves the last key-set narrowings and
`UpgradeOuterFromKeySetEquivalence` is deleted); 1 remains, and holds nearly
all of the estimated lines. Seam 94 retired its re-scan mark: a row stream
reads the holder's built node. Seams 96 to 98 took the election down to
its holders (lookups a fact of the group, relation-only a span rule), the
slice down to the witness's `~`, and nine set terms a new census found
idle; four clauses remain, each with a named row or plan. Seam 99 gave a
handle's rowset one owner (seam 9's tag half, as a name), seam 100 closed
seam 10's last plan-size lead as measured, and seam 101 took the one
unreachable fallback a census of the newer code found. Seams 102 and 103
closed seam 9: a handle's content has one owner, and a node's and a group's
boundary is a field decided once. Seams 104 to 106 gave one owner each to
the condition questions asked in two or more places (a null test, a value
at zero, the sets a condition reads, what holds on an absent group, what a
condition proves non-null), moved the environment's functional
dependencies and authored key groups below the planner, and harvested the
exact twins an AST scan found: the physical layer no longer imports the
planner, and the planner's in-function imports fall from 36 to 11, all of
them its own recursion or a type. Seam 107 measured seam 104's kept case: the costlier plan is the cover's (a lone gate's group supplies a key it must bridge back), `main` takes it for `= 3` too, and no rule over gate groups fixes it without growing other plans. Seams 108 to 111 gave the sub-graph label and the source-search node names one owner each, folded the near twins a statement-level scan found, and took the last strays (an ablation switch, two in-function imports and two stdlib ones). Seam 112 closed seam 107's lead: the cost was the FINAL's bridge, a ROOT joined at row grain where its keys' lookup would do, and with it gone seam 104's kept case lands. Seam 113 censused the cover's ten rank terms (every one decides) and narrowed the one seam 107 suspected. Seam 114 corrected the status the last PRs carried forward. Seam 115 retired seam 1's `relation_only` clause (a region of pairing keys alone gets no domain, so the election subtracts nothing), seam 116 fixed a planner error on `main` by asking `fed_gate` of the selected values too, and seam 117 re-measured the clauses left (`fed_gate`, `_lookup_spans`, `_slice_scope`). Seam 118 re-ran the decision census over the whole suite (seam 117's caution does not reproduce), seam 119 deleted the two arms it found construction rules out (the bridge's datasource gap-fill and a condition-routing tail), seam 120 typed a strategy node's parents as `QueryDatasource`s (seam 117's lead) and seam 121 gave a conjunction's atoms and a key's lookup grain one owner each. Seams 122 to 126, 128 to 133, 134 to 137, 138 to 143, 144 to 149 and 150 to 155 split the planner's, the optimizer's and the SQL renderer's longest decision functions into owned steps, and seam 127 recorded that #1302 closed seam 126's order-dependent plan. Seams 156 to 160 did the same for the planner's five longest modules: `strategy_builder`, `join_resolution`, `group_graph`, `condition_placement` and `concept_graph` (27,894 lines) are now 42 modules, one per stage step, none over 1,614 lines. Seams 161 to 171 took the next eleven (`source_planning`, `concept_strategies_v4`, `group_rules`, `join_plan`, `root_partition`, `join_order`, `grain_utility`, `discovery_utility`, `final_merge`, `group_graph_sets`, `final_assembly`; 19,833 lines) the same way: 58 modules, none over 809 lines, with `source_planning`'s recursion kept whole in one. Seams 172 to 184 took the rest of the 1,000-line tier and the audit's own `query_processor.py` (13 modules, 16,954 lines) the same way: 64 modules, none over 868 lines, `condition_utility`'s flat library split by the question it answers. Seams 185 to 188 took the audit's last two long modules, `dialect/base.py` and `merge_node` (5,963 lines), each mostly one class: the top-level names moved beside their readers, and each class became a linear chain of layer classes (`BaseDialect` over eight, `MergeNode` over four), none over 755 lines. Seams 189 to 194 took the query-generation models the planner reads (`domain_graph`, `build`, `execute`, `plan_trace_model`; 11,484 lines): `DomainGraph` and `Factory` became layer chains, the plan trace's records moved out, and a runtime-only call graph moved `execute`'s and `build`'s leaves, leaving each one runtime cycle (2,449 and 2,023 lines) that only a design change splits. Seams 195 to 201 made those design changes and cut the models into the `build/` and `execute/` packages. Seams 202 to 210 took the query-generation tier the structural cut had left: `having_normalization` and `scope_diagnostics` as packages, and the last eleven functions over 100 lines (the `Factory`, the join scope, the reference graph's aggregate prune, `QueryDatasource.__add__`, and the author concept's derivation and select grain). Seams 211 and 212 broke the author model's runtime cycle (each question the concept asked of its expressions is now its lineage's, or a function's above it) and cut the model into the `author/` package, which ends the structural phase. Seams 213 to 220 took the tail seam 212 named and the model tier's reads of the planner: the environment and datasource models and the function registry are packages cut by domain (`Environment` a chain of layers over its fields), what a built condition says and what a built environment's bindings determine sit in `models/build/` below the models that read them, and no module of `trilogy/core/models` imports the planner (`tests/core/test_model_layering.py`). Seams 221 to 235 took the lead seam 220 named and the parser's semantic tier: `parsing/common.py` is `core/construction/`, the parts of it that read only the author model (the grain reduction, the nested-window walks, a virtual concept's name, the membership rewrites) are `models/author/`'s, `trilogy/core` imports only the parser's leaves, the select finalizer is a package, and no function on the query path in `trilogy/core` or the parser's concept, select, rowset and set-op rules is over 100 lines. Seams 236 to 244 took the parser's and the validator's last functions over 100 lines (the datasource declaration, an environment's render, the backends' error diagnosis, an import's hydration, a datasource's validation), moved validation to the execution layer so `trilogy/core` runs no executor, and split the query path's 84-to-100-line tier (28 functions) into owned steps. The length cutoff is 100 lines: nothing under it is a lead. Seam 245 gave the optimizer's render probes one module (`optimizations/render_probe`, the optimizer's one read of the dialect layer) and kept them a base dialect's by design, so what remains is seam 1. Seam 246 re-ablated its three clauses after seams 118 to 245: each still fails rows or grows plans, so none is a cut without a rule in its place. Seam 1 was re-measured: its blocker is the ranked owner
election, not the padded fallback.

1. **Extension rows as a first-class row source** (about 2,100 lines:
   `region_domains.py`, `extent_ownership.py`, `region_reads.py`, the
   `SpanScope` carriers, `_extent_free_*` stamps and joins). The keyspace
   already names each region; a region with rows of its own as a ROOT-like
   leaf would collapse the owner election, the extent-free suppression and
   the held-span join contract into "a leaf joins on its key, preserving the
   leaf". Blocked by the padded-plan fallback every region row pin protects.

   Re-measured (`local_scripts/sql_ab/domain_kind_plugin.py`, non-law suite,
   14,400 tests) the premise is half right:
   - **The padded fallback is small.** Of 1,927 region-domain decisions,
     1,681 (907 tests) are already OWN: the region IS a ROOT-like leaf.
     PADDED is 89 decisions in 55 tests, all targeted pins: a ROLLUP key (19
     tests), a MATERIALIZED aggregate over the region (5), and a gate no host
     filters the region's rows by (31).
   - **The ranked election is the blocker.** Of 1,743 extent elections, 1,440
     elect only domains; 303 (208 tests) still rank an owner. They serve
     BOUNDARY (45 tests), ROW_STREAM (22), RELATION (5) and PADDED (53)
     regions, and in 70 tests a base-region completion (`live_completes`)
     with no domain at all. Deleting the election needs each of those to
     name its own leaf first, the completions included.
   - **Nothing in the plumbing is dead.** Branch coverage over the whole
     suite (48,200 tests, laws included) leaves 2 of 243 statements in
     `region_domains.py`, 0 of 82 in `extent_ownership.py` and 2 of 60 in
     `region_reads.py` unreached; dropping the extent-free carried spans
     alone fails 6 region row pins. The seam is a redesign, not a harvest.
   - **Re-measured over the whole suite (seam 55).** 89% of the ranking
     elections rank only completions (a partial source beside the one holding all its
     rows), which have no rows of their own for a leaf to hold; 11% (243
     elections, 188 tests) rank a span of a bucketless region domain. Naming the region
     leaves alone does not retire the election: a completion must first name
     where the complete source's rows join it.
   - **Seam 64 named it.** A completion-kept span is owned where its partial
     source joins (`_completion_owner`), without a rank. Ranking elections
     fall from 1,733 to 340, and all but one of the rest are spans of a
     region with rows of its own.
   - **Seam 65 took most of the rest.** Twin regions share their domain, and
     a span one exposer reads every other of is owned by that sink. Ranking
     elections fall from 340 to 39, and the order loses its members and
     domain steps.
   - **Seam 66 deleted the order.** A span is owned where its sources'
     copies meet, which also replaces the sink; one whose sources nothing
     reads together has no owner. Nothing is ranked.
   - **Seam 67 harvested the readers past the merge.** Each consumer of the
     routing was ablated alone: the optimizer's veto, the WHERE-population
     and boundary-carry tests, the coalesced-key proof and the cover's
     carried fallback go (the last takes 33 plans down a CTE and a join);
     what is left fails rows alone.
   - **Seam 68 retired the carried channel.** The keyspace says what an
     extension row carries; the election supplies only the spans a domain
     holds. It also closed seed 526: a split aggregate builds its
     peer-bound region.
   - **Seam 69 narrowed seam 68's region to the defect's shape**, which
     takes back the 45 plans it grew.
   - **Seam 72 made the owner's kind the permission rule.** A holder's
     readers extend and a sink's feeders do, read off the group graph, so
     the stored `permitted` sets go; and extent routing leaves source
     identity, so two groupings of one padded join share its CTE.
   - **Seam 73 re-ablated every seam-1 term after seam 72** (none is
     free) and kept a fed gate's padded plan only beside an absence test,
     which takes 14 statements down 36 CTEs and 24 joins.
   - **Seam 77 began the merge side.** A key a merge does not extend (a
     span another group owns, a span of an undemanded region, a key it
     never emits) is typed by one rule; the grain anchor is gone.
   - **Seam 78 took source search's half.** A fact's `~` column on a span
     the group does not extend, for either reason, binds as fully as the
     read needs: one promotion (`declined`), and the `partial_ok` channel
     and `JoinFacts.unextended_keys` are gone.
   - **Seam 79 moved the carriers' own span marks onto `declined`.** The
     merge's partial marks, the rowset's handed-over regions and the
     solid-slice test read it, and join typing reads the merge's scope.
     What still reads `extent_free` alone is the four places a group reads
     another group's rows (`carries`, `_side_facts`' held spans and
     inherited padding, `JoinFacts.extent_free_keys`), each load-bearing.
   - **Seam 80 gave those four a set of their own.** `SpanScope` holds
     `held` (another group, or the reading plan, holds the span's rows) and
     `unextended` (no row of the region is the scope's to make: undemanded,
     or absent on the group's grouping). `extent_free`, `absent` and
     `owned` are gone, and the four read `held`. What is left of seam 1 is
     the region's held rows as a leaf the merge joins, not a set it reads.
   - **Seam 81 made the bucketless regions leaves.** The row stream or
     boundary holding a ROW_STREAM or BOUNDARY region's rows is a leaf the
     cover reads, and nothing routes its spans; the region domains are the
     only holders. `padded_elsewhere` and the unpadded spans go. An OWN
     domain's holding and the sinks still route (each fails rows alone).
   - **Seam 82 found the leaves by the meet.** A span whose copies meet at
     an exposer reading no other is padded by that one group; where its
     region has rows of its own, the lone source holds them as a domain
     does. That names the ROW_STREAM and BOUNDARY leaves without their
     `DomainKind`, and makes the lone source of a RELATION or PADDED region
     a leaf too. Leaves are holders: their readers extend and every other
     group holds the span. The sinks are the completions and the copies two
     sources pad.
   - **Seam 83 retired the meet.** A region with rows of its own and no
     domain is held by its lone source or, among several, the statement's
     row stream; a completion is padded by each of its sources alone, and
     its readers pair on solid keys. `_meet` and `ExtentOwnership.sinks` are
     gone: every owner is a holder, and a completion has sources, not an
     owner.
   - **Seam 84 re-ablated the carriers after seam 83.** Of the terms seams
     73, 80 and 81 measured, only the solid merge's held domain spans are
     free (5,664 firings, no plan); every other term fails rows alone, as
     before. `ExtentOwnership.unowned` (read by nothing) is gone, and a
     group's scope is made in one place. The harvest is done: the rest of
     seam 1 is the domain as a leaf the merge joins.
   - **Seam 85 began the redesign: a holder is a leaf its readers read.**
     A region domain and a lone source are one kind of holder (group to
     spans). A group's scope reads the holders at or above it and holds
     every other holder's span; the election's held set is only the
     completion spans a group is no source of. `extends` and `held_from`
     are gone. The domain's holding was already its join back: at every
     merge but a membership set's FINAL, the domains the election held
     were exactly those the node did not read.
   - **Seam 86 put the completions on the same read.** A group reading a
     completion's source reads its copy, as a holder's readers do; a scan
     reads only the copy it pads. The election routes no held set
     (`padded_elsewhere` is gone), and the scope keeps one: `held`. Domains
     sharing a span each hold it.
   - **Seam 87 took completions out of the election.** A completion's rows
     are a complete source's, so whatever pads one holds every member, and
     no group holds its span. A lookup FINAL joins onto a source's rows makes
     no row of it (`ExtentOwnership.lookups`, read as `unextended`). The
     election is the holders alone, and `held` means one thing: another
     group holds the region's rows.
   - **Seam 88 read the holders off the built leaves.** A lone source's node
     is stamped with the spans it holds, as a domain's is, and a group holds
     every holder span that neither it nor a parent node it is built from
     carries (`region_reads`); a domain builds under the plan's scope, as
     before. Nothing reads the group graph for extent routing any more
     (`ExtentOwnership.reads` and `unread` are gone); the election names
     the leaves and the built plan says who reads them.
   - **Seam 89 read the holder off a merge's sides.** A holder span a group
     reads through a parent is extended only by a merge that joins the
     holder's rows: a side carrying its stamp (`region_reads`) or binding
     the span whole, which is a re-scan of the holder's table (the row
     stream's `customers` beside its WHERE's probe). Anywhere else in the
     group the merge holds it (`merge_node.joined_scope`). No plan moved.
     Re-measured after it: every carrier still fails rows alone, and
     neither seam 87's `_side_facts` on the plan's half nor seam 88's slice
     on `unextended` is free once the suite capture reads it (5 and 79
     dimension-chain plans move).
2. **Plan-time narrowing (first half landed; no per-side origin node
   needed).** The estimate was about 520 lines of `value_set_join_upgrade.py`
   plus `scoped_partial_derived` and the `JoinScope` registries, gated on a
   per-side origin node for the same-address arbitrations the planner could
   not decide. A firing census of `UpgradeOuterFromKeySetEquivalence` over
   the whole suite (912 firings in the 14,400 non-law tests, 1,478 in the
   33,800 law tests) re-measured that premise.
   - **The origin arbitration was dead.** `_side_origins` (a `getattr` walk of
     a side's CTE chain for `origin_address` stamps) took part in one firing
     across the whole suite (`test_double_partial_key_join_order`), and that
     firing's SQL is identical without it: another pair decides it. It is
     deleted. A same-address pair now narrows only on a genuine one-sided `~`
     stamp (`_genuine_partial_stamp`). So a per-side origin node is not what
     blocks seam 2.
   - **The planner proves EQUAL completeness (seam 6's leftover).** An EQUAL
     key (`merge a into b`, `merge equal`, `equal join`) between two sides
     that each carry its whole domain (`SideFacts.complete_equal`:
     `complete_key_domain`, through BASIC lineage) is typed like any other
     key, not FULL by the `full_join_keys` rule. The optimizer's EQUAL
     upgrades fell from 332 to 216 firings and its total from 912 to 813.
     The plans narrow where the optimizer never could after the FULL had
     shaped them. Over the suite SQL capture, about 990 FULL JOINs became
     LEFT, RIGHT or INNER and about 100 key coalesces went, across 827 moved
     statements, every one under a row oracle that stayed green (mostly
     `test_relation_rollup_laws`, `tree_reporting` dashboards and fixtures).
     `test_equal_join_plan_time_completeness.py` pins it (red on `main`).

   Not landed:
   - **An unnest of complete lists is not complete at plan time.** Landed
     in the seventh slice, below: the first cut's owner loss was the
     one-binding rule reading an unnest as a projection of its owner's `~`.
   - **`scoped_partial_derived` is not a graph query.** Recomputed from
     `domain_graph.subset_sources()`, the collapsed endpoints and the build
     concepts' derivations, it disagreed with the Factory's set in 80 suite
     tests in both directions (rowset outputs, unnest endpoints, namespaced
     merges). It carries author-time facts the build environment no longer
     holds, so it stays until the Factory hands those over.
   - **The rest of the optimizer rule.** What it still proves needs the
     rendered plan: twin groups over one filter chain (`keyset_equiv`), a
     recursion seed, a parent every join keeps (`joined_complete`), and
     conditions the optimizer itself pushed. These remain seam 2's open half.
     (Closed in seam 92: the planner proves the last 5 statements and the
     rule is deleted.)

   **Second slice (landed): the planner proves subset completeness.** A
   firing census (`local_scripts/sql_ab/upgrade_census_plugin.py`, proof
   helpers that held per firing) put 796 firings over the non-law suite in
   four classes: a declared subset into a rowset at its own boundary (193), a
   one-sided `~` stamp beside a complete authoritative scan (about 160), an
   unnest of complete lists (153, left in the optimizer above) and twin key
   sets over one filter chain (88). The first two are knowable while
   planning, and the walk now drops the subset side's preservation itself
   (`join_resolution._narrow_covered`):
   - `JoinFacts.covered` names each (sub, sup, key) where `sub` binds the key
     `~` and never NULL, `sup` binds it completely and carries every value
     of it (`complete_key_domain`, through BASIC lineage, and with
     `rowset_boundaries` a rowset's boundary for its own handles), and the
     domain graph puts sub's spelling within sup's (SUBSET or EQUAL: two
     rowsets subset-joined to one anchor share a canonical key, not a
     subset).
   - A join narrows only when that pair is its whole ON clause (a second
     left's equality can still drop a covered row:
     `test_property_hop_alignment_matrix::test_member_unprojected_cross_side_grain`)
     and the covering side's rows are all still in the stream (`_intact`).
     A FULL-declared key keeps both sides (`test_join_merge_parity`'s
     `yoy_independent_rowsets`): a rowset's handle is complete for itself,
     not for a domain an EQUAL declaration merges it into, so the boundary
     rule stays out of `complete_equal`.
   - `_extent_free_join`'s own "the other side carries the span's whole
     domain" INNER and `SideFacts.complete_spans` are gone: they were this
     proof restricted to extent-free spans.

   Firings fell from 796 to 522 (rowset boundary 193 to 77, `~` stamp about
   160 to 109). What is left of both classes is a multi-left join, a covering
   side an earlier join thinned, or a side whose completeness only the
   optimizer's rewrites show (`joined_complete`). No optimizer helper reached
   0, so none is deleted. `test_subset_join_plan_time_completeness.py` pins
   both shapes with the optimizer rule stubbed (red on `main`).

   Gates, against `ca275e3`: suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`,
   48,494 statements, laws included) moved the join shape of 199 tests
   (FULL -71, RIGHT -40, INNER -14, LEFT +190 across their statements; the
   rest of the textual moves are worktree paths and xdist CTE naming), each
   under a row oracle that stayed green, mostly
   `test_dimension_chain_oracle_laws`, `tree_reporting` dashboards,
   `test_rank_beside_partial_merge` and `test_rule_soundness_laws`. Where a
   narrowed INNER now precedes a RIGHT the walk re-seeds
   (`_preserved_past_inner`) and the join reads LEFT from the preserved
   side. Corpus (209 statements): 2 moved, q72's key read off its dimension
   and tpc-h adhoc07's INNER chain reordered. Fuzzer 522/522; the suite
   fails the same 25 tests as `main`.

   **Third slice (landed): graph-related subsets, and a covered join thins
   nothing.** The 522 firings left after the second slice
   (`local_scripts/sql_ab/upgrade_census_plugin.py`, re-run on `3694067`)
   held 65 rowset-boundary narrowings and about 50 `_proven_subset_of` ones
   the planner missed for three reasons, each now closed:
   - **Subset evidence without a `~`.** `JoinFacts.covered` asked the subset
     side to bind its key `~`. The optimizer also accepts a domain-graph
     relation between two distinct concepts: an unfiltered rowset over its
     anchor (`with b as select id, ...` beside `id`) is EQUAL to it, so the
     anchor's rows all have a partner on the rowset's boundary. A side now
     qualifies by either; one concept bound complete on both sides still
     does not (`test_dim_peel_composite_grain_axis`: the dimension keeps the
     member a `?` fact lacks).
   - **A relation stamp is not a coverage fact.** A `subset join r.k = k`
     stamps `r.k` `~` on every read of it, the rowset boundary included, so
     `complete_key_domain` refused the boundary that carries every value of
     its own handle. A stamp at a declared subset end (`subset_sources`,
     as the optimizer's `_own_coverage_partial` reads it) now defers to the
     read's leaves and joins; a leaf's own `~` and an extent-free boundary
     still refuse.
   - **Both sides, and the stream after.** `_narrow_covered` drops each
     covered side's preservation, not only the first (two sides each
     carrying the other's domain join INNER), and records it on the join
     (`matched_left`/`matched_right`, carried onto `Join`). `_intact`,
     `preserved_sources` and `_narrowed_sources` read the record: an INNER
     the proof typed drops no row of a covered side, so the covering side's
     rows stay intact for the next join and its outputs are not stamped
     partial. Without the last, the INNER beside the relation-stamped
     rowset stamped the customers partial and a later join typed INNER on
     it, losing the customer with no order
     (`test_rowset_declared_join_pairing`).

   Firings fell from 522 to 407: rowset boundary 65 to 17 (8 of them
   `union join` vetoes the planner leaves alone, the rest nullable keys,
   multi-left and multi-key joins), and the joins those narrowings fed.
   No helper reached 0. What remains: the unnest of complete lists (153,
   kept in the optimizer), twin key sets over one filter chain (about 90),
   value-NULL `~?` keys a null-safe pair matches (57, all
   `test_padded_null_pairing`), and multi-left or thinned-stream joins.
   `test_subset_join_plan_time_completeness.py::test_unfiltered_rowsets_beside_their_anchor_are_typed_inner`
   pins the graph case with the optimizer rule stubbed (red on `main`).

   Gates, against `3694067`: suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`,
   laws included, 49,899 tests) moved the distinct join shapes of 63 tests
   (FULL -35, RIGHT -2, LEFT +3, INNER +37; the rest of the textual moves
   are worktree paths and statement counts under xdist), each under a row
   oracle that stayed green: `test_partial_lookup_fallback_oracle_laws`
   (28), `test_rank_beside_partial_merge` (25),
   `test_class_value_beside_partial_lookups`, `test_rowset_declared_join_pairing`,
   `test_unmodelled_regions`, `test_rowset`. The one move with no row oracle,
   gcat `test_full_join_issue_2` (no local data), narrows a payload FULL to
   LEFT because `launch_info` binds `LV_Type: ~vehicle.name` beside the
   complete `lv_info`: every launch keeps its vehicle row, so the vehicles'
   stream carries every launch. Corpus (205 statements): 0 moved. The suite
   fails the same 25 tests as `main` (credential-bound and
   `the_look::test_wrapped_aggregate_with_dependent_by_grain`). Fuzzer
   522/522.

   **Fourth slice (landed): twins.** The optimizer's equivalence upgrade
   (`_pair_key_sets_equivalent`) reads two sides as one key set when each is
   complete on it: twin rollups, two facts each binding a key complete, two
   aggregates by a dimension attribute. `JoinFacts.covered` refused that
   shape (one concept, no `~`, bound complete on both sides), so the planner
   left it FULL or LEFT for the optimizer. Now two reads of one concept that
   each carry every value of it (`_carries_every_value`) cover each other
   (`_twins`) when they NULL it alike (`_null_alike`): on no row, or only as
   a value on both, which the pair already matches null-safely
   (`get_modifiers`). Guest, rollup and span padding are not values: a
   span-padded `pstatus` beside order 100's value-NULL group typed INNER
   loses cat's row
   (`test_derived_key_domain::test_where_beside_a_region_fed_output_aggregate_filters_the_rows`).
   A side that NULLs the key beside one that never does still keeps its
   preservation (`test_dim_peel_composite_grain_axis`).

   Census over the non-law suite: 407 to 377 (twins 82 to 56; the rest are
   twins over a filter chain, which `complete_key_domain` refuses, and
   multi-left or later joins). Over the whole suite, laws included, the
   rule's CTE rewrites fell from 1,045 (645 tests) to 496 (359), and the
   rules that cleaned up after its late INNERs with it:
   `DropIdentityGroup` 220 to 53, `SimplifyNullSafeJoins` 203 to 121,
   `PrunePreservedJoinKeys` 1,280 to 878, `UpgradeJoinOnGuards` 3,704 to
   3,487, `OrderInnerJoinsFirst` 589 to 446. Neither the upgrade nor
   `DropIdentityGroup` fires on any shape of the rule-soundness model now
   (2,000 random queries and the regressions, both addressings), so their
   `test_rule_fires_and_keeps_rows` cells are gone; both still fire under
   other row oracles. `test_subset_join_plan_time_completeness.py::test_twin_reads_of_one_complete_key_are_typed_inner`
   pins a value-NULL twin with the rule stubbed (red on `main`).

   Gates, against `8033411`: suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`,
   laws included) moved the join shape of 437 tests whose statement count
   held (INNER +726, LEFT -710, FULL -42, RIGHT -34: 60 fewer joins), each
   under a row oracle that stayed green, mostly
   `test_global_fallback_oracle_laws` (115), `test_oracle_spellings_laws`
   (55), `test_fixed_aggregate_select_laws` (36),
   `test_oracle_expressions_laws` (33), `test_rank_beside_partial_merge`
   (20); the moved plans are smaller or equal, except below. Corpus (209
   statements): 1 moved, tpc-h q09's INNER chain reordered. The suite fails
   the same 25 tests as `main`. Fuzzer 522/522.

   Open, found by the gates:
   - **Six `test_dimension_chain_oracle_laws` plans grow** (269, 299, 324,
     350, 533, 560: 3 to 5 CTEs, `sum(group(seats) by id)` regroups by
     `(id, seats)` and joins back on `id`). All three sides now join INNER,
     so the walk keeps its stated order and starts from the aircraft; on
     `main` a RIGHT after an INNER re-seeded it at the flight
     (`_preserved_past_inner`), and the plan folded the group. The joined
     pregrain is the same on both, so the regroup is decided elsewhere in
     the group's assembly. `DropIdentityGroup` can drop the GROUP BY with an
     orientation-free walk over INNER joins (prototyped), but not the
     self-join it leaves; the fix belongs where the walk's orientation
     reaches the group, not in the optimizer. Rows are right.
   - **Is NULL a member of a complete domain?** Decided in the fifth
     slice: no.

   **Fifth slice (landed): a NULL group is no value of a complete key's
   domain.** The question above had a row-level answer. With orders holding
   a NULL customer and visits none, `select cust_id, sum(amount),
   sum(pages)` dropped the NULL-customer order: the fourth slice's planner
   twin typed the join INNER null-safe, and so did the optimizer's
   equivalence upgrade on its own. Three shapes lost rows on `main`, each
   now pinned in `test_subset_join_plan_time_completeness.py` (red on
   `main`): the twin above (planner and optimizer), a `~?` subset side
   beside a complete `?` read (`_pair_fully_matches`'s null-safe arm
   narrowed FULL to LEFT, losing the subset side's NULL row), and two facts
   whose undated rows NULL a derived year over one shared date dimension
   (`_pair_key_sets_equivalent`: `year + 1` lost the undated store tickets
   whenever web had none).

   A complete binding says the side carries every value of the key's
   domain. Whether it also holds a NULL group is data, so null-safe equality
   may find that group no partner. The rule, in both stages:
   - Two reads of one key whose NULL groups are those of the same rows
     (`same_rows`: the same leaf tables through the same filters, the twin
     rollups of one table) still pair: one holds the group exactly when the
     other does.
   - A declared relation (`DomainGraph.declared_relation_keys`: `subset` /
     `equal` / `union` joins and merges) speaks for the two keys'
     populations, NULL groups included, which is the join matrix's
     nullable-axis contract. The optimizer keeps its null-safe arms for those
     pairs only, and the planner now proves the same: a declared subset side
     that NULLs its key alike (`_null_alike`) is covered, so the nullable
     matrix cells type at plan time (that subset's firings 132 to 116).
   - Anything else keeps its preservation: the planner's `_twins` and the
     optimizer's `_upgrade_to_inner` refuse a nullable key off those two,
     and `_pair_fully_matches` refuses a nullable subset side.

   **The systematic case.** The suite never saw this because every NULL
   group in its data sits on both sides or on neither.
   `tests/join_matrix/test_null_group_matrix.py` sweeps two facts reading one
   key with no declared relation: each side's binding (`?k`, `~?k`), where the
   NULL-key rows are (left, right, both, neither), the key kind (`k`, `k + 1`,
   a dimension attribute `year`, `year + 1`) and whether a dimension holding
   the whole domain is in the model, against a null-safe FULL oracle. 33 of
   its 96 cells lost rows on `main`, and the twin and subset rules above fixed
   24. The other 9 were the planner's base typing, which predates seam 2:
   - `_nullable_join` typed two sides that each NULL the key as a value
     INNER null-safe (a derived `k + 1` the planner joins row-wise). Two
     sides joined on no key solid on both, that read other tables through
     the same filters (`_null_groups_unanchored`, over `SideFacts.leaves`
     and `filters`), now keep both, FULL, unless the key is authored. A solid
     key says which row is which (a `?genus` beside the `species` that
     determines it pairs by species). Sides whose filters differ keep their
     typing: one may be a WHERE's gate and the other its gated rows, which
     the INNER filters by intent (`test_oracle_expressions_laws` seeds 13 and
     2948 leak a rejected row as FULL). Padding NULLs, absence rather than
     values, stay as they were (tpc-h adhoc07's customers with no order).
   - A `~?k` fact's undated rows reach the year aggregate as guest padding
     (a value-NULL key with no dimension row). `_nullable_join` read that
     aggregate as the dimension's lookup (#972) and as a sole host's feeder,
     and both dropped the guests. A guest NULL is a fact row: it now vetoes
     the lookup reading, and a feeder's guests keep the join FULL when the
     host reads other rows (`_null_groups_unanchored`).
   `test_two_source_matrix.py`'s nullable axis now also puts the NULL row on
   one side only (`harness.matrix_rows(null_sides=...)`), pinning that a
   declared relation treats a one-sided NULL group like any side-exclusive
   key.

   Census over the non-law suite: 373 to 299. About 57 of those are
   refusals, not moves to the planner: the `~` stamp class fell 72 to 20 and
   twin equivalence 56 to 42 because the joins they narrowed now stay
   preserving. About 17 are the planner's new declared arm. What is left:
   unnest of complete lists (163), twin equivalence over a filter chain or
   an INNER-joined partner (42, `test_split_key_gates`-style: a side reads a
   stream INNER-joined to the other side's filtered group), graph subsets
   (31), and multi-left or later joins.

   Gates, against `4bf7383`: suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`,
   laws included, 49,914 tests) moved the distinct join shapes of 125 tests
   (INNER -85, FULL +76, RIGHT +6, LEFT +3), each under a row oracle that
   stayed green: `test_padded_null_pairing` (43), `test_oracle_spellings_laws`
   (19), `test_fixed_value_lifecycle_laws` (8), `test_oracle_expressions_laws`
   (7), `test_summary_cover_laws` (6), the rest one to five each. The suite
   data holds NULL groups on both sides or neither, which is why it never
   saw the loss. The one narrowing,
   `test_rollup_grand_total_survives_a_subset_join_back` (FULL to RIGHT), is
   the planner's declared arm; its rows are asserted. Corpus (207 statements,
   tpc-ds aggregates included): 1 moved, q84 inlines one CTE and its
   `is not null` guard moves across a null-safe INNER to the WHERE. The suite
   fails the same 25 tests as `main` (credential-bound and
   `the_look::test_wrapped_aggregate_with_dependent_by_grain`). Fuzzer
   522/522.

   Gates for the base-typing half, against the twin and subset rules alone:
   suite SQL capture moved the join shapes of 148 more tests (INNER -218,
   FULL +165, RIGHT +37, LEFT +17), each under a row oracle that stayed
   green: `test_partial_lookup_fallback_oracle_laws` (24),
   `test_rollup_resolution_laws` (24), `test_rank_beside_partial_merge` (18),
   `test_shared_attribute_aggregate_matrix` (12), the rest ten or fewer
   each. Corpus: unchanged (q84 alone, as above). Fuzzer 522/522; the suite
   fails the same 25 tests as `main`. The census reads 325 over the non-law
   suite, the new matrix cells included.

   Found, not chased (predates seam 2, same on `ae34eb2`): `where year = 2024
   select cust_id, count(order_id), count(visit_id)` over orders and visits
   sharing one `date_id` types the final join INNER at plan time and returns
   no rows when no customer both ordered and visited in 2024.

   **Sixth slice (landed): twins of one stream, EQUAL keys both sides carry
   whole, handles through their content.** The census on `aebcc35`
   (`upgrade_census_plugin.py`, non-law suite) read 324 firings: unnest of
   complete lists 163, twin equivalence 88, graph subsets 43, `~` stamps 6,
   recursion seeds 7, `_joined_complete` 17. Three planner gaps held most of
   the twin class, each now closed:
   - **Twin aggregates of one stream** (`_one_read`). Two groups over the
     same merged rows, joined back on their key, read one value set whatever
     NULLs it: the null-group matrix's derived cells FULL-join the two facts
     on `k`, group each sum by `k + 1` over that stream, and rejoin. `_twins`
     refused the guest NULL both sides hold. Two sides that read the same
     rows (`same_rows`) and take the key off the same leaf tables, every row
     of which their shared filters pass is still on each (`key_providers`,
     through BASIC and ROWSET lineage), now cover each other. A NULL group
     pairs when both sides NULL the key, the pair is null-safe
     (`get_modifiers`) and no span pads it for one side alone. A grouping
     set's subtotal NULL is no row of the stream: a ROLLUP beside its own
     input keeps its RIGHT (`test_rollup_label_over_union_joined_rowsets`
     lost its grand total in the first cut). Same leaves are not enough on
     their own: a FULL and a LEFT of the same two tables can each carry the
     key complete off different providers.
   - **EQUAL keys both sides carry whole.** `_independent_full_keys`
     exempted an EQUAL key both sides carry every value of
     (`complete_equal`), but `_covered_sides` still refused any key in
     `full_join_keys`, so the walk typed such joins by `_nullable_join` and
     left the narrowing to the optimizer. Both now read `_full_keys`.
   - **A handle carries its content's domain.** `_carries_every_value`
     transferred completeness through BASIC lineage only; the optimizer
     (`_COMPLETENESS_TRANSFERRING`) also goes through ROWSET. A handle whose
     body reads every row of a complete binding, no filter or limit on the
     way, carries the whole domain, so `equal join ra.k = rb.k` over two
     unfiltered rowsets types INNER at plan time. A filtered body still
     refuses (`test_join_merge_parity`'s `yoy_independent_rowsets` keeps its
     FULL), so a handle is still complete for itself only at its boundary.

   **A bug on `main`, found by the twin census:** under `merge w_year into
   s_year` the optimizer's equivalence upgrade typed the year join INNER
   null-safe whenever both sides NULLed the year, and the undated store sales
   vanished when web held no undated row. The fifth slice let a declared
   relation speak for its keys' NULL groups; it speaks for value NULLs, not
   for a guest (a fact row whose key found no dimension row).
   `_null_groups_differ` now refuses a guest NULL under a declared relation
   too, unless both sides read the same rows. The shared-dimension and
   `union join` forms of the same query were already right.
   `test_a_merged_attribute_keeps_one_facts_undated_rows` pins it (red on
   `main`).

   Census over the non-law suite: 324 to 256 (twin equivalence 88 to 31,
   unnest of complete lists 163 to 155, `_joined_complete` 17 to 14: the
   twins' joins fed those). What is left of the twin class: a side whose filter only the
   merge applies (`facts.applied`, `test_split_key_gates`: the gate group
   joins counts over the stream INNER-joined to it, and the HAVING reaches
   the gate only when the optimizer pushes it down), multi-left and later
   joins, and twins over an unnest connector. No optimizer helper reached 0.
   `test_subset_join_plan_time_completeness.py` pins the three planner
   proofs with the optimizer rule stubbed (all red on `main`).

   Gates, against `aebcc35`: suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`,
   laws included, 50,207 tests) moved the join shape of 98 tests
   whose statement count held (INNER +44, FULL -42, LEFT -34, RIGHT +32), none
   gaining a CTE or a join, each under a row oracle that stayed green:
   `test_dimension_chain_oracle_laws` (43), `test_summary_cover_laws` (10),
   `test_rollup_resolution_laws` (10), `test_grain_pin_unnest_merge_filter`
   (6), `test_oracle_compositions_laws` (5), the rest four or fewer each.
   Most of the planner's new INNERs were already the optimizer's, so they
   move no SQL. One law seed changed outcome: compositions 83051 (summary),
   an `OPEN` wrong-rows lead, planned right (two aggregates over one stream
   typed INNER); main fixed it independently in 0.3.525 before this landed.
   Corpus (205 statements, tpc-ds
   aggregates included): 0 moved. The first cut of the guest refusal moved
   hackernews adhoc05 (twin groups over one stream INNER to LEFT): the
   optimizer reads the two CTEs' sources, and one predates the WHERE the
   optimizer pushed into their shared parent, so it judges the rows by the
   CTE filter chain too (`_same_filtered_rows`). The suite fails the same 25
   tests as `main` (credential-bound and
   `the_look::test_wrapped_aggregate_with_dependent_by_grain`). Fuzzer
   522/522.

   **Seventh slice (landed): elements of complete lists, and the first
   optimizer helper retired.** The census on `33f9816` read 255 firings over
   the non-law suite, 155 of them the optimizer reading an unnest's elements
   as complete (`_unnested_parent`), every one a single-left first join, so
   all within the planner's whole-ON proof. Three changes moved them:
   - **An unnest's elements are complete when its lists are.**
     `complete_key_domain` reads a source that only unnests one source
     (`_unnested_list`) as carrying every element when that source carries
     every list, through BASIC and ROWSET lineage as before. The owner
     columns stay incomplete: the `UnnestNode` stamps them `~`, since an
     owner whose list is empty or NULL yields no row.
   - **The lists count only where the joins keep them by type or by a
     declared subset** (`declared_only`). Read INNER beside the trees, the
     lists of a species with no tree are gone, and the trees' complete
     `species` binding is no promise that every enrichment row found a tree
     (`test_unnest_filter_laws::test_element_pairs_with_the_row_it_expands`:
     a region only a treeless species lists pads in, 12 cells red in the
     first cut). A twin match or `_partners_every_right_row` beside another
     complete binding does not keep the lists; a right binding the key `~`
     beside a complete left does (the native-range build's
     `species LEFT JOIN ~enrichment`). That is the optimizer's own line:
     `_keeps_rows_of` asks `_pair_side_fully_matches`, which wants subset
     evidence.
   - **An unnest is its own binding of the owners it thins.** The first cut
     of seam 2's unnest half (and this slice's) lost the empty-list species of
     the native-range build: an aggregate over the unnested rows and the
     enrichment read both bind `~species` through the same leaf, so
     `_one_binding` read them as two projections of one subset and
     `_nullable_join` typed them INNER. On `main` that join stayed FULL only
     because the eco join's padded row NULLed `species` on the aggregate.
     `partial_binding_sources` now adds the unnest source itself when its own
     unnest stamps the address, so the two reads are peer subsets and keep
     both.

   With the class at 0, the optimizer's UNNEST branch of `_complete_values`
   and `_unnested_parent` are deleted, the first optimizer helper seam 2
   retires. Census over the non-law suite: 255 to 101 (graph subsets 31,
   twins 23, `_joined_complete` 14, rowset boundaries 12, `~` stamps 6,
   recursion seeds 4, the rest 11). Over the whole suite, laws included:
   134. `test_subset_join_plan_time_completeness.py` pins the element proof
   and the empty-list owner with the optimizer rule stubbed (both red on
   `main`).

   Gates, against `33f9816`: suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`,
   laws included, 50,237 tests) moved the join shape of 1,949 tests (FULL
   -4,530, RIGHT -1,700, INNER +4,537, LEFT +1,767, 9,318 fewer
   coalesces), mostly `test_relation_rollup_laws` (1,240) and
   `test_unnest_filter_laws` (576), each under a row oracle that stayed
   green; no test changed outcome. 37 plans gained a join or a CTE
   (`test_grain_pin_unnest_merge_filter` 18, `test_summary_cover_laws` 7,
   the merge-bridge tests 10, `test_unnest_partial_stamp` 2): with the
   unnest-side join narrowed at plan time the element CTE no longer carries
   the dimension's attributes, so the lookup is re-joined downstream. Rows
   are right; folding the attribute back onto the narrowed join is open.
   (`tpc_ds_duckdb/test_queries` also reads as moved: its statement count
   varies with the fixture under xdist.) Corpus (207 statements, tpc-ds
   aggregates included): 0 moved. The suite fails the same 25 tests as
   `main`. Fuzzer 522/522.

   **Eighth slice (landed): recursion walks, per-key subsets, EQUAL keys and
   rule B.** The census on `08cd7f1` read 101 firings over the non-law suite
   (graph subsets 31, `~` stamps 20, twins 20, rowset boundaries 12, EQUAL
   keys both sides carry 11, recursion seeds 7). Five planner gaps held about
   half of them:
   - **A finished walk carries its seeds.** `complete_key_domain` refused
     the recursion's gated read for its condition. The gate picks the one
     row each seed row's walk ends on (`_recursion_seed`), so the walk carries
     what its seed does, and a recursive value's domain is its image over the
     seed's start column (`_walk_carries`). The walk's value was also stamped
     nullable off its edge argument, so `merge root into app_id` paired
     null-safely and the EQUAL cover refused it: `recurse_edge` is NULL only
     where its start is (`_function_is_nullable`), and the join renders a
     plain `=`.
   - **A read of a wider spelling carries the key.** A scan reading
     `launch_info.id as payload_launch_id` (`merge payload_launch_id into
     ~id`) or `procs.pid` renamed into its merged `app.pid` carries every
     value of what it reads. `complete_key_domain` matched by exact address;
     its `aliases` are now the spellings the graph puts the key within
     (`_wider_spellings`: SUBSET or EQUAL), at every lineage step of
     `_carries_every_value`.
   - **Per-key subsets on a composite join.** `_partners_every_right_row`
     took one-key joins only. A right that binds every key of the ON `~`
     beside lefts complete on each (`launches ~vehicle, ~variant` beside the
     vehicles) keeps every row, the optimizer's own per-pair reading
     (`_keeps_rows_of`), so the launch columns stay complete past the LEFT.
   - **An EQUAL key is no veto.** `_covered_sides` refused every outer key,
     EQUAL ones included unless both sides carried them whole. An EQUAL
     relation between two distinct concepts is subset evidence like any other
     (`merge st into store_id`: a filtered sales group beside the complete
     stores), so only the optimizer's veto set (`full_relation_keys`) refuses,
     carried as `JoinFacts.equal_keys`. Not off a rowset boundary
     (`boundary_covered`): a handle is complete for itself, not for a domain
     an EQUAL declaration merges it into (`yoy_independent_rowsets` keeps its
     FULL).
   - **Rule B at plan time.** A vetoed key still narrows where the graph
     proves a directed subset path between the two concepts
     (`proven_covered`): a filtered rowset `union join`ed to an unfiltered one
     over the same column. `_proven_subset_of` moved to
     `DomainGraph.proven_within`, which the planner and the optimizer now
     share.

   The optimizer's recursion-seed branch of `_complete_values` is deleted
   (`_recursion_seed` stays for `_accumulate_filter`: a gate is no filter for
   the twin test). Census over the non-law suite: 101 to 53 (twins 20, graph
   subsets 16, of them q64's 12 lookups, `~` stamps 6, EQUAL keys 6, rowset
   boundaries 4, the twin over hackernews adhoc05's pushed WHERE 1). The
   rowset-boundary branch is still load-bearing: ablated, 4 multi-left plans
   move and 3 of them lose rows. q64's 12 are lookups beside a rowset whose
   `union join` keys `ensure_content_preservation` keeps as axes after the
   cover drops them; that is where the next slice starts.
   `test_subset_join_plan_time_completeness.py` pins the walk, the per-key
   subsets, the EQUAL cover and rule B with the optimizer rule stubbed (all
   four red on `main`).

   Gates, against `08cd7f1`: suite SQL capture (`sqlcap`,
   `PYTHONHASHSEED=0`, laws included, 51,760 tests) moved 982 tests (FULL
   -411, LEFT +402, INNER +18, RIGHT -9 across their statements, 501 fewer
   coalesces, 120 fewer null-safe equalities), mostly
   `test_oracle_spellings_laws` (414), `test_relation_rollup_laws` (142),
   `test_oracle_expressions_laws` (108), `test_complete_binding_lookup` (82)
   and `recurse_edge` (42), each under a row oracle that stayed green; no
   test changed outcome. 132 plans lost a CTE or a join; 4 gained a CTE
   (`test_merge_derived_bridge[aggregate]` 2, `test_spellings_60k_gates` 2):
   every join now INNER at plan time, the walk keeps its stated order from
   the ecoregions and the count regroups by `(tree_id, bucket)` above it, the
   fourth slice's open shape. Rows are right. Corpus (205 statements, tpc-ds
   aggregates included): 2 moved, hackernews adhoc03 and adhoc05 read
   `root_parent.id` bare where they coalesced it with the walk's root across
   an INNER equality. The suite fails the same 25 tests as `main`. Fuzzer
   522/522.

   **Ninth slice (landed): rule B over a related member, and an EQUAL key
   both sides carry whole dedups.** The census on `5336262` read the eighth
   slice's 53 firings over the non-law suite. Two planner gaps held 7 of
   them:
   - **Rule B asked only where the graph relates nothing.** `_covered_keys`
     computed the rule-B proof (`proven_within`) only when the graph did not
     already put the two spellings within each other (`not within`). A
     `union join` member read off the column it joins is within it (q64's
     `agg_99.item_sk_99` over `ss.item.sk`), so the cover held, the veto
     refused it, and no proof was asked for. The proof is now asked for
     whenever the key is vetoed. q64's item lookup types RIGHT at plan time
     (the rowset covered) and the consumer's pushed WHERE makes it INNER; it
     was FULL, then LEFT under the guard rule, then INNER under this one.
   - **An EQUAL key both sides carry whole dedups its lefts.** `_join_onto`
     kept every left providing a `full_join_keys` key, EQUAL ones included,
     though `_full_keys` releases an EQUAL key both sides carry whole. The
     chain `merge ka into kb; merge kb into kc` joined `c` onto `a` and `b`,
     a two-left join `_narrow_covered` skips, so the joined sides lost their
     completeness and the aggregates above them re-joined FULL. Now `c` joins
     onto `a` alone, covered, and the chain types INNER end to end
     (`test_multiway_matrix` equal cells: 4 firings to 0).

   Census over the non-law suite: 53 to 46 (q64 and its join-form twin 12 to
   9, multiway equal 4 to 0). Over the whole suite, laws included, 90.
   `test_subset_join_plan_time_completeness.py` pins both with the optimizer
   rule stubbed (both red on `main`).

   Measured and not landed:
   - **An EQUAL key one side NULLs alone (6 firings).** `select id, label`
     under `merge first_org into code` keeps a launch with no agency at plan
     time; the optimizer's EQUAL arm drops it (`_upgrade_to_inner` makes the
     pair null-safe and narrows). Taught to the planner (both sides
     `complete_equal`, value NULLs on either), the rule also moved hackernews
     adhoc06/07 (every post with no GitHub URL dropped under `merge
     github.repo_url into any_github_url`) and q04-agent's fact-to-customer
     lookups (a sale with no customer dropped under the cross-channel
     customer merges), which no plan dropped before: the optimizer's arm is
     stopped there by the WHERE it pushed down first. The join matrix's
     `equal` oracle drops a one-sided NULL group, but a value NULL is no
     value the declaration speaks for, so this is a semantic decision, not an
     ownership move. Ruled in the tenth slice: it keeps its rows.
   - **q64's other three lookups (9 firings).** After the cover the planner
     types them RIGHT, and `ensure_content_preservation` widens them to FULL
     for the item lookup's padding. Only the consumer's WHERE (`cnt_00 <=
     cnt_99`, pushed down by the optimizer) proves the rowset present. Letting
     `narrow_join_types` read a forced covered side as forcing its partner
     (`matched_left`) is sound but never fires, because the merge holds no
     proof. `UpgradeJoinOnGuards` could read the planner's record, but only if
     no rule had filtered the covering side since, so it stays.
   - **Twins over a gate (8, `test_split_key_gates`-style).** The gate group
     the final merge reads is unfiltered at plan time, and the merge's own
     WHERE filters it, so the cover is a fact about where the filter sits. A
     multi-key "every right row is a left row" proof for a gate grouped back
     off its rows moved nothing.
   - **Multi-left `~` stamps (5, `test_bigquery_full_join_keys`).** The ON has
     two lefts until `PrunePreservedJoinKeys` drops one. INNER at plan time
     would AND both pairs and drop the rows the second left's padding NULLs.

   Gates, against `5336262`: suite SQL capture (`sqlcap`,
   `PYTHONHASHSEED=0`, laws included, 53,499 tests) moved no plan: of 941
   textual moves, 937 are worktree paths and tests that compile a varying
   number of statements, `test_cli_consistency` is known noise, and the
   other two compile byte-identical SQL when run alone (xdist CTE naming). The
   optimizer reached the same SQL on every shape; the slice moves who decides
   it. No test changed outcome. Corpus (205 statements, tpc-ds aggregates
   included): 0 moved. The suite, laws included, fails the same
   25 tests as `main`. Fuzzer 522/522.

   **Tenth slice (landed): a declared relation does not speak for a NULL.**
   The ninth slice left the EQUAL key one side NULLs alone open as a semantic
   question. Ruled: `merge a into b` declares one value space and says
   nothing of a NULL; a nullable binding (`?`, a null-propagating
   derivation such as `split(agency, '/')[1]`) or a guest keeps its rows.
   `_null_groups_differ` had the opposite branch for a declared relation (it
   "spoke for its keys' value NULLs", made the pair null-safe and narrowed
   to INNER, dropping a NULL group only one side held); it now treats a
   declared relation's nullable key like any other, so the optimizer refuses
   the upgrade unless both sides read the same filtered rows. The planner
   already kept those rows, so the ruling is the planner's answer and the
   optimizer stops overriding it.
   - The census on `4ede680` read 40 firings over the non-law suite; five
     went through the EQUAL-nullable branch (`first_org` twice,
     `web.billing_customer.sk` three times, both left-nullable). After: 35,
     those five gone, none new.
   - The test-sized gcat models declared `merge first_org into org.code`
     where the real model says `~org.code` (not every org code is a first
     org): `gcat2/launch.preql` and the two `first_org` discovery tests now
     declare the subset. hackernews `merge github.repo_url into
     any_github_url` stays EQUAL (neither side is a subset); its
     `any_github_url` is nullable, so the ruling keeps its posts.
   - Corpus: 1 moved, `_q04_agent_rowset_union_join` types its web-sales to
     customer lookup LEFT (`ws_bill_customer_sk` is `?`); the 8 rows on
     sf=1 are identical. `test_equal_merge_keeps_null_bindings.py` pins the
     ruling (red on `main`: the launch with no agency dropped). The join
     matrix holds a NULL row on both sides of every nullable cell and does
     not reach the branch.

   **Eleventh slice (landed): the rule's proofs the planner owns, ablated.**
   Ten slices moved proofs into the planner without deleting the optimizer's
   copies. This one asks, branch by branch, which of them still decide a
   firing. A census over the whole suite (non-law and law files, the
   `tests/grids.txt` grids included) puts the rule at 87 firings in 75
   tests across 28 files: 35 non-law, 52 law. Each of 24 proof branches got
   a temporary off switch. Every switch makes the rule narrow less, so it
   can move only a plan the rule fires in. Each was switched off alone
   against those tests under a SQL capture (`PYTHONHASHSEED=0`, two
   baseline runs to fix the noise floor: one sweep shape renames a CTE). The
   nine that moved nothing were then switched off together, and the deletion
   itself was measured against the same tests. 0 plans moved. About 170
   lines are gone from `value_set_join_upgrade.py`:
   - `_recursion_seed` and its exemption in `_accumulate_filter`. A
     recursion gate now counts as a filter on the twin test. The planner's
     `complete_key_domain` reads the walk (`_walk_carries`, eighth slice).
   - In `_complete_values`, everything past the direct evidence: the 1:1
     passthrough recursion, the rowset rename at matching grain arity, the
     BASIC/ROWSET derivation transfer, and `_joined_complete` /
     `_keeps_rows_of`. `complete_key_domain` and `_carries_every_value`
     prove each one on the datasource tree. What is left is the grain of a
     GROUP BY or an authoritative scan, and a non-partial binding on that
     scan.
   - The EQUAL nullable upgrade in `_upgrade_to_inner`. An EQUAL key that a
     side can NULL no longer becomes null-safe and INNER; it refuses, as
     every other nullable key does. The tenth slice's ruling already stops
     the case it served through `_null_groups_differ`.
   - `_anchors_coalesce` and `_paired_before` (join-axis audit, part 84: a
     second `subset join` member's ON coalesces its lefts). Since the
     plan-time subset slices, no firing reaches it: the
     `test_scoped_left_join_multi_partial_anchor` chain and its
     `shape_flipped` twin plan the same SQL without it. A walk-flip run (`WALK_FLIP=shape,name`) over the 121
     test files naming a `subset join` or `union join` fails the same tests
     before and after.
   - The declared-relation NULL-key partner in `_pair_fully_matches`,
     with `_unpaired_guest_padding` and `_guest_padded`. A subset side
     that can NULL the key no longer narrows. The planner types the guest
     case (`_unpaired_value_nulls`), and the unit row pinning the helper's
     negative case is dropped.

   **Kept, each with what moves without it:**
   - The equivalence upgrade and its `_equated_reads` witnesses: 6 plans,
     and `test_a_left_an_inner_join_equates_witnesses_the_key_set`.
   - Directional narrowing: 8 plans.
   - Each of its directions: FULL to LEFT (2 tests fail), FULL to RIGHT
     (4 plans), and directional to INNER (7 plans).
   - The graph path (7 plans), the stamp path and the genuine stamp (4
     each), rule B (3).
   - The rowset-definition boundary: 3 plans, and q44 and the store-anchor
     chain fail.
   - `_complete_values`' authoritative-scan arm (2 plans) and its grain
     arm. Off, the grain arm moves no suite plan, but it fails two
     hand-built rows of `test_value_set_join_upgrade` (rule B, the genuine
     stamp), and one law plan reorders its columns.
   - The EQUAL arm of `_pair_values_equal` (1 plan) and
     `_lefts_alone_before` (2).

   The vetoes (`_null_extended_before`, `_unshared_join_padding`,
   `_null_groups_differ`, `_row_limited`, `_extent_free`, the grouping-set
   guard) were not ablated. Turning a veto off makes the rule narrow more,
   which is a semantic change, not a harvest.

   Gates, against `5da38ee`:
   - Firing tests: 0 plans moved, non-law (14 files, 333 tests) or law (49
     tests).
   - Corpus (206 statements, tpc-ds aggregates included): 0 moved.
   - Fuzzer: 522/522.
   - Walk flip over the 121 subset/union-join files: the same failures as
     `main`.
   - Suite: see the PR.

3. **A rowset handle is a leaf (landed).** `row_lineage_arguments`
   returns nothing for a ROWSET handle, so no assembly row-lineage walk sees
   through one, and `concept_satisfiable` no longer judges a handle
   renderable off its content (it did in 46 tests). The one place a handle is
   computed off its content, its own boundary, says so:
   - `projection.renders_at`: a `RowsetNode` vouches for its rowset's
     handles, and for what is computed over them (`case agg.k ...`). They
     are seeded into the satisfiability cache, not added to the available
     addresses, so a `union join` mate never matches one as a pseudonym
     (added as addresses, q64 widened both `agg_*` boundaries with
     `ss.item.sk`, `ss.store.sk`, +2 CTEs).
   - `satisfiable_outputs(boundary=True)` for a ROWSET group's own build
     (the union TVF's handles off its arms' columns).
   - `widen_projection` on a `RowsetNode` takes a bounded handle's content
     as the input, never the handle.

   With it went `_synthesizes_handle` and its three call sites, and
   `_crosses_outer_aggregate`'s own handle stop (now `iter_row_lineage`).
   `literal_producible` reads a handle as it reads a ROOT: no row parent
   produces it. The first cut's failure,
   `test_tvf_union_order_by_grouped_away_column`, was a BASIC over a handle
   on the union's boundary; `renders_at` covers it.

   Measured and kept, because the leaf rule does not cover them:
   - the cross-rowset guard in `_carry_join_keys`: a handle carried onto
     another rowset's boundary under its `union join` mate's column, by
     pseudonym, not by content. Dropped, q64 re-exposes two mates as
     `agg_00` handles on the `ss` boundary.
   - `_raise_if_rowset_islanded`, `_mangled_rowset_content_addresses`:
     pseudonym connectivity, not row lineage.
   - `_carry_needs_own_node`'s handle stop and
     `concept_graph._lineage_leaves`: they walk existence arguments, which
     the row-lineage walk skips.

   Gates, against `5daf4ca`: corpus 0 moved (207 statements, tpc-ds
   aggregates included); fuzzer 522/522; every test file naming a rowset
   (3,261) green. `test_v4_rowset_handle_leaf.py` pins the leaf, the
   boundary and the ROWSET group's build.
4. **Rowset witness from the body plan (landed, recomputation half).**
   `_witness` built the body's concept graph and keyspace itself, and the
   body's plan built them again when `resolve_rowset` planned it, from
   inputs that had drifted apart: the witness asked for the body's outputs
   without its HAVING presence probes, and built the graph without the
   scan-filtered and coarse-rolled roots or the union datasources that
   pick the first materialized roots. Now both ask
   `concept_strategies_v4.plan_front` (concept graph plus keyspace, the
   part of a plan before it groups) with the same request
   (`nested_select.body_mandatory`, `first_materialized_roots`). The
   witness builds it and leaves it on `V4History.plan_fronts`, and the
   body's first `_build_from_graph` takes it, so the witness reads exactly
   the keyspace the body's plan groups over, and the body is never built
   twice. A front is kept under the same rule as its witness: one that read
   an enclosing computation's placeholder is dropped with it.

   Not landed: the recursion guard (`live_witnesses`, `witness_floor`).
   Planning the body first so it could hand its keyspace up does not work:
   the outer keyspace needs the witness, the outer span scope needs that
   keyspace, and the body is planned under the spans the outer plan owns.
   What the guard handles is a cycle (a body reading its own rowset), not a
   second computation, so it stays wherever the keyspace is built.
   The respelling in `keyspace.rowset_witness` stays too: the reader
   names the body's regions by its handles.

   Gates, against `a1bf436`: corpus 0 moved (207 statements, tpc-ds
   aggregates included). Over every test file naming a rowset (11,168
   tests, green), the body plan took the witness's front 4,879 times, out
   of 30,402 front builds, and each one matched a fresh rebuild of the
   graph, attributes, edges and keyspace. `test_v4_rowset_witness_front.py`
   pins that the body's plan groups over the keyspace its witness read; it
   fails on `main`.
5. **Provenance stamped by the producer (landed, ownership half).** A
   source owns its null provenance: `null_provenance.provenance(source)` is
   the source's stamp, each answer (`extent`, `guest`, `rollup`,
   `padded_by(spans)`, `values(c)`, `padders(k)`) computed once from its own
   joins and its parents' stamps, never by walking past a parent. A
   `QueryDatasource` keeps the stamp until one of its fields is written (the
   `__setattr__` that already drops its identifier cache), so an optimizer
   rewrite of a source's joins or parents restamps it.

   With it went the plan-wide memo: `ProvenanceMemo`, the `plan_scope`
   ContextVar around planning in `query_processor`, `active_memo`, the memo
   threaded through `get_modifiers`, `_span_padding_matrix`, `_side_facts`
   and `_Merge`, and the free walks (`extent_null_addresses`,
   `guest_padded_addresses`, `span_padded_addresses`). The planner and the
   optimizer now read one stamp: the optimizer's `value_set_join_upgrade`
   readers walked uncached before, because the memo's scope ended where the
   optimizer starts rewriting joins; a write now restamps the written source
   instead. `nulls_are_values` asks each carrying parent's stamp, so its
   cycle guard tracks only one source's argument chain, and
   `padding_sources` is a union of per-key stamps (its `canon` parameter
   always was the identity).

   Not landed: collapsing the five provenances into one per-address stamp
   (`value | extent`, as the corpus suggests). The audit's nullability
   register keeps each of `guest`, `rollup` and `span` pinned by engine
   rows, so that is a semantic move, not an ownership one. `padded_by` stays
   keyed by span set: an address counts only when EVERY provider of it was
   extended, so a set's answer is not the union of its members'.

   Gates, against `162f024`: corpus 0 moved (205 statements); the suite
   SQL capture (48,458 statements, every one any test compiles) 0 moved once
   `PYTHONHASHSEED` is pinned (unpinned, 46 move in both directions between
   two runs of the same commit: GROUP BY, SELECT and grain-check column
   order, and local server ports); fuzzer 522/522; the suite fails the same
   25 tests as `main` (credential-bound, and
   `the_look::test_wrapped_aggregate_with_dependent_by_grain`).
6. **Drop the `narrow_equal_domain_joins` knob (landed; the premise behind
   the rest was wrong).** The knob is gone, and
   `DomainGraph.full_relation_keys` (outer-relation keys minus the EQUAL
   ones) is the one owner of "no narrowing collapses this key", read by
   `MergeNode`'s coalescing veto and `UpgradeOuterFromKeySetEquivalence`,
   each of which had recomputed it.

   The seam's premise, "under model trust `merge a into b` makes one key",
   is wrong, and its planner half (type an EQUAL key like any other instead
   of FULL) is closed as not a seam. An EQUAL declaration (`merge a into b`,
   `merge equal a = b`, `equal join a = b`, one declaration in every
   spelling) says the two DOMAINS are one value space. It does not say that
   every side of a join carries the whole domain: a side is a filtered, an
   aggregated or an unnested read of it. So the join preserves both sides
   until each proves complete, and only then narrows; what the declaration
   buys is that completeness proven for `a` carries to `b` (`merge union`
   withholds even that, so it never narrows). The planner change assumed
   "not stamped `~`" meant complete, and the laws refuted it:
   `test_unnest_filter_laws.py::test_element_pairs_with_the_row_it_expands`
   pads a region only a treeless species lists (`(None, k)`), and
   `tree_reporting::test_native_range_build_matches_fixture` lost the
   species whose lists are empty. The laws now run every EQUAL cell under
   both `into` and `merge equal`, and the narrowing matrix under all three
   spellings, so the spellings stay one declaration.

   What remains is an ownership move, not a semantic one: the completeness
   proof runs in the optimizer after the planner emitted FULL, though many
   proofs (an unfiltered scan of a complete binding, a group over one) are
   knowable while planning. That is seam 2's plan-time evidence, and joins
   it. Two facts to carry there: the optimizer's EQUAL proof also narrows
   q04's agent-shape fact-to-customer LEFT joins (typed LEFT for a `?`
   value-NULL FK); and an UNNEST drops owner rows whose array is empty or
   NULL, yet `partial_binding_sources` names only the leaf `~` under it, so
   a plan-time proof must not read an aggregate over unnested rows as
   complete over the owner.

   Landed beside it, a bug on `main`: the `full_join_keys` rule fired on any
   connecting key, including a FULL key both sides' grains determine among
   the pair's other keys (`merge parent into direct_parent.id` beside `id`),
   which the pairing then drops. The join was typed FULL on a key it never
   rendered, padding every unfiltered row past the WHERE (hackernews adhoc02
   returned items outside `create_time.year = 2024`).
   `_independent_full_keys` asks for a FULL key that is an axis of its own;
   `tests/engine/test_duckdb_merged_recursion_filter.py` pins it (red on
   `main`). Corpus: adhoc02 alone moved (FULL to INNER). Fuzzer 522/522.
7. **One padding walk (landed; measured smaller than estimated).** The
   walks already shared `left_deep_joins` and `padded_by`; what each restated
   was the accumulation. `utility.padded_sources` (every source the joins
   pad) and `utility.padded_before` (each join with what the joins before it
   pad, read lazily so a caller that retypes the join pads by the new type)
   now serve `collect_applied_conditions`, `find_nullable_concepts`,
   `MergeNode._join_padded_addresses`, `prune_outer_join_pairs` and
   `restore_unpadded_joins`. The other walks each read a different fact, so
   no single walk subsumes them: `compute_outer_null_status` ranks a padded
   right past its lefts, `null_provenance._padded_addresses` pads only
   where a join extends, `_full_join_concepts` reads FULL joins' shared
   columns, and `narrow_join_types` visits UNNEST joins too. Corpus 0
   moved, fuzzer 522/522.
8. **`DomainKind` as a trace label (closed: already one).** No behavioural
   consumer reads `RegionDomain.kind`; `root_partition`'s trace is its only
   reader, and every decision keys on whether the domain has a bucket. The
   enum is the trace's vocabulary and the root-partition tests', so turning
   it into a string frees nothing.
9. **A boundary scope id (closed; seams 99, 102 and 103).** In place of
   `ConceptAttrs.rowset_name`: the one non-derivable fact it carries (a
   non-handle node that belongs to a boundary) is the same thing a union arm
   scope is. The three partition rules are already one scope-keyed rule.
   Seam 99 gave reading a handle's rowset one owner, seam 102 its content,
   and seam 103 made the boundary a field decided once for a node
   (`ConceptAttrs.boundary`) and once for a group (`GroupBucket.boundary`).
   The arm scope stays a label: nothing reads the two together.

10. **Grouping sets as a relational TVF (two slices landed: the rowset
    boundary, then the statement).** `by rollup|cube|grouping sets` is a select mutator: its
    aggregates carry the mode, its keys keep their own addresses, and about a
    hundred planner sites (`nulls_grouping_keys`, `rollup_padded`,
    `rollup_padded_keys`, `node_nulls_grouping_keys`, the `rollup_padding`
    join rule, `null_provenance.rollup`, `_fold_rollup_key_dims`) exist to
    remember that a NULL on one of those addresses may be grouping-set
    padding. The end state is the union TVF's: a rollup is a relation whose
    outputs are NEW concepts. A rolled key is a nullable key of that relation
    and its subtotal NULL a value of it, the grouping flags complete the
    identity, a measure is a property of both, and nothing outside the
    relation tracks padding.

    - **Landed.** `RollupSelectStatement` / `RollupSelectLineage` /
      `BuildRollupSelectLineage` sit on the union TVF's base with one arm, the
      select carrying the spec. `lower_grouping_select` (`tvf_rules.py`) mints
      one output per arm column: a key where the arm's grain holds it (its
      keys and the injected flags), nullable unless a flag, else a property
      of that identity. `gen_rollup_select` plans the arm as any nested
      select and re-exposes it through a rename-only `SelectNode`, with no
      `UnionNode`, so no arm pushdown reaches below the pass. A rowset body
      (`with r as select ... by rollup (...)`) and an inline `(select ...)`
      lower to it, so every rowset handle over a rollup reads a TVF output
      and the authoring surface is unchanged (the renderer prints the arm).
      A spec over no keys is one standard group and stays a select.
    - **What it changes.** A rollup rowset is now a rowset like any other:
      the passthrough exemption from the FINAL dedup
      (`node_nulls_grouping_keys` in `_final_dedup_targets`) no longer
      reaches it, so `select r.dept, r.total` over a handle set that omits a
      flag dedups as a plain rowset's does. Rows differ from before only
      where the data holds a NULL key whose leaf row equals its subtotal
      row; project the flag to keep both.
      Two render sites met that dedup for the first time.
      `BuildMultiSelectLineage.find_source` reads an arm column off the
      parent a folded consumer came from (`CollapseSingleParent` merges the
      rowset boundary into the rename CTE, which then projects neither). And
      `_get_aggregate_grouping` reads a handle rebound to its arm column
      (`rebind_rename_to_consumed`) as a passthrough when that column comes
      from a parent: the dedup group above a rollup rendered a second
      `GROUP BY ROLLUP` otherwise.
    - **Gate.** `tests/engine/test_duckdb_rollup_tvf_laws.py` runs 140 bodies
      as a statement and as a rowset read five ways (whole, without flags,
      filtered on a flag, filtered on a rolled key, re-aggregated per level);
      the suite held only about twenty rollup-in-rowset tests, and both
      render defects passed it. On main the laws fail 6 of 700 reads, all
      the duplicate rows the dedup exemption kept. Suite: the same 25
      failures as main (credential-bound). Fuzzer 522/522.
    - **Freed.** `rollup_padded_keys`' rowset branch and
      `rowset_to_concepts_v2`'s grouping-flag handle (a rowset's select never
      carries a spec with keys now, and a flag handle reads a TVF key): 0
      firings over the whole suite against 726 lowerings.
    - **Also fixed.** A union arm that only passes a rowset through
      (`union((select r.a, r.b), ...)`) did not plan: `widen_projection`
      handed the arm key, an inline constant, to the rowset boundary as an
      input no parent supplies. Not a rollup defect, but it is what a union
      of two rollups hits first.
    - **Second slice: the statement.** A top-level `select ... by rollup`
      is lowered at finalize (`lower_statement_grouping`, reached from every
      statement plan: select, persist, copy, show, call, chart). The select
      less its ORDER BY and LIMIT is the arm of a rollup TVF read through an
      anonymous rowset (`_rollup_<hash of the text and the statement's place
      in it>`, so a re-parse reuses its concepts and two statements never
      share them), and `SelectStatement.relational` is the select over that
      rowset's handles: every arm column, hidden ones hidden, with the ORDER
      BY re-pointed at the handles and the LIMIT. `process_query` plans
      `statement.planned` and keeps the authored statement for the contract:
      output columns, hidden set, local concepts and parameters are the
      authored ones, and `relational_names` (authored address to handle)
      rides `scoped_merge_map`, the map `sort_select_output_processed`
      already renders a column under its written name with. The shadowing
      step (a) asked for is not needed: no concept is redefined, the final
      projection re-labels. The authored statement, its renderer and a
      persist's datasource binding are untouched. The statement's joins now
      ride the arm, so `_collect_rowset_scoped_joins` reads them off the
      rollup's arm and skips every other statement's rollup relation.
    - **The SQL is the same.** Two optimizer facts keep the outer select from
      costing a query anything. `rename_reference` reads a rollup TVF output
      as the rename of its arm column it is, so the rename node and the
      boundary fold into the pass (`CollapseSingleParent`) with the outer
      select's ORDER BY and LIMIT. And `carry_root_contract` hides, on the CTE
      a fold makes the root, the TVF outputs the old root did not show: they
      are read through their handles alone, and left visible until the final
      projection they read as used, so the injected flags were carried
      through a window CTE above the pass for nothing. (Hiding every column
      the old root did not show is unsound: the final projection re-labels a
      target from a pseudonym twin the optimizer-time contract never named.)
      The seven TPC-DS rollup queries (18, 22, 27, 36, 67, 70, 86) render
      within four characters of their committed size.
    - **What the statement met.** Reading every rollup through the TVF sent
      shapes down it that only statements had: about 30 of the suite's
      17,300 rollup tests. Seven defects, the first four reproducing on main
      through a rowset:
      (1) the rename node inherited the arm's grain, so a read of the whole
      identity still regrouped; it now declares the relation's keys and a
      full read is a passthrough (a read that drops a flag still dedups).
      (2) A grouping key the arm does not project
      (`select label, sum(x) by rollup (dept)`) was listed as a rename input
      no parent supplied; the node now takes the arm's visible aligned
      columns only. (3) The align clause built the arm's columns in a
      factory without the arm's grouping spec, which recursed on a flag over
      a scoped-join key; a rollup's align now reads the arm's built outputs.
      (4) `find_source` did not find an arm column a FULL join had emitted
      under its partner's address once the consumer folded
      (`with a as select d, sum(x), grouping(d) as g union join d = e by
      rollup (d)` read with its flag). (5) `apply_child_merge` re-pointed a
      passed-through rename (`dept as d`) at itself when the rename node
      folded into the pass. (6) `find_source` and `_resolve_output_target`
      returned a same-address copy over the folded CTE's own column, whose
      lineage is the one the pass rewrote. (7) ORDER BY on a handle
      re-derived the expression where a visible output already carries it
      (`render_order_item`).
    - **Gate.** `tests/engine/test_duckdb_rollup_statement_laws.py` runs 100
      bodies as a statement and as hand-written DuckDB SQL, bare and under
      ORDER BY + LIMIT; the rowset laws keep the statement as their oracle.
    - **Found, not fixed.** A persist whose select hides a column writes a
      table one column wider than its INSERT (`to_datasource` lists hidden
      outputs), and a rollup always hides its injected flags, so
      `persist ... from select ... by rollup` fails at the warehouse, on
      main as here.
    - **Not yet.** The arm is still planned by the mutator, so every site
      above stays live for the arm's own pass, and a merge arm or union arm
      carrying a spec is still a mutated select. Next, in order: (a) move
      the post-aggregate scalars and HAVING out of the arm into the outer
      select, leaving a pure arm (keys, aggregates, flags) (landed, fifth
      slice below); (b) plan
      the arm as a STANDARD select and have the generator set the grouping
      sets on its root `GroupNode`, with a per-grouping-set union as the
      fallback where the arm is not one group; (c) delete the mode from
      `BuildAggregateWrapper` and the sites above with it.
    - **Third slice: the syntax.** `rollup((select ...), k1, k2)`,
      `cube(...)` and `grouping_sets((select ...), (k1, k2), (k1), ())` are
      the authoring forms, in both grammars. A call is read three ways:
      spread into a query (`select *rollup(...) having ... order by ...
      limit ...;`), named (`with r as rollup(...) [-> (names)]`), or inline
      (`from rollup(...) -> (names) select ...`). Each hydrates to the arm
      select carrying the spec and reaches `lower_grouping_select` /
      `lower_statement_grouping` unchanged, so the generated SQL did not move.
      An inline or signed call's handles live in a per-statement namespace;
      its signature names are bound only while the reading select hydrates
      (`SemanticState.name_bindings`) and shown through
      `SelectStatement.labels`. The `by rollup` select clause still parses, to
      raise a migration error naming the call; a merge and a persist can no
      longer carry a spec directly and read a named call instead.
      `local_scripts/migrate_by_rollup.py` rewrites the clause.
    - **`select *<call>` is the one statement form for every TVF.** `*`
      spreads a relation's outputs into the select, so a new TVF needs no
      statement keyword and `*union(...)` is never the `union(a, b)`
      expression. `-> (names)` is the positional signature only; `--name` in
      it binds a column without showing it. Decided, not built: `*@name(args)`
      for a user-defined TVF (beside the scalar `@name(args)`); more than one
      spread, as `*f(...) as x, *g(...) as y` with a declared join on their
      keys; a spread beside other select items; a call as another call's
      argument (`*f(*g(...))`); `scalar(*f(...))` for a one-row, one-column
      call.
    - **The statement is the select over the TVF.** With the clause gone, a
      spec reaches a statement only through `select *rollup(...)`, so the
      unsigned spread lowers where it is hydrated (`_spread_grouping`,
      `rowset_rules.py`) instead of at every statement plan's finalize: the
      arm (with any HAVING and the ORDER BY it sorts on) is finalized, lowered
      to the TVF, and the statement is the select over its handles, each
      labelled with its arm column through `SelectStatement.labels`, the
      contract a signed spread and `*union(...)` already use. Deleted:
      `lower_statement_grouping` and its hook in `finalize_select_tree`,
      `SelectStatement.relational` / `planned` / `relational_names`, and the
      authored-versus-planned pair in `_process_query`. A grain-less arm (no
      keys, nothing to infer) stays the statement, as before.
    - **Fourth slice: the group owns its grouping sets (step (b), ownership
      half).** Below the planner, nothing reads an aggregate's mode any more.
      `BuildGroupingSets` (mode, `by`, sets) is decided once, where a
      `GroupNode` resolves to a real GROUP over the rollup aggregates it
      computes itself (`computed_grouping_sets`), and rides
      `QueryDatasource.grouping_sets` (identity: a ROLLUP of a group is more
      rows) and `CTE.grouping_sets`. The renderer reads the CTE's spec, where
      it re-derived the mode from every locally computed output on every CTE
      (`_get_aggregate_grouping`, with its three mixed-mode raises, and
      `_grouping_has_empty_set` are gone). The group's rolled keys are marked
      nullable off the same spec. Five readers moved off aggregate lineage onto
      it: `CollapseSingleParent` (an AGGREGATE fold is refused for a CTE that
      runs the pass, and `renders_grain_matched_aggregate` excludes it;
      `has_nonstandard_aggregate_grouping` deleted), `SimplifyNullSafeJoins`
      (`_rollup_injects_null`), `UpgradeOuterFromKeySetEquivalence`
      (`_emits_grouping_set_rows`: the pass, or a parent's rows carried without
      a regroup), and `MergeNode`'s no-regroup-above-a-pass rule (reads its
      parents' datasources). A fold that moves the child's aggregates onto
      its parent moves the pass with them (`carry_child_state`): the fuzzer's
      `rollup_over_rowset_extra_dim` lost its ROLLUP under
      `MergeIrrelevantGroupBy` until it did, where the old mode rode along on
      the aggregates. Instrumented at render over the rollup-touching suite,
      `tests/optimization` and the fuzzer, the CTE's spec agrees with the old
      aggregate scan on every rendered CTE; the one reader that disagreed (a
      passthrough of the pass's rows, 8 tests) is the parent walk above.
      `test_rollup_grouping_sets_owner.py` pins the owner, the render (red on
      `main`: clearing the CTE's spec still rendered GROUPING SETS) and the
      fold. Suite SQL capture (`sqlcap`, `PYTHONHASHSEED=0`, laws included,
      53,500 tests), each moved test re-run serially on both sides: one plan
      moved, in 10 `test_duckdb_rollup_tvf_laws` reads (a flagless read of a
      body with a `grouping()` label). The AGGREGATE-fold refusal looked
      through a rowset handle at its content's mode, so the dedup group above
      the rename (no pass of its own) was refused the fold on `main`; read off
      the CTE it folds, and the label renders in the outer select instead of
      inside the ROLLUP CTE, same CTE count, rows held by the law oracle. The
      rest is xdist CTE naming, column order and temp paths. Corpus 0 moved;
      the suite fails the same 25 tests as `main`.
    - **Measured, not landed: the arm planned standard.** The other half of
      step (b) was prototyped: the arm's factory without the spec (its
      aggregates and flags standard), and `gen_rollup_select` stamping the
      spec on the first `GroupNode` of the arm's single-parent chain. Both law
      suites pass (240/240), and so do 5,276 of the 5,419 tests that touch a
      rollup. The 143 failures are the two things the planner's mode still
      buys, and both are step (a)'s, not (b)'s:
      - *Post-aggregate columns planned beside the pass* (windows, a scalar
        over two measures, a label over `grouping()`;
        `test_rollup_multi_window`, `test_duckdb_rollup_window_inline_aggregate`,
        `test_duckdb_rollup_rename_backjoin`). Standard planning computes two
        windows in sibling branches and joins them back on the visible keys,
        which a rollup repeats. Written over the TVF's handles instead, with
        the flags in the relation's identity, the same windows plan correctly
        today: `rank() over (partition by r.gc + r.gl ...)` over
        `with r as rollup((select category, cls, sum(amount) as total,
        grouping(category) as gc, grouping(cls) as gl), category, cls)`
        reproduces `test_rollup_multi_window`'s oracle row for row. So (a) is a
        parse-level rewrite (lift each post-aggregate column out of the arm,
        re-pointed at the handles, minting hidden arm columns for inline
        aggregates), not planner work.
      - *Several facts under one pass* (`test_derived_key_domain`'s
        two-facts and region cases, `test_duckdb_rollup_region_domain`).
        Standard planning groups each fact on its own and joins the groups;
        a rollup needs them in one pass over the joined stream, which is what
        `_partition_grouped_aggregates` does for a mode today. After (a) that
        rule is all the planner needs from the arm: a select-level "one pass"
        flag in place of the per-aggregate mode, which is what (c) deletes.
    - **Fifth slice: the arm is the pass (step (a), landed).** Every grouping
      call lowers through `lower_grouping_arm` (`rowset_rules.py`): named,
      inline-signed, spread and subquery alike. `rollup_lift.split_arm`
      keeps in the arm only the pass: keys, aggregates and grouping flags.
      A window, a BASIC column that reads an aggregate, the HAVING, the ORDER
      BY and the LIMIT move to a select over the pure arm's relation
      (`outer_select`), re-pointed at its handles. An aggregate written
      inline in a lifted column (`order by sum(w)`, `grouping(g1) = 1` inside
      a CASE) becomes a hidden arm column, and so does a named one the arm
      does not show. Each output is labelled with the arm column it shows
      as, so the statement, a named rowset's handles and a signature read
      the authored names. A column reading a row-level value no handle
      carries leaves the arm as it was. Three facts carry the arm's meaning
      across:
      - A rank of a tuple (`rank(g1, g2) over ...`) ranks the relation's
        rows: its tuple gains the grouping flags, since the visible keys do
        not tell a subtotal from a NULL key (`_ranked_by_identity`).
      - The outer select reads every handle, hidden ones included, so a read
        of the relation never dedups its identity.
      - HAVING stays the outer select's HAVING, which filters after the
        window as a plain select's does. On a plain select
        `rank() ... having total < 25` ranks first, and the arm did the
        same; a WHERE would have re-ranked.
      - **Fixed on the way (`main` bug):** a named rollup read through its
        handles (`with r as rollup((select g1, total, rank() over (order by
        total desc) as rk, total * 2 as dbl), g1) -> (a, t, k, d)`) planned
        the window beside the pass and joined it back on the visible `g1`.
        The subtotal NULL and the data NULL fanned out: 6 rows, ranks 1 and
        3 for the same row. It is now 4 rows, `test_rollup_arm_lift.py`
        (red on `main`, with the pure-arm pin).
      - **Render.** A labelled output that resolves to a handle renders
        through the handle when the parent also lists the arm column as its
        own (`_parent_has_own` in `sort_select_output_processed`); the
        parent never projected that name.
      - **Gates, against `c996f28`:**
        - Corpus (208 statements, tpc-ds aggregates included): 1 moved.
          q67 has the same 3 CTEs and joins under longer handle aliases
          (3,424 to 4,385 characters; its size budget is rebaselined), and
          its rows are checked by `test_sixty_seven`.
        - Rollup suites (both law files, 379 tests): green.
        - Full suite: the same credential-bound failures as `main`, plus
          `the_look`'s known one.
        - Fuzzer 522/522.
        - Two test edits. `test_grouping_membership_in_having_routes_to_having_not_where`
          no longer asserts that the text has no WHERE: the outer HAVING
          renders as a WHERE over the materialized flags, after
          aggregation, and DuckDB executing it is the check. q67's budget
          log is rebaselined.
      - **What it buys (b).** The arm planned standard failed 143 tests in
        the prototype, on two shapes. One was post-aggregate columns
        planned beside the pass; this slice moves every such column out of
        the arm. The other, several facts under one pass, still needs the
        select-level one-pass flag. Step (b) is now that flag plus the
        prototype.
    - **Sixth slice: the arm is planned standard, the pass is the select's
      (step (b), and the mode half of (c)).** No aggregate carries a
      grouping mode any more: `BuildAggregateWrapper.grouping` and
      `.grouping_sets` are deleted. The factory still keys a bare aggregate of
      a spec'd select on the spec's keys, in the spec's order, and skips the
      FD reduction of that `by` (a rolled key is a subtotal level), but it
      writes no mode. The pass is a fact of the arm's planning scope:
      `gen_rollup_select` sets `BuildEnvironment.grouping` (a
      `BuildGroupingSets`) on the arm's build environment, keyed by the `by`
      the factory gave a bare aggregate, and `BuildEnvironment.pass_of(c)` is
      the one question every reader asks: an aggregate at the pass's keys is
      one of its outputs (`BuildGroupingSets.computes`).
      - **The one-pass flag** is that environment field. The concept graph
        reads a node's grouping mode off it, so `_partition_grouped_aggregates`
        still co-sources every member in one pass (the flags beside the
        measures, two facts joined below the pass), and `GroupNode` takes the
        pass itself when it computes a member (`GroupNode.grouping_pass`,
        never skipped as a grain match). Nothing stamps a node after the
        plan.
      - **Readers moved off the aggregate's lineage**, each onto the
        environment or the datasource that owns the pass:
        `null_provenance.rollup_padded_addresses` (the datasource's
        `grouping_sets`), `rollup_padded_keys`, `reads_a_rollup`,
        `join_plan`'s pinned-grain walk, `region_reads`, the axis-widening
        `_grouping_pass_sibling_axis_members`, `gen_aggregate` and
        `_renders_nonstandard_grouping`, `datasource_nodes`' forced group,
        and the strategy builder's `node_nulls_grouping_keys`,
        `_groups_null_grouping_keys`, `_nonstandard_grouping_key_addresses`,
        `_aggregate_scalar_inputs`, `_parents_already_at_input_grain` and
        `_renders_grouping_rows`. Deleted: `nonstandard_grouping_spec`,
        `nonstandard_grouping_lineage`, `computed_grouping_sets` and the
        mode term of `_concept_is_relevant` (a `grouping()` flag only exists
        under a spec). `_standard_rollable` and the scope diagnostics' rollup
        label lost their mode term: the statement-level partial election
        never sees an arm aggregate behind the TVF boundary.
      - **One semantic change, pinned.** An aggregate pinned at exactly the
        pass's keys (`sum(v) by g1` in `rollup(..., g1)`) is now a member of
        the pass. On `main` it was its own standard group joined back
        null-safe on `g1`, so the grand-total row read the data-NULL group's
        value (7 where the pass says 42): the collision the TVF exists to
        prevent. An aggregate at another grain (`max(v) by id`) stays its own
        group, as before.
      - **Gates, against `c1647f9`:** corpus (204 statements) 0 moved. The
        rollup-touching files (109 test files, 12,450 tests, both law files
        included): the same 18 credential-bound failures as `main`. The two
        law files: green. Full suite, laws included (53,100 passed): the
        credential-bound failures and `the_look`'s known one, as on `main`.
        Fuzzer 522/522.
        `test_rollup_arm_standard.py` pins the mode-free wrapper and the
        pinned-at-keys rows (both red on `main`), two arms of one statement
        each running their own pass, and an aggregate at another grain.
      - **What is left of (c).** The planner-side readers above are still
        live: they now ask the select's pass instead of each aggregate's
        mode, so the "about a hundred sites" are about twenty-five, each a
        one-line `pass_of`. Whether each is still needed with the arm
        isolated behind its TVF is an ablation per site (the
        `rollup_padding` join rule, `rollup_padded_keys` in the demand pass,
        `node_nulls_grouping_keys`' FINAL exemption, `_fold_rollup_key_dims`,
        the `grp:` bucket segment), not a refactor. The author-side
        `AggregateWrapper.grouping` survives only as the factory's marker that
        a bare aggregate took the spec's keys.
    - **Seventh slice: the readers ablated (the rest of (c)).** Each of
      the 28 planner sites that asked the pass was switched off alone against
      the rollup-named test files (34 files, 4,110 tests). The survivors were
      then switched off together against every rollup-touching file (111
      files, 12,500 tests), the corpus, the fuzzer and a suite-wide SQL
      capture (serial re-runs on both sides, CTE names normalized). A site
      that moved a row or a plan stays. 14 are deleted (about 125 lines net):
      - The keyless-join guard's padded-axis exclusion, and its unit pin.
      - The spine skip over a pass parent (`group_graph`).
      - `node_nulls_grouping_keys` in the row-stream dedup.
      - `_aggregate_scalar_inputs`' pass term.
      - In `condition_placement`: the uncovered-contributor skip, and the
        pass exemption in `accumulated_atoms_above`. A unit row of
        `test_v4_final_extra_sides` built that graph by hand and is dropped.
      - `rows_above_a_rollup` and the pass term of `region_reads`' `one_pass`.
      - `_grouping_pass_sibling_axis_members`: a flag now takes no axis
        widening at all.
      - The pass skip in `join_plan`'s pinned-grain walk.
      - `_renders_nonstandard_grouping` and the forced group in
        `gen_aggregate` and in `datasource_nodes`. `GroupNode.grouping_pass`
        already refuses the grain-match skip.
      - The `grp:` bucket-id segment: `partition_aggregates` splits a pass's
        members from standard ones before any bucket exists.

      Suite SQL: the 14 together move no plan. Corpus 0 moved, fuzzer
      522/522, and the rollup files fail only the credential-bound tests
      `main` fails.

      **Kept for rows**, each with the test that fails without it:
      - `_null_alike`'s rollup term:
        `test_grouping_set_join_not_narrowed::test_rollup_grand_total_survives_a_subset_join_back`.
      - The `rollup_padding` join rule and `_one_read`'s pad check:
        `test_duckdb_fuzzer_regressions::test_rollup_label_over_union_joined_rowsets`.
      - `_groups_null_grouping_keys`:
        `test_rollup_extra_leaf_dim_dedups_pairs` and `..._with_grouping_sets`.
      - `_nonstandard_grouping_key_addresses`:
        `test_duckdb::test_grouping_over_aliased_rollup_key_builds`.
      - `region_domains`' `one_pass`:
        `test_derived_key_domain::test_rollup_by_an_absent_key_counts_the_region`
        and `test_scalar_folded_into_pass_reads_its_rewritten_aggregate`.
      - `_renders_grouping_rows`: 7 `test_duckdb_rollup_rename_backjoin` tests.

      **Kept for plan size.** Rows hold without each of these; the plans
      grow.
      - `node_nulls_grouping_keys`' FINAL exemption: q36, q70 and q86 gain a
        regroup above the pass that re-projects every flag (corpus).
      - The demand pass's padded keys (`rollup_padded_keys`), including the
        rollup-key PADDED region domain: 18 suite plans larger, none
        smaller.
      - `condition_placement`'s pass host term: 4 plans larger.
      - `_parents_already_at_input_grain`'s pass term: 2 plans gain a CTE.
        The rest only reorder.
      - `_fold_rollup_key_dims`: 4 plans gain a CTE and a join
        (`test_rollup_sibling_column_join_preserves_subtotals`, two
        subset-join rollups, a ranked grouping partition). 10 rollup law
        reads get 32 characters shorter, with a scalar over a key computed
        above the pass. Narrowing the fold to dims that a later read
        cannot compute above the pass is the open half.

      **Not ablated:** the one-pass flag itself (the concept graph's mode,
      `partition_aggregates`, `GroupNode.grouping_pass`), and
      `null_provenance.rollup_padded_addresses`, which feeds the kept join
      readers. They own the pass. `reads_a_rollup` was not measured.

11. **One owner for a filter's rendered form (handoff 2.3(b), first
    slice, landed).** A filter virtual renders three ways: a per-row CASE,
    bare content when the CASE is redundant, or MAX(...) when a grouping
    CTE's grain holds its keys but not its predicate (the collapse). The
    redundant-CASE test was written three times: the renderer
    (`_render_concept_sql`, own WHERE or `_filter_guaranteed_by_parents`),
    the collapse and `_has_local_aggregate` (own WHERE only). It is one
    function now, `execute.filter_case_elided`, and the dialect's copy is
    gone.
    - **The disagreement was live.** A CTE whose parent's HAVING guarantees
      a filtered key's predicate rendered it bare but still collapsed it:
      `max("p"."city") ... GROUP BY "p"."city"`. Now it stays a group key.
      Suite capture (`PYTHONHASHSEED=0`, 53,734 tests, re-run serially
      against base to clear xdist noise): one plan moved,
      `test_oracle_windows_laws[255]` base and summary, 18 characters
      smaller, rows checked by the oracle.
      `test_filter_guaranteed_by_parent_stays_group_key.py` pins it (red on
      `main`).
    - **The predicate arm of `_has_local_aggregate` is deleted.** It counted
      a filter as aggregate-bearing when its un-elided CASE read an
      aggregate computed in the CTE. A census over the whole suite (53,321
      tests) recorded no firing: the planner materializes a filter's
      predicate inputs in a parent, so the aggregate is never computed
      where the CASE renders.
    - **The rest is pinned.** Each site got an off switch, run alone under a
      SQL capture against the tests it fires in (357 for the collapse, 3,524
      for the elision; noise floor from a second baseline run, residual moves
      re-run serially). Every switch fails tests:

      | site | tests failing with it off |
      |---|---|
      | keyless one-row collapse | 2, `test_outer_where_pushes_into_global_agg` |
      | collapse of a parent-computed filter | 2, `test_rule_soundness_laws::test_filtered_value_collapses_to_its_key` |
      | collapse of a filter computed here | 10, q16, q95, `test_filter_concept_is_a_value` |
      | an atom on a collapsed filter is HAVING | 19, filters oracle laws and sweep |
      | aggregate over a collapse is its one-row formula | 16, q78, q95, `test_filtered_count_at_regroup_grain` |
      | a parent guarantees the predicate | 5, q16, q94, q95, `test_aggregate_filter_uses_having` |

    - **Measured, not landed: the collapse stamped at planning.** The
      collapse is a fact about a (concept, CTE) pair, read most often for a
      concept that is only an aggregate's argument in a CTE that does not
      output it, and often only after `CollapseSingleParent` folds the
      per-row CTE into the group. A birth-time stamp of each CTE's outputs
      missed every firing in the sampled test files. The planner-owned form
      remains the handoff's lineage substitution.

    Gates, against `7935105`: corpus (204 statements) 0 moved; fuzzer
    522/522; suite, laws included, fails the same 36 environment tests
    (BigQuery and Snowflake credentials) as `main`.

12. **One owner for a zero-filled COUNT (landed; the handoff's "wrong
    stage" COUNT to `coalesce(..., 0)`).** A COUNT renders `coalesce(n, 0)`
    where a join pads it, since a count over no rows is 0. The merge stamped
    the region-padded half (`MergeNode._zero_filled_counts`), but the CTE
    re-derived the rest at render from its own nullable list, grouping flag
    and rollup list, and the renderer, predicate pushdown and join upgrade
    each asked it. `execute.zero_filled_counts` is now the one rule:
    `QueryDatasource` applies it at construction, and `CTE.zero_fills_count`
    / `zero_filled_counts` only read the result. The merge's stamp is kept
    apart as `region_zero_filled`.
    - **The CTE's half was most of it.** A census over the suite (53,700
      tests): 934 decisions in 42 test functions came from the merge's
      stamp, 1,825 in 47 from a padded non-grouping CTE, and 468 in 4 from a
      re-summed partial in a grouping CTE.
    - **A plan-time stamp drifts unless the grouping flips re-decide it.**
      Four optimizer sites change `group_to_grain` after planning:
      `CollapseSingleParent`'s aggregate merge, an inline with `force_group`,
      `DropIdentityGroup`, and the existence-HAVING fold. Stamping without
      them moved 71 plans (57 gained a redundant coalesce; 14 lost a pushdown
      that reads the stamp). They now call `CTE.regroup`, which applies the
      same rule to the new shape. A flip to grouping keeps only the region
      stamp, because its counts are read from a padded parent. Dropping that
      too failed 33 region row pins (`test_derived_key_domain`,
      `test_unmodelled_regions`, `test_duckdb_rowset_null_group_rejoin`,
      `test_outer_padding_null_not_a_value`).
    - **Either spelling may be the COUNT.** A nullable entry and an output
      can share an address with only one of them a COUNT: a rowset handle
      over the count, or a count only the WHERE reads. Asking the output
      alone failed the same 33 pins. The rule accepts either.
    - **One plan moved.** In `test_materialization_invariance` (statement-wide
      gate over `*rollup(...)`), `n` is now coalesced in the final select.
      The arm's count is nullable only because the group marks values derived
      from a rollup key nullable. Before, the renderer asked about the
      statement's spelling, which is not a COUNT. The answer is the same: a
      count is never NULL there, and the twin-row assertion passes.
    - `tests/test_zero_filled_count_owner.py` pins the ownership (red on
      `main`: there the CTE re-derived the answer from its own nullable list).

    Gates, against `7ddf99c`: corpus (206 statements, tpc_ds aggregates
    included) 0 moved; suite SQL capture under `PYTHONHASHSEED=0`, with the
    moved tests re-run serially on both sides, 1 statement moved, 0 outcomes
    changed; fuzzer 522/522; suite fails the same 36 environment tests as
    `main`. `sqldiff.py` now normalizes `MATERIALIZED` CTE names and the
    checkout path; before, both read as moves.

13. **One owner for a coalesced key read (landed; the handoff's last three
    "wrong stage" COALESCEs).** A column reads one parent column, or a
    coalesce of several: every member of an outer-join key class (any side
    may be the padded NULL), or every in-scope source of a multi-source
    entry unless an INNER join equates them on the key. That rule was
    written four times, and only the renderer's copy was whole:
    `safe_get_cte_value` (key class over in-scope sources, then the
    FROM-scope filter and the INNER collapse), `CTE.render_binding` (key
    class and raw sources, which decides GROUP BY dedup),
    `filtered_aggregate._reads_source` (key class and raw sources) and
    `join_upgrade._renders_exclusively_from` (raw sources only). It is one
    method now, `CTE.column_reads`, and the four read it. The join ON clause
    had a second grouping rule of its own: an outer join coalesced every
    left side of one right key, and anything else went through
    `coalesced_key_groups`, which the optimizer's join proofs already read.
    - **The ON clause's outer branch was redundant.** A census over the
      suite (53,600 tests): it fired 884 times in 86 test functions, and
      `coalesced_key_groups` put the same pairs in one group every time.
      It is deleted; the renderer, `inner_join_key_sources` and the join
      upgrade's proofs read the one grouping.
    - **The disagreement was a soundness hole, not a plan move.**
      `_renders_exclusively_from` let a consumer's rejection of NULL on an
      outer-join key class member prove its producer non-null, though the
      consumer renders the key `coalesce(a.k, b.r)`, which masks a padded
      NULL. No suite shape reaches it;
      `test_execute_models.py::test_a_coalesced_key_carries_no_rejection_to_one_producer`
      pins it (red on `main`).
    - **Not moved: the `left_local` pin in `_render_left_concept`.** It
      pins an ON key to the left base's own column when the generic render
      might read another source. Asking `column_reads` instead of the raw
      source count failed 15 law tests: the INNER collapse picks the
      lexically first source, which can be the join's own right side, and
      the key renders `"c"."k" = "c"."k"`. It keeps the raw count.

    Gates, against `0450ee9`: corpus (204 statements) 0 moved; fuzzer
    522/522; suite SQL
    capture under `PYTHONHASHSEED=0`, the 1,285 statements that moved under
    xdist re-run serially on both sides: 40 moved against a base-to-base
    floor of 37, the 5 left over being assertion column order and an
    environment skip, so 0 plans moved; suite outcomes match `main` but for
    `test_rank_beside_partial_merge::test_a_rank_and_its_total_need_their_own_node`,
    an xdist ordering failure that passes serially on both sides.

14. **The planner narrows on its own WHERE (landed; the planned half of
    handoff 2.1 step 4).** `UpgradeJoinOnGuards` flips outer joins on three
    proof channels: the CTE's own condition as the planner built it, a
    condition an optimizer phase pushed there, and a consumer's rejection
    (`_external_forced_map`). `local_scripts/sql_ab/guard_census_plugin.py`
    decides every flip again without the consumer proofs and on the CTE's
    planned condition, and names the weakest channel that still flips it.
    Over the suite (53,600 tests) the base made 1,539 flips in 760 tests:
    475 on the planned condition alone (335 in the early pass before
    `UnionDimPushdown`), 851 on pushed conditions, 204 on consumers. The
    planner had every input of the 475. It missed them three ways:
    - **A FULL ignored `IS NOT NULL`.** Its proofs are the conservative
      harvest, since a merged key renders as a cross-side coalesce. A
      column no other dataset of the merge holds renders off its side
      alone, so the full harvest proves that side through it
      (`_exclusive_addresses`; a column a later join's side shares is
      excluded, since it renders coalesced).
    - **The padded left side was the ON clause's sources.** A RIGHT/FULL
      pads the whole left-deep stream, so a WHERE on a dimension joined
      INNER before it (`date.year` beside q75's FULL to returns) proves the
      left present. `_stream_sources` reads the stream, through exclusive
      columns only.
    - **A later INNER equality was not a proof.** A NULL key matches nothing,
      so a padded side whose key a later plain INNER reads keeps no padded
      row (q91: customer LEFT, then an INNER to the address on the
      customer's `address_sk`). `narrow_joins_read_by_inner`, to a fixpoint;
      a coalesced left, a null-safe pair and an opaque binding prove
      nothing, as in the optimizer's `_add_inner_join_key_proofs`.
    - **Ordering matters.** The INNER rule may move a FULL to LEFT or RIGHT
      only in the first narrowing step. After `compute_outer_null_status`
      orders the sources, a FULL that changed which side it preserves left
      a `union join` key reading the padded side
      (`test_union_join_anchor_where_precedes_the_rowset_pairing`, two rows
      lost). The second step narrows to INNER only, and those FULLs stay the
      optimizer's.

    After: 1,080 flips in 535 tests, 12 on the planned condition (5 of them
    the `union join` FULLs above). The optimizer rule stays: the pushed and
    consumer channels are the open half, and they need the pushed conditions
    visible to the planner.
    `tests/modeling/tpc_ds_duckdb/test_planner_owned_join_narrowing.py` pins
    the FULL and the INNER chain at plan time (both red on `main`).

    Gates, against `c7e5727`: corpus (206 statements) 5 moved, rows checked
    by their TPC-DS tests. q30, q30-alt and q78 shrink (an INNER at plan
    time leaves no stale null-safe pair). q75 and q80 push an item filter
    into each sales arm, because the item join is INNER before
    `UnionDimPushdown` runs. On sf=1 the rows are identical, q75 runs in
    77ms against 98ms, and q80 is unchanged; q75's log is rebaselined
    (7,043 to 7,498 characters). Suite SQL capture under `PYTHONHASHSEED=0`
    and xdist: 1,074 statements moved, 1,050 of them the same length
    (column and GROUP BY order); 3,582 characters fewer in all, 7 more
    joins. Of the 8 that grew, q75, q80 and two `test_union_dim_pushdown`
    tests are the arm pushdown above, two scoped window joins are a FULL
    narrowed to RIGHT, and two merge-bridge reads name the merged key's
    twin; each asserts rows. Fuzzer 522/522. Suite: the same
    credential-bound failures as `main`, and the xdist-order
    `test_rank_beside_partial_merge` failure that passes serially.

15. **The planner narrows on its consumers' filters (landed; the pushed
    and consumer channels of handoff 2.1 step 4, first slice).** Seam 14
    left 1,059 `UpgradeJoinOnGuards` flips over the suite: 863 on a
    condition an optimizer phase pushed into the CTE, 175 on a consumer's
    rejection (`_external_forced_map`), 12 planned and 9 in CTEs the
    optimizer built. The pushed and consumer channels are one fact the
    planner already holds: a WHERE or HAVING on a node above the merge (the
    HAVING wrap, a staged filter's select, a parent merge's own WHERE).
    `consumer_proofs.narrow_for_consumers` runs once `_plan_query_node` has
    the statement's tree. It walks it consumers first and hands each
    outer-joining merge what all of its consumers reject, on columns read off
    that merge alone. The merge reads that into the same harvests as its own
    WHERE (`MergeNode.consumer_proofs`), and the plan above it is resolved
    again.
    - **What passes a node.** Rows pass a plain select, a merge and a group
      that is not a grouping-set pass unchanged; a window, unnest, limit,
      union or rowset boundary stops the proof. Through a group only a key
      passes: a rejected key's group holds only rows with that key NULL,
      but dropping a padded row changes the aggregates of the group it
      joined. A count the node zero-fills is 0 on a padded row, and a
      partial aggregate a regroup rolls up is not a row value, so neither
      passes, and a merge with a LIMIT takes nothing from above it.
    - **One relation, every consumer.** Nodes are keyed by the relation
      they resolve to (`QueryDatasource.identifier`), which does not
      include join types: two nodes that render as one CTE take only what
      all of their consumers reject. In `test_relation_rollup_laws`
      (332 of the flips left) the narrowed join is in a CTE also read under
      an unnest, so it stays the optimizer's.
    - **Two stamps the narrowing must not move.** A merge's partial
      stamp: the rows it drops are rows every consumer drops, so an
      address it bound completely before stays complete
      (`MergeNode.unfiltered_partials`). Without that, the unnest filter
      laws re-joined the tree table above the narrowed merge (one more CTE
      and join each). Nullability: a node keeps what its first resolve
      found nullable (`StrategyNode.resolve`), so the narrowed merge and
      each reader drop the padding their parents no longer report before
      they are resolved again. Without that, a reader kept an
      `IS NOT NULL` and a null-safe key the optimizer used to strip
      (`test_window_expression_join`).

    After: 608 flips in 298 tests (pushed 433, consumer 157, planned 12,
    new CTE 6). q46's FULL to the bought rowset is INNER at plan time, q77's
    three FULLs to returns are LEFT and q44's FULL is RIGHT
    (`tests/modeling/tpc_ds_duckdb/test_planner_owned_join_narrowing.py`,
    red on `main`). Open: the consumer channel's flips carry no condition
    on the flipped CTE, so their proof is a consumer's join (likely an
    INNER equality on the merge's key, unmeasured), and a relation shared
    with a stopped reader.

    Gates, against `649ebd0`: corpus (206 statements) 0 moved; fuzzer
    522/522; suite SQL capture under `PYTHONHASHSEED=0` and xdist: 991
    statements moved, 966 of them the same length, 2,694 characters fewer
    in all, joins and CTEs unchanged. The 13 that grew do so by 1 to 6
    characters: coalesce operand order, a merged key read off its twin
    column once the join is INNER, and one FULL rendered LEFT
    (`test_membership_set_is_no_side_of_the_merge_hosting_it`); each
    asserts rows. Suite: the same credential-bound failures as `main`, and
    the xdist-order `test_rank_beside_partial_merge` failure that passes
    serially.

16. **The planner narrows on its consumers' joins (landed; the consumer
    channel of handoff 2.1 step 4, second slice).** Seam 15 left 157
    consumer-channel flips that carry no condition on the flipped CTE: the
    proof is a consumer's join equality (`_inner_pair_rejections`). A NULL
    never matches `=`, so a parent row NULL on a column a consumer joins on,
    on a side the join does not preserve (both of an INNER, the right of a
    LEFT, the left of a RIGHT), reaches nothing above it.
    `consumer_proofs.join_rejections` reads that off each consumer's
    resolved joins (null-safe pairs, a coalesced left and opaque bindings
    excluded) into `ConsumerProofs.keys`, which passes up a node as the
    filter proofs do.
    - **A partial binding still proves its side.** The merge's own WHERE
      cannot force a side through a column bound partially there
      (`_unprovable_addresses`). A consumer's join can: a column only the
      padded side holds is NULL on every padded row, whatever values the
      side lacks. `JoinProofs.key_proofs` forces a side through a column
      it alone renders (`grain_utility._keys_force`); without that, the
      flights' `~carrier_code` in `test_dimension_chain_oracle_laws` kept
      every one of these flips the optimizer's. A join key, or a pseudonym
      another dataset holds, renders coalesced with the other side and is
      not NULL on a padded row: a `subset join cust = members.mid` merge
      narrowed on its reader's INNER on `cust` lost the member with no sale
      (`test_explicit_is_not_null_matches_directional`).
    - **A narrowed merge rejects more.** A merge's own joins are read after
      it takes its consumers' proofs and is re-resolved, so a RIGHT it
      narrows to INNER hands its parent the rejection the INNER makes.
    - **A consumer's join type is not fixed.** Re-resolved over a narrowed
      parent, a merge may preserve the side it dropped before: in tpc_h
      adhoc07 the order lookup's narrowing left the summed side alone
      padded, and the root merge it was keyed on went from INNER to RIGHT,
      keeping the NULL order row its INNER had dropped. So the plan the
      join channel built is checked (`_keys_hold`): when any narrowed
      merge's consumers no longer reject its keys, the plan is restored and
      narrowed on the filter channel alone. Over the 600 dimension-chain
      laws the check fails in 6 of 583 compiles.
    - **A regroup by its own key folds.** A narrowed merge can leave a
      `group(x) by k` over rows already at `k` as a projection, its own
      CTE. `rename_reference` now reads any GROUP's content as the rename
      (the bare render is still confirmed by `consumed_parent_column`), so
      `CollapseSingleParent` folds it into the merge it reads.

    The unnest shape seam 15 left (332 flips in `test_relation_rollup_laws`)
    is not a row proof the planner can make. Its flips come from
    `PredicatePushdown` pushing the root's `ecoregion_id = 1` into the
    unnest CTE as a filter on the element, then from there into the parent
    CTE's own `ecoregion_id` column: under `merge ... into` the element and
    the parent's column are one address. No consumer rejects the parent's
    padded rows as rows: the merge above reads the key coalesced, and the
    unnest's consumer reads it as its padded side.

    After: 529 flips in 263 tests (pushed 431, consumer 77, planned 12, new
    CTE 9), against 597 on `b85e285` measured the same way (seam 15's 608
    was another machine's run). `test_cluster_key_lookup` has none left and
    `test_dimension_chain_oracle_laws` 46 of 78; the consumer flips left are
    shapes the check above rejects, a key that renders coalesced, and
    `test_semi_join_pushdown`'s CTEs the optimizer builds.
    `tests/discovery/test_consumer_join_narrowing.py` pins the partial
    column's narrowing and the regroup's fold (both red on `main`).

    Gates, against `b85e285`: corpus (204 statements) 1 moved, q18 (4 CTEs
    to 3, the regroup folded; rows checked, log rebaselined). Fuzzer
    522/522. Suite SQL capture under `PYTHONHASHSEED=0` and xdist, leaving
    out `tests/scripts` (statement counts vary run to run) and the tests
    that errored in the base run: 2,330 statements moved, 1,557 the same
    length, 23,901 characters, 122 CTEs and 9 joins fewer. Of the 43 that
    grew, 34 are `test_dashboard_queries` batch compiles the base run
    captured twice (each statement is a character shorter); the others are
    oracle laws and `test_cluster_key_lookup` reading a column off a
    narrowed side (1 to 40 characters), and
    `test_group_to_always_splits`, where `SemiJoinPushdown` now restricts
    the population twin to the keys its INNER reader keeps (whole groups
    only). Each asserts rows. Suite: the same credential-bound failures as
    `main`.

17. **The planner narrows on a consumer's join through a key it reads off
    one side (landed; the consumer channel of handoff 2.1 step 4, third
    slice).** Seam 16 left 77 consumer flips, 46 of them in
    `test_dimension_chain_oracle_laws`. `_keys_force` refused every join
    key, on the ground that a key renders coalesced with the other side.
    It does only where the merge reads it off more than one source: with
    the flights binding `~tail_num` and the aircraft binding it complete,
    `resolve_concept_map` never reads the partial binding, so the merge
    renders `tail_num` off the aircraft alone. A padded aircraft row is
    NULL there, and the aircraft lookup above, which joins on `tail_num`,
    drops it.
    - **What the merge read, when it took the proofs.**
      `consumer_proofs.single_source_reads` records, as a merge takes its
      consumers' proofs, the columns its resolve read off one source
      (`MergeNode.key_reads`). An outer key paired with another address is
      left out, since `CTE.outer_join_key_class` coalesces the pair. The
      record is of the resolve the consumers' joins were read against, so
      the rows it names are the rows they reject. `JoinProofs.key_sources`
      carries it, and `_keys_force` forces the source a rejected key was
      read off, join key or not.
    - **Measured, not landed: plans whose nodes share a relation.**
      `_consumers_first` gives up when a node reads another node of its
      own relation (a joinless merge over the regroup it passes through):
      521 of 38,877 compiles over discovery, TPC and the join matrix.
      Skipping those edges lets the walk run. In dimension-chain seed 258
      the root merge, re-resolved over the narrowed seats merge, then
      widened its INNER on `id` to a RIGHT; it still rejects the narrowed
      side, so `_keys_hold` passed it. The narrowed merge's extent-free
      partial stamp also moved, which made a passthrough a domain join (one
      more CTE) until it was masked like the joined partials. A check that
      no source of any node becomes preserved catches the widening, but
      also rejects the FULL+LEFT to FULL+RIGHT side flip seam 16 shipped in
      `test_cluster_key_lookup` (its 50 flips went back to the optimizer).
      All three were backed out; taking these plans needs a test that tells
      a widening from a side flip.

    After: 504 flips in 253 tests (pushed 434, consumer 49, planned 12, new
    CTE 9) against 515 in 258 on `a154c09` on the same machine (pushed 426,
    consumer 77, planned 11, new CTE 1). The pushed and new-CTE rises are
    not plan changes: tpc_ds `test_queries` compiles some queries a varying
    number of times (its SQL is unchanged), and `test_join_upgrade` runs
    the rule on hand-built CTEs whose channel depends on the test before
    it on the worker. Counted once per (test, CTE, join), flips fell from
    304 to 284 and consumer flips from 72 to 44. Dimension chain is at 22
    (46 before) and tpc_h adhoc07 at 0 (6).
    `tests/discovery/test_consumer_join_narrowing.py` pins the key read off
    one side (red on `main`).

    Gates, against `a154c09`: corpus (208 statements) 0 moved; fuzzer
    522/522. Suite SQL capture under `PYTHONHASHSEED=0` and xdist moved 848
    tests, almost all column order; recaptured serially in both trees, 6
    move. Four dimension-chain laws shrink by 5 to 19 characters: a
    reader's null-safe pair on a key the narrowed merge no longer pads
    becomes `=`, or a LEFT the optimizer kept is INNER. Filters seed 133525, base and summary, gains a CTE (8,637 to
    9,704 characters): once a merge's LEFT to a `_wscope` regroup is INNER,
    a HAVING-born `max <= sum` condition stays in a CTE of its own instead
    of being pushed below the regroup. Both assert rows. Suite: the same
    credential-bound failures as `main`.

18. **A WHERE on a grouped merged key is planned on the aggregate's own
    rows (landed; the unnest shape of handoff 2.1 step 4).** Seams 15 and
    16 left 332 pushed flips in `test_relation_rollup_laws`, all one plan:
    `select ecoregion_id, count(tree_id) where ecoregion_id = 1` under
    `merge tree_eco_region into ecoregion_id`. The concept graph's
    `_constrain_aggregates_by_merged_expansions` gives every D0 aggregate
    the unnest as a lineage parent when the WHERE reads the key it is
    merged into, so the WHERE filters the rows the unnest expands. An
    aggregate grouped by that key already reads it per row, and its row
    stream reaches it through the same unnest (trees, the lists, LEFT the
    unnest INNER `eco`). The extra edge planned a second unnest of that
    stream, joined it back LEFT on (key, `tree_id`), read the key as a
    coalesce of both and put the WHERE above. No proof passes that: the
    stream has a consumer under an unnest, and the coalesce reads two
    sources. `PredicatePushdown` then pushed `ecoregion_id = 1` into the
    stream and `UpgradeJoinOnGuards` made its LEFT an INNER.
    - **The fix is the edge.** An aggregate with a lineage edge from the
      merged key takes no edge from its unnest. The WHERE is placed on the
      row stream, the merge narrows its LEFT on its own condition, and the
      self-join is never planned.
    - Every other D0 aggregate keeps the edge: one that does not read the
      key (`select city, count(tree_id) where ecoregion_id = 1`) has no
      other relation between the key and its rows.

    After: 157 flips in 111 tests (pushed 87, consumer 49, planned 12, new
    CTE 9) against 486 in 253 on `5dad39d` on the same machine (pushed
    416). `test_relation_rollup_laws` has none left (332); tpc_ds
    `test_queries` moved 12 to 15, its varying compile count. Distinct
    flips 284 to 142. `test_a_where_on_the_grouped_merged_key_is_planned_on_its_rows`
    pins the plan (24 cases, all red on `main`): no outer join at plan
    time, one unnest.

    Gates, against `5dad39d`: corpus (206 statements, with
    `tpc_ds_duckdb/aggregates`) 0 moved; fuzzer 522/522. Suite SQL capture
    under `PYTHONHASHSEED=0` and xdist, the moved tests recaptured serially
    in both trees: only `test_relation_rollup_laws` moves, 152 statements,
    none larger (628 CTEs to 456, 608 joins to 304, 195,064 characters to
    122,318). Each asserts rows against the summary-free plan. Suite: the
    same credential-bound failures as `main`.

19. **The consumer walk reaches a fixpoint, through filter nodes and a
    stream-kept FULL (landed; handoff 2.1 step 4, consumer and pushed
    channels).** Seam 18 left 157 flips. Three gaps in
    `consumer_proofs.narrow_for_consumers` and the INNER-chain rule held
    53 of them:
    - **A FilterNode passes rows.** `_passes_rows` let a proof through a
      plain select, a merge and a non-grouping-set group, never a
      FilterNode, though a FilterNode's condition is a WHERE over its
      parent's rows exactly like a select's. A HAVING the planner turns
      into a filter virtual (`having ra.n > 0` on a column the select does
      not project, the filter laws' `_wscope` comparisons) sits on one over
      the merge that pads the column, so the optimizer pushed it down and
      flipped the join. The merge now takes it at plan time; the SQL is
      the optimizer's, byte for byte, in the shapes sampled.
    - **Narrowing repeats to a fixpoint.** Consumers are read before the
      merges under them narrow, once. In dimension-chain seed 49 the
      airports' merge narrows on the carrier lookup's join, which leaves
      its `id` unpadded; re-resolved, its INNER on the per-flight seats
      regroup pairs `id` with plain `=` instead of null-safe, which rejects
      the seats merge's FULL padding. The first pass had read that pair
      null-safe. `_narrow` now re-propagates until no merge takes more. A
      later round only adds to what a merge took (each proof held of the
      plan it was read off), keeps the first round's `unfiltered_partials`,
      and `_keys_hold` checks the plan the last round built.
    - **A FULL a later INNER reads may narrow to a LEFT after source
      ordering.** Seam 14 barred `narrow_joins_read_by_inner` from any
      narrowing but INNER once the merge has ordered its sources
      (`inner_only`), since changing which side a FULL preserves left a
      union join key reading the padded side
      (`test_union_join_anchor_where_precedes_the_rowset_pairing`). That
      failure is the RIGHT, which pads the stream the merge put first
      (re-checked: allowing RIGHT fails it again, allowing LEFT does not).
      A LEFT keeps the stream preserved: in dimension-chain seed 362 the
      flights' INNER on the aircraft's `tail_num`, itself narrowed from a
      LEFT by the carrier lookup, drops the models no aircraft has.

    After: 104 flips in 63 tests (pushed 55, consumer 30, planned 10, new
    CTE 9) against 157 in 111 on `af20c84` on the same machine (pushed 87,
    consumer 49, planned 12, new CTE 9). Distinct flips 142 to 80. By
    file: filters laws 14 to 2, windows laws 9 to 3, dimension chain 22 to
    12, `test_merge_union_parity` 8 to 0, `test_existence_feeder_pushdown`
    5 to 0, spellings 6 to 2, tpc_ds `test_queries` 12 distinct to 9 (q10,
    q21 and q22 now planned; its per-run count rose 15 to 24 only as q73
    and q58 were compiled more times). Three law seeds gained a flip
    (compositions 1481, expressions 1371 and 187859, one each): the same
    SQL, a join the census now credits to a pushed condition.
    `tests/discovery/test_consumer_join_narrowing.py` pins both join
    shapes at plan time (red on `main`): the FULL a stream INNER narrows,
    and the second round.

    Gates, against `af20c84`: corpus (206 statements, with
    `tpc_ds_duckdb/aggregates`) 0 moved; fuzzer 522/522. Suite SQL
    capture under `PYTHONHASHSEED=0` and xdist moved 937 tests, almost all
    column order; the 927 planner ones recaptured serially in both trees
    leave 14, all law or join-matrix tests asserting rows. Twelve shrink:
    filters seed 133525 (base and summary) loses the CTE seam 17 cost it
    (9,704 to 8,637 characters), the rest are 0 to 103 characters shorter
    as a null-safe pair becomes `=` or a LEFT the optimizer kept is planned
    INNER. Two grow by a read off the other side of an INNER at the same
    CTE and join count: windows seed 744 (18 characters, the `tree_form`
    key read off the row side) and `test_membership_feeders_do_not_chain`
    (1, each `cid` read off its own scan instead of one copy). Suite: the
    same 25 credential-bound failures as `main`.

20. **The consumer walk reads through computed flags and shared
    relations (landed; handoff 2.1 step 4, pushed and consumer channels).**
    Seam 19 left 101 flips on this run's base. Two places still stopped
    `consumer_proofs.narrow_for_consumers`:
    - **A proof through a computed flag.** tpc_ds q16, q94 and q95 filter
      `order_number ? is_returned`, with `is_returned <- _returned_order_number
      is not null`. The FilterNode's `is_returned = True` proves
      `_returned_order_number` non-null (`_forced_true_proofs`), but the
      select under it computes the flag and outputs only `is_returned`, so
      `row_reads` dropped the proof one edge above the merge that LEFT joins
      the returns. `computed_inputs` adds the columns a parent reads to
      compute a BASIC value the consumer reads off it, and a proof on them
      passes. An aggregate's inputs never pass: a group's value says nothing
      of each row's.
    - **A node reading another of its own relation.** A joinless merge over
      the select or regroup it passes through resolves to that node's
      identifier, so `_consumers_first` found the relation consuming itself
      and gave up on the whole plan: q58, q83, the return-date pins,
      filters seed 5331, the union-key HAVING semijoin and the subset join
      key sets (376 of 8,654 compiles over the flip files). The self edge
      is skipped in the ordering and in `_propagate`: both nodes render as
      one relation and take what its consumers reject.
    - **A re-resolved node that widens backs the join channel out.** The
      shared-relation walk was backed out before because of dimension-chain
      seeds 258 and 280. Narrowed on its consumer's INNER on `id`, the seats
      merge stamps `tail_num` partial (`_extent_free_partials`: the aircraft
      it preserved are gone), and the joinless merge above re-resolves into
      a LEFT from `aircraft_by_tail_num`, which returns an aircraft no
      flight names (pinned with a dangling aircraft,
      `test_a_narrowing_that_widens_a_consumer_is_backed_out`). `_widened`
      compares each node's parents kept by join type before and after: a
      parent newly kept that did not already keep every row
      (`preserved_sources`, a join whose rows all find a partner) sends
      the plan to the round without join keys, as a failed `_keys_hold`
      does. Only that round is checked: the WHERE proofs of the second
      round reject the padded rows a widened consumer keeps (filters seed
      133525 widens an INNER to a LEFT there, as on `main`).
    - **Measured, not landed: masking the extent-free stamp.** Intersecting
      `_extent_free_partials` with `unfiltered_partials`, as the joined
      partials are, keeps 258's passthrough joinless and narrows it. It
      also moves dimension-chain seed 582: with the stamp masked, the
      airports merge re-resolves its INNER into a RIGHT whose pair no
      longer rejects `tail_num`, `_keys_hold` fails and the whole join
      channel falls back, handing two joins back to the optimizer.

    After, over the 28 files holding a flip: 82 flips (pushed 36, consumer
    28, planned 10, new CTE 8) against 101 on `81966a7` (pushed 52,
    consumer 30, planned 10, new CTE 9); distinct 80 to 64. tpc_ds
    `test_queries` q16, q58, q83, q94 and q95 have none left;
    `test_partial_key_assembly_shapes`, `test_union_key_having_semijoin`,
    `test_duckdb_union_subset_join_key_set`, `test_rank_beside_partial_merge`
    and filters seed 5331 none. `tests/discovery/test_consumer_join_narrowing.py`
    pins the computed flag and the shared relation at plan time (both red
    on `main`) and the widening by rows (red without `_widened`).

    Gates, against `81966a7`: corpus (204 statements) 0 moved; fuzzer
    522/522. Suite: the same 25 credential-bound failures as `main`.

21. **A filtered aggregate's filter is planned as a WHERE; the key channel
    falls back per merge (landed; handoff 2.1 step 4, pushed and consumer
    channels).**
    - **The filtered-aggregate rewrite, planned.** `PushFilteredAggregateInput`
      turns `count(x ? p) >= 1` into a row WHERE `p` after planning, and
      `UpgradeJoinOnGuards` then flips the joins `p` rejects (tpc_ds q73).
      `consumer_proofs.group_filter` hands a group's parent `p`'s proofs
      when every aggregate the group computes is NULL-ignoring over the same
      filter and its consumers reject a group none of whose rows pass:
      a NULL proof for SUM/AVG/MIN/MAX, and for a COUNT, which is 0 there,
      a comparison 0 fails (`condition_utility.zero_rejections`; `>= 0`
      and `is not null` keep the empty groups and the outer join). An
      unfiltered aggregate beside it keeps every row. `filtered_aggregate`
      moved beside it; the optimizer rule imports it.
    - **A grouped merge reads an aggregate as a key.** `row_reads` dropped
      every aggregate a grouped node reads, so a HAVING on the merge above
      the group (the q73 shape) never reached it. A merge's group only
      dedupes, and a partial it rolls up is still excluded (`rolled`).
      q64 moves in the corpus: `cs_ui_sale > 2 * cs_ui_refund`, both
      `sum(... ? cs.is_returned)`, plans the catalog returns INNER, as the
      reference's own join is.
    - **The key channel bars a merge, not the plan.** A merge whose
      consumers stop rejecting its keys (`_failing_keys`), or every keyed
      merge under a node that `_widened`, is barred from taking keys, and
      the plan narrows again from the saved state; only when nothing keyed
      is to blame does the whole channel fall back. With the extent-free
      mask (`MergeNode` intersects `_extent_free_partials` with
      `unfiltered_partials`, as the joined partials are), dimension-chain
      seeds 258, 280 and 595 narrow; seed 582's airports merge is barred
      alone (its two flips go back to the optimizer, as seam 20 measured),
      and `test_cluster_key_lookup` falls from 50 flips to 26. Filters seed
      133525 now keeps the keyed round with three merges barred, and one
      consumer LEFT is left to the optimizer (2 flips; SQL byte-identical).

    After, full suite under `-n 4` (`guard_census_plugin`): 92 flips
    (external 51, pushed 22, planned 10, new CTE 9) against 125 on
    `7120370` (external 80, pushed 26, planned 10, new CTE 9); distinct
    116 to 83. Under xdist q73 records 3 flips (12 when the file runs
    alone); it has none left either way. `tests/discovery/test_consumer_join_narrowing.py`
    pins the narrowing at plan time (red on `main`), the zero-kept COUNT
    and the unfiltered aggregate beside it by rows.

    Gates, against `7120370`: corpus (204 statements) 1 moved (q64,
    above); fuzzer 522/522. Suite: the same 25 credential-bound failures
    as `main`, plus `test_rank_beside_partial_merge::test_a_rank_and_its_total_need_their_own_node`
    under xdist, which fails alone on `main` too (it reads a window concept
    an earlier test's query materializes).

22. **A directional join narrows on a forced side, as a FULL does
    (landed; handoff 2.1 step 4, external and planned channels).**
    - **The gap.** `narrow_join_types` narrows each join twice with
      `downgrade_join_for_proofs`: first on the merge's own and its
      consumers' proofs (WHERE and key channel), then on its branches'
      proofs (`branch_proofs`). Both acted on a FULL only. In
      `test_cluster_key_lookup` the snap-reason merge FULL joins two tree
      branches and FULL joins the cluster lookup. Without the key channel
      the branch proof (the city filter) forces the stream: LEFT. With it,
      the consumers' `cluster_id` forces the lookup first, FULL to RIGHT,
      and the branch call skipped the RIGHT. The RIGHT keeps lookup rows
      the plan dropped before, `_widened` barred the merge, and the
      optimizer flipped the LEFT on the consumers' INNER on `cluster_id`.
    - **The fix.** `downgrade_join_for_proofs` narrows any outer join;
      `unpadded_join_type` already maps a LEFT/RIGHT whose padded side is
      forced to INNER and leaves the kept side's proof inert. A side's
      forcing is a fact about the surviving rows, not about the join's
      current type, so it composes whichever call ran first.
    - **Also moved.** The five `union join` rowset flips
      (`test_duckdb_rowset`, FULL to RIGHT on `year = 2001`, the planned
      channel) are now made by the planner; their SQL is byte-identical.
      Dimension-chain seed 250 narrows.

    After, full suite under `-n 4` (`guard_census_plugin`), both trees on
    one machine: 59 flips (external 24, pushed 21, new CTE 9, planned 5)
    against 92 on `3908a40` (external 51, pushed 22, new CTE 9, planned
    10); distinct 44 to 38. `test_cluster_key_lookup` 26 to 0,
    `test_duckdb_rowset` 6 to 0, dimension chain 7 to 6. Pinned at plan
    time by `test_cluster_key_lookup::test_the_cluster_lookup_is_planned_inner`
    and by the two `downgrade_join_for_proofs` unit tests in
    `tests/core/processing/test_grain_utility.py` (red on `main`).

    Measured, not landed: dimension-chain seed 541. The key channel
    narrows the airport/carrier merge under the count, and the top merge
    pairing the count with `max(seats)` is generated RIGHT OUTER
    (`generate_joins`, before any narrowing), so `_widened` bars all three
    keyed merges under it. That is join generation reading the narrowed
    parent's partial marks, the extent-free family of seams 20 and 21.

    Gates, against `3908a40`: corpus (204 statements) 7 moved, all tpc_ds
    (q01, q05, q24, q54, q59, q62, q80), same CTE and join counts and
    types: a key once read off the fact side of a join the optimizer
    flipped is now read off the dimension side of one planned INNER
    (`S_STORE_SK` for `SR_STORE_SK`, `D_DATE_SK` for `WS_SHIP_DATE_SK`),
    equal under the INNER equality; their row tests pass. Fuzzer 522/522.
    Suite: the same 25 credential-bound failures as `main`.

23. **A re-typed reader keeps its planned joins over a narrowed side
    (landed; handoff 2.1 step 4, external channel).**
    - **The gap.** Dimension-chain seed 541 (`select carrier_name,
      airport_name, count(id) as n, max(seats) as mx`). The key channel
      narrows the `max(seats)` side to INNER throughout, so its
      `carrier_name` and `airport_name` are no longer padded. The root merge
      pairing it with the count was not narrowed, but it re-resolves over
      the narrowed parent: the key is now nullable on the count's side
      alone, and `_nullable_join` preserves that side (INNER to RIGHT). The
      RIGHT stops rejecting `airport_name`, so `_failing_keys` names the
      count's merge and `_widened` all three keyed merges under the root;
      all are barred and the optimizer flips their LEFTs. Seed 582 is the
      same one level down, where the reader's rows all matched before:
      `_widened` passed it and `_failing_keys` barred the merge under it.
      Seam 22 read this as join generation reading partial marks; the
      trace shows the reader's nullable marks.
    - **The fix.** When a round would bar, each merge whose join types now
      keep a side they dropped before is held to the types it planned
      before any narrowing (`MergeNode.planned_join_types`, applied by
      `utility.keep_planned_join_types` ahead of `narrow_join_types`), as
      long as it pairs the same parents in the same order, and the plan is
      narrowed again. A pin never widens a type, and narrowing still runs
      on top of it. Only when no merge can be held does the channel bar
      as before. The narrowing dropped only rows the planned types reject,
      so they return the rows they did. With a key no longer nullable on
      either side the null-safe pair renders plain `=`, equal there.

    After, full suite under `-n 4` (`guard_census_plugin`), both trees on
    one machine: 53 flips (external 18, pushed 21, new CTE 9, planned 5)
    against 59 on `5f24c2a` (external 24, pushed 21, new CTE 9, planned
    5); distinct 46 to 40. `test_dimension_chain_oracle_laws` 6 to 0
    (seeds 343, 541, 582). Pinned at plan time by
    `test_consumer_join_narrowing::test_a_reader_keeps_its_planned_join_over_a_narrowed_side`
    (red on `main`: LEFT OUTERs, same rows) and the `keep_planned_join_types`
    unit tests in `tests/core/processing/test_grain_utility.py`.

    Gates, against `5f24c2a`: corpus (204 statements) 0 moved;
    `tpc_ds_duckdb/aggregates` identical; fuzzer 522/522. Suite: the same
    26 failures as `main` (25 credential-bound, plus
    `test_rank_beside_partial_merge` under xdist).

24. **The consumer walk reads what the optimizer read: complete keys,
    per-row WHEREs, lineage, aligns (landed; handoff 2.1 step 4, external
    and pushed channels).**
    - **A consumer's key forces the side complete on it.** The key channel
      (`_keys_force`) forced only the source a key renders off. A WHERE
      proof on the key tuple also forces the other side, complete on it,
      since a non-null value has a match there (`_side_forced`), and the
      optimizer's `proves_key` does the same for a consumer's equality.
      `_paired_key_reads` feeds the tuple arm the consumer-rejected keys
      the merge reads off a source this join equates them on, per side,
      only where the pair equates a concept with itself and the side holds
      it completely. The first cut took any paired key and broke 24 suite
      tests: a subset join (`b.r_key = a.l_key`) holds `b` complete on
      `r_key`, not on `l_key`'s values (join matrix subset cells, derived
      key domains, unmodelled regions). Two-namespace import 2 and
      `test_semi_join_pushdown` 10 are now planned.
    - **A narrowed merge re-reads its keys.** `_propagate` re-took a merge
      only when its proofs changed, so `key_reads` stayed as first read:
      gcat's launch-year merge narrowed FULL to LEFT on its consumer's key,
      after which `launch_tag` renders off the launches alone, and nothing
      read it again. `_reads_changed` re-takes when a rejected key comes to
      render off one source (gcat 1, spellings seed 900 1).
    - **A filter's own WHERE reads its parent's aggregate per row.**
      `row_reads` drops every aggregate a grouped node reads, right for a
      consumer's rejection of a regrouped value. A FilterNode folding into
      its group still applies its WHERE before grouping: `min(height) by
      tree_form > 3` rejects each parent row whose minimum the merge
      padded. `where_reads` passes the node's own conditions on those
      columns (windows seed 20).
    - **A proof reaches a computed value's NULL-strict inputs.** `v0 < 2`
      over `v0 <- coalesce(count, 0) / nullif(max - 5, 0)` rejects a NULL
      maximum; the walk stopped at `v0`, which no parent supplies.
      `lineage_proofs` follows the BASIC lineages a node computes, as the
      optimizer's `_lineage_proofs` does inline. Not through `GROUP` or
      `GRAIN_PIN`: a pinned value is read at its anchors' grain, and
      `grain_pin(case ..., species)` proved `species` and dropped the
      padded `ash` (`test_pinned_filter_on_padded_species`). Windows seed
      92, expressions 3, tpc_ds q72 1. It also plans three joins the
      optimizer never flipped, since their WHERE sits a CTE above the join
      where no external proof reached: tpc_h adhoc04 (`return_ratio >
      0.5`), tpc_ds q75 (`curr_cnt / prev_cnt < 0.9`) and the q04 agent
      candidate (its HAVING rejects all four arms through their aliases).
      Rows identical on the tpc_ds data for both tpc_ds statements.
    - **An align's merge takes its HAVING.** `_passes_rows` refused a merge
      with explicit `node_joins`, so a MULTISELECT HAVING never reached the
      align's FULL (demo merge 2). A HAVING reads the aligned rows; arm-local
      evidence still does not narrow it (`MergeNode._join_proofs`).
    - **Measured, not landed: sibling nodes the optimizer fuses.** Root
      partition `attribute_filter` (three regroups of one FULL merge, one
      read by the WHERE) and compositions seed 1481 (two keyless merges over
      the same parents, only the `v2` one rejected) are flipped only after
      the optimizer merges the siblings into one CTE. The walk ANDs over
      the siblings, which is right while they are apart.

    After, full suite under `-n 6` (`guard_census_plugin`), both trees on
    one machine: 30 flips (pushed 12, new CTE 9, planned 5, external 4)
    against 53 on `5728405` (pushed 21, external 18, new CTE 9, planned
    5); distinct 44 to 26. Pinned at plan time (each red on `main`):
    `test_consumer_join_narrowing::test_a_grouped_filter_reads_its_parents_aggregate_per_row`,
    `::test_a_having_on_a_computed_value_narrows_through_its_lineage`,
    `::test_a_having_over_an_align_narrows_it`,
    `test_two_namespace_import_merge_hidden_output::test_a_consumer_key_read_off_one_side_plans_the_lookup_inner`,
    `test_gcat::test_a_narrowed_merge_rereads_its_keys`, and the two
    consumer-key `downgrade_join_for_proofs` unit tests in
    `tests/core/processing/test_grain_utility.py`.

    Gates, against `5728405`: corpus (204 statements) 3 moved, the three
    joins above, each a LEFT or FULL to INNER under a WHERE or HAVING that
    rejects the padding; `tpc_ds_duckdb/aggregates` identical; fuzzer
    522/522. Suite: the same 25 credential-bound failures as `main`.

25. **The planner's own WHERE reads what the optimizer read: a later
    INNER after ordering, an exclusive partial, a passed-through flag
    (landed; handoff 2.1 step 4, planned and pushed channels).**
    - **Most of the census is the rule's own tests.** All 9 new-CTE flips
      and 2 of the 4 external ones are `tests/optimization/test_join_upgrade.py`,
      which builds CTEs by hand to test `UpgradeJoinOnGuards` itself; no
      planner produces them. Of 30 flips on `67f6e02`, 19 were plans.
    - **A later INNER narrows a FULL to RIGHT after the merge orders its
      sources.** `narrow_joins_read_by_inner` ran a second time with
      `inner_only`, which refused FULL to RIGHT: `compute_outer_null_status`
      had already ordered the sources while both sides of the FULL were
      padded, so a key shared with the left would be read off the left the
      RIGHT now pads (`test_union_join_anchor_where_precedes_the_rowset_pairing`,
      seam 14). The status is now taken after every narrowing, so the order
      sees the final types and `inner_only` is deleted
      (`test_multihop_nullable_fk_no_null_leak`: an INNER to the address on
      the customer's `address_sk` keeps no padded customer row).
    - **A partial column one side alone holds proves that side to a WHERE
      the merge renders.** `_unprovable_addresses` refused every partial
      binding, for the region-domain case: a value the domain carries is
      partial on the solid stream, and a WHERE over it keeps the domain's
      rows. That case is a column two datasets hold. One only the padded
      side holds renders off it alone and is NULL on every row it pads,
      partial or not, as the optimizer's `_blocked_partials` already read
      it (`ret_plus <- ret + 1`, stamped partial beside the `~` keys of the
      returns; the presence probes). `_opaque_addresses` applies to
      `side_proofs` only. `branch_proofs`, a branch's own filter taken as
      intent for the merge, keep the guard: a first cut without it planned
      INNER under `item_name != 'B'` and dropped the unsold item's 0 count
      (`test_unprojected_property_where_keeps_the_region_on_a_guest_model`,
      caught by the full suite).
    - **A flag proof reaches the node computing the flag through the merge
      passing it.** `computed_inputs` looked one node down. `where
      is_returned` sits above a merge that reads `is_returned` off a select
      computing it from `ret_qty`; the proof drawn through the flag names
      `ret_qty`, which the merge does not output, so the walk dropped it
      there. It now follows a computed value a row-passing node reads off
      one parent alone down to where it is computed (unmodelled regions,
      both twins).
    - **Measured, not landed: a merge's own WHERE through a value it
      computes.** Handing the merge's own WHERE `lineage_proofs`' walk (the
      optimizer's `_lineage_proofs`) fired 0 times over the full suite:
      every proven value a merge reads is a column of one of its sources,
      already computed below it.
    - **Measured, not landed.** Keyed-class trees 4 and scoped join
      expression keys 2: the optimizer pushes a merged-key or sibling
      condition into one side and flips there (a FULL on `tree_id` under
      `coalesce(tree_id) is not null`; the WHERE reaches the inlined
      customers scan of a sibling merge). The fixpoint ungated-pushdown
      flip is a test that turns pushdown's gate off on purpose.

    After, full suite under `-n 4` (`guard_census_plugin`), both trees on
    one machine: 24 flips (pushed 10, new CTE 9, external 4, planned 1)
    against 30 on `67f6e02` (pushed 12, new CTE 9, planned 5, external 4);
    of plans, not `test_join_upgrade`'s hand-built CTEs, 19 to 13.
    `test_multihop_not_null_preserved`, `test_null_rejection_laws` seed
    16, the two presence probes and unmodelled regions 2 are now planned. Pinned at plan time (each red on `main`) by
    `tests/discovery/test_planned_join_narrowing.py`.

    Gates, against `67f6e02`: corpus (204 statements) 1 moved, tpc_ds q35:
    `customer_current_demographics_sk` read off the demographics side of
    the INNER join on it instead of the customer side, equal there (the
    source order now sees the narrowed types); its row test passes.
    `tpc_ds_duckdb/aggregates` covered by `test_agg_queries` in the suite.
    Fuzzer 522/522. Suite: the same 25 credential-bound failures as
    `main`.

26. **A relation's sibling nodes are one row set to the consumer walk
    (landed; handoff 2.1 step 4, pushed channel).**
    - **Siblings the optimizer fuses were ANDed apart.** Nodes sharing a
      relation identifier render as one CTE: the identifier fixes their
      datasources, grain, group keys and condition, and `CTE.__add__`
      fuses only copies of one grain and condition. A consumer rejecting a
      column any of them reads rejects the relation's row, and the parent
      rows under it. `_propagate` ANDed what each sibling passed a shared
      parent, so a WHERE read off one sibling alone never reached the
      merge: root partition `attribute_filter` (three regroups of one FULL
      merge, `state = 'ca'` read off one) and compositions seed 1481 (two
      keyless merges over the same parents). The optimizer flipped those
      only once it had fused the siblings into one CTE. Siblings that all
      pass rows now OR their reads of a parent, then AND with the other
      relations reading it. Seam 24 measured this as needing the siblings
      planned as one node; the walk only had to read them as one.
    - **Measured, not landed: the grain-pin flip.** `bucket = 'Same'` over
      `bucket <- grain_pin(case ..., tree_id)` proves `tree_id` to the
      optimizer, since `GRAIN_PIN` is in `NULL_STRICT_FUNCTIONS` ("a value
      pinned to its anchors exists on their rows only"), and the FULL to
      the enrichment flips to LEFT. The pin renders as `(case ...)` and
      never reads its anchor, so on a row whose anchor is NULL the value
      is computed anyway; the planner refuses the proof (`lineage_proofs`,
      seam 24). Which is right is a semantics question (is a pinned value
      NULL off its anchor's rows?), not a narrowing one. The same proof is
      the only early (`left_only`) flip over the fuzzer (2, the merged-axis
      pin cases); over the suite the early pass flips only
      `test_join_upgrade`'s hand-built CTEs.
    - **Measured, not landed.** Keyed-class trees 4: the planner hands the
      final FULL `tree_id` as a side proof only (a FULL key renders
      coalesced), and the optimizer flips it after collapsing the WHERE's
      select into the merge and narrowing the merge under it first.
      Scoped join expression keys 2: the consumer's
      `customers.region is not null` reaches a sibling merge only through
      the customers scan the optimizer inlines into it. Both need the
      pushdown's placement planned.

    After, full suite under `-n 4` (`guard_census_plugin`), both trees on
    one machine: 21 flips (pushed 7, new CTE 9, external 4, planned 1)
    against 24 on `95e7548` (pushed 10). Pinned at plan time (red on
    `main`) by `test_planned_join_narrowing::test_a_where_read_off_one_of_a_relations_sibling_nodes_narrows_its_parent`.

    Gates, against `95e7548`: corpus, every file under the four globs
    (383 files, 208 statements), 0 moved; fuzzer 522/522. Suite: the same
    25 credential-bound failures as `main`.

27. **A merged key's IS NOT NULL proves each side complete on it (landed;
    handoff 2.1 step 4, pushed channel).**
    - **The FULL arm read the key tuple off half the harvest.** A HAVING
      above the final merge (`select tree_id, predicted, --is_imagery,
      --height_m having tree_id is not null and ...`, keyed-class trees)
      hands the merge `tree_id is not null` on the FULL's coalesced key.
      `non_null_proofs` skips `IS NOT NULL` so that a shared key is never
      claimed non-null per side, and the key-tuple arm of
      `downgrade_join_for_proofs` read only that set. The arm claims less
      than that: a side complete on the key has a match for every non-null
      value, and `k is not null` proves the key non-null as `k = 5` does.
      `downgrade_directional_join_for_proofs` already read its key tuple
      off the full harvest, and the optimizer's `proves_key` reads `direct`
      the same way. The FULL arm now does too (`_key_tuple_forced` over
      `side_proofs`), with the same `_partial_lookup_keys` guard. The final
      FULL plans INNER, and the walk then hands `tree_id` to the merge under
      it, now read off one side, which narrows FULL to RIGHT.
    - **Measured, not landed: scoped join expression keys.** The 2 flips in
      `test_window_expression_join` are not a NULL rejection. The final
      `uneven RIGHT JOIN abundant on customers_rnk` keeps an `uneven` row
      only where its rank is a customer's, and a row of `uneven` the
      customers side padded carries a rank no customer has. The optimizer
      gets there by pushing `customers.region is not null` onto the
      customers scan it inlines into the sibling merge. Planning it needs
      a value-domain proof (a consumer's join matches only values its
      complete side holds), which the consumer walk does not carry.

    After, full suite under `-n 4` (`guard_census_plugin`), both trees on
    one machine: 15 flips (new CTE 9, pushed 3, external 2, planned 1)
    against 19 on `cee3bb2` (pushed 7). Filters seed 133525 flipped on
    neither tree in this run or in isolation (21 on `cee3bb2` in seam 26's
    run). Pinned at plan time (red on `main`) by
    `test_planned_join_narrowing::test_a_merged_key_is_not_null_proves_each_side_complete_on_it`.

    Gates, against `cee3bb2`: corpus (204 statements) 0 moved; fuzzer
    522/522. Suite capture (`sqlcap`, about 54,300 statements): the keyed
    class trees, and 3 statements (filters seed 10457 summary, spellings
    seed 9938 base and summary) whose INNER join to the `max(height) by
    tree_form` CTE reads `tree_form` off the regroup by (city, species,
    tree_form) instead of the row scan it is INNER-joined to on (city,
    species): one value on every row, join types unchanged, row oracles
    green. The other moves (column order) recur between runs of one tree
    and are not in a serial A/B of the same files. Suite: the same 25
    credential-bound failures as `main`.

28. **A pinned value is NULL-strict on its anchors; a key proof forces no
    partial side (landed; handoff 2.1 step 4, pushed channel).**
    - **The semantics, settled.** A pinned value has no value off its
      anchors' rows, as a property has none without its key: grain
      pinning defines a value keyed on the select's keys. The optimizer
      read `GRAIN_PIN` as NULL-strict all along (`NULL_STRICT_FUNCTIONS`);
      the planner now does too (`_evaluated_at_a_grain` stops only at
      `GROUP`). The merged-species `bucket = 'Same'` FULL is planned LEFT.
    - **The wrong-results bug it had hit.** Seam 24 refused the proof
      because it dropped `ash` (`test_pinned_filter_on_padded_species`).
      The pin was not the cause. `downgrade_join_for_proofs` and its
      directional twin force a side through the key tuple unless
      `_partial_lookup_keys` names the key, and that named only a side
      whose grain the keys cover (notes by customer). An unnest binds its
      parent's key partially at a wider grain: a species with an empty
      array has no row. So `species = 'ash'`, or `species != 'oak'`,
      forced the unnested side and the LEFT became INNER: on `main`,
      `select city, ecoregion_id, count(tree_id) where species != 'oak'`
      drops the city-B tree of `ash` that the unfiltered query returns as
      `('B', NULL, 1)`. `Rewrite.key_proof_keeps_lookup_gap` already
      states the rule for any side lacking key values; `_partial_keys`
      now applies it to every partial key binding. Nothing in the suite
      pinned the wider forcing (full suite green with it removed).
    - **Not done: the render.** A pin still renders as `(expr)`, never
      reading its anchors, so a row whose anchor is NULL shows the
      computed value where the semantics say NULL. Guarding it with its
      anchors (`case when anchor is not null then expr end`) rewrites
      every pinned value's SQL and needs its own A/B.

    After, full suite under `-n 4` (`guard_census_plugin`), both trees on
    one machine: 14 flips (new CTE 9, external 2, pushed 2, planned 1)
    against 15 on `73b3199` (pushed 3). Pinned (each red on `73b3199`):
    `test_key_proof_partial_side::test_a_key_where_keeps_the_rows_an_unnest_lacks`
    (both merge spellings), the `species = 'ash'` case of
    `test_pinned_filter_on_padded_species`, and
    `test_planned_join_narrowing::test_a_pinned_value_proves_its_anchor`.

    Gates, against `73b3199`: corpus (204 statements) 0 moved; fuzzer
    522/522. Suite capture (`sqlcap`): about 260 statements moved, almost
    all `test_relation_rollup_laws` and `test_summary_cover_laws`, plus
    `test_merge_bridge_filter_only_axis` (2) and the merged-species pin.
    Each is an INNER becoming LEFT onto an unnest side partial on the
    key: the bug's shape. Their row oracles pass either way because
    their data never holds an empty array; extending the relation laws'
    data to one would pin it there too. Suite: the same 25
    credential-bound failures as `main`.

29. **The optimizer's consumer channel and early pass are deleted (landed;
    handoff 2.1 step 4).**
    - **Measured end to end, not by flip.** With `UpgradeJoinOnGuards`
      turned off entirely, a suite capture (`sqlcap`, `-n 4`, about 54,300
      statements, against `73b3199`) moved 861 tests. All but 69 were column
      or GROUP BY order. A serial A/B of those 69 left 2 plans:
      `test_window_expression_join` (both parsers, a FULL kept beside a
      pushed `customers.reg is not null`) and
      `test_ungated_pushdown_cycles`. Everything else was ephemeral ports or
      run-order capture variance. The corpus (206 statements) moved 0. The
      tests that failed were the 8 hand-built ones in `test_join_upgrade.py`
      and `test_rank_beside_partial_merge::test_a_rank_and_its_total_need_their_own_node`,
      a shared-fixture ordering failure (`StopIteration` reading the
      environment) that passes serially with the rule off. The census's 15
      flips overstate the rule: the grain-pin flip seam 26 measured is redone
      by later phases, and its statement is byte-identical without it.
    - **Deleted:** the cross-CTE consumer proofs (`_external_forced_map`,
      `_external_proofs`, `_inner_pair_rejections`,
      `_renders_exclusively_from`, `_through_grouping`, `_sensitive_outputs`)
      and the early `left_only` pass before `UnionDimPushdown` (the phase
      `upgrade_join_on_guards.early`; the final phase is now
      `upgrade_join_on_guards`). `consumer_proofs` plans the former
      (seams 15 to 27). Over the suite the latter flipped only hand-built
      CTEs, and over the fuzzer only the 2 merged-axis pin cases, whose SQL
      the final pass and later phases leave unchanged. The 5
      `test_cross_cte_null_rejection_*` tests and
      `test_a_coalesced_key_carries_no_rejection_to_one_producer` go with the
      channel. The two `left_only` tests run the single pass.
    - **Kept: the pass on a CTE's own WHERE.** The scoped-join flip reads a
      WHERE that pushdown put on the customers scan it inlined into the merge.
      That is post-multi-node state, the optimizer's by the house rules.
      Planning it needs a value-domain proof the consumer walk does not
      carry.

    After, against `73b3199`: suite capture 1,030 moved before filtering;
    the 87 left after filtering for line order were re-run serially in
    both trees, and 5 still moved, all noise (ephemeral HTTP ports in
    `test_unbuilt_sources`, the ingest test's varying statement count).
    0 plans moved. Corpus 0 moved; fuzzer 522/522. Suite: the same 25
    credential-bound failures as `main`.

30. **`UpgradeJoinOnGuards` is deleted (landed; handoff 2.1 step 4 closed
    but for the key-set rules).**
    - **What went.** The pass seam 29 kept (`join_upgrade.py`: the per-CTE
      `_downgrade`, `_lineage_proofs`, `_blocked_partials`), its phase, and
      the `upgrade_condition_joins` flag. Seam 29 kept it for the scoped-join
      plan below, as post-multi-node state; this trades that one narrowing
      for the rule and the code that existed only for it. Its one other
      export, `prune_preserved_join_keys`, moved to `preserved_join_keys.py`.
      The pushdown phases that existed for it went too:
      `predicate_pushdown.after_final_upgrade` (a refire once the final pass
      had made a consumer's join INNER) and
      `predicate_pushdown.remove.after_join_upgrades`, with the
      `_defers_to_join_upgrade` hold that kept a redundant WHERE atom on a
      CTE with an outer join so the rule could read it. That atom is now
      removed by the first remove pass, and the plan's fixpoint reruns
      pushdown when a later phase changes something.
    - **What it still moved.** The two plans seam 29 measured:
      `test_window_expression_join` (both parsers) keeps its FULL beside
      the pushed `customers.reg is not null`, and the ungated-pushdown test.
      Both keep their rows; seam 31 plans the first. The rule's remaining
      hand-built tests go with it.
    - **`SimplifyNullSafeJoins`, re-measured.** It still changes a join in
      89 tests, so it stays.

    Gates, against `33753c9` (seam 28; seam 29 moved no plan, so they hold
    against it): corpus (204 statements) 0 moved. Suite capture
    (`sqlcap`, `-n 4`): 1,533 tests moved, 1,389 by column or ON-pair order
    alone. A rerun of the three largest files on each tree shows that order
    is run-dependent (`main` against itself moves 1,041 of their tests
    between runs, and of the 176 cross-tree moves the 19 beyond line order
    reverse direction between runs). What is deterministic: the 3 statements
    above narrow less; `keyed_class_beside_trees` (6) and others drop a
    redundant `tree_id is not null` the deferral kept; the union-dim
    pushdown merged-fact tests plan one join fewer; the predrop-chain cells
    render the same SQL with and without the remaining join flag. Every
    moved test's rows pass. Suite: the same 25 credential-bound failures as
    `main`.

31. **A consumer matching only a concept's own values narrows a merge padded
    on its complete side (landed; plans the one narrowing seam 30 lost).**
    - **The shape.** `test_window_expression_join`: a merge FULL-joins the
      customers scan to the orders' ranks on `customers.rnk =
      _virt_window_rank` (a union join merges the window rank into the
      rank). The final join keeps that merge's rows only where their rank
      matches `abundant`'s, and every rank `abundant` carries is a
      customer's. A row padded on customers carries a rank the customers
      scan lacks, and the scan holds every customer rank, so the final join
      never matches it: the merge may be LEFT, customers preserved. Seam 29
      read this as a pushed WHERE the planner could not see; the WHERE only
      narrows the final join to the RIGHT that drops the merge's unmatched
      rows. Without it the final join is FULL and the rows stay, correctly.
    - **The proof.** It is the key channel's own fact, made stricter. A
      consumer's equality that drops a side's unmatched rows already tells
      the merge under it that a NULL key reaches nothing (`keys`); where the
      other side holds only the concept's own values, no value outside the
      concept does either, and NULL is in no domain. So `ConsumerProofs.keys`
      maps each rejected key to whether it is held to its own values
      (`join_rejections`, `own_values`: a scan of the concept, or a coalesce
      over sources the join equates on its key class,
      `DomainGraph.canonical`, with one no join pads). It inherits the
      channel's exclusions (null-safe pairs, opaque bindings, a coalesced
      left), and `|`, `&` and `_failing_keys` (`covers`) treat the stricter
      reading as the stronger. The merge takes the own-value keys as
      `JoinProofs.domain_keys`, and `grain_utility.force_domain_sides`
      forces a side that carries every value of the concept
      (`complete_key_domain`, relation-level, so a filtered or limited side
      does not count; the left only when it is the whole stream): a row
      padded there holds a value it lacks, or NULL.
    - **Only a join on that one key.** A row a composite key leaves
      unmatched can hold a value of each key the side has: the multi-leg
      scoped join tests (`test_multileg_sql_parity_via_not_null`, all three
      walks) returned no rows when the proof forced the anchor's side of
      the `(ticket, item, customer)` union join. A first cut required the
      pair to join two different concepts instead: that kept those tests
      green but excludes no composite join of different concepts, and is
      not the condition the proof needs. `force_domain_sides` now takes a
      single-pair join, of any two concepts.

    Pinned (red on the seam 30 head):
    `test_scoped_join_expression_keys::test_a_consumer_matching_only_customer_ranks_narrows_the_rank_merge`.
    Gates, against the seam 30 head (`fe8e4c9`): corpus (204 statements) 0
    moved; fuzzer 522/522. Suite capture (`sqlcap`, `-n 4`): join types
    change in the 2 parsers of `test_window_expression_join` alone (a FULL
    becomes LEFT); the other moves are column and ON-pair order, which this
    suite's law tests reverse between runs of one tree, and the README's
    run-order tests. Suite: the same 25 credential-bound failures as `main`.

32. **`SimplifyNullSafeJoins` is a post-multi-node rule (measured, closed;
    handoff 2.1).** The handoff kept it on the premise that its `NULLABLE`
    keys are stale: modifiers stamped from join types that change after
    planning. A census (`local_scripts/sql_ab/null_safe_census_plugin.py`,
    whole suite) records every key it strips with the proof that held and
    the planned join behind it. 112 keys in 82 tests:
    - **Two sit on a join planned FULL.** The premise is two keys.
    - **The proofs are optimizer state.** 93 of the 112 sit on a join the
      planner already typed INNER, and 17 on a join no planned source holds
      (one the optimizer built or moved). The proof is the joining CTE's own
      WHERE (63), a side's WHERE (17), a parent walk to one (28), or a side's
      `nullable_concepts` (4). On 7 the planned merge's own condition
      already held it. The rest of those WHEREs reach a CTE after planning.
      With predicate pushdown off, the rule still strips 82 keys, 65 of
      them on a WHERE the CTE has and its planned source lacks (a parent
      collapsed into it).
    - **No branch is dead.** Each layer of `proven_non_null` was switched
      off alone against the 82 tests under a SQL capture. Only the
      `UnionCTE` layer moved nothing, and `LowerFullJoins` (MySQL) reads the
      same helper, so it stays as a helper fact rather than a harvest.
      Without the rule, 63 of the 82 tests' plans move.

    Verdict: the rule reads what pushdown and the parent collapse decide,
    which is the house rule's "post-multi-node state". It stays. No code
    change.

33. **Twin aggregates of one stream through an INNER join on their key
    (landed; seam 2, the planner's twin proof).** A census of
    `UpgradeOuterFromKeySetEquivalence` after seam 31 (`upgrade_census_plugin`,
    whole suite less the tpc-ds and tpc-h files, which need the DuckDB
    extensions) puts the rule at 82 firings in 72 tests. 61 are the
    equivalence upgrade, which fires on two GROUP BYs over one filter chain.
    The planner's half of that proof is `_one_read` (`_twins`): both sides
    read the same leaf tables through the same filters (`same_rows`), and
    the key's providers (`key_providers`) are equal.
    - **The shape it missed.** Law `spellings[71]`: a `(city, species,
      tree_form)` group over `trees` INNER `enrichment` on `species` joins a
      `(city, species)` group over `trees` alone, under one filter. `trees`
      and `enrichment` are both preserved (`matched_left` and
      `matched_right`), so the species providers are `{trees, enrichment}`
      on one side and `{trees}` on the other, and the leaves differ. The
      merge refused both keys, its join kept no `matched_*` flag, no
      provider survived above it, and the final FULL on `(city, tree_form)`
      was left to the optimizer.
    - **The proof.** An INNER join on the key equates it on every row it
      keeps (`_equated_binders`). A side whose every table binding the key
      is one of its providers, and all of them one equated group
      (`_one_value_set`), holds exactly the values of any one of those
      providers that pass its filters. Two such sides with a provider in
      common and the same filters (`_same_filters`) hold one value set. That
      replaces `same_rows` and provider equality where they fail. The NULL
      half of `_one_read` is unchanged.
    - **Only a table every row of which is kept by proof.** A first cut
      took the providers as given. `key_providers` keeps a lookup
      LEFT-joined from a complete binding (`_partners_every_right_row`),
      which a `?` key does not promise. `test_multi_fact_nullable_fk_extent`
      (`?gid` on both facts) then lost the members only one fact covers.
      `_equated_binders` keeps a table only through a join type that
      preserves it or a match the planner proved (`matched_left`,
      `matched_right`; `_matched_kept`).
    - **What it moves.** Of the 82 firings, 8 are planned now (the
      `spellings[71]` and `compositions[21]` pairs, `filters[66376]`,
      `windows[5596]`) and none are new. Every join type in the 72 firing
      tests is as before. The planned INNERs reorder some CTEs.
    - **It narrows more than the optimizer did.** Over the suite capture
      (49,197 tests both runs reached), 166 joins in 153 tests are
      narrower and none are wider (`test_trilogy::test_parallel_failure` is
      known noise). They are almost all oracle laws (filters 35, spellings
      25, rollup resolution 19, dimension chain, sweep, expressions 11
      each), plus `test_shared_attribute_aggregate_matrix` (4), thelook (2)
      and `test_nullability::test_statement_grains`. That last one is the
      shape: products LEFT JOIN orders grouped by manufacturer, FULL-joined
      to products grouped by manufacturer, is planned INNER. Both read every
      product, so neither has a member the other lacks, NULL group included
      (the pair stays null-safe). The optimizer left it FULL. Every one of
      the 153 passes its rows.
      `test_consumer_join_narrowing::test_a_grouped_filter_reads_its_parents_aggregate_per_row`
      pinned the old planned FULL and RIGHT (the optimizer narrowed both to
      INNER in the SQL), and now asserts the INNERs.

    Pinned (red on `main`):
    `test_planned_join_narrowing::test_twin_aggregates_of_one_stream_through_an_equating_join`.
    Unit rows: `tests/core/processing/test_equated_binders.py`.

    Gates, against `35c8b79`: corpus (204 statements) 0 moved; fuzzer
    522/522. Suite capture as above; no test changes outcome but
    environment-bound ones (DuckDB extensions, credentials, a Rust binary).
    CI green.

    **What is left (the lead).** 74 firings in 66 tests: 53 equivalence
    upgrades (35 LEFT, 18 FULL), 17 directional, 4 rule B. The equivalence
    firings are mostly the oracle laws over two keys, and the split-key
    gates (seam 2, ninth slice: the merge's own WHERE filters the gate).
    The next measure is the same trace (`_twins` per key at the merge the
    optimizer later narrows) over the 53.

34. **A key a shared stream computes, and a join onto lefts an INNER
    equated (landed; seam 2, the planner's twin proof).** The trace seam 33
    asked for is `local_scripts/sql_ab/twins_census_plugin.py`: per
    equivalence upgrade, `_twins` per key at the planned merge, and the first
    test that failed. Over the 53, the planner's proof failed for one of
    four reasons, with one exception: it proved the key but never asked.
    - **No provider (most).** `key_providers` returns the leaf tables a
      side keeps every row of. A key no leaf binds (`species ? cond as v0`,
      an aggregate value) has none. Neither does a side whose INNER joins
      drop rows of every binding table (`trees` INNER `enrichment` beneath
      both groups). Twin aggregates of one stream then share nothing to
      compare.
    - **The provider is the source that emits the key** (`computed`). When no
      leaf survives, the source closest to the side that emits the key, and
      keeps all its rows up to it, is the provider. Two sides that read
      every row of that one source, through the same filters, read one value
      set. `_concept_providers` asks only after the leaf and lineage
      answers fail, and `_equated_binders` treats a source deriving the key
      (`_computes`) as its binder.
    - **Only where no join pads it** (`_computed_unpadded`). A row with that
      source padded holds a NULL key the source never computed. The first
      cut missed this: `test_null_group_matrix`'s `derived_attribute` cells
      (`key = y + 1` over a dimension FULL-joined to a different fact on each
      side) typed the final join INNER and lost the NULL group only one side
      pads. Leaf providers keep their rules.
    - **Multi-left (`_equated_lead`).** `_narrow_covered` skipped a join with
      more than one left. Its ON renders each shared key as `coalesce(a.k,
      b.k)`. When one left holds every key, and an earlier INNER join paired
      each other left with it on that left's keys, the coalesce is the lead's
      key on every row. So the lead's pair decides, provided each other
      left's own pair is covered the same way (law 257753, `(city, v0)`
      then `(v0, v1)`).
    - **What it moves.** Census, whole suite less the tpc-ds and tpc-h files:
      74 firings in 66 tests become 60 in 54. Equivalence upgrades fall from
      53 to 39 (35 LEFT and 18 FULL become 23 and 16); the directional and
      rule-B firings are unchanged. 15 firings are planned now, and one is
      new: spellings 114, whose first join the planner now types INNER, so
      the optimizer takes the second as its own firing. Suite capture
      (`sqlcap`, `PYTHONHASHSEED=0`, laws and tpc included, by distinct
      statement): 38 joins in 30 tests are narrower, none wider. They are
      oracle laws (filters 10, expressions 3, spellings, sweep shapes and
      dimension chain 2 each), `test_cluster_key_lookup` (4),
      `test_non_benchmark_queries` (4) and one scoped-join test. The other
      moves are statement counts and column order. Every test passes
      its rows.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_twin_aggregates_of_a_key_their_shared_stream_computes` and
    `test_a_join_onto_lefts_an_inner_equated_reads_its_lead_left`. Unit rows:
    `tests/core/processing/test_equated_binders.py`.

    Gates, against `14708e9`: corpus (206 statements, tpc-ds aggregates
    included) 0 moved; fuzzer 522/522. Suite: the same 25 credential-bound
    failures as `main`, and no test changes outcome but the Rust-binary
    one (skipped on the base run, passed on this one).

    **What is left.** 39 equivalence firings, 45 keys. The trace sorts the
    keys:
    - **Different streams (19).** Each side groups a different merge of
      the same tables: 152426's `(city, tree_form)` pair, one over a
      `(city, species)` gate INNER-joined to `trees` INNER `enrichment`,
      the other over `vacuous` INNER `questionable`. Equal only through the
      filters each join applies, which no provider proof sees.
    - **The merge's own WHERE (15).** Split-key gates: the gate group is
      unfiltered at plan time, the merge's WHERE filters it
      (`_unfiltered_copy` keeps it preserved), and the optimizer reads the
      key off the gate through an earlier INNER (`_equated_reads`,
      `witness`). That is the ninth slice's "where the filter sits".
    - **Built after planning (6).** No planned merge holds the pair.
    - **Proved, not narrowed (4)**, and one pair whose addresses differ:
      the key is a twin, but the join's other keys or a veto keep it.

35. **A split-key gate pairs INNER with the totals it gates (landed; seam 2,
    the planner's twin proof).** Seam 34's second class: `select city,
    species, count(tree_id) by species, count(tree_id) by city where
    max(height) by city, species < 7`. The final merge joins the gate group
    (`trees` by `(city, species)`, unfiltered) to two totals over the trees
    the gate passes, and applies the WHERE itself. `_unfiltered_copy` keeps
    the gate's rows, LEFT, and the optimizer narrowed both joins.
    - **The proof (`_gated_twins`, `JoinFacts.gated_covered`).** The total
      reads the key off the stream the gate groups (`key_providers`, or one
      equated value set), past filters the gate skipped. The gate's grain
      determines every input of those filters. So a gate row that passes
      them stands for stream rows that pass them too, and its key is one of
      the total's. The NULL half is `_one_read`'s (`_nulls_pair`).
    - **Where it narrows (`_narrow_gated`).** Beside `_narrow_covered` in
      the walk, on a join with one left. The merge applies the filters after
      every join (`_unfiltered_copy` holds), so INNER drops only rows its
      WHERE drops. The key may be read off the left itself or off a side an
      earlier INNER join equated it with, on that key (the optimizer's
      `_equated_reads` witness): `where min(height) by city, species != 7`
      under a `(city, tree_form)` select pairs the row stream with the gate
      first. A witness speaks only for a key the left never NULLs: its
      INNER may pair a NULL null-safely that this join's own pair does not.
      No matched flag is set: the cover holds only on rows the WHERE keeps.
    - **Only filters no NULL passes (`_null_rejecting`).** The first cut
      took `_unfiltered_copy`'s padding test as enough. That test reads only
      aggregates, so a row-level `amount is null` passed it. In
      `test_padded_null_pairing`'s `shape_flipped` walk the orders then
      INNER-joined the null-amount total, and a later FULL to the bucket
      region padded the buckets that dropped (`a`, `b`); `amount is null`
      held on that padding. Each filter must now force every input non-NULL
      (`non_null_proofs`).
    - **What it moves.** Census (`twins_census_plugin`, whole suite less the
      tpc-ds and tpc-h files): the equivalence upgrade falls from 39 firings
      in 36 tests to 28 in 26 (LEFT 23 to 12, FULL 16 unchanged), and from
      45 keys to 34. 11 of the 15 split-key keys are planned; no other class
      moves and no firing is new. Suite capture (`sqlcap`,
      `PYTHONHASHSEED=0`, laws and tpc included): 57 joins in 45 tests are
      narrower (LEFT to INNER), none wider. They are
      `test_rule_soundness_laws` (24: `test_rule_keeps_rows` 18, the padded
      model 6), `test_window_where_pushdown_matrix` (19) and
      `test_derived_key_domain` (2). The optimizer never narrowed those, so
      their final SQL changes; the law shapes it did narrow render the same
      SQL, now planned. Every one passes its rows, and each of the 45 soundness
      regression texts matches the prejoined model on both split models.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_a_split_key_gate_pairs_inner_with_the_totals_it_gates` and
    `test_a_split_key_gate_an_inner_equated_with_the_rows_witnesses_the_key`.

    Gates, against `31f98e7`: corpus (206 statements, tpc-ds aggregates
    included) 0 moved; fuzzer 522/522; suite: the same 25 credential-bound
    failures as `main`, and no test changes outcome but the Rust-binary one
    (skipped on the base run).

    **What is left.** 28 equivalence firings, 34 keys:
    - **Different streams (19)**, unchanged from seam 34.
    - **Split-key gates (4).** Two are law `spellings[11884]`: the gate's
      INNER with the row stream comes after the join it would witness, and
      the optimizer reaches it only because `OrderInnerJoinsFirst` moves that
      INNER first. A later witness needs its own proof. Before it, a join
      `ensure_content_preservation` widened, a left padded before, and a
      nullable key paired through the witness each have to be excluded.
      The other two are `test_derived_key_domain`'s absent-key region, where
      the region pads `status` NULL on one side only (`_nulls_pair`).
    - **Built after planning (6)**, **proved, not narrowed (4)** and the pair
      whose addresses differ (1), unchanged.

36. **Twins of one stream beside the total over it, and beside the set its
    filter reads (landed; seam 2, the planner's twin proof).** Seam 35's
    largest class, the different-streams keys: two groups of the same
    tables, `(city, tree_form)` or `tree_form`, each assembled by its own
    merges. The census (`twins_census_plugin`) put most of them at
    `value_set_empty`: providers on both sides, but no one value set. Two
    plan facts hid it, neither of them a join that drops rows.
    - **A keyless INNER join to a one-row total (`_total_beside_its_rows`).**
      `where count_distinct(tag) by * > 3` puts the total beside every
      stream that reads the WHERE, on `1=1`. The walk typed it INNER and
      set no flag, so `preserved_sources` and `_equated_binders` read it as
      dropping rows of both sides, and every provider past it was the
      merge itself (`computed`). A total over a bare table, with no join,
      filter or limit between (`SideFacts.total_of`, `_total_input`), holds
      its row exactly when the table holds one: an empty input's group is
      no row (the render's `count(*) > 0`). Joined onto sides every row of
      which holds a row of that table (`SideFacts.row_tables`,
      `_row_tables`: no join pads it), the stream having a row means the
      total has one, so the join keeps every row of the stream
      (`matched_left`).
    - **A set only a subselect reads (`set_sources`).** `not (city in (city
      ? min(height) by city != 1))` puts the membership set's source among
      the filtered node's `datasources`, joined to nothing: the WHERE reads
      it as `not exists (...)`. `_equated_binders` counted its city as a
      second binder group, so `_one_value_set` was empty. A source only the
      condition's `existence_source_map` reads (and no output's
      `source_map`) feeds no rows, as `_atoms_at` already reads it; it binds
      nothing, and no row holds a row of it. `_atoms_at` keeps its looser
      skip (every existence source), which this does not change.
    - **What it moves.** Census, whole suite less the tpc-ds and tpc-h
      files (re-measured on `e93d658`: 30 firings in 28 tests, 36 keys, two
      more than seam 35's count): the equivalence upgrade falls to 22
      firings in 20 tests (LEFT 14 to 13, FULL 16 to 9), and from 36 keys to
      25. The different-streams keys fall from 19 to 6 (and 2 more in
      their firings now prove); no other class moves and no firing is new. Suite capture (`sqlcap`,
      `PYTHONHASHSEED=0`, laws and tpc included): 37 joins in 34 tests are
      narrower (an outer join fewer), none wider. They are oracle laws
      (spellings 11, expressions 10, windows 5, sweep 3, compositions 2) and
      the sweep shape files (3). The optimizer never narrowed those, so
      their final SQL changes. Where it did narrow (166064), the INNER is
      now planned, and a padded count's `coalesce(..., 0)` goes with it.
      Another 6 law plans move without changing a join type (CTE shape and
      order); the rest is column or ON-pair order. Every one passes its
      rows.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_twins_of_one_stream_each_beside_the_total_over_it` (planned FULL on
    `main`, which the optimizer never narrowed: the final SQL kept it) and
    `test_twins_of_one_stream_beside_the_set_its_filter_reads`. Unit rows:
    `tests/core/processing/test_equated_binders.py`.

    Gates, against `e93d658`: corpus (206 statements, tpc-ds aggregates
    included) 0 moved; fuzzer 522/522; suite: the same 25 credential-bound
    failures as `main`, and no test changes outcome but the Rust-binary one
    (skipped on the base run).

    **What is left.** 22 equivalence firings, 25 keys:
    - **Different streams (6)**, and 2 keys these firings carry that the
      planner now proves. 152426's final pair NULLs `city` on one side
      only and filters differently (its WHERE's `or min(height) by * is
      null` arm). 4104 pairs a filtered read with an unfiltered `(city)`
      group of the same table. That is a subset, but the planner trusts one
      only under a `~` declaration (`_covered_keys`' same-address branch asks
      for twins), so it needs its own proof. 185880's summary model is the
      third.
    - **Split-key gates (4)**, unchanged from seam 35.
    - **Proved, not narrowed (4).** Traced on `test_pair_grain_aggregate`:
      the walk plans the items-orders join FULL on `(order_id, user_id)`,
      and `user_id` is `~` on the items side, so `_covered_sides` refuses
      it. `reduce_concept_pairs` then keeps only the orders grain's pair,
      `order_id`, which both sides hold whole: the cover was judged on keys
      the ON no longer has. The planner would need to judge coverage on the
      keys the reduction keeps.
    - **No planned merge (8)**: 5 are `test_value_set_join_upgrade`'s
      hand-built CTEs. And the pair whose addresses differ (1).

37. **A side covered on the keys the right's grain keeps (landed; seam 2,
    the planner's twin proof).** Seam 36's "proved, not narrowed" keys.
    `test_pair_grain_aggregate` pairs the items group with `orders` on
    `(order_id, user_id)`. Both hold every order; `user_id` is `~` on both
    and covers neither way, so `_covered_sides` refused the pair and the
    walk kept the join outer. `reduce_concept_pairs` then kept only the
    orders grain's pair, `order_id`: the cover was judged on a key the ON
    never had, and the optimizer narrowed the join on the ON as rendered.
    - **The keys the ON keeps (`_grain_keys`).** An ON holding the right's
      whole grain pairs each left row with at most one right row, and that
      row decides every other pair. So the walk judges a side the whole ON
      does not cover on the grain keys alone. Only of one left, only where
      neither side NULLs a grain key (a null-safe grain pair decides
      nothing, as in the reduction), and never past a pair an author
      declared (`JoinFacts.authored_members`).
    - **The walk states the ON it judged (`JoinOrderOutput.on`).** When the
      grain keys are what narrowed the join, `get_node_joins` builds the
      join's pairs from those keys only. The ON cannot hold a key the cover
      was not judged on, whatever the reduction would have kept. Where the
      whole ON already covers a side, nothing changes.
    - **What it moves.** Census (`twins_census_plugin`, whole suite,
      tpc-ds and tpc-h included this time, which adds one firing,
      `test_where_clause_inputs`; re-measured on `287f32e`: 23 firings in
      21 tests, 26 keys): the equivalence upgrade falls to 20 firings in 19
      tests (LEFT 14 to 11, FULL 9 unchanged), 23 keys. The three are
      `test_pair_grain_aggregate` and two
      `test_two_families_with_attributes_on_both_streams` cells; no firing
      is new. Suite capture (`sqlcap`, `PYTHONHASHSEED=0`): 23 outer joins
      in 18 tests are INNER, and in 3 more tests a LEFT join is gone (the
      narrowed group is now the same CTE as an INNER one beside it, and the
      two share). None is wider. They are the partial-key suites
      (`test_duckdb_partial_key_assembly` 7, `test_region_dimension_attributes`
      5, the field report 2, `test_bigquery_full_join_keys` 2), two
      dimension-chain laws, windows law 9668 and
      `test_a_narrowing_that_widens_a_consumer_is_backed_out`. The optimizer
      never narrowed any of those, so their final SQL changes; the three
      census firings render the same SQL, now planned. Every one
      passes its rows. `test_forked_full_column_set` pinned 6 joins and now
      asserts 5.
    - **Reading the capture.** 653 other tests moved between the two suite
      runs with no join type changing (column and ON-pair order, a
      `MATERIALIZED`). Re-run alone on both trees, in one process and the
      same order, all but 7 are byte-identical, and those 7 are ports and
      temp names. The law executors are module-scoped, so a plan's spelling
      depends on which tests a worker ran before it, and five new tests
      shift the xdist split. Confirm a moved law this way before reading it.

    Pinned (red on `main`):
    `test_planned_join_narrowing::test_a_side_covered_on_the_rights_grain_pairs_inner_past_a_key_it_prunes`.
    Unit rows: `tests/core/processing/test_join_walk_plan_order.py` (the
    grain keeps the ON; a NULLed grain, an authored pair and a part-held
    grain each keep the whole ON).

    Gates, against `287f32e`: corpus (204 statements) 0 moved; fuzzer
    522/522; suite: the same 25 credential-bound failures as `main`, and no
    test changes outcome.

    **What is left.** 20 equivalence firings, 23 keys:
    - **Different streams (6 keys in 5 firings)**, unchanged from seam 36.
      Traced on 4104: one side groups `thoughtful` (the filtered rows INNER
      the city gate), the other the filtered rows INNER a per-species group
      of `thoughtful` INNER the same gate. They are one row set only because
      the gate join restores what the species join could have dropped, a
      proof about two joins together that no per-join flag carries. These are
      single fuzz shapes; none is a shape a modeling suite plans.
    - **Split-key gates (4)**, unchanged from seam 35.
    - **Proved, not narrowed (1).**
      `test_relation_keyed_on_the_grain[beside_property-none]`: the walk
      plans the summary INNER `enrichment` (matched both ways), and the
      merge's `force_join_type` then re-types every join FULL. A forced
      type could keep a first join the walk matched on both sides.
    - **No planned merge (9)**: 5 are `test_value_set_join_upgrade`'s
      hand-built CTEs; the others are filters law 260615 (2),
      `hackernews::test_adhoc05` and tpc-ds `test_where_clause_inputs`,
      joins an optimizer rule built or moved. These are the rule's
      post-multi-node work and stay with it. And the pair whose addresses
      differ (1).

38. **A relation rollup's joins are the walk's, and a split-key gate's
    witness may come after the join it proves (landed; seam 2, the
    planner's twin proof).** Two of seam 37's planner-debt classes.
    - **No forced FULL on a relation rollup (`_plan_relation_rollup`).**
      The summary's star merge forced every join FULL unless every related
      target was an unnest, on the premise that the tree plan joins a
      merged key's pairs FULL. It does not. Under the force, the walk had
      typed 668 of the 669 joins it overwrote LEFT and the other INNER (the
      `beside_property` lookup onto `enrichment`, matched both ways), so a
      later stage narrowed each one back. Every one of those plans now keeps
      the walk's type: the 448 relation-law tests render the same SQL, and
      `beside_property` plans its lookup INNER and drops a padded count's
      `coalesce(..., 0)`. The forced LEFT of an all-unnest relation stays:
      it seeds the walk at the scan (`_forced_seed`), and without it the
      `shape_flipped` laws render the same join as a RIGHT OUTER.
    - **A later witness (`_narrow_late_gated`).** Law `spellings[11884]`
      (both models): the walk joins the row stream LEFT to the filtered
      per-species total, and only after that INNER to the unfiltered gate
      group on `species`. `_narrow_gated` reads only INNER joins walked
      before, so the join stayed LEFT until `OrderInnerJoinsFirst` moved
      the gate first for the optimizer. The new pass runs once the walk and
      `ensure_content_preservation` are done, and reuses `_gated_keys` over
      every join. It narrows only where a row the LEFT would have kept
      reaches every later join and then fails the WHERE:
      - nothing pads the stream: no RIGHT or FULL join, and no LEFT onto
        the rows;
      - the join is a LEFT no widening made (`own_type`), of one left;
      - no later join reads its right, so every other join keeps the type
        `ensure_content_preservation` gave it (0.3.503's seed 38273: a
        widening kept past a LEFT that narrowed);
      - the key is one the rows never NULL, as for an earlier witness.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_a_split_key_gate_an_inner_walked_later_witnesses_the_key` and
    `test_a_relation_rollup_lookup_pairs_as_the_walk_types_it`.

    - **What it moves.** Census (`twins_census_plugin`, whole suite, tpc-ds
      and tpc-h included): the equivalence upgrade falls from 20 firings in
      19 tests to 17 in 16 (LEFT 11 to 9, FULL 9 to 8), and from 23 keys to
      20. The three are `beside_property` and 11884 on both models; no
      firing is new. Suite capture (`sqlcap`, `PYTHONHASHSEED=0`): those
      three are the only tests whose joins or COALESCEs change. Each plans
      the join INNER that the optimizer narrowed before, so the final join
      types are the same, and each drops a padded count's `coalesce(..., 0)`
      the planned outer join had made the source zero-fill. The other 650
      moves are seam 37's capture noise (column and ON-pair order, and the
      tpc files compiling one statement a different number of times per
      worker: same distinct SQL).

    Gates, against `b3078f4`: corpus (206 statements, tpc-ds aggregates
    included) 0 moved; fuzzer 522/522; suite: the same 25 credential-bound
    failures as `main`, and no test changes outcome.

    **What is left.** 17 equivalence firings, 20 keys:
    - **Different streams (6 keys in 5 firings)**, unchanged from seam 36:
      a proof over two joins together (seam 37's trace of 4104).
    - **Split-key gates (2)**: `test_derived_key_domain`'s absent-key
      region, where the region pads `status` NULL on one side only
      (`_nulls_pair`). It needs the padding NULL told apart from the value
      NULL, the same question the grain-pin render (seam 28) is waiting on.
    - **No planned merge (9)**, unchanged: the rule's post-multi-node work.
      And the pair whose addresses differ (1).

    The planner's debt is now 8 firings (9 keys), and none is a shape a
    modeling suite plans.

39. **The planner owns the directional narrowings a merge plans (landed;
    seam 2, the directional half of `UpgradeOuterFromKeySetEquivalence`).**
    Seams 33 to 38 traced the rule's equivalence upgrade. Its directional
    half (`_narrow_directionally`) had not been re-measured since the
    handoff's "448 FULLs in 59 statements". Census (`upgrade_census_plugin`,
    whole suite, laws and tpc included, on `5378f8c`): 42 firings, 17 of
    them the equivalence upgrade and 25 directional. Of the 25, 15 were
    joins the walk had already proved but then typed wider: two gaps.
    - **A restored join keeps a side only if both its types keep it
      (`restore_unpadded_joins`).** q64 (and its two plan-only twins, 9
      firings): `agg_99` joins the item, store and two address lookups.
      Each lookup covers it (rule B: the `union join` veto yields to the
      graph's proof), so the walk types each join RIGHT, keeping only the
      dimension's rows. The item join pads the stream first, so
      `ensure_content_preservation` widens the other three to FULL. The
      WHERE on both arms' counts rejects every padded row: item narrows to
      INNER and the other three only to LEFT. The restore took a join back
      to its own type only when that type was narrower than the current
      one, and RIGHT is not narrower than LEFT, so the three stayed LEFT
      until the optimizer narrowed them. Their meet keeps a side only
      where both keep it, which is INNER. Each was a FULL widened from a
      RIGHT, so the planned outer join had also put 8 `coalesce` key reads
      in the final CTE: they go.
    - **A stream of lefts read as one (`_equated_lead`, `_narrow_covered`,
      `ensure_content_preservation`).** Six firings were multi-left joins
      under the `shape_flipped` walk: `{web, catalog} -> store` on keys
      store covers on each. `_narrow_covered` reads a multi-left ON only
      off a lead an earlier INNER equated with every other left, so it
      typed these FULL. Three more cases now read as one stream:
      - `b` LEFT joined onto `a` alone, or `a` RIGHT joined onto `b`, on
        every key (`_joined_onto`): a row holds `b` only beside the `a` row
        it matched, so `coalesce(a.k, b.k)` is `a.k`;
      - lefts that are every side walked, each joining on the same keys it
        never NULLs and each covered by the right (`_narrow_lefts_alone`,
        trace rule `covered_lefts`): every row holds one of them, and the
        coalesce is that left's key;
      - and the widening that followed: `ensure_content_preservation`
        widened the narrowed join back to FULL to keep the earlier LEFT's
        padding. A join whose left stream is matched keeps every stream
        row, padded ones included, unless an earlier join padded a row the
        proof does not hold for (`_stream_matched`: the lead padded by a
        LEFT onto it or a RIGHT or FULL after it, or a side beyond the
        lefts). The widening now adds only the preservation it still needs
        (an authored axis's right relation still widens).
    - **What it moves.** Census: 26 firings (directional 25 to 10, and the
      equivalence upgrade 17 to 16: a grain-pin row,
      `test_pinned_filter_beside_species_grain_outputs[...expected4-merged]`,
      now plans its INNER). No firing is new. Suite capture (`sqlcap`,
      `PYTHONHASHSEED=0`, base and new each run once under `-n 4`): 628
      tests move, 27 of them with a join type or COALESCE count change, and
      20 of those 27 are `tpc_ds_duckdb/test_queries.py` cases whose counts
      move in multiples of 3 (the file compiles one statement a different
      number of times per worker). The other 7 are real and none is wider:
      q64's three tests (8 `coalesce` fewer each, and in
      `test_a_union_join_member_read_off_its_lookup_is_covered` 3 LEFT joins
      INNER), `test_join_merge_parity::test_chained_equality_join_matches_pairwise[shape_flipped]`
      (2 FULL to INNER), `test_three_source_star_outer_join_anchor_preserved[shape_flipped]`
      (a FULL the optimizer never narrowed, now RIGHT) and
      `test_a_second_subset_member_is_not_padded_whichever_is_walked_first[shape_flipped]`
      (a `coalesce` fewer). Each asserts its rows. Corpus (204 statements):
      only q64 moves, 362 characters smaller with the same CTE and join
      counts; `test_sixty_four` checks its rows.

    Pinned (red on `main`): in `tests/discovery/test_planned_join_narrowing.py`,
    `test_a_widened_lookup_takes_back_its_covered_type_under_the_where`
    (q64's lookups planned INNER) and
    `test_a_stream_of_lefts_each_covered_pairs_without_padding_them`. Unit
    rows: `tests/generators/test_utility.py::test_a_restored_join_keeps_a_side_only_both_its_types_keep`;
    `tests/core/processing/test_join_walk_plan_order.py` (the lead a LEFT,
    RIGHT, INNER or FULL makes; a matched stream kept without widening, and
    widened when its lead was padded or it is not matched).

    Gates, against `5378f8c`: corpus 1 moved (q64); fuzzer 522/522; suite:
    the same 25 credential-bound failures as `main`, and no test changes
    outcome but the Rust-binary one (skipped on the base run).

    **What is left.** 10 directional firings in 10 tests:
    - **The dimension-chain laws (5)**, `test_dimension_chain_select_matches_raw_rows`
      58, 112, 126, 193 and 197: aircraft RIGHT JOIN flight, then FULL to
      the `~`-bound model dimension, which the optimizer narrows to LEFT on
      the aircraft scan's completeness. The planner rightly does not claim
      that cover: the RIGHT join already dropped every aircraft no flight
      flew, so the stream need not hold every model an aircraft names. The
      optimizer's `_null_extended_before` asks only whether the subset
      side was padded, not whether the superset side lost rows. The law's
      data references every dimension row, so it cannot tell the two
      apart. This needs a row test (a model only an unflown aircraft names)
      before either stage changes, and may be an optimizer defect rather
      than planner debt.
    - **Single shapes (3)**: tpc-ds q44 (RIGHT to INNER at a rowset
      boundary), `test_self_filtered_rowset_anchor_subset_join_narrows` and
      `test_merged_member_partial_stamp_blocks_completeness`.
    - **No planned merge (2)**: `test_value_set_join_upgrade`'s hand-built
      CTEs, the rule's own work.

40. **A covered lookup past a thinned left keeps none of its own rows
    (landed; seam 2, seam 39's dimension-chain laws).** Seam 39 left 5
    directional firings in `test_dimension_chain_select_matches_raw_rows`
    (58, 112, 126, 193, 197) as a possible optimizer overreach: aircraft
    RIGHT JOIN flight, then FULL to the `~`-bound model table, which the
    optimizer narrows to LEFT on the aircraft scan's completeness although
    the RIGHT join had already dropped every aircraft no flight flew. The
    row test it asked for (`UNFLOWN`: a model only an unflown aircraft
    names) settles it the other way. The planner was wrong, not the
    optimizer:
    - Same data, and every declaration true of it. With both bindings
      complete the planner joins the model LEFT and the answer has no
      EMBRAER row. A `~` on the model table alone made the planner join
      FULL (`partial_domain`) and return `('EMBRAER', 0)` with the
      optimizer off and none with it on. A rule that changes rows is a
      defect in one of the two stages, and the docs name which:
      `docs/extent_ownership.md` licenses an extension row only for a
      member of the dimension that the fact side lacks. The aircraft carry
      every model, so the `~` on the model table licenses none. The
      optimizer's LEFT is the answer, and the planner's FULL is a row
      nothing licenses.
    - The planner had the proof (`JoinFacts.covered`: model within
      aircraft on `model_code`). `_narrow_covered` declined it on `_intact`:
      the aircraft's rows were no longer all in the stream. That guard
      protects a claim the narrowing does not need here. Dropping the
      subset side's preservation needs only that its unmatched rows are no
      extension rows. For a side keyed by the ON (`_lookup`: its grain
      within the join's keys), an unmatched row is a member of the key's
      domain, the cover puts that member in the covering side, and the
      stream lacks it only because an earlier join shed it. So such a join
      drops the subset side's preservation whether or not the left is
      intact. It does not set `matched_right`, because rows of the right
      are dropped, so the right is not intact for the joins after it.
      A right with rows of its own (a fact, not a lookup) keeps the guard:
      its unmatched rows are its own content.

    Pinned (red on `main`): `tests/discovery/test_dimension_chain_oracle_laws.py::test_a_model_only_an_unflown_aircraft_names_is_no_flights_row`
    (rows, with the upgrade on and off; on `main` the `~` model with the
    upgrade off returns the EMBRAER row) and
    `tests/discovery/test_planned_join_narrowing.py::test_a_covered_lookup_past_a_thinned_left_keeps_none_of_its_own_rows`.

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included): 26 firings to 21. Directional goes from 10 to 5: the five
      dimension-chain laws plan the LEFT themselves. The equivalence upgrade
      stays at 16. No firing is new. Suite capture (`sqlcap`,
      `PYTHONHASHSEED=0`, base and new each run once under `-n 4`): 1,492
      tests move, 36 of them with a join type or COALESCE count change, and
      33 of those 36 compile a different number of statements per worker
      (the tpc-ds `test_queries` cases, the dashboard batch compile, the
      CLI and config bootstraps). The other 3 are real, and none is wider:
      dimension-chain laws 112 and 197 lose their final FULL joins (the
      optimizer had narrowed only some of them), and 193 a `coalesce`.
      Each asserts its rows. Corpus (206
      statements, tpc-ds aggregates included): 0 moved.

    Gates, against `4f04c77`: corpus 0 moved; fuzzer 522/522; suite:
    the same 25 credential-bound (BigQuery/GCS) failures as `main`, and no
    test changes outcome.

    **What is left.** 5 directional firings, all of them seam 39's other
    shapes:
    - **Single shapes (3)**: tpc-ds q44, an `equal join` of two rank
      rowsets that the optimizer upgrades RIGHT to INNER on the EQUAL
      declaration (`_complete_values` on both sides), which is the
      equivalence class's question more than the directional one;
      `test_self_filtered_rowset_anchor_subset_join_narrows` (LEFT to
      INNER) and `test_merged_member_partial_stamp_blocks_completeness`
      (FULL to LEFT).
    - **No planned merge (2)**: `test_value_set_join_upgrade`'s hand-built
      CTEs, the rule's own work.

    The rule fires 21 times over the whole suite: 11 of them are the rule's
    own post-multi-node work (9 equivalence, 2 directional), and the
    planner's debt is 10 (7 equivalence firings, seam 38's lists, and the
    3 directional single shapes).

41. **A relation's `~` on a scan, a left joined onto the lead, and an
    EQUAL key no rowset boundary completes (landed; seam 2, seam 40's
    directional single shapes).** Seam 40 left 3 directional firings in
    single shapes. Two were planner debt, and the third an optimizer
    overreach:
    - **A relation stamp on a leaf is no coverage fact
      (`complete_key_domain`).** `test_self_filtered_rowset_anchor_subset_join_narrows`:
      `rowset members <- select cust as mid where cust < 9`, then
      `subset join cust = members.mid`. The declaration and the body
      resolve the pair EQUAL, so each side covers the other, but the
      planner proved only `cust ⊆ members.mid` and joined LEFT. The other
      direction needs the sales group to carry every `cust`, and the
      `sales` scan failed that: the `subset join` stamps a `~` on the scan's
      `cust` column for the relation. Above the leaves such a stamp was
      already discounted (`relation_stamps`: a relation's subset end says
      nothing about the rows a read holds). At the leaf it was not. Now a
      leaf's stamp is discounted when it is a relation's subset end and no
      `~` was authored on the column (`column_level_partial_addresses`), so
      the join plans INNER.
    - **A left joined onto the lead needs no cover of its own
      (`_narrow_covered`).** `test_merged_member_partial_stamp_blocks_completeness`:
      `dim` (complete `k`) LEFT `dsup` (`~k2`, merged into `k`), then the
      `~k` fact FULL on `coalesce(dim.k, dsup.k)`. Seam 39's `_equated_lead`
      already reads that ON as `dim.k` (`_joined_onto`: `dsup.k` is NULL or
      `dim.k` on every row), and `dim` covers the fact. But `_narrow_covered`
      still asked every other left to cover the right as well, and `dsup`
      does not. A left joined onto the lead adds no value the ON reads, so
      it is no longer asked. An INNER-equated left still is, as seam 34
      planned it. The join plans LEFT and its key reads drop their 3
      `coalesce`s.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_a_rowset_of_the_subset_sides_own_key_pairs_inner` and
    `test_a_join_onto_a_left_joined_pair_reads_its_lead`.

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included): 21 firings to 19. Directional goes from 5 to 3, and the
      equivalence upgrade stays at 16. No firing is new. Suite capture
      (`sqlcap`, `PYTHONHASHSEED=0`, base and new each run once under
      `-n 4`): 381 tests move, 37 of them with a join type or COALESCE
      count change. 33 of those 37 compile a different number of statements
      per worker (the tpc-ds `test_queries` cases, thelook, tpc-h, and the
      CLI and config bootstraps). The other 4 are real, and none is wider:
      the merged-member pin (FULL to LEFT, 3 `coalesce` fewer), and filter
      laws 7277-base (a LEFT and a RIGHT to INNER), 9919-base and
      9919-summary (a LEFT to INNER). All three law moves come from the
      joined-onto change, and each matches the raw-row oracle with the
      upgrade on and off. The other moves are column order. Corpus (206
      statements, tpc-ds aggregates included): 0 moved.

    Gates, against `7d3a0fb`: corpus 0 moved; fuzzer 522/522; suite: the
    same 25 credential-bound failures as `main`, and no test changes
    outcome.

    - **The optimizer took a rank rowset as complete on an EQUAL key
      (`_pair_side_fully_matches`).** tpc-ds q44 is `equal join
      descending.rnk_d = ascending.rnk_a` between two rank rowsets. The
      planner keeps it RIGHT: each side's cover holds only at its own
      rowset boundary (`boundary_covered`), and `_covered_sides` refuses
      that on a FULL-declared key, because a handle is complete for itself,
      not for the domain an EQUAL declaration merges it into. EQUAL here is
      `merge a into b`: one identity, not one value set
      (`yoy_independent_rowsets` keeps the brand only one year has). The
      optimizer's rowset-boundary shortcut accepted a resolved EQUAL and
      narrowed anyway, and with ties that changes rows. Profits 10, 10 and
      20 rank {1, 1, 3} ascending and {1, 2, 2} descending. The FULL the
      planner plans keeps the ascending rank 3, and the optimizer's LEFT
      dropped it. The shortcut now stays off a key in an EQUAL or `union
      join` declaration (`outer_relation_keys`), as the planner's guard
      does. A `subset join` onto a rowset still takes it. q44 keeps its
      RIGHT join: same rows at sf=1, a median of 36.7 ms against `main`'s
      35.3 ms over 25 interleaved runs (within run-to-run noise), and 282
      characters more SQL (accepted in `tests/modeling/accepted_growth.toml`).
      The growth is the outer key's `coalesce` read, which also keeps the
      `rnk < 11` filter above the join. Narrowing that read to the
      preserved side is a change to `CTE.outer_join_key_class` for every
      outer join, so it is left for its own A/B. Pinned (red on `main`):
      `tests/join_matrix/test_predrop_chain_narrowing.py::test_equal_join_of_tied_ranks_keeps_both_sides`.
      Census 19 to 18, and q44 is the only plan whose joins change (corpus:
      q44 alone; suite capture: `test_forty_four` alone).

    **What is left.** 2 directional firings, both `test_value_set_join_upgrade`'s
    hand-built CTEs, the rule's own work. The directional half is closed as
    planner debt.

    The rule fires 18 times over the whole suite: 11 of them are the rule's
    own post-multi-node work (9 equivalence, 2 directional), and the
    planner's debt is 7, all equivalence firings (seam 38's lists).

42. **A gate its consumers apply, and a filtered read within the table it
    reads (landed; seam 2, the rule's optimizer-built firings and seam 36's
    named gap).** Seam 41's census put 4 firings at joins "an optimizer
    rule built or moved". One of them, `hackernews::test_adhoc05`, was a
    planned merge after all. Its `LEFT` was planner debt with two gaps,
    and seam 36's "subset the planner trusts only under a `~`" was a third.
    - **A gate its consumers apply (`ConsumerProofs.atoms`).** adhoc05
      pairs the per-root count, read past the WHERE on the root's year and
      title, with the unfiltered root rows. The gated cover holds
      (`_gated_twins`: every root row passing the WHERE has a count), but
      `_narrow_gated` read only the filters the merge applies itself
      (`JoinFacts.applied`), and here a filter node above the merge applies
      the WHERE. The consumer channel now carries the conjuncts a consumer
      applies to the merge's rows. Like a NULL rejection, an atom survives
      only where every consumer applies it, on columns the merge supplies
      alone, through nodes that pass rows. `group_filter`'s WHERE is
      applied to no row, so it passes no atoms. The merge hands them to the
      walk (`JoinFacts.consumer_applied`), and only the gated narrowing
      reads them: `_nullable_join`'s `_unfiltered_copy` preservation still
      reads the merge's own WHERE alone. `covers` holds a merge to the
      atoms it took, so `narrow_for_consumers` backs the narrowing out
      where a re-resolved consumer stops applying one.
    - **A gated join onto equated lefts, both ways (`_narrow_gated`,
      `_gated_within`).** The count joins the root scan and the root rows
      an INNER already equated on the key, so the walk types it FULL off
      two lefts, and `_narrow_gated` skipped every multi-left join. It now
      reads such an ON off its lead (`_equated_lead`, seam 39). The gated
      fact proves the other direction too: the filtered side reads the
      unfiltered one's stream past more filters, so its keys are a subset
      of those rows' keys. Where those rows are all still walked
      (`_intact`), the filtered side's preservation goes (`_gated_within`).
      Narrowing one direction alone typed the join RIGHT, which re-seeded
      the walk (`_preserved_past_inner`) and planned two FULL joins.
    - **A filtered read within the table it reads (`_within_stream`).**
      Seam 36 named the gap: one concept bound complete on both sides
      covered only between twins. A side reading the key off one table's
      rows past every filter the other read them through, and more, holds
      only values the other holds. Both reads are `_one_value_set`, which
      infers no partner from a complete binding. A first version read the
      covering side through `key_providers`, which does, and a `?` key's
      side then claimed every group row it lacked: three
      `test_multi_fact_nullable_fk_extent` cells lost a member. A side
      NULLing the key, or padding it for a rollup, is no cover either way.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_a_gate_its_consumer_applies_pairs_inner_with_the_totals_it_gates`
    (adhoc05's plan, all INNER) and
    `test_a_filtered_group_pairs_inner_with_the_table_it_reads`. Unit rows:
    `tests/core/processing/test_consumer_applied_atoms.py` (the atoms'
    meet, join, restriction and cover) and
    `tests/core/processing/test_join_walk_plan_order.py` (`_gated_within`
    through an equated lead, past a thinned witness and on a NULLed key;
    the multi-left gated narrowing both ways).

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included): 18 firings to 17. adhoc05 is planned INNER, and no firing
      is new. `test_where_clause_inputs` fires or not with the run order,
      on `main` too (it does not fire alone), so it is no evidence either
      way. Suite capture (`sqlcap`, `PYTHONHASHSEED=0`): 30 tests change a
      join type or `coalesce` count. 6 of them compile a different number
      of statements per worker (the dashboard batch compiles and dot maps).
      The other 24 are real, and none is wider: oracle laws (spellings 100
      and 141, filters 117002, windows 221, each in both models), 12
      `test_rollup_resolution_laws` form_null cells (LEFT to INNER, and a
      count's `coalesce(..., 0)` in two), and two USBOS dashboard answers
      (LEFT to INNER, 4 and 1 `coalesce` fewer). The optimizer never
      narrowed those, so their final SQL changes. Each asserts its rows.
      Corpus (206 statements, tpc-ds aggregates included): only adhoc05
      moves, whose last ON now reads the lead's key.

    Gates, against `8692e1d`: corpus 1 moved (adhoc05); fuzzer 522/522;
    suite: the same 25 credential-bound failures as `main`, and no test
    changes outcome.

    **What is left.** The rule fires 17 times. 10 are its own work: 7
    hand-built unit CTEs and 3 joins an optimizer rule built or moved
    (filters law 260615 in both models, and `test_where_clause_inputs`). The planner's debt is 7,
    unchanged: the 5 different-streams firings, which need a proof over
    two joins together (in 4104 the gate's input is a column another join
    of the same merge supplies), and the 2 split-key gates waiting on the
    padding-NULL question.

43. **A group of the gated rows beside them (landed; seam 2, the
    different-streams class).** Seam 37 traced 4104: one side groups the
    gated rows by `tree_form`; the other joins those same rows to their own
    per-species counts (`count(tree_id)` grouped below `by tree_form`) and
    then to the city gate. The species join may drop a row the gate keeps,
    unless the gate restores it: "a proof about two joins together that no
    per-join flag carries". It is one fact about the source, not the two
    joins: the counts are a group of the very rows beside them.
    - **A group of the source's own rows (`_regroups_own_rows`).** A join
      INNER onto a group whose input (`_group_rows`: past SELECT filters
      only, never a group's own condition, which may read its aggregates)
      is the source's other sides joined the same way, all INNER
      (`_inner_shape`), on the group's keys read off the same side. A row
      of the source passing the group's filters is a row the group read,
      so its key is the group's; and each group row is the key of such a
      row. Neither side's rows are dropped but by those filters. So the
      claim holds only under them: `_equated_binders` carries the row
      filters a SELECT above applies (`applied`) down to the merge, and
      the group's filters must all be among them. A NULL key pairs only
      null-safely.
    - **Lookups that keep every row (`_row_aliases`).** Without the WHERE on
      `tree_form`, the rows beside the counts are `trees` INNER
      `enrichment` (matched both ways), the counts' rows bare `trees`. A
      merge of the group's own side with lookups that keep each of its
      rows and filter none stands for that side. Sides are compared by
      `QueryDatasource.shape`, not `identifier`, which omits join types.
    - **The group binds nothing new.** The counts read `tree_form` off the
      same tables as the rows beside them, through a join on `species`, so
      `_equated_binders` saw two binder groups. A regroup's binders that the
      other sides already hold are dropped. `_matched_kept` takes the
      regroups as matched both ways.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_a_group_of_the_gated_rows_beside_them_drops_no_row_the_gate_keeps`
    (4104's shape, and one without the WHERE on `tree_form` that `main`
    planned FULL and LEFT and the optimizer never narrowed) and
    `..._keeps_the_gated_rows` (its rows). Unit rows:
    `tests/core/processing/test_equated_binders.py` (the regroup under and
    without its filters; a group of other rows).

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included): 17 firings to 15. 4104 is planned INNER on both models, and
      no firing is new. Suite capture (`sqlcap`, `PYTHONHASHSEED=0`): 4
      tests change a join type or `coalesce` count, none wider: expressions
      law 4104 and compositions law 30, each in both models (a LEFT to
      INNER, and in 4104 a count's `coalesce(..., 0)` fewer). The optimizer
      never narrowed the final LEFT in either, so their final SQL changes;
      each asserts its rows. Another 15 tpc-ds tests compile a different
      number of statements per worker (same distinct SQL); the other moves
      are seam 37's capture noise. Corpus (204 statements, tpc-ds
      aggregates included): 0 moved.

    Gates, against `d8ff777`: corpus 0 moved; fuzzer 522/522; suite: the
    same 25 credential-bound failures as `main`, and no test changes
    outcome.

    **What is left.** The rule fires 15 times. 10 are its own work, as in
    seam 42. The planner's debt is 5:
    - **Different streams (3 firings)**: 152426 (both models) and 185880
      (summary). Traced on 152426: the `tree_form` side is the filtered
      `(city, species)` group INNER the unfiltered `(city, species)` lookup
      of `tree_form`, so the lookup, the only binder, drops rows; its
      surviving rows are those whose keys the filtered group holds. A proof
      needs the filters read as facts of those keys (each atom a function of
      `(city, species)` or a total), which no binder group carries.
      185880 pairs a `tree_summary` read with a `trees` read on `(city,
      species)`: it needs the summary to hold every pair `trees` does,
      which the model does not declare.
    - **Split-key gates (2)**, unchanged: the padding-NULL question.

44. **A lookup beside a gated group, under a gate on the group (landed;
    seam 2, the different-streams class).** Seam 43 traced 152426 to the
    `tree_form` side: the per-`(city, species)` maxima the WHERE gates
    (`max(height) by city, species <= 10`), INNER the unfiltered
    `(city, species)` lookup of `tree_form`, neither matched, under a
    SELECT applying that gate. It asked for the gate read as facts of the
    keys. The proof is smaller: the gate is null-rejecting on a column only
    the gated group provides, so a lookup row the INNER drops would hold a
    padded NULL there and fail it anyway. Two gaps in `_equated_binders`
    kept it from saying so:
    - **A source not emitting the key binds none.** The one-row total
      beside the rows (`by *`, joined `on 1=1`) emits no `city`, but the
      walk recursed into it, found `trees`, and refused it as a dropped
      binder. Its rows hold no value of a key it does not emit; it now
      binds nothing, as a leaf table not emitting it already did. This
      alone gave the `(city, tree_form)` group over the gated rows its
      `city` binders.
    - **A padding the filter over the rows rejects (`_padding_rejected`).**
      `_matched_kept` keeps a side a join may thin when a filter `over`
      the source's own rows (`_equated_binders`' new `over`: the source's
      own WHERE, and a non-group SELECT's straight above when the source
      is its only row input, unless either has a LIMIT) is null-rejecting
      on a column every provider of which is the other side. A row the
      join drops for want of a partner holds NULL there and fails the
      filter.
    - **A thinned side equated with a kept one holds only its values.** An
      INNER join on the key equates the two sides' values on every row, so
      a side the join thins (here the gated group, whose `city` the lookup
      may lack) no longer voids the key: the pair's group is the kept
      side's tables alone, never the union (the thinned side's tables lost
      rows). Both thinned still proves nothing.
    - **A reader that stops pairing on a key keeps the narrowing its other
      keys give (`consumer_proofs._capped`).** The cover above is sound but
      moved one plan wider (dimension-chain law 204): a merge narrowed
      under its consumers' INNER on `id` and on `tail_num` re-resolves the
      reader over it, which now proves `tail_num` covered and stops pairing
      on it. `_failing_keys` saw a narrowing whose key went away, and the
      channel barred the merge outright (FULL and LEFT), though the INNER
      on `id` rejects the same padding. A failing merge now first narrows
      again on the join keys its consumers still reject of what it took
      (each cap only shrinks, so the loop ends; `_failing_keys` still checks
      the plan that results), and is barred only when no cap shrinks. Law
      204 plans RIGHT and INNER as on `main`, and its final LEFT onto every
      tail drops (no row is lost: the law's rows are the flights').

    Pinned (red on `main`): `tests/discovery/test_planned_join_narrowing.py`
    `test_a_lookup_beside_a_gated_group_pairs_inner_under_a_gate_on_the_group`
    (152426 reduced to its WHERE; the same shape under `is null or ...`,
    which passes a NULL, keeps its outer join) and `..._keeps_the_gated_rows`
    (its rows), and
    `test_a_reader_proving_a_key_covered_keeps_the_narrowing_its_other_keys_give`
    (law 204). Unit rows in `tests/core/processing/test_equated_binders.py`:
    the gate on the lookup's column, a NULL-passing gate, an OR with an atom
    on the rows' own column, a gate on the rows' column, and the thinned
    side beside a kept one (which `main`'s
    `test_an_inner_join_that_may_drop_rows_proves_nothing` had pinned
    empty: with `trees` matched, every row's species is a `trees` value).

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included): 15 firings to 13, both of 152426's gone (planned INNER on
      both models, the final RIGHT too), and no firing is new. Suite capture
      (`sqlcap`, `PYTHONHASHSEED=0`, distinct SQL per test): 20 tests
      narrower, none wider. They are the law and shape cases of this class
      (152426, filters 63406, 120789 and 130215, expressions 321, spellings
      13164 and 878, compositions 18629, each on both models where both
      run; sweep filters query74; `test_two_facts_at_one_grain`), a partial
      key assembly shape (5 outer joins to 4), and law 204 (above). Each
      outer join goes INNER and some lose a `coalesce`; every one asserts
      its rows. The `test_dashboard_queries` moves are the `@cache` on
      `compiled`: which worker compiled a query alone first. The cap fires
      in 6 dimension-chain laws; in 5 it caps to no key, as the bar did,
      and their SQL is unchanged. Corpus (206 statements, tpc-ds aggregates
      included): 0 moved.

    Gates, against `40702c6`: corpus 0 moved; fuzzer 522/522; suite: the
    same 25 credential-bound failures as `main`, and no test changes
    outcome.

    **What is left.** The rule fires 13 times. 10 are its own work (7
    hand-built CTEs in `test_value_set_join_upgrade`, 3 optimizer-built
    joins: `test_where_clause_inputs` and filters law 260615 on both
    models, as seams 38 and 42 classed them). The planner's debt is 3,
    none of them a modeling-suite shape:
    - **185880 (summary)**: a `tree_summary` read beside a `trees` read on
      `(city, species)` needs the summary to hold every pair `trees` does,
      which the model does not declare. Not a planner proof: a modeling
      fact the optimizer reads off the rendered plan.
    - **Split-key gates (2)**: one query of
      `test_derived_key_domain::test_where_aggregate_counting_the_region_by_an_absent_key`
      (`select customer_id, status, count(customer_id) by status as c where
      count(customer_id) by status = 1`) on both twins. Seams 35 and 38 put
      them on the padding-NULL question (the region padding `status` on one
      side only, `_nulls_pair`); re-measured here, that no longer holds.
      `status` has no span padding on any side of the planned merge and is
      value-nullable on all three; on cat's region row it renders
      `'in-transit'`, the CASE's ELSE. The row stream and the per-status
      count cover each other both ways (`_covered_keys`). What keeps the
      LEFT is the walk: the count joins after the gate's INNER thinned the
      left, and a covered right past a thinned left is not narrowed.
      Planner work; no semantics decision is open (seam 28 settled it).

45. **A gate by the rows' own keys, and a COUNT's padding (landed; seam 2,
    the split-key class; `_narrow_late_gated` deleted).** Seam 44 left the
    two split-key firings on the walk: one query of
    `test_derived_key_domain::test_where_aggregate_counting_the_region_by_an_absent_key`
    (`select customer_id, status, count(customer_id) by status as c where
    count(customer_id) by status = 1`) on both twins. Re-traced, the LEFT
    the optimizer narrowed is not past the gate's INNER. The walk types the
    rows (`(customer_id, status)`, the region included) LEFT onto `c`, then
    INNER onto the per-status count the WHERE gates. `c` is grouped from
    those rows past the gate, and the merge re-applies the gate. That is
    `_gated_twins`' shape, and two of its checks refused it:
    - **An aggregate by the rows' keys is determined by them
      (`_determined_within`).** The gate reads `count(customer_id) by
      status`, which the rows do not carry. It has one value per `status`,
      and `status` is in the rows' grain. So a row passing the gate stands
      for stream rows that pass it too, as for a column the grain
      determines. The check needs a non-empty grain, every key of it
      within the rows' grain or what that grain determines.
    - **A COUNT's padding is 0, not NULL (`_null_rejecting`).** A padded
      COUNT reads 0 (`zero_on_empty`), so `non_null_proofs` claims nothing
      for it. A comparison that 0 fails (`zero_rejections`: `= 1`, `> 0`)
      rejects the padding just as a null-rejecting atom does; `= 0` and
      `>= 0` do not. `_gated_twins` is its only caller.

    With both, `(rows, c, status)` is `gated_covered`, and `_narrow_gated`
    plans the LEFT INNER as it walks. The `coalesce(c, 0)` the outer join
    had made the source zero-fill goes too.

    **`_narrow_late_gated` is deleted.** Seam 38 added it for law
    `spellings[11884]`: the row stream LEFT onto a filtered per-species
    total, with the witnessing INNER walked only after it. That total's
    gate reads `sum(height) by species`, an aggregate by a key of the rows,
    so the walk now narrows the join itself, and also narrows the
    `(city, tree_form)` LEFT beside it, which the late pass never did. Over
    the whole suite the pass then changed no join type outside its own unit
    test (a wrapper logging each change, all 54,656 tests). Ablated: corpus
    0 moved, fuzzer 522/522. Its three unit tests and the trace pin go with
    it. `test_a_split_key_gate_by_the_rows_keys_pairs_inner_with_its_totals`
    (renamed from `..._an_inner_walked_later_witnesses_the_key`) now pins
    the whole plan INNER, which `main` plans with a LEFT.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_a_count_gated_by_a_count_of_its_key_pairs_inner_with_the_rows`
    (the absent-key query, and the same shape gated on `count(order_id)`,
    on both twins), its rows (`..._keeps_the_gated_rows`, non-empty, unlike
    the absent-key query's), and the 11884 plan above. Unit rows in
    `tests/core/processing/test_equated_binders.py`: which comparisons
    reject a COUNT's padding, and an aggregate by the rows' keys against
    one by a key they lack.

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included, both trees measured here): 15 firings to 13. Both split-key
      firings are gone, and no firing is new. Corpus (206 statements, tpc-ds
      aggregates included): 1 moved, `tpc_ds/queries.preql#0` (query 1,
      Snowflake), whose final LEFT onto the per-store average of the
      gated returns goes INNER. Its gate, `total_returns > 1.2 *
      avg(total_returns) by store`, reads a column of the rows and an
      aggregate by `store_id`, and the merge re-applies it.
      Suite capture (`sqlcap`, `PYTHONHASHSEED=0`, distinct SQL per test):
      41 tests narrower, none wider. 40 plan fewer outer joins, and one
      drops a `coalesce`. They are oracle-law and sweep-shape cases (15 of
      spellings, 4 each of sweep, expressions and windows, and the split-key
      gate shapes among them), plus `test_derived_key_domain`, tpc-ds query
      1 and the pins above; every one asserts its rows. The other moves
      (about 1,950, nearly all law tests) keep their join and `coalesce`
      counts. They are capture noise: CTE column order follows which xdist
      worker compiled a shape first. A sampled law run alone renders the
      same SQL on both trees. 27 more tests compile a different number of
      statements per worker.

    Gates, against `7ac8d15`: corpus as above; fuzzer 522/522; suite: the
    same credential-bound failures as `main`, and no test changes outcome
    but the deleted trace pin.

    **What is left of 2.1.** The rule fires 13 times. Its own
    post-multi-node work is the hand-built CTEs in
    `test_value_set_join_upgrade` and the joins seams 38 and 42 classed as
    optimizer-built (`test_where_clause_inputs`, filters law 260615 on both
    models). The planner's debt is:
    - **185880 (summary)**, unchanged: the model would have to declare that
      `tree_summary` holds every `(city, species)` pair `trees` does. A
      modeling fact, not a planner proof.
    - **Filters law 326039 (both models)**, which earlier censuses missed.
      It fires on `main` with the same SQL, and is in the base census here.
      The planner types the final merge's join onto the per-`tree_form`
      count LEFT, and the optimizer's key-set proof narrows it. The WHERE
      (`max(height) by city, tree_form >= count(tree_id) by tree_form`)
      does not reject that count's 0 padding, so this is not the gate
      class. Not yet traced: the next item of 2.1.

46. **Rows joined INNER onto a source pair INNER with it again (landed;
    seam 2, filters law 326039).** Seam 45 left 326039 untraced:
    `select city, species, city ? city = 'B' as v0, min(count(tree_id) by
    city, species, v0) over (partition by city, v0) as v1 where max(height)
    by city, tree_form >= count(tree_id) by tree_form`, on both models.
    Traced, the final merge joins the per-`(city, species)` counts the WHERE
    gated (`S0`) LEFT onto the per-`tree_form` count, and LEFT onto the
    per-`(city, tree_form)` max. The WHERE narrows the second, since a NULL
    max fails `>=`; it passes the count's 0 padding, so the first stays
    LEFT and the key-set proof narrows it. It is not the gate class, and no
    cover held: `S0`'s `tree_form` is nullable, which `_within_stream`
    refuses, and `S0` is filtered, so it is no twin.

    What does hold is how `S0`'s rows were made: grouped, past the WHERE,
    from a merge that joined that same count (one datasource identifier)
    INNER on `tree_form`, null-safely. So every `tree_form` of `S0`, the
    NULL group included, is one a row of the count matched.
    **`_joined_within`** states that as a cover in `_covered_keys`:
    - `sub`'s rows are a merge's through wrappers that only drop or group
      rows (`_merged_rows`: no union, recursion or join between them);
    - that merge joined `sup` INNER on the key, and no join after it pads
      the stream's rows (`_equated_on`), and every provider of the key in
      it is a side those INNER joins equated with `sup`, so the key `sub`
      reads is the matched one;
    - a NULL group pairs only where this join's pair is null-safe too
      (`_nulls_pair`), and no side's key is partial or rollup-padded.

    `_narrow_covered` then plans both joins INNER as it walks; the per-max
    one no longer waits for the WHERE.

    Pinned (red on `main`), in `tests/discovery/test_planned_join_narrowing.py`:
    `test_rows_gated_on_a_count_pair_inner_with_the_count_they_joined` (the
    law's query on both models, every join INNER) and its rows
    (`test_rows_gated_on_a_count_keep_the_rows_the_gate_keeps`). The
    simpler spellings (a bare `count(tree_id)` beside the same WHERE) were
    already INNER on `main`.

    - **What it moves.** Census (`upgrade_census_plugin`, whole suite, tpc
      included): 13 firings to 11. Both 326039 firings are gone, and no
      firing is new. Corpus (206 statements, tpc-ds aggregates included):
      0 moved.
      Suite capture (`sqlcap`, `PYTHONHASHSEED=0`): 17 tests narrower,
      none wider. 13 plan fewer outer joins, 4 drop a `coalesce` (the
      zero-fill an outer COUNT join had made the source add). They are
      oracle-law and sweep-shape cases (spellings 89, 21548 and 356401,
      expressions 361, filters 219659, the 390k sweep, the padded-population
      gate), all asserting rows. 326039 itself is not among them: the
      optimizer had already narrowed its final SQL. The other 560 moves
      `sqldiff` reports keep their join and `coalesce` counts. That is the
      capture's known column-order noise, and a sampled diff (sweep law
      100) is a reordered select list.

    Gates, against `7815702`: corpus as above; fuzzer 522/522; suite:
    the same 25 credential-bound failures as `main`.

    **What is left of 2.1.** The rule fires 11 times, and the planner owes
    one of them: 185880 (summary), where the model would have to declare
    that `tree_summary` holds every `(city, species)` pair `trees` does. A
    modeling fact, not a planner proof. The other 10 are the rule's own
    post-multi-node work: 7 hand-built CTEs in
    `test_value_set_join_upgrade`, and the optimizer-built joins of
    `test_where_clause_inputs` and filters law 260615 on both models
    (seams 38 and 42). The planner half of 2.1 is closed but for the
    grain-pin render (seam 28), a cost call.

47. **A stamped filter collapse goes stale where the optimizer reshapes
    groups (measured; handoff 2.3(b) re-scoped).** The handoff's open half
    of 2.3(b) was to move the collapse (`MAX(CASE ...)` for a filter virtual
    whose keys a grouping CTE's grain holds but whose predicate it does not)
    from the CTE into the plan. Seam 11 found a birth-time stamp disagreed
    with the live answer, and named `CollapseSingleParent` folding the
    per-row CTE into its group as one cause. Seam 12 has since given the
    optimizer a re-decision hook (`CTE.regroup`) for a source-stamped fact,
    which made a retry worth measuring.
    - **Where the collapse is decided.** A census
      (`local_scripts/sql_ab/collapse_census_plugin.py`, whole suite) counts
      2,417 decisions in 443 tests. In 2,096 of them the filter is read from
      a parent's per-row CASE; in 319 it is computed here. The rendered
      MAX, the GROUP BY exclusion, the HAVING placement and the one-row
      formula of an aggregate over it all read that one answer. The planned
      hosts are `gen_filter`'s grouped `FilterNode`, the aggregate's
      input-dedup `GroupNode` (`strategy_builder._build_group`), and the
      aggregate's own group.
    - **Which optimizer rules reshape the hosts.** The census records, per
      CTE, the module that regrouped it or reassigned its grain.
      - 1,570 decisions are in a CTE the optimizer never reshaped.
      - 844, in 389 CTEs of 296 tests, are in a CTE born not grouping that
        `CollapseSingleParent`'s aggregate merge turned into the group: the
        per-row CTE computing the filter, with the aggregate folded into it.
      - 6, in 6 tests, are in a group `MergeIrrelevantGroupBy` re-grained.
    - **A source stamp goes stale there.** The stamp took the rule's grain
      half (keys within the grain, predicate outside it) over the filters a
      CTE renders. It was decided at the CTE's birth, re-decided by
      `regroup`, and unioned by `carry_child_state` and the CTE merge
      (`collapse_stamp_shadow_plugin.py`). It disagrees with the live check
      on 1,121 decisions.
      - 914 claim a collapse at a grain the CTE no longer has. Every one is
        in a CTE `MergeIrrelevantGroupBy` re-grained (913 CTEs, 832 tests),
        608 of them after a `CollapseSingleParent` merge as well. That rule
        sets a parent's grain to its child's with no regroup.
      - 207 miss a filter the live check collapses: 71 after a
        `CollapseSingleParent` merge, 3 after `MergeIrrelevantGroupBy`, and
        133 in a CTE neither reshaped, which reads the filter only after a
        later rewrite adds it.
      - In every one, the live WHERE / elided-CASE half vetoed the
        collapse, so the shadow moved no SQL.
    - **Answering with it changes rows.** With the stamp in place of the
      live grain half (`STAMP_SWAP=1`), 151 tests fail that pass on `main`:
      compositions (82), filters (39) and windows (19) oracle laws, 7 sweep
      shapes, and `test_merge_unrelated_global_axes` (4). The smallest is
      `count(tree_id ? rank_v = 1)` by `ecoregion_id`. Its dedup at
      `(ecoregion_id, tree_id)` is folded into the count and re-grained to
      `ecoregion_id`. There the filter is the count's argument, so a
      collapse decided at the dedup's grain counts each ecoregion as one
      flagged tree. `tests/discovery/test_filter_collapse_final_grain.py`
      pins it (green on `main`, red under the stamp).

    Verdict: a stamp cannot replace the CTE's rule while the planner's
    grouping shape is not final. That is a narrower finding than "the
    planner cannot own the collapse". The groups the optimizer reshapes are
    groups the planner built: an aggregate with the per-row CTE beneath it,
    and an input dedup the aggregate makes irrelevant. 2.3(b) is re-scoped
    to the planner emitting the final grouping shape. The filter would be
    computed inside the aggregate's group, with no dedup group the
    aggregate makes irrelevant, so these two merges never fire on a planned
    collapse host and the planner's decision is the final one. That also
    fits the house rule that optimizer rules are for post-multi-node state
    only. The census sizes it (296 tests for `CollapseSingleParent`'s
    aggregate merge, 832 for `MergeIrrelevantGroupBy`). Whether the planner
    can avoid each of those merges is not measured. Until then the rule
    stays CTE-level (`CTE.filter_collapses_to_grain`, with
    `execute.filter_case_elided` for its CASE half). The only code change
    here is docstrings that named the renderer or a stale `source_map`
    condition as the owner.

    Gates: suite under the census, with the shadow off and on, fails the
    same 25 credential-bound tests as `main`, and 176 with the stamp
    swapped in.

48. **An identity fold is the planner's proof (landed; handoff 2.3(b), first
    measure).** Seam 47's next step was to measure, per firing of each
    merge, whether the planner could have built the merged shape. A census
    of `MergeIrrelevantGroupBy` (`local_scripts/sql_ab/migb_census_plugin.py`,
    whole suite) records each fusion with the planner origins of both CTEs.
    On `main` it fuses 2,307 times in 1,843 tests:
    - **2,283 take the `regroup` branch.** The child is a plain dedup over
      a grouped parent: a set's distinct over a grouped `FilterNode` (666),
      a distinct over a merge another rule made grouping (785 plain, 365
      forced), and smaller stacks of the same kind. No parent in any of them
      computes an aggregate.
    - **24, in 19 tests, take the `identity` branch.** The parent's GROUP BY
      is called an identity and the child's aggregate is fused into it.

    **The identity branch had its own proof, and it was weaker than the
    planner's.** `_identity_group_single_use_aggregate` refused only a UNION
    root (`stacks_duplicate_rows`). The planner's `is_identity_group` asks
    `unique_at_declared_grain`, which also refuses a projection over rows
    finer than the grain it declares. Two row bugs followed from the
    difference, both red on `main`:
    - *A list's repeated element.* `count(tree_id ? rank_v = 1)` by
      `ecoregion_id` reads trees paired with their species' unnested
      `native_ecoregions`. The planner forced a dedup of the pairs
      (`_pairs_repeated_elements`). The rule fused it into the count on the
      pairs' declared grain, so `[1, 1, 2, 3]` counted each tree of the
      species twice in ecoregion 1 (4, not 2;
      `Cover.repeated_element_counts_once` says once).
      `test_filter_collapse_final_grain.py` now pins both lists by rows.
    - *An ungrained source.* An abstract grain has no components, so `set()
      <= target` held and the rule fused the planner's dedup of `lines` at
      `(order_id, line_no)` into `sum(qty)`. An ungrained source is
      identified by every key it binds, so a line on two products summed
      its `qty` twice (13, not 8;
      `test_grainless_source_identity.py::test_an_ungrained_source_line_on_two_products_sums_once`).

    Both now ask one owner, `grain_utility.rows_identity_at`: the root is
    unique at a grain the target covers, the grain is not abstract, and the
    joins are lookups. `is_identity_group` and the rule's identity branch
    call it, and `stacks_duplicate_rows` is deleted. The rule keeps only
    its own half: each input is read by one aggregate.

    - **What it moves.** Identity fusions fall from 24 in 19 tests to 2 in
      1 (`test_unstored_key_derives`, the `scalar` origin: a projection over
      the `grain (species)` dimension, a real identity); fusions overall,
      2,307 to 2,285. Corpus (206 statements, tpc-ds aggregates included):
      0 moved. Suite capture (`sqlcap`): 15 tests gain one CTE, the dedup
      the rule no longer fuses, and no join count changes:
      - 10 unnest-pair shapes: 6 in `test_merge_unrelated_global_axes` and
        4 in `test_summary_cover_laws` (`relation-member*`, the same axis);
      - 4 over ungrained sources: `test_funnel_analysis` (3) and
        `test_union_refresh`;
      - 1 lead, not a bug:
        `test_rollup_grouping_sets_owner::test_a_folded_group_keeps_its_rollup`
        reads a projection over the `per_pair` rowset. The boundary renames
        the group's keys (`active` to `per_pair.a`, through
        `local._per_pair_a`), so `unique_at_declared_grain` cannot see the
        group under it, and the plan keeps the dedup (same rows). Closed by
        seam 55.

      The other moves are capture noise: column order, and
      `test_batch_compile_answers_like_one_at_a_time`'s statement pairing.
    - **What it does not move: the stale stamps.** With the stamp swapped
      in (`STAMP_SWAP=1`, seam 47's shadow, run with the repeated-element
      half alone), 147 tests fail beyond the suite's own failures, against
      151 on `main`. Only
      `test_merge_unrelated_global_axes` (4) leaves the list, and the pin
      no longer fails. All 147 pass with `MergeIrrelevantGroupBy` off, so
      the planned grouping shape answers them, and the stamp goes stale only
      at a `regroup` fusion. They are compositions (82), filters (39) and
      windows (19) oracle laws and 7 sweep shapes. Compositions law 10082
      shows the shape. It is a membership set,
      `tree_form in (tree_form ? count(tree_id) by city < 3)`: the planner
      collapses the filter per `species` (`MAX(CASE ...)`) and takes the
      set's distinct over that. The fusion groups the distinct's rows at
      the filter's value, where the live check no longer collapses, and a
      stamp from the `species` group then collapses at a grain that holds
      none of its keys.

    Verdict: the identity branch is the planner's proof now, and its one
    remaining firing is a real identity. 2.3(b) is down to the `regroup`
    branch over a collapse host: a set's distinct over the per-key
    collapse. Either the planner builds that distinct at its final grain,
    or the fusion refuses a parent whose collapse its child's grain drops.
    The gate is the same as seam 47's: `STAMP_SWAP=1` fails no test that
    `main` passes.

    Gates, against `3718fbd`: corpus as above; fuzzer 522/522; suite: the
    same 17 credential-bound failures as `main` (this container has no GCP
    credentials).

49. **The collapse's grain half is the planner's stamp (landed; handoff
    2.3(b)).** Seam 48 left 147 tests that fail with the stamp swapped in,
    all behind a `regroup` fusion. Most were not the fusion's fault. The
    swap answers with the stamp's grain half but keeps the live WHERE and
    elision half, and that half went stale under predicate pushdown.
    - **Law 10082.** `tree_form in (tree_form ? count(tree_id) by city < 3)`.
      The planner builds the per-`species` group with its own WHERE
      `count < 3`, so the filter's CASE is elided (`filter_case_elided`),
      and the set's distinct is fused into it. Pushdown then moves the WHERE
      into the count's HAVING. The group still joins that count INNER, so
      the predicate still holds on every row. But the elision asked that
      the filter's *content* (`tree_form`, from another parent) come from
      the guaranteeing parent too, and so it stopped holding. The live
      grain half then refused at the fused grain. The stamp collapsed at
      the planned one, and `MAX(CASE ...)` grouped by the filter's own
      value answered one row.
    - **Law 22386.** The predicate is `min(height) by tree_form >
      count(tree_id) by species and max(height) by city, tree_form is not
      null`. Pushdown moves one atom into a parent's HAVING and leaves the
      other in the CTE's WHERE. Neither alone implies the whole predicate.
    - **Law 9743** (filters). `avg(height) by city, species < 3` moves to
      a grandparent's HAVING. A projection joins it INNER and passes `avg`
      through.
    - **Fix.** `filter_case_elided` asks per AND-atom (`_atom_holds`). Either
      the CTE's own condition implies the atom, or, under INNER joins only,
      every column the *atom* reads comes from parents where it holds,
      recursively. The content is not asked for. A guaranteed predicate
      makes the CASE its content, wherever the content is read from.
    - **Swap.** With the first two halves of the fix, `STAMP_SWAP=1` failed
      no test beyond the 17 credential-bound ones `main` fails (147 before;
      140 over the oracle law files alone, 16 after the content half).
      That met seam 47's gate.
    - **What the swap did not catch: the fusion is a reshape too.**
      `MergeIrrelevantGroupBy` unions the parent's stamp into a grain that
      can drop the filter's keys. A shadow over the landed stamp found 17
      decisions in 17 tests where the stamp still collapsed and a check on
      the final grain would not. 9 were the grandparent guarantee above.
      In law 9743, without the recursive half, the membership set rendered
      as one `MAX(CASE ...)` over every row. Its rows passed only because
      the data has one passing value. The other 8 (filters laws 13488,
      44631, 49997, 57937, both models) are a real collapse,
      `tree_form ? tree_form = 'linden'` by `species`, fused at the grain
      `(fc, v0)`. A later merge happened to regroup them before render. So
      the fusion now refuses a parent whose collapse the child's grain
      drops (`_drops_planned_collapse`, seam 48's second route). The
      planned per-`species` collapse stays under the distinct.
    - **What landed.**
      - `CTE.collapsed_filters` holds the filters a grouping CTE renders
        whose keys its grain holds and whose predicate reads outside it
        (`collapses_at`). It is decided when the CTE is built, on the grain
        the plan gave it, and re-decided by `CTE.regroup`, so
        `CollapseSingleParent`'s aggregate merge re-stamps. It is unioned
        by `carry_child_state` and by the merge of two copies of one CTE.
      - `filter_collapses_to_grain` reads the stamp and keeps only the
        WHERE and elision half. That half stays CTE-level because pushdown
        moves conditions after planning. The grain half's live check is
        deleted.
      - `collapse_stamp_shadow_plugin.py` now shadows the stamp against a
        grain check on the final shape and records both full answers. Over
        the whole suite it records 1,105 disagreements in 1,003 tests, and
        in every one both answers are False. The stamp changes no collapse
        the old rule would have made.
    - **What it moves.**
      - Corpus (206 statements): 0.
      - Suite capture (`sqlcap`): statements in 57 files move. No join
        count changes. 359 plans lose a CTE: once the CASE is elided, a
        merge the collapse used to block can fire. 6 gain one, the
        refusal's three laws on both models. 2,504 keep their CTE count
        and render bare content where the CASE had been left behind.
      - The few that grew by length are column order or ON-operand order
        (spellings law 30670, a row test) and `test_cli_consistency`'s
        known capture noise.
      - The oracle laws check the rows and hold most of the moved
        statements.
    - **Pin.** `test_filter_guarantee_after_pushdown.py` covers laws 10082,
      22386 and 9743 with `MergeIrrelevantGroupBy` off, so the planned
      distinct stays over the per-`species` group. It asserts no
      `MAX(CASE` and the oracle's rows. All three are red on `main`, where
      each collapses once pushdown has run.

    Verdict: 2.3(b) is closed. The planner owns the collapse's grain half,
    and the one optimizer fusion that could re-grain a planned collapse
    refuses to. The CTE owns the WHERE and elision half, as it owns the
    join-key COALESCE (seam 13), because pushdown changes it after
    planning.

    Gates, against `e2fe39e`: corpus and capture as above; fuzzer 522/522;
    suite: the same 17 credential-bound failures as `main`, whose run also
    failed the timing test `test_copy_perf`.

50. **A pinned value proves none of its anchors (landed; handoff 2.1, the
    grain-pin item).** Seam 28 called the semantics settled ("a pinned value
    has no value off its anchors' rows") and left the render, a bare
    `(expr)`, as the open half. A census of every `GRAIN_PIN` render over
    `tests/engine` and `tests/discovery` found 222 pin/anchor pairs, 39 of
    them on a CTE where the anchor can be padding. Guarding those
    (`CASE WHEN anchor IS NOT NULL THEN expr END`) broke row pins that state
    the opposite:
    - `test_two_fact_derivations`: `amt_label` is pinned on `ticket_id`,
      the other fact's identity. Order 100 has no ticket, and its label is
      still `'small'`: the label's own reads exist. A guard makes it NULL.
    - `test_forked_with_status`: the user-3 extension row shows
      `order_status = 'LATER'`, its ELSE.
    - The `grain_pin` module docstring: "evaluated on the select's row the
      fallback fires".

    So the render was right and the planner over-claimed. On `main` the
    two-fact select shows three rows with `amt_label = 'small'`, and
    `where amt_label = 'small'` returns none. `where amt_label is not null`
    keeps one of five. Decided with the owner: the ELSE is row-level; the
    planner may use the pin only for what its expression proves. Three
    readers claimed more:
    - **`concepts_implied_non_null`** descended into every `GRAIN_PIN`
      argument, the anchors included (`NULL_STRICT_FUNCTIONS`). It now reads
      the expression only (`_strict_arguments`). `lineage_proofs` and the
      WHERE harvest no longer force an anchor's side.
    - **`keyspace.null_rejected`** counted a pinned value as absent on a
      region missing an anchor, so a null-rejecting WHERE emptied it
      (`emptied_by`). This was the two-fact INNER join. A pinned value is
      left out: it is evaluated on every select row.
    - **`extent_ownership.null_on_padding`** read the same strictness to
      let a pin read a region's rows (`solid_groups`). That answer is right,
      and dropping the strictness had pushed the pin below the customer
      LEFT JOIN (customer 4 lost its ELSE). It now says so directly: a pin
      reads a region its anchors are padded on, as they do.

    Doing so exposed one more defect, present on `main`:
    `record_twin_reuse` marked an aggregate as reading a same-grain twin
    built before it, whether or not the twin is upstream. In the forked
    model under `where order_status = 'LATER' or order_status is null`, the
    condition phase's copy of `min(amount) by user_id` was marked as reusing
    the select phase's copy. It never joins that copy, so it dropped its own
    inputs, and `min(amount)` rendered as `amount` (`"amount" = "amount"`,
    every row FIRST). The twin must now be an ancestor.

    - **What it moves.** Corpus (206 statements, tpc-ds aggregates
      included): 0.
    - **Residual (on `main` too).** A pin over an aggregate, filtered, on a
      region its anchors are absent on: the forked user-3 row under
      `where order_status is not null`. `region_domains` keeps the padded
      plan ("no host filters its rows by order_status"), which never builds
      the region's rows. Letting the WHERE restate at the join-back
      (a pin is evaluated there) placed the atom on the aggregate's input
      rows, and `min(amount) by user_id` changed. The atom needs to sit
      above the aggregate.
    - **Pin.** `test_grain_pin_filter_agrees.py`: each two-fact filter keeps
      exactly the rows the unfiltered select shows, and the condition twin
      computes its own aggregate. 5 of 6 are red on `main`.

51. **A WHERE over an aggregate-derived value keeps its rows (landed; handoff
    2.1, the grain-pin item's residual).** Measured on the plain three-column
    model (`order_status <- case when amount = min(amount) by user_id ...`),
    `select user_id, order_status where order_status = 'LATER'` returned
    `(1, 'FIRST')` and `(1, 'LATER')`; `= 'FIRST'` returned all three rows.
    0.3.200 is right, every release from 0.3.400 on is wrong. The atom was
    hosted UPSTREAM_MOST at the select phase's `min(amount) by user_id`
    (reading its condition twin's value, so the aggregate itself was right),
    but the group computing `order_status` for the output read the root rows
    beside it, which the host never filtered.
    - **`_hosts_reading_unfiltered_rows`** already re-hosted an aggregate or
      a window below a GROUP BY host that reads rows the host never
      filtered. A scalar group re-deriving the atom's own input is the same
      shape (`_derives_atom_input`): it now hosts the atom too.
    - **Seam 50's residual.** A pinned value restates where a region
      domain's rows join back (`_filters_region_domain`): it is evaluated on
      every select row. Doing so alone elected the select-phase `min(amount)
      by user_id` as a domain grouping host, applying the atom to that
      aggregate's input (it read no twin: its parent carried none). An
      aggregate the atom's own value reads is decided before the atom, so it
      is never such a host (`_lineage_closure`); the atom lands at FINAL.
    - **Kept padded.** A pinned value past a span with a value-NULL member
      (`~?bucket`) keeps the padded plan: the join back pairs the padding
      null-safely with that member's values
      (`test_padded_null_pairing::test_where_over_the_value_null_group_aggregate_keeps_padding_apart`).
    - **What it moves.** Corpus (206 statements, tpc-ds aggregates
      included): 0. Suite (every statement every test compiles, against a
      second capture of each tree to drop run-to-run noise): 3 tests, all
      passing. The grain-pin twin keeps user 3, and both
      `test_derived_key_domain` materialization-invariance gates over
      `activity` move their atom to FINAL; the carried-scalar one is smaller
      (6 CTEs and 4 joins to 5 and 2).
    - **Open (on `main` too).** Unpinned, `order_status` is absent on the
      user-3 extension row (NULL unfiltered), but `where ... is null` plans
      the CASE over the padding and its ELSE fires. Strict xfail.
    - **Pin.** `test_where_over_aggregate_derived_value.py`: each filter keeps
      exactly the unfiltered select's rows it holds on, plain and `~` models
      (19 of 29 red on `main`); `test_grain_pin_filter_agrees`' condition
      twin now keeps user 3, as the unfiltered select shows it.

52. **A row value beside an aggregate is absent on the extension row (landed;
    handoff 2.1, seam 51's open shape).** Unpinned, `order_status <- case
    when amount = min(amount) by user_id ...` is NULL on the forked model's
    user-3 extension row: the unfiltered plan computes it on the order rows
    and LEFT joins it to the users. `where order_status is null` returned
    nothing and `= 'LATER' or ... is null` returned `(3, 'LATER')`.
    `_filters_region_domain` accepted a derived value at the join back only
    when it read no aggregate (`reads_rows_only`), so the region kept its
    padded plan and the CASE ran on the padding, where its ELSE fires.
    - **The rule.** A row-stream value reading a row value the region lacks
      (`amount`, which user 3 has none of) has a row only where that row
      exists. It is computed on the solid rows (`solid_groups`) and is NULL
      on the extension row whatever else it reads, so it is restated at the
      join back (`_reads_absent_rows`). That subsumes `reads_rows_only` at
      this site, which is dropped from it. Outside it the helper keeps its
      other reader (`projection`).
    - **A pin's anchors are not its reads.** `coalesce(max(target) by
      bucket, 0)` pinned on `customer_id` reads the absent `customer_id`
      only as an anchor. Counting it restated the pin past a value-NULL
      member, which the pin rule keeps padded on purpose
      (`test_padded_null_pairing`).
    - **What it moves.** Over a filter-against-unfiltered probe (5 derived
      values, each a row value beside an aggregate: CASE over `min(...)
      by`, `sum(...) by`, `max(...) by` of a second table, and COALESCE over
      a COUNT; 3 select shapes; 4 tests each), 30 of 112 queries were wrong
      on `main` and none are now. Corpus (204 statements): 0. Suite (`sqlcap`,
      every statement every test compiles): no plan moved outside the pin
      file. The xdist capture listed 1,047 moved tests, and re-captured in
      one process on each tree every one was noise: worker-shared state,
      worktree paths, server ports, random temp names and unseeded assertion
      data.
    - **Left open.** A CASE over a window (`rank_flag`) errors on `main` and
      here (handoff 2.1).
    - **Pin.** `test_where_over_aggregate_derived_value.py`: the former
      strict xfail, plus each of the 5 values under 3 select shapes. 31 of
      59 fail on `main`.

53. **A WHERE gate beside a row filter reads every row; the select
    recomputes (landed).** A flat WHERE tests a cross-row value over every
    row, and the select shows it over the rows kept
    (`docs/staged_where_design.md`, `test_where_select_dual_scope`). Two
    shapes broke it on main, each when a row filter sat beside the gate:
    - **A total with no grain shared its address.** `select order_count where
      order_count = 3 and amount > 55` showed 3 (every row), where `where
      amount > 55` alone shows 2. `where_scope_normalization` minted the
      WHERE-scope twin for every cross-row value but a single-row one
      (`count(order_id)` with no keys, `sum(z) by *`), whose gate was left to a
      shared address. The twin is now minted for those too;
      `_where_scopes_coincide` still keeps one address where the gate keeps or
      drops every row. The inline spelling (`where sum(z) by * > 5`) already
      had both scopes, so the named spelling only converges on it. Two pins
      recorded the old answer (`test_single_row_global_aggregate_stays_shared`,
      the region suite's `bal > avg_bal`) and now hold the recomputed value.
    - **A WHERE-scope rank was ranked over the filtered rows.** `select
      order_id, amt_rank where amt_rank = 1 and amount < 70` returned order
      101 (rank 2 over every row). The twin is planned on its own condition-
      phase window, but its atom is hosted on the select's window, and a
      window skips a condition-phase window parent (`read_row_parents`), so
      the twin was computed inline over rows `amount < 70` had thinned. The
      parent is now kept when the atom reads its value and an atom outside
      its lineage, reading none of the twin's values, thins the window's
      rows (`_thinned_past`; the gate itself is tested after the window, so
      `where nxt is not null or cat = 'B'` still computes the lead inline).
      Untouched: `where amt_rank = 2` showing the recomputed rank 1, which is
      the semantics.
    - **What it moves.** A filter-against-reference probe (4 per-row gates by
      3 row filters, and the no-key totals; 100 queries) was 21 wrong on main
      and 0 now. Corpus (204 statements): 0. Fuzzer 522/522. Suite (`sqlcap`,
      moved tests re-captured in one process): 6 plans move, rows unchanged,
      each a gate beside a row filter that now gets its second scope. Two are
      `max(date) by *` beside `id > 2` (`test_global_aggregate_inclusion` and
      its parity case, 6 to 8 CTEs), two the navigation gates beside `amt > 5`
      in `test_where_select_dual_scope`, whose lead was computed after the
      filter, and the two re-pinned tests above.
    - **Pin.** `tests/test_where_gate_beside_row_filter.py` checks each
      shape against reference SQL; 17 of 28 fail on main.

54. **A CASE over a window keeps what it shows (landed; handoff 2.1's last
    open lead).** With `amt_rank <- rank amount by amount desc` and
    `rank_flag <- case when amt_rank = 1 ... else 'rest' end`, three shapes
    broke on `main`; a filter-against-unfiltered probe (4 window values by 5
    select shapes, the `~` model's solid rows against the model without `~`)
    was 4 errors and 5 wrong answers of 40, and is 40 of 40 now.
    - **The decision the handoff asked for.** `rank_flag` is a NULL-absorbing
      CASE, so it is pinned on the select's anchors (`docs/grain_pin.md`):
      user 3's extension row shows its ELSE `'rest'`, and a WHERE tests that
      value there. That is what the unfiltered plan already said.
    - **A row key the WHERE's merge hides.** `select product_id, user_id,
      rank_flag where rank_flag = 'rest'` raised `Invalid input concepts to
      node! ['local.order_id']`, with or without `~`. The window groups its
      rows at the grain it reads (`_window_rows_at_grain`), which keeps
      `order_id`, and the condition merge under it hides that key. The group
      now shows the keys it reads (`_show_hidden`), as the aggregate's dedup
      already shows a hidden constant.
    - **A sibling re-derived the WHERE-scope window.** In the forked model
      `select user_id, state, rank_flag where rank_flag = 'rest'` rendered a
      QUALIFY ranking an ungrouped column (DuckDB binder error). FINAL's
      passthrough fold (`_fold_passthrough_parents`) dropped the condition
      branch because the `rank_flag` group could "render" its twin CASE from
      `amount`, re-computing the twin's window inline over its own grouped,
      padded rows. `_crosses_unsourced_aggregate`, renamed
      `_crosses_unsourced_barrier`, refuses a window as it refuses an
      aggregate: neither is a row-wise function of the columns under it.
    - **The select's window saw the unfiltered rows.** Over a region domain
      the atom was placed at FINAL only (`FINAL_SPAN_DOMAIN`), so the
      select-scope `amt_rank` ranked every row and `(2, 'NY')` showed
      `'rest'`, where the model without `~` shows the recomputed `'top'`.
      The region branch now also hosts the atom on the select-phase windows
      among its candidates (`_window_hosts`), as a pre-window input filter,
      and FINAL still tests the region's rows.
    - **A lead or lag the WHERE reads now splits like every other window.**
      `_where_is_navigation_atomic` (since #599, 2026-07) kept one shared
      address for a lead/lag gated only on itself, on the ground that
      recomputing it over the rows its own value kept is "never coherent".
      That broke the rule every other cross-row value follows: the WHERE
      drops rows before a window or aggregate reads them, and HAVING tests
      the value shown. It was also inconsistent with itself: beside a row
      filter (seam 53) the same gate split. The shortcut is deleted, so
      `select order_id, lag_amt where lag_amt is not null` shows `(101,
      NULL), (102, 60)` (101's neighbour 100 was dropped), and `having
      lag_amt is not null` shows `(101, 50), (102, 60)`. A value over the
      lag (`lag_amt + 1`) follows: on `main` it already recomputed, by
      accident of placement, while the bare lag did not.
      `test_v4_window_basic_merge`'s two plan-shape pins filtered a lead
      ratio post-window and now spell it `having`; a WHERE case pins the
      recomputed rows.
    - **What it moves.** Corpus (206 statements, tpc-ds aggregates included):
      1, q70, rows unchanged. The fold used to drop the window branch into
      its aggregate sibling, re-deriving `rank_within_parent` there over the
      same rows; the sibling now folds into the window branch instead (7
      CTEs and 3 joins either way, 109 characters longer; `zquery70.log`
      rebaselined, rows match the TPC-DS reference). Fuzzer 522/522. Suite:
      55,222 passed, nothing else moved.
    - **Pin.** `tests/engine/test_where_over_window_derived_value.py`; 15 of
      46 fail on `main`.

55. **Seam 1 re-measured; the election loses a dead tie-break, and a rowset
    boundary's handles cover its body's grain (landed; seam 1's first
    measured slice, and seam 48's lead).**
    - **The census (`domain_kind_plugin`, `election_census_plugin`, the whole
      suite, laws included, 55,290 tests).** 2,175 extent elections in 1,183
      tests rank an owner for some span. Region domains: 2,206 OWN, 153
      PADDED, 76 BOUNDARY, 62 ROW_STREAM, 20 RELATION.
    - **The ranking elections are almost all completions.** 1,932 of the
      2,175 (997 tests) rank only completions: spans of an extension region
      kept only by a completion (`has_own_rows` false: a partial source
      beside the one holding all its rows; 1,423 elections, 769 tests) or of
      the base region (1,113 elections, 550 tests). 243 (188 tests) rank a
      span of a region with rows of its own whose domain has no bucket
      (ROW_STREAM, BOUNDARY, RELATION, PADDED). A completion has no rows of
      its own for a leaf to hold, and its padding is load-bearing: leaving
      completions out of the election, or out of `output_demanded_spans`,
      fails
      `test_derived_key_domain::test_completion_keeps_its_padding_beside_a_domain_on_its_span`
      (it is byte-identical over the 606 dimension-chain laws, so a law
      sample would have passed it). Seam 1's premise ("each region names its
      own leaf, then the election goes") covers 11% of the ranking
      elections. The rest need a completion to name where the complete
      source's rows join it, which is a new design question, not a harvest.
    - **Which rank terms decide an owner.** Each term switched off alone,
      shadowed on every election: most downstream moves 980 elections, the
      statement's own row stream over a WHERE scan 140, members held 147
      (mostly `test_unnest_filter_laws`), and the count of spans
      exposed none. Members held moves plans (those unnest laws gain a CTE
      and a join without it), and the row stream term moves rows
      (`test_region_rows_below_an_aggregate_not_grouped_by_its_key`, a
      statement-wide gate), so both stay. The exposed-span count is deleted;
      the suite capture below holds every plan with it gone.
    - **The joint rule stays, and the first census undercounted.** A group
      exposing every elected span takes them all. Ablated by SQL capture
      over the tests the first census called ranking, it was byte-identical;
      over the whole suite it grows 7 plans of
      `join_matrix/test_outer_padding_null_not_a_value` by a CTE and a join.
      Those elections looked domain-only: their domain's spans also pad
      where a region without a domain needs them (`padded_elsewhere`), so
      they are ranked too, and the domain then overwrites the ranked owner
      in `owner_by_span` while the owner's ancestors keep their permission
      to pad. `election_census_plugin` counts such a span as ranked and judges
      an ablation on `permitted` as well; the counts above are its.
    - **A rowset boundary's handles cover its body's grain (seam 48's
      lead).** `unique_at_declared_grain` refused a projection over a
      boundary because the boundary declares its grain in handles
      (`per_pair.a`) and its body is unique in the contents' spellings
      (`local._per_pair_a`, an alias of `local.active`). A handle in the
      declaration now covers its content's spellings (`all_spellings`), so
      `test_a_folded_group_keeps_its_rollup` drops the identity regroup
      (3 GROUP BYs to 2, same rows; red on `main`).
    - **What it moves.** Corpus (204 statements): 0. Fuzzer 540/540.
      Suite: 55,290 passed; the 17 failures are the credential-bound
      BigQuery, Snowflake and GCS tests `main` fails. Suite SQL capture: one
      plan moves, the pin. The capture's other size-changing moves (8 law
      plans) are byte-identical run alone on both sides, and `main` moves
      2 of them against itself: run-context noise.
      `test_deadline_without_sigalrm_ends_a_plan_that_loops` hung once under
      `-n 4` with three plugins loaded and passes alone in a second; it is
      deselected in the second capture.

56. **A base-region completion needs no extent owner (landed; seam 1's second
    measured slice).**
    - **The rule.** A span only a base-region completion pads
      (`Keyspace.base_only_completes`: `returns` beside `lines`, kept by no
      extension region) leaves the election. A row its padding keeps is a
      row of the complete source, which every branch holds, so each branch
      pads it and nothing is manufactured twice. A span that is also an
      extension region's (`order_id` keeping the unordered customer out, and
      completed by `returns`) stays elected through `padded_elsewhere`.
    - **What it retires.** Over the seam 55 census (whole suite, 2,175
      ranking elections in 1,183 tests): 509 elections in 234 tests no longer
      rank at all, and 1,113 lose a span. 1,666 ranking elections remain.
    - **The span still counts as a member held.** Taking it out of the
      demanded spans instead (so no group exposes it) breaks
      `test_completion_keeps_its_padding_beside_a_domain_on_its_span`: the
      group holding both `order_id` and `item_id` loses the members-held
      term to one holding `order_id` alone, which then owns the domain's
      padded-elsewhere span, and `lines LEFT JOIN returns` turns INNER (bob's
      return is lost). The exclusion is on the elected set, not the exposed
      one.
    - **A region kept only by a completion still needs its owner.** Taking
      those spans out too (the other 89% half of seam 55's completions) is
      row-correct over the suite but grows 41 plans in 38 tests by a CTE and a join
      (rule-soundness laws, dimension-chain laws, `test_merged_unnest_lookup_no_padding`):
      the owner keeps the other branches' joins on solid keys and reunites
      once. Taking out the base-region half alone moves none of those 42
      tests.
    - **Where the count, not the graph, picks the owner.** The 2,175
      elections rank 2,899 spans. For most, one exposing group reads every
      other, so "most downstream" is a fact of the graph. For 647 two or three
      incomparable groups both feed FINAL (an aggregate beside an unnest, the
      row stream beside its WHERE scan, an aggregate beside a ROOT it does
      not read), and the ancestor count decides over a hundred of them that the
      row-stream and members terms alone would not.
      `election_census_plugin` now records these spans
      (`without_a_downstream_exposer`).
    - **What it moves.** Corpus: not run separately; the suite capture holds it.
      Suite SQL capture (55,584 statements): no plan changes size; the 537
      moved keys are GROUP BY and column order in the oracle and sweep laws
      (byte-identical run alone on both sides, as sampled), temp names, ports
      and the known-noisy `test_cli_consistency`. Suite: 55,319 passed; the
      17 failures are the credential-bound BigQuery, Snowflake and GCS tests
      `main` fails. Fuzzer 540/540.

57. **A lookup never owns a completion-kept span; the owner rank is
    structural (landed; seam 1's third measured slice).**
    - **Most downstream is the exposers' own order.** The rank's first term
      counted a group's whole ancestry, so between two exposers neither reads
      (seam 56's 647 spans, 554 now) the larger subtree won. It now counts
      the other exposers a group reads. Over the 957 tests that rank an
      election (suite census), no plan moves, so the ancestor count decided
      no plan the exposer order does not.
    - **The id was quietly load-bearing.** On a tie the election took the
      larger id. Reversing it moved 10 plans (8 larger:
      `join_matrix/test_outer_padding_null_not_a_value`,
      `test_grainless_source_identity`, 4 dimension-chain laws). Each was a
      region domain (`grp:...:extent:...`) against the row-stream ROOT
      beside it, and `:extent:` sorts after `∅`. A domain holds the region's
      own rows, so it now outranks the row stream (`bool(extent_spans)`), and
      reversing the id moves no plan: it only makes the order total.
    - **A lookup does not own a completion-kept span.** A region kept only by
      a completion (`Keyspace.completion_kept_spans`: `notes ~cust_id` beside
      `customers`) has no rows of its own: every one is a row of the complete
      source. Elected owner of one, a ROOT group only FINAL reads (a lookup:
      `note` by `cust_id`) completed its partial source against the complete
      one (`customers LEFT JOIN notes`) before FINAL joined it, where FINAL
      can left-join the bare `notes` onto rows that already hold every
      customer. Such a group no longer counts as exposing the span
      (`_without_completion_lookups`); a span only lookups expose has no
      owner and is padded nowhere (`ExtentOwnership.unpadded`, in `spans`, so
      every group is extent-free for it). `test_completion_lookup_owner` pins
      the plan (red on `main`); the rule-soundness laws hold the rows.
    - **What did not work, measured.** Over the 957 election tests:
      completion-kept spans unelected (padded everywhere) grows 41 plans
      (seam 56); suppressed everywhere fails 6 row laws (`trees LEFT JOIN`
      the unnest turns INNER, the native-range build loses its complete
      source); suppressed only in ROOT groups no row-stream group reads, and
      permitted everywhere else, is row-correct but grows 2 dimension-chain
      laws by FULL joins: two sibling aggregates both pad `model_code` and
      FINAL reunites them null-safely, the duplicate manufacture the owner
      exists to prevent. Excluding lookups for every span, not only the
      completion-kept ones, fails 7 tests, among them
      `test_completion_keeps_its_padding_beside_a_domain_on_its_span`: a
      region with rows of its own needs its lookup to pad.
    - **What it retires.** 50 ranking elections in 28 tests stop ranking
      (1,666 to 1,616); the rest still rank, 1,373 of them a completion-kept
      span. Each term switched off alone over the final code: exposer order
      moves 1,306 elections, members held 214, the row stream 4.
    - **What it moves.** Suite SQL capture (55,650 statements): 255 moved
      keys under `-n 4`; re-captured single-process, 19 move. 12 are
      rule-soundness plans of `where (returned = true) or (sum(amount) by
      cust_id > 4) select note`, each smaller (8 to 6 CTEs, 4 to 3 joins);
      one is `test_ungated_pushdown_cycles`, whose fixture now reads the
      height through a scalar (read as a bare lookup, `heights` is
      left-joined and the FULL join the cycle needs is gone); the rest are
      temp names and the known-noisy tests. Suite: 55,378 passed; the 17
      failures are the credential-bound BigQuery, Snowflake and GCS tests
      `main` fails. Fuzzer 540/540.

58. **The extent owner election is a partial order (landed; seam 1's fourth
    measured slice).**
    - **No step counts.** Seam 57's rank was a tuple of two counts and three
      flags. "Most downstream" counted the other exposers a group reads, and
      "members held" counted the spans a group holds as members. Both are
      now inclusions (`_ExposerOrder`, `ELECTION_STEPS`): a group is below
      another when the exposers it reads are a strict subset of the other's,
      and holds less when its member spans are a strict subset. Each step
      keeps the candidates it cannot tell apart. Over the 932 election tests
      (seam 57's census, re-taken on `main`) one election moves
      (`test_gcat::test_case_key`, two sibling BASIC groups reading
      incomparable exposer sets) and its SQL does not.
    - **The count was not the fact.** A members step reduced to a flag fails
      `test_completion_keeps_its_padding_beside_a_domain_on_its_span` (the
      group holding `order_id` and `item_id` must beat the domain holding
      `order_id` alone): inclusion is the fact. The downstream step dropped
      to "a candidate no other reads" fails it too (the derived group reading
      the row stream must beat the domain beside it, though neither reads
      the other): inclusion of what each reads is the fact.
    - **A group reading a region domain outranks one that does not.** Seam
      57's domain step preferred the domain itself over the row stream beside
      it. With the counts gone the id decided one plan again
      (`test_dimension_chain_select_matches_raw_rows[532]`: two aggregates by
      `tail_num`, the per-flight sum and `max(seats)`, read incomparable
      exposers; the larger id was the sum). The step now prefers a group that
      is or reads a domain (`domain_side`), and the id moves no plan
      (reversed: 21 elections, 0 plans). 532 shrinks (1,994 to 1,838 chars):
      the sum pairs on solid keys and FINAL left-joins it onto the domain
      reader, where both branches padded and FINAL reunited them null-safely.
    - **That was a row bug.** The law's draws give every tail a flight and
      every model an aircraft, so no extension row reaches it. With an
      aircraft-less model and a flightless tail, `main` sums the padding's
      seats under a NULL flight when `max(seats)` is selected beside the sum
      (`('N2', 2, 2)`, `(None, 5, 5)`), and NULL when it is not.
      `test_extent_owner_partial_order` pins the rows (red on `main`, 4 of
      5).
    - **What it leaves (a lead).** The same sweep (the law's first 300 draws
      with both extension rows added, two selects each, 600 queries) moves
      one other answer, seed 29 with `airport_name`: `main` sums the
      padding's seats (5, 7), and the branch pairs the two extension rows'
      NULL flights null-safely and sums both (12). Both are wrong; the
      select without `max(seats)` returns NULL on both trees. The per-flight
      group (`group(seats) by id`) is extent-free for both spans but reads the
      ROOT group's re-source, built under the ROOT's scope, which may pad;
      the sum's join on `id` then pairs the NULL flights null-safely.
      `test_a_sum_by_airport_sums_no_padding` is a strict xfail holding the
      right rows.
    - **What is left of the election.** 1,622 ranking elections in 931
      tests: the downstream step moves 1,311 when dropped, members 214, the
      row stream 4, the domain step 1, the joint rule 9 plans (all larger
      without it). The 243 elections over bucketless region domains
      (ROW_STREAM, BOUNDARY, RELATION, PADDED) are the half the order cannot
      retire: 208 rank a span of a region with rows of its own (PADDED 86,
      BOUNDARY 61, ROW_STREAM 44, RELATION 14), 28 of them a ROW_STREAM
      region with one exposer, its row stream.
    - **What it moves.** Suite SQL capture (55,650 statements): 455 moved
      keys under `-n 4`; re-captured single-process on both sides, 33 move,
      and one is a plan: the 532 pin, smaller. The rest keep their size
      (temp names and paths in the fixed-value lifecycle laws and
      `test_unbuilt_sources`) or are the known-noisy tests. The one LARGER
      key under `-n 4` (`test_oracle_sweep_laws[231-summary]`) does not move
      single-process. Suite: 55,383 passed; the 17 failures are the
      credential-bound BigQuery, Snowflake and GCS tests `main` fails.
      Fuzzer 540/540.

59. **A per-flight value is NULL on an extension row (landed; seam 1's
    fifth measured slice, and seam 58's lead).**
    - **A group none of whose values exists on a region pads none of it.**
      Seam 58's lead (seed 29, both extension rows added) was the per-flight
      group `group(seats) by id`: extent-free for both spans, it read the
      ROOT group's slice (`_parent_nodes_for`), re-sourced under the ROOT's
      scope, and the ROOT feeds the owner, so it pads. The group made one
      NULL-flight group of both rows' seats (12), and the sum paired it back
      null-safely. The sweep seam 58 asked for (the law's draws with a model
      no aircraft flies and a tail that never flew, against an oracle of the
      flights) found the same defect without any owner: 62 of 600 draws sum
      padding. Where no group holds the span (`model_code` reached only
      through a join) every branch pads its own copy, and the per-flight
      group grouped it the same way (`select model_name, sum(group(seats) by
      id)`: 26 where the flights sum 19, and 7 for the unflown model).
    - **The rule.** A `group ... by` whose values are all undefined on a live
      region (`absent_spans`) is extent-free for that region's spans whatever
      the election says. Where the ROOT parent it reads emits one of the
      group's `by` keys NULL by padding (`_pads_keys`), its slice is planned
      under the parent's scope less those spans (`_slice_scope`), even when
      the slice prunes nothing; otherwise the slice is weighed and sourced as
      before. `test_a_sum_by_airport_sums_no_padding` passes (it was a
      strict xfail).
    - **What did not work.** Slicing under the reader's whole extent-free
      scope (every span it may not extend, not only the absent ones) fails 2
      `join_matrix/test_shared_attribute_aggregate_matrix` row cases and
      moves `test_gcat::test_case_key`: an aggregate beside the owner reads
      the padding as absence its merge sheds, and a solid slice loses rows
      it needs. It also produced two same-shape slices that
      `QueryDatasource.__add__` keyed by identifier and left unjoined
      (dimension-chain law 217, a binder error); the narrow scope does not
      reach that fold. Making aggregates solid too fails 87 more draws, each
      an extension row lost: an aggregate's row on the region (a count of 0)
      is the region's own. Slicing whenever an absent span is not already
      extent-free, without asking whether the parent pads it, re-sourced the
      chain a second time in 23 of the select law's draws (up to 500
      characters, one more CTE and two more joins each): the narrower scope
      picks another aircraft source than the parent's, so the two scans are
      not shared, and the rows are the same. Comparing the slice built under
      both scopes instead does not see the padding: the parent's own plan
      is not the slice's under its scope.
    - **The law.** `test_an_aircraftless_model_adds_no_flight_values` adds
      the unflown model to every one of the 600 draws: it binds every
      aircraft source's `model_code` `~` (true of them once the model is
      added) and declares the model table complete, so the model is a member
      of the domain. Draws with complete aircraft bindings are the plain
      law's. It asserts what holds whichever extension rows a select shows:
      every flight group keeps its count and per-flight sum, no key shows
      twice unless a NULL in it separates a value NULL from padding, and any
      other row is an extension row (count 0, sum NULL). `main` fails 66 of
      the 600; the branch 10, all among `main`'s, strict xfails (below).
      `test_a_per_flight_value_is_null_on_an_unflown_model` pins the
      smallest shape (red on `main`).
    - **What it leaves (leads).**
      - *A property span with no region.* With the unflown tail added
        (`flight.tail_num ~` on a unique property of `aircraft_id`), 51 of
        600 draws still sum padding, every one through the tail. The keyspace
        has no region for it (`tail_num` is no entity, and the regions are
        keyed by entities), so nothing is in play, yet `_partial_domain_join`
        joins `aircraft FULL flight` because `tail_num` is among the merge's
        `demanded_domains` and neither side's grain is the key (the aircraft
        is at `aircraft_id`). Either the keyspace models a unique property's
        span, or join typing reads the keyspace; the second makes the tail
        no row of the statement.
      - *A twice-padded unflown model.* Beside `max(seats)` with a NULL in
        the key, the unflown model shows twice: its extension row (`mx` 7)
        and a padded row with no `mx` (seeds 220, 318, 387, 393, 510, 526;
        `main` too). Seeds 31, 240, 370 and 459 drop flight groups instead
        (in 240, the flights with no model); not yet traced.
      - *Which extension rows show.* Draws disagree on whether the unflown
        model's row shows beside a flight attribute: seed 78 shows it under
        `select model_name, count(id)` and drops it from `select
        carrier_name, model_name, count(id)`; seeds 24 and 143 show it in
        both. Both trees agree. The law does not assert presence; the
        oracle needs a rule for it first.
      - *A model table with no complete binding.* Keep the draws' own
        bindings and add the unflown model: when the model table binds
        `model_code` `~` too, no source declares the domain, the keyspace
        has no region, and the ROOT joins the two partial bindings `FULL`
        (`_partial_domain_join`): the per-flight group pads again (seed 28,
        `select model_maker, sum(group(seats) by id)`: 7 for the unflown
        model). 58 of 600 draws (`main` 75, none new). The same mechanism as
        the tail above: padding no region accounts for.
    - **What it moves.** Suite: 56,019 passed; the 17 failures are `main`'s
      (credential-bound). Fuzzer 540/540. SQL capture: 1,640 keys move under
      `-n 4`; re-captured single-process on both sides, 86 move. 50 keep
      their size (grain checks' column order, temp names and paths). Of the 34
      dimension-chain law plans (the slices), 21 get smaller and 13 larger (+2 to +335 characters). Seven of those 13 are
      draws `main` sums padding on once the unflown model is added; the
      other six read the same rows a second way (seed 233, +335, is the
      model-table lead above: its slice still joins `FULL`).
      `test_both_value_and_span_padding_pair_their_values` (+66) now reads
      the flights through their aircraft instead of grouping the padded
      ROOT, and `test_a_sum_by_airport_sums_no_padding` gets smaller.

60. **A tail no flight names is a region's row (landed; seam 1's sixth
    measured slice, and seam 59's first lead).**
    - **A lookup enters a source through a unique property.** The keyspace
      carries a row's keys by keyed lookup (`_carried`): a source is entered
      once the row carries its grain. `flight.tail_num` is a unique property
      of `aircraft_id`, not an entity, so the flights never entered the
      aircraft, no source carried `{id, aircraft_id}` without the aircraft's
      own rows, and no region held the tail no flight names. Nothing was in
      play, `absent_spans` named nothing, and the per-flight group read the
      ROOT's `aircraft FULL flight` padding as one NULL flight (seam 59's
      lead: 118 of 600 draws with the tail added). A source now also offers
      its grain with one key swapped for a unique property of it that the
      source binds whole (`_SourceFacts.alternates`, `_unique_alternates`),
      and `_carried` enters through whichever entry has the fewest `~` on
      its path (`_entry`). The tail is then the `{aircraft_id}` region's
      row, spanned by `~tail_num`, and seam 59's rule keeps the per-flight
      group off it. `main` already planned that region for a source whose
      grain is `tail_num`; this gives the `aircraft_id`-grain source the
      same reach.
    - **Only through a `~` property.** Entering through a property the row
      holds whole (`flight (id, tail_num)`) keeps none of the aircraft's
      rows out, but it does carry the aircraft's keys onto the flights, and
      that re-keys regions: 18 dimension-chain draws binding `tail_num`
      whole or `?` grew (seed 175 by 2 CTEs and 1,023 characters, a model
      domain FULL-joined to rows that were already right), and seam 59's
      `UNFLOWN_MODEL` pins grew by 2 CTEs each. Every law passes the same
      either way, so `_entry` takes an alternate only when the property's
      cause is non-empty.
    - **A witness's own `~` pads its region.** With two aircraft sources,
      one binding `model_code` whole and the other (`aircraft_by_tail`)
      binding it `~`, the model's region is read off the whole binding, so
      its spans are not the `~model_code` the ROOT joins through, and the
      slice seam 59 plans without the region's spans still pads it. A region
      now records the `~` every source binds on its keys
      (`Region.witness_spans`), and a per-flight group's slice of a padding
      ROOT leaves those out with the region's spans
      (`_absent_witness_spans`). Only the slice: in `absent_spans`, the
      group's own scope, they grow draw 204's plan by a reunion.
    - **A span's dimension is no peer fact.** An extent-free merge of two
      sides that both bind the span `~` kept their typing (`_bound_alike`
      fails: PEER facts each hold rows the other lacks). A side whose grain
      is the span's key is the span's dimension: what it holds and the other
      lacks are the region's extension rows, which this merge may not
      manufacture, so it keeps the other side (`_extent_free_join`). Three
      unaircrafted-model draws and two unflown-tail draws pass on it (seeds
      79, 393, 449 and 563, each binding the aircraft `~?`).
    - **The laws.** `test_an_unflown_tail_adds_no_flight_values` adds the
      tail to all 600 draws (`main` fails 118; the branch 28).
      `test_an_unaircrafted_model_adds_no_flight_values` keeps the draws' own
      bindings and adds the model, on the 248 draws whose aircraft all bind
      `model_code` `~`, the only ones where the added model is true (seam
      59's 58-of-600 count kept draws with a whole aircraft binding beside a
      model it does not hold; `main` fails 50 of the 248, the branch 38).
      Every branch failure is a strict xfail: the 4 `TWICE_PADDED` seeds and
      `PEER_BOUND_TAIL` / `PEER_BOUND_MODEL`, draws where the model table
      binds `model_code` `~` too (below). `test_unentitied_extension_rows.py`
      pins the smallest shapes (red on `main`).
    - **What did not work: a domain of every binding's rows.** Where every
      source binds a key `~` (the model table and the aircraft), no region
      holds a model only one names. Letting such a `~` keep no witness out of
      a larger region (`_extension_spans` ignoring it) passes both laws, but
      makes a region domain where none was needed: the README's
      `select aircraft.model.name, count` on the FAA model (the model table
      binds `~code`, the aircraft `~?model.code`) went from 3 CTEs to 5, a
      domain and a null-safe reunion where `aircraft FULL model LEFT
      flights` was right, and about a hundred dimension-chain plans grew.
      Leaving such a key out of a per-flight slice instead (it is in no
      region) drops the model's row from FINAL, whose INNER pairs the
      per-flight values on `id`, and fails 27 tail draws. The region is only
      needed where a per-flight value reads it; the keyspace is built before
      the groups and cannot tell. Left as a lead (handoff, section 5).
    - **What it moves.** Suite: 57,625 passed; the 17 failures are
      `main`'s (credential-bound). Fuzzer 540/540. SQL capture under `-n 4`:
      1,399 keys move, most of them temp names and order. No benchmark plan
      (`zquery*.log`) and none of seam 59's pins change size. Of those that
      do, 80 are the dimension-chain law's (50 larger, 30 smaller, +28,035
      characters in all), every one a draw whose flights bind `~tail_num`: the
      tail's region is in play there now. 21 of the 50 are draws `main` sums
      padding on once the tail is added; the rest pad the region for a
      model-level select, whose unflown tail carries its model's `max(seats)`.
      The unflown-model law's draws move the same way (97, +55,879).
      `test_a_narrowing_that_widens_a_consumer_is_backed_out` (+215) shows
      the tail no flight names (N3), as the same select under `count(id)`
      already did. Five oracle-law plans re-pair the same keys (+18 to +22
      characters).

61. **A model only peer bindings name is a region's row (landed; seam 1's
    seventh measured slice, and seam 60's lead).**
    - **A peer key's domain is its bindings together.** Where every source
      binding a key binds it `~` (the model table and every aircraft source
      `~model_code`), no source holds the whole domain: a model only the model
      table names is a member, as is one only the aircraft name. The keyspace
      read the model table's own `~` as "holds only some of its own rows"
      (`_extension_spans`), which is right beside a complete binder (`notes`
      beside `customers`: a completion, not a region) and wrong where there
      is none. A witness's `~` on a peer key (`_peer_bound`) no longer keeps
      it out of a region of its own.
    - **Only where a grouping reads it.** Seam 60 tried the same rule
      unconditionally: the README's `select aircraft.model.name, count` went
      from 3 CTEs to 5 and about a hundred dimension-chain plans grew. The
      region is now built only where some `group ... by` value of the
      statement is absent on its rows (`_absent_grouping`, the keyspace's
      view of what `absent_spans` asks per group). Without one, the join's
      own padding (`aircraft FULL model`) already shows the members, and no
      reader groups it. `test_a_peer_bound_key_is_no_region_without_a_grouping`
      pins the gate, its sibling the region.
    - **A lookup through a whole unique property, into a peer binder.** Seam
      60 let a lookup enter a source through a unique property only where the
      row holds it `~`. Where the flights hold `tail_num` whole and the
      aircraft (grain `aircraft_id`) bind the peer key, no source carried a
      flight's model, so no larger region blocked the model table's rows and
      the region was never built (law seed 15, and the unit pins'
      shape). `_entry` now also enters a source that binds a peer key `~`:
      the lookup is the only path carrying that key onto the flights. Three
      plain-law draws without a per-flight value move with it (seeds 33, 97,
      224: −46, +172 and −6 characters, rows unchanged); nothing outside the
      law does.
    - **The laws.** `PEER_BOUND_TAIL` (28 strict xfails of the unflown tail
      law) and `PEER_BOUND_MODEL` (34 of the unaircrafted model law) are gone:
      every one passes. `test_a_model_every_binding_holds_partially_is_an_
      extension_row` (both bindings, `~` and `~?`) passes. What fails is
      what `main` fails: `TWICE_PADDED` and `FLIGHTS_DROPPED` (re-traced
      below).
    - **What it moves.** Suite: 57,730 passed (`main` 57,665, with 64 fewer
      xfails); the 17 failures are `main`'s (credential-bound). Fuzzer
      540/540. SQL capture under `-n 4`: 788 keys move, 161 of them in
      size. Every one of those is a law draw or a unit pin of this shape:
      51 dimension-chain plans (44 larger, 7 smaller, +30,486 characters,
      +61 CTEs), 48 of them peer-bound draws selecting the per-flight sum,
      where the model's region is in play now; the same 51 draws in the
      unaircrafted model law, and 51 in the unflown tail law (+40,106). The
      unit pins of `test_unentitied_extension_rows.py` grow by the region
      domain (+2 or +3 CTEs). Two oracle-spelling plans get smaller (−2 and
      −22 characters); the `tests/scripts` moves are the known-noisy ones.
      No benchmark plan (`zquery*.log`) moves.
      `test_a_narrowed_merge_lets_its_consumer_narrow_the_merge_it_joins`
      pinned a narrowing on the peer shape (no FULL anywhere); with the
      model's region in play its plan pads it, as `main` already does when
      the model table binds `model_code` whole. Its fixture now binds the
      aircraft's `model_code` whole, which keeps the narrowing it pins
      (`main` plans the same joins, reordered).
    - **The leads re-traced.** `TWICE_PADDED` (seed 220): FINAL already
      permits `model_code` beside `tail_num` (`Pairing.implied`), and
      promoting it to a pairing key wherever a key is absent on a live
      region reaches resolve, but the first FINAL join pairs `tail_num` on
      plain `=`, and `reduce_concept_pairs` prunes `model_code` as
      FD-implied. The model's two copies never meet. The pair modifiers need
      to read a region a pairing key is absent on as that key's padding.
      `FLIGHTS_DROPPED` (seed 240) is a planner defect (it reproduces with
      every optimizer rule off): the `max(seats)` input joins the flights
      INNER to the model table on a `~?` key, losing the value-NULL models,
      and FINAL then reads the max group as covering the count group
      (`JoinFacts.covered`) and joins it INNER.

62. **An extension row pairs on the key present on it; a padded left never
    speaks for an unpadded one (landed; seam 1's eighth measured slice, and
    seam 61's two leads).**
    - **`FLIGHTS_DROPPED` was one step further down than traced.** With every
      optimizer rule off, FINAL right-joins the model table onto the
      `max(seats)` groups (keeping the groups of the modelless tail and the
      tailless flight), then joins the count on `model_code` and `tail_num`.
      Both earlier sides carry `model_code`, and the first join equated them
      (`_Agreement`), so `reduce_concept_pairs` kept one pair, the first in
      input order: the model table's. That column is padding on the rows the
      RIGHT join kept, and the INNER equality rejected them.
      `narrow_joins_read_by_inner` then narrowed the RIGHT to INNER, and the
      consumer proofs (`force_domain_sides`) narrowed the `max(seats)` input's
      own join to the model table. The handoff had read that last INNER as
      the cause. A left that an earlier join of the merge pads now comes after
      the other lefts holding the key (`_padded_before`), so the unpadded one
      speaks for both. Agreement still holds where both are present, so no
      row moves.
    - **`TWICE_PADDED`: FINAL pairs a region's row on the keys present on
      it.** FINAL paired the count, the model attributes and `max(seats)` on
      `tail_num`. That key determines `model_code` on every flight row
      (`Pairing.implied`), but it is absent on the unflown model's row. So the
      model's row showed twice (its count side and its `max(seats)` side never
      met), and null-safe pairing gave the tailless flight the model's
      attributes. A key the pairing implies is promoted to a key wherever a
      live extension region holds it and lacks a pairing key
      (`join_plan._keyed_apart`). The absent key then pairs null-safely where
      both sides pad it for one span and the region holds another key of the
      join (`_padded_alike`, `JoinFacts.absent_beside`). FD pruning keeps
      `model_code`, because a null-safe pair vouches for nothing. Each of the
      three rules is load-bearing: ablated alone, its pin in
      `test_aircraftless_model_pairing.py` fails (both pins are red on
      `main`).
    - **The laws.** `TWICE_PADDED` (6 seeds in each of two laws) and
      `FLIGHTS_DROPPED` (4) are gone. Two of those seeds (393 in both laws)
      were the law misreading a correct answer: an extension row whose NULL
      sum beside a NULL key reads like the flights' own NULL group. Their
      `max(seats)` now tells them apart (`_assert_flight_values`). One
      draw is left, `UNREGIONED_TWICE_PADDED` (526 of the unaircrafted-model
      law). Every binding of `model_code` is `~` there, and no `group ... by`
      reads it, so seam 61's gate builds no region and nothing says the two
      padded copies are one row. Widening the gate to split aggregates
      passes 526, if two other changes come with it:
      - the gate reads aggregate arguments, not their `by` keys;
      - FINAL tests absence by `defined_on`, since `tail_num` is no entity
        there.

      But the wider gate re-plans the seed-220 pin, and the tailless flight's
      group drops out. Left as a lead (handoff).
    - **Also fixed: a broken merge on `main`.** Seams 61 and the plan-trace
      catch-up (#1186) both added `RegionTrace.witness_spans`, and `main`
      kept both, which is a `SyntaxError` on import of `plan_trace_model`.
      One field, defaulted, is kept.
    - **What it moves.** Suite: 57,844 passed; the 17 failures are `main`'s
      (credential-bound). `main` itself fails 20 files at collection on the
      broken merge above. Fuzzer 540/540. The corpus (tpc-ds, its
      aggregates, tpc-h included) moves 0 statements. SQL capture under
      `-n 4`: 6,580 keys move. Normalized for temp names, column and
      ON-pair order, ports and hashes, 54 plans move:
      - **48 dimension-chain law draws.** Each is larger (+6,410 characters,
        no CTE or join added). FINAL pairs `model_code` beside `tail_num`
        (35 pairs) and pairs the absent key null-safely (60 pairs). 40 are
        extension-row draws; 8 are plain-law draws whose keyspace has the
        unflown tail's region, and their rows are unchanged.
      - **6 oracle and gate plans** project or group one `tree_form` fewer
        or more (−72 to +22 characters).
        `test_padded_population_gate`'s pair moves both ways, which reads
        as the known GROUP BY flapping under xdist.

63. **A bucketless region domain names its leaf (landed; seam 1's ninth
    measured slice).**
    - **The census, re-taken on `main` (`domain_kind_plugin`, whole suite,
      57,844 passed).** 4,670 elections, 1,638 ranking some span. 1,433 rank
      only completions. The rest rank a span of a region with rows of its
      own, whose domain has no bucket in most of them. Kinds decided: 3,708
      OWN, 76 BOUNDARY, 62 ROW_STREAM, 20 RELATION, and PADDED as merged
      attribute arm 58, no host filtering 69, rollup key 18, materialized
      aggregate 15. 212 tests hold a bucketless domain.
    - **The rule.** `decide_region_domains` already said where a region's
      rows come from, and only a bucket reached the election. The election
      now reads every bucketless domain's kind
      (`elect_extent_owners(bucketless=...)`, `_region_leaves`):
      - The scope's row stream holds a ROW_STREAM region's rows. The
        rowset boundary holds a BOUNDARY region's.
      - That group owns the region's spans as a domain group does. Its
        readers extend, and nothing ranks it.
      - A region whose kind names more than one exposer, or none, stays
        elected. So does a region with an OWN domain in another scope.

      `DomainKind` moves to `v4_helper.models` so the election can read it
      without a cycle.
    - **FINAL reads a leaf's reader (`elect_cover`).** A group that read the
      owner already kept FINAL off the owner, but the ranking it fell back
      to then took the leaf (a boundary) over the gate's aggregate reading
      it. FINAL then joined the gate back onto the boundary. A reader of a
      leaf now stands in for it, which is the plan the ranked owner (the
      aggregate) gave. `test_a_gate_reading_the_boundary_stands_in_for_it`
      fails without it (+1 CTE, +1 join).
    - **What did not work.**
      - A leaf only where it exposes every span of the region names no
        ROW_STREAM leaf in the join matrix. `{date_id, s_item, ticket}` is
        one region, and only `ticket` is demanded. Any span suffices.
      - RELATION leaves (the row stream or the boundary) grow two
        `test_rowset_declared_join_pairing` plans by 2 CTEs each, because
        the union machinery builds those rows. RELATION stays elected.
      - Keeping a leaf out of `_fold_covered_contributors`' owners moved
        nothing once FINAL reads the leaf's reader, so it was dropped.
      - Also leafing a region that has an OWN domain in another scope made
        26 dimension-chain plans smaller. But the domain and the leaf then
        wrote over each other in `owner_by_span`, so it is a lead
        (handoff).
    - **What it retires (`leaf_census_plugin`, the 212 tests).** Ranked
      spans of bucketless regions fall from 257 to 113: ROW_STREAM 86 to 0,
      BOUNDARY 66 to 8, RELATION 18 and PADDED 87 unchanged. The 8 are a
      base key under a `subset join`, which no rowset exposes. Over the 73
      test functions that rank (`election_census_plugin`, leaves read as
      owned), 1,806 ranking elections fall to 1,709. Each step still moves
      what it moved: downstream 1,359, members 222, domain 22, row stream 4.
      Those are OWN-domain spans padded elsewhere and completions, which
      this slice does not touch.
    - **The unregioned lead, re-traced.** Seam 62's wider gate (split
      aggregates) plus FINAL's definedness test passes seed 526 and breaks
      the seed-220 pin. With the region built, the count's input is the
      model/aircraft domain (`model FULL JOIN aircraft`) LEFT-joined to the
      flights that INNER-join the aircraft. The tailless flight never
      reaches the count. A region built for a split aggregate re-anchors the
      other aggregate's row stream on the domain, and that must be fixed
      before the gate widens. Not landed.
    - **What it moves.**
      - Suite: 57,849 passed; the 17 failures are `main`'s
        (credential-bound).
      - Fuzzer: 540/540.
      - Corpus (206 statements, tpc-ds aggregates included): 0 moved.
      - SQL capture, single-process over the 212 tests: byte-identical
        after normalizing temp names.
      - Suite capture under `-n 3`: 920 keys move, none in the 212 tests.
        The change cannot reach a plan without a bucketless domain, so
        those moves are run-context noise (the sweep, dashboard and law
        files the README lists).


64. **A completion-kept span is owned where its partial source joins
    (landed; seam 1's tenth measured slice, and its completion half).**
    - **The census, re-taken on `main` (`election_census_plugin`, whole
      suite, 59,304 passed).** 1,733 ranking elections in 1,052 tests.
      1,394 rank only spans of a region kept by a completion: a partial
      source beside one holding every member (`genus_fits ~genus` beside
      `genus_info`, `notes ~cust_id` beside `customers`). 339 rank a span of
      a region with rows of its own.
    - **Most of them were never a ranking.** In the global-fallback and
      dimension-chain laws (387 of those elections), one exposer reads every
      other in 371, or only one group exposes the span. The downstream step
      already picks that sink without a count. In the other 16, the trees'
      row stream and the species dimension tie, neither holding `genus` as a
      member, and the larger id decided. Reversed, the row stream owned the
      span.
    - **The rule (`_completion_owner`).** A completion-kept span has no rows
      of its own. Every row is the complete source's, and the padding that
      keeps it is the partial source's join onto those rows. So it is owned
      where that join is, and nothing ranks it:
      - The exposer reading every other owns it. Every exposer is then its
        ancestor, so wherever the partial source is joined may pad, and the
        rows reach the owner once.
      - Where none reads them all, the top exposer reading a column only the
        partial source binds owns it (`Completion.supplies`, the requested
        columns only that source binds, which `keyspace._completions` already
        computed to decide the completion is needed). In the 16 that is the
        species dimension, which reads `genus_a`.
      - Failing that, the top reading the span off a source binding it (a
        member, not a column carried to join on). In the rule-soundness
        laws the row stream reading `notes` is a lookup and owns nothing. Of
        the WHERE's `sum(amount) by cust_id` and its `returned` test, the
        aggregate reads `cust_id` off `orders`. In the unnest laws, an
        aggregate beside the UNNEST it does not read.
      - A span none of these names stays elected. The lookup exclusion
        (`_without_completion_lookups`) runs first, as before.

      The spans ride on `ExtentOwnership.joined`, and the census reads them
      as unranked. `test_completion_owner` pins each rule, the tie-breaks
      with the id's order reversed. The partial-source rule is red on `main`
      that way: the row stream owns `genus`.
    - **What it retires (the census over the 31 files that rank).** Ranking
      elections fall from 1,733 to 340, in 295 tests. Completion-kept ones
      fall from 1,394 to 1: two sibling aggregates in
      `test_union_dim_pushdown` both hold the span, and the id decides. The
      339 own-row elections are untouched. Each step still decides some:
      downstream 204, domain 27, members 18, row stream 4, and the id 6.
    - **What did not work.**
      - The span held as a member deciding the tie alone, without the
        partial source's column: the 16 fall back to the id. The row stream
        and the dimension both carry `genus` as an output.
      - Routing a domain's span padded elsewhere only through a completion
        (`padded_elsewhere`) through the same rule. In the two laws it
        retires 12 of the 192 own-row elections and moves no plan. Too
        little to carry.
      - Carrying each domain's own region on its bucket
        (`GroupBucket.extent_region`) instead of `Keyspace.region_of(spans)`.
        Two live regions can share their spans (`{model_code}` and
        `{model_code, tail_num}`, both `~[model_code, tail_num]`).
        `region_of` names the first, so a domain built for the second is
        read as the first's, and the second is ranked as a region without a
        domain. Carried, the domain feed and condition placement read the
        right region. 26 dimension-chain plans grow and rows stay green, but
        no ranking retires: the other twin is then the one ranked. A lead
        (handoff).
    - **What it moves.**
      - Suite: 59,311 passed; the 17 failures are `main`'s
        (credential-bound).
      - Fuzzer: 540/540.
      - Corpus (204 statements, tpc-ds aggregates included): 0 moved.
      - Suite capture under `-n 3`: 472 keys move, 4 larger, all in
        `test_cli_consistency` (its statement count varies). The rest are
        the sweep files the README lists, and ten law and gate files
        re-captured single-process on both trees: byte-identical but temp
        paths (`test_unbuilt_sources`).
      - The 31 files that rank, re-captured on both trees under the same
        `-n 3`: byte-identical but `test_gcat::test_environment` (column
        order, same length).

65. **Twin regions share their domain, and a sink owns its span (landed;
    seam 1's eleventh measured slice).**
    - **The census, re-taken on `main` (`election_census_plugin`, whole
      suite, 60,164 passed).** 340 ranking elections in 295 tests, as seam 64
      left them. A new census (`rank_shape_plugin`: per ranked span, the
      regions keeping it apart, whether another live region shares their
      spans, and the domain kind each got) sorted the 194 in the
      dimension-chain and aircraftless-pairing laws:
      - 177 were spans of **twin regions**: `{model_code}` (a model no
        aircraft flies) and `{model_code, tail_num}`, both `~[model_code]`,
        one of them often kept only by a completion. The domain was named by
        `Keyspace.region_of(spans)`, the first twin, so the other read as a
        region without a domain, and its spans were ranked as
        `padded_elsewhere`. The domain then overwrote the ranked owner, whose
        ancestors kept their permission to pad.
      - Most of the rest had one exposer reading every other, which the
        downstream step picks without a count.
    - **The rules.**
      - **A domain holds every region its spans keep apart**
        (`Keyspace.regions_of`). A domain is built from its spans' dimension,
        so its rows are both twins' rows. Two OWN domains for twins share a
        bucket id (`extent:<spans>`), the overwrite seam 64 flagged: in the
        dimension-chain laws all 52 such pairs have identical members, so
        they are one domain, and the overwrite loses nothing.
      - **The exposer reading every other owns the span** (`_sink`,
        `ExtentOwnership.sunk`), as for a completion-kept span (seam 64).
        Every exposer is its ancestor and may pad, and the rows reach it
        once. A domain's span padded elsewhere is sunk among its other
        exposers: the domain holds its own region's rows already, and the
        sink pads the domainless region's.
      - **Two steps deleted.** The census ablation then showed the members
        and domain steps deciding no election in the suite. Each was ablated
        alone, so both were dropped together and the 34 tests that still rank
        re-captured: 0 plans move. `_ExposerOrder.held` and `domain_side` go
        with them.

      `test_extent_sink_owner` pins both rules (red on `main`): the twin's
      span is not permitted on the row stream beside its domain, and the
      per-flight aggregate's input owns `tail_num` beside the model domain.
      `test_extent_owner_partial_order`'s shape is now owned by the twin
      rule, not the domain step.
    - **What it retires.** Ranking elections fall from 340 (295 tests) to 39
      (34 tests): downstream decides 35, the row stream 4, the id 4. Left:
      PADDED regions (`test_padded_null_pairing`, `test_derived_key_domain`,
      `test_scalar_aggregate_over_region`,
      `test_outer_padding_null_not_a_value`, tpc-h q22,
      `test_row_preserving_grain_invariant`); a domain's span padded
      elsewhere beside two sibling aggregate inputs (18 dimension-chain
      tests); and seam 64's one completion (`test_union_dim_pushdown`). Each
      is a tie between exposers neither of which reads the other.
    - **What did not work.** Nothing was tried and dropped; the twin naming at
      the other four `region_of` sites (domain feed, span carrying, condition
      placement) was left alone, since seam 64 measured that moving it grows
      26 plans and the election no longer needs it.
    - **What it moves.**
      - Suite: 60,164 passed; the 18 failures are `main`'s (credential-bound
        BigQuery, Snowflake and GCS tests, and `test_copy_perf`).
      - Fuzzer: 540/540.
      - Corpus (204 statements, tpc-ds aggregates included): 0 moved.
      - Suite capture under `-n 2`: 184 keys move. Re-captured
        single-process on both trees, 48 do: 41 dimension-chain laws (33
        smaller, 8 larger by CTEs, joins or length), `test_unbuilt_sources`
        (temp paths), and three pins:
        `test_a_cover_keeps_the_flights_a_padded_lookup_key_drops` and
        `test_both_value_and_span_padding_pair_their_values` smaller,
        `test_a_sum_by_airport_sums_no_padding` one CTE fewer and two joins
        more (the row stream no longer FULL-joins the aircraft and model to
        pad). The rest are the sweep files and the README's known movers.
        Rows stay green throughout: the moved plans are all under row
        oracles. Where they grow, the padding left a branch that no longer
        owns it, and the per-flight sum splits its carrier half from its
        seats half.


66. **The election ranks nothing: a span is owned where its sources meet
    (landed; seam 1's twelfth measured slice, closing the ranked election).**
    - **The 39 left by seam 65.** Each was a tie between exposers neither of
      which reads the other: PADDED regions (the statement's row stream and
      a WHERE's own scan each padding the region), a domain's span padded
      elsewhere beside two sibling aggregate inputs (the dimension-chain
      laws, `test_outer_padding_null_not_a_value`), and one completion
      (`test_union_dim_pushdown`). Taking the owner away from all of them
      (each branch pads) moved plans and lost rows only in
      `test_padded_null_pairing`, where the `sum(target) by bucket` beside
      the WHERE padded the bucket no order names and paired it with the
      value-NULL bucket's target. A PADDED leaf on the row stream (readers
      pad, as for ROW_STREAM) lost the same rows.
    - **The rule: the meet** (`_meet`, `ExtentOwnership.met`). Every ROOT
      exposer of a span (but its domain) joins the dimension and pads its own
      copy of the region's rows. The first exposer that is or reads every one
      of them is where the copies meet; it owns the span, the sources are its
      ancestors and pad, and every reader past it pairs on solid keys. In
      `test_padded_null_pairing` that is the WHERE's test, which reads both
      the statement's rows and the WHERE's scan; the sum beside it reads only
      the first. A lone source is its own meet.
    - **No owner** (`ExtentOwnership.unowned`). Where no one exposer is the
      meet (two row streams nothing reads together: a statement-wide gate's
      scan beside the statement's rows), the span has no owner and each
      branch pads it, as a span no group exposes is padded. Of the 39, 27 are
      met and 12 unowned; re-captured single-process on both trees, 0 plans
      move, tpc-h included.
    - **Deleted:** `_ExposerOrder`, `ELECTION_STEPS`, the id tie-break and the
      joint rule (a group exposing every ranked span took them all).
    - **The meet replaces the sink** (seam 65's `_sink`, `sunk`, 131 tests).
      The sink is the exposer reading every other; the meet is the first one
      reading every source, so the groups between them padded too. Swapped,
      one statement moves (`where customer_id >= avg(customer_id) by * and
      status is null`, pinned in three files): a LEFT join of the gate's
      grouped rows becomes INNER, rows green. The other captured moves are
      temp paths (`tree_reporting`) and `test_gcat`'s column order.
    - **What did not work.** Folding `_completion_owner` into the meet: three
      `test_unnest_filter_laws` draws lose rows. A completion's rows are the
      complete source's, which its partial source joins; its ROOT exposers
      are not the copies' sources. It stays.
    - **Pins.** `test_extent_meet_owner` holds the meet (the WHERE's test
      owns the bucket, the sum beside it pads nothing) and the unowned span
      (both streams pad). `test_extent_twin_and_lone_source` (was
      `test_extent_sink_owner`) holds the lone source: the row stream owns
      `tail_num` beside the model domain, and the `group(seats) by id`
      between it and the per-flight aggregate pairs on solid keys (red on
      `main`, where the sink owned it).
    - **Census.** `election_census_plugin` records, per election, the
      `joined`, `met` and `unowned` spans; the ranked-span plugins
      (`rank_shape_plugin`, `leaf_census_plugin`) are deleted.
    - **What it moves.** Suite: 60,170 passed; the 17 failures are `main`'s
      credential-bound BigQuery, Snowflake and GCS tests. Fuzzer: 540/540.
      Corpus (206 statements, tpc-ds aggregates included): 0 moved. The
      census over the whole suite: 1,400 elections own a span where a
      completion joins, 198 (159 tests) where sources meet, and 12 leave one
      unowned (tpc-h q22 and its grain invariant, the statement-wide gates of
      `test_derived_key_domain`, `test_scalar_aggregate_over_region`).

67. **The extent-free plumbing: what reads the routing past the merge
    (landed; seam 1's thirteenth measured slice, the first plumbing
    harvest).**
    - **The premise.** Seam 55's coverage census found nothing in the
      plumbing dead, but that was coverage under a ranked election. With
      nothing ranked, each consumer of the routing was ablated alone over the
      164 test files that exercise extents, regions, padding, completions
      and the dimension-chain and derived-key laws (15,117 tests, about five
      minutes a run).
    - **Deleted (each alone: 0 failures).** All but the carried fallback
      move no plan.
      - The optimizer's value-completeness veto
        (`value_set_join_upgrade._extent_free`, read at both the rowset
        boundary and the scan-completeness tests). An optimizer reading a
        planner stamp was the debt the house rules name, and no narrowing
        in the suite moves without it.
      - The WHERE-population test's extent-free read
        (`grain_utility._is_filter_population`): a side joined on a span its
        merge declined to extend is judged by its partial marks and region
        spans, as any other side is, and no plan moves.
      - The rowset-boundary carry test's extent-free read
        (`join_resolution._walk_carries`).
      - The coalesced-key proof's `- extent_free`
        (`MergeNode`): the coalesced key is the plan's demanded spans,
        whoever pads them.
      - With those, `deep_extent_free_spans`, `deep_extent_free_carried`,
        `_tree_union` and `QueryDatasource.extent_free_carried` (and its
        trace field) have no reader.
      - The cover's carried fallback (`ExtentOwnership.owner_of` read
        `carried` when no span named an owner) and the fold guard's
        (`strategy_builder`). A carried column is no span: FINAL took it off
        the domain because the domain carries it, and read the domain's span
        off another group, then paired the two reads of the domain back
        null-safely. Without it the cover ranks the column as any other, and
        both come off one read: 33 dimension-chain and grainless-identity
        plans lose a CTE and a join, 21 are shorter, 1 longer, rows green
        (`test_extent_carried_cover`, red on `main`). `owner_of` is inlined.
        These are the only plans the slice moves.
      - The GROUPING flag skip in `region_reads.aggregates_over_region`
        (`GROUPING_FLAGS`): also clean over the 11,733 rollup and grouping
        tests (statement, TVF, relation, filtered and resolution laws).
      - The `held` exclusion in `_region_leaves`' input. Seam 63's lead was a
        region with an OWN domain in one scope and a bucketless one in
        another. A census over the same files finds none with a leaf since
        twin regions share their domain (seam 65), so the lead no longer
        arises and the filter excluded nothing.
    - **Kept, each failing rows alone** (the measured map for the next
      slice):
      - `padded_elsewhere` (6 `test_completion_keeps_its_padding_beside_a_domain_on_its_span`
        draws, and the lone-source pin).
      - The carried channel (`ExtentOwnership.suppressed_carried_for`, read
        by `MergeNode._extent_free_partials` through `SpanScope.held_on`): 8
        failures, `test_aggregate_by_a_carried_column_pairs_on_it` and
        `test_unsold_item_counts_no_lines`.
      - `MergeNode._extent_free_partials` itself (6, the same carried-column
        test).
      - Source planning's partial filter
        (`span_scope.extent_free` in `source_planning`): 33, across the
        dimension-chain laws, `test_padded_model_matches_prejoined` and
        `test_full_kept_when_only_coalesced_key_proven`.
      - `_without_completion_lookups` (`test_a_lookup_does_not_own_a_completion_kept_span`).
      - The rowset generator's `held_on` widening of scoped partial handles
        (16, `test_duckdb_rowset_null_group_rejoin`).
      - `region_reads`: `filtered_beside` (10), `fed_gate` (3), the key-held
        and `zero_on_empty` terms of `evaluated_over_region` (2 each), the
        unfed narrowing of `restated_over_region` (4).
      - `_region_leaves` fails only its three pins, the gate-over-boundary
        one by a join. Folding leaves into the meet goes against seam 1's
        target (each region names the leaf holding its rows), so it stays.
      - `_completion_owner`'s two fallbacks (`Completion.supplies`, then the
        member read) fail only their pins, but the owner moves: `genus`
        loses its owner, and `cust_id` goes to the WHERE's scan by the meet.
        Rows hold, but it is not a no-op, so it stays.
    - **What it moves.**
      - Suite: 60,947 passed; the 17 failures are `main`'s (credential-bound
        BigQuery, Snowflake and GCS tests).
      - Fuzzer: 540/540.
      - Corpus (204 statements): 0 moved.
      - Suite capture under `-n 4`, the readers past the merge alone: 972
        keys move. The 43 files left after the README's known movers,
        re-captured single-process on both trees, move only temp paths
        (file and script sources, `test_unbuilt_sources`) and
        `test_fixed_value_lifecycle_laws`' column order, which moves 12 keys
        between two runs of the base tree alone. 0 plans move.
      - With the carried fallback and the GROUPING skip too, four more
        files move; single-process, 67 keys in
        `test_dimension_chain_oracle_laws` (43),
        `test_grainless_source_identity` (22),
        `test_aircraftless_model_pairing` and
        `test_duckdb_nullability_matrix`: 33 fewer CTEs and joins, 21
        shorter, 8 the same size, 1 longer. Taken alone, the carried
        fallback moves all but a dozen (`-n 2` noise or the fold guard).

68. **The carried channel reads the keyspace; a split aggregate builds its
    region (landed; seam 1's fourteenth measured slice).**
    - **The carried channel.** A merge declining to extend a span marks
      what the span's region carries PARTIAL with it
      (`MergeNode._extent_free_partials`, through `SpanScope.held_on`). Which
      columns those were came from the election: `ExtentOwnership.carried`
      mapped each region domain's primary members to the domain, and
      `suppressed_carried_for` turned that into a per-group address map
      (`SpanScope.extent_free_carried`). The keyspace already says what an
      extension row of a region carries (`Keyspace.carried_on`), so the
      address map, `carried` and `suppressed_carried_for` are deleted.
    - **The premise the election still supplies is one span set.** Read off
      the keyspace alone, the rule also marks a column of a region no domain
      holds: `group(seats) by id` declines `model_code` because its values
      are absent there (`absent_spans`), not because a domain holds the
      model's rows, and marking `seats` partial kept a FULL join
      `test_a_narrowed_merge_lets_its_consumer_narrow_the_merge_it_joins`
      narrows (rows unchanged). So a group's scope carries the suppressed
      spans a region domain owns (`SpanScope.held_elsewhere`, from
      `ExtentOwnership.domain_spans`), and the keyspace answers which
      columns ride them. No plan moves (capture below).
    - **Seed 526 closed (`UNREGIONED_TWICE_PADDED` is gone).** Every binding
      of `model_code` is `~` and no `group ... by` reads it, so seam 61's gate
      built no region, each aggregate's input padded its own copy of the
      unaircrafted model's row, and FINAL paired the copies on a `tail_num`
      both padded, with plain `=`: two AIRBUS rows. A peer-bound region is
      now also built where the statement's aggregates split on it
      (`keyspace._split_aggregates`): one's arguments all held on the row
      (`max(seats)`), another's not (`count(id)`), read off the aggregate's
      own arguments, not its `by`. Seam 62's FINAL definedness change is not
      needed, and the seed-220 pin seam 63 traced to a re-anchored row stream
      passes: seams 63 to 67 removed that cause. Red on `main`:
      `test_a_peer_bound_key_is_a_region_beside_split_aggregates`, and the
      strict xfail on 526.
    - **What it moves.**
      - Suite: 61,001 passed, 0 failed (base 60,998, the difference the new
        test and the 526 xfail).
      - Fuzzer: 540/540. Corpus (206 statements): 0 moved.
      - Suite capture under `-n 4` both trees, then the 26 moved files
        single-process on both: 71 keys move, all in
        `test_dimension_chain_oracle_laws` (the plain law 24, the
        unaircrafted model 24, the unflown tail 23). With the new gate off,
        0 move, so all 71 are the split-aggregate region and none the
        carried channel. 45 gain CTEs, 13 lose some; 55 are longer, 16
        shorter. Every row oracle stays green: the region costs the plan its
        domain feed where the data happen to hold no unaircrafted model,
        which the planner cannot tell from the bindings.

69. **Seam 68's split-aggregate region, narrowed to the defect's shape
    (landed; seam 1's fifteenth measured slice).**
    - **The premise.** Seam 68 built a peer-bound region wherever one
      aggregate's arguments are held on the row and another's are not. That
      closed seed 526, but it also built the region in the 45 dimension-chain
      plans whose base plan was already right, and grew each of them by the
      region's domain feed.
    - **The defect's shape.** Each aggregate's input pads its own copy of
      the row only where the held aggregate reaches a key the statement pairs
      them on, absent on the row, without the other's rows: `tail_num` off
      the aircraft beside `count(id)` over the flights. FINAL then pairs the
      two copies' padded NULLs with `=`. Two other cases need no region:
      - Paired only on keys the row holds (`model_name`), the copies meet on
        the row's own value.
      - Paired on a key only the other's rows reach (`carrier_name`, through
        the flights), both aggregates read one padded stream and FINAL pairs
        null-safely.
    - **The rule.** `_split_aggregates` keeps seam 68's test and adds both
      conditions. The paired key must be absent on the row, and it must be
      reached from the row through sources carrying none of the other
      aggregate's argument entities (`_reached_without`). The keyspace tests
      pin both sides: a region where the select pairs on `tail_num`, none
      where it pairs only on `model_maker`.
    - **What it moves** (against `main` with seam 68 and the joins
      formalization):
      - Suite: 61,040 passed, 0 failed.
      - Fuzzer: 540/540. Corpus (206 statements): 0 moved.
      - Suite capture: `-n 4` on both trees, then the moved files
        single-process on both. 42 plans move, all in
        `test_dimension_chain_oracle_laws`, and none grows: 39 have fewer
        CTEs, 28 fewer joins, and all 42 are shorter.
      - Against the tree before seam 68, with this gate off, only seed 526's
        three variants grow, by the one CTE the fix needs. 16 plans lose
        CTEs, and 4 trade a CTE for a join.

70. **The carried marks without the election (landed; seam 1's sixteenth
    measured slice).**
    - **The premise.** Seam 68 left one span set the election fed the merge:
      `SpanScope.held_elsewhere`, the suppressed spans a region domain owns
      (`ExtentOwnership.domain_spans`). The merge marks what an extension row
      of such a span's region carries PARTIAL with the span
      (`MergeNode._extent_free_partials`, through `SpanScope.held_on`).
      Read off the keyspace alone, the rule over-marked one case: a span a
      grouping declines because none of its values exists on the region
      (`absent_spans`: `group(seats) by id` beside a model no flight reaches).
      No group holds that region's rows for it, and marking `seats` partial
      kept a FULL join `test_a_narrowed_merge_lets_its_consumer_narrow_the_merge_it_joins`
      narrows.
    - **The rule.** That case is a fact about the group, not about who owns
      the span. The scope records it (`SpanScope.absent`, set where
      `absent_spans` is: the group's own scope and its slice of a padding
      ROOT), and `held_on` reads every declined span but those:
      `extent_free - absent`. `held_elsewhere` and
      `ExtentOwnership.domain_spans` are deleted; the election now feeds the
      merge only which spans a group may not extend (`suppressed_for`).
    - **What widens, and what that moves.** A declined span a meet or
      completion owner holds, a span the reading plan owns (`scope.owned`,
      FINAL included), and a region domain's spans under an aggregate
      evaluated over the region now also mark their carried columns. Each is
      a span whose region's rows another group does hold, so the marks say
      what the merge actually holds.
    - **What did not work.** `padded_elsewhere` re-ablated under the new rule
      still fails the 6 `test_completion_keeps_its_padding_beside_a_domain_on_its_span`
      draws (the unordered customer's row is lost): `order_id` is both the
      customer domain's span and the key `returns` completes `lines` on, two
      row sources on one span. The rowset generator's `held_on` widening
      still fails its 16 `test_duckdb_rowset_null_group_rejoin` draws.
      Neither is a harvest.
    - **What it moves.**
      - Fuzzer: 540/540. Corpus (204 statements): 0 moved.
      - Suite capture over the 214 test files that name extents, regions,
        padding or completions (18,149 tests), `-n 3` on both trees: 291
        keys move. The 11 moved files re-captured single-process on both
        trees move 6 plans (5 dimension-chain laws, and
        `test_a_span_dimension_is_no_peer_fact`), each the two sides of one
        null-safe FULL JOIN swapped: the same CTEs, joins and length, rows
        green. The rest (the oracle spellings, expressions and filter-sweep
        laws, a gate's CTE order in `test_statement_wide_gate_beside_a_region`)
        is `-n 3` column and CTE order.
      - Suite: 61,040 passed; the 17 failures are `main`'s credential-bound
        BigQuery, Snowflake and GCS tests.

71. **The election's readers past the cover, and the merge's extent-free
    reads, re-ablated (landed; seam 1's seventeenth measured slice, the
    second plumbing harvest).**
    - **The premise.** Seams 66 to 70 changed what the election decides and
      what the merge reads off it, and seam 67's ablation map predates both.
      Every remaining reader of `ExtentOwnership` past the scope, and every
      read of `SpanScope.extent_free` below the group, was ablated alone over
      the 205 test files naming extents, regions, padding, completions or
      the derived-key and dimension-chain laws (19,122 tests, about five
      minutes a run), each `-n 4` capture against the base, then the moved
      files single-process on both trees.
    - **Deleted (each alone: 0 failures, 0 plans).**
      - The fold guard (`_inlined_by_every_reader` refused to fold an
        elected owner). An owner's readers read its rows, and a fold leaves
        them reading its parents in place.
      - The contributor fold's owner set (`_fold_covered_contributors`'
        `extent_owners`). The region-reads test beside it (a side holding a
        region's rows no survivor holds is never folded) already keeps an
        owner.
      - `Keyspace.base_only_completes`. A span only a base-region completion
        pads (`returns` beside `lines`) is elected as any other and owned
        where its sources meet. Seam 56 left it unowned; electing it moves no
        plan. `test_a_base_region_completion_is_owned_where_its_sources_meet`
        pins the decision and its rows.
      - `_fold_into_readers`' clearing of a folded group's permission. A
        folded group is never built, so nothing reads its entry, and the
        election's result is no longer mutated after it is taken.
      - The merge's extent-free reads in join typing's inputs: hosting reads
        the keyspace's in-play spans (`SpanScope.extendable` is deleted), and
        the demanded domains drop only `unextended`. Seam 67 deleted the
        coalesced-key proof's `- extent_free`; these were the other two of
        the three ways `extendable` was read.
    - **Kept, each failing alone** (the map for the next slice):
      - The election's `relation_only` exclusion: clean over the extent
        files, but outside them it loses a row in 2
        `test_rowset_declared_join_pairing` tests (the superset customer
        with no subset row, `('cat', 0)`). A key carried only to pair with a
        rowset handle must not make its group an exposer. The extent file
        set does not name rowset declared joins, so gate this slice with that
        file too.
      - FINAL's cover preference for the owner and a leaf's reader
        (`final_cover`): 7 failures.
      - The meet's exclusion of the span's domain (`_meet`): 7.
      - `_region_leaves`: its 3 pins, as in seam 67.
      - Source search's partial exclusion (`select_merge_node`, `excluding=`
        the extent-free spans): 10. Network build's promotion
        (`network_build`, `promoted=`): 16.
      - The rowset generator's extent-free body spans (`rs_owned`, 14) and
        handed-over handles (16, the seam 70 draws).
      - Select-merge's promotion of the scan's partial nodes
        (`select_merge_node`, `promoted`): rows green, but 104 plans move
        (90 shorter or the same size, 14 larger, 11 of them by a CTE). A
        plan-size question, not a harvest.
    - **What did not work: one permission rule.** A domain's readers may
      extend, a meet's ancestors may: the two halves of `permitted` point
      opposite ways. Permitting the owner's whole line (ancestors and
      descendants) for every owner fails only `test_a_lone_source_owns_the_span_it_pads`
      and the lookup pin, but grows about 20 plans by a CTE and a join
      (`test_rule_soundness_laws`, the class-value laws): a reader past the
      meet re-pads rows the meet already holds. Permitting only ancestors
      fails rows across the derived-key, padded-pairing and rowset laws (a
      domain's readers are where its rows go). So a
      row holder and a meet are different owners, and the asymmetry is the
      model, not an artifact of the election.
    - **What it moves.**
      - Extent files, capture against the base: 0 plans (the `-n 4` moves,
        re-captured single-process on both trees, are column and CTE order).
      - Corpus (206 statements, the tpc-ds aggregates included): 0 moved.
      - Suite: 61,043 passed; the 17 failures are `main`'s credential-bound
        BigQuery, Snowflake and GCS tests. Suite capture `-n 4` on both
        trees, then the 24 moved files outside the README's known movers
        single-process on both (6,367 statements): 0 plans move.
      - Fuzzer: 540/540.

72. **The owner's kind is the permission rule, and extent routing leaves
    source identity (landed; seam 1's eighteenth measured slice).**
    - **The premise.** Seam 71 measured that the two halves of `permitted`
      point opposite ways (a domain's readers extend, a meet's ancestors do)
      and that neither rule alone serves both. The election wrote both into
      one stored set per group, and a span that is both a domain's and a
      meet's (`padded_elsewhere`) had its meet overwritten in `owner_by_span`
      while the meet's ancestors kept their permission.
    - **The rule.** `ExtentOwnership` names two kinds of owner. A holder (a
      region domain, or the leaf a bucketless domain names) has the region's
      rows, and it and its readers extend. A sink (a completion's join, or a
      meet) gathers copies, and it and its feeders extend. `extends(gid,
      group_graph)` reads that off the graph when the group is built, and
      `suppressed_for` is the rest. `permitted`, `_permit`, `permitted_for`
      and `owner_by_span` are deleted. The cover reads `owner(span)`, the
      holder before the sink (as the overwrite did), and `met` is the sinks
      `_completion_owner` did not name. A `padded_elsewhere` span now has
      both owners on record.
    - **Why the graph at build time gives the stored answer.** A fold after
      the election rewires a folded group's readers onto its parents, which
      keeps every ancestor line between groups that stay. Measured before
      landing: the lazy rule beside the stored sets over the extent files
      (19,738 tests) disagreed for no group.
    - **Extent routing is not identity.** `QueryDatasource.extent_free_spans`
      was in `_compute_identifier` (like `limit`), so two scans routed
      differently never shared a CTE. What the routing changes is a join's
      type, and a preserving join is identity on its own (`_preserving_`).
      Dropped, two sources the routing split with the same joins are one
      relation. The field had no other reader (the trace and the viewer
      only), so it is deleted, and with it `include_extent`,
      `_child_identifier` and the merge's `by_shape` fold, which matched
      sources whose identifiers differed by the stamp alone (a shape now
      starts with the identifier, so the fold matched nothing new).
    - **What it moves.** The holder/sink rule alone: 0 plans over the extent
      files (single-process re-capture of the `-n 4` moves). The identity:
      the 9 moved files re-captured single-process on both trees move 73
      plans, rows green, 63 of them dimension-chain laws and derived-key
      domains. 21 lose two joins at the same CTEs. 20 add a CTE and lose one
      or two joins: two groupings of one padded join (`cooperative` and
      `cheerful` over flights, aircraft and models) read one shared join CTE
      instead of each repeating it. 32 differ in CTE naming and order only.
    - **Re-ablated after the identity change (each alone, rows green over
      the extent files; all kept).**
      - The domain read's widening of its solid parents' scope
        (`extent_free | domain_spans` in the group build): 17
        dimension-chain plans grow by two joins.
      - An absent reader's solid-slice test (`absent - asked.scope.extent_free`
        to `absent`): 68 plans move, 38 larger.
      - Select-merge's promotion (`promoted`): most moves are smaller, but a
        WHERE over a count beside its partial source gains a dedup CTE over
        the join (`test_unmodelled_regions`, 3 statements), and 10
        dimension-chain plans grow. Still a plan-size question.
    - **Gate.**
      - Corpus (206 statements, the tpc-ds aggregates included): 0 moved.
      - Fuzzer: 540/540.
      - Extent files (19,738 tests): green.
      - Suite: 61,102 passed, the same on `main` and on the branch; the 17
        failures are the credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main`: `-n 4` on both trees moves 566 keys.
        Every moved file outside the extent files and the README's known
        movers, re-captured single-process on both trees, moves nothing
        beyond CTE renames (CTE names follow the source identifier) and
        column order. The only shape changes are the 73 above.

73. **Seam 1's terms re-ablated after seam 72, and a fed gate keeps the
    padded plan only beside an absence test (landed; seam 1's nineteenth
    measured slice).**
    - **The premise.** Seam 72 took extent routing out of source identity
      and re-ablated three terms. Every other seam-1 term was last measured
      before it (seam 71), so a term the identity change made dead would
      still be standing. Each was ablated alone again (22 toggles), first
      over 37 extent test paths (5,507 tests, fail-fast), then the
      rows-green ones over the whole suite.
    - **No term is free.** Each fails rows or grows plans alone:
      - Rows: `padded_elsewhere` (the lone-source pin and
        `test_completion_keeps_its_padding_beside_a_domain_on_its_span`),
        `_without_completion_lookups` (`test_a_lookup_does_not_own_a_completion_kept_span`),
        `filtered_beside`, the `zero_on_empty` term of
        `evaluated_over_region` (`test_rowset_unread_region`), the unfed
        narrowing of `restated_over_region`, `SpanScope.held_on`'s carried
        half (8, `test_aggregate_by_a_carried_column_pairs_on_it`,
        `test_unsold_item_counts_no_lines`), the rowset generator's two
        `extent_free` reads (`test_region_no_handle_spells`), `held_spans`'
        extent-free exclusion in `_side_facts`, `_slice_scope`'s absent
        spans (aircraftless-model laws), `MergeNode._extent_free_partials`,
        `_extent_free_join` (aircraftless-model laws and a narrowing pin),
        source planning's partial filter (dimension-chain laws) and the
        select history's promotion (`test_unmodelled_regions` stops
        resolving). Source search's partial exclusion and network build's
        promotion stop first at a join-type pin in
        `test_planned_join_narrowing` (seam 71 measured 10 and 16 row
        failures).
      - Plans only: `_region_leaves` (its three pins; 2 statements grow a
        CTE and a join, and seam 71 keeps it as seam 1's target shape);
        `_side_facts`' clearing of inherited padding (`padded_by(extent_free)`):
        no CTE or join moves over the extent files, keys pair null-safely
        where they did not (+251 chars over 40 statements), and gcat's
        `test_a_narrowed_merge_rereads_its_keys` gains a LEFT join;
        select-merge's promotion (net 29 CTEs and 11 joins fewer over 171
        moved statements, but 10 grow a dedup CTE: a scan the promotion
        regrouped on the request's grain is regrouped after the join
        instead, `test_two_facts_partial_on_one_dimension`); an absent
        reader's solid-slice test (green, as seam 72 measured).
      - `fed_gate` alone: 3 pins, q22's size budget (1,477 to 2,262
        chars), and 62 moved statements, 14 of them in CTEs and joins: 20
        CTEs and 12 joins fewer in total, but 3 grow.
    - **The fed gate's premise was half right.** A statement-wide gate the
      region's rows feed (`avg(bal) by *`) kept the region PADDED on the
      reading that the padded plan is the smaller one. It is only beside an
      atom testing a value absent on the region (q22's `orders.id is null`,
      `reason is null`, `amount > 15 or amount is null`): the domain
      restates that atom at its join back too, and the padded plan tests it
      in place. Where every other atom is defined on the region's rows
      (`status is null`, `activity = 'dormant'`, `coalesce(flag, 1) = 1`,
      or the gate alone), the OWN domain is 2 to 5 CTEs and joins smaller
      (`customer_id >= avg(customer_id) by * and status is null`: 7 CTEs
      and 4 joins to 4 and 2). `_region_domain` now reads the gate only
      beside such an atom (`_tests_absence`).
    - **Gate.**
      - Suite: 61,107 passed (`main` 61,102, with the four new cases and
        one fewer skip); the 17 failures are `main`'s (credential-bound
        BigQuery, Snowflake and GCS tests).
      - Suite capture against `main`: `-n 4` moves 789 keys in 36 files.
        The 30 files outside the README's known movers, re-captured
        single-process on both trees, move 25 keys (47 statements) in two
        files, `test_derived_key_domain` and `test_total_beside_lookup_gate`:
        14 statements lose 36 CTEs and 24 joins between them, none grows in
        either, and the rest keep their counts (the domain groups the orders
        scan on its keys before the join back).
      - Corpus (204 statements): 0 moved. q22 keeps its plan.
      - Fuzzer: 540/540.
      - `test_v4_root_partition` pins the domain kind (OWN beside a defined
        atom, PADDED beside `order_id is null`) and the rows of both.

74. **A set pushed below leaves its feeder, and an unflown model enters
    beside a key its source binds partially (landed; seam 1's twentieth
    measured slice).**
    - **The premise.** Seam 73 left two plan-size leads (select-merge's
      promotion and `_side_facts`' clearing of inherited padding) and the
      unowned spans. Each was re-measured; one found a general optimizer
      defect, and the dimension-chain laws' open row seeds were re-read.
    - **A set pushed below dropped nothing.** `PredicatePushdownRemove`
      removed a pushed atom's set from `parent_ctes` only when it was
      existence-only; a set feeder (a hidden-output scan the atom reads) kept
      its edge, so the merge above re-projected a scan no atom read and
      `CollapseSingleParent` could not fold it. The removal now also drops
      each feeder whose every set address only the dropped atoms read
      (`_unread_feeders`). A set the select also reads (`CASE WHEN not
      exists (...)`) keeps its feeder: dropping by the surviving atoms alone
      lost it (`test_oracle_filters_laws` seeds 7636 and 46633). Corpus: 4
      statements one CTE fewer each (tpc-ds q23, q58, q83, and
      `test_derived_key_domain`'s pushed-set shape, now pinned:
      `test_a_set_pushed_below_drops_its_feeder`). q58's SQL is rebaselined
      (5,016 to 6,305 chars): the folded select reads the item table
      directly, and `_having_aliases` declines a HAVING alias beside a raw
      table, so the HAVING spells its sums out.
    - **Select-merge's promotion stays.** Its two costs were that stale
      feeder and a redundant DISTINCT. With the feeder fixed, dropping the
      promotion grows 10 statements and shrinks 2 over the extent files (net
      6 CTEs more; `status is null or amount > 15` goes 5 CTEs to 3). It is
      load-bearing for plan size, not routing residue. Closed.
    - **`_side_facts`' clearing is the rule.** Without it gcat's narrowed
      merge's RIGHT join becomes FULL and its keys pair null-safely: a side
      that already holds the span whole must not inherit its padding.
      Closed.
    - **The unowned spans are by design.** The census's remaining unowned
      spans are only the PADDED absence-test gates seam 73 kept: two row
      streams (the statement's and the WHERE's scan) each pad the region,
      and no domain is smaller there. Closed as a lead.
    - **An unflown model was dropped.** A unique property entered an
      extension row only beside a peer that bound its key (`_entry`'s
      `peers`). A model table complete on `model_code`, beside aircraft that
      bind `~model_code` and flights that hold `tail_num` whole, so had no
      region: the model no aircraft flies lost its row. A property now
      enters where the row holds it `~` or where its own source binds any
      key partially (`binds_partially`), and `peers` leaves `_entry` and
      `_carried`. The dimension-chain law now asserts the model's presence,
      not only that it adds no flight values: seeds 78, 156 and 321 go
      green; 77, 293 and 388 stay strict xfails (a count grouped by
      `tail_num` alone, which the select shows but the model's row lacks:
      FINAL pairs it on a NULL tail). `test_keyspace` pins the region.
      Plans: 93 tests move (+102 CTEs, +18 joins; 89 grow, 23 shrink),
      nearly all dimension-chain laws, each the new domain delivering the
      model's rows (`test_a_lone_source_owns_the_span_it_pads` keeps the
      tails no flight names with a LEFT join, rows green).
    - **Gate.**
      - Suite: 61,106 passed (`main` 61,106, with the two new cases and
        three new strict xfails, one fewer skip); the 17 failures are
        `main`'s (credential-bound BigQuery, Snowflake and GCS tests).
      - Suite capture against `main` (`-n 3`, CTE names normalized, tests
        whose statement count varies under xdist set aside): the feeder fix
        shrinks 182 tests by 197 CTEs, no join moves and none grows, across
        the oracle laws, `test_duckdb_subquery` and tpc-ds q23, q58 and q83;
        the keyspace fix moves the 93 above.
      - Corpus (204 statements): 4 moved, each one CTE fewer.
      - Fuzzer: 540/540.

75. **An aggregate over a region domain keys its rows apart, and a span
    spelled by a unique property reaches its key (landed; seam 1's
    twenty-first measured slice).**
    - **The premise.** Seam 74 left the aircraftless-model law's last three
      seeds (77, 293, 388) as strict xfails: a count grouped by `tail_num`
      alone beside a model no aircraft flies, which FINAL paired on a NULL
      tail and dropped. Traced, it is two defects, one on each side of the
      FINAL join. Measuring presence on the sibling law (an unflown tail)
      then found a third, in the keyspace.
    - **The count grouped every extension row into one NULL group.** Both
      region domains (`{model_code}` and `{model_code, tail_num}`) are one
      `aircraft_model LEFT JOIN aircraft` scan since seam 72, so the count's
      input holds the unflown model's row, with `tail_num` and
      `carrier_code` padding. Grouped by the select's minimized grain
      (`carrier_name, tail_num`: `tail_num` implies the model on every
      flight), every such model's row lands in one `(NULL, NULL)` group no
      reader can pair back to its model. An aggregate below a region domain
      now also groups by the keys its grouping implies and a region holds,
      where the grouping keys present there do not already tell the rows
      apart (`region_domains.key_aggregates_apart`): `model_code`, which
      splits no group where `tail_num` is present. Where the region holds
      the tail (seed 262 of the unaircrafted law, the model a completion of
      `{model_code, tail_num}`) nothing is added: the first cut added it
      there too, and FINAL turned its LEFT join FULL.
    - **FINAL then pruned the key it needed.** `reduce_concept_pairs` keeps a
      pair FD-implied by another only when that other pairs null-safely, and
      `tail_num` pairs null-safely only beside a key present on a region it
      is absent on (`_padded_alike`, seam 62). `_absent_beside` read its
      present keys off the requested concepts alone; `model_code` is not
      requested, so `(tail_num, model_code)` was never a pair, and FINAL
      joined on a strict `tail_num` and dropped the model. A region's own
      keys are present on it, requested or not.
    - **An unflown tail went unshown where the aircraft are sourced at
      `aircraft_id`.** A presence check over the unflown-tail law (draws
      whose select shows `tail_num`) found `NX` missing in 14 of 213, every
      one with `tail_num` a unique property of the aircraft's grain rather
      than its grain. Two keyspace reads stopped at the property:
      - `ModelFacts.reach_of` seeded each span with an empty `~` cause, so
        `_entry` (seam 74: a unique property enters only where the row holds
        it `~`) declined the aircraft's `tail_num` alternate, and the span
        reached nothing: `select tail_num, sum(group(seats) by id)` demanded
        no span. A span is the `~` its own lookup carries; it is now its own
        cause.
      - `Region.own_reach` counted a span only when it is a present key, so
        the region `{aircraft_id, model_code} ~[tail_num]` carried no
        output, and `undemanded_spans` marked `tail_num` unextended. A span
        spelled by a unique property of present keys is the row's own
        (`_spells_present_keys`).
      Each alone moves nothing that matters: with the demand alone, 4 draws
      that showed the tail through a padded plan stop (193 shown); a first
      cut that also let an aggregate folding its sink's row stream build it
      as the sink recovered those (201) but was not needed once the region
      carries the output, and is not landed. Both reads together: 213 of
      213.
    - **Rows.** No xfails remain in the dimension-chain laws. The
      aircraftless-model law asserts every draw's model row, and the
      unflown-tail law now asserts the tail's presence where the select
      shows `tail_num`. Pins (each red on `main`):
      `test_a_count_by_tail_keeps_each_aircraftless_model_apart` (two
      unflown models, each its own row),
      `test_a_per_flight_sum_by_tail_shows_the_tail_no_flight_names`, and
      `test_keyspace::test_a_span_spelled_by_a_unique_property_reaches_its_key`.
    - **The first cut keyed apart too much.** Grouping by every implied
      key a region holds split `select return_id, count(product_id)`'s NULL
      return group (`test_null_padded_key_groups_the_lines_it_does_not_name`):
      there the lines no return names and the product no line names are one
      group, since the select shows nothing else of them. The key is added
      only for a shown value the grain minimization pruned (`model_name`
      beside `tail_num`) that the region holds.
    - **One election moves to seam 1's target shape.** Seed 148 of the plain
      law (`carrier_name, tail_num, model_name, sum(...)`) pinned the
      lone-source meet: the row stream owned `tail_num` for the unflown
      aircraft's region. That region now carries a shown value, so it is a
      domain of its own (a holder), nothing is met, and the plan loses two
      joins. The meet pin moves to seed 79, where the row stream still owns
      the span (`_meet` still decides seeds 79, 280 and 438).
    - **Gate.**
      - Suite (on the commit before the narrowing): 61,175 passed; 19
        failures, 17 of them `main`'s credential-bound BigQuery, Snowflake
        and GCS tests, the other two the keyed-apart split and the meet pin
        above, both closed since (CI holds the final run).
      - Suite capture against `main` over the 65 files any of the four
        changes fires in (1,973 tests; `_absent_beside`'s set changes in
        1,947, mostly without moving a plan): 114 statements change shape,
        net 133 CTEs and 29 joins more, all but 4 in the dimension-chain
        laws (unflown tail 75, plain law 38, the two model laws 54 moved in
        all, counting same-shape moves). They grow by the domain that now
        delivers a region's rows (seam 74's pattern). Outside the laws:
        `test_unentitied_extension_rows` (two plans 2 joins fewer, one of
        them a CTE more) and `test_a_having_over_an_align_narrows_it` (6 to
        8 CTEs). Rows are green throughout.
      - Corpus (206 statements, aggregates included): 0 moved.
      - Fuzzer: 540/540.

76. **A completion-kept span is owned where its sources meet, and a slice of
    a side's rows anchors no extension (landed; seam 1's twenty-second
    measured slice).**
    - **The census (extent tests, 18,134 tests, before the change).** 4,683
      elections: 3,075 name a holder, 1,031 a completion sink
      (`_completion_owner`, 561 tests), 1,037 a meet (527 tests), 156 leave a
      span unowned and 40 one unpadded.
    - **The fold, re-measured.** Seam 66 found `_completion_owner` would not
      fold into the meet: three `test_unnest_filter_laws` draws
      (`licensed-count_by_species-4/8/9`) lose rows. Re-taken after seams
      67-75, the fold moves 29 keys over the extent tests, and those three
      draws are still the only row failures (beside the rule's own pins).
    - **The cause was the join typing, not the rule.** `species` is
      completion-kept (`sightings` binds `~species` beside `enrichment`).
      The completion rule handed it to the count, which reads every other
      exposer; the meet hands it to the trees' row stream, its one ROOT
      source, so the count's merge is extent-free for `species`. That merge
      joins the trees to an unnest of their lists. The unnest is a subset of
      the trees' rows (an unnest drops the owners whose list is empty), so
      it is partial on every key, `tree_id` included. `_extent_free_join`
      read it as a fact referencing the span and preserved it: the trees
      were right-joined onto it, the WHERE (`ecoregion_id > 1 or city =
      'B'`) narrowed that to INNER, and every tree with an empty or NULL list
      that passed on `city` was gone. A binder partial on the other side's
      own row keys (its grain less the span) holds a slice of those rows,
      not facts referencing the span, so it anchors nothing and the other
      rules type the pair. Against `main` alone the slice rule moves no
      result over the extent tests.
    - **Deleted:** `_completion_owner`, `_maximal`, `_prefer`,
      `ExtentOwnership.joined` and `.met`, `Completion.supplies` and
      `Keyspace.completion_supplies`. One sink rule owns every elected span.
    - **Kept, re-measured on top of the fold.** `_without_completion_lookups`
      fails only the plan assertion of `test_a_lookup_does_not_own_a_completion_kept_span`
      (the notes lookup is completed against `customers` first): a plan-size
      rule. Dropping the meet fails 15 (rows in `test_derived_key_domain`
      and `test_padded_null_pairing`), and `padded_elsewhere` 7.
    - **Seam 1's map re-taken after seams 74-76** (each term alone over the
      extent tests; failures counted to the first four):
      - Rows: `filtered_beside` (3), the `zero_on_empty` and unfed terms,
        `fed_gate`, `SpanScope.held_on`'s carried half, the rowset
        generator's body spans and handed-over handles, `held_spans`'
        extent-free exclusion (8), `_extent_free_join` (15),
        `_slice_scope`'s absent spans, `MergeNode._extent_free_partials`,
        source planning's partial filter (12), the select history's
        promotion (`test_two_facts_at_one_grain`), source search's partial
        exclusion (9) and network build's promotion (8, both at the
        join-typing pins), `relation_only` (the two rowset declared-join
        rows), the meet's domain exclusion (the lone-source pin) and FINAL's
        cover preference.
      - `_region_leaves`: its three pins, as before.
      - Rows green over the extent tests: `_side_facts`' clearing of
        inherited padding (gcat's `test_a_narrowed_merge_rereads_its_keys`
        still fails without it, seam 74), select-merge's promotion (seam 74:
        plan size), and the two below.
      - The absent reader's solid-slice test and the domain read's widening
        of its solid parents' scope are rows-green but grow plans: captured
        under `-n 4` against the map's base, 157 and 358 statements move,
        every one larger by joins (+881 and +1,976), no CTE count changed.
        Both stay, as plan-size rules.
      - The WHERE-clause test's row was not toggled in this run (its switch
        was left unpatched); this seam's earlier run, one plan assertion red,
        stands.
    - **Pins.** `test_completion_owner` is rewritten for one rule: the row
      stream an aggregate reads owns `cust_id`; shape 46's `genus` (the
      trees' row stream and the species dimension, neither reading the
      other) is unowned and each branch pads it, rows green; and
      `test_an_element_gate_keeps_the_trees_with_an_empty_list` holds the
      slice rule (red without it).
    - **Gate.**
      - Extent tests: 18,132 passed. Captured under `-n 4` against the base,
        289 keys move; re-captured single-process on both trees, 6 do: three
        `test_dimension_chain_oracle_laws` plans (same CTEs and joins, one
        key pairs null-safely, +19 to +40 chars; rows green), the rewritten
        pins and `test_ingest` (a known mover).
      - Corpus (206 statements, the tpc-ds aggregates included): 0 moved.
      - Fuzzer: 540/540.
      - Suite: 61,176 passed; the 17 failures are `main`'s credential-bound
        BigQuery, Snowflake and GCS tests.

77. **A key a merge does not extend is typed by one rule (landed; seam 1's
    twenty-third measured slice, the first on the merge side).**
    - **The premise.** Two rules said "this `~` mark grants no row intent
      here". `_extent_free_join` did it for a span another group owns:
      anchor the side referencing it, whatever the other side is.
      `_partial_domain_join`'s undemanded branch did it for a `~` key the
      merge never emits, or a span of a region nothing demands
      (`SpanScope.unextended`), but only where one side's grain is the join
      keys (the register's "fact-to-dimension grain anchor").
    - **Measured first.** A census over the extent files, the join matrix
      and tpc-h (3,309 tests, about 20,600 typings on a `~` key) typed each
      pair both ways. Folding the undemanded keys into the extent-free rule
      changed about 290 typings, all in the dimension-chain laws, in two
      classes:
      - 239 the grain anchor kept FULL because the dimension is sourced at
        another grain: flights beside aircraft stored at `aircraft_id`,
        joined on `tail_num`, a unique property. The pair is a fact and its
        dimension; nothing demands the unflown aircraft. The fold anchors the
        flights.
      - 53 a `~` lookup keyed by the span (`aircraft_model` binding
        `~model_code`). `_extent_free_join` handed these on; the grain anchor
        anchored the other side. The fold now does that itself: a lookup's
        rows the other side lacks are extension rows.
    - **The rule.** `_unextended_join` (was `_extent_free_join`) types every
      key `_unextended` names: a span another group owns, and, unless an
      authored relation types the pair, a span of an undemanded region or a
      `~` key the merge never emits. The undemanded branch of
      `_partial_domain_join` is deleted; that function keeps its host branch
      and the FULL. `SpanScope.declined` names `extent_free | unextended`,
      which source planning's completion filter and the rowset boundary
      spelled out.
    - **The authored exception is load-bearing.** A first cut folded the two
      key sets into one field, which let an undemanded span override an
      authored relation: gcat's `test_join_discovery_two` LEFT-joined the
      organizations (`org.code` is unextended, and the launch dashboard
      authors the relation). The fields stay apart and the relation types
      its keys, as the grain anchor's `not authored` did.
    - **Measured, not landed.** Treating extent-free `~` bindings as complete
      at the scan (one promotion instead of the join rule) types about 4,300
      preserving joins INNER and loses peer facts' FULLs. Feeding
      `unextended` to `_side_facts` too (padding clearing, held spans) fails
      17 row tests (dimension-chain laws, the lone-source pin).
    - **Pins.** Three hand-built unit helpers built `JoinFacts` with no
      `demanded_domains`, so every key read as undemanded; they now demand
      their keys, as the merge they stand in for does
      (`test_join_padding_provenance`, `test_join_walk_plan_order`,
      `test_utility`, `test_joins`).
    - **Gate.**
      - Suite: 61,327 passed (`main` 61,326); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main`: `-n 4` moves 237 keys. Re-captured
        single-process on both trees (14 files, 5,836 tests), 46 move: 37
        dimension-chain laws, 3 `test_role_alias_returns_filter`, one each of
        `test_unentitied_extension_rows` and `test_non_benchmark_queries`, and
        `test_unbuilt_sources` (temp paths). Over the 45 real ones: 12 joins
        fewer, 4 CTEs more, 519 chars shorter; 14 grow on some measure. Rows
        green throughout.
      - Corpus (206 statements, aggregates included): 0 moved.
      - Fuzzer: 540/540.

78. **A span the group does not extend is one promotion in source search
    (landed; seam 1's twenty-fourth measured slice, the merge side's second
    and last of its two halves).**
    - **The premise.** Seam 77 made one join-typing rule for a key a merge
      does not extend. Source search still spelled the same fact two ways. A
      span another group owns (`SpanScope.extent_free`) was promoted: network
      build's candidate and select merge's partial map read the fact's `~`
      column as a full binding. A span of a region nothing demands
      (`unextended`) went through a side channel instead: the search's
      `partial_ok` terminals scored a partial binding as full, and
      `_binds_undemanded_span_partially` kept such a one-scan solution off
      `_direct_source`. Both say "the dimension's other members are rows this
      group does not read".
    - **The rule.** Network build (`promoted=`), select merge (`promoted`,
      `excluding=`), the select history's key and the network verdict key
      read `SpanScope.declined`. Deleted: `SourceNetwork.partial_ok` (its
      field, signature entry and `full_binders` branch, and the two reads in
      `network_search`), `build_source_network(partial_ok=)`,
      `_undemanded_reach_keys` and `_binds_undemanded_span_partially`.
      `_complete_partial_requested` already read `declined`.
    - **Join typing's copy was a restatement.** `JoinFacts.unextended_keys`
      is gone, and `get_node_joins(unextended_spans=)` with it. Its one
      caller already takes `unextended` out of the demanded domains, so
      `_unextended`'s `keys - demanded_domains` term held every such key.
      Ablated alone, it moved no plan over the extent tests (single-process
      re-capture).
    - **Measured and kept (each alone over the extent tests).**
      - `_complete_partial_requested`'s `declined` filter: 45 row failures
        (dimension-chain laws, `test_licensed_transitive_dim_extends`,
        `test_padded_model_matches_prejoined`,
        `test_full_kept_when_only_coalesced_key_proven`).
      - The merge's `demanded_domains -= unextended`: 25 row failures
        (`test_address_only_rows_stay_their_own`, the undemanded-region
        `test_materialization_invariance` cases, tpc-h q9,
        `test_partial_fact_beside_its_complete_dimension_is_typed_inner`).
        This is now join typing's only read of `unextended`.
      - The carriers stay on `extent_free`: `MergeNode._extent_free_partials`,
        the rowset's handed-over handles, `SpanScope.held_on` and
        `_side_facts`. They mark another group's rows, and an undemanded
        region has no such rows (seam 77 measured `_side_facts` at 17 row
        failures).
    - **What moves.** 18 plans shrink by one CTE at the same joins (two more
      regroup a scan; see the gate): 17
      dimension-chain laws and `test_a_sum_beside_the_domain_reader_sums_no_padding`.
      The tails of the undemanded model region were read off a second
      aircraft table (`aircraft_by_aircraft_id`, regrouped to `tail_num`).
      Promoted, the `~model_code` scan the per-flight sum already joins binds
      them, and FINAL reads that one CTE
      (`test_an_undemanded_span_reads_the_scan_the_sum_reads`, red on
      `main`).
    - **Gate.**
      - Extent tests (209 files, 18,199 tests): green. Captured under `-n 4`
        against `main`; the moved files re-captured single-process on both
        trees move the 18 above and nothing else.
      - Suite: 61,326 passed; the 17 failures are `main`'s credential-bound
        BigQuery, Snowflake and GCS tests.
      - Suite capture against `main`: `-n 4` on both trees moves 500 keys.
        Every moved file outside the README's known movers, re-captured
        single-process on both trees, moves the 18 above plus two
        `test_duckdb_aliased_dim_attr_join_axis` statements
        (`fact_key_beside_dim_attr` and its twin). Those keep their CTEs and
        joins but regroup the returns scan in its CTE as well as at FINAL,
        and their rows are unchanged. The returns scan binds the undemanded
        `~customer_sk`. `_binds_undemanded_span_partially` had kept that
        one-scan solution on the bridge emitter. Promoted, it goes to
        `_direct_source`, as an extent-free span's already did, and that path
        regroups a scan finer than the request. The rest are column order.
      - Corpus (206 statements, the tpc-ds aggregates included): 0 moved.
      - Fuzzer: 540/540.

79. **The merge's marks and the rowset boundary read declined spans as one
    set, and join typing reads the scope (landed; seam 1's twenty-fifth
    measured slice, the carriers' first).**
    - **The premise.** Seam 78 made source search read `SpanScope.declined`
      (`extent_free | unextended`). The carriers below it still read
      `extent_free` alone, on seam 78's reading that an undemanded region has
      no rows held elsewhere. That holds for what an extension row *carries*,
      but a carrier also marks the span itself, and source search now
      promotes a fact's `~` column on an undemanded span as it does on an
      owned one. So every remaining group-level read of `extent_free` was
      ablated alone, and then in turn moved to `declined`, over the 128 test
      files naming extents, regions, aircraft or the dimension-chain laws
      (10,709 tests, `-n 4`, about four minutes a run). A control run of the
      unchanged tree moved 19 keys in 5 files (`test_padded_null_pairing`,
      `test_unmodelled_regions`, `test_duckdb_partial_key_assembly`,
      `test_ingest`, `test_mocking`: order only). Those 5 are the noise floor
      below.
    - **Landed (each alone, and together, beyond the noise: 0 plans, rows
      green).**
      - The merge's partial marks read `declined`
        (`MergeNode._declined_partials`, was `_extent_free_partials`). A
        merge that does not extend an undemanded span holds only the
        members its facts bound, as it does for a span another group owns.
      - The rowset boundary hands over the regions of `declined`, the same
        set it plans its body without. Its two reads (the body spans and the
        handed-over handles) are one list of regions, and
        `RowsetWitness.body_spans_of` is gone.
      - An absent reader's solid-slice test reads `declined`
        (`absent - asked.scope.declined`).
      - `SideFacts.span_bindings` reads the side's partial marks alone. The
        `extent_free` term restated them: `_bound_alike` is only asked of a
        key both sides mark partial.
      - The merge no longer filters its extent-free marks by
        `unfiltered_partials` (the consumer proofs' mask). Only a FULL
        join's operand order moved.
      - `get_node_joins` takes the merge's `SpanScope` (`scope=`) in place
        of `extent_free_spans=` and `keyspace=`, and subtracts the
        undemanded spans from the demanded domains itself, so join typing
        reads one routing object. `SpanScope.held_on` is renamed `carries`:
        `Keyspace.held_on` means something else (a value present on a
        region's row).
    - **Measured and kept.**
      - `carries` on `extent_free - absent`: without the `absent` term, 2
        failures (`test_a_declined_span_carries_what_its_region_holds_unless_absence_declined_it`,
        `test_a_narrowed_merge_lets_its_consumer_narrow_the_merge_it_joins`).
        On `declined - absent` (an undemanded region's padding carries what
        its rows hold): rows green, but 6 dimension-chain plans turn an INNER
        join FULL and grow by a coalesce; 12 shrink by a few characters.
      - The rowset's carried handles (`carries`, against membership in the
        handed-over spans alone): 2 failures (`test_unsold_item_counts_no_lines`).
      - `_slice_scope`'s `absent` union: 2 failures.
      - `_declined_partials`' preserved complete binder (a side the joins
        preserve binding the span whole holds every member): rows green, 180
        plans move, 96 larger (INNER joins go LEFT, `test_rule_soundness_laws`).
        Its first test (some side binds the span partially): 6 plans grow.
      - `_side_facts`' padding clearing on `declined`: rows green, mixed
        (3 plans lose two joins, 3 grow: an INNER goes RIGHT, a FULL INNER).
        Together with `carries` on `declined`, the same 3 shrink and the same
        6 grow.
      - `_side_facts`' held-span exclusion on `declined`: 17 row failures
        (the dimension-chain laws, the lone-source pin), seam 77's number.
        Passing `declined` as join typing's extent-free keys fails the same
        17, through this exclusion.
      - `JoinFacts.extent_free_keys` dropped (the demanded domains alone):
        372 failures.
    - **What is left reading `extent_free`.** `SpanScope.carries`,
      `_side_facts` (held spans, inherited padding) and
      `JoinFacts.extent_free_keys`, plus the scope builders and
      `_slice_scope`. Each is load-bearing alone above. They are the four
      places a group reads "another group holds these rows"; everything that
      only means "this group does not extend the span" now reads `declined`.
    - **Gate.**
      - Extent files (128 files, 10,709 tests): green, and the landed set
        together moves only the control's noise plus one FULL join's
        operand order (`test_an_unflown_tail_adds_no_flight_values[68]`).
      - Suite: 61,431 passed (`main` 61,430, with the one new pin); the 17
        failures are `main`'s credential-bound BigQuery, Snowflake and GCS
        tests.
      - Suite capture against `main`: `-n 4` moves 490 keys. The 23 moved
        files outside the README's known movers, re-captured single-process
        on both trees (9,797 statements), move 7 keys, none in CTEs, joins or
        length: the FULL operand order above, and column order or temp names
        (`test_fixed_value_lifecycle_laws`, `test_duckdb_validate`, the
        BigQuery and GCS temp tables).
      - Corpus (208 statements, the tpc-ds aggregates included): 0 moved.
      - Fuzzer: 540/540.
      - `test_an_undemanded_span_carries_only_itself` pins the asymmetry: a
        declined span is marked itself, but what an undemanded region's row
        carries is not.

80. **The rows another group holds are a set of their own (landed; seam 1's
    twenty-sixth measured slice, the carriers' second).**
    - **The premise.** Seam 79 left four readers of `SpanScope.extent_free`
      alone (`carries`, `_side_facts`' held spans and inherited padding,
      `JoinFacts.extent_free_keys`) and named the next cut: give "the rows
      another group holds" a carrier of its own. `extent_free` was one set
      for two reasons, `suppressed | owned` (another group, or the plan
      reading this one, holds the rows) and `absent_spans` (none of the
      group's values exists on the region), with `absent` stored beside it
      so `carries` could take it back out. A census of the merges join
      typing reads over the extent files (52,301) found the two apart in
      101 (an absent span held by no one) and overlapping in 71.
    - **Measured (each alone over the 131 extent files, 10,712 tests,
      against a control whose noise is 4 to 5 order-only keys).**
      - `_side_facts`' inherited-padding clearing on the held rows alone:
        0 plans.
      - `_side_facts`' held-span exclusion on the held rows alone: 0 plans.
      - `carries` on the held rows, with or without the absent spans taken
        out: 0 plans (the unit pin of the absent case fails without).
      - Join typing's extent-free keys on the held rows alone: 9 row
        failures (`test_an_unflown_tail_adds_no_flight_values`,
        `test_a_witness_own_partial_binding_pads_its_region`,
        `test_a_narrowing_that_widens_a_consumer_is_backed_out`). Absence
        types a join.
      - Join typing on `declined` whole (with the two `_side_facts` reads on
        the held rows): 0 plans over the extent files, but gcat's
        `test_join_discovery_two` fails. An authored relation types an
        undemanded span (seam 77's exception), and `declined` hands it one.
      - Absence folded into `unextended` (it leaves the demanded domains,
        and join typing reads the held rows alone): 0 plans, gcat green.
        An absent span is typed as an undemanded region's: the merge has
        no row of it to make.
    - **The rule.** `SpanScope` is the keyspace and two sets. `held`: spans
      whose rows another group of the plan, or the plan reading it (a
      rowset body's reader, was `owned`), holds. `unextended`: spans whose
      regions hold no row for the scope, because nothing in the statement
      demands them or, for a group, its grouping is absent on them
      (`absent_spans`). `declined` is their union. The carriers read
      `held`: `carries` (less `unextended`), both `_side_facts` reads, and
      join typing (`JoinFacts.held_keys`, was `extent_free_keys`).
      Deleted: `SpanScope.extent_free`, `absent` and `owned`, and
      `_final_span_scope` (with `owned` the root's `held`, the FINAL scope is
      the plan's own). `_slice_scope` and `_group_span_scope` add a group's
      absent spans to `unextended`, and the region domain's solid merge
      adds its spans to `held`.
    - **What is left of seam 1.** The scope now says, per span, why a group
      does not extend it, and every reader of "another group holds these
      rows" reads that one set. Each of those readers stands for the held
      rows as a span set the merge consults; the redesign is to make them
      a leaf the merge joins (the region domain), which is the election and
      `region_domains`, not the scope.
    - **Gate.**
      - Extent files (131 files, 10,712 tests): green; the landed set moves
        only the control's noise.
      - Suite: 61,447 passed (`main` 61,446); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests (`main`'s run
        also timed out `test_copy_perf` once).
      - Suite capture against `main`: `-n 4` moves 254 keys in 5 files.
        `test_validation_laws` is a known mover; the other 4
        (`test_oracle_spellings_laws`, `test_oracle_sweep_laws`,
        `test_padded_population_gate`, `test_fixed_value_lifecycle_laws`),
        re-captured single-process on both trees (6,686 statements), move 0.
      - Corpus (204 statements): 0 moved.
      - Fuzzer: 540/540.

81. **A bucketless region is a leaf, not a routed span; the holders are the
    region domains (landed; seam 1's twenty-seventh measured slice, the
    election's first since seam 76).**
    - **The premise.** Seam 80 left the held rows as a span set every merge
      reads (`SpanScope.held`, fed by `ExtentOwnership.suppressed_for`) and
      named the redesign: the held rows as a leaf the merge joins. Seams 77
      to 80 changed what a declined span means (a full binding in source
      search, typed by what the merge holds), so the election's terms seam
      73 mapped were re-ablated first.
    - **Census.** An ownership census over the whole suite (61,447 passed)
      read 5,375 elections in 111 test files: 3,282 with a region-domain
      holder, 102 with a leaf holder (ROW_STREAM or BOUNDARY), 1,813 with a
      sink, 41 with a span both held and met (`padded_elsewhere`), 49 with
      an unpadded span, 341 with an unowned one. Those 111 files plus
      `tests/core/processing` and `tests/generators` are the extent set
      below (8,880 tests).
    - **Measured (each alone over the extent set, against `main`, whose
      noise is order-only: gcat's `test_environment` and
      `test_rank_beside_partial_merge`).**
      - A leaf's spans held from the groups off its line (`suppressed_for`
        less the leaves'): 0 failures, 0 plans.
      - The leaves out of the election (their spans elected and met): the
        3 unit pins of the leaf rule, and one rowset plan grows a CTE and a
        join (`test_rowset_matches_direct_on_two_families[rowset_query3]`).
        The growth is the cover's alone: dropping its leaf branch
        (`final_cover.elect_cover`) moves the same plan.
      - The cover's leaf branch for every holder (a domain's reader stands
        in for the domain): rows green, 2 plans grow a CTE, 2 lose two
        joins. Not landed.
      - `padded_elsewhere` dropped (a domain's span is never also met): 1
        unit pin (`test_a_lone_source_owns_the_span_it_pads`), 0 plans.
        Seam 70's re-ablation had lost the unordered customer's row here;
        seams 77 to 80 typed that join by what the merge holds.
      - The unpadded spans held from no group: 0 failures, 0 plans.
      - `_without_completion_lookups` dropped: 2 pins, 54 plans grow.
      - The sinks held from no group (every branch pads a met span): 1 row
        failure (`test_a_lookup_does_not_own_a_completion_kept_span`), 52
        plans grow and 58 shrink.
      - A region domain's spans held from no group: 157 failures.
      - `filtered_beside`: 10 row failures; `fed_gate`: 5 (pins and a
        domain-kind law); `evaluated_over_region`'s `zero_on_empty`: 12;
        `restated_over_region`'s unfed narrowing: 4 row failures;
        `_slice_scope` (the reader's slice sourced under its parent's
        scope): 11; `_absent_witness_spans`: 9. Each also moves plans both
        ways. Seam 73's verdict on them stands.
    - **The rule.** A region domain is the only holder: it holds every
      region its spans keep apart, a region without a domain included. The
      group a bucketless domain names (`_region_leaves`) is a leaf
      (`ExtentOwnership.leaves`, span to group): its rows reach its readers
      as any source's do, so its spans are neither elected nor declined,
      and the cover reads them off the leaf or a reader of it. A span only
      lookups expose is not elected. Deleted: `padded_elsewhere`,
      `ExtentOwnership.unpadded`, `_meet`'s domain exclusion, and the leaf
      holders. Holders, sinks and leaves are disjoint, so `owner` reads one
      map each.
    - **What is left of seam 1.** The leaves are the end state for two of
      the five region kinds. The other three route: an OWN domain's spans
      are held from every group off its line (157 failures without), and a
      RELATION, PADDED or completion-kept span is met (sinks; 110 plans
      move without). The next cut is a domain as a leaf: what its holding
      does that its join back does not, which the 157 failures say is not
      nothing. Most are `test_derived_key_domain`'s row laws (a derivation
      below an aggregate, a padded NULL beside the value NULL, a completion
      beside the domain on its span): a group off the domain's line pads
      its own copy, and a value derived on it reads padded rows. The rest
      are thelook plan-size pins and join-narrowing proofs.
    - **Gate.**
      - Extent set (111 files, `tests/core/processing`, `tests/generators`;
        8,880 tests): green, and only the control's order-only noise moves.
      - Suite: 61,448 passed (`main` 61,447: a Rust example binary built
        mid-run turns a skip into a pass); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main`: `-n 4` moves 407 keys. The 19 moved
        files outside the README's known movers, re-captured single-process
        on both trees (7,803 tests), move 26 keys, none in CTEs, joins or
        length: grain-check column order, a worktree path, a port.
      - Corpus (206 statements, the tpc-ds aggregates included): 0 moved.
      - Fuzzer: 540/540.

82. **A lone source holds its region's rows; leaves are holders, found by
    the meet (landed; seam 1's twenty-eighth measured slice).**
    - **The premise.** Seam 81 named a leaf off its region's bucketless
      `DomainKind` (`_region_leaves`: the row stream for ROW_STREAM, the
      boundary for BOUNDARY) and routed nothing for it, while a RELATION or
      PADDED span was met. Over the whole suite, 95% of the met spans (304 of
      the first 319 the census read) were met at the row stream itself: a
      lone source, which pads its own copy and reads no other.
    - **Measured.**
      - Every sink dropped (each branch pads a met span; the cover reads
        no sink): row loss. `select customer_id, bucket, sum(target) by
        bucket where coalesce(sum(target) by bucket, 0) = 0` over
        `TWO_REGIONS` returns `(3, NULL, 5)`: the sum's own padding pairs
        the orderless customer with the value-NULL bucket's target. The
        meet of two sources is load-bearing.
      - Every meet at a ROOT group a holder (its readers extend): a lookup
        reading the stream completes `notes` against `customers` again
        (`test_a_lookup_does_not_own_a_completion_kept_span`). A
        completion-kept span's copies are a complete source's rows, so its
        readers must hold it.
      - A meet at a ROOT or ROWSET group a holder where its region has rows
        of its own: rows green, but a RELATION whose copies meet at a ROOT
        reading another exposer becomes a leaf, and 6
        `test_rowset_declared_join_pairing` plans move.
      - A meet reading no other exposer a holder where its region has rows
        of its own: landed (the gate below). One plan moves.
    - **The rule.** `_meet` names the group where a span's copies meet. If
      it reads no other exposer it is the span's lone source, and for a
      region with rows of its own (not only completion-kept, not only a
      base-region completion) it holds them: a leaf, in
      `ExtentOwnership.holders` beside the region domains, so its readers
      extend and every group off its line holds the span (seam 81 measured
      that holding a leaf's spans off its line moves nothing). Every other
      meet is a sink. That names the same group the ROW_STREAM and BOUNDARY
      kinds did, so `_region_leaves`, `_holds_rows`, the `bucketless`
      argument and `ExtentOwnership.leaves` are deleted; `DomainKind` no
      longer reaches the election. The cover reads a leaf's span off a
      reader of it where the holder is not a domain group.
    - **What is left of seam 1.** Holders are every group holding a
      region's rows: its domain or its lone source. The sinks are the
      completion-kept and base-region completion spans (a complete source's
      rows, which no leaf can hold) and the copies two sources pad (the meet
      above); the unowned spans are copies no exposer reads together. The
      next cut is the multi-source meet: a domain for the region two
      streams pad, or a rule for which stream's copy is the region's.
    - **Gate.**
      - Suite: 61,449 passed (`main` 61,448); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 3` and `-n 2`): 1,045 keys outside
        the README's known movers moved. Re-captured single-process on both
        trees, 19 move: a port, column order in the fixed-value laws, and
        one plan, `test_gcat::test_extra_filter_two`, whose FINAL INNER join
        swaps its operands (same CTEs, joins and length; an equality join,
        so the same rows). None grows.
      - Corpus (204 statements, and the 3 tpc-ds aggregates under their
        working path): 0 moved.
      - Fuzzer: 540/540.

83. **The meet is retired: a region is held by its source, a completion is
    padded by its sources (landed; seam 1's twenty-ninth measured slice).**
    - **The census (whole suite against `main`, 61,449 passed).** 1,739
      elections name a sink. Of their sinks, 1,178 are completion-kept spans
      and 1,017 base-region completions: 1,562 at a lone ROOT source with
      no feeder, 465 at a ROOT reading another (the row stream reading a
      WHERE's scan), 166 at an aggregate and 8 at a BASIC over two sources;
      19 are regions with rows of their own whose
      copies two sources pad (the multi-source meet seam 82 named). A sink
      at a lone source with no feeder pads alone: it is already "each
      source pads its copy".
    - **A region's copies: the row stream holds them.** At a multi-source
      meet the statement's row stream (`RootReason.ROW_STREAM`) holds the
      region, as a lone source does: it and its readers extend, and every
      other source (a WHERE's own scan, a gate's) pairs on solid keys. The
      first cut lost a row: over `TWO_REGIONS`, `where coalesce(sum(target)
      by bucket, 0) = 0` returned `(3, NULL, 5)`. The cover read `bucket`
      off the first reader of the leaf in its order (the `sum(target) by
      bucket` beside the WHERE), and FINAL joined the sum onto the
      orderless customer's padded NULL bucket null-safely. It now reads a
      leaf's span off the reader furthest down (the WHERE's test, which
      reads both), the group the sink was: the row holds and the plan is
      the sink's. Named without the meet (`_region_source`: the exposer no
      other exposer of the span is upstream of, else the row stream among
      them), the same rule also holds two sources nothing reads together
      (`avg(customer_id) by *` scanned for the WHERE beside the statement's
      rows), which seam 66 left unowned: rows and plan unchanged.
    - **A completion's copies: each source pads alone.** Every source of a
      completion-kept or base-region completion span joins the complete
      source and pads its own copy, so every copy holds every member. Each
      scan or rowset boundary exposing the span pads it
      (`ExtentOwnership.completions`, `_row_sources`), and nothing past
      them does: the groups that met the copies now pair them on solid
      keys and lose nothing. A lookup is still no source of a
      completion-kept span (`_without_completion_lookups`), and readers
      still hold (seam 82: a lookup reading the stream completes `notes`
      against `customers` again). Two streams nothing reads together each
      pad their copy, as seam 76's unowned span did.
    - **The rule.** `ExtentOwnership` is `holders` (a region's domain, or
      the source holding a region without one: it and its readers extend)
      and `completions` (span to the sources that pad it, alone).
      Deleted: `_meet`, `ExtentOwnership.sinks` and `owner`. The cover reads
      the holder. `extends` is the holder's line, or the completion's
      sources.
    - **What is left of seam 1.** The election is now one rule per span
      kind, with nothing met or ranked: a region's rows are held by one
      group, a completion's by each source. What remains is the plumbing
      that reads the held rows as a span set (`SpanScope.held`,
      `_side_facts`, `JoinFacts.held_keys`, `region_domains`' solid-row
      terms) rather than as a leaf the merge joins; seams 73 and 81 found
      each term load-bearing alone. A region span with several sources and
      no row stream among them is still unowned (each branch pads).
    - **Gate.**
      - Suite: 61,449 passed on `main`, the same here less the 10
        election pins rewritten for the rule; the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 4`): 336 keys moved, none in an
        outcome. The 22 moved files outside the rewritten pins, re-captured
        single-process on both trees (5,210 keys), move 7: temp-table names
        and worktree paths, and gcat's `test_environment`. No plan moves.
      - Corpus (204 statements): 0 moved.
      - Fuzzer: 540/540.

84. **The carriers re-ablated after seam 83; the solid merge holds no
    domain span (landed; seam 1's thirtieth measured slice).**
    - **The premise.** Seam 83 left the election one rule per span kind and
      named what remains: the plumbing reading held rows as a span set
      (`SpanScope.held`, `_side_facts`, `JoinFacts.held_keys`, `carries`,
      `region_domains`' solid-row terms). Seams 73 and 81 had found each
      load-bearing, but against an election with meets and sinks.
    - **The extent set.** A census over the whole suite (61,620 passed)
      names 110 test files where an election holds or pads a span; with
      `tests/core/processing` and `tests/generators` that is 8,628 tests.
      Of the elections, 1,917 pad a completion and one test (two spans of
      `test_filtered_rowset_keeps_the_superset_rows_it_misses`) leaves a
      span unowned.
    - **Measured (each alone over the extent set, against a control whose
      noise is order-only: gcat's `test_environment` and
      `test_rank_beside_partial_merge`).**
      - The solid merge below a region domain adding the domain's spans to
        `held`: 0 failures, 0 plans, over 5,664 firings in 1,764 tests.
      - `_side_facts`' held-span exclusion: 21 row failures
        (`test_duckdb_rowset_null_group_rejoin`, `test_rowset_unread_region`).
      - `_side_facts`' nullable clearing on held spans: rows green, 12 plans
        move, 5 longer: the dimension-chain laws pair `model_code` null-safely
        where it paired on plain equality. Kept: more work than `main`.
      - `JoinFacts.held_keys`: 356 failures, 1,334 plans.
      - `SpanScope.carries` on held spans: 9 failures (6
        `test_aggregate_by_a_carried_column_pairs_on_it`, 2
        `test_unsold_item_counts_no_lines`, its unit pin), 127 plans.
      - Completions out of the election: 5 failures (one row,
        `test_a_lookup_does_not_own_a_completion_kept_span`, and 4 election
        pins), 50 plans, 51 statements longer.
      - `_without_completion_lookups`: 2 failures, 55 plans.
      - The holders out of the election: 162 failures (47
        `test_derived_key_domain`, 27 dimension-chain laws, 22
        `test_padded_null_pairing`), 2,274 plans.
      - `filtered_beside` 10, `fed_gate` 5, `evaluated_over_region`'s
        `zero_on_empty` 12, `_slice_scope` 11, `_absent_witness_spans` 9
        failures: seam 81's counts, unchanged.
    - **The rule.** An aggregate evaluated over a region computes its
      row-stream arguments on the solid rows and then the domain pads them.
      The solid merge is built under the group's own scope: the domain's
      spans are not added to `held` there. Its parents are off the domain's
      line and were built holding the span (`held_from`), so nothing they
      emit is padding for the merge to pair or extend.
      Deleted: that scope, `ExtentOwnership.unowned` (read by nothing: a
      span no rule elects is padded per branch either way, and the census
      plugin now derives it), and `_resourced_root_contributor`'s
      `suppressed` argument (FINAL re-sources a ROOT under its
      `RootRequest.scope`, the scope it was built under, which made the
      re-derivation redundant). `suppressed_for` is `held_from`, read once,
      by `_group_span_scope`, the one place a group's scope is made.
    - **What is left of seam 1.** Every carrier of the held rows fails rows
      alone, so the harvest is over. What remains is the redesign seam 81
      named: a region domain as a leaf the merge joins, which is what the
      162 failures of holding no domain span describe (a group off the
      domain's line pads its own copy, and a value derived on it reads padded
      rows).
    - **Gate.**
      - Suite: 61,621 passed (`main` 61,620: a Rust example binary built
        mid-run turns a skip into a pass); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 4`): 812 keys moved in 35 files.
        Re-captured single-process on both trees (10,188 keys), 29 move, none
        in CTEs or joins: grain-check column order in the fixed-value laws,
        `test_cli_consistency`'s statement count, temp-table names and paths,
        gcat's `test_environment`. No plan moves.
      - Corpus (204 statements): 0 moved.
      - Fuzzer: 540/540.

85. **A region's holder is a leaf its readers read; the election holds only
    completions (landed; seam 1's thirty-first slice, the redesign's first).**
    - **The premise.** Seam 84 named what is left of seam 1: a region
      domain as a leaf the merge joins rather than a span set the election
      routes. The FINAL plan already joins a domain as a leaf: over
      `TWO_REGIONS`, `select customer_id, bucket, target` is the targets
      and customers domains FULL-joined onto the orders stream on solid
      keys. Holding a domain's span from a group (`held_from`, seam 84's 162
      failures without it) only tells a group off the domain's line that
      the leaf has those rows.
    - **Measured.**
      - A shadow at every merge of `test_derived_key_domain` and
        `test_padded_null_pairing` (1,865 merges): the domain spans the
        election held were the domain spans the node does not read
        (`base_node.region_reads`) at 1,854. The 11 others are a membership
        set's FINAL (`test_membership_set_sourced_beside_its_probe`,
        `test_null_probe_is_not_a_member_of_a_filtered_set`): the probe
        re-sources the customers, so the built FINAL reads no domain node
        while its group reads the domain group. Read off the node, the FINAL
        joins the orders INNER and loses the orderless customer (3 row
        failures). What a group reads is a group-graph fact.
      - Read off the group graph, a merge also reading its node's
        `region_reads` changes nothing (`tests/engine`,
        `tests/core/processing`, `tests/generators`: the same failures with
        and without), so it is not kept.
      - The lone-source leaves stamped on their built node as a domain is
        (`StrategyNode.region_spans`): rows green over `tests/engine` and
        `tests/core/processing`. Not landed: it deletes nothing on its own.
      - Twin domains can share a span (`{tail_num}` and `{model_code,
        tail_num}`, both holding `tail_num`). The span-to-group map held it
        by the later twin only, so a group reading the other twin held it.
        Read as "reads either twin", dimension-chain seed 224 moves: two
        groupings share one padded join (joins 8 to 6, CTEs 11 to 12, 32
        characters longer), rows green. Not landed: this slice keeps one
        holder per span, as before.
    - **The rule.** `ExtentOwnership.holders` maps each holder group (a
      region domain, twins' spans included, or a region's lone source) to
      the spans it holds; a span twin domains share is held by one of them,
      the later, as before. A group's scope reads the holders at or above it
      (`SpanScope.reads`, `ExtentOwnership.reads`) and holds every other
      holder's span (`SpanScope.holds`: `held | (holders - reads)`). The
      plan's scope, which FINAL and each domain build under, reads every
      holder. `SpanScope.held` is only what is padded elsewhere: the
      completion spans a group is no source of
      (`ExtentOwnership.padded_elsewhere`), and the plan reading a rowset
      body. The cover finds a span's holder by `ExtentOwnership.holder`.
      Deleted: `ExtentOwnership.extends` and `held_from`, the per-span
      ancestor walk over holders.
    - **What is left of seam 1.** Holding is now a read of a leaf, not a
      routed set, for every region with rows of its own. Completions still
      route (`padded_elsewhere`): a completion's copies are padded by each
      source and its readers must hold them (seam 82). The carriers
      (`_side_facts`, `JoinFacts.held_keys`, `carries`) read `holds`
      unchanged. The next cut is to read the holder off the side the merge
      joins (`_side_facts`' `held_spans` already does for a domain) rather
      than off the scope, which needs the lone source's node stamped
      (measured above) and FINAL's re-sourced probe to keep its group's
      reads.
    - **Gate.**
      - Suite: 61,638 passed (`main` 61,637: a Rust example binary built
        mid-run turns a skip into a pass); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 4`): 168 keys moved in 19 files.
        Re-captured single-process on both trees, none is a plan: grain-check
        column order in the fixed-value and validation laws, temp-table
        names and paths, gcat's `test_environment`, and one
        `test_composite_key_join` cell that moves with the file's test order
        (identical alone, on both trees).
      - Corpus (204 statements): 0 moved.
      - Fuzzer: 540/540.

86. **A completion's readers read its sources' copies; domains sharing a
    span each hold it; the scope holds one set (landed; seam 1's
    thirty-second slice, the redesign's second).**
    - **The premise.** Seam 85 made a region's holder a leaf its readers
      read, and left completions routed: a group no source of a completion
      span held it (`ExtentOwnership.padded_elsewhere`), reader of a source
      or not. Seam 82 had found the readers must hold, but against an
      election with sinks; seam 84 measured completions out of the election
      at 5 failures.
    - **Measured** (`tests/core/processing` and `tests/engine`, 4,270 tests,
      then `tests/core`, `tests/engine`, `tests/generators` and
      `tests/discovery`, 44,829).
      - Every group reading a source (the group-graph read a holder's
        readers get): 1 failure, `test_a_lookup_does_not_own_a_completion_kept_span`'s
        plan pin, rows green. A customers peel below the gate's aggregate
        over the orders stream re-scans `customers`; extending there
        completes the notes lookup against `customers` a second time (a CTE
        and a join `main` does not make). A scan's rows are its scan's: what
        feeds it hands it keys. With the scan reading only its own copy, 0
        failures, and 0 of the 204 corpus statements move.
      - The same scan rule for a holder's readers: 5 row failures in
        `test_derived_key_domain` (a membership set's probe is a scan below
        the customers domain and must read it). Not landed: only completion
        copies are read the scan's way.
      - `_without_completion_lookups` out (2 failures:
        `test_the_row_stream_an_aggregate_reads_pads_the_span_alone` and the
        lookup pin) and `_row_sources` out (every exposer a source: 2
        failures, `test_completion_owner`): both stay.
      - Twin domains each holding the spans they share (`{tail_num}` and
        `{model_code, tail_num}`, seam 85's measurement): over the same
        44,829 tests, 0 failures; dimension-chain seed 224 is two groupings
        that share one padded join (JOINs 8 to 6, CTEs 10 to 11, 33
        characters shorter), rows green. Seed 148 holds `tail_num` twice too
        and does not move.
      - The lone source's node stamped with the spans it holds
        (`StrategyNode.region_spans`, as a domain's is): 0 corpus moves,
        deletes nothing. A shadow at every merge of `tests/core/processing`
        (409 merges with a holder) compared the group-graph reads with the
        holders the merge's sides read off their nodes: 47 differ (13
        tests), and in every one the group reads a holder no side carries;
        none the other way. A holder's stamp lands when its group's build
        ends, so no merge inside that build can read it off a side: the
        scope must say "this group is the holder" anyway. Source search also
        reads `declined` before any node is built, so the group-graph read
        stays. Not landed.
    - **The rule.** `ExtentOwnership.reads(gid, graph, scans)` is the spans
      of the holders at or above `gid` and of the completions a source of
      which it reads; a scan (ROOT or ROWSET, `ROW_SOURCES`) reads only the
      completion copies it pads. `ExtentOwnership.unread` is the rest of the
      election's spans, and a group's scope holds them
      (`_group_span_scope`). `holders` maps each domain to its twins' spans
      whether another domain holds one too, and the cover reads a span off
      any of its holders (`ExtentOwnership.holders_of`).
      Deleted: `ExtentOwnership.padded_elsewhere` and `holder`,
      `SpanScope.holders`, `reads` and `holds` (the scope's `held` is the
      one set), `concept_strategies_v4._held_spans`, and the
      later-twin-wins rule.
    - **What is left of seam 1.** Every extension span is now a read of the
      group graph: a holder's readers and a completion source's non-scan
      readers extend, every other group holds. What still carries the held
      rows is the merge-side plumbing (`_side_facts`, `JoinFacts.held_keys`,
      `carries`), each load-bearing alone at seam 84, and the election's two
      completion terms (lookups, row sources). Reading the holder off the
      joined side is measured above and does not delete the group-graph
      read.
    - **Gate.**
      - Suite: 61,639 passed (`main` 61,638: a Rust example binary built
        mid-run turns a skip into a pass); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 4`): 862 keys moved in 44 files,
        4 of them in CTEs or joins. The 34 moved files outside the known
        noise, re-captured single-process on both trees (11,672 keys), move
        6, all dimension-chain laws: seed 224 (JOINs 8 to 6, CTEs 11 to 12,
        32 characters longer: two groupings share one padded join) and seed
        97 (a FULL JOIN on `(model_code, tail_num)` is LEFT and its key
        coalesce goes, 23 characters shorter), each scanning every table
        once, as on `main`. Rows green.
      - Corpus (204 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, seeds 0 to 3,000, both models): no query newly wrong,
        raising or invalid, 0 more joins, 0 more scans; the joins family
        2 CTEs fewer.
      - Fuzzer: 540/540.

87. **A completion has no holder; a lookup makes no row of one (landed;
    seam 1's thirty-third slice, the redesign's third).**
    - **The premise.** Seam 86 left the election's two completion terms:
      the sources padding a completion's copies (`_row_sources`, with a
      scan reading only the copy it pads) and the lookups no source of one
      (`_without_completion_lookups`). Both fed one set, the spans a group
      held because it read no source.
    - **Re-measured after seam 86** (`tests/core/processing`,
      `tests/engine` and `tests/generators`, 4,430 tests; each term alone;
      14 control failures are credential-bound).
      - `JoinFacts.held_keys`: 45 failures (356 at seam 84).
        `_side_facts`' held-span exclusion: 21. `SpanScope.carries` on held
        spans: 9. `_side_facts`' nullable clearing: rows green, as at seam
        84 (whose 12 moved plans keep it). `_without_completion_lookups`:
        3. `_row_sources` (every exposer a source): 3. The scan rule (a
        scan reading every copy above it): 1, the lookup's plan pin.
      - **Completions out of the election** (no group holds a completion
        span): 6 failures, 5 of them pins on the election's own shape. The
        sixth is `test_a_lookup_does_not_own_a_completion_kept_span`'s plan
        pin: the customers peel below the gate's aggregate completes
        `notes` against `customers` again (a CTE and a join). Rows green.
      - With completions out and each lookup holding the completion-kept
        spans it exposes, every row and plan pin is green, and the carriers
        above re-ablate to the same failures: completions fed none of them.
      - The lookup's spans as `unextended` instead of `held`: 0 failures.
        A lookup's scope then holds nothing, and `held` is only a holder's
        region rows (or the rowset body's reader's).
      - **`_side_facts` reads only the plan's held set** (the rowset body's
        reader, not the group's unread holders): 0 failures. A side built
        under a span its group holds never pads it nor stamps a holder of
        it, so the group half of the exclusion and the nullable clearing is
        a no-op. `JoinFacts.held_keys` needs both halves (the plan half
        alone: 28 failures; the group half alone: 21). Not landed: splitting
        the scope's set adds a field and deletes nothing.
    - **The rule.** A completion's rows are a complete source's, so whatever
      pads it holds every member, and no group holds its span.
      `ExtentOwnership` is `holders` and `lookups`: each lookup (a ROOT
      group only FINAL reads) to the completion-kept spans it exposes, which
      its scope reads as `unextended` (FINAL joins its partial source onto
      rows that already hold every member). `ExtentOwnership.unread` is the
      holders' spans a group does not read.
      Deleted: `ExtentOwnership.completions` and `spans`, `_row_sources`,
      `_without_completion_lookups`, `_has_own_rows`, the `scans` argument
      of `reads`/`unread` and `ROW_SOURCES`. A span only lookups expose is
      marked on them too: seam 81 measured that holding it moves no plan,
      and a capture of that alone against this slice moves none.
    - **What is left of seam 1.** The election is the holders, a group's
      `held` set is the holders it does not read, and completions take no
      part. What still reads the held rows as a set is the merge-side
      plumbing (`JoinFacts.held_keys`, `_side_facts`' exclusion, `carries`),
      every term of which fails rows alone, all of them on a region with
      rows of its own or a rowset body. The redesign's remaining step is a
      holder's rows as a leaf the merge joins rather than a set its sides
      are checked against.
    - **Gate.**
      - Suite: 61,645 passed, as on `main`; the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 4`): 63 keys moved, all in the
        known noise files bar `test_derived_key_domain` (one
        materialization-invariance case, CTEs 4 to 3). Re-captured
        single-process on both trees, that file moves nothing and
        `test_unbuilt_sources` moves only a server port. No plan moves.
        The lookup rule without the other-exposer clause, captured against
        the slice with it: 19 keys, all noise.
      - Corpus (204 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, seeds 0 to 3,000, both models): 0 statements changed, 0
        newly wrong; the 7 still bad (`joins` 96, 812, 2553, `rowsets`
        1210) are bad on `main` too.
      - Fuzzer: 540/540.

88. **A group reads its holders off the nodes it is built from (landed;
    seam 1's thirty-fourth slice, the redesign's fourth).**
    - **The premise.** Seam 87 left the election only the holders, and a
      group's `held` set the holders it does not read. "Read" was still a
      group-graph walk (`ExtentOwnership.reads`: the holders at or above the
      group), while what the redesign asks for is the holder's rows as a leaf
      the plan reads. Seam 86 measured that a merge cannot read the holder
      off its own sides (a holder's stamp lands when its build ends, and
      source search reads `declined` before any node of the group exists).
      Both objections are about a merge's sides; neither is about the
      group's parents, which are built before the group starts.
    - **Measured** (`tests/core/processing`, `tests/engine` and
      `tests/generators`, 4,416 tests; each term alone).
      - The group half of `held` (`unread`) out of each reader, the plan
        half (a rowset body's reader) kept: join typing 28 row failures,
        the rowset boundary handing regions over 14, source search 13,
        `carries` 8, the merge's partial marks 6, the slice's padding test
        0. Out of all of them at once: 111. Every reader needs it, so the
        set stays; what can change is where it is read from.
      - **A merge reading the holder off its sides** (held = the holders'
        spans less the group's own and the sides' `region_spans`): 122
        merges differ from the group read (41 aggregate, 45 basic and 36
        ROOT groups), every one holding a span the graph said it reads. 4
        row failures, all `test_derived_key_domain`'s membership sets: the
        statement's row stream reads the customers domain through its
        WHERE's probe (`up_name`), but source search re-scans `customers`
        for it, so no side of its merge carries the domain. Not landed.
      - **A group reading the holder off its built parents**
        (`region_reads` of each parent node): 157 group scopes differ, 2 row failures. Both are a gate
        counting the domain (`count(customer_id) by * > 2`), whose holder is
        the condition's lone source: a lone source was never stamped.
      - **The same, with the lone source's node stamped** with the spans it
        holds (as `_build_group` stamps a domain's): 4 scopes differ, 0
        failures. Each is a BASIC over a row stream whose built node is its
        own scans of the gate's population: it holds the span the graph
        said it reads, and the rows hold. (Crediting a parent with every
        span of each holder it reads, not just the ones its node carries,
        adds a fifth: a reader of one twin domain credited with the
        other's span. It is not kept.)
      - **A domain under the same rule** (it reads every holder, as FINAL
        does): 0 row failures and 0 corpus moves, but the suite capture
        moves 59 dimension-chain laws, each by one to three JOINs (seed 224:
        6 to 9, seed 293: 4 to 5): a domain holding the other domains'
        spans pairs on solid keys where the plan reads it whole. Not
        landed; the exemption stays.
      - `_group_region_reads` (the graph-time twin of `region_reads` the
        cover and the merge plans read) counting lone sources too: 1 row
        failure (`test_the_row_stream_holds_a_region_its_where_scan_also_reads`,
        a padded target summed into the orderless customer). It stays
        domain-only: what the merge plans predict is the domains' rows, and
        a lone source's stamp is only the group read's.
      - Branch coverage over `tests/core`, `tests/engine`,
        `tests/generators`, `tests/discovery` and `tests/modeling` leaves
        0 of 76 statements in `extent_ownership.py`, 3 of 270 in
        `region_domains.py` and 1 of 49 in `region_reads.py` unreached:
        nothing to harvest.
    - **The rule.** `_build_group` stamps a lone source's node with the
      spans `ExtentOwnership.holders` gives it, as it stamps a domain's
      with its extent spans. `_group_span_scope` holds every holder span
      neither the group holds nor a parent node it is built from reads
      (`_parent_reads`, `region_reads` of each built parent; a parent the
      plan never built is read through by nothing in the suite, so nothing
      reads through one). A domain still builds under the plan's
      scope. Deleted: `ExtentOwnership.reads` and `unread`, the group-graph
      walk. The pins that asked the election
      who reads a span ask the scope each group is built under instead
      (`tests/helpers/planning.GroupScopes`).
    - **What is left of seam 1.** The election names the leaves (a domain or
      a lone source) and lookups; the built plan says who reads a leaf. The
      `held` set every reader reads (join typing, source search, the
      rowset boundary, `carries`, the merge's marks) is now derived from
      leaves, but it is still a set: the merge-side redesign, a holder's
      rows as a side the merge joins, is blocked by the row stream that
      re-scans a domain's table (the 4 membership failures above). Making
      that stream read the domain's node instead is the next cut.
    - **Gate.**
      - Suite: 61,646 passed (`main` 61,645: a Rust example binary built
        mid-run turns a skip into a pass); 0 failures.
      - Suite capture against `main`: 10 keys moved, none a plan. Three
        are the rewritten pins, which now compile a statement; the rest are
        the known noise (`test_unbuilt_sources`, `test_cli_consistency`,
        the BigQuery temp table, the Rust binary).
      - Corpus (204 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, seeds 0 to 3,000, both models): 0 statements changed, 0
        newly wrong; the 7 still bad (`joins` 96, 812, 2553, `rowsets`
        1210) are bad on `main` too. Neither this nor the corpus saw the
        domain variant's extra JOINs, which only the suite capture's
        dimension-chain laws did.
      - Fuzzer: 540/540.

89. **A merge extends a holder span its group reads only where it joins
    the holder's rows (landed; seam 1's thirty-fifth slice, the redesign's
    fifth).**
    - **The premise.** Seam 88 read a group's holders off the nodes it is
      built from, but every merge in the group still read that one answer.
      The redesign wants the holder's rows to be a side the merge joins.
      Seam 88 measured a merge reading the holder off its own sides and
      named the blocker: the statement's row stream re-scans `customers` for
      its WHERE's probe instead of reading the domain's node, so no side of
      its merge carries the domain.
    - **Measured** (`tests/core/processing`, `tests/engine` and
      `tests/generators`, 4,430 tests; 14 control failures are
      credential-bound).
      - **A merge holding every holder span no side carries the stamp of**
        (`region_reads`): 4 row failures. Three are seam 88's membership
        sets (`test_membership_set_sourced_beside_its_probe`,
        `test_null_probe_is_not_a_member_of_a_filtered_set`). The fourth is
        a gate counting the lone source (`count(customer_id) by * > 2 and
        reason is null`, `test_padded_region_derivation_is_null_on_padding`),
        which is the same shape. The gate's holder is the condition's
        customers scan, which the row stream reads through the aggregate
        parent, and the row stream's merge scans `customers` again beside
        orders and returns. In both, the side that pads the region is a
        complete scan of the holder's table, not the holder's node.
      - **Any side binding a holder span whole counts as the holder's rows,
        whatever the group reads:** 28 row failures in 42 tests
        (`test_extent_owner_partial_order`, `test_region_dimension_attributes`,
        `test_duckdb_rowset_null_group_rejoin`,
        `test_duckdb_rollup_region_domain`, `test_derived_key_domain`, and
        two plan pins). A group holding a span has complete scans of its
        dimension too (the membership query's condition scan of `customers`),
        and they must not pad.
      - **The same, only for the spans the group reads through a parent:**
        0 failures. Suite capture against `main`: 49 keys moved, all known
        noise. 40 are grain-check column order in the validation laws; the
        rest are server ports and temp names in `test_unbuilt_sources`, the
        GCS cache-bust name, `test_cli_consistency`, `test_ingest`,
        `test_mocking` and the Rust binary's skip turning into a pass. No
        plan moved.
    - **The rule.** `SpanScope.reads` is the holder spans a parent the
      group is built from reads (seam 88's `_parent_reads`). A merge types
      its joins, marks its partials and reads `carries` under
      `joined_scope(scope, parents)`, which keeps only the `reads` some side
      joins: a side whose stamp reads the holder, or a side binding the span
      whole (a re-scan of the holder's table carries every member, so it
      is those rows). Every other read span is held at that merge. Seam
      88's named alternative, having the row stream read the holder's node
      instead of re-scanning its table, was not tried: it changes which
      node the stream is built from, where the whole binding changes only
      how its merge is typed.
    - **Re-measured on top of the rule, each term alone** (the same 4,430
      tests, then a suite capture against the rule for any that are
      row-green).
      - The merge's partial marks (`_declined_partials`) out: 6 row
        failures, all `test_aggregate_by_a_carried_column_pairs_on_it`.
        Its `carries` read as plain membership: the same 6.
      - The rowset boundary's `carries` read as plain membership: 2
        (`test_unsold_item_counts_no_lines`).
      - `JoinFacts.held_keys` empty: 45. `_side_facts`' held set empty: 21.
      - **Seam 87's `_side_facts` on the plan's half only** (a rowset body's
        reader, with `SpanScope` split into `plan_held`, `holders` and
        `reads` and `held` derived from them): rows green, but 5
        dimension-chain plans move, all wider (seed 197: an INNER becomes
        a FULL and a LEFT becomes a FULL; seed 221: a RIGHT becomes a FULL;
        seed 57: an INNER becomes a RIGHT). Not landed. Seam 87 counted row
        failures, not plans.
      - **Seam 88's slice padding test on `unextended` instead of
        `declined`:** rows green, but 79 dimension-chain plans move (the
        five above among them). Not landed. A slice cut where the reader's
        absent spans are held elsewhere is sourced under a different scope,
        and the joins above it are typed differently.
      - Without either, splitting the scope's set deletes nothing, so the
        scope keeps one `held` set and adds `reads`.
    - **What is left of seam 1.** Whether a merge extends a span its group
      reads now depends on what the merge joins. Spans the group holds
      still come from the scope, and source search and the rowset boundary
      read the group's answer, because they decide before any side exists.
      Every reader of that answer is load-bearing above. What would retire
      the group's half is source search reading the holder's node, so that
      the row stream's re-scan is the holder's rows by construction rather
      than by the whole-binding test. That is the next cut.
    - **Gate.**
      - Suite: 61,652 passed (`main` 61,651: a Rust example binary built
        mid-run turns a skip into a pass); the 17 failures are `main`'s
        credential-bound BigQuery, Snowflake and GCS tests.
      - Suite capture against `main` (`-n 4`): 49 keys moved, all known
        noise. 40 are grain-check column order in the validation laws; the
        rest are `test_unbuilt_sources`' server port, the GCS cache-bust
        name, `test_cli_consistency`, `test_ingest`, `test_mocking` and the
        Rust binary. No plan moved.
      - Corpus (204 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, seeds 0 to 3,000, both models): 0 statements changed, 0
        newly wrong; the 7 still bad (`joins` 96, 812, 2553, `rowsets`
        1210) are bad on `main` too.
      - Fuzzer: 540/540.

90. **Source search marks a holder's re-scan; the merge reads holder rows,
    not bindings (landed; seam 1's thirty-sixth slice, the redesign's
    sixth).**
    - **The premise.** Seam 89's merge extended a span its group reads where
      a side read the holder's stamp or bound the span whole. The second
      test is a fact about how a side was sourced, read at resolve time off
      its partial marks. Seam 89 named the next cut as source search reading
      the holder's node, so that a re-scan is the holder's rows by
      construction.
    - **Census** (`tests/core/processing`, `tests/engine`,
      `tests/generators`; 4,451 tests). The whole-binding test decides 62
      merges in 9 tests. Each is a scan of the holder's table
      (`customers`, `customer_cities`) or a merge, or a GROUP_TO group's
      node, built over one: the row stream beside a membership probe, the
      relation region's `customers` beside the rowset handle, the twin
      domains' aircraft. 56 other merges read a span no side holds, and
      hold it.
    - **The rule.** Source search marks every scan it plans under a scope
      reading a holder span, where the scan binds that span whole
      (`source_planning._stamp_holder_rescans`,
      `StrategyNode.holder_rescans`). A merge reads its sides' holder rows
      (`holder_rows`: `region_reads` and the marks under each side).
      `_whole_bindings` is gone. The select cache is keyed on the read spans
      too, as a cached merge's scans are shared with each copy of it.
    - **Measured, not landed: the mark as a region stamp.** Stamping the
      re-scan's `region_spans` (so `region_reads` finds it) is row-green, but
      the stamp reaches the resolved sources' `region_spans` and the readers
      above the row stream. One suite plan moves wider:
      `test_rowset_pairs_on_the_declared_join_only`'s `subset join ...
      where status is null` types an INNER as a FULL and another as a LEFT
      (same CTE and join counts). So a re-scan holds the holder's rows only
      for the merge joining it, and the mark is that merge's alone.
    - **Measured, not landed: region reads off built nodes.** The builder
      asks the group graph which domains a group reads
      (`_group_region_reads`), where seam 88 reads holders off built nodes.
      Over the census tests the node's answer is a superset (568 asks in 39
      tests differ, every one a lone source's stamp or a reader of one).
      Read off the node inside the build: rows green. Read off it at FINAL
      too: 6 row failures (`test_the_row_stream_holds_a_region_its_where_scan_also_reads`,
      `test_where_over_the_value_null_group_aggregate_keeps_padding_apart`).
      And `_may_cover` asks the same before anything is built (the FINAL
      cover's prediction, `_merge_sides`), so the walk cannot go: predicted
      and built answers must agree.
    - **Re-ablated after seam 89, each term alone** (the census tests, then
      the dimension-chain and extension-row laws for any that pass):

      | term | failures |
      |---|---|
      | `_whole_bindings` (before this seam) | 5 |
      | `_declined_partials` | 6 |
      | `carries` as plain membership | 9 |
      | `_side_facts`' held set empty | 21 |
      | `filtered_beside` | 9 |
      | `fed_gate` | 3 |
      | `_absent_witness_spans` | 0, then 8 in the laws (7 unflown-tail seeds, `test_a_witness_own_partial_binding_pads_its_region`) |
      | `_slice_scope` | 2 |
      | `solid_groups` | 25 |
      | `ExtentOwnership.lookups` | 3 |
      | the election's `relation_only` | 1 |
      | `_unextended_join` | 54 |

      No carrier is free. The census tests alone are not a gate for one:
      `_absent_witness_spans` passes them all and fails the laws.
    - **What is left of seam 1.** The merge now reads one thing, the holder
      rows its sides carry. The group's half (`SpanScope.held` and `reads`)
      is still decided before any side exists, for source search's
      promotion and the rowset boundary's handover. The next cut is giving
      source search the holder's node as a candidate source, so that the
      mark is the node rather than a test on a fresh scan.
    - **Gate.**
      - Suite: 61,683 passed, 17 failed on both sides (`main`'s
        credential-bound BigQuery, Snowflake and GCS tests).
      - Suite capture against `main` (`-n 2`): 56 keys moved, all known
        noise: grain-check column order (the validation and fixed-value
        lifecycle laws), `test_unbuilt_sources`' server port, the GCS
        cache-bust name, `test_cli_consistency`, `test_ingest`,
        `test_config`, `gcat`'s environment, the BigQuery temp table, the
        Rust binary, and `test_validate_fix_types` (7 statements under
        xdist, 8 alone on both sides). No plan moved.
      - Corpus (204 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, seeds 0 to 3,000, both models): 0 statements changed, 0
        newly wrong; the 7 still bad (`joins` 96, 812, 2553, `rowsets`
        1210) are bad on `main` too.
      - Fuzzer: 540/540.

91. **Harvest: six seam-1 clauses dead by construction after seam 90
    (landed; seam 1's thirty-seventh slice).**
    - **The premise.** Seam 90 moved the merge onto holder rows, which come
      from source search's marks. Several clauses written for the older
      merge (which read bindings and partial marks) may now restate what
      the marks already decide. Seam 90's own table re-ablated only the
      carriers it named. This seam ablates every clause in the five seam-1
      files that tests a span, region or holder.
    - **Sweep.** 38 clauses in `region_domains.py`, `extent_ownership.py`,
      `strategy_builder.py`, `join_resolution.py`, `merge_node.py` and
      `SpanScope`, each ablated alone over the census tests
      (`tests/core/processing`, `tests/engine`, `tests/generators`; 4,452
      tests). 19 pass. Each of those 19 was then captured alone over the 12
      files that hold their plans, against `main`:

      | clause | census | capture |
      |---|---|---|
      | `_unextended_join`'s dimension rule | 0 | 53 law failures |
      | `merge_node`'s declined-preserved test | 0 | 170 plans move |
      | `_region_domain`'s arm-blind test | 0 | 3 failures, 37 moves |
      | `_apart_by` key test | 0 | 1 failure, 30 moves |
      | `elect_extent_owners` exposing members | 0 | about 12 moves |
      | `_bound_alike` span keys | 0 | 5 moves, each an INNER widened to a LEFT |
      | `_is_region_rows_solid`'s solid test | 0 | 2 moves (test order) |
      | the history fingerprint's `reads` | 0 | 0 (kept: a cache key) |
      | the built-parent guard in `_group_span_scope` | 0 | 0 (kept: a guard) |
      | the aggregate filter, relation-named, detach-label tests | 0 | 0 (kept: each states a correctness rule no test reaches) |
      | **the six below** | 0 | 0 |
      | the condition scan's region-span carry | 0 | 0 law failures, 9 plans move (below) |

      All 19 together fail 50 dimension-chain and extension-row laws, so
      each clause was judged alone and in the final set.
    - **What landed.**
      - `elect_extent_owners`: a holder's spans are its domains' spans.
        The `& ownable` removed nothing on any census or law shape: a
        domain's group lists its region's spans among its members, so they
        are exposed and ownable.
      - `solid_groups`: walks only row-stream parents. The domain-less ROOT
        parent clause decided no plan once seam 90 marked holder re-scans.
      - `_splits_for_region`: every rowset boundary splits. The
        `not extent_spans` test decided no plan; `_pads_region`, which runs
        beside it, settles whether one pads.
      - `_region_domain`: its holders are the eligible ROOT buckets. The
        `_holds_a_materialized_aggregate` filter is now read only by
        `_pads_region`.
      - `_counts_the_region_in_condition` is deleted. A WHERE's own
        aggregate over the region (its docstring's `where count(customer_id)
        by status = 1`) answered False there on every census and law shape.
      - `_group_span_scope`: `reads` no longer subtracts the group's own
        spans. `held` already subtracts them, and a group never reads a span
        it owns.
    - **Measured, not landed: the condition scan's region-span carry**
      (`carry_region_spans`' second loop). With it gone, the whole suite and
      every law pass, and the oracle A/B is unchanged. But 9 plans move. In
      8 of them a window CTE drops a hidden key and its join drops a
      redundant key. The ninth is the case the loop's docstring names:
      `select name where undelivered is null` pairs the condition scan with
      the domain on `1=1`, and returns no rows where `cat` (the orderless
      customer) belongs. The materialization twins both return the wrong
      rows, so the twin oracle passed. That shape is now pinned by rows
      (`test_condition_over_an_absent_value_keeps_the_orderless_customer`).
      The carry stays.
    - **Measured, not landed: deleting `UpgradeOuterFromKeySetEquivalence`**
      (seam 2's last optimizer rule, 896 lines). Over the whole suite the
      rule fires 17 times. 8 of those are its own unit tests; the other 9
      are 5 statements:
      - filters seed 260615 (base and summary): twin key sets over one
        filter chain, LEFT to INNER.
      - joins seed 291: a rule-B rowset boundary, LEFT to INNER.
      - compositions seed 185880 (summary): FULL to INNER. Without the
        rule it renders coalesces.
      - `test_sweep_joins_shapes` query40 and query44: rule B's narrow
        veto.
      - tpc_ds `test_where_clause_inputs`: no SQL move.

      With the rule off, all 212 tests that touch those statements pass,
      and each of the 5 renders one join wider (rows identical). On
      query40 the planner's `_covered_keys` proves and narrows the r-to-t
      join. The final INNER comes from the WHERE (`r.big`), which the
      optimizer reads after the joins are reordered. Closing seam 2 needs
      two planner proofs: a rule-B boundary under a union key with a
      null-rejecting WHERE, and twin key sets over one filter chain.
    - **What is left of seam 1.** Unchanged from seam 90. The group's half
      (`SpanScope.held` and `reads`) is decided before any side exists. The
      next cut is giving source search the holder's node as a candidate.
      Every clause the sweep did not land is pinned above by a law, a plan
      move or a correctness rule.
    - **Gate.**
      - Suite: 61,742 passed, 17 failed on both sides (`main`'s
        credential-bound BigQuery, Snowflake and GCS tests). Captured
        against `main` (`-n 4`, roots normalized), 49 keys moved. Apart from
        the condition-scan carry's 9 (reverted), all are known noise:
        grain-check column order in the fixed-value lifecycle laws,
        `test_unbuilt_sources`' port, `test_ingest`, `test_config`,
        `test_cli_consistency`, `gcat`'s environment, the GCS cache-bust
        name and the BigQuery temp table. After the revert, the three files
        holding those 9 moved 0 of 486 statements.
      - Corpus (208 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, seeds 0 to 3,000, both models): 0 statements changed, 0
        newly wrong; the 6 still bad (`joins` 812, 2553, `rowsets` 1210)
        are bad on `main` too.
      - Fuzzer: 540/540.

92. **Seam 2 closed: the planner proves the last key-set narrowings and
    `UpgradeOuterFromKeySetEquivalence` is deleted (landed).**
    - **The premise.** Seam 91 measured the rule at 17 firings over the
      whole suite: 8 in its own unit tests, 9 over 5 statements, each
      rendering one join wider without it (rows identical). Each statement
      needs a fact the planner already holds when it types the join.
    - **Five planner proofs** (`join_resolution.py`, `merge_node.py`):

      | statement | what the rule read | what the planner now reads |
      |---|---|---|
      | filters 260615 (both models) | twin key sets over one filter chain, an OR gate | `_null_rejecting` reads through AND/OR (`_rejected_inputs`: an OR rejects what both arms reject, an AND what either does) |
      | joins 291 (both models) | a rule-B rowset boundary, LEFT to INNER | `narrow_covered_joins`: a LEFT whose every pair node's key set is covered by the right side, where no earlier join padded that node, is INNER |
      | `test_sweep_joins_shapes` query40, query44 | rule B's narrow veto after joins were reordered | the same pass, with a RIGHT over one pair node whose covered side the earlier joins preserve |
      | compositions 185880 (summary) | a FULL between a summary table and its fact table | `_one_read`'s shared value set: a summary table whose aggregate is at exactly its grain, over arguments the fact rows bind completely, holds that fact table's groups (`_stores_groups_of`) |
      | tpc_ds `test_where_clause_inputs` | none (no SQL move) | none |

      The cover facts travel on the base `Join` as `covers` (node pairs,
      planning only; not bound into the CTE join), built from the same
      `_covered_sides` the walk's `_narrow_covered` reads.
      `tests/test_planner_owned_key_set_narrowing.py` pins each statement by
      join types and rows; every pin is red on `main` with the rule off.
    - **What was deleted with it.**
      - `value_set_join_upgrade.py` (896 lines) and its two unit test files.
      - The `inline_datasource.after_join_upgrades` phase, a raw-only copy
        of the general inline phase whose trigger was the rule.
      - `collapse_single_parent`'s subset-anchor-boundary veto
        (`destroys_subset_anchor_boundary`), which protected the rule's
        `_rowset_definition_boundary` proof. Without it, a rowset projection
        folds into its scan: 415 suite statements lose a CTE.
      - `NullProvenance.padders` and `padding_sources`, read only by the
        rule, and their 4 tests.
      - The `upgrade_outer_key_set_equivalence` flag;
        `prune_preserved_join_keys` gets its own flag, since it no longer
        hangs off the rule's.
      - `local_scripts/sql_ab/upgrade_census_plugin.py`. A general
        `phase_census_plugin.py` replaces it: it records every optimizer
        phase that changed a plan, per test.
    - **Two optimizer rules read the planner's plans as they now come.**
      - `ReuseParentLookup` drops a LEFT join to a lookup that another
        parent already joined. A LEFT the cover proof narrows reads as an
        INNER, and the rule skipped it, so `test_an_unflown_tail_adds_no_flight_values[150]`
        joined `aircraft` back in. A join the cover narrows now records the
        side it matched (`Join.matched_left`, already carried into the CTE),
        and the rule reads a matched INNER as the LEFT it equals. It now
        fires well beyond that statement.
      - `merge_twin_scans` rebases a grouped scan onto an unfiltered twin
        when every output is a table column or computed from them. With the
        collapse veto gone, a rowset projection folds into its grouped scan
        before the rule runs. Its outputs (`t.w0`) read the scan's own
        aggregate (`_t_w0`), not a column, so 176 joins statements
        read the table twice. `_group_reads` now accepts an output computed
        from outputs it has already accepted
        (`test_a_rowset_folded_into_a_grouped_scan_reads_its_twin_rows`).
    - **Phase census.** Over the whole suite, every phase in `_PHASES` still
      changes a plan somewhere (`phase_census_plugin.py`). The fewest are
      `push_filtered_count_into_join` (8 tests), `reuse_parent_lookup`
      (7 before the change above) and `join_hoist` (22). None is dead.
    - **What is left of seam 2.** Nothing in the optimizer. Its one
      Not-landed item above that stays is `scoped_partial_derived`, which
      carries the Factory's author-time facts.
    - **Gate.**
      - Suite: 62,022 passed, 17 failed on both sides (`main`'s
        credential-bound BigQuery, Snowflake and GCS tests). Captured
        against `main` (`-n 4`), 860 statements moved: 618 have fewer CTEs
        and 288 fewer joins, and none has more of either. The rest is known
        noise (column order, coalesce argument order).
      - Corpus (208 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, `filters`, `compositions`, seeds 0 to 3,000, both
        models): 0 newly wrong, and `joins` 96 is fixed. Scans fell by 368,
        joins by 181 and CTEs by 1,749, with no statement doing more work.
        The 6 still bad (`joins` 812, 2553, `rowsets` 1210) are bad on
        `main` too.
      - Fuzzer: 540/540.

93. **Decision census: which clauses ever decide anything, and five
    mechanisms that never do (landed).**
    - **The premise.** Seams 86 to 92 each ablated a named set of clauses
      and found that about half pass every gate. Hand-picking the set does
      not scale to the 2,200 boolean decisions in the planner and
      optimizer. A census can: count, over the whole suite, what each
      clause actually decided.
    - **The tool** (`local_scripts/sql_ab/decision_census_plugin.py`,
      `decision_census.py`; README "Decision census"). The planner and
      optimizer modules are rewritten as they are imported, so every
      `and`/`or` operand, `if` test and function return is counted. The
      report puts the counts back on the source. Run with `-p sqlcap`
      against `main`, the instrumented suite moves no SQL.
    - **Census** (`main` at 6300073, 62,022 tests, 4,012 sites, 2,201 once
      type and None guards, defaults and trace switches are left out):

      | finding | sites | evidence |
      |---|---|---|
      | operand reached and never deciding (`CONSTANT`) | 737 | exact |
      | test with one outcome (`DEAD ARM`) | 640 (849 lines of `if` body) | exact |
      | operand or test never evaluated (`UNREACHED`) | 127 | exact |
      | predicate returning only falsy (`FIXED`) | 16 | exact |
      | operand another operand agreed with (`RESTATED`) | 681 | first 25 evaluations a site |

    - **Reading it.** The count is not the harvest. Each never-deciding
      clause is one of four kinds, and only two can be removed on a suite's
      evidence:

      | kind | example | verdict |
      |---|---|---|
      | a proof or enabler that never fires | `UnionDimPushdown`'s plain entry point | ablate and gate: losing it can only lose a narrower plan, which the capture shows |
      | an arm no caller can reach | `finalize_select_node`'s regroup | delete once the caller is gone |
      | a veto that never vetoes | `_limited`, `_evaluated_at_a_grain`, `_inlined_anywhere`, `_drops_dedup_measure`, `_promotion_would_cycle`, `_filters_a_partial_derivation` | keep: a suite cannot show a guard is unneeded, and without it the failure is wrong rows |
      | a fallback that never rescues | `gen_select_merge_node`'s covered-conditions retry, `full_join_lowering`'s `_validate` arms | keep, unless the failure without it is loud |

      Most of the 737 are vetoes. That is the census's main result: what is
      left in these modules is mostly guards, not restated proofs.
    - **What landed** (each ablated, then gated together):

      | mechanism | census | removed |
      |---|---|---|
      | `UnionDimPushdown`'s plain entry point (`_optimize_plain`, `_apply_plain`, `_coarsen_dead_fk_grain`, `_rendered_addrs`): move a shared dim into a pass-through under the union | `if not descriptors: return` always taken (470 calls); the rest ran only under its own unit tests | the entry point and its 5 unit tests; the union entry point already looks through a pass-through (`_expand_pass_through_consumers`) |
      | source search's inner widened attempt (`_source_concepts_via_graph`): retry with the WHERE's columns added to the concept set | the widened attempt never produced a scan (99,567 searches) | the attempt loop, and with it `finalize_select_node`'s regroup-to-requested-grain branch (45 lines, 210,184 calls, never entered) and its `requested_concepts` parameter. `gen_select_merge_node`'s own widened retry, which does fire, stays |
      | `final_cover.unrendered` and `_feeders`: what a group exposes but cannot render through a twin | returned `{}` in all 350,641 calls, in both readers (`renders`, `elect_cover`) | both functions. `_raise_if_output_unrendered` still fails the build loudly if a FINAL is ever handed a value it cannot render |
      | `_feeds_only_aggregates` / `_arm_local` (`strategy_builder.py`): let a ROOT scan read a coalescing axis off one arm when only aggregates read it | false in all 636 calls, so `arm_local` was always `arms_delivered` | both functions, `_PlannedReads.readers` and the `readers` parameter that carried the unfolded plan to them |
      | `strategy_builder._visible_addresses` | never entered, no caller | the function |

    - **Measured, not landed.**
      - `narrow_directional_join_types` and
        `downgrade_directional_join_for_proofs` (`grain_utility.py`): the
        narrowing branch was never taken in 23,400 calls over the suite,
        and the suite and corpus are green without the pass. The oracle
        A/B is not: `joins` 1042 and `spellings` 1312 each render an INNER
        as an outer join without it (rows identical). The suite did not
        hold the pass; `tests/core/processing/test_directional_join_narrowing.py`
        now does, red with it removed. A census over the suite is evidence
        about the suite: the oracle A/B stays a required gate for any
        clause it clears.
      - `_narrow_null_extending_joins` (`union_dim_pushdown.py`): its
        LEFT/RIGHT to INNER arm never fired in the pipeline. Kept: it is
        what makes stripping the consumer's dim join sound, and two
        end-to-end tests pin the rows it protects.
      - `select_merge_node`'s all-constant and single-abstract arms, and
        `create_select_node_candidate`'s constant branch: reached only by
        generator unit tests. Fallback sourcing; kept.
      - Seam 1's next cut ("source search takes the holder's node as a
        candidate source") was traced on `select customer_id, status where
        up_name in ab_up`: the row-stream group re-scans `customers` beside
        `orders` although its parent already holds `up_name`. Reading that
        parent needs source search to accept a built node as a source,
        which is a change to `SourcedScans`, not a clause. Not attempted
        here.
    - **Leads the census leaves** (never-deciding vetoes; none removed):
      `join_hoist._parent_already_joins_dim` (29 calls),
      `region_domains`' `reads_a_rollup` exclusion (509),
      `_PlannedReads.regroups` (619), `full_join_lowering`'s shape checks.
      Each needs its hazard reproduced or ruled out by construction, not a
      suite.
    - **Gate.**
      - Suite: 62,017 passed (5 unit tests went with the plain entry
        point), 17 failed on both sides (`main`'s credential-bound
        BigQuery, Snowflake and GCS tests). Captured against `main`
        (`-n 4`), 0 plans moved; the 91 keys that differ are the README's
        known noise (`test_dashboard_served_from`, the CLI tests).
      - Corpus (208 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, `filters`, `compositions`, seeds 0 to 3,000, both
        models, 36,000 queries): 0 statements with different SQL. The 6
        still bad (`joins` 812, 2553, `rowsets` 1210) are bad on `main`
        too. With the directional pass also removed the same run moved 2.
      - Fuzzer: 540/540.

94. **A row stream reads the holder's node, not a re-scan of its table
    (landed; seam 1's thirty-seventh slice, the redesign's seventh).**
    - **The premise.** Seam 90 marked a re-scan of a holder's table so the
      merge joining it would not pad the span, and named the cut that
      retires the mark: source search reads the holder's built node. Seam
      93 traced it on `select customer_id, status where up_name in ab_up`
      and found it is a change to what a source can be, not a clause.
    - **Measured first: the mark alone, ablated** (`tests/core/processing`,
      `tests/engine`, `tests/generators`; 4,440 tests). Four tests lose
      rows, in two shapes: the row stream beside a membership probe
      (`where up_name in ab_up`), and the row stream beside a gate
      (`count(customer_id) by * > 2 and reason is null`). In both the
      group's parent already holds the columns the re-scan fetches.
    - **The rule.** A ROOT is handed its parents as holders
      (`SourceRequest.holders`).
      - Source search swaps a built node in for a scan
        (`source_planning._read_holders`, `_holder_node`). The scan must be
        unconditioned and bind whole a span the group reads. The node is
        found under the holders, inside the region (`region_reads`,
        `region_boundary`). It must show the stamped holder's rows once
        each (`select_node_v2.row_chain`), at a grain the scan's keys hold,
        and render every column the scan does, none partially.
      - A ROOT re-asking, under a row WHERE, what a built holder ROOT
        answered is a filter over the node that holds those rows
        (`strategy_builder._holder_read`). The same read with no WHERE, and
        a swap below a node that is not a merge, were written and never
        ran in the suite or moved an oracle statement; both are left out. The existing twin search
        matched requests exactly, so a reader differing only in its read
        scope or its WHERE planned its own scans.
      - A re-scan no built node stands in for is a side like any other: it
        holds the span.
    - **What that deleted.** `StrategyNode.holder_rescans` and its copy in
      `with_marks`, `holder_rows`, `source_planning._stamp_holder_rescans`,
      and the read spans in the select cache's key (`history.py`).
      `joined_scope` reads `region_reads` alone. The mechanism is net
      larger (two functions in, one mark out): the gain is plans, and that
      a merge's scope is again a fact of the tree.
    - **Plans** (suite capture against `main`). The three membership-probe
      statements read `"cte_0"."up_name"` where they recomputed `UPPER`
      over a second scan's column, at the same CTE and join counts. The
      rowset-pairing plan seam 90 could only re-type
      (`select customer_id, status, r.status subset join r.customer_id =
      customer_id where status is null`) goes from 11 CTEs and 7 joins to 7
      and 4, on both twins. Unpinned variants measured the same way: `where
      status = 'delivered'` 9 CTEs and 7 joins to 7 and 4; `where label
      like 'a%' or status = 'delivered'` 7 and 5 to 5 and 3. Rows equal
      `main`'s. Pinned in `tests/core/processing/test_merge_joined_scope.py`.
    - **Re-ablated after the change** (same 4,440 tests):

      | clause | failures without it |
      |---|---|
      | `fed_gate` | 3 |
      | `ExtentOwnership.lookups` | 3 |
      | `_slice_scope` | 2 |
      | `relation_only` | 1 |
      | `_absent_witness_spans` | 0 here; seam 90 found 8 in the laws |

      None is freed.
    - **Measured, not landed.**
      - The filtered twin for any ROOT, not only a holder's reader: all
        rows hold, 5 plans move, 4 smaller and 2 larger (a statement can
        hold both). A larger plan on a query `main` answers is a
        regression, and nothing the planner knows at that point separates
        the two, so the read is offered to holder readers only.
      - The decision census re-run on `main` at 93a57bf: 725 `CONSTANT`,
        628 `DEAD ARM`, 113 `UNREACHED`, 14 `FIXED`; 885 lines of `if`
        body over 492 dead-arm sites, by inspection guards, raises and
        fallbacks. Seam 93's reading stands: nothing more to harvest by
        count.
    - **What is left of seam 1.** The group's half of the scope
      (`SpanScope.held`, `reads`, `declined`) is still read by source
      search before any side exists, and the five clauses above each hold
      rows. The next cut is not a clause either: a relation-only region
      and a fed gate are both "this group's rows are not the holder's",
      decided in two places.
    - **Gate.** Run with seam 95; see there. Alone, seam 94 moved 0
      statements in the oracle A/B and the corpus.

95. **A key every side of a FULL join holds is not nullable (landed; a row
    bug `main` had, found by seam 94's variants).**
    - **The bug.** `with r as select customer_id, status; select
      customer_id, status, r.status union join r.customer_id = customer_id
      where status = 'in-transit';` dropped `(3, 'in-transit',
      'in-transit')`: cat, who has no order. `where status = 'delivered'`
      and `where status is null` ran the same plan and were right only
      because cat's row is not in their answer.
    - **The cause.** FINAL pairs the filtered rows back to the row stream
      on `customer_id` and `order_id`. `order_id` is padded for cat, so the
      pair must be null-safe, and `get_modifiers` makes it so only when a
      solid key anchors the pair. `customer_id` is that key. But
      `find_nullable_concepts` marked it nullable: every source of it is
      padded by some FULL join, and the rule was "nullable if all its
      sources are padded". The column is rendered coalesced over those
      sources (`CTE.column_reads`), so it is NULL only on a row where all
      of them are padded at once, and a union join of two sides that both
      hold the key has no such row.
    - **The rule** (`utility.can_lack_all`). Walking the joins left-deep,
      a row can lack every holder of a column if the base holds none; an
      INNER or RIGHT join to a holder ends that; a RIGHT or FULL join to a
      non-holder starts it; a LEFT join changes nothing. A padded column
      is nullable only where that is possible. A source whose own column
      is nullable is no holder.
    - **Plans.** The three union-join statements above keep their 12 CTEs
      and 7 joins and now pair `order_id` null-safely; one join in them is
      a FULL where it was a LEFT, which is what keeps cat. Two other
      statements lose an `is not distinct from` for `=` on a key now
      proven solid (`test_rollup_label_over_union_joined_rowsets`,
      `test_union_join_aggregates_hold_the_authored_grain`).
    - **Pins.** `test_union_join_keeps_the_orderless_customer_under_a_where`
      (red on `main`), its subset-join twin, and
      `test_a_key_every_side_of_a_full_join_holds_is_not_nullable`.
    - **Gate** (seams 94 and 95 together).
      - Suite: 62,024 passed, 17 failed on both sides (`main`'s
        credential-bound BigQuery, Snowflake and GCS tests). Captured
        against `main` (`-n 4`), 221 statements moved and none has more
        CTEs or joins; 2 have fewer of both. The rest read a solid key
        where they read a coalesce, pair it with `=` where they paired it
        null-safely, or narrow a FULL to a LEFT (the dimension-chain,
        oracle-joins and validation laws, the tree-reporting dashboard).
        One pin of exact join types moved with them
        (`test_a_covered_right_beside_the_stream_holding_its_partners_joins_inner`:
        the stream leads, the covered right still joins INNER, rows
        unchanged).
      - Corpus (208 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, `filters`, `compositions`, seeds 0 to 3,000, both
        models): 0 newly wrong, 0 with more joins or scans, total scans,
        joins and CTEs unchanged. 105 statements render differently
        (`joins` 103, `rowsets` 2), all seam 95's: a join key read off one
        solid side with `=` where it was a null-safe coalesce.
      - Fuzzer: 540/540.
      - Seam 94 alone: suite 62,021 passed, 17 failed on both sides
        (`main`'s credential-bound BigQuery, Snowflake and GCS tests);
        oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, `filters`, `compositions`, seeds 0 to 3,000, both
        models): 0 statements with different SQL. The 6 still bad
        (`joins` 812, 2553, `rowsets` 1210) are bad on `main` too.

96. **The election names holders and nothing else (landed; seam 1's
    thirty-eighth slice).**
    - **The premise.** Seam 94 left five clauses each holding a row or a
      plan, and called the next cut "not a clause". Two of the five sat in
      the election without being elections: `ExtentOwnership.lookups` (a
      per-group fact computed beside the holders) and `relation_only` (a
      filter applied to each exposer in turn).
    - **Lookups are a fact of the group.** A lookup (a ROOT group only
      FINAL reads) makes no row of a completion-kept span it carries. Every
      input of that is the group's own: its derivation, its successors, its
      members, the keyspace. `strategy_builder._lookup_spans` reads them
      where the group's scope is built (`_group_span_scope`), and
      `_completion_lookups` and the `lookups` field are gone. The old rule
      also intersected with the demanded spans; no statement in any gate
      needed that.
    - **Relation-only is a span rule.** A key a group carries only to pair
      with a rowset handle was subtracted from each exposer's spans. It is
      subtracted once from the spans the election runs over: the boundary's
      body pads it and no group holds it. Seam 94's ablation of it was
      traced to its row: `test_declared_join_beside_a_property_of_the_superset_key`
      loses `('cat', 0)` because the OWN domain becomes a holder, the
      rowset body stops padding, and a covered narrowing then INNERs the
      join.
    - **What that deleted.** `_completion_lookups`, `ExtentOwnership.lookups`,
      the exposer loop and its early return. `elect_extent_owners` returns
      `ExtentOwnership(holders=...)`: one field, one question.
    - **Pins.** The two lookup tests in `test_completion_owner.py` read the
      group's scope (`GroupScopes.unextending`) where they read the
      election.

97. **A slice leaves out the witness's `~` and nothing else (landed; seam
    1's thirty-ninth slice).**
    - **The premise.** A `group ... by` none of whose values exists on a
      region reads a solid slice of a ROOT parent that pads its keys
      (seams 59 to 61). The slice dropped two sets: the region's own spans
      (`absent_spans`) and the `~` its witnesses bind
      (`_absent_witness_spans`). Seam 94's table had `_slice_scope` at 2
      failures, both its own unit tests, and the witness spans at 8 in the
      laws.
    - **Measured** against the extent laws (2,121 tests, green on `main`).
      The slice off, the solid test off and the witness spans off each
      fail the same 8 tests (7 seeds of
      `test_an_unflown_tail_adds_no_flight_values` and
      `test_a_witness_own_partial_binding_pads_its_region`). The slice
      with the witness spans alone fails none, and moves 0 of the 2,071
      captured law statements.
    - **The rule.** `parent_for_consumer` asks `_absent_witness_spans`
      only. The parent pads such a region by joining through a witness's
      `~`; with that unextended the slice pads none of it, and naming the
      region's own spans as well changed no slice in any gate.
      `absent_spans` keeps its other reader: the group's own scope
      (`_group_span_scope`).
    - **Measured, not landed.** Two more terms of the solid test look
      redundant and are not:

      | variant (with the witness-only slice) | law rows | law statements moved | larger |
      |---|---|---|---|
      | without `- asked.scope.declined` | hold | 12 | 4 |
      | without `_pads_keys` | hold | 18 | 15 (8 with more CTEs) |
      | without both | hold | 55 over the suite | about 30 |

      Each is a plan-size rule, not a row rule: without it a reader is
      handed a slice where the shared parent would do. Kept.

98. **A census of set terms; nine that never change a result (landed).**
    - **The premise.** Seam 93's decision census counts booleans. The
      extent code is mostly set algebra (`held | unextended`,
      `spans & exposed - relation_only`), and seam 97's redundant term was
      a union operand: nothing counted it.
    - **The tool.** `local_scripts/sql_ab/set_term_census_plugin.py`
      rewrites the planner's modules on import and counts, for every `|`,
      `-`, `&` and augmented form evaluated on two sets, whether each side
      changed the result. `set_term_census.py` prints the terms idle at
      every evaluation. Over the suite: 1,542 sites reached, 120 idle
      terms. It moves no SQL (the run it rode on diffed clean against
      `main`).
    - **Reading it.** As with the decision census, most idle terms are a
      subtraction that never subtracts or a cap that never caps
      (`& cap_gid` at five sites of `group_graph`, 1.4M evaluations): no
      suite shows those unneeded. The ones taken are true by construction,
      or restate a set the other operand already holds:

      | site | term | why it is idle |
      |---|---|---|
      | `strategy_builder.absent_spans` | `& keyspace.in_play_spans` | a live region's spans are in play by definition |
      | `strategy_builder.absent_spans` | `\| r.live_completes` | 1,389 evaluations, none added a span |
      | `strategy_builder._lookup_spans` | `set(group.output_concepts) \|` | 935 evaluations; a ROOT's outputs are its members |
      | `extent_ownership` holders | `spans &` | 3,992 evaluations; a domain's spans are the election's by construction, and none is relation-only |
      | `region_domains._apart_by` | `\| present` | a closure holds its seed |
      | `merge_node` gate cap | `gate_keys - {k in row_keys, not in gate_keys}` | removes only what is not there |
      | `group_graph` capability (2 sites) | `region_join_keys &` | a carried span is a domain's span |
      | `_elide_single_parent_passthrough` | `parent.region_spans \|` | 8,073 evaluations; the contract is the projection's |
      | leaf holder stamp | `node.region_spans \|` | 218 evaluations; the node has none before the stamp |

    - **Not taken.** `merge_node._join_proofs`'s `zero` (792 evaluations
      with a non-empty set, none removing a proof) and the `cap_gid`
      intersections are vetoes. `join_resolution`'s `grain | determined`
      pairs are idle one way at one site and the other way at another.
    - **The clauses left, as ablated on `main` before these seams** (`tests/core/processing`,
      `tests/engine`, `tests/generators`):

      | clause | failures without it | what it is |
      |---|---|---|
      | `fed_gate` | 3 | 1 row test; 2 where the planner raises (`_check_final_atoms_precede_aggregates`) |
      | lookups (`_lookup_spans`) | 1 | a plan-size pin: one scan and one join more |
      | `_slice_scope` | 2 here, 8 in the laws | rows |
      | `relation_only` | 1 | rows (seam 96) |

      Four clauses, each with a named row or plan. The fifth of seam 94's
      table (`_absent_witness_spans`) is now the slice's whole input.
    - **Also measured: oracle seed `joins` 812, bad on `main`.** Reduced to
      `with r as select city, max(height) as v1 where height > 2; with t as
      select city, tree_form, count(tree_id) as w0 where city = 'A';
      select r.city, r.v1, t.tree_form, avg(t.w0) by r.city as p0 subset
      join r.city = t.city where t.tree_form is null;`, which returns
      `('A', 5, 'broadleaf', 1.0)`. The atom is placed on the aggregate's
      input and not on FINAL; without `r.v1` it is placed on both. The
      decision is `condition_placement._uncovered_exposing_output_contributor`.
      Not fixed here.
    - **What is left of seam 1.** The election is one field. The scope a
      group is built under is `held`, `unextended` and `reads`, each read
      off the group, its parents or the keyspace. What remains is the four
      clauses above and the two plan-size terms of seam 97: rules with a
      measured reason, not undecided ownership. The redesign's question
      (who makes a region's rows) has one answer per span kind in
      `docs/extent_ownership.md`.
    - **Gate** (seams 96 to 98 together).
      - Suite: 62,023 passed, 17 failed on both sides (`main`'s
        credential-bound BigQuery, Snowflake and GCS tests). Captured
        against `main` (`-n 4`), 0 plans moved; the keys that differ are
        the README's known noise. Seams 96 and 97 alone gave the same
        result. In the final run
        `test_deadline_without_sigalrm_ends_a_plan_that_loops` (the
        oracle runner's timer, no planner code) hung its worker and was
        killed; it passes run alone.
      - Corpus (208 statements): 0 moved.
      - Oracle A/B against `main` (`first`, `spellings`, `joins`,
        `rowsets`, `filters`, `compositions`, seeds 0 to 3,000, both
        models, 36,000 queries, `--no-cache`): 0 statements with different
        SQL. The 6 still bad (`joins` 812, 2553, `rowsets` 1210) are bad on
        `main` too.
      - Fuzzer: 540/540.

99. **One owner for a handle's rowset (landed; seam 9's tag half, first
    slice).**
    - **The premise.** Seam 9 left the `rowset_name` tag as the planner's
      only spelling of "which boundary is this". Reading it was spelled
      once per module: `isinstance(c.lineage, BuildRowsetItem)` then
      `c.lineage.rowset.name`, as ten private helpers and eleven inline
      copies, one of which (`final_cover._rowset_name`) landed after seam
      98. Each copy
      was the same question with its own `None` handling, and three
      (`strategy_builder`, `condition_placement` twice) were the same
      "relation keys of these rowsets" scan over the scoped-join groups.
    - **The owners.** `build.rowset_of(concept)` (was `build._rowset_name`)
      and `build.rowsets_read_by(concepts)` for a concept;
      `BuildEnvironment.rowset_of`, `rowsets_of` and `rowset_relation_keys`
      for an address. Gone: `concept_graph._rowset_of`, `_rowset_name_of`
      and `_anchor_rowset_name`; `strategy_builder._rowsets_at` and its
      nested `_rowset_of`; `condition_placement._rowset_join_keys` and its
      two inline twins; `join_plan._rowset_names`; `final_cover._rowset_name`;
      `group_graph._lineage_rowsets` (a recursive copy of
      `discovery_utility._rowsets_read_by`, which moved to `build`). About
      100 lines net.
    - **What it is not.** The tag is still a name. A boundary scope id (the
      other half of seam 9) would key the same reads by the boundary, not
      by a string a union arm and a rowset happen to share; with one owner
      that is now one function's change, not eighteen. `grain_pin` keeps
      its author-side copy: `trilogy.core.models.build` imports through it.
    - **Plans.** None moved (gate below).

100. **Seam 10's last lead, measured and closed: the rollup key-dim fold
     stays whole.**
     - **The premise.** Seam 10's seventh slice left `_fold_rollup_key_dims`
       as a plan-size rule with an open half: 4 plans gain a CTE and a join
       without it, 10 rollup law reads get 32 characters shorter, and
       "narrowing the fold to dims a later read cannot compute above the
       pass" might take both.
     - **Re-measured on `main`** (the fold off, the 120 rollup-touching test
       files, 18,689 tests, SQL captured both ways). Rows hold. The same 14
       plans move as before, and nothing else:

       | plans | without the fold |
       |---|---|
       | 10 (`test_rowset_reads_are_the_statement_rows[m120..m137]`) | the same CTEs and joins; `UPPER(department)` is computed in the reader instead of aliased through the pass, 32 characters |
       | `test_named_grouping_partition_ranks_rollup_subtotals` | 3 CTEs to 4, 0 joins to 1 |
       | two subset-join rollups | one CTE more each |
       | `test_rollup_sibling_column_join_preserves_subtotals` | a regroup above the join that re-projects every grouping flag |

     - **Closed.** The one saving is an alias; every cost is a CTE, a join
       or a regroup. A narrowing would need the reader's shape (FINAL alone
       reads the pass, with no other parent) before the group graph exists,
       to save 32 characters. The fold stays as it is, a plan-size rule
       with a named pin per cost.

101. **A census of the code since seam 93 (landed; one fallback).**
     - **The run.** The decision census re-run on `main` at `de023b9`
       (62,042 tests), read for the functions seams 94 to 98 and #1281 to
       #1284 added. As seam 93 found, what never decides is a guard: the
       holder read's grain and partial tests, `_never_padded_side`'s bucket
       check, `_rows_pass`'s FINAL skip. None is taken.
     - **Taken: the slice's second sourcing.** `parent_for_consumer` built
       a solid or narrower slice with `build_node(ROOT)` and, when that
       returned nothing, asked `plan_source` the same request without the
       holders (15,196 slices, never once). `gen_root` already asks
       `plan_source` that request first, and a ROOT slice has no holders,
       so the retry restated its own first call. A slice that cannot be
       sourced shares the parent, as it did whenever the retry also failed.
     - **Measured, not landed: relation-only in the keyspace.** Seam 96
       made `relation_only` a span rule in the election, and seam 94 called
       it and the fed gate "this group's rows are not the holder's, decided
       in two places". Subtracting it once in `Keyspace.output_demanded_spans`
       (so no consumer demands such a span) fails
       `test_declared_join_beside_a_property_of_the_superset_key`: the
       region is still counted (`region_domains._counted`, `count(rs2.oid)`),
       its OWN domain holds `local.customer_id`, and the election, now
       without its subtraction, makes it a holder. The rule is the
       election's because the domain is; moving it means a domain that is
       not built for a relation-only span, which is a region-domain change.

    **Gate** (seams 99 to 101 together, against `de023b9`).
    - Suite: 62,043 passed, 17 failed on both sides (`main`'s
      credential-bound BigQuery, Snowflake and GCS tests). Captured against
      `main` (`-n 4`), 0 plans moved: the keys that differ are the README's
      known noise, plus 15 column- and arm-order keys
      (`test_fixed_value_lifecycle_laws`, `test_input_narrowing`) that move
      between two runs of `main` itself.
    - Corpus (204 statements): 0 moved.
    - Oracle A/B against `main` (`first`, `spellings`, `joins`, `rowsets`,
      `filters`, `compositions`, seeds 0 to 3,000, both models): 0
      statements with different SQL, 0 broken, 0 still bad.
    - Fuzzer: 540/540.

102. **One owner for a handle's content (landed; seam 9's tag half, second
     slice).**
     - **The premise.** Seam 99 gave "which rowset is this a handle of" one
       owner. Its twin question, "which body column does this handle read",
       was still spelled inline: `isinstance(c.lineage, BuildRowsetItem)`
       then `c.lineage.content`, in 44 lines across 16 modules, two `while`
       loops unwrapping nested handles (`dialect._content` and
       `_constant_column`), and two copies of the select-alias unwrap
       (`rowset._body_address` and `concept_graph._rowset_row_identity`).
     - **The owners.** `build.handle_content(concept)` (the body column, or
       None for a non-handle), `build.body_column` (through every handle)
       and `build.body_address` (through the select alias). "Is this a
       handle" is `rowset_of(c) is not None`, seam 99's owner. Gone:
       `dialect._content`, `rowset._body_address`, the inline alias unwrap in
       `concept_graph`, and `strategy_builder`'s copy of the body-minted name
       test (it calls `discovery_utility.body_minted`, which was private).
     - **What stays.** `collapse_single_parent.produces_unbound_rowset` keeps
       its `isinstance` test: its unit tests stub a handle's lineage without
       a rowset. A `BuildRowsetItem` test that dispatches on the
       lineage's type (the renderer, `scope_diagnostics`, `render_binding`)
       or reads the rowset itself (its select, its `derived_concepts`) is not
       this question. `join_plan._is_handle` asks the derivation, which also
       holds for a wrapped lineage, so it is left as it is.
     - **Plans.** None moved (gate below).

103. **A group's rowset boundary is a field (landed; seam 9's scope-id
     half).**
     - **The premise.** The rowset grouping rule buckets one rowset's
       handles into one boundary group keyed by the rowset's name, and then
       drops the name: it survived only in the bucket's discriminator
       string (`rowset:<name>`). Every later reader recovered it on its own:
       `condition_placement` parsed the discriminator
       (`removeprefix("rowset:")`), `_rowset_relation_keys` re-read each
       member's concept tag, and `group_graph._group_rowsets` re-asked the
       environment for each member. On the concept side, the tag
       (`ConceptAttrs.rowset_name`) was decided by 30 inline lines in the
       node builder, and `condition_placement` read it through two lookups
       that disagreed on a node without one, one of which also guessed a
       rowset from an address's namespace.
     - **The owners.** A node's boundary is decided once
       (`concept_graph._node_boundary`: a handle's rowset, a demanded
       union or multiselect output's wrapping rowset, a presence probe's
       member's rowset) and stored as `ConceptAttrs.boundary`. A group's is
       set once by the rule that keys on it (`GroupBucket.boundary`, copied
       to `GroupAttrs.boundary`; a region domain or split beside a boundary
       keeps it). Condition placement reads an address's boundary through one
       lookup (`_boundary_of`). Gone: the discriminator parse,
       `condition_placement._rowset_relation_keys`, `_is_rowset_handle`,
       `_own_rowset_handle`, `group_graph._group_rowsets`' environment walk.
     - **Measured first.** Each old spelling ran beside the new field over
       5,700 tests (`tests/engine`, `tests/core/processing`,
       `tests/join_matrix`, `tests/modeling`), logging any disagreement. The
       two condition-placement reads never disagreed. `_group_rowsets`
       disagreed once, on a hand-built `GroupAttrs` in a unit test (now given
       its boundary). The namespace guess was reached 306 times and never
       answered yes, so it is gone.
     - **Not taken: two readers that ask a different question.**
       `join_plan._boundary_columns` reads every rowset a group's columns
       name, which for a rowset over a union rowset is two
       (`{'rolled', 'combined'}`). `final_cover._subset_rowsets` names the
       rowset of any group whose outputs are one rowset's handles, not just
       boundaries. Both disagree with the field by design.
     - **What is left of seam 9.** The tag is a field of the node and of
       the group, and is decided in one place for each. A union arm's scope
       is still a label prefix (`arm:`). Both are "planned inside a boundary",
       but nothing reads them together, so merging them would rename a field
       and change no reader.
     - **Plans.** None moved (gate below).

     **Gate** (seams 102 and 103 together, against `7e59c86`).
    - Suite: 62,037 passed, 17 failed on both sides (`main`'s
      credential-bound BigQuery, Snowflake and GCS tests); the 6 more of the
      capture run were the optimizer's unit stubs, fixed by keeping its
      `isinstance` (above), and pass. Captured against `main` (`-n 3`), 0
      plans moved: the keys that differ are the README's known noise
      (`test_grain_check_exact`, `test_dashboard_served_from`, the CLI and
      ingest tests, `test_mocking`, `test_gcat::test_environment`,
      `test_input_narrowing`), a local server's port in
      `test_unbuilt_sources` and `test_duckdb_gcs_audited_publish`, and a
      Rust-binary test that skips on the base.
    - Corpus (204 statements): 0 moved.
    - Oracle A/B against `main` (`first`, `spellings`, `joins`, `rowsets`,
      `filters`, `compositions`, seeds 0 to 3,000, both models, 36,000
      queries): 0 statements with different SQL, 0 broken, 0 still bad.
    - Fuzzer: 540/540.

104. **One owner for what a condition says about NULL, zero and sets
     (landed).**
     - **The premise.** Seams 99 to 103 gave a rowset handle's questions one
       owner. The condition atoms had the same shape: one question, spelled
       per module, each copy with its own edge cases.
     - **A null test.** "Which concept does `x is [not] null` test" was
       spelled four times: `condition_utility._not_null_concept`,
       `condition_routing._is_null_test`, the inline operand test of
       `datasource_condition_atom_state`, and
       `grain_utility._null_tested_addresses`. It is
       `condition_utility.null_test` (the concept, and whether the atom asks
       for NULL), read through `is_null_concept` and `not_null_concept`.
     - **A value at zero.** "Does this comparison hold where a COUNT reads 0"
       had two owners that disagreed. `condition_utility` (`_zero_default_proves`,
       `_fails_at_zero`, `zero_rejections`) read either operand order and any
       foldable literal, but only a conjunction's atoms.
       `condition_placement` (`_ABSENT_COMPARISONS`, `_holds_at_zero`,
       `_rejects_zero`) read a disjunction (rejected only where both sides
       reject), but only `count <op> number`. It is one function,
       `condition_utility.holds_at_zero`. `zero_rejections` walks a whole
       condition: a conjunction rejects what either side does, a disjunction
       what both do. Each reader now sees the other's cases (`1 <= count(x)`,
       `count(x) in (1, 2)`, `count(x) = 1 or count(x) = 2`).
     - **One case kept apart, measured.** `args_holding_on_absent` never read
       a literal `in` list as rejecting 0: that atom is decided whole, by
       `_literal_membership_on_absent`. Reading `count(tag) by species in
       (5, 3)` as rejecting 0 is more precise, but `final_cover.elect_cover`
       then takes the count's gate group as a cover candidate. It elected a
       row-grain join plus a GROUP BY over the species-grain lookup main
       reads (oracle `first` seed 1196, both models). So
       `zero_rejections(atom, membership=False)` keeps main's rule there.
       Letting the election see the precise answer without that regression
       is open work.
     - **The sets a condition reads.** "The columns of the sets a condition
       tests membership in" was spelled six times. `identity_group` and
       `merge_irrelevant_group_by` each had a `_membership_sets`.
       `predicate_pushdown` had `_existence_addresses` and an inline copy,
       and `join_hoist` an inline copy. "Does a condition read a set" was
       `_reads_a_set` in `condition_placement` and `projection`, plus
       `strategy_builder`'s filter-member test. All read
       `condition_utility.membership_set_addresses`, whose docstring keeps
       the one rule the copies agreed on: a literal list is no set.
     - **Plans.** See the gate below.

105. **The physical layer reads its facts from below the planner (landed).**
     - **The premise.** Join resolution and the merge node are built from the
       planner's output, so they should not import it. They did, through ten
       in-function imports, each with a comment naming the cycle it dodged.
       Each one was a fact that lived in the wrong module, not a cycle.
     - **What a condition does on an absent group.**
       `holds_on_absent_group` and `args_holding_on_absent` (and
       `_literal_membership_on_absent`) are facts about an atom, so they move
       to `condition_utility`. `merge_node` and `join_resolution` import them
       normally.
     - **What a condition proves non-null.** `non_null_proofs` moves from
       `grain_utility` to `condition_utility`, beside the walkers it calls.
       That ends the `join_resolution` to `grain_utility` cycle, so
       `grain_utility` imports `complete_key_domain` normally too.
     - **The environment's functional dependencies.** The build-environment
       closure (`build_fd_closure`, `strict_fd_closure`, `joined_fd_closure`,
       `row_keys`, `minimize_build_grain` and their facts cache) moves to
       `trilogy/core/processing/functional_dependency.py`.
       `v4_helper/functional_dependency.py` keeps only the closure over the
       planner's `ConceptAttrs`. Seven in-function imports go, with
       `join_resolution._fd_closure`, a wrapper that existed only to import
       lazily. `models/build.py` still imports the module lazily: models sit
       below processing.
     - **Authored key groups.** `coalescing_axis_group`, `is_coalescing_axis`,
       `axis_scalar_reads` (from `presence_probe`) and
       `authored_join_pair_candidates` with `AuthoredJoinPair` (from
       `node_generators.common`) read only the environment's declared
       relations. They move to `join_key_groups`, which already held
       `is_join_key_group`. That was join resolution's last in-function
       import.
     - **A rowset's row identity.** `concept_graph._rowset_row_identity` was
       imported privately and lazily by `group_node`. It is
       `BuildEnvironment.rowset_row_identity`, beside seam 99's `rowset_of`
       and `rowset_relation_keys`.
     - **Seven were never needed.** Each imported a module its own file
       already imported at the top, or one with no path back: `group_node`
       (`discovery_utility`), `discovery_utility` (`condition_utility`,
       `graph_models`), `strategy_builder` (`condition_placement`,
       `discovery_utility`), `datasource_nodes` (`union_node`), and
       `query_processor` (`compute_safe_address`).
     - **What is left.** Over `trilogy/core/processing`,
       `trilogy/core/optimizations` and `query_processor.py`, in-function
       imports fall from 36 to 11:
       - seven are the planner's own recursion (`search_concepts`,
         `build_node`);
       - two are the optimizer reading the dialect;
       - one is the graph library;
       - one is `history`'s select node.

106. **Twins (landed).** An AST scan of every function body, with names and
     docstrings normalized, found these copies:
     - **`counted_key`**: an exact copy in `group_node` and `concept_graph`.
       It moves to `build.counted_key`, a fact of the concept.
     - **`graph_models._condition_canonical_addresses`**: a copy of
       `condition_utility.condition_required_addresses`.
     - **`join_resolution._gate_passes_padding` and `_unfiltered_copy`**:
       they shared a 10-line prefix (one side past filters the other
       skipped, its grain determined by the other's rows, the merge applying
       the rest). It is `_gated_pair`, and each reads it.
     - **The kept-set feeder**: a set planned under the WHERE is searched at
       its content's grain and projected to its columns. That was written in
       `strategy_builder._CleanFeederCache` and again in
       `condition_sources._kept_feeder`, which reached two private
       `strategy_builder` functions through a lazy import. They are
       `discovery_utility.at_own_grain` and `group_node.set_feeder`.

     **Gate** (seams 104 to 106 together, against `2ee1842`).
     - **Suite** (`-n 4`): 62,043 passed. The 17 failures are `main`'s
       credential-bound BigQuery, Snowflake and GCS tests. SQL capture
       against `main`: 0 plans moved. The 28 keys that differ are the README's
       known noise (`test_fixed_value_lifecycle_laws` column order,
       `test_input_narrowing` arm order), plus temp paths, ports and a
       Rust-binary test that skips on the base.
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `main`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models, 36,000 queries. 0 with different SQL, 0 broken, 0 still bad.
       The first run moved `first` seed 1196; see seam 104's kept case.
     - **Fuzzer:** 540/540.
     - `mypy trilogy`, `black` and `ruff check trilogy` are clean.

107. **Seam 104's kept case, measured: the cost is the cover's, not the
     membership answer's (not landed).**
     - **The premise.** Seam 104 kept one rule apart: `args_holding_on_absent`
       does not read a literal `in` list as rejecting 0, because the precise
       answer moves `final_cover.elect_cover` to a costlier plan (oracle
       `first` seed 1196).
     - **What it is.** The membership answer is not where the cost comes
       from. `select species, avg(height) by tree_form as v0 where
       count_distinct(tag) by species = 3 having v0 > 1` takes the costlier
       plan on `main` too. The cover reads `species` off the gate's own
       group, and the merge bridges it back to `tree_form` through the
       row-grain join and regroups. The `in (5, 3)` spelling escapes only
       because the imprecise answer makes the gate "feed an absent atom"
       (`feeds_absent_atom`), a demotion meant for something else.
     - **Tried.**
       - Demoting every gate group whenever the FINAL applies the WHERE, not
         only beside a second gate. That fixes both spellings and moves 0
         corpus statements. Over the suite it grows 5 law plans (oracle
         `nested` 258 and 260, `windows` 153, `expressions` 266: a CTE or a
         join each), because a lone gate at the select's grain is often the
         cheapest holder of its key.
       - Demoting a lone gate only where it lacks a key the selected
         aggregates group by. That keeps 1196 and 260 as on `main`. It still
         grows 258, 153 and 266: there the key is computed from, or a
         property of, a column the gate holds, and in 266 the demotion moves
         the cover from the row stream onto a regrouped copy of it.
     - **Open.** The cover needs to know which group the merge will bridge a
       gate's key through, before anything is built. That is an election
       change, not a rule over gate groups. `= 3` is a plan-size lead on
       `main` today, so the oracle A/B cannot see it.

108. **A label is read through its record (landed).**
     - **The premise.** Seam 103 made a rowset boundary a field, so no reader
       parses a discriminator. The sub-graph label was still parsed by its
       readers. `_scope_and_phase(attrs[gid].label)[1] == "condition"` (and
       its `[0]`, `!=` and `== "blank"` forms) was written 28 times across six
       modules, five of them importing a private function of `concept_graph`.
       `condition_stage_of_label(x.label)` was written twice, and one
       reader parsed a group id (`gid.startswith("grp:[@")`).
     - **The owner.** `v4_helper/labels.py` holds the format: the suffix,
       the stage qualifier, the one parser and the two builders. `GroupAttrs`,
       `ConceptAttrs` and `GroupBucket` are `Labelled`, and answer `scope`,
       `is_condition` and `condition_stage`. A bare label string (a walk's,
       before any record exists) is read by `label_scope` and
       `is_condition_label`. The concept graph's scope-and-phase index keys
       on `(scope, is_condition)` instead of the strings "blank" and
       "condition". `_gate_key_row_stream` asks `is_condition` instead of
       reading the group id.

109. **A source-search node's kind and address have one owner (landed).**
     - **The premise.** The source graphs name a concept node `c~<address>`
       (with `@<grain>` in the search graph) and a datasource `ds~<id>`. That
       format was written as a raw literal 33 times outside `graph_models`:
       `startswith("c~")` and
       `startswith("ds~")` tests, `f"c~{...}"` and `f"ds~{...}"` builders,
       and `removeprefix("c~")`. Two functions parsed a node's address:
       `network_model.node_address` and `datasource_nodes.extract_address`.
     - **The owner.** `graph_models` already built the nodes
       (`concept_to_node`, `datasource_to_node`, `union_to_node`). It now
       also holds `address_node`, `datasource_node`, `is_concept_node`,
       `is_datasource_node` and `node_address`. No module outside it spells
       the prefixes, and `extract_address` is gone.

110. **Near twins (landed).** Seam 106's AST scan matched exact copies. The
     scan here matched normalized statement sequences at 80% or better, and
     then looked for every other copy of each pattern it found.
     - **The pseudonym class of a set of concepts.** `utility.equivalent_addresses`
       already existed. It was spelled out again as an add-and-update loop in
       `utility.nullable_addresses_with_pseudonyms`,
       `null_provenance._optional_leaf_addresses`, join resolution's direct
       axis cache, `base_node._visible_addresses`, `nullability_aliases` and
       predicate pushdown's group keys. `grain_utility.nullable_spellings`
       only renamed it. All of these now read it.
     - **A where clause from atoms.** That was written six times:
       `strategy_builder._wrap_atoms`, `condition_injection._where_of`,
       `root._where_clause`, two inline copies in `root`, and
       `combine_where_clauses`. It is `condition_utility.where_of`.
     - **A where clause split by a predicate.** `split_existence_atoms` and
       `root._split_aggregate_gates` were one loop with different tests. Both
       are `condition_utility.split_where`.
     - **Does a lineage read one of these addresses.** These were
       `condition_utility._derives_from` and `join_resolution._reads_any`.
       Both are now `condition_utility.lineage_reads_any`.
     - **A right side that keeps no row of its own.** `merge_node._cap_lookup_joins`
       and `_cap_gate_joins` ended in the same RIGHT-to-INNER, FULL-to-LEFT
       rewrite. It is `_keep_no_right_row`.
     - **A strategy-node walk.** `_iter_strategy_nodes` and `_iter_row_nodes`
       differed only in which parents they followed. The walk takes its
       parents as an argument.
     - **The datasource providing given columns.**
       `join_hoist._find_left_base_datasource` and
       `union_dim_pushdown._branch_left_datasource` were exact copies, missed
       by seam 106 because they are methods. Both are now
       `optimizations.utils.datasource_providing`.

111. **Strays (landed).**
     - **An ablation switch left in.** `_fold_rollup_key_dims` read a
       `NOFOLD` environment variable from seam 100's measurement.
     - **In-function imports.** `grain_claim_unheld` is a grain fact
       (`strict_fd_determines` over a parent's grain). It lived in the BASIC
       generator, so `strategy_builder` imported it lazily. It moves to
       `grain_utility`. `utility` imports `trilogy.core.graph` at the top,
       since nothing there imports back. `query_processor` imports
       `functools` and `weakref` at the top. Over the audit's scope,
       in-function imports fall from 11 to 9:
       - six are the planner's own recursion (`search_concepts`,
         `build_node`);
       - two are the optimizer reading the dialect;
       - one is `history`'s select node.

     **Gate** (seams 108 to 111 together, against `4bcb6d9`).
     - **Suite** (`-n 4`): 62,046 passed. The 17 failures are `main`'s
       credential-bound BigQuery, Snowflake and GCS tests. SQL capture against
       `main`: 0 plans moved. The 52 keys that differ are the README's known
       noise (`test_dashboard_served_from` statement counts,
       `test_input_narrowing` arm order, `test_cli_consistency`'s ingest
       statements), plus temp paths and a Rust-binary test that skips on the
       base.
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `main`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models. 0 with different SQL, 0 broken, 0 still bad.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` reports only the 173
       findings `main` has.

112. **A ROOT bridge is its keys' lookup; seam 104's kept case lands
     (landed; seam 107's lead).**
     - **The premise.** Seam 107 traced the costlier plan of `select
       species, avg(height) by tree_form as v0 where count_distinct(tag) by
       species = 2 having v0 > 1` to the cover, and asked for an election
       that knows which group the merge bridges a gate's key through. Traced
       again, the election is right: the gate's own group holds exactly the
       species that passed. The cost is the bridge. `join_plan.elect_bridges`
       picks the ROOT holding `species` and `tree_form` to join the gate's
       group to the value by `tree_form`, and that ROOT was built at row
       grain (the trees joined to the species lookup). The FINAL joined it
       whole and regrouped (`GROUP BY 1, 2`). A ROOT *contributor* is
       re-sourced to what the merge reads (`_resourced_root_contributor`);
       a bridge never was.
     - **The rule.** A ROOT bridge supplies only the keys it pairs on (and
       the keys the plan has it carry). Where one unfiltered scan of its own
       binds them, it is re-sourced and deduplicated to them as a contributor
       is (`strategy_builder._resourced_root_bridge`). Two limits, each a
       measured plan or row:
       - A bridge holding an argument of the FINAL's WHERE stays whole: the
         WHERE reads it there. Without this, 9 `test_padded_null_pairing`
         seeds fail to render (`amount is null` lost its column).
       - A re-source reading more than one scan, or under a WHERE, builds a
         second copy of rows the bridge's node already shares. The first cut
         took any strict subset of the bridge's scans, and grew 26 plans by
         a CTE and often a join (filters laws 83978, 146267, 660213, the
         dimension-chain laws); the one-scan rule grows none.
     - **Seam 104's kept case.** `zero_rejections` reads a literal `in`
       list as it reads `=`, so `count(x) by k in (5, 3)` rejects 0 in
       `args_holding_on_absent` too. The `membership` flag and
       `_is_membership` are gone. Seed 1196 keeps its size (4 joins, 5 CTEs; the join order moves),
       and `= 2` and `in (2, 5)` plan alike
       (`test_gate_key_bridge_lookup.py`, red on `main`).

113. **The cover's rank, censused (landed; one term narrowed).**
     - **The tool.** `local_scripts/sql_ab/cover_rank_census_plugin.py`
       wraps `final_cover.ranked` (the rank is now a named call, not a
       `sort` key) and, for every election of two or more candidates,
       drops each term in turn and counts the elections whose winner moves.
     - **The run** (whole suite, 106,681 elections): every term decides.
       The ancestor count decides 90,979, the rows-filtered test 2,736, the
       selected key 1,278, membership 222, the gate under a FINAL WHERE 166,
       the steering 104, a skipped row atom 86, the absent atom 49, a set
       only read 48, and `dim_keys` 3. Nothing to delete.
     - **The absent atom, narrowed.** Seam 107 called `feeds_absent_atom` a
       demotion meant for something else. Ablated over the files where it
       decides, it moves 13 law plans: 12 smaller (to a CTE and a join
       fewer) and one larger, spellings 11030 (`select tree_id, species,
       ... where (... or sum(height) by city, species is null)`). There the
       select's rows are finer than the gate's group, and read off it they
       pair back through a copy of the row stream. The term now demotes a
       gate only where its grain does not determine the select's row values.
       The 12 stay smaller and 11030 stays as on `main`.

114. **Status corrections.**
     - Seam 98's three seeds bad on `main` (`joins` 812 and 2553, `rowsets`
       1210) match the oracle on `main` today, both models.
     - Seam 11's "planner-owned collapse" was closed by seam 49 (handoff
       2.3(b)); the status lists that named it as open were stale.
     - What is left: seam 1's four pinned clauses (a redesign), and handoff
       2.7 (optional, 0 firings).

     **Gate** (seams 112 to 114 together, against `6e9b046`).
     - **Suite** (`-n 4`): 62,153 passed. The 17 failures are `main`'s
       credential-bound BigQuery, Snowflake and GCS tests; the oracle
       runner's `test_deadline_without_sigalrm_ends_a_plan_that_loops` hung
       its worker as in seam 98 and passes alone. SQL capture against
       `main`: 28 plans move, all smaller, 33 CTEs and 9 joins fewer in all
       (11 dimension-chain laws, 8 expressions, 4 sweep, 2 spellings, a
       filters shape, `test_where_gate_pairing` and two
       `test_derived_key_domain` cases). None grows. The other keys that
       differ are the README's known noise.
     - **Corpus** (204 statements): 0 moved.
     - **Oracle A/B** against `main`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000,
       both models. 0 broken, 0 still bad, no more joins, scans or summary
       reads; 12 statements with different SQL (`first` 567, 1196, 2542,
       2942; `spellings` 342, 567).
     - **Fuzzer:** 540/540.
     - `mypy trilogy`, `black` and `ruff check trilogy` are clean.

115. **A relation-only region has no domain (landed; seam 1's
     `relation_only` clause retired).**
     - **The premise.** Seam 96 subtracted the keys a group carries only to
       pair with a rowset handle from the spans the election runs over, and
       seam 101 found why the subtraction could not move into the keyspace:
       the region is still counted (`count(rs2.oid)`), its OWN domain is
       built, and the domain becomes a holder of a span whose rows the
       boundary's body pads. Traced on
       `test_declared_join_beside_a_property_of_the_superset_key`, the
       domain is built and then held of nothing: the election's subtraction
       undid the region-domain decision.
     - **The rule.** The question is the region's, not the election's: a
       region every span of which is a relation-only key gets no domain
       (`decide_region_domains`, `pairing_only`). The election then runs
       over the demanded spans as for any statement, and names the row
       stream and the rowset boundary as each span's lone source. The
       region is not dropped: without it (a cut in `build_keyspace` that
       read such spans as unread) the orderless customer's row is lost.
     - **What that deleted.** `elect_extent_owners(relation_only=...)`, its
       subtraction and docstring clause, and `GroupGraph.relation_only` (the
       election was its only reader). `ConceptAttrs.relation_only` stays:
       the keyspace and the grouping rules read it for other questions.
     - **Plan.** The pin's plan falls from 7 CTEs and 4 joins to 4 and 2 on
       both twins (the rowset is joined once, not re-scanned, grouped and
       re-joined through a domain no group read). No other plan moves.

116. **A selected keyless value the region feeds keeps the padded plan
     beside an absence atom (landed; a bug on `main`).**
     - **The bug.** `where order_id is null select count(customer_id) as
       n` raised on `main` (`UnresolvableQueryException`: the atom "could
       only be placed after the aggregates ['local.n']"). The region of the
       orderless customer gets an OWN domain; the absence atom is restated
       where the domain's rows join back, after the select's keyless
       count. The same statement with a keyless gate in its WHERE (`bal >
       avg_bal and order_id is null`) planned, because `fed_gate` kept the
       padded plan there, which applies the atom before any aggregate.
     - **The rule.** `fed_gate` asks whether a keyless value is one the
       region's rows feed. It is now asked of the selected values as well as
       the WHERE's inputs: beside an atom testing absence, either keeps the
       padded plan. The question is unchanged; the clause is one test where
       it was a per-address term of the undelivered list.
     - **Measured, not landed: three wider rules.** Retiring `fed_gate`
       for a rule over the select's shape fails rows or grows plans `main`
       answers:
       - any absence atom with nothing valued on the padding keeps the
         padded plan: at least 16 row pins fail (`test_padded_null_pairing`,
         `test_grain_pin_filter_agrees`, `test_region_dimension_attributes`);
       - the same beside any output aggregate: 13 row pins fail
         (`count(order_id) by customer_id` beside `bucket`);
       - beside an output aggregate grouped at the select's row keys: rows
         hold, but 5 plans grow (a keyless WHERE gate loses its padded plan,
         and `select customer_id, bucket, max(target) where name is null`
         goes from 3 CTEs to 5).
     - **Pins.** `test_v4_root_partition.py::test_an_absence_atom_precedes_the_selects_own_aggregation`
       (renamed from `..._reads_the_domain_unless_absence_is_tested`) adds
       the selected-count cases, two of which raise on `main`.

117. **Seam 1's other clauses, re-measured (not landed).**
     - **`_lookup_spans`** (3 pins without it: two in
       `test_completion_owner.py`, `test_completion_lookup_owner.py`): a
       lookup FINAL joins onto rows already holding every member completes
       its partial source again (`notes` against `customers`, a CTE and a
       join). Its generic statement, "FINAL holds every member through
       another contributor", reads the same group graph; nothing simpler
       answers it.
     - **`_slice_scope`** (8 law failures without it, none in
       `tests/core/processing`, `tests/engine`, `tests/generators`): the
       seeds seam 97 named. The slice must be sourced under its parent's
       scope less the witness's `~`; under the consumer's, a domain's span
       is completed again.
     - **A decision census over the suite** (seam 93's plugin, on this
       branch) found no new proof or unreachable arm in the code since seam
       101. Two cautions for the next reader: its counts for
       `region_domains` read every site as unreached, which cannot be (the
       module runs in every extent test), so a module imported before the
       plugin's rewrite is uninstrumented and its verdicts are void; and
       `MergeNode._row_reads`'s `BuildDatasource` arm is unreachable (a
       parent resolves to a `QueryDatasource`), but narrowing the merge's
       source types to say so ripples through twelve signatures in
       `join_resolution` and the models for one arm, so it was left.
     - **What is left of seam 1:** three clauses, each a measured rule:
       `fed_gate` (a plan size beside a WHERE gate, and the error seam 116
       fixed beside a selected value), `_lookup_spans` (a plan size) and
       `_slice_scope` (rows), and the two plan-size terms of seam 97.

     **Gate** (seams 115 to 117 together, against `7c2b268`).
     - **Suite** (`-n 4`): 62,074 passed. The 17 failures are `main`'s
       credential-bound BigQuery, Snowflake and GCS tests (62,070 passed on
       `main`). SQL capture against `main`: 2 plans move, both smaller (the
       seam-115 pin on both twins, 3 CTEs and 2 joins fewer each); none
       grows. The other keys that differ are the README's known noise and
       seam 101's column- and arm-order keys (`test_input_narrowing`, the
       assertion and grain-check laws, the dashboard and script-source
       tests). An earlier cut of seam 116 moved `test_derived_key_domain`'s
       invariance cases once under xdist; re-run alone they match `main`.
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `main`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000,
       both models, 36,000 queries. 0 broken, 0 still bad, 0 statements
       with different SQL (neither seam's shape is drawn by the sweep's
       generators).
     - **Fuzzer:** 540/540.
     - `mypy trilogy`, `black` and `ruff check trilogy` are clean.

118. **A decision census over the whole suite; seam 117's caution
     withdrawn (measured).**
     - **The run.** Seam 93's plugin on `main` at `fe0b5e5`, the whole
       suite (62,102 passed; the 17 failures are the credential-bound
       BigQuery, Snowflake and GCS tests), with `-p sqlcap` beside it so the
       same run is the gate's base capture.

       | finding | sites |
       |---|---|
       | `CONSTANT` | 722 |
       | `DEAD ARM` | 626 (32 with an arm of three lines or more) |
       | `UNREACHED` | 116 |
       | `FIXED` | 14 |
       | `RESTATED` | 677 |

     - **Seam 117's caution does not reproduce.** `region_domains` is
       rewritten and counted (953,990 operand evaluations over the suite,
       30 reported sites; `region_reads` 107,184, `extent_ownership`
       79,643), on a run of one file and on the whole suite alike. Its
       verdicts stand.
     - **Reading it.** Of the 116 unreached operands, 57 are the fallback of
       an `x or default`. The 32 dead arms of three lines or more, and the
       unreached `if` tests, were read one by one for whether construction
       rules the arm out. Many are guards that raise a planner-bug error, and
       two are `TYPE_CHECKING` imports. Two are ruled out by construction and
       deleted (seam 119), and one is seam 117's lead (seam 120). These are
       kept, each for a named reason:
       - `_null_holds_at_final`'s superset-side tail is pinned by oracle
         seeds past the suite's range (54051, 20230).
       - `_island_type`'s outer arm, `_mark_present`'s UNION arm and
         `_capped`'s second round are rules for a shape the suite does not
         draw; without them the failure is wrong rows.
       - `gen_select_merge_node`'s bare-coalescing-axis decline (never taken
         in 100,544 calls) is a veto: without it one member's table would be
         projected as the axis.
       - `create_select_node_candidate`'s all-constant arm (211,293 calls) is
         fallback sourcing, as seam 93 found.
       - `_active_parent_ctes`' source-map fallback and `seed_ctes`' last
         loop are optimizer fallbacks that never rescue.

119. **Two arms construction rules out (landed).**
     - **The bridge's datasource gap-fill** (`_datasource_nodes_for_bridge`,
       with `_bridge_has_non_basic_merge`). It re-registered a datasource
       node present in the bridge graph but missing from its `.datasources`
       map. In 95,095 checks every node was already registered, and
       construction says why:
       - every way a node enters the reference graph registers it in the
         same step (`env_processor`, the graph's own upgrade path);
       - every way one leaves drops both (`remove_node`,
         `remove_reference_nodes`, `subgraph`, `copy`);
       - the bridge's own additions are concept nodes and edges from
         registered scans.

       `_concept_has_non_basic_merge_origin` keeps its other reader (the
       local concept walk).
     - **`_merge_condition_routing`'s tail.** It returned the WHERE as a
       parent's own, INNER-joined, when a parent applied it exactly but some
       atom applied nowhere (`remaining is not None`). A parent whose
       `preexisting_conditions` equals the WHERE holds every one of its
       atoms (`_node_condition_atoms`), so `remaining` is `None` there: the
       loop could not return.

120. **A strategy node's parents are `QueryDatasource`s (landed; seam 117's
     lead).** `StrategyNode.resolve` returns a `QueryDatasource`, so what a
     merge, a group or a projection resolves its parents to is one, never a
     bare `BuildDatasource` (a scan's table is a leaf of the scan's own
     datasource). Seam 117 measured the cost of saying so as twelve
     signatures, for one arm. Typing it lets the merge drop every arm for the
     other kind:
     - `_row_reads`' aggregate arm (unreached over the suite);
     - the `isinstance` tests in `_limited`, the duplicate fold's hidden
       columns, `_group_decision`'s grouping-set pass-through, both
       drop-the-merge short-circuits and the merge's rollup carry;
     - the same tests in `StrategyNode._resolve` and `GroupNode._resolve`.

     The readers that take a merge's parents beside other sources
     (`get_node_joins`, `narrow_join_types`, the grain rules,
     `resolve_concept_map`, ...) take a `Sequence` of either kind. They walk
     down to a scan's table, so they keep both arms.

121. **One owner for a conjunction's atoms and for a key's lookup grain
     (landed; twins).** Seam 106's AST scan covered the planner, so it did
     not match the optimizer and the models:
     - `atom_contract.and_atoms` and `execute._and_atoms` were the same
       recursion, and `predicate_pushdown` spelled it a third time through
       `BuildConditional.decompose`. Each is that method or the atom
       itself, so `models.build.and_atoms` says it once and all three read
       it. `address_inputs._and_atoms` also opens parentheses, and
       `having_normalization`'s reads the authored tree; both stay.
     - `existence_having_fold._keyed_on` and
       `reuse_parent_lookup._unique_on` (a CTE with one row per value of a
       key) are `optimizations.utils.keyed_on`.

     **Gate** (seams 118 to 121 together, against `fe0b5e5`).
     - **Suite** (`-n 4`): 62,103 passed. The 17 failures are `main`'s
       credential-bound BigQuery, Snowflake and GCS tests (62,102 passed on
       `main`). SQL capture against `main`: no plan changes its CTE or join
       count. The 128 differing keys are the README's known noise:
       - random ports and hashes (`test_unbuilt_sources`, the GCS test);
       - grain-check column order (`test_mocking`, `test_gcat`);
       - the dashboard and CLI ingest tests;
       - `test_input_narrowing`'s arm order and capture timing.
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `fe0b5e5`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000,
       both models, 36,000 queries. 0 broken, 0 still bad, 0 statements
       with different SQL.
     - **Fuzzer:** 540/540.
     - `mypy trilogy`, `black` and `ruff check trilogy` are clean.

122. **A group's build in owned steps (landed).** `_build_group`
     (`strategy_builder.py`) was 574 lines; it is 248. Each block that owned
     one decision is a function that returns what it decided:
     - `_region_aggregate_parents`: an aggregate over a region (its parents
       and outputs);
     - `_merge_parents`: the non-UNION parent merge (parents, element
       filters, outputs);
     - `_dedup_aggregate_input` and `_dedup_columns`: a repeated aggregate
       input deduplicated at its grain, with an early return where nothing
       repeats or the input is already at grain;
     - `_answered_request`: a twin's request first, then a holder's read;
     - `_ordered_select_addresses` (a rowset's own handles first) and
       `_stamp_region_rows`.

123. **FINAL assembly in owned steps (landed).** `_assemble_final_node` was
     600 lines of locals threaded through one merge; it is 121. The join plan
     and the state its phases share are one `_FinalAssembly` (what is
     mandatory, the cover, the arms delivered, the final conditions and
     contract, the bridges and gates, with the projected, wrapped, narrowed
     and absorbed sets the phases grow). Each phase is a function of it:
     `_resourced_final_roots`, `_shaped_final_sides`,
     `_joined_final_bridges`, `_raise_if_rowset_islanded`, `_final_outputs`
     (which returns a `_FinalOutputs`: the outputs, pseudonym-only and
     filter-argument addresses, axis mates, region keys and argument nodes),
     `_joined_final_gates` and `_final_merge`.

124. **A WHERE atom's placement in owned steps (landed).** `_place_atom`
     (`condition_placement.py`) was 444 lines; it is 144. Its exits are each
     a function: `_barrier_placement` (an atom held above a barrier),
     `_relation_hosts` and `_post_aggregation_hosts` (each returns the
     candidates left, or the placement it settled),
     `_region_domain_placement` and `_disconnected_gate` (which raises
     `DisconnectedConceptsException` where no host connects the atom).

125. **A merge's resolve in owned steps (landed).** `MergeNode._resolve` was
     358 lines; it is 225:
     - `_merged_sources`: parents by source identifier, the planned groups
       each holds, and which are lookups, rows or gates (`_SourceKeys`);
     - `_dropped_merge`: both short-circuits that return a parent answering
       the merge;
     - `_pregrain_components`, `_rollups`;
     - `_settle_join_types`: every cap and narrowing of the join types, in
       their order;
     - `_coalesce_key_classes`: one source set per OUTER key class.

126. **Twins, and two terms construction rules out (landed).**
     - `discovery_validation._is_scalar_only` and `_is_independent_scope`
       were one test with a different per-output predicate; both are
       `_self_contained(node, condition, holds)`.
     - `execute._null_extended_sides` (a `SourceJoin`, by identifier) and
       `_null_extended_names` (a CTE `Join`, by name) read which sides a
       join type pads the same way; both are `_padded_sides`.
     - `join_resolution`'s `scoped_keys` unioned `scoped_partial_derived`
       into the scoped-join group members (the set-term census found the
       term idle 219,656 times). Construction says why: it is a subset of
       `scoped_merge_sources`, every one of which is a key of the canonical
       map, and every key of that map is a member of its group
       (`DomainGraph.join_key_groups`). The term is deleted.
     - `condition_placement._choose_groups`' third fallback (the candidates
       on the main lineage) needs `_upstream_most` to return nothing for
       some candidates, which only a cycle could do. The graph is acyclic
       (the same placement topologically sorts it, as `group_graph` sorts
       the whole group graph). It is
       `main_upstream or upstream_most or candidates`.

     **Measured, not landed.**
     - `predicate_pushdown.pushdown_remove_drops` has no caller by name but
       is registered (`register_remover`); it stays.
     - `query_processor.get_datasource_cte`'s second (base datasource) loop
       never rescued over the suite, but the failure without it is a
       `ValueError` naming no cause; kept as seam 118 keeps fallbacks.
     - The set-term census (`set_term_census_plugin.py`, 1,537 sites, 111
       idle terms on `3cc1f78`) left `merge_node`'s
       `full_relation_keys() | coalescing_relation_members()`,
       `condition_placement`'s producers, and terms in `grain_utility`,
       `group_graph`, `network_build` and `source_planning`. None is a
       subset by construction that this pass could show: each is idle on the
       suite's shapes only.

     **Status.** Every design seam but seam 1 is landed or closed. Seam 1's
     remaining rules (`fed_gate`, `_lookup_spans`, `_slice_scope`,
     `_absent_witness_spans`, `_pads_keys`, and seam 97's two plan-size
     terms) are a redesign, not a cleanup; handoff 2.7 stays optional with
     0 firings. The planner's longest functions after this pass:
     `build_concept_graph` (508), `resolve_rowset` (353), `_add_concept`
     (283), `gen_select_merge_node` (273) and `_concept_sets` (264).

     **Gate** (seams 122 to 126 together, against `3cc1f78`).
     - **Suite** (`-n 3`): 62,102 passed, as on `main`. The 17 failures are
       `main`'s own (credential-bound BigQuery, Snowflake and GCS), test for
       test. SQL capture against `main`: no plan changes its CTE or join
       count. Of the 203 moved keys, 199 are the README's known noise
       (dashboards, `test_input_narrowing`, the CLI and ingest tests), plus
       column order in `test_validation_laws` and
       `test_fixed_value_lifecycle_laws`.
     - **Lead, not this pass's.** `test_derived_key_domain`'s
       `test_statement_wide_gate_beside_a_region[*-query3-*]` plans one of
       two ways depending on what ran before it in the process. Run alone,
       `main` keeps the `< 2` gate at FINAL beside a LEFT join of its
       aggregate. After the rest of its file it pushes the gate below the
       per-customer GROUP BY. Every commit here and `main` give the same
       answer for the same order (bisected: run alone, every commit keeps
       the gate at FINAL; after the whole file, every commit pushes it).
       The two plans are the same size and both pass. A plan that depends on
       earlier statements means some planner cache is keyed too loosely.
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `3cc1f78`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000,
       both models. 0 broken, 0 still bad, 0 statements with different SQL.
     - **Fuzzer:** 540/540.
     - `mypy trilogy`, `black` and `ruff check trilogy` are clean.

127. **Seam 126's lead closed by #1302 (measured).** The plan that
     depended on what ran before was not a cache. The test module shares one
     executor, and `select customer_id as c2, ...` left `c2` in
     `customer_id`'s value class. The class was named by its alphabetically
     first member, so the keyspace spelled the customer `local.c2` in a
     region's present keys while its spans kept `local.customer_id`, and a
     reader comparing the two pushed the gate below the GROUP BY. #1302 fixed
     it at the root: a class is named by the member that is its own canonical
     concept, and the readers that compare spans with entities translate
     through `Keyspace.canonical`. This pass had found the same fault and
     spelled the keyspace by bound names instead; that change is withdrawn
     in favour of #1302's, which also fixed the FD closure's grainless alias.

128. **The concept graph's build in owned steps (landed).**
     - `build_concept_graph` was 508 lines; it is 81. Its walk is built once
       (`_graph_walk`), and each pass is a function of it:
       - `_walk_conditions` (the WHERE, under each arm's scope);
       - `_walk_collapsed_relation_origins` (a collapsed relation member's
         computed origin);
       - `_walk_existence_sources`;
       - `_sink_ids`;
       - `_atom_uses` (an `_AtomUses`: row and existence arguments, the
         existence pairs, a gate's grains and peers);
       - `_mark_existence_only`, `_add_constraint_edges`,
         `_add_existence_edges`;
       - `_backfill_condition_edges` (with `_backfill_sources` and
         `_unkeyed_constants`);
       - `_stamp_datasource_bindings`.
     - `_add_concept` was 292 lines; it is 92:
       - `_node_grains` returns a `_NodeGrains` (out grain, an aggregate's
         input grain and the axis it pairs on, re-aggregation);
       - `_concept_attrs` and `_grouping_mode` build the node's attributes;
       - `_lineage_upstreams` and `_extend_axis_upstreams` decide what it
         reads;
       - `_resolved_origin` substitutes a pseudonym's origin.

129. **A rowset's resolve in owned steps (landed).** `resolve_rowset` was
     353 lines; it is 108. Each obligation on the boundary is a function:
     - which handles it carries: `_target_handles`, `_handed_spans`,
       `_produced`;
     - what it adds: `_add_handles`, `_add_align_arms`,
       `_add_multiselect_contents`, `_add_presence_probes`;
     - its relation members: `_add_relation_members`, with
       `_relation_member` and `_member_arg_inputs`;
     - what it is: `_scoped_partial`, `_nullable_handles`,
       `_boundary_grain`;
     - the filter it injects: `_apply_conditions`.

130. **Source search's merge node in owned steps (landed).**
     `gen_select_merge_node` was 273 lines; it is 55:
     - `_split_request`, with the bare-coalescing-axis decline in
       `_is_bare_coalescing_axis`;
     - `_abstract_only_node` and `_constant_only_node`;
     - `_normal_scans` and `_root_searches`;
     - `_lone_scan_leaves_absence`;
     - `_merge_grouping` and `_merge_over_parents`;
     - `_candidate_validates`.

131. **The group graph's sets in owned steps (landed).**
     - `_concept_sets` was 265 lines; it is 85:
       - `_stated_facts` (the four grain corrections, in order);
       - `_region_domains` (a `_RegionDomains`);
       - `_forward_capability` (a `_CapabilityPass`, with
         `_group_capability`, `_root_capability`, `_grain_mates` and
         `_preserved_capability`);
       - `_final_gate_grains` and `_existence_demand`.
     - `_group_inputs` was 232 lines; it is 9: `_group_outputs` (FINAL's
       reads through `_final_outputs` and its four sibling rules, another
       consumer's through `_consumer_outputs`) and `_group_reads`.

132. **A merge's joins in owned steps (landed).** `get_node_joins` was 256
     lines; it is 76. Its inner `canon_node` closure is `_canon_node`. Each
     side's spelling and facts are a `_MergeSides`. The padding matrix,
     full-join keys and complete-EQUAL marks are `_with_span_padding`,
     `_full_join_nodes` and `_with_complete_equal`, the facts `_join_facts`,
     and each join with its agreement `_source_joins`.

133. **FINAL's join plan, the source network and the exposing-contributor
     rule in owned steps (landed).**
     - `plan_final_join` was 235 lines; it is 58. Its `held_by` closure is
       `_held_by` over a `_FinalSides`. Each step is a function: the pins,
       the identity's two passes, the carry demands, the sibling keys, the
       carries, the reach and the pairings.
     - `_network_source` was 211 lines; it is 64. The memoized verdict is
       `_verdict_key` and `_cached_decision`, the search `_searched_network`,
       the one-scan hand-off `_defers_to_direct`, the bridge
       `_bridge_concepts` and `_bridge_answers`, and its `_keep` closure is
       `_keeps_node`.
     - `condition_placement._uncovered_exposing_output_contributor` was 211
       lines; it is 40. It reads a `_FilteredBranch` (`_filtered_branch`) and
       decides through `_collapsed_hosts_reapply` and
       `_uncovered_contributor_reapplies`.

     **Gate** (seams 128 to 133, rebased on `f843b03`).
     - **Corpus** (204 statements): 0 moved.
     - **Suite** (`-n 4`): 62,279 passed on both sides. The 17 failures are
       the same credential-bound BigQuery, Snowflake and GCS tests.
     - **SQL capture against `f843b03`:** 228 moved keys, all the README's
       noise. That is 150 dashboard keys (statements per worker), plus the
       grain-check column order, `test_input_narrowing`, ingest, CLI,
       unbuilt sources, `test_mocking`, `test_gcat` and the GCS hash.
       - `test_fixed_value_lifecycle_laws`, `test_script_source` (UNION
         order of static-arg partitions) and `test_validate_fix` (16 vs 17
         statements) also moved. Run alone, each moves a different
         parameter or matches `f843b03`.
       - The derived-key-domain and invariance moves of the first gate are
         gone: #1302 plans them on `main`.
     - **Oracle A/B** against `f843b03`: the same 6 families, seeds 0 to
       3,000, both models. 0 broken, 0 still bad, 0 SQL changed.
     - **Fuzzer:** 540/540.

134. **The strategy builder's group build, parent reads and entry in owned
     steps (landed).** All three are in `strategy_builder.py`.
     - `_build_group` was 248 lines; it is 69. A `_GroupInputs`
       (`_group_inputs`) is what the build settles before the merge: attrs,
       atoms, the injected and preexisting WHERE, `needed`, the parent builds
       and the carry demands. `_shaped_parents` is the parents as the
       generator reads them (the WHERE peel, finished partials, aggregate
       inputs, window rows at grain, first-row reads).
       `_generated_group_node` is the ROOT request or `build_node` call and
       its stamps. `_trace_group_build` and `_finished_group_node` (region
       rows, passthrough elision, existence) close it.
     - `_parent_nodes_for` was 209 lines; it is 57. `_parent_candidates`
       gives the built row parents. A `_ParentReads` holds what a consumer's
       parents are read for, and `_slices_roots` decides whether it reads its
       ROOTs as slices. Its `provides` and `parent_for_consumer` closures are
       `_provides` and `_parent_for_consumer`. A slice is `_slice_addresses`,
       `_carries_wrong_side`, `_slice_request` and `_build_slice`, and
       `_covered_by_descendant` drops a parent another candidate covers.
     - `build_strategy_node` was 203 lines; it is 69: `_build_plan_folds`,
       `_elect_build_cover`, `_build_groups`, `_final_node` and
       `_published_final`. The two identical `FinalStep` trace blocks are
       one `_record_final`.

135. **A merge's resolve, the ROOT dimension peel and the materialized roots
     in owned steps (landed).**
     - `MergeNode._resolve` was 225 lines; it is 8: sides, joined rows,
       source maps, final grain, datasource. `_merge_sides` (a
       `_MergeSides`, or the parent that already answers the merge),
       `_joined_rows` (a `_JoinedRows`, through `_settled_joins`),
       `_source_maps` (a `_SourceMaps`), `_final_grain` and
       `_merged_datasource`.
     - `root_partition._split_root_dimension_clusters` was 208 lines; it is
       77. A `_PeelFacts` holds what every ROW_STREAM bucket's peel reads.
       The steps are `_entity_candidates`, `_composite_dim_grains`,
       `_peel_key` (each member's gate chain), `_peel_assignment` and
       `_move_clusters`.
     - `concept_strategies_v4.materialized_root_addresses` was 205 lines; it
       is 87, 30 of them its docstring. A `_RootDemand` is the request.
       `_candidate_root` decides one candidate (a root as-is, or the finer
       tables it rolls up from), and `_candidate_roots` loops over them. The
       rest are `_condition_row_args`, `_pseudonym_origin_args`,
       `_existence_args`, `_derived_key_roots` and `_with_rollups`.

136. **The keyspace's build, the FINAL cover's election and the cosource
     components in owned steps (landed).**
     - `keyspace.build_keyspace` was 200 lines; it is 65. Its steps are
       `_keyspace_facts`, `_declared`, `_keys_by_address`, `_unread_spans`
       and `_axis_arms`. Every region is read against one `_RegionReads`
       (`_region_reads`). The regions are `_base_region` and
       `_extension_region`, with `_region_peers`, `_region_emptied_by`,
       `_region_own_reach` and `_region_filtered` for its fields.
     - `final_cover.elect_cover` was 194 lines; it is 40. Each concept's
       election reads one `_CoverReads` (`_cover_reads`, with `_row_graph`,
       `_absent_args` and `_final_gated`). The five rank closures are
       module-level predicates. One concept's election is
       `_cover_candidates`, `_cover_ranks` and `_cover_winner`.
     - `group_rules._cosource_component_groups` was 183 lines; it is 58:
       `_root_reach`, `_model_graph`, `_aggregate_reach`,
       `_link_shared_bindings`, `_link_where_scans`, `_output_components` and
       `_row_streams`.

137. **ROOT's generator, source search's graph pass and a CTE's build in
     owned steps (landed).**
     - `root.gen_root` was 194 lines; it is 69. A `_RootScan` holds what
       each source request of one build shares, and `_scan` is the one
       `plan_source` call (it was three copies). The "conditioned request
       planned to nothing" branch is `_conditioned_fallback`: a
       `_FallbackScan` from `_gated_scan` or `_deferred_scan`. An existence
       gate's host is `_existence_host`.
     - `select_merge_node._source_concepts_via_graph` was 185 lines; it is
       73. The steps are `_search_attempts`, `_pruned_subgraphs`,
       `_scan_candidates`, `_covering_scan`, `_routed_candidates` (per scan
       or above the merge), `_progressive_candidates` and `_built_scans`. A
       `defer_conditions_to_merge = False` that nothing read is gone.
     - `query_processor._datasource_to_cte` was 185 lines; it is 75. The
       UNION source is `_union_to_cte`. The sources are a `_CteSources` from
       `_merged_sources` or `_single_sources`. The rest is `_cte_joins`,
       `_passthrough_columns`, `_cte_class` and `_validate_mapped_outputs`.

     **Status.** Every design seam but seam 1 is landed or closed. Seam 1's
     remaining rules (`fed_gate`, `_lookup_spans`, `_slice_scope`,
     `_absent_witness_spans`, `_pads_keys`, and seam 97's two plan-size
     terms) are a redesign; handoff 2.7 stays optional. No planner function
     is over 180 lines any more. The longest left are `build_group_graph`
     (174), `plan_condition_placements` (172), `create_datasource_node`
     (166), `_partition_by_signature_and_grain` (163), `GroupNode._resolve`
     (162) and `query_processor._plan_query_node` (160).

     **Gate** (seams 134 to 137, on `1754274`).
     - **Corpus** (204 statements): 0 moved.
     - **Suite** (`-n 4`): 62,278 passed on both sides. The 17 failures are
       the same credential-bound BigQuery, Snowflake and GCS tests.
     - **SQL capture against `1754274`:** 22 moved keys, all the README's
       noise: dashboard statements per worker, `test_input_narrowing`, the
       ingest CLI, unbuilt sources (statement order), `test_validate_fix`,
       the GCS hash and the BigQuery temp table's hashed name.
     - **Oracle A/B** against `1754274`: the same 6 families, seeds 0 to
       3,000, both models. 0 broken, 0 still bad, 0 SQL changed.
     - **Fuzzer:** 540/540.

138. **The group graph's build, the signature partition and the root
     partition in owned steps (landed).**
     - `group_graph.build_group_graph` was 174 lines; it is 44. A
       `_GroupGraphInputs` is the statement each step reads, and a
       `_BuiltGroups` the graph, edges, attrs and buckets the later steps
       rewrite in place. The steps are `_mark_condition_args` (the WHERE's
       row args and gate keys), `_assigned_buckets`, `_materialized_groups`,
       `_elect_and_apply_reads`, `_placed_conditions` and
       `_settle_contracts`.
     - `group_rules._partition_by_signature_and_grain` was 163 lines; it is
       51. A `_SignatureRules` holds the rule's switches and graph, and a
       `_SignatureRows` (`_signature_rows`) one label's nodes with their
       signatures, grains and pins. A pair's merge is `_pair_merges` (with
       `_one_scan_siblings`), the pair loop `_merged_pairs`, and a
       component's bucket `_signature_bucket`.
     - `group_rules.partition_roots` was 135 lines; it is 66, 28 of them its
       docstring. A `_RootReads` is what each bucket rule reads, and a
       `_RootSplit` (`_split_root_items`) one label's roots by bucket kind.
       The keyed and coarse buckets are `_keyed_root_buckets` and
       `_coarse_root_buckets`. They are still appended keyed, global input,
       coarse, single row, existence.

139. **Condition placement in owned steps (landed).** All three are in
     `condition_placement.py`, and every step reads the `_PlacementScope`
     seam 124 introduced.
     - `plan_condition_placements` was 172 lines; it is 37. The scope is
       `_placement_scope`, over `_statement_relations`,
       `_scoped_join_members`, `_groups_at_depths`, `_main_lineage`,
       `_group_contents`, `_first_attrs_by_address`, `_group_keys`,
       `_existence_set_producers` and `_rowset_final_groups`. One clause is
       `_clause_placements`.
     - `_place_atom` was 157 lines; it is 32. The steps are
       `_joined_rows_placement`, `_atom_candidates`,
       `_within_producer_closures`, `_cross_grain_hosts`, `_unbarred_hosts`,
       `_row_stream_hosts`, `_elected_hosts` and `_upstream_most_placements`.
     - `_relation_hosts` was 126 lines; it is 41: `_active_relation_hosts`,
       `_relation_barriers` and `_post_merge_axis_placement`. Its two
       rowset-bucket tests read `buckets_derivation`.

140. **A group's resolve, a datasource scan and source search's subgraphs in
     owned steps (landed).**
     - `GroupNode._resolve` was 162 lines; it is 40: `_source_type`,
       `_group_source_map`, `_group_nullables` (with `_computed_nullables`),
       `_inherited_partials` and `_inherited_rollups`.
     - `datasource_nodes.create_datasource_node` was 166 lines; it is 68. A
       `_ScanRequest` is one scan's request. The steps are
       `_grouped_rollups`, `_scan_rollups`, `_scan_outputs`,
       `_partial_is_full`, `_proven_non_null`, `_scan_inputs` and
       `_satisfies_conditions`.
     - `source_scoring.resolve_subgraphs` was 155 lines; it is 17. A
       `_SubgraphCoverage` (`_subgraph_coverage`) is each datasource's
       subgraph, coverage and scoring facts, over `_datasource_subgraphs`
       and `_sole_providers`. A subgraph is dropped by `_subgraph_dropped`
       (with `_sole_bridge` and `_bridge_edges`, a closure before) and the
       nodes no kept subgraph needs by `_prune_irrelevant_nodes`.

141. **The strategy builder's sole contributor, pre-merge parents, grain wrap
     and group demand in owned steps (landed).** All four are in
     `strategy_builder.py`.
     - `_assemble_sole_contributor` was 156 lines; it is 67. Whether the
       WHERE is already applied is `_sole_conditions_applied`; whether a
       gate or a feeder pairs is `_gate_pairs_sole` and `_feeders_pair_sole`;
       the two builds are `_feeder_joined_sole` and `_deduped_sole`.
     - `_pre_merge_parents` was 147 lines; it is 74. A `_PreMerge` is what a
       consumer's parents merge against. The steps are
       `_pruned_merge_parents`, `_pre_merge_plan`, `_keyed_parents`,
       `_bridged_parents`, `_planned_merge_join` and `_pre_merge_node`.
     - `_wrap_for_grain` was 143 lines; it is 69: `_orthogonal_dedup`,
       `_bucket_grain` (with `_determined_by_axis`) and `_grain_wrap`.
     - `_group_needed` was 126 lines; it is 25: `_outputs_needed`,
       `_primary_args_needed`, `_contract_keys_needed`,
       `_shown_filter_needed` and `_parent_axes_needed`.
     - The last four closures in the file are gone. A completion mate's
       exposure is `_exposed_outputs` (a `complete_only` flag where an
       identity test on the closure chose the branch), and a rename host's
       columns `_available_to_host`.

142. **The query node's plan, a query's processing, pending obligations and
     the source network in owned steps (landed).**
     - `query_processor._plan_query_node` was 160 lines; it is 51:
       `_check_connectivity`, `_raise_unresolved`, `_having_conditions`,
       `_having_wrap`, `_finish_query_node` and `_raise_if_partial_outputs`.
       `_statement_line` is the statement's line, written out twice before.
     - `query_processor._process_query` was 143 lines; it is 56:
       `_deduped_ctes`, `_statement_domain_graph`, `_labeled_outputs` (a
       `_LabeledOutputs`), `_optimized_ctes`, and the two diagnostics
       `_derived_value_scopes` and `_plan_warnings`, still computed in the
       same order. The file's last closures are gone: a join's CTE lookup is
       `_datasource_cte`, and a chart role is read off its map.
     - `network_obligations.compute_pending_obligations` was 153 lines; it
       is 36, one step per obligation kind in the order they are minted:
       `_cover_obligations`, `_axis_obligations`, `_paired_obligations`
       (with `_paired_satisfiers`), `_labelable_obligations`,
       `_colocated_obligation` and `_connected_obligation`.
     - `network_build.build_source_network` was 133 lines; it is 44. A
       `_NetworkInputs` (`_network_inputs`) is what every candidate is
       labeled against. The steps are `_emitted_by_node`, `_with_owes`,
       `_scan_candidates`, `_network_candidates` and
       `_unbind_axis_scalars`.

143. **The optimizer's longest rules in owned steps (landed).** The first
     seam outside `trilogy/core/processing`. A step that logs or reads the
     domain graph is a method on its rule, so a log line keeps its rule's
     name; every mutation of a CTE is made in the same order.
     - `CollapseSingleParent.optimize` was 238 lines; it is 50:
       `_child_merge_mode`, `_single_parent`, `_filtered_projection_mode`,
       `_parent_admits`, `_consumer_reads_parent`, `_shared_parent_mode`,
       `_derivations_admit`, `_strands_pseudonym_rename` and
       `_aggregate_fold_nests`.
     - `PredicatePushdown._check_parent` was 221 lines; it is 40. A
       `_CandidateReads` is the candidate's row, existence and input
       addresses. The steps are `_parent_admits`, `_parent_filterable`,
       `_push_into_parent` and `_apply_push`. A promotion is a `_Promotion`
       (a 5-tuple before), from `_existence_promotions`.
     - `PredicatePushdown._push_into_union_branches` was 140 lines; it is
       63: `_union_reachable`, `_union_consumers_carry`,
       `_actionable_branches` (with `_branch_already_holds` and
       `_branch_accepts`) and `_materialize_root_reads`.
     - `JoinHoist._join_hoist_plan` was 136 lines; it is 43. A `_HoistTarget`
       (`_hoist_target`) is what every join's plan reads; one join's plan is
       `_join_plan_step`, over `_child_joins` and `_join_shape_hoistable`.
     - `JoinHoist._hoist_join` was 181 lines; it is 21. A `_Dim` is the
       hoisted dimension. The steps are `_left_base`, `_attach_dim`,
       `_strip_dim_filters`, `_redirect_join_keys` and `_drop_unused_dim`.
       Its two copies of the source filter are `_without_dim`, without the
       `hasattr`: `_datasource_matches` is false for anything without an
       `identifier`.

     **Status.** Every design seam but seam 1 is landed or closed, and seam
     1 stays a redesign. No function under `trilogy/core/processing` is
     over 130 lines any more (the longest are `_region_domain`, 127, and
     `gen_filter`, `inject_condition_at_node` and `reduce_concept_pairs`,
     126), and none of the changed files has a closure left. What is long
     is outside the planner: `dialect/base.py`'s `render_expr` (389),
     `generate_queries` (270), `_render_concept_sql` (252) and `render_cte`
     (186), and two optimizer rules, `InlineDatasource.optimize` (142) and
     `MergeIrrelevantGroupBy.optimize` (134).

     **Gate** (seams 138 to 143, on `7152691`).
     - **Corpus** (208 statements): 0 moved.
     - **Suite** (`-n 4`): 62,278 passed on the branch and 62,279 on
       `7152691`. The 17 failures on each side are the same credential-bound
       BigQuery, Snowflake and GCS tests. The one pass that is a skip here
       is `test_a_rust_binary_is_a_datasource`, which skips until another
       test has built the Rust example; run alone it passes on both, with
       the same SQL.
     - **SQL capture against `7152691`:** 77 moved keys, all the README's
       noise. That is 49 dashboard keys (statements per worker), plus
       `test_input_narrowing`, unbuilt sources, `test_gcat`, the CLI ingest,
       `test_mocking`, the GCS hash and the BigQuery temp table's hashed
       name. `test_script_source` moved its UNION arm order; three runs of
       the branch alone gave two orders.
     - **Oracle A/B** against `7152691`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models. 0 broken, 0 still bad, 0 SQL changed; scans, joins and CTEs
       are identical.
     - **Fuzzer:** 540/540.

144. **Expression and concept rendering in owned steps (landed).** The first
     seam in `dialect/base.py`. Every step that renders through the dialect
     is a method; no dialect subclass overrides or calls any of them, and no
     public signature changed.
     - `render_expr` was 389 lines; it is 89, about 45 of them its parameter
       union. The steps are `_render_membership` (with
       `_render_concept_membership` and `_render_parameter_membership`),
       `_render_zero_tested_comparison`, `_render_predicate`,
       `_render_case_part`, `_render_window`, `_render_function`,
       `_render_concept_reference`, `_render_parameter_reference`,
       `_render_datatype` (over a new `_DATATYPE_ITEMS`) and
       `_render_literal`, which raises the old `TypeError` for anything else.
     - `_render_concept_sql` was 252 lines; it is 37: `_planned_rollup` and
       `_render_planned_rollup`, `_render_from_lineage`,
       `_render_multiselect_column`, `_render_aggregate_column`,
       `_render_union_arm` and `_render_sourced_concept`.
     - `render_composite_membership` was 113 lines; it is 46:
       `_composite_set_concepts`, `_resolve_composite_operand`,
       `_composite_from_clause` and `_composite_exists_prefix`.
     - Three twins are one step each. The window branch of `render_expr` and
       the window lineage of `_render_concept_sql` differed only in how OVER
       renders, so both call `_render_window` with it rendered (it now
       renders before ORDER BY; the only effects of that order are `used_map`
       set adds and debug lines). The function branch and
       `_render_concept_sql`'s last branch are `_render_function`, and an
       inline parenthesis loop is the existing `_unwrap_parenthetical`. The
       final `assert rval is not None` is gone: every step returns `str`.

145. **A CTE's render and a statement's generation in owned steps
     (landed).** Both in `dialect/base.py`.
     - `render_cte` was 186 lines; it is 51. A union is
       `_render_union_cte` (its arm alignment `_align_union_arms`). The steps
       are `_cte_select_columns`, `_cte_render_columns` (with the constant
       placeholder), `_cte_source` (an unnest FROM is `_unnest_source`),
       `_cte_where` (with the semi-join filters), `_cte_having` and
       `_drops_empty_groups`. The source, WHERE, QUALIFY, HAVING and GROUP BY
       still render in that order.
     - `generate_queries` was 270 lines; it is 31. Every hook call is
       `_announce_statement` (a chart's selects are `_chart_selects`), still
       made before its statement is planned and in the same order. One
       statement is `_generate_statement`; the four copies of a
       `process_query` call with the dialect's switches are
       `_planned_query`; a statement with nothing to plan is
       `_unplanned_output`; a SHOW is `_show_output`, its columns
       `_show_columns` and a static row `_show_values`.
       `RowsetDerivationStatement` was both a hooks branch and a dead member
       of the skipped tuple; it is the latter only, with its hook in
       `_announce_statement`.

146. **The optimizer's next rules in owned steps (landed).** Seam 143's
     convention: a step that logs or reads the rule's state is a method on
     it, and every CTE mutation is made in the same order.
     - `InlineDatasource.optimize` was 142 lines; it is 36. Why a parent's
       own shape keeps it out is `_shape_blocker`, in the old order; the
       rule's methods are `_inlineable`, `_register` (every candidate before
       any inline) and `_inline`; a fold's mutations are `_apply_fold_plan`.
     - `MergeIrrelevantGroupBy.optimize` was 134 lines; it is 22:
       `_groups_alone`, `_grouped_parent` (it still sets `parent_ctes` where
       it did), `_link_blocked`, `_child_columns_fold`,
       `_parent_has_aggregate`, `_columns_blocked`, `_keeps_parent_grain` and
       `_fuse_into_parent`.
     - `UnionDimPushdown._consumer_dim_map` was 108 lines; it is 28. A
       `_JoinedDim` is the dimension a consumer join reads, in both forms.
       The steps are `_dim_datasource`, `_pushable_dim`, `_consumer_uses`,
       `_strip_safe`, `_pushed_dim_concepts` and `_dim_descriptor`.
     - `PredicatePushdown.optimize` was 94 lines; it is 39:
       `_existence_feeders`, `_has_existence`, `_push_candidate` and
       `_route_to_parent`. A duplicated `optimized = False` is gone.

147. **The planner's 120-line tier in owned steps, part one (landed).**
     - `region_domains._region_domain` was 127 lines; it is 50. A
       `_RegionScope` (`_region_scope`) is one region of one label, its split
       buckets and what it carries, and builds its `RegionDomain`. The steps
       are `_shared_rows_domain`, `_domain_members`, `_undelivered_filters`
       and `_null_members`.
     - `filter.gen_filter` was 126 lines; it is 73, 33 of them its
       docstring: `_pass_through`, a `_Collapse` (`_collapse`, over
       `_scalar_collapse` and `_entity_collapse`, with `_entity_grain` and
       `_reads_finer`) and `_set_grain`.
     - `condition_injection.inject_condition_at_node` was 126 lines; it is
       38. An `_Injection` is what one injection writes onto the node it
       wraps. The steps are `_merge_join_type`, `_condition_merge`,
       `_with_row_parents` and `_condition_over`.
     - `join_resolution.reduce_concept_pairs` was 126 lines; it is 16. A
       `_PairReduction` holds the facts a reduction reads; the passes are
       `_fd_pruned`, `_distinct_pairs` and `_grain_restricted`.
     - `join_resolution._raise_if_keyless_row_bearing_join` was 123 lines;
       it is 40. Its three closures and three caches are `_JoinAxes`, a
       memoized view over `_key_closure`; the offenders are
       `_keyless_offenders`.

148. **The planner's 120-line tier in owned steps, part two (landed).**
     - `source_planning._local_concept_nodes_for_datasource` was 123 lines;
       it is 32. A `_BridgeScan` is one scan and what the bridge asks of it.
       The steps are `_passes_merge_origin`, `_renders_derived_key`,
       `_renders_materialized_canonical` and `_scan_attaches`.
     - `discovery_utility.check_if_group_required` was 123 lines; it is 22.
       A `_GroupCheck` is the two grains one check compares, with its log
       line. The tests are `_decided_by_grain`, `_decided_by_coverage` (over
       `_target_coverage`), `_decided_by_unique_properties` and
       `_decided_by_source_grain`, in the old order.
     - `MergeNode._join_proofs` was 120 lines; it is 59: `_OwnProofs`
       (`_own_proofs`), `_BranchProofs` (`_branch_proofs`) and
       `_request_filtered`.
     - `grain_utility.downgrade_join_for_proofs` was 120 lines; it is 64. A
       `_ProofHarvest` is what the merge proves of the rows its FULL keeps,
       and an `_OuterSide` (`_outer_side`) one side of the FULL. The left and
       right forced tests were five clauses each, spelled twice; they are
       one `_side_present`, called both ways.
     - `group_graph._regraft_candidate` was 119 lines; it is 61, 33 of them
       its docstring: a `_Regraft` (`_regraft`), `_sibling_kind`,
       `_drops_paired_keys`, `_partial_spine` and `_regraft_score`.

149. **The strategy builder's 100-line tier and the search entry in owned
     steps (landed).** Side effects (node mutation, `origin` growth, the key
     lookup's widening, history and logging) run in their old order.
     - `_merge_parents` was 120 lines; it is 61. A `_ParentMerge` is what
       merging one group's parents reads. The steps are `_feeds_filter_scan`,
       `_contracted_parents` and `_merge_applied_atoms`. Its 17-argument
       `_pre_merge_parents` call and `_region_aggregate_parents`' copy of it
       are one `_pre_merge_group_parents`; `_region_aggregate_parents` falls
       from 13 arguments to 6 and from 85 lines to 59.
     - `_final_merge` was 111 lines; it is 51: `_final_merge_sides`,
       `_final_merge_hidden`, `_final_merge_grain_of` and
       `_final_merge_dedup`.
     - `_fold_covered_contributors` was 108 lines; it is 69, 42 of them its
       docstring: a `_FoldSides` (with `renders_in_full`) and
       `_fold_stand_in`.
     - `_resourced_root_contributor` was 107 lines; it is 51:
       `_filter_only_root_concepts`, `_fresh_root_resource` and
       `_wrap_root_for_merge`.
     - `_projection_for` was 105 lines; it is 61, mostly comments. Its two
       FD-at-grain comprehensions are `_fd_at_grain_addresses`; the bridge
       regroup is `_bridge_projection`.
     - `_project_planned_keys` was 105 lines; it is 28. A `_KeySources` is
       where a parent's planned keys come from. The steps are
       `_rendered_planned_keys`, `_planned_key_lookups`, `_lookup_merge` and
       `_with_planned_keys`.
     - `_apply_final_conditions` was 105 lines; it is 75, most of them its
       12-argument signature and the `inject_condition_at_node` call. A
       `_FinalArgs` (`_final_args`) is a FINAL contributor's filter-only
       arguments. The steps are `_unhide_condition_reads`,
       `_final_existence_sources`, `_final_arg_join` and
       `_final_condition_gates`.
     - `_carry_join_keys` was 102 lines; it is 56: `_carries_join_key` and
       `_widen_with_carried_keys`.
     - `_promote_final_aliases_to_grouping_contributors` was 98 lines; it is
       23: `_promote_rename`, `_renames_only`, `_hosts_renames_of` and
       `_promote_rename_contributor`.
     - `concept_strategies_v4._build_from_graph_traced` was 118 lines; it is
       67, and `_search_concepts` was 104; it is 55. The steps are
       `_trace_request`, `_trace_front`, `_trace_strategy`,
       `_statement_scope`, `_graph_build_info`, `_own_construct_build`,
       `_summary_fallbacks` and `_trace_fallback`. The plan trace names a
       record's origin by walking the stack past `_trace*` frames, so the
       trace helpers take that prefix and the planning calls stay in
       `_build_from_graph_traced`; the one origin path that moves is the
       "arms stitched" record's, which gains `_own_construct_build`.

     **Status.** Every design seam but seam 1 is landed or closed, and seam
     1 stays a redesign. Across the audit's scope, functions over 100 lines
     fall from 41 to 13; the longest is `_assemble_final_node` (121), whose
     body is already the sequence of its steps. `dialect/base.py`'s longest
     is `render_expr` (89, half of it its parameter union) and the
     optimizer's `_push_having_into_group_parent` (86). The rest over 100
     are in the planner: `create_pruned_concept_graph` and `_nullable_join`
     (116), `_side_facts` (115), `_finer_filter_rollup_source` (110),
     `_propagate_raw_filters_to_d1_roots` (109) and `resolve_rowset` (108).

     **Gate** (seams 144 to 149, on `6f232dc`).
     - **Corpus** (208 statements): 0 moved, on each seam and merged.
     - **Suite** (`-n 4`): 62,316 passed on the branch and on `6f232dc`, test
       for test. The 17 failures on each side are the same credential-bound
       BigQuery, Snowflake and GCS tests.
     - **SQL capture against `6f232dc`:** 225 moved keys, all noise. The
       script-source tests embed the tree's absolute path (base and branch
       ran from two worktrees); tpc_ds `test_queries` and the dashboard keys
       compile the same distinct statements, a different number of times per
       worker; the rest are the README's list. The one new name,
       `test_fixed_value_lifecycle_laws`, orders a grain check's columns
       unstably: `6f232dc` run twice moves 21 of its keys against itself.
     - **Oracle A/B** against `6f232dc`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models. 0 broken, 0 still bad, 0 SQL changed; scans, joins and CTEs
       are identical.
     - **Fuzzer:** 540/540.

150. **FINAL assembly and the strategy builder's 90-line tier in owned
     steps (landed).** Every mutation (copies, `widen_projection`,
     `set_output_concepts`, `per_group.setdefault`, the passthrough and
     projection of FINAL contributors) and every log and hook call runs in
     its old order.
     - `_assemble_final_node` was 121 lines; it is 58. A `_FinalFacts`
       (`_final_facts`) is what every FINAL path reads: the plan's inputs,
       the WHERE deferred onto FINAL and the output contract, the
       filter-only args and their candidate producers, and `apply` (the
       `_apply_final_conditions` partial; `probe_args` is a property). The
       steps are `_uncovered_final` and `_merged_final`.
       `_assemble_sole_contributor` takes the facts and falls from 14
       arguments to 3; `_final_assembly` takes them too. `probe_args` is now
       evaluated where the sole contributor reads it, a pure function of the
       conditions.
     - `_fold_passthrough_parents` was 91 lines; it is 49, 26 of them its
       docstring: `_hosts_folds`, a `_FoldHost` (`_fold_host`) and
       `_folds_into` (over `_is_row_shape_barrier` and `_host_renders`). A
       host's `available` is still read once, before any widening.
     - `_add_partial_completion_contributors` was 90 lines; it is 58, 26 of
       them its docstring: `_covered_members`, `_completion_triggers`,
       `_scoped_mates`, `_mate_provider` and `_boundary_read_by_chosen`.
       `exposed` is still computed once per relation, before `chosen` grows.
     - `_project_basic_aggregate_inputs` was 89 lines; it is 47:
       `_projects_aggregate_inputs`, `_aggregate_parent_available`,
       `_named_basics_between` and `_widen_aggregate_inputs`.

151. **Join typing, side facts, key cover and the join walk in owned steps
     (landed).** All in `join_resolution.py`; the `_Carries` memo calls and
     the domain graph's reads run in their old order.
     - `_nullable_join` was 116 lines; it is 30: `_hosted_null_join` (both
       sides nullable, with a host), `_both_nullable_join` (over
       `_extent_null_join`, the different-members and grain-aligned FULL
       tests, and `_value_null_join`) and `_one_nullable_join`. Its inline
       comments are the steps' docstrings.
     - `_side_facts` was 115 lines; it is 50: a `_SideNodes` (`_side_nodes`:
       the partial, nullable and rollup-padded nodes), `_unfinished_rollups`,
       a `_SideKeys` (`_side_keys`: the visible-columns loop),
       `_hosts_domain` and `_held_spans`. `provenance(datasource)` is now
       taken before the partial nodes; it builds or returns a lazy cache and
       computes nothing until read.
     - `_covered_keys` was 104 lines; it is 44, 17 of them its docstring. A
       `_CoverScan` (`_cover_scan`) is the graph, carries, vetoed, declared
       and scoped keys; `_Covers` the five entry sets. The steps are
       `_cover_pair` (the read-through check and the branch), `_cover_twin`
       and `_cover_within` (rule b).
     - `_walk` was 89 lines; it is 28: `_paired_sides`, `_next_right` (over
       `_touching` and `_island_seeds`), `_walked_join` (`_join_onto` and the
       narrowings) and `_join_unpaired` (the keyless tail).

152. **Source planning's bridge, connectors and filter rollups in owned
     steps (landed).** All in `source_planning.py`. The bridge still appends
     a parent before recording its side; a connector still records
     `planned`, `connectors`, `sides` and `unsearched` in that order; the
     joined rollup still plans its scan before the lookups and gates, in
     key order.
     - `_finer_filter_rollup_source` was 110 lines; it is 31, 21 of them its
       docstring. A `_FinerRollup` (`_finer_rollup`) is the WHERE, the
       rollable aggregates and the target grain, and keeps the early exits
       in their order. The steps are `_finer_rollup_candidates`,
       `_finer_rollup_match` (over `_binds_rollup_targets` and
       `_rollup_reads_joined`) and `_preferred_finer_match`.
     - `_derived_connector_nodes` was 104 lines; it is 48. A
       `_ConnectorScope` is the covered addresses and forced aliases. The
       steps are `_skips_connector`, `_connector_mandatory` and
       `_searched_connector` (the in-progress add, the search and the
       discard).
     - `_datasource_nodes_for_bridge` was 93 lines; it is 26:
       `_bridge_datasource_node`, over `_bridge_concept_nodes`,
       `_bridge_scan_conditions` and `_bridge_scanned`.
     - `_plan_joined_filter_rollup` was 92 lines; it is 29. A
       `_SummaryRowArgs` (`_summary_row_args`) is the row args and the
       joined columns. The steps are `_summary_row_scan` and
       `_summary_row_joins`. The two rollup functions share no logic.

153. **A merge's joins and build, the pruned concept graph, a union's
     candidate and the enum cover in owned steps (landed).**
     - `select_merge_node.create_pruned_concept_graph` was 116 lines; it is
       59: `_add_rollup_edges`, `_relevant_concept_nodes`,
       `_drop_partial_edges` (the FULL_ONLY partial cut),
       `_relevant_datasets`, `_pseudonym_synonyms` and
       `_resolves_as_one_subgraph`. Edge removal and the one batched add of
       rollup edges keep their order.
     - `datasource_nodes.create_union_datasource_candidate` was 104 lines;
       it is 56: `_effective_union_children` (the arm drop and its logs) and
       `_union_arms`. Its `group_source_count` could only end at 1 with
       `force_group` and 0 without, so it is `int(force_group)`.
     - `MergeNode.generate_joins` was 102 lines; it is 46: `_inferred_joins`,
       over `_host_grain` and `_demanded_domains`, in the old order before
       the missing-plan `ValueError`. `get_node_joins` is still read through
       the module, where a test patches it.
     - `MergeNode.__init__` was 92 lines; it is 57. The self-join filter is
       `_drop_self_joins`, and `node_joins` is assigned once, filtered. The
       per-attribute comments are annotation-only declarations on the class
       (no values, so no class attributes).
     - `datasource_injection._enum_cover_units` was 89 lines; it is 35, 17
       of them its docstring: `_required_enum_values`,
       `_per_value_cover_units`, `_seed_states`, `_extend_states` and
       `_kept_state`. The tie-break and the first-reached signature order
       are unchanged.

154. **The group graph's lift and filter propagation, a rowset's resolve,
     node dispatch and the root partition in owned steps (landed).** Every
     `trace_buckets` call and the generator call in `build_node` stay where
     they were, so trace origins and the tests that patch
     `generators.build_node` are unchanged.
     - `group_graph._materialize_group_graph` was 88 lines; it is 23:
       `_lift_concept_edges` (with `_group_edge_source`),
       `_drop_implied_ordering_edges` and a module `_EDGE_KIND_PRIORITY`.
     - `group_graph._propagate_raw_filters_to_d1_roots` was 109 lines; it is
       61, 23 of them its docstring: `_d1_root_gids`,
       `_filtered_main_roots`, `_d1_cross_row_grains`, `_d1_scan_columns`
       and `_atom_reaches_d1_scan`. Atoms are still appended, and `touched`
       grows, in the main loop.
     - `rowset.resolve_rowset` was 108 lines; it is 65, 22 of them its
       docstring: `_condition_row_addresses`, `_fill_boundary` (the
       `_produced` call and the `_add_*` sequence), `_rowset_node` and
       `_condition_outputs`. `_produced` now runs after two pure
       comprehensions nothing in between reads the node for.
     - `dispatch.build_node` was 103 lines; it is 55. A `_NodeOptions` is
       what a generator may be passed; `_root_keywords`,
       `_rowset_keywords`, `_subselect_keywords`, `_filter_keywords` and
       `_preexisting_keywords`, looked up in `_KEYWORDS`, give each
       generator exactly its old keywords.
     - `root_partition.partition_root_demand` was 102 lines; it is 57. A
       `_RootDemand` is the scope facts and the buckets it grows. The steps
       are `_condition_calc_roots`, `_add_region_domains`,
       `_peel_entity_clusters`, `_add_condition_scans` and
       `_condition_feeders`.

155. **Nested selects, axis families, the rowset witness and the concept
     walk in owned steps (landed).**
     - `nested_select.build_nested_select` was 99 lines; it is 54:
       `_nested_scoped_joins`, `_scope_caches` and `_nested_build_env`.
     - `nested_select.plan_nested_select` was 98 lines; it is 54:
       `_search_body` (which restores `nested_exclusions` in its own
       `finally`), `_with_having` and `_with_body_limit`. The `owned_spans`
       swap stays in `plan_nested_select`, around the search and HAVING.
     - `network_coalescing.axis_families` was 99 lines; it is 62, 24 of them
       its docstring: `_condition_classes`, `_axis_family` (over
       `_member_carriers`) and `_carrier_grains`. The old `handle_arm` was
       reset only on the path that leaves the family empty, which is
       skipped, so `_axis_family` ORs it over members.
     - `keyspace.rowset_witness` was 92 lines; it is 46: `_key_handles`,
       `_span_spellings` and `_rowset_regions`, in that order.
     - `concept_graph._add_concept` was 92 lines; it is 65: `_add_alternatives`
       (a hub's alternative parents) and `_upstream_origin`. A hub level
       recurses through one more frame.

     **Status.** No function in the audit's scope is over 100 lines (13
     before seams 150 to 155, 41 before seam 144), and none of the 23 split
     here is over 65. The longest is `dialect/base.py`'s `render_expr` (89,
     about half its parameter union); the next tier is 80 to 87 lines, 23
     functions across the planner and the optimizer. Plan-trace origins gain
     the new step frames where a record is made inside one; no test reads
     origin paths. Seam 1 stays a redesign.

     **Gate** (seams 150 to 155, on `a90aa82`).
     - **Corpus** (208 statements): 0 moved, on each seam and merged.
     - **Suite** (`-n 4`): 62,369 passed on the branch and on `a90aa82`, with
       the same 17 credential-bound BigQuery, Snowflake and GCS failures on
       each side.
     - **SQL capture against `a90aa82`:** 196 moved keys, none larger, no
       outcome changed, all noise: the dashboard and `test_grain_check_exact`
       keys and the rest of the README's list; a random port
       (`test_unbuilt_sources`) and a hashed temp-table name; the
       script-source tests' tree path; and the arm order of a narrowed
       input's `UNION ALL` (`test_input_narrowing`, `test_script_source`),
       which moves 17 keys between two runs of `a90aa82`.
     - **Oracle A/B** against `a90aa82`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models. 0 broken, 0 still bad, 0 SQL changed; scans, joins and CTEs
       are identical.
     - **Fuzzer:** 540/540.

156. **Stage 3 and 4 in owned modules (landed).** `strategy_builder.py`
     was 11,122 lines, five times the next planner module. Its call graph
     under `build_strategy_node` is a DAG; the only cycles are two local
     recursions, each kept within one module. Each stage's dominated
     subtree is now its own module:
     - **The stages:** `plan_folds` (the inline fold), `build_cover` (the
       FINAL election), `group_build` (stage 3), `group_parents` and
       `group_merge` (a group's inputs and its parent merge),
       `final_assembly` (stage 4) and `final_merge` (FINAL over several
       contributors).
     - **The records and reads several stages share,** each below every
       module that reads it: `final_parts`, `group_parts`, `group_demand`,
       `planned_keys` (a side's planned keys and region reads),
       `grain_contract`, `existence_wiring`, `parent_folds` and
       `strategy_common`.
     - **`strategy_builder` keeps only `build_strategy_node`** (134
       lines with its docstring). The largest module is `final_merge`
       (1,614).
     - **No module imports one above it.** Siblings in the dominator tree
       never call into each other's subtrees: a call into one would make
       that subtree's root dominate the caller. So the only edges to place
       were the shared reads, and every one points down.
     - **What moved, and how it was checked.** Each definition moved
       byte-for-byte: the 416 top-level definitions are AST-identical
       before and after. No name was renamed and none is re-exported.
       Importers and patches name the module that defines or calls each
       name:
       - a test patching `_merge_plan` patches `group_merge`;
       - `plan_final_join` is patched in each of its three callers
         (`final_assembly`, `final_parts`, `group_merge`).
       `join_census` wraps a name in every stage module that holds it.

157. **A merge's joins in owned modules (landed).** `join_resolution.py`
     was 5,587 lines. Its subsystems are each a subtree under
     `get_node_joins`:
     - `join_sides`: a side's facts, the stated walk order and the
       keyless guard;
     - `join_key_cover`: the keys that cover each pair;
     - `join_order`: the walk and join typing;
     - `join_padding`: a source's padding joins and guards.

     They sit over the records they pass (`join_facts`: `JoinFacts`,
     `SideFacts`, `JoinOrderOutput`, the merge's padding) and the row reads
     under them (`join_rows`: preserved sources, a key's complete domain,
     partial bindings, the covered and unpadded narrowings).
     `join_resolution` keeps `get_node_joins`, `PlannedPairs` and the
     keyless narrowing. The 238 definitions are AST-identical. The walk
     flips in `tests/helpers/walk_order.py` patch `join_sides`, which
     calls `_shape_terms` and `_key_terms`.

158. **Stage 2's steps in owned modules (landed).** `group_graph.py` was
     3,995 lines. `build_group_graph`'s steps are each a module:
     - `group_graph_sets`: the concept sets;
     - `group_graph_reads`: the elected and applied reads;
     - `group_graph_contracts`: the settled input contracts and extent
       ownership;
     - `group_graph_buckets`: the materialized buckets;
     - `group_graph_conditions`: the placed conditions.

     They sit over `group_graph_base`: row parents, grouped rows, the
     statement's demand and the build's records. `group_graph` keeps
     `build_group_graph` and `statement_demand`. The 155 definitions are
     AST-identical. A patch of a name with two callers (`_concept_sets`,
     `merge_axes`) patches both.

159. **Condition placement in owned modules (landed).**
     `condition_placement.py` was 3,729 lines:
     - `placement_atom`: one atom's placement;
     - `placement_relation_hosts`: a relation's hosts;
     - `placement_exposing`: the contributor exposing an output FINAL
       cannot cover;
     - `placement_scope`: the scope a placement reads;
     - `placement_base`: the records and reads they share.

     `condition_placement` keeps `plan_condition_placements` and the
     clause-level passes. A read several steps share sits at the lowest
     module that reads it, and a read only one step makes stays with that
     step. The 145 definitions are AST-identical.

160. **Stage 1's steps in owned modules (landed).** `concept_graph.py` was
     3,461 lines:
     - `concept_graph_walk`: a concept's add, with the hub alternatives
       it recurses through;
     - `concept_graph_grains`: a node's grains;
     - `concept_graph_backfill`: condition-edge backfill;
     - `concept_graph_alternatives`: a hub's resolution;
     - `concept_graph_base`: the walk state and node names they share.

     `concept_graph` keeps the build's passes. The 124 definitions are
     AST-identical.

     **Status.** The planner's longest module is now `source_planning`
     (3,132 lines), whose 10-definition recursion needs untangling first.
     After it come `concept_strategies_v4` (2,126) and `group_rules`
     (2,073). No module from seams 156 to 160 is over 1,614 lines. Seam 1
     stays a redesign, and the module split leaves its pieces in fewer,
     named places: the extent election and holders are
     `group_graph_contracts`, `group_build` and `planned_keys`, and the
     joins they type are `join_sides` and `join_order`.

     **Gate** (seams 156 to 160, on `a15b8ae`).
     - **Corpus** (208 statements): 0 moved, on each seam.
     - **Definitions:** every top-level definition of the five modules
       (1,078) is AST-identical before and after.
     - **Suite** (`-n 4`): 62,370 passed on the branch and 62,369 on
       `a15b8ae` (one test skipped on the base ran on the branch). The 17
       failures are the same credential-bound BigQuery, Snowflake and GCS
       tests on each side.
     - **SQL capture against `a15b8ae`:** 162 moved keys. No plan changes
       its CTE or join count, and no test changes outcome. All are noise:
       - the README's known list: the dashboard statement count,
         `test_grain_check_exact`, `test_cli_consistency` (both "larger"
         keys are its unpaired statements), `test_config`, `test_gcat`,
         `test_mocking`;
       - random ports (`test_unbuilt_sources`) and a hashed GCS name;
       - `test_input_narrowing`'s arm order;
       - `test_persisted_value_reads_back`'s grain-check column order (30
         keys, the same set-ordering as `test_grain_check_exact`).
     - **Oracle A/B** against `a15b8ae`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models. 0 broken, 0 still bad, 0 SQL changed; summary reads, scans,
       joins and CTEs are identical. `ab --base` runs the base's `trilogy`
       against this tree's `tests/helpers`, which now import the new
       modules, so the last four families were run with `run` in each tree
       and compared with `diff`.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean; `ruff check` reports the same
       findings as on `a15b8ae` (pre-existing `EXE001` and `ISC004`).

161. **Source planning's steps in owned modules (landed).**
     `source_planning.py` was 3,132 lines. Its call graph has one
     strongly connected component: `plan_source` and the 17 planners that
     call it back (the finer and joined filter rollups, the relation rollup
     and its lookup, the cross-component source, the partial completion and
     the bridge's emit). Seam 160 called it a recursion to untangle first.
     It needs no untangling to split: a recursion is kept within one
     module, as seam 156 kept its two. `source_planning` keeps the
     component (785 lines). What it dominates is a module per step:
     - `source_search`: the searched network, its verdict, the direct and
       coalescing-axis sources and the bridge's search;
     - `source_bridge` and `source_bridge_scan`: a bridge's carried
       concepts and plan, and the concept nodes its scan attaches;
     - `source_connectors`: the derived connectors a bridge materializes;
     - `source_merge`: merging a cover's components;
     - `source_finer_rollup` and `source_summary_rows`: a filter answered
       from a finer rollup, and the summary rows a rollup re-sums;
     - `source_holders`: `plan_source`'s finish (the region holders it
       reads, the scans it marks grouped);
     - `source_request`, below them all: the request and the reads every
       step shares.

     The 117 definitions are AST-identical. The network-search tests patch
     `build_source_network` in both of its callers (`source_planning`,
     `source_search`) and `search_sources` in `source_search`.

162. **Discovery's entry in owned modules (landed).**
     `concept_strategies_v4.py` was 2,126 lines, most of it the
     materialized-root pre-pass. It keeps the public API and the
     search's recursion (`search_concepts`, `_search_concepts`,
     `first_materialized_roots`; 269 lines). The rest moved to `v4_helper`:
     - `materialized_roots`: the pre-pass, over `materialized_rollups` (the
       roots a stored rollup answers) and `materialized_scan` (what a scan
       materializes, `lineage_sourceable`);
     - `plan_front`: the roots one graph build plans from, and its key;
     - `front_build`: one discovery's build from its concept graph and the
       constructs that own their build.

     The 71 definitions are AST-identical. Names in `__all__` (`V4History`,
     `BuildInfo`, ...) stay importable from `concept_strategies_v4`. The
     `build_group_graph` spies patch `front_build`, and `_keyed_grain` is
     patched in both of its callers (`materialized_roots`,
     `materialized_rollups`).

163. **The grouping rules in owned modules (landed).** `group_rules.py`
     was 2,073 lines. It keeps the registry (`GROUPING_RULES`,
     `DEFAULT_RULE`) and the scope-keyed rules (219 lines). Each larger rule
     is a module: `group_rule_roots` (ROOT), `group_rule_aggregates`
     (AGGREGATE) and `group_rule_signatures` (filters, basics and windows by
     stopping signature). They sit over `group_rule_base`, the bucket records
     and reads they share. Each rule's own recursion stays within its module.
     The 83 definitions are AST-identical.

164. **FINAL's join plan in owned modules (landed).** `join_plan.py` was
     1,794 lines. It keeps `plan_final_join` and `elect_bridges` (311
     lines). Its steps are `join_plan_carries` (the keys each contributor
     carries, the identity the plan settles on) and `join_plan_pairings`.
     They sit over `join_plan_held` (a contributor's held spans, boundary
     columns and carryable columns), `join_plan_identity` (row identity and
     axes) and `join_plan_model` (the `JoinPlan` record). The 71 definitions
     are AST-identical.

165. **The root partition in owned modules (landed).**
     `root_partition.py` was 1,563 lines. It keeps `partition_root_demand`
     (327 lines). Its steps are:
     - `root_peel` (the dimension peel), over `root_dimension_clusters`
       (which clusters split off and where each moves);
     - `root_condition_scans` (the roots a condition's calculation reads);
     - `root_partition_base`, the demand record and entity-bucket reads
       they share.

     The 53 definitions are AST-identical.

166. **The join walk in owned modules (landed).** `join_order.py` was
     1,494 lines. It keeps the walk (`resolve_join_order_v2`, 407 lines).
     Its steps are:
     - `join_typing`: `get_join_type` and the padding reads it decides on;
     - `join_narrowing`: the covered, gated and rejected-padding narrowings;
     - `join_preservation`: the leads a walk equates, and the
       content-preservation check.

     The 70 definitions are AST-identical. The walk tests read
     `_equated_lead` and `ensure_content_preservation` from
     `join_preservation`, and patch `_gated_keys` in `join_narrowing`.

167. **A merge's join-type narrowing in owned modules (landed).**
     `grain_utility.py` was 1,561 lines. Half of it narrowed a merge's join
     types. That half is now three modules over `grain_utility` (which keeps
     the pregrain and coverage reads, 727 lines):
     - `join_proofs`: the proofs a join's sides carry, and the downgrades
       they settle;
     - `join_filter_narrowing`: the narrowings a filtered branch earns;
     - `join_type_narrowing`: the passes `MergeNode` calls.

     The 75 definitions are AST-identical.

168. **Discovery's diagnostics in owned modules (landed).**
     `discovery_utility.py` was 1,637 lines. It keeps the shared reads (156
     lines). Its parts are:
     - `group_required`: whether a node must group;
     - `disconnected_components`: the components a concept graph splits into;
     - `disconnected_hints`: the rowset, membership and equivalent hints;
     - `disconnected_errors`: the errors that carry those hints.

     The 63 definitions are AST-identical.

169. **FINAL over several contributors in owned modules (landed).**
     `final_merge.py` (1,614 lines, the largest module seam 156 left) keeps
     `_merged_final` and the merge itself (525 lines). Its steps are
     `final_merge_sides` (the contributors' shapes, with the covered ones
     folded in), `final_merge_bridges` and `final_merge_roots` (a fresh ROOT
     re-source, the roots read at their declared identity). The 46
     definitions are AST-identical. The pivot-axis test patches
     `strict_fd_closure` and `_forced_dedup` in `final_merge_roots`, where
     `_at_declared_identity` now calls them.

170. **The group graph's sets in owned modules (landed).**
     `group_graph_sets.py` was 1,428 lines. It keeps `_concept_sets` (265
     lines). Its steps are:
     - `group_graph_io`: a group's inputs and outputs;
     - `group_graph_facts`: its stated grain and the widenings;
     - `group_graph_capability`: what it forwards;
     - `group_graph_set_records`: the records they share.

     The 60 definitions are AST-identical. The spine test patches
     `merge_axes` in `group_graph_facts`, where `_stated_facts` calls it.

171. **FINAL assembly in owned modules (landed).** `final_assembly.py` was
     1,411 lines. It keeps `_final_node` and `_assemble_final_node` (488
     lines). Its steps are `final_sole_contributor` and `final_facts`, over
     `final_assembly_records`. The 46 definitions are AST-identical.
     `join_census` wraps a name in every module from seams 169 and 171 that
     holds it.

     **Status.** Seams 161 to 171 split eleven modules (19,833 lines) into
     58, none over 809 lines. Every definition (755) is AST-identical. The
     planner's longest modules left are:
     - `condition_utility` (1,786 lines): a flat library of condition
       reads that 79 modules import, with no stage to split by;
     - `merge_node` (1,643): a single class;
     - `plan_trace_model` (1,358): records.

     Seam 1 stays the one open redesign.

     **How the boundaries were drawn.** `local_scripts/module_split` (see
     its README) builds each module's call graph with `symtable`'s scopes,
     so a local name never reads as a call. It condenses the strongly
     connected components, which never split, and computes the dominator
     tree from the names other planner modules import. A plan names each
     new module's heads, and each module takes what its heads dominate. The
     tool refuses a plan whose modules would import each other in a cycle.
     It writes the modules, rewrites every importer (relative ones and lazy
     in-function ones included) and lists each patch and attribute read
     that needs a hand. `verify.py` checks that every definition is
     AST-identical in exactly one new module.

     **Gate** (seams 161 to 171, on `d77ee0f`).
     - **Corpus** (208 statements): 0 moved, on each seam.
     - **Definitions:** every top-level definition of the eleven modules
       (755) is AST-identical before and after.
     - **Suite** (`-n 3`): 62,442 passed on each side. The same 17
       credential-bound BigQuery, Snowflake and GCS tests failed on each
       side. Two more failed on one side only, and neither touches the
       planner:
       - `test_copy_perf`, a timing test, failed only on the base;
       - the sweep runner's `test_deadline_without_sigalrm...` hung only on
         the branch run, because that run started with SIGINT ignored, so
         `_thread.interrupt_main` was a no-op. It hangs that way on any
         tree and passes when run normally.
     - **SQL capture against `d77ee0f`:** 79 moved keys. No plan changes its
       CTE or join count, and none is a plan change:
       - the README's known list: `test_grain_check_exact` (40), the
         dashboard statement count (13), `test_cli_consistency`,
         `test_ingest`, `test_gcat`, `test_mocking`;
       - `test_input_narrowing`'s arm order (13);
       - `test_persisted_value_reads_back`'s grain-check column order (3);
       - random ports (`test_unbuilt_sources`, 4), a hashed GCS name and a
         hashed BigQuery temp table;
       - `test_copy_perf`'s outcome.
     - **Oracle A/B** against `d77ee0f`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000, both
       models, each tree run with `run` and compared with `diff`. 36,000
       queries a side: 0 wrong, 0 broken, 0 SQL changed. Summary reads,
       scans, joins and CTEs are identical.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` reports the same
       findings as on `d77ee0f` (pre-existing `EXE001` and `ISC004`).
     - `local_scripts/sql_ab/join_census.py` raises a `KeyError` on
       `_regraft_candidate` on `d77ee0f` too: it wraps a name `group_graph`
       no longer holds. It is left as found.

172. **A query's processing in owned modules (landed).**
     `query_processor.py` was 2,019 lines, in the audit's scope from the
     start. It keeps `process_query` and its steps (501 lines). Its parts:
     - `query_node`: a statement's planned node (discovery, the
       connectivity and unresolved-output checks, the HAVING wrap, the
       ORDER BY carry);
     - `query_build_caches`: the build caches a session shares and the
       baseline they fork from;
     - `query_ctes`: a planned node's CTEs (its source map, base name and
       alias, joins and class);
     - `query_persist`: a persist statement.

     The 71 definitions are AST-identical. The duplicate-baseline tests
     read `_session_build_caches`, `BuildCaches` and `dependents` through
     `query_build_caches`; the keyspace and statement-scope spies patch
     `search_concepts_v4` and `generate_scope_graph` in `query_node`.

173. **Condition reads in owned modules (landed).**
     `condition_utility.py` (1,786 lines, a flat library 79 modules
     import) had no stage to split by. It splits by the question asked. It
     keeps the conjunction reads (`merge_conditions`, `flatten_conditions`,
     `is_scalar_condition`, ...; 523 lines) over:
     - `condition_atoms`: a condition's atoms and literals
       (`decompose_condition`, the allowed-value map);
     - `condition_domains`: the domains conditions cover, partitions and
       `simplify_conditions`;
     - `condition_implication`: whether one condition implies another;
     - `condition_null_proofs`: what a condition proves non-null (the
       forced-true component kept whole), and `condition_absence` above
       it: what holds on an absent group, at zero.

     The 110 definitions are AST-identical.

174. **The keyspace in owned modules (landed).** `keyspace.py` was
     1,344 lines. It keeps `build_keyspace` (301 lines). Its steps are
     `keyspace_regions` (a region's peers, emptiers and reach),
     `keyspace_region_reads` and `keyspace_witness` (a rowset's witness),
     over `keyspace_entities` and `keyspace_facts` (a scope's model facts
     and their cache). The 68 definitions are AST-identical. The rollup
     width test counts `_entity_keys` through one spy in each of its
     three callers.

175. **A group's parents in owned modules (landed).**
     `group_parents.py` was 1,327 lines. It keeps `_shaped_parents` and
     `_group_inputs` (136 lines). Its steps are `group_parent_dedup` (an
     aggregate's input at the grain it reads), `group_parent_shapes`
     (windows at a grain, first-row reads) and `group_parent_reads` (the
     parents a group reads), over `group_parent_slices` (a consumer's
     slice). The 42 definitions are AST-identical.

176. **Planned keys in owned modules (landed).** `planned_keys.py` was
     1,194 lines. It keeps the subtree pins and the planned-key carry (216
     lines). Its steps are `planned_key_lookups` (keys projected through
     lookups), `planned_key_sides` (a planned join's sides),
     `planned_join_keys` (the join keys a node carries) and
     `planned_key_widening` (a scan chain widened for a key). The 50
     definitions are AST-identical.

177. **An atom's placement in owned modules (landed).**
     `placement_atom.py` was 1,190 lines. It keeps `_place_atom` (58
     lines). Its steps are `placement_upstream`, `placement_region_domain`,
     `placement_candidates`, `placement_elected_hosts` and
     `placement_host_filters`. The 43 definitions are AST-identical.

178. **Stage 1's passes in owned modules (landed).** `concept_graph.py`
     (1,124 lines, what seam 160 left) keeps `build_concept_graph` (197
     lines). Its passes are `concept_graph_aggregates`,
     `concept_graph_relations`, `concept_graph_conditions` and
     `concept_graph_existence`. The 29 definitions are AST-identical.

179. **Region domains in owned modules (landed).** `region_domains.py`
     was 1,087 lines. It keeps `decide_region_domains` (103 lines). Its
     steps are `region_domain_scope` (a region's domain),
     `region_domain_feeds` (domains fed to present scalars) and
     `region_domain_streams` (the row streams and producers a domain
     splits or detaches), over `region_domain_base`. The 42 definitions are
     AST-identical. Seam 1's plumbing is unchanged: this only moves it.

180. **The source network's build in owned modules (landed).**
     `network_build.py` was 1,065 lines. It keeps `build_source_network`
     (303 lines). Its steps are `network_candidates`, `network_inputs` and
     `network_nulls`; with them it is still the network stack's only
     build-model reader. The 36 definitions are AST-identical.

181. **A group's merge in owned modules (landed).** `group_merge.py` was
     1,057 lines. It keeps `_merge_parents` (227 lines). Its steps are
     `group_premerge` (the pre-merge parents and their plan),
     `group_merge_aggregates` and `group_merge_passengers`. The 32
     definitions are AST-identical. The `_merge_plan` spies patch
     `group_premerge`, and the FINAL join-plan spy patches
     `plan_final_join` there in place of `group_merge`.

182. **A join's key cover in owned modules (landed).**
     `join_key_cover.py` was 1,182 lines. It keeps `_join_facts` (124
     lines). Its steps are `join_key_pairs` (a join's covered key pairs)
     and `join_key_twins` (a twin's cover), over `join_key_carries`. The 41
     definitions are AST-identical. `twins_census_plugin` reads each name
     from its new module.

183. **A select merge in owned modules (landed).**
     `select_merge_node.py` was 1,269 lines. It keeps
     `gen_select_merge_node` (278 lines). Its steps are
     `select_root_searches`, `select_merge_parents` and
     `select_graph_sources`, over `select_pruned_graph`. The 47 definitions
     are AST-identical.

184. **Predicate pushdown in owned modules (landed).**
     `predicate_pushdown.py` was 1,310 lines. It keeps the two rules (868
     lines, most of it `PredicatePushdown` itself). Its steps are
     `predicate_pushdown_removal`, `predicate_pushdown_branches` and
     `predicate_pushdown_safety`. The 43 definitions are AST-identical.

     **Status.** Seams 172 to 184 split 13 modules (16,954 lines) into 64,
     none over 868 lines. Every definition (654) is AST-identical. No
     planner or optimizer module is over 1,000 lines. The audit's scope
     has two long modules left:
     - `dialect/base.py` (4,320 lines): 2,949 of them are one class,
       `BaseDialect`. Splitting it needs mixins, which changes the class's
       MRO, so it is not a pure move.
     - `merge_node` (1,643): one class.

     `plan_trace_model` (1,358) is records. Seam 1 is still the one open
     redesign.

     **Gate** (seams 172 to 184, on `0dd90cb`):
     - **Definitions:** every top-level definition of the thirteen modules
       (654) is AST-identical before and after (`verify.py`).
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `0dd90cb`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000,
       both models, each tree run with `run` and compared with `diff`.
       36,000 queries a side: 0 wrong, 0 broken, 0 SQL changed. Summary
       reads, scans, joins and CTEs are identical.
     - **Suite** (`-n 4`, the branch): 62,409 passed. Three modules (77
       tests) failed to import; they pass after the tool fix below. The 17
       failures are the credential-bound BigQuery, Snowflake and GCS tests
       seams 161 to 171 recorded on both sides.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` reports the same
       findings as on `0dd90cb` (pre-existing `EXE001` and `ISC004`).
     - **The tool:** `apply.py` now resolves a split module's relative
       re-imports when it rewrites an importer (it wrote `from models
       import DomainKind` for one re-exported through `region_domains`).
       Its `HAND` list misses a patch whose module is passed in as a value
       or bound by a loop: the statement-scope and join-plan spies were
       found by the suite and by a scan of every patch's target.

185. **A dialect's top-level names beside their readers (landed).**
     `dialect/base.py` was 4,320 lines: 2,949 of them `BaseDialect`, the
     rest 96 top-level names. `apply.py` moved 89 of them (plan
     `dialect_base.py`) to the module of the layer that reads them first
     (seam 186), and two below every layer:
     - `base_functions`: `FUNCTION_MAP`, its grain-matching twin, the window
       maps and the guards dialects reuse (`guard_divisor`, `in_domain`,
       `offset_keeps_date`, ...);
     - `base_datatypes`: the datatype maps and `TableColumn`.

     `base.py` keeps the statement helpers (`_announce_statement`,
     `_show_columns`, ...). Every importer imports a name from its new home.
     The 96 definitions are AST-identical.

     **A tool fix:** `analyze.py` missed the read in a class body's
     `X: T = X`, which reads the module's `X` (symtable calls the name
     local). `BaseDialect` declares eight class attributes that way.

186. **`BaseDialect` as a chain of layers (landed).** #1323 called this
     split not a pure move, since it changes the class's MRO. It is a move of
     every method, checked by resolution instead of by AST alone.
     `class_split.py` (plan `dialect_base_class.py`) moved the members into
     eight layer classes. Each subclasses the one below it, and each calls
     only itself and the layers below:

     | layer | module (lines) | owns |
     |---|---|---|
     | `DialectSettings` | `base_settings` (330) | the class attributes, `__init__`, quoting, the templates |
     | `DialectCatalog` | `base_catalog` (186) | schema, table and sample reads, checksums, source setup |
     | `ExpressionRenderer` | `base_expressions` (755) | `render_expr` and its operators, literals, functions, windows, comparisons, ordering |
     | `ConceptRenderer` | `base_concepts` (684) | `render_concept_sql`: a concept read from a source or computed from its lineage |
     | `MembershipRenderer` | `base_membership` (585) | value lists, arrays, existence sources, composite keys |
     | `GroupByRenderer` | `base_group_by` (145) | a CTE's GROUP BY and its grouping sets |
     | `CTERenderer` | `base_ctes` (527) | a CTE's source, joins, columns, WHERE and HAVING; a query's CTE list |
     | `PartitionWriter` | `base_partitions` (235) | partitioned inserts and staged builds |

     `BaseDialect` (`base.py`, 616 lines) keeps the statements: queries,
     SHOW, CREATE, persist and `compile_statement`.

     **The one recursion across layers.** An expression renders a concept
     reference and a membership test, and both render expressions. The
     expression layer names the two upper entry points, `render_concept_sql`
     and `_render_membership`, under `if TYPE_CHECKING:` (`DECLARE`), so
     they exist for mypy alone. Every other call goes down the chain.

     **Pure move, by resolution.** `verify_class.py` imports every module of
     `trilogy` on both trees. It checks that each of the 133 methods is
     AST-identical in exactly one layer, and that each of the 13 dialect
     classes resolves every attribute to an AST-identical function or an
     equal value. There are 0 differences. `__init_subclass__` now runs for
     each layer too: it rebuilds `FUNCTION_GRAIN_MATCH_MAP` from the same
     maps, so the value is equal.

187. **A merge's top-level names beside their readers (landed).**
     `merge_node.py` was 1,643 lines: 1,042 of them `MergeNode`, the rest 30
     top-level names. They moved (plan `merge_node.py`) to the layer module
     that reads them first (seam 188), and the resolve's records
     (`_MergeSides`, `_JoinedRows`, ...) to `merge_node_records`. The 30
     definitions are AST-identical. The spies follow their callers:
     - `joined_scope` is patched in `merge_node_joins` and
       `merge_node_outputs`;
     - `_planned_source_pairs` is patched in `merge_node_sides`;
     - `get_node_joins` is patched in `merge_node_joins`.

188. **`MergeNode` as a chain of layers (landed).** Plan
     `merge_node_class.py`. `_resolve` already ran four steps in order; each
     is now a layer:
     - `MergeNodeJoins` (`merge_node_joins`, 665): the fields, `__init__`
       and the joins (given, inferred from the planned pairs, narrowed by
       the merge's proofs, settled). The fields go at the bottom because
       every layer reads them, and mypy reads a field's type where it is
       declared.
     - `MergeNodeSides` (400): parents deduplicated, existence-only parents
       set aside, a merge of one side dropped.
     - `MergeNodeRows` (239): the joined rows, whether they group, the
       counts they zero-fill.
     - `MergeNodeOutputs` (309): source maps, coalesced keys, grain, rollups,
       declined partials.

     `MergeNode` (`merge_node.py`, 71 lines) keeps `_resolve`,
     `replace_parents` and `copy`. No layer needs a declaration. All 29
     methods are AST-identical, and `MergeNode` resolves every attribute as
     before. `join_census` patches `MergeNode.__init__` and
     `generate_joins` on the class, which shadows its layers, so it is
     unchanged.

     **Status.** No module in the audit's scope is over 1,000 lines, and
     no planner function is over 100. The largest modules are the layers
     and steps, all under 932 lines. Two items remain:
     - `plan_trace_model` (1,358): records. It is not a pure move.
       `plan_trace` reaches its names through a module `__getattr__`, and
       `_TRACE_FILES` keeps the recorder's own frames out of a step's origin
       by file name.
     - Seam 1, the one open redesign.

     **Gate** (seams 185 to 188, on `39a6572`):
     - **Definitions:** every top-level definition other than the two classes
       (126) is AST-identical in exactly one module (`verify.py`). Every
       method of the two classes (162) is AST-identical in exactly one
       layer, and the 14 classes below them (13 dialects and `MergeNode`)
       resolve every attribute as before (`verify_class.py`).
     - **Corpus** (208 statements): 0 moved.
     - **Oracle A/B** against `39a6572`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 3,000,
       both models. 36,000 queries a side: 0 wrong, 0 broken, 0 SQL
       changed. Summary reads, scans, joins and CTEs are identical.
     - **Suite** (`-n 4`, the branch): 62,522 passed. The 17 failures are
       the credential-bound BigQuery, Snowflake and GCS tests recorded on
       both sides before.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` reports the same
       findings as `39a6572` (pre-existing `EXE001` and `ISC004`).


189. **The domain graph in owned modules (landed).** `domain_graph.py`
     was 1,286 lines: 753 of them `DomainGraph`. Plan `domain_graph.py`
     moved the edges and what declares them (`DomainEdge`, `BindingEdge`,
     `FDEdge`, the relation enums, `declared_edge_from_join`,
     `structural_domain_edge`, `tag_scoped_joins`) to `domain_edges` (260),
     and minting and the assembled, cached build graph
     (`assemble_full_graph`, `mint_*_edges`, `derived_key_inputs`) to
     `domain_minting` (253). Plan `domain_graph_class.py` made `DomainGraph`
     a chain of two layers, with no declaration:
     - `DomainGraphKeys` (`domain_graph_keys`, 358): the edges, their
       canonical collapse and the key sets read off them (subsets, relation
       keys, bindings, sole grain keys);
     - `DomainGraphProofs` (`domain_graph_proofs`, 384): equivalence,
       subset and relation proofs, and what a set of concepts determines or
       covers.

     `DomainGraph` (94) keeps its three constructors (`from_scoped_joins`,
     `with_conditions_met`, `with_overlay`).

190. **`build.py`'s top-level names in owned modules (landed).**
     `build.py` was 5,747 lines: 2,296 of them `Factory`. Plan `build.py`
     moved five groups:
     - `build_rowsets` (92): a handle's rowset and body column (`rowset_of`,
       `handle_content`, `body_address`, `body_column`, `counted_key`,
       `rowsets_read_by`), seams 99 and 102's owners;
     - `build_datasource` (502): `BuildDatasource`, `BuildUnionDatasource`,
       `BuildColumnAssignment`;
     - `build_scope` (392): `JoinScope`, the environment units and
       baselines, `rebase_locals`, the scoped joins and pseudonyms;
     - `build_constants` (123): constant folding while building;
     - `build_factory`: `Factory` and its four helpers (seam 191).

     **A tool fix:** `apply.py` refused a module-level call. It now keeps a
     trailing call (here, the registry `_CONCEPT_NAME_GENERATORS.update`
     filled once its classes exist) at the end of the module and imports
     what it reads.

191. **`Factory` as a chain of layers (landed).** Plan
     `build_factory_class.py` (and `build_factory.py` for the four helpers,
     moved beside their layers first):

     | layer | module (lines) | owns |
     |---|---|---|
     | `FactoryPins` | `factory_pins` (682) | the fields, `__init__`, the select's pins, a concept's resolution grain, keys and grain |
     | `FactoryExpressions` | `factory_expressions` (536) | functions and their arguments, windows, conditions, presence probes, constants, `instantiate_concept` |
     | `FactoryLineage` | `factory_lineage` (364) | a select's and a multi-select's lineage, a datasource |
     | `FactoryEnvironment` | `factory_environment` (263) | an environment: whole, recorded, rebased, extended or as a delta |

     `Factory` (`build_factory.py`, 872 lines) keeps what cannot move:
     - the 40 `@_build_dispatch.register` handlers and `build`: a handler's
       decorator reads `_build_dispatch` from the class body, and `build`
       reads `Factory.__dict__["_build_dispatch"]`;
     - `__build_concept`, with `_build_concept` and `_env_run_unit`, which
       call it: a name-mangled method renamed by its class would change
       every attribute name `verify_class.py` checks;
     - `_rowset_factory` and `_build_grain_where`, which construct a
       `Factory` and return one.

     `FactoryPins` declares `build`, `_build_concept` and
     `_build_grain_where`, and `FactoryEnvironment` `_env_run_unit`.

     **The one edit.** The three lineage builders construct their scope
     factories as `type(self)(...)` instead of `Factory(...)`. `Factory` has
     no subclass, so they build what they did. It is its own commit, and
     the split is verified against it: 98 methods each AST-identical in
     exactly one layer, and `Factory` resolves every attribute as before.
     `class_split.py` now adds the `TYPE_CHECKING` import and a guarded
     import of the class, for a layer that names it in an annotation. The
     multi-select build-cache spy reads its originals off `FactoryLineage`.

192. **The plan trace's records in owned modules (landed).** #1324 called
     this split not a pure move. Plan `plan_trace_model.py`:
     `plan_trace_records` (297, the snapshots), `plan_trace_steps` (290,
     each phase's `StepData`) and `plan_trace_snapshots` (609, the functions
     that take them). `plan_trace_model` (220) keeps `PlanTrace`, `PHASES`,
     `_origin` and `_TRACE_FILES`. `_origin` runs inside `PlanTrace.record`,
     and no snapshot function is on the stack then, so `_TRACE_FILES` is
     unchanged.

     **The one edit.** `plan_trace.__getattr__` looks a name up in the four
     modules instead of one, and the `TYPE_CHECKING` star import names
     all four. Every name the old module bound resolves to the same
     definition through `plan_trace.<name>`. The field-coverage test reads
     its serializers off `plan_trace_snapshots`. `apply.py` now rewrites a
     star import into one per new module.

193. **`execute.py`'s leaves in owned modules (landed).** `execute.py` was
     3,093 lines, and `apply.py` saw one 33-name component. Most of its
     edges were annotations. The module reads annotations lazily
     (`from __future__ import annotations`), so a plan's new `RUNTIME`
     flag builds the components from the edges a load needs (`Graph.loads`,
     annotations stripped). A name only an annotation reads is imported
     under `TYPE_CHECKING` and makes no cycle. With that, plan `execute.py`
     moved five groups:
     - `execute_pairs` (100): `ConceptPair`, its modifiers, and the key
       groups a join coalesces and preserves;
     - `execute_sources` (151): source bindings, unnests, semi-join filters,
       input restrictions and providers, condition placement;
     - `execute_filters` (138): zero-filled counts and filter collapse;
     - `execute_merges` (157): `merge_ctes` and the merge helpers;
     - `recursive_cte` (229): `RecursiveCTE`, `RecursiveStepCTE`.

     **What stays.** `execute.py` (2,449) is one runtime cycle of 19 names:
     `CTE`, `DatasourceCTE`, `UnionCTE`, `QueryDatasource` and `Join` read
     each other in `isinstance` tests, and the join folds
     (`coalesce_duplicate_joins`, `_fold_*`) build `Join`s that `CTE.merge`
     calls. A layer chain is not a pure move here either. `CTE` and
     `QueryDatasource` are `@dataclass`es with their own `__eq__` and
     `__hash__`. A dataclass's fields must stay on the decorated class, and
     redecorating a class whose `__eq__` sits on a layer regenerates it.

     The census plugins follow the move: `collapse_stamp_shadow` reads
     `collapses_at` and `migb_census` `RecursiveCTE` from their modules, and
     `collapse_census` skips every `models/execute*` frame.

194. **`build.py`'s statement lineages in an owned module (landed).** Under
     the runtime graph, plan `build_lineage.py` moved the select, union and
     rollup lineages, align and derive clauses, order-by, rowsets,
     subselects and grouping sets to `build_lineage` (255).
     `BuildAggregateWrapper` and `BuildMultiSelectLineage` stay: the
     concept classes test for them at runtime. `build.py` (2,023) is one
     runtime cycle of 25 names: `BuildConcept`, the expression classes, the
     grain, and the relevance test the grain reads.

     **Status.** Every module of the query-generation models is now
     owned. Two remain over 1,000 lines, and each is one runtime cycle that
     no pure move splits: `execute.py` (2,449) and `build.py` (2,023).
     Splitting either needs a design change, such as an `isinstance` test
     over a protocol or a shared base, or the dataclass fields declared
     once. The open redesign is still seam 1.

     **Gate** (seams 189 to 194, on `9795c95`):
     - **Definitions:** every top-level definition of the four modules
       (domain graph 26, build 107 then 72, `build_factory` 7, execute 60,
       plan trace 86) is AST-identical in exactly one module (`verify.py`),
       but the two classes split into layers. Their 145 methods
       (`DomainGraph` 47, `Factory` 98) are AST-identical in exactly one
       layer, and each class resolves every attribute as before
       (`verify_class.py`). `Factory` is checked against the `type(self)`
       commit.
     - **Corpus** (204 statements): 0 moved.
     - **Suite capture** (`sqlcap`, `-n 4`, both sides): 164 of 62,776
       statements moved, and each is run-to-run variance. Under xdist,
       `@cache`d compiles land on whichever test a worker ran first (the
       dashboard and validation tests). The rest are random temp-table
       names and server ports, and `UNION` arm order in
       `test_input_narrowing`: base against base moves 51 of those
       statements with the same hash seed.
     - **Oracle A/B** against `9795c95`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 1,000,
       both models: 0 broken, 0 still bad, 0 SQL changed. Summary reads,
       scans, joins and CTEs are identical.
     - **Suite** (`-n 4`, the branch): 62,521 passed, 0 failed.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` reports the same
       findings as `9795c95` (157 `ISC004`, 71 `EXE001`).

195. **`Join` reads no CTE (landed).** Seam 193 left `execute.py` one
     runtime cycle of 19 names, and `Join` closed it. Two things read the
     CTE classes from it:
     - **Four alias helpers** (`authoritative`, `_resolve_alias`,
       `name_for`, `reference_for`). None reads the join. They answer how a
       consumer names a parent, so they move to the consumer:
       `CTE.parent_instance`, `alias_of` and `reference_of`, each with a
       one-line `UnionCTE` twin in place of the `isinstance(consumer, CTE)`
       branch.
     - **The self-join check and the key check.** `_node_name`, `_node_key`
       and `Join.__post_init__` tested `CTE`, `UnionCTE` and
       `QueryDatasource`. They now test two nominal bases: `NamedSource`
       (every CTE and resolved source; a strategy node is not one) and
       `ResolvedSource` (a `QueryDatasource`). The bases declare no fields
       and declare their attributes for mypy alone, so no dataclass
       changes.

     The cycle falls to `CTE`, `DatasourceCTE`, `UnionCTE` and
     `filter_case_elided`. No SQL moved.

196. **`execute.py`'s joins and query datasource in owned modules
     (landed).** Plan `execute_joins.py` moved `Join`, its guard, the two
     bases, the identity helpers and the duplicate-join folds to
     `execute_joins` (474), and `QueryDatasource` with `SourceJoin` to
     `execute_datasource` (571). `execute_joins` reads `QueryDatasource` only
     in annotations.

197. **`CTE` as a chain of layers over its fields (landed).** Seam 193
     said a dataclass cannot be layered: its fields must sit on the
     decorated class. They do, but that class need not be `CTE`.
     - **The edit** (its own commit). The fields and `__post_init__` move
       to `CTEFields`, the one `@dataclass` under `CTE`. `CTE` is left
       undecorated and inherits the generated `__init__`, `__eq__`,
       `__repr__` and `__hash__ = None` unchanged. `CTE` defines none of
       them itself, which is what makes this safe.
       - `DatasourceCTE` still collects the same fields in the same order.
       - `dataclasses.replace` and `fields` see what they saw.
       - `filter_case_elided` and `_atom_holds` test `CTEFields` in place
         of `CTE`. Every CTE is one and a `UnionCTE` is not.
     - **The layers.** Plan `execute_cte.py` moved `CTEFields` and the
       filter-elision functions beside their readers. Plan
       `execute_cte_class.py` made `CTE` a chain of three layers:
       - `CTESources` (`execute_cte_sources`, 287 with `CTEFields`): the
         base and alias, parents and folded datasources;
       - `CTEReads` (`execute_cte_reads`, 278): join-key coalescing, the
         alias a column is read under, the binding's render;
       - `CTEGrouping` (`execute_cte_grouping`, 365): the group-by
         concepts, zero-filled counts, filter collapse and condition
         placement.
     - **What stays on `CTE`.** It keeps the 14 methods that test
       `DatasourceCTE`, `UnionCTE` or `CTE` at runtime: construction,
       inlining, merging, source bindings and keys, dependency
       replacement, aliasing, and the one-row tests. `source_key_for` and
       `alias_of` are declared to the layers below.
     - **Other changes.** `INVALID_ALIAS_PREFIX` moves to its reader,
       `execute_cte_reads`. Three annotations widen to the lowest layer
       holding what the function reads: `collapsed_filters` and
       `filter_case_elided` take `CTEFields`, and `find_source` takes
       `CTESources`. `execute.py` is 625 lines.

198. **`BuildConcept` reads no expression class (landed).** `build.py` was
     one runtime cycle of 25 names because the concept read the
     expressions back in three places. Each is now a question the lineage
     answers:
     - **ALIAS pseudonyms.** These are `lineage.alias_arguments`. The
       default on `BuildConceptArgs` is empty, and `BuildFunction` answers
       for `ALIAS`.
     - **`rollup_signature` and `filtered_rollup`.** These are the
       aggregate function's `BuildFunction.aggregate_rollup_signature` and
       `aggregate_filtered_rollup`. The bodies are unchanged but for
       `self.lineage.function` read as `self`. The concept keeps the cached
       properties and its `isinstance(lineage, BuildAggregateWrapper)`
       test. The wrapper reads no expression at runtime, so it sits beside
       the concept.
     - **`BuildGrain.__add__`.** It ANDs two where clauses through
       `BuildWhereClause.conjoined`, the same construction. The
       conditionals' own `__add__` is not used, because it short-circuits on
       string equality.

     The 25 names split into two cycles: the concept and grain (4), and
     the expressions (11). No SQL moved.

199. **`build.py`'s concept, grain and items in owned modules (landed,
     then superseded by seam 201).** Plan `build_concept.py` moved:
     - `BuildConceptArgs`, `ConstantInlineable` and the address helpers to
       `build_args` (65);
     - `BuildConcept`, `BuildGrain`, the aggregate wrapper,
       `BuildMultiSelectLineage`, the concept lists, the relevance test and
       the argument readers to `build_concept` (891);
     - the CASE, window, order-by and filter items to `build_items` (239).

     `build.py` (939) keeps the expressions, the rollup operators and the
     name generators whose registry it fills last.
     `test_fixpoint_contract_laws` patches
     `concept_collection_equivalent_addresses` on `build_concept`.

     Review found the cut arbitrary: an `_args`, `_concept` and `_items`
     prefix on one module named nothing a reader looks for. Seams 200 and
     201 replace it with a cut by domain.

     **Gate** (seams 195 to 199, on `909526f`):
     - **Definitions:** `verify.py` finds every top-level definition
       AST-identical in exactly one module (execute 28 and 9, build 59),
       except the split `CTE` and the two functions whose annotation widened.
       `CTE`'s 52 methods each resolve, on all four classes, to the same
       definition as before (`verify_class.py`, against the `CTEFields`
       commit).
     - **Corpus** (208 statements, the summary-table aggregates included):
       0 moved after each of the five seams.
     - **Oracle A/B** against `909526f`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 1,000.
       Results: 0 broken, 0 still bad, 0 SQL changed. Joins and CTEs are
       identical.
     - **Suite** (`-n 4`): 62,522 passed. The 17 failures are BigQuery,
       Snowflake-on-GCS and GCS persistence tests with no Google credentials
       in this container, and the same 17 fail on `909526f`.
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` reports the same
       findings as `909526f` (157 `ISC004`, 71 `EXE001`).

200. **The concept and the conditions read no expression (landed).** Seam
     198 left five runtime reads that kept the expressions in one cycle
     with the concept and the conditions. Each is now a question the
     lineage answers, with the default on `BuildConceptArgs`:
     - **`as_aggregate`.** The wrapper answers itself and everything else
       `None`. `BuildConcept.aggregate_lineage` asks it, and it replaces the
       concept's six `isinstance(lineage, BuildAggregateWrapper)` tests
       (`zero_on_empty`, `rollup_signature`, `filtered_rollup`,
       `is_grouping_identity`, `_concept_is_relevant`) and
       `rollup_reaggregate`'s assert.
     - **`concept_arguments_are_sources`.** A multiselect answers `False`.
       It replaces `BuildConcept.sources`' two tests of
       `BuildMultiSelectLineage`.
     - **`canonical_str()`.** Each branch of `_canonical_str_for_hash` is
       now its class's method, with the default `str(self)`. The concept
       answers `canonical_address_grain`. `canonical_str_for_hash` keeps
       only the `str()` fallback for a non-lineage value. Subclasses inherit
       their parent's branch, as the `isinstance` chain gave them
       (`BuildSubselectComparison`, `BuildHavingClause`).
     - **`case_filter` and `concept_filter`.** These answer
       `aggregate_filter`. `BuildFunction.case_filter` holds the CASE
       branch logic. `BuildFilterItem.concept_filter` answers `x ? c`, and
       only through a concept, as before.
     - **`constant_value`.** The three `inline_constant`s read
       `constant.constant_value`, not `assert isinstance(constant.lineage,
       BuildFunction)`. `BuildFunction` answers `arguments[0]`. Any other
       lineage raises a `TypeError`, where the assert raised an
       `AssertionError`.

     After this, `build.py` has no runtime cycle but the two that are the
     model's own: the concept with its grain, and the boolean expressions.
     No SQL moved.

201. **The models are packages: `build/` and `execute/` (landed).** The
     prefixed modules (`build_*`, `factory_*`, `execute_*`,
     `recursive_cte`) move into two subpackages, with empty `__init__`s
     and no re-exports:
     - `models/build/`, plan `build_domains.py`, cut by domain:
       - `concept` (800): `BuildConceptArgs`, `BuildConcept`,
         `BuildGrain`, the concept lists, relevance, the argument readers
         and `canonical_str_for_hash`;
       - `conditions` (565): parentheses, AND/OR, comparisons, BETWEEN,
         WHERE and HAVING, `and_atoms` and `BoolExpr`;
       - `rollups` (76): the rollable operators, `rollup_operator`,
         `rollup_reaggregate` and `aggregate_filter`;
       - `functions` (524): `BuildFunction`, the aggregate wrapper, the
         CASE, window, order-by and filter items, `is_grain_pinned` and
         `BuildExpr`;
       - `lineage` (397): the statement lineages, now with
         `BuildMultiSelectLineage`, which `BuildUnionSelectLineage`
         subclasses;
       - `naming` (94): the name generators. Their registry is a literal,
         because the module sits above every class it names.

       `constants`, `datasource`, `environment`, `rowsets` and `scope`
       keep their names under `build/`. `factory/` holds `factory` and its
       layers `pins`, `expressions`, `lineage` and `environment`.
     - `models/execute/`: `cte` (the old `execute.py`), `cte_sources`,
       `cte_reads`, `cte_grouping`, `joins`, `datasource`, `pairs`,
       `sources`, `filters`, `merges` and `recursive_cte`.

     The runtime imports run one way: concept, then conditions, rollups,
     functions, lineage and naming. Canonical hashing stays with the
     concept, not in `naming`, because `BuildFunction`'s rollup signature
     hashes too. `.gitignore`'s `build/` is anchored to the root, since it
     ignored the new package. `test_fixpoint_contract_laws` patches
     `concept_collection_equivalent_addresses` on `build.concept`.

     **Gate** (seams 200 and 201):
     - **Corpus** (208 statements): 0 moved after each seam.
     - **Oracle A/B** against `4bd0c4a`, the last merge of main: 6
       families (`first`, `spellings`, `joins`, `rowsets`, `filters`,
       `compositions`), seeds 0 to 1,000. Results: 0 broken, 0 still bad,
       0 SQL changed. Against `909526f`, `joins` seed 607 differs, and so
       does `4bd0c4a`: the change came from main's #1327.
     - **Suite** (`-n 4`): 62,559 passed. The 17 failures are the same
       credential-less Google tests as `909526f`. After merging main,
       `tests/modeling` and `tests/optimization` pass (4,626).
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check` is at the
       baseline (228).

202. **`having_normalization` and `scope_diagnostics` in owned modules
     (landed).** The structural phase (seams 122 to 201) took the planner,
     the optimizer, the renderer and the models. Two query-generation
     modules sitting directly under `trilogy/core/` were outside that cut:
     `having_normalization.py` (1,123 lines), which the `Factory` runs on
     every select, and `scope_diagnostics.py` (1,171), which
     `query_processor` runs on every statement. Each becomes a package of
     the same name, cut by domain, with an empty `__init__` and no
     re-exports (plans `having_normalization.py` and
     `scope_diagnostics.py`):
     - `having_normalization/`: `aggregates` (389: reading the aggregates
       out of an author expression, their names and signatures, and the
       child walk `grain_pin` and `where_scope_normalization` share),
       `substitution` (122), `promotion` (138: whether promoting an
       aggregate grows the select's grain) and `normalize` (546: the
       `_HavingNormalization` pass);
     - `scope_diagnostics/`: `scopes` (107: the `DerivedValueScope`
       record), `render` (206), `extract` (767: the extractor) and
       `value_warnings` (139). The last is not called `warnings`, which
       would read as the standard library's.

     `verify.py`: 30 and 23 definitions, every one identical.

203. **`prune_sources_for_aggregates` in owned steps (landed).** The
     reference graph's aggregate prune (208 lines) is its grain key
     (`_grain_key`, a closure before), the aggregate sources at the
     target grain or the finer ones every aggregate rolls up from
     (`_aggregate_sources`, `_target_reachable`), the stacked families
     (`_stacked_families`) and the re-inject of an enumerating dimension
     for a kept partial (`_reinject_upgrades`, `_enumerates`,
     `_copy_datasource`).

204. **`Factory.__build_concept` in owned steps (landed).** The method
     (210 lines) stays name-mangled on `Factory`; its steps are its own
     methods: the grain-stable fast path (`_grain_stable_concept`), the
     resolved lineage and grain (`_resolved_lineage`), a lineage that builds
     to another concept (`_renamed_concept`) and the canonical name
     (`_canonical_name`). The fast and slow paths each spelled a
     concept's pseudonyms; both read `_base_pseudonyms`. A boolean or a
     folded CASE's constant lineage (`_constant_lineage`) and the
     aggregate test (`_is_aggregate_lineage`, a closure before) are
     module functions.

205. **`JoinScope.__init__` in owned steps (landed).** The scoped-join
     registries (198 lines) read four closures over the environment; they
     are module functions (`_is_binding_keyed`, `_is_rowset_keyed`,
     `_is_derived_keyed`, `_rowset_outer_pair`). The collapsed-away
     endpoints (`_outer_endpoints`) were collected twice, as
     `scoped_merge_sources` and the pseudonym sources, by one loop: they
     are one set, and the binding-keyed ones are a filter of it. The
     closed pseudonym groups are `_closed_pseudonyms`.

206. **The pins layer's `__init__` in owned steps (landed).**
     `FactoryPins.__init__` (163 lines) adopts the join scope's registries
     (`_adopt_join_scope`) and makes or shares the build caches
     (`_init_build_caches`), in the order it did.

207. **A select's and a multi-select's lineage builds in owned steps
     (landed).** `_build_select_lineage` (139 lines) built two factories
     that differed only in their scope's arguments; both are
     `_select_scope_factory`. The normalization before the build
     (`_normalized_select`), the WHERE-scope twins (`_where_scope_twins`)
     and the selection (`_built_selection`) are steps.
     `_build_multi_select_lineage_once` (113) had the same twin under the
     environment's merges alone (`_env_merge_factory`), and its derived
     outputs and visible outputs are steps.

208. **Three more over 100 lines (landed).** `_build_function` (101):
     the arguments as virtual concepts (`_raw_function_args`), `group` over
     a bare aggregate (`_group_of_aggregate`), the CASE fold
     (`_folded_case`) and one constructor for the three `BuildFunction`
     spellings (`_built_function`). `QueryDatasource.__add__` (130): the
     mergeability checks, the merged datasources and the merged source
     maps. `scope_diagnostics`' `_visit_author` (110): the subquery
     redirect and the record of an author aggregate or window.

209. **A concept's derivation in owned steps (landed).**
     `Concept.calculate_derivation` (111 lines, author and built lineages
     alike) tested `lineage and isinstance(...)` thirteen times. A falsy
     lineage answers first (`CONSTANT` for a constant, else `ROOT`, which
     every arm fell through to), then an ordered class table, then the
     function operator (`_function_derivation`), in the order the chain
     tested them.

210. **A concept's select grain in owned steps (landed).**
     `Concept._get_select_grain_and_keys` (186 lines) is what the
     `Factory` calls to resolve every concept's grain. Each arm of its
     `elif` chain is a step that answers or passes, in order: a lineage
     resolving to the select's grain (`_grain_inherited_lineage`: a bare
     aggregate, a `by`-less wrapper, an argument-less numbering window), a
     window ordered by a bare aggregate, a derived key, and a row-level
     expression's rows (`_basic_row_grain`, with the aggregates' peers in
     `_aggregate_peer_keys`).

     After seams 203 to 210 no function in the query-generation path is
     over 100 lines: the planner, the optimizer, the renderer, the build
     and execute models, the `Factory`, the `trilogy/core` modules
     `query_processor` reads, and the author concept's grain resolution.
     The longest are `internal_ctes` (97) and `_datasource_is_exact_match`
     (96). The functions over 100 lines left in `trilogy/core` and
     `trilogy/dialect` are outside that path: datasource validation
     (`validate_datasource`, 250), the mock dialect's data (`column_values`,
     130), engine construction (`default_engine`, 129) and the
     environment's import handling and advice (seam 211).

     **Gate** (seams 202 to 210 together, against `556feb9`):
     - **Corpus** (206 statements, summary-table aggregates included): 0
       moved.
     - **Suite** (`-n 4`): 62,655 passed, none failed (62,654 on
       `556feb9`). SQL capture against `556feb9`: 88 of 62,916 keys move,
       none in its CTE or join count. All are the README's known noise:
       column and union-arm order under hash seeds (the grain-check laws,
       `test_gcat`'s environment, the script sources),
       `test_input_narrowing`, ephemeral ports (`test_unbuilt_sources`),
       the ingest CLI test's statement set, and dashboard keys one side's
       run did not capture.
     - **Oracle A/B** against `556feb9`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 1,000.
       0 broken, 0 still bad, 0 SQL changed.
     - **Fuzzer:** 540/540.
     - **Definitions:** `verify.py` for seam 202, 53 definitions identical.
     - `mypy trilogy` and `black` are clean. `ruff check` is at the base's
       own 231 (160 `ISC004`, 71 `EXE001`).

211. **The author concept reads no expression class (landed).**
     `models/author.py` (4,017 lines) was one runtime cycle of 40
     definitions (2,832 lines), the shape `build.py` had before seams 198
     and 200: its lower half (`ConceptRef`, `Grain`, `Concept`) read its
     upper half at run time in eleven places. Each is now a question the
     lineage answers, with the default on `ConceptArgs`, or a function
     above the concept:
     - **`Concept.__post_init__`.** It asked whether the lineage was a
       `@fn(...)` marker, an aggregate wrapper with a `by`, or an `ALIAS`
       function. These are `unwrapped` (the wrapper answers its
       `content`), `pinned_grain` (the wrapper answers its `by` as
       addresses) and `alias_arguments` (`Function` answers for `ALIAS`),
       as `BuildConceptArgs.alias_arguments` already does.
     - **`is_aggregate`.** `Concept.calculate_is_aggregate` is gone: a
       function or a wrapper answers `is_aggregate_lineage` from its
       operator.
     - **The select grain.** `get_select_grain_and_keys` and its seam-210
       steps, and `set_select_grain`, are module functions
       (`select_grain_and_keys(concept, ...)`, `set_select_grain`) beside
       the helpers they already called. Their four callers and two tests
       pass the concept. The three copies of the lineage union are one
       alias, `SelectGrainLineage`.
     - **Derivation and granularity.** `calculate_derivation`,
       `calculate_granularity` and `_lineage_has_inline_aggregate` were
       classmethods answering for author and built lineages alike, with
       in-function imports of `build`. They are functions of
       `models/derivation.py`, which imports both models and sits above
       them; the `Factory` and `parsing/common` call them there.
     - **`Grain.__add__`.** It ANDs two where clauses through
       `WhereClause.conjoined`, the construction `build` uses.
       `prepend_where_stage` built the same twin and calls it too.
     - **`Concept.with_filter`.** It built a `FilterItem` and is
       `filtered_concept(concept, condition)`, beside the conditions. Only
       a test called it.

     One upward read stays: a reference into a late-bound struct
     (`ConceptRef.with_reference_replacement`) becomes an `ATTR_ACCESS`
     function. Every container a reference sits in reaches that branch,
     and so does a bare reference that is a custom function's whole body,
     so no owner above the reference sees every case. It imports `Function`
     where it builds one, as `Function.__post_init__` already does
     `BuildConcept`.

     The 40 names fall into the model's own cycles: the concept with its
     reference and grain (3), the boolean expressions (4), and the select
     grain's recursion (4). No SQL moved.

212. **The author model is a package, cut by domain (landed).** Plan
     `author_domains.py` moves `models/author.py` into `models/author/`,
     with an empty `__init__` and no re-exports:
     - `concept` (758): `Concept`, `ConceptRef`, `Grain`, `ConceptArgs`
       and the mixins, `Metadata`, the argument readers and
       `LooseConceptList`;
     - `functions` (943): `Function`, the call marker, the aggregate
       wrapper and its grouping, windows, CASE, `OrderItem` and
       `FilterItem`;
     - `conditions` (857): parentheses, AND/OR, comparisons, BETWEEN,
       WHERE and HAVING, the staged-where folds and `filtered_concept`;
     - `lineage` (587): rowsets, subselects and subqueries, `SelectLineage`
       and the multiselects, derive and align clauses;
     - `select_grain` (674): seam 211's select grain and the aggregate
       readers it walks;
     - `expressions` (177): the `Expr` and `FuncArgs` unions,
       `ReferenceReplacements` and `ArgBinding`;
     - `custom` (186): `CustomFunctionFactory` and `CustomType`.

     The runtime imports run one way: concept, then functions, conditions,
     lineage, expressions, custom; `select_grain` reads the first four. The
     conditions sit above the functions because a row-tuple operand is a
     `Function`, and no function reads a condition at run time.

     Two things a single module had for free are now explicit:
     - **The dataclass deepcopy** is installed per module
       (`install_dataclass_deepcopy` takes the classes a module defines).
       The 47 dataclasses copy as they did, each by the same path.
     - **Pydantic's names.** Pydantic resolves a dataclass's string
       annotations in its own module's globals, and the modules name each
       other only under `TYPE_CHECKING`; a type alias's own strings
       (`CONCRETE_TYPES` names `MapType`) resolve there too. Once every
       model exists, `custom._share_model_names` (the top module) gives
       each model module the package's names, so `TypeAdapter` resolves on
       each of the 47 dataclasses, and the environment's adapters and the
       custom function round trip behave as before.

     `verify.py` finds 102 of 103 definitions AST-identical in exactly one
     module; `ConceptRef` differs only in the module its deferred
     `Function` import names. No module of `models/author/` is over 943
     lines. What is left over 1,000 lines in `models/` is `environment`
     (2,173: imports, the concept dictionary and error advice) and
     `datasource` (1,118: addresses, storage and the `Datasource` the
     `Factory` builds from), not measured here.

     **Gate** (seams 211 and 212 together, against `b702971`):
     - **Corpus** (206 statements, summary-table aggregates included): 0
       SQL moved after each seam. One error message names the class's new
       module (`author.conditions.Comparison`).
     - **Suite** (`-n 4`): 62,755 passed, none failed (62,754 on
       `b702971`). SQL capture against `b702971`: 28 of 63,016 keys move,
       all the README's known noise: column and union-arm order
       (`test_input_narrowing`, `test_gcat`'s environment,
       `test_config_bootstrap`, the script sources), ephemeral ports
       (`test_unbuilt_sources`), the ingest CLI test's statement set and
       dashboard keys one side's run did not capture. Rerun on both sides
       under one `PYTHONHASHSEED`, the gcat, config and dashboard tests move
       0 of 365 keys.
     - **Oracle A/B** against `b702971`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 1,000.
       0 broken, 0 still bad, 0 SQL changed.
     - **Coverage:** the split counts its moved lines as new; tests in
       `tests/core/test_author_models.py` cover the base's untested ones
       the patch check flagged (97.3% of the patch).
     - **Fuzzer:** 540/540.
     - **Definitions:** `verify.py` for seam 212, 102 of 103 identical
       (`ConceptRef`'s deferred import). The deepcopy install set and the
       custom-function round trip match `b702971`.
     - `mypy trilogy` and `black` are clean. `ruff check` is at the base's
       own 231.

213. **The concept dictionary constructs no `Environment` (landed).**
     `models/environment.py` (2,173 lines) was one runtime cycle of its two
     largest classes: `EnvironmentConceptDict` built an
     `Environment(concepts=self)` to derive a dotted name on lookup
     (`signup_date.year`), because `FunctionFactory` takes an environment.
     `core.functions`, which imports both, builds it (`auto_derived_in`),
     and the dictionary reads no environment. The dictionary's import of
     `core.functions` was already deferred; nothing else changed. No SQL
     moved.

214. **The environment model is a package, cut by domain (landed).** Plan
     `environment.py` moves `models/environment.py` into
     `models/environment/`, with an empty `__init__` and no re-exports
     (`trilogy.Environment` and `trilogy.authoring` are the public names):
     - `imports` (262): the import record, the symbols an import merged
       in, a source projected under an alias, the resolvers and
       `EnvironmentConfig`;
     - `concepts` (484): `EnvironmentConceptDict` and the advice an
       undefined name gets;
     - `identity` (147): the structural signatures, and the state a
       duplicate compares against its origin (`DuplicateOrigin`);
     - `cache` (58): the type adapters and the version a cache is good for;
     - `lazy` (75): `LazyEnvironment`.

     All 30 definitions are AST-identical in exactly one module.

215. **`Environment` as a chain of layers over its fields (landed).** As
     `CTE` in seam 197: the fields and the decorator moved to a bottom
     dataclass (`fields.EnvironmentFields`, its own commit), and plan
     `environment_class.py` moved 42 of the class's 45 methods into four
     layers:
     - `definitions.EnvironmentDefinitions` (305): validating a concept,
       adding and removing a datasource, a template or a rowset, freezing;
     - `bindings.EnvironmentBindings` (167): the functional dependencies
       the datasources bind, and a `merge` as a join pair;
     - `builds.EnvironmentBuilds` (179): the environment built for a
       select, as a shared baseline or as a delta, and the build stamp;
     - `importing.EnvironmentImports` (240): merging another environment
       in under an alias.

     `Environment` (380) keeps what constructs one (duplication, the
     cache round trip, `from_file`, `parse`, a file import) and the three
     methods that hand the whole environment to a module above it: the
     `Factory` (`_materialize_factory`) and the related-concept helpers
     (`add_concept`, `remove_concept`). The layers below declare those
     three. `verify_class.py`: 45 methods, none missing; `Environment` and
     `LazyEnvironment` resolve every attribute as before.
     One thing the check cannot see: a dataclass's generated `__init__`
     calls `__post_init__` only if the class holding the fields defines
     one, so the first cut built environments without their working-path
     concept, and one test of 62,779 read it. `EnvironmentFields` has the
     hook the layer overrides, and
     `tests/core/test_environment_models.py` constructs one.

216. **`add_import` in owned steps (landed).** The method was 116 lines,
     the one function over 100 in the package. It is the record
     (`_record_import`), the namespace lineage
     (`_record_namespace_sources`) and one merge per kind of import
     (`_merge_bare_import`, `_merge_projected_import`), each of which ran
     under an `if projection is None` in two places before.

217. **The datasource model is a package (landed).** Plan `datasource.py`
     moves `models/datasource.py` (1,118 lines) into `models/datasource/`:
     `address` (253: the address, a script source's arguments, storage
     options), `freshness` (110: update keys and lag), `columns` (55),
     `template` (229: assertions, a template, and one composed from the
     templates it extends) and `datasource` (530: `Datasource` and the
     environment's dictionary of them). All 32 definitions are
     AST-identical in exactly one module.

218. **What a built condition says is below the models that read it
     (landed).** `models/execute` and `models/build` imported the
     planner's condition libraries inside six functions
     (`CTE.condition_placement`, `filter_case_elided`,
     `QueryDatasource._fold_inferred_nullables`,
     `BuildDatasource._complete_where_pins`, the `Factory`'s WHERE build).
     The libraries read only the built model, so they are its:
     `condition_atoms`, `condition_implication`, `condition_domains`,
     `condition_utility` and `condition_null_proofs` moved from
     `core/processing/` to `models/build/`, and those imports are
     module-level. What made two of them a cycle went the other way:
     - **A source's opaque bindings** (`opaque_binding_addresses`, the one
       reader of a `CTE` or a `QueryDatasource` among the null proofs) is
       `processing/opaque_bindings.py`, with the `ProofSource` union.
     - **`condition_utility.partial_addresses`** had no caller in `trilogy` (only a unit
       test read it) and is deleted with that test.
     - **`propagates_argument_nulls`** read a built concept's lineage from
       `core/functions.py`, above the environment. It is beside the null
       proofs, and the execute model no longer imports the function
       registry.

219. **Functional dependencies are below the models; no model imports
     the planner (landed).** Seam 105 moved the environment's functional
     dependencies below the planner, into `core/processing/`. The built
     grain reads them (`concepts_to_build_grain_concepts`), so they are the
     built model's: `models/build/functional_dependency.py`. That read stays
     deferred, as the model's own recursion (a grain is reduced by the
     dependencies of the environment its concepts are in).
     `tests/core/test_model_layering.py` holds the result: no module under
     `trilogy/core/models` imports `core.processing`, `core.optimizations`
     or `query_processor`, at module level or inside a function.

220. **The function registry is a package (landed).** Plan `functions.py`
     moves `core/functions.py` (2,048 lines) into `core/functions/`:
     `output_types` (329: the type a call returns, read off its
     arguments), `registry` (1,043: `FunctionConfig` and
     `FUNCTION_REGISTRY`, 952 of them the one dictionary literal),
     `families` (147) and `factory` (580: `FunctionFactory`, the purpose a
     call returns, a concept derived from one). The registry's
     completeness check, a module-level loop, is a function called at the
     end of its module. All 49 definitions are AST-identical in exactly
     one module. `Function.with_reference_replacement` imported
     `arg_to_datatype` and `merge_datatypes` through the registry inside
     the method; both are `models/core`'s and are imported at the top.

     **What the model tier still reads above it**, each deferred:
     - `trilogy.parsing.common`, from the author concept's grain
       (`Grain.from_concepts`), the select grain's nested windows and the
       `Factory` (`arbitrary_to_concept`, `generate_concept_name`,
       `row_tuple_function`). The module is 2,302 lines of author-model
       construction filed under the parser, and is the next lead: its
       grain reduction (`concepts_to_grain_concepts_ordered`, 300 lines
       with what it owns) is the author model's own.
     - the `Factory`'s select normalizers (`grain_pin`,
       `having_normalization`, `where_scope_normalization`,
       `average_parts`), which take an `Environment`;
     - `Environment`'s entry points (`parse`, a file import, a persist,
       the related-concept helpers, the merge lint's domain graph);
     - `Address.static_arg_tokens`, which asks the script-source contract
       (`dialect/source_pushdown`) how its arguments travel.

     Not taken: `core/statements/author.py` (1,044 lines, 38 statement
     classes) and `core/validation/datasource.py` (1,016, one entry point
     over ten checks) are the last two modules of `trilogy/core` over
     1,000 lines, neither on the query-generation path.

     **Gate** (seams 213 to 220 together, against `0f3e60e`):
     - **Corpus** (204 statements): 0 SQL moved.
     - **Suite** (`-n 4`): 62,786 passed, none failed (62,777 on
       `0f3e60e`, whose two failures were the run's own: a subprocess test
       in the base worktree imported the branch's tree). SQL capture
       against `0f3e60e`: 15 of 63,047 keys move, all the README's known
       noise: union-arm order (`test_input_narrowing`, a script source's
       joined input), ephemeral ports (`test_unbuilt_sources`), the ingest
       CLI test's statement set, a dashboard key and a config bootstrap
       one side's run did not capture, a staged BigQuery table named for a
       hash of its script's path (the worktree's), and the Rust-binary
       source test, skipped before its example was built.
     - **Oracle A/B** against `0f3e60e`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 1,000.
       0 broken, 0 still bad, 0 SQL changed.
     - **Fuzzer:** 540/540.
     - **Definitions:** every top-level definition AST-identical in
       exactly one module for the three packages (30, 32 and 49);
       `verify_class.py` for seam 215, 45 methods and both classes.
     - **Coverage:** the splits count their moved lines as new;
       `tests/core/test_environment_models.py` covers the base's untested
       ones the patch check would flag, and holds seam 215's hook.
     - `mypy trilogy` and `black` are clean. `ruff check` is at the base's
       own 231.

221. **`parsing/common.py` is concept construction under `trilogy/core`
     (landed, move).** The module (2,302 lines) built author concepts from
     author expressions and was read by the author concept, the select grain,
     the `Factory`, the function registry and the normalizers, each inside a
     function: the model tier's longest read of the parser. It reads an
     `Environment` and a `SelectStatement` only as annotations, so it moves
     as is to `core/construction/concepts.py`, under `from __future__ import
     annotations` with both imported under `TYPE_CHECKING`. Every importer is
     rewritten; `trilogy.authoring` still exports `arbitrary_to_concept`.

222. **Concept construction as owned modules (landed).** Plan
     `construction.py` (`RUNTIME`) cuts the module by the question each part
     answers: `concepts` (439: `arbitrary_to_concept` and the four it
     recurses through, a filter, a window, a navigation window and a
     parenthetical, which never split), `functions` (503: a concept from a
     function, an aggregate, a comparison, a constant or a subselect),
     `nullability` (294), `parents` (159: what a derived concept reads, and
     the purpose and keys that gives it), `windows` (136: a window's order
     keys, numbering and frame grain), `arguments` (107: a function's
     arguments made references, the function registry's recursion into
     construction) and `selects` (202: an align, a union column, a derive
     item). All 70 definitions are AST-identical in exactly one module.

223. **The author grain reduction is the author model's (landed).**
     `concepts_to_grain_concepts_ordered` and what it owns (relevance,
     each concept's contribution, the binding minimization: 451 lines) and
     the walks over an expression's nested windows (133) read only the
     author model, so they are `models/author/grain_reduction` and
     `models/author/nested_windows`. `Grain.from_concepts` reads the
     reduction inside the method, as the model's own recursion (the
     reduction reads concepts); `select_grain` imports the nested windows
     at module level.

224. **A virtual concept's name and the membership rewrites are the author
     model's (landed).** `generate_concept_name` (`models/author/naming`)
     and `row_tuple_function`, the composite and subquery membership
     rewrites and `like_or_equality` (`models/author/membership`) read only
     author expressions. The `Factory`, the WHERE-scope and the HAVING
     normalizers import them at module level, so the model tier's reads of
     the parser's module fall from six in-function sites to three, all
     `arbitrary_to_concept` (the `Factory` building a select's synthetic
     concepts), plus the registry's `process_function_args`.

225. **`function_to_concept` in owned steps (landed).** 142 lines, the one
     function over 100 in construction: the self-rename check
     (`_reject_self_rename`), the key grain (`_function_key_grain`), the
     purpose (`_function_purpose`) and the derivation with its granularity
     (`_function_derivation`). The two `Concept` constructions that differed
     only in passing `grain` are one, passing `None`, the field's default.

226. **Harvest: construction's `Expr` union (landed).** A ten-line union
     nothing read; the author model's `expressions.Expr` is the one in use.

227. **The select finalizer is a package (landed).** Plan
     `select_finalize.py` moves `parsing/v2/select_finalize.py` (1,717
     lines) into `select_finalize/`: `finalize` (the two entry points and
     the grain), `undefined` (collecting and raising undefined references),
     `aliases` (the output rename map every clause check reads), `clauses`
     (the WHERE, HAVING and ORDER BY checks and the substitutions of an
     expression by the output that computes it) and `grouping` (a grouping
     spec carried to the outputs that read it). All 53 definitions are
     AST-identical in exactly one module.

228. **`finalize_select_statement` in owned steps (landed).** 141 lines: a
     computed output (`_finalize_transform`: its undefined arguments, the
     self-reference check, the `select_as_definition` record, the select
     grain pin) and a referenced one (`_finalize_reference`), with the
     duplicate-output check, which both raised in the same words, once.

229. **`_validate_syntax` in owned steps (landed).** 105 lines, one step per
     clause: the WHERE's late references (`_resolve_where_refs`), a scalar
     select's WHERE on its own aggregate
     (`_reject_scalar_where_local_aggregate`), the HAVING
     (`_validate_having`) and the ORDER BY (`_validate_order_by`).

230. **`multi_select_statement` in owned steps (landed).** 163 lines: the
     clause nodes (`_multiselect_nodes`), the two output-name checks, the
     lineage and a derive item's concept.

231. **`rowset_to_concepts_v2` in owned steps (landed).** 118 lines: the
     rowset lineage stamp, the rowset's identity in its own output space
     (`_rowset_identity`) and each column regrained into it
     (`_regrain_rowset_column`).

232. **`concept_derivation` in owned steps (landed).** 124 lines: the name,
     namespace and keys a derivation declares, an expression's concept with
     its declared purpose and keys, a rename's, and the error for neither.

233. **`_lower_set_op` in owned steps (landed).** 125 lines: the arm and
     signature nodes, the arms hydrated in their alias scopes, the width
     check, the align clause and the output concepts. The rowset name is
     read once, before the arms hydrate, as before.

234. **`trilogy/core` imports only the parser's leaves (landed).**
     `tests/core/test_model_layering.py` holds two more facts: no module of
     `trilogy/core` imports `trilogy.parsing` but its leaves (`helpers`'
     source-position protocol, `exceptions`, and `render`, the author
     model's text form), and no model loads `core.construction` at module
     level.

235. **The undefined-name advice in owned steps (landed).**
     `EnvironmentConceptDict._find_similar_concepts` (113 lines, with a
     nested function) is the suggestion pool and one function per kind of
     match (a partial path, a same-namespace near miss, an exact leaf),
     each module-level.

     **What the model tier still reads above it**, each deferred: the
     `Factory`'s `arbitrary_to_concept` (three sites) and select
     normalizers, the function registry's `process_function_args` (the
     construction's own recursion through `FunctionFactory`),
     `Environment`'s entry points and `Address.static_arg_tokens`, as seam
     220 listed. No function on the query path in `trilogy/core`, and none
     of the parser's concept, select, rowset and set-op rules, is over 100
     lines; the longest left in `trilogy/parsing/v2` are the datasource
     declaration's rule (`datasource_node`, 299), the import service and the
     two backends' error diagnosis.

     Not taken: `parsing/render.py` (2,203 lines) is one `Renderer` whose
     93 `singledispatchmethod` registrations cannot leave its class body
     (README, "What cannot move"); it is the author model's text form, not
     query generation.

     **Gate** (seams 221 to 235 together, against `08704f5`):
     - **Corpus** (208 statements): 0 SQL moved, after each seam.
     - **Suite** (`-n 4`): 63,102 passed, none failed (63,099 on
       `08704f5`; the three more are seam 234's layering tests). SQL
       capture against `08704f5`: 114 of 63,363 keys move, all the README's
       known noise: the dashboard's statement count (51), the grain check's
       column order (40 in `test_validation_laws`, 3 in
       `test_fixed_value_lifecycle_laws`, which two hash seeds on one tree
       move too, now on the README's list), union-arm order
       (`test_input_narrowing`, 10), ephemeral ports
       (`test_unbuilt_sources`, 4), the CLI tests' statement sets, a
       composite-grain mock, `test_gcat`'s validation query, and the
       Rust-binary source test, skipped before its example was built.
     - **Oracle A/B** against `08704f5`: 6 families (`first`, `spellings`,
       `joins`, `rowsets`, `filters`, `compositions`), seeds 0 to 1,000.
       0 broken, 0 still bad, 0 SQL changed.
     - **Fuzzer:** 540/540.
     - **Definitions:** every top-level definition AST-identical in
       exactly one module for both splits (70 and 53).
     - **Coverage:** the splits count their moved lines as new;
       `tests/core/test_construction_units.py` and
       `tests/parsing/test_select_finalize_undefined.py` cover the base's
       untested ones the patch check flagged (the undefined-reference
       reports, the null proofs' and the grain reduction's edge branches).
     - `mypy trilogy` and `black` are clean; `ruff check` finds nothing in
       the files this changes.

236. **The datasource declaration in owned steps (landed).**
     `datasource_node` (299 lines, the parser's longest rule) is the
     declared keywords (`_declared_as`), the declaration as written
     (`_authored_template`: each clause applied onto a
     `DatasourceTemplate` by `_apply_clause`, so the fourteen locals the rule
     carried are the template's own fields), the composition with what it
     extends (`_composed_template`), and one check per clause family:
     `_validate_template`, `_validate_lag`, `_validate_refresh`,
     `_validate_clauses` (WHERE, address arguments, assertions, ORDER BY,
     storage) and `_validate_partial_clauses`, with the `~col` capture and
     the table-level stamp in `_stamp_partial`. The second block of locals,
     re-read from the composed template, is gone: the steps read it.

237. **An environment's render in owned steps (landed).** The
     `Renderer`'s `Environment` registration (146 lines) is what each
     concept is declared as (`_concept_groups`, with `_declared_here` holding
     the skip rules), the property blocks under their anchoring key
     (`_property_blocks_by_anchor`) and one method per section; the
     `Function` registration (105) moves its three indented forms (`case`,
     simple `case`, `struct`) to methods. The sections render in the order
     they did, so the renderer's indentation state sees the same calls.

238. **The backends' error diagnosis in owned steps (landed).**
     `_handle_unexpected_token` (lark, 172 lines) and `_diagnose_pest_error`
     (pest, 170) are each an ordered chain of `_diagnose_*` steps returning
     an `InvalidSyntaxException` or `None`; the plain `(text, pos)` detectors
     sit in ordered `(code, detector)` tables walked by `_first_detected`.
     Every code is tried in the order it was. The longest step is 17 lines.

239. **An import's hydration in owned steps (landed).**
     `ImportHydrationService.execute` (185 lines) resolves the source
     (`_ImportSource`), returns a stub for a cycle or the depth cap
     (`_stub_import`), then reuses a local result, adopts a stored one or
     parses fresh (`_parse_fresh`, `_parse_child`), recording deps and taint
     in the parent frame. Environment mutation, cache writes and store fills
     run in the order they did.

240. **A datasource's validation in owned steps (landed).**
     `validate_datasource` (250 lines) is the grain test, the type sample
     (`_sample_types`, a `_TypeSample` or the failed `valid_sql` test), the
     type and null failures and the declared checks, each a function. Two
     `exec` guards that the no-executor return above them made dead are
     gone.

241. **Validation is the execution layer's; `trilogy/core` runs no
     executor (landed, move).** `core/validation` imported `Executor` from
     the top-level package at module level: it validates a model by running
     queries, so it is `trilogy/execution/validation` (its tests
     `tests/execution/validation`). The deployment environment's address
     rename and its inverse (`apply_env_prefix`, `strip_env_prefix`) are
     pure string functions the model fingerprint reads, so they are
     `models/datasource/env_prefix` and the fingerprint imports them at
     module level. `tests/core/test_model_layering.py` holds the fact: no
     module of `trilogy/core` imports `trilogy.execution` or
     `trilogy.executor` outside `TYPE_CHECKING`.

     What `trilogy/core` still reads above it, each named: the optimizer's
     three render probes (`fold_growth`, `render_cte_used_map`,
     `consumed_parent_column`, each a throwaway `BaseDialect`), the plan
     trace's display renderer, `Address.static_arg_tokens`
     (`dialect.source_pushdown`, the IO contract's spelling) and
     `Environment`'s parse entry points.

242. **The planner's 84-to-100 tier in owned steps (landed).** Nine:
     `StrategyNode._resolve` (87: the nullable, partial and rollup stamps),
     `materialized_root_addresses` (87: direct roots, rolled-up roots) and
     `_candidate_root` (84: an unnest root, a read as-is, finer rollup
     sources), `_concept_sets` (86: a capability pass and an input pass over
     one `_PassBasis`), `_final_assembly` (86: the built filter reads and
     the final join), `_staged_precondition_placements` (86: a stage's hosts
     and a host's preconditions), `_barrier_placement` (85: the rowset
     boundaries and the three tests `past` is built from),
     `_synthetic_dimension_regraft_parent` (84) and `decide_heal` (84: the
     healed spans and binding). Each is at most 59 lines with its steps,
     about half of the two longest their docstrings.

243. **The optimizer's, the execute models' and the graph's 84-to-100 tier
     in owned steps (landed).** `RecursiveCTE.internal_ctes` (97: the
     recursive function, the top and bottom CTEs) and
     `generate_loop_functions` (86: the two join gates are one
     `_join_gate`), `_push_having_into_group_parent` (86),
     `SemiJoinPushdown._apply` (85: the probe keys and the new semi join),
     `QueryDatasource._compute_identifier` (84: one method per suffix) and
     `__add__` (78), `_datasource_is_exact_match` (96: the unscoped and
     scoped cases, the aggregate filter rule; the property-of-key grain test
     it shared with `datasource_has_filter_sensitive_aggregate` is one
     `_reached_through_grain`), `generate_adhoc_graph` (94) and
     `add_concept` (76). `render_expr`'s 37-member parameter union is a
     module alias (`RenderableExpr`); its body was already delegated.

244. **The author tier's 84-to-100 functions in owned steps (landed).**
     Ten: the select finalizer's `_apply_grouping_to_passthroughs` (97) and
     `_validate_having_aggregates_match_select` (88),
     `SelectStatement.validate_syntax` (91: its two aggregate-lineage raises,
     disjoint types with one message, are one `_is_aggregate_lineage`),
     `structural_domain_edge` (87: a rowset's edge), the WHERE-scope
     normalizer's entry (85), the HAVING substitution's condition tree (85:
     a function's and a window's), `union_item_to_concept` (85: the output
     type and the lineage), `_navigation_window_to_concept` (85), the scope
     diagnostics' `extract` (84: the WHERE split and its gates) and
     `is_scalar_condition` (84: its element union a module alias). Each is
     at most 58 lines.

     **Length cutoff: 100 lines.** A function over 100 lines on the query
     path is a lead; one under it is not. The 84-to-100 tier above was taken
     while the cutoff was unsettled; the 75-to-84 tier (about 60 functions)
     is not a target, and no seam splits for length below 100.

     **What is left.** No function in `trilogy/core`, `trilogy/parsing` or
     the dialects' query rendering is over 100 lines. The two over 100 in
     `trilogy/dialect` are the mock dialect's value generator and the
     engine enum's default table; the rest of the 100-line tier is the CLI
     (`trilogy/scripts`) and the state store, which are not query
     generation. Two leads remain, neither a move:
     - **Seam 1's last clauses** (`fed_gate`, `_lookup_spans`,
       `_slice_scope`, about 40 lines): a redesign of extension rows as a
       first-class row source.
     - **The optimizer's render probes** (seam 241): `fold_growth`,
       `render_cte_used_map` and `consumed_parent_column` each build a
       throwaway `BaseDialect`; retiring them needs the dialect's renderer
       passed down or a renderer below the dialect. Seam 245 took it.
     The other upward reads seam 241 names (the plan trace's display
     renderer, `Address.static_arg_tokens`, `Environment`'s parse entry
     points) are entry points or debug tooling, kept as they are.

     **Gate** (seams 236 to 244 together, against `fb80b67`):
     - **Corpus** (208 statements): 0 SQL moved.
     - **Suite** (`-n 4`): 63,133 passed, none failed (63,102 on the
       base; the rest are the new layering, diagnosis, validator and
       rowset tests).
     - **Fuzzer:** 540/540.
     - `mypy trilogy` and `black` are clean. `ruff check .` is clean under
       ruff 0.17.8 (now the floor in `requirements-test.txt`): the base's 232
       findings outside `trilogy/` (161 ISC004 tuples of implicitly joined
       strings, now parenthesized, and 71 EXE001 scripts with a shebang, now
       executable) are fixed.

245. **The optimizer's render probes in one module (landed; the read
     kept).** `fold_growth`, `render_cte_used_map` and
     `consumed_parent_column` answer questions only a CTE's SQL answers (the
     parent columns a render consumes, what a column renders to, how much a
     fold repeats). They lived in `optimizations/utils` and `fold_size`, each
     with its own in-function `BaseDialect` import; they are now
     `optimizations/render_probe`, which builds the probe dialect in one
     place, and `tests/core/test_model_layering.py` holds that no other
     optimizer module imports `trilogy.dialect`.

     Neither retirement seam 244 named holds up:
     - **The dialect's renderer passed down** would make a planning decision
       depend on the engine: the quote character the bare-reference test
       matches and the expression lengths `fold_growth_budget` is weighed
       against are each engine's own, and the corpus renders DuckDB alone,
       so it could not show which other dialects' SQL would move. Nor is a
       dialect always there: `Environment`'s persist path, the AI
       conversation and 96 call sites in tests and scripts reach the query
       processor without one.
     - **A renderer below the dialect** is the base dialect's concept and CTE
       rendering, the bulk of `trilogy/dialect`; a structural walk in its
       place would have to follow every alias, lineage and pseudonym chain the
       render follows, which is what the probes exist to avoid predicting.

     So the read stays, named and in one module, like the plan trace's
     display renderer. **Gate** (against `4e9e0d2`): corpus 204 statements,
     0 moved; suite (`-n 4`) 64,159 passed, none failed.

246. **Seam 1's three clauses, re-ablated after seams 118 to 245
     (measured, not landed).** Each clause was cut alone at `7504038` and
     the whole suite run with `-p sqlcap` (`-n 4`; base 64,159 passed). Every
     one still fails rows or grows plans `main` answers, as seam 117 found:
     - **`fed_gate`** (gate never kept): 5 row pins fail, the seam-116
       statements among them (`where order_id is null select
       count(customer_id) as n` raises again), and 8 tests' plans grow, among them
       TPC-H 22 (2 CTEs to 5, 2 joins to 3, past its SQL-size budget) and
       `test_scalar_aggregate_over_region` (2 CTEs to 5). The padded plan is
       the one that applies the absence atom before a statement-wide value
       the region's rows feed, and the smaller one beside it.
     - **`_lookup_spans`** (no lookup spans): 3 row pins fail
       (`test_completion_owner.py`, `test_completion_lookup_owner.py`), and
       24 tests' plans grow by a CTE and a join or more: the soundness laws'
       mixed-atom and padded-model plans, and the tree-reporting build
       fixture (11 CTEs to 12).
     - **`_slice_scope`** (the slice sourced under the parent's scope
       alone): 9 row failures, seven `test_an_unflown_tail_adds_no_flight_values`
       seeds and two discovery pins (`test_a_narrowing_that_widens_a_consumer_is_backed_out`,
       `test_a_witness_own_partial_binding_pads_its_region`); 6 tests' plans
       grow and 8 shrink.

     The other failures in the ablated trees are the worktrees', not the
     cuts': `tests/scripts/test_dependency.py`'s two path-case tests fail in
     any worktree, and the `_slice_scope` tree had no generated TPC-DS
     schema (121 fixture errors, `memory/schema.sql`).

     So none of the three is a harvest. Each says when the padded rows, or
     a parent's own, are the cheaper or the only right source, which is the
     question the redesign would have to answer for itself; a cut needs that
     rule first, and seams 116 and 117 measured the candidates for
     `fed_gate`.

## Gate used

```
python local_scripts/sql_ab/corpus_sql.py <out.json> "tests/modeling/**/*.preql" "tests/engine/**/*.preql" "tests/complex/**/*.preql" "tests/discovery/**/*.preql"
python local_scripts/sql_ab/sqldiff.py base.json new.json --show 40
python -m local_scripts.fuzzer
python -m pytest tests -m "not adventureworks_execution and not clickhouse_server and not bigquery_execution and not cloud_live"
```

The corpus misses `tests/modeling/tpc_ds_duckdb/aggregates/` and every shape
only a unit test builds; the register above is the list of sites that
difference hid.

A corpus-only gate is not enough: it missed two keyless-join-guard raises the
full suite caught. Neither corpus nor suite draws a union-TVF arm whose key
has an optional (`?`) binder elsewhere in the model; the fuzzer does, and one
change shipped a silent cross join through a byte-identical corpus and a
green suite. A change to what the planner joins also runs
`python -m local_scripts.oracle_sweep ab --seeds 0:1000 --base <sha>`.

## Closed: do not re-chase

Verified during this audit and the 2026-08 pass before it, kept here so the
next pass does not re-open them. That pass's tracker
(`docs/handoff_query_generation_simplification.md`, sections 1 to 5) is in git
history.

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
  suite it fires twice, both on hand-built CTEs (the tracker's 2.1). An EQUAL
  key is one identity, not one value set: no rowset boundary proves it
  complete (seam 41's tied ranks).
