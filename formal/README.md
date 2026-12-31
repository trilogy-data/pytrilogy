# Formal semantics (Lean 4)

A small, dependency-free Lean 4 model of the Trilogy rules that decide
*which rows* a query returns: condition logic, WHERE / staged `then where` /
HAVING, aggregates over partitions, the "no intrinsic rows" set semantics,
grain, `~` padding with the grain pin, and which datasources may answer a
query. Every theorem is checked; there is no `sorry`.

```bash
cd formal
lake build        # elan installs the pinned toolchain from lean-toolchain
```

A clean build is under a minute. A proof by exhaustion over a bounded domain
(the ones under `set_option maxRecDepth`) is closed with `decide +kernel`:
plain `decide` evaluates the proposition in the elaborator and then again in
the kernel, which doubled the build. It is the same kernel check and adds no
axiom.

## How it is used

The model is the oracle for the fuzzer's `law` family
(`local_scripts/fuzzer/laws.py`). A theorem that two query shapes agree
becomes a case pairing two Trilogy programs. The runner compiles both and
compares rows (`FuzzCase.twin_trilogy`), so no hand-written SQL oracle is
needed, and the random datasets (`--random-datasets`) widen every law for
free. A theorem that two shapes *disagree*, or that two rules conflict, records
a design decision or a bug.

| Module | Rules | Laws exercised |
|---|---|---|
| `Logic.lean` | Kleene `and`/`or`, two-valued `not` | commutativity, De Morgan, double negation, excluded middle, `true` identity |
| `Agg.lean` | filters, `x ? p`, per-key partitions | count split over `not`, inclusion-exclusion, filtered agg = WHERE, grand/rollup totals, `max = -min(-x)` |
| `Staged.lean` | flat WHERE, `then where`, HAVING; a WHERE drops rows before a window reads them | row stage folds, staged = inline filter (2 and 3 stages), flat WHERE aggregate = membership, HAVING = outer WHERE; a flat WHERE over a window (lag, lead, a CASE over a lag, a partitioned lag, beside a row filter, rank) = the window over a rowset of the gated rows (`Where.window_reads_kept_rows`), HAVING over a window = an outer WHERE over it (`Where.having_window_is_outer_where`); `Where.lag_where_recomputes_having_does_not` records that the two differ |
| `Rows.lean` | distinct tuples, grain | keyed rowset keeps rows, filter pushdown through a rowset, `distinct = group`, FD extension, window = `by`, sibling aggregates; a stream paired with a copy of itself on its rows' identity is itself (`Rows.identity_pair_exact`), and on a coarser key squares each group (`Rows.coarse_pair_squares`) |
| `Domain.lean` | `~` padding, grain pin, reads elected together | materialization invariance, pin vs stored column, pin is projection-invariant (a window beside it included), `sum(coalesce)`; reads applied in order stay acyclic |
| `Sourcing.lean` | `complete where` arms, partition unions, the cell checker | a partition family unions back to the table (split, point, bool, `is null` arm, NULL-rejecting gate, a redundant copy of an arm), an arm answers under an implying WHERE, summary table = computed aggregate |
| `Rollup.lean` | a summary re-aggregated to a coarser grain under a WHERE; a query's own GROUP BY re-aggregated to its coarser grains | `sum`, `count`, `min` and `max` (so `bool_and`/`bool_or`) roll up exactly under any filter and target their grain determines, the grand total's count coalesced over no rows, a re-aggregated partial is itself a partial (so a chain of grains reads the rows once), a finer filter, a fanned-out partial's re-sum, `count_distinct` and `avg` cannot, but `avg` is the guarded quotient of a stored `sum` and `count`, and a stored column answers only an aggregate of its own argument, a filter on a stored group value is a filter on the summary key (`group_value_filter_exact`), also grouped by a dimension's column keyed on the grain (`group_value_filter_joined_exact`), and a filter on a group value at a coarser grain is the re-sum of the summary rows sharing its key, never a row's own partial, at the summary's own grain too (`coarse_group_value_filter_exact`, `coarse_gate_on_partial_misfilters`, `coarse_gate_at_summary_grain`), and so is a gate grouped by a dimension's column, computed by that column and joined back on its whole grain (`dimension_gate_exact`, `dimension_gate_by_its_key_misfilters`, `gate_joined_on_part_of_its_grain_misfilters`), and re-summed at its own key, never the target's (`gate_resummed_at_target_misfilters`), a re-sum beside the rows holding its partials is joined to them on the group key, never on the partial (`resum_lookup_exact`, `partial_is_not_a_key`), and a grain column's distinct values are the summary's (`count_distinct_grain_column_exact`) ; the WHERE filters every scan of the select's rows, a base-row total beside a summary-served aggregate included (`Rollup.where_filters_every_scan`), and a dimension's column filters every scan of its key (`Rollup.dimension_column_filters_every_scan`); a gate is re-summed at its own grain before it filters, never at the select's (`Rollup.gate_partial_resummed_off_its_grain`); a re-sum of stored partials reads no rows finer than them (`Rollup.resum_beside_finer_rows_multiplies`); a total over every row is rolled up from the summary beside any row atom (`Rollup.total_gate_from_summary`); a grain spelled through a rename is the grain it names, never a coarser partial of it (`Rollup.renamed_grain_same_groups`); a summary-rolled root the WHERE filters below its grain shares the scan that applies the WHERE (`Rollup.split_scan_reads_every_row`); groups of aggregates are acyclic only as wholes, so two that read each other through a re-aggregated partial split by depth (`Rollup.merged_groups_read_each_other`, `Rollup.split_groups_acyclic`); an aggregate coarser than the summary's rows is re-summed at its own grain and joined back on it (`Rollup.coarse_resum_joined_on_its_grain`, `Rollup.coarse_read_at_row_grain_misreads`), under a WHERE of columns its keys determine too (`Rollup.group_filter_commutes_with_resum`); a key predicate on the summary keeps exactly the keys a kept row has (`Rollup.key_filter_is_semijoin`), so a filtered row scan beside a summary carrying the same atoms is a passenger (`Rollup.filtered_passenger_multiplies`); an aggregate by a property of the row key is the re-sum of the summary's partials by it (`Rollup.property_resum_exact`), and one mixing a row key in pairs the rows on the property alone (`Rollup.mixed_grain_pairs_on_property`) (checked by `tests/discovery/test_sweep_390k_shapes.py`, `tests/discovery/test_sweep_270k_shapes.py`, `tests/discovery/test_sweep_210k_shapes.py`, `tests/discovery/test_sweep_150k_shapes.py`, `tests/discovery/test_rollup_resolution_laws.py`, `tests/discovery/test_spellings_60k_gates.py`, `tests/discovery/test_total_summary_reads.py`) |
| `Assert.lean` | datasource `assert` / `prior(...)` build checks: the outer join of the two sides, the edge rules, substitution into the constant check | the check is the documented rule on every group of either side, given every name substituted, exact literals and a driver-independent TRUE; a vanished group fails, a NULL key matches by identity (checked by `tests/execution/test_assertion_laws.py`) |
| `Functions.lean` | scalar functions as rendered per dialect: `/`, casts to an integer, `date_diff`, `week`, `day_of_week` | true division (a materialized quotient reads back), a cast is `round`, `date_diff` counts boundaries so it adds along a chain, `week` is ISO and `day_of_week` is 1 on Sunday on every dialect; ClickHouse's `sign(x) * floor(abs(x) + 0.5)` is `round` (`sign_round_is_round`), and its Monday-boundary `week` is not whole spans (`monday_boundaries_is_not_week_diff`) (checked by `tests/core/test_function_laws.py` on DuckDB, SQLite and ClickHouse) |
| `Cost.lean` | which answering datasource is read: a `complete where` arm stored at a grain | a source whose arm implies another's and whose grain is coarser stores no more rows on any data, a filtered table and a complete summary have no order by what they store but do by what they read: under a WHERE implying the table's arm, the coarser source applying it reads no more rows (`Cost.filtered_dominated_le`, `Cost.filtered_summary_strict`), a partial summary answers exactly under an implying WHERE and loses rows under any other, a pin to values in `S` implies `x in S` (checked by `tests/discovery/test_cheapest_source_laws.py`) |
| `Stack.lean` | a partition family stacked into one source: value-set arms, summaries stacked at their grain | `x in S` is the disjunction of `x = a` over `S`, so the cell checker covers families mixing `=` and `in` arms, a per-value arm choice can count a value twice, stacked summaries are exact and repeat no grain value when the grain determines each arm, and repeat one when it does not (checked by `tests/discovery/test_partition_family_laws.py`) |
| `Freshness.lean` | watermarks, the stale verdict, the incremental refresh | verdict = refresh has a row to write, incremental = rebuild under strict arrivals (checked by `tests/execution/state/test_freshness_laws.py`, not the query fuzzer) |
| `StateMerge.lean` | partition deltas folded into a state snapshot | disjoint overlays commute, replay is a no-op, newest claim wins as a semilattice join, the per-slice count adjustment (checked by `tests/execution/state/test_merge_laws.py`) |
| `NullReject.lean` | the null-rejection walk, membership, outer-join upgrade, nullability inference | a proved column is non-null on every kept row, a proof on a column read off the padded side turns a left join inner, a derived column is judged by its lineage, strict and total functions; a zero divisor is NULL, so `/` is strict and total only by a nonzero literal (`guarded_div_strict`, `literal_divisor_total`), and a persisted copy that declares nullable every column its write may hold NULL in reads back exactly under `is not null` (`inferred_copy_sound`); a gate holding on NULL, read off the side it already filtered and outer-joined, passes the padding (`gated_side_padding_passes_gate`), a constant or a literal `in` OR'd with `is null` names no side the WHERE's population (`constant_names_no_population`, `literal_in_or_null_keeps_padding`), and a WHERE a grouping host applied is not restated at FINAL beside a lookup the host's grain determines, where it reads the other family's column off a padded side (`keep_idem`, `final_restate_reads_padding`), and a set feeds no rows: it is the values of its own rows, not of rows joined to them, and its condition proves nothing of the rows it gates (`joined_set_loses_member`, `set_condition_proves_no_row`) (checked by `tests/optimization/test_null_rejection_laws.py`, `tests/discovery/test_sweep_expr_200k_shapes.py`, `tests/core/test_null_function_conformance.py` and `tests/core/test_null_division_laws.py` on DuckDB, SQLite and ClickHouse, `tests/discovery/test_two_family_set_laws.py`, and `tests/discovery/test_sweep_round_598_shapes.py` to `test_sweep_round_600_shapes.py`) |
| `Validate.lean` | datasource validation: nullability, declared ranges, grain, complete bindings, `unique` properties, `complete where` containment | each check fails exactly when the claim the planner trusts fails, under Kleene WHERE and GROUP BY's NULL grouping (checked by `tests/execution/validation/test_validation_laws.py` and `tests/execution/validation/test_type_conformance.py`) |
| `Fixpoint.lean` | the optimizer driver's repeat-until-quiet passes; the WHERE-atom contract between fact removers (`StripRedundantNotNull`) and every other phase | under the contract a fact remover never changes the plan after its first run, so it cannot take part in a cycle; pushdown before its gate broke the contract and cycled (checked on every phase of every planned query in the test suite: `atom_contract.contract_violations`, and by `tests/optimization/test_fixpoint_contract_laws.py`) |
| `Rewrite.lean` | optimizer rules as rewrites of joined rows: the NOT NULL strip, outer-join upgrades, predicate pushdown and its removal, an identity GROUP BY, a matched outer join, an existence fold, a semi-join into an aggregate; a value a partial scan computes; a WHERE over an aggregate decided through a join; the per-query `~` heal; a FULL join beside a `~` subset; a row-level filter argument beside a gate; a filtered value at its keys' grain; a HAVING alias | each rule keeps the rows under the guard it checks (`strip_sound`, `full_to_left`, `left_to_inner`, `or_forces_side`, `push_inner`, `push_preserved`, `push_padded`, `remove_inner`, `push_group_key`, `push_window_partition`, `identity_group_exact`, `merged_group_sum_exact`, `matched_left_is_inner`, `existence_fold_exact`, `semi_join_exact`), with a counterexample per guard; a strict value pads as computed (`pad_strict`), a null-sensitive one does not; an atom false on an empty group is decided by the groups it kept (`kept_exact`), `count = 0` is not; a FULL to a `~` side whose rows all match is the LEFT join (`subset_full_is_left`), and a proof on the key forces no `~` lookup (`key_proof_keeps_lookup_gap`); a row-level argument joins on the key its row determines (`keyed_arg_exact`); a membership moved to a WHERE is read against its set, never the rows it passed through (`moved_membership_reads_its_set`); a read rerouted to a parent shows the column there even if a pass hid it (`carry_shows`, `carry_old_reads_hidden`) (checked by `tests/optimization/test_rule_soundness_laws.py` against a pre-joined twin and with each rule disabled, and `tests/dialect/test_having_alias_shadowing.py`) |
| `Unnest.lean` | filtering rows by the elements of an unnested list: the padded expansion, the kept rows, aggregates over them, how the elements pair with the rows they expand | a WHERE on an element keeps a row iff a padded element passes, a disjunct over the row alone keeps it whatever its list holds, an aggregate reads each kept row once, a filter keeps a sub-multiset of the expansion, pairing on the grouping key or on nothing overcounts, the key an element is merged into pads a member no list names (checked by `tests/unnest/test_unnest_filter_laws.py`) |
| `Binding.lean` | datasource bindings as functional dependencies: row determinants, the closure over every table's bindings, `row_keys`, the cross-table binding check | a table unique on its grain satisfies its own bindings, the closure is sound when every binding holds, one table's binding can break on another's rows, stacked arms are unique on grain plus discriminator and not on grain alone, a grainless table determines nothing (checked by `tests/core/test_binding_fd_laws.py` and `tests/execution/validation/test_validation_laws.py`) |
| `Cover.lean` | which queries a count summary covers: targets and conditions that are functions of its key, filtered and distinct counts, totals beside a target, existence, relations keyed on the grain | a target is any function of the key under any spelling (a rename, a scalar of a stored column, a column listed twice), `count(x ? c)` is the re-sum of the groups `c` keeps, and `sum`/`min`/`max(x ? c)` the re-aggregate of `agg(x) by G, cols(c)` over them (`filtered_sum_exact`, `filtered_min_exact`, `filtered_max_exact`), which needs the count's `coalesce` (`uncoalesced_case_count_null`) and the condition's columns in the partial's key (`partial_off_condition_misreads`), or joined onto the summary's rows by a functional lookup before any re-sum that drops their key (`joined_case_exact`, `resum_then_case_exact`; `joined_fanout_double_counts`, `case_above_coarser_grouping_misreads`), in either spelling `agg(x ? c)` or `agg(case when c then x end)`, `count_distinct(k)` is `count(k)` where every row holds its own `k`, a total and a per-target count are independent re-sums, a complete summary proves which key values exist, a count by a value the key relates to re-sums the related groups, which is the summary over the DISTINCT `(key, value)` pairs (`distinct_pairs_resum_exact`, `relation_resum_count_exact`), and re-summing relation pairs double counts, including the pairs a list repeating a value expands to (`collapsed_fanout_double_counts`, `repeated_element_counts_once`), which a list declared `::unique` cannot do (`unique_list_pairs_are_distinct`); at the summary's own grain `agg(x ? c)` is the CASE over its one partial, never the stored column (`filtered_own_grain_exact`, `unfiltered_own_grain_misreads`), and a partial beside columns its grain determines is read once per group (`determined_column_adds_no_row`, `undetermined_column_repeats_a_group`); a WHERE of key atoms and gates on stored aggregates under `and`/`or`/`not` is a key predicate the summary evaluates itself, so every stored aggregate rolls up under it (`Cond.summary_reads_rows`, `gated_where_exact`; `finer_atom_is_not_a_key_predicate`) (checked by `tests/discovery/test_summary_cover_laws.py`, `tests/discovery/test_summary_satisfaction_laws.py` on the oracle sweep's random selects, `tests/discovery/test_filtered_rollup_laws.py`, `tests/discovery/test_relation_rollup_laws.py` and the grouped cases of `tests/unnest/test_unnest_filter_laws.py`) |
| `SelectGrain.lean` | an aggregate with no `by` against one `by` fixed keys, wherever it appears | an unspecified aggregate is the aggregate `by` the select's raw grain (`bare_is_select_grain`), so it and any scalar over it are functions of that grain (`bare_on_grain`, `bare_expression_on_grain`), and in a select with no keys it is the total (`bare_empty_grain_is_total`); one `by` fixed keys is the same in every select (`specified_ignores_select`); a grain holding a window's partition reads the partition's rows alone (`bare_within_partition`); pinning a window's order aggregate to its first argument or to the tuple it ranks gives another value (`first_argument_pin_misreads`, `window_tuple_pin_misreads`), and so does building a membership's member at the select grain (`membership_pin_misreads`); a property selected beside its key is read with the key (`property_with_its_key_exact`), never off a group without it (`property_without_its_key_misjoins`), nor off rows wrapped short of the key they pair on (`wrap_without_pair_key_crosses`); a value over aggregates at two grains is one per pair the rows hold, never one per city and species off the two groups alone (`two_grain_value_without_its_pairs_invents`), and an aggregate rendered at a host whose grain does not determine its `by` is read at the host's (`host_grain_pin_misreads`), and a constant gated by such a value's groups alone keeps a city no row passes (`constant_gated_off_its_rows_invents`); a select of an aggregate `by` fixed keys groups by its value, a function of those keys (`fixed_on_keys`, `keys_refine_value`), so a bare aggregate beside it is the re-sum of the key groups with that value (`bare_beside_fixed_value`), and grouping by the keys in its place splits and repeats a tuple (`by_keys_split_tuple`, `fixed_value_rows_distinct`); an aggregate of that value, or of any scalar of it, reads it once per distinct key in each tuple (`ofValue`, `scalar_of_fixed_on_keys`, `of_value_repeat_invariant`), never per row (`fixed_value_per_row_double_counts`), and a rowset member holding it is an outer key (`rowset_member_dropped_totals`); a select's key rows are the keys of the rows its WHERE keeps (`keptKeys`, `kept_key_holds`), a literal membership is a disjunction of comparisons (`literal_membership_is_a_comparison`) and a count in one is decided on an absent key by whether 0 is a member (`count_membership_on_absent`), and an aggregate `by` a grain the select grain determines is a value of it (`determined_by_on_grain`); read off a gate's group, the keys lost a literal membership and a row atom beside the gate (`literal_membership_gate_dropped`, `gate_group_skips_row_atoms`), and a `by` grain holding a property joined on the other columns alone fanned out (`by_property_without_its_key_misjoins`); an atom drops whole groups only when it is decided per group key (`atom_on_group_key_drops_groups`), so one over a row column and a finer gate filters the rows the aggregates read (`mixed_atom_after_count_misreads`), and a join pair is implied only by pairs on its own side (`pair_implied_off_its_side_misjoins`); a kept tuple's columns are kept columns (`kept_pair_in_product`) but not conversely, so keys split over two filtered branches pair dropped tuples (`split_keys_pair_unkept`), a `by` value of keys the select determines is no grain key (`by_value_is_no_grain_key`; joined on as one, `by_value_as_key_misjoins`), and `c and c` filters as `c` (`conjunction_idempotent`); a WHERE filters the rows of every group it is applied in (`where_filters_group_rows`), so a host whose value is only joined beside another row stream filters none of that stream (`gate_host_skips_select_rows`); a value is paired by its grain (`value_paired_by_grain`), never by its own `=` (`value_pair_drops_null_group`); and a keyed select's empty-group guard holds of the whole HAVING (`guard_conjoins_having`, `guard_precedence_emits_empty_total`); a HAVING `by` keys the select's rows bind decides whole grain rows (`having_by_bound_key_is_coarser`), and a gate's value read past a host of its atom equals its own group's only for a null-rejecting atom (`pastHost`, `gate_past_host_exact_if_null_rejecting`; `is null` passes the padding, `gate_read_past_its_host_passes_absent`), and a value at a grain the rows determine is projected with the rows, never paired with them short of its grain (`value_bucket_pairs_short_of_its_grain`); the select's keys come off one row stream holding their tuples (`keys_off_one_stream_exact`), never off two groups paired on a shared column (`keys_off_two_groups_pair_unheld`), and off rows the WHERE filtered (`key_off_unfiltered_stream_returns_rejected`); a dedup carries a column its outputs determine without adding rows (`dedup_carries_determined`); each argument of a WHERE atom that NULL lets hold is read off its own group (`gate_arg_past_host_exact_if_rejecting`, `conjunct_read_past_its_host_passes_absent`); and a side the FINAL filters carries the gate's keys itself (`dimension_side_pads_gate`); a gate the FINAL re-applies pairs on its whole grain (`gate_paired_short_of_its_grain`), a COUNT read past a host reads 0, not NULL, so it is read as on its own group only where the atom rejects 0 (`countPastHost`, `count_past_host_exact_if_zero_rejecting`; `count_arg_past_host_passes_absent`), and a WHERE argument's producer is a lookup onto the rows it is joined to (`lookup_keeps_rows`), never a side whose rows it keeps (`lookup_preserved_passes_padding`); a total pairs every row on the constant it is keyed by (`constant_key_pairs_every_row`), and a value pairs with the side its plan names, never keyless beside another exposing the column (`keyless_pairing_fans_out`), and an alias of a row value is no spelling of the select's pinned read of it (`alias_is_not_the_pinned_read`); a side a join pads is not the WHERE's population, whatever was applied beneath it (`padded_side_is_not_the_population`); a filtered row value is a value of its row, not of the select's grain (`filtered_value_is_per_row`), a gate's feeder is no row of the statement (`gate_feeder_is_no_population`), a column peeled onto a gate's key skips the row filters that key does not determine (`peel_skips_row_filter`), a rename keeps the filtered rows it was read on (`rename_keeps_filtered_rows`), a dimension peel pairs on every key it is identified by (`peel_paired_short_of_its_keys`), a parenthesized WHERE is its conjunction (`and3`, `parenthesized_conjunction_is_its_atoms`), a join widened to keep an earlier join's padding takes back its own type once that join pads nothing (`widening_outlives_its_padding`), and a `by *` gate the WHERE reads is no group of the select, so a select with no keys is one row of its aggregates over the rows the WHERE kept (`one_row_cross_keeps_rows`, `where_total_over_no_rows`), and a total is read off its own row, never off a row stream that skipped the WHERE (`total_off_row_stream_keeps_rejected`); a key several sides pair is their coalesce, never the padded side's column alone (`coalesce_unpadded_member`, `pruned_coalesce_member_pads_gate`), a cross product is one relation whichever side it starts from (`mirrored_cross_join_is_one`, `second_cross_join_multiplies`), and FINAL re-reads no column finer than its rows (`final_reads_finer_column_off_gate`); a peel at keys the WHERE's atom is a function of applies the atom itself (`unfiltered_peel_keeps_rejected`), and a CTE two merged plans join from their own sides is one INNER conjunction (`rejoined_cte_is_one_conjunction`); a lookup of a key adds no tuple (`lookup_adds_no_tuple`), so beside keys split over two WHERE aggregates it still pairs dropped tuples (`lookup_beside_split_keys_pairs_unkept`), and a side is joined only on the keys its plan pairs it on, a column it merely exposes bridging nothing (`keyed_lookup_keeps_rows`, `exposed_column_joins_nothing`); a side unique on a key meets a row holding it once (`unique_side_one_partner`), so two groups beside finer rows pair through the rows, never on a column they share that identifies neither (`blend_beside_finer_rows_fans_out`), and a filtered copy of the rows pairs with them on their keys, never through a coarser group (`filtered_copy_paired_on_keys_exact`, `filtered_copy_paired_through_group_keeps_rejected`); a sole side the FINAL gates carries the gate's whole grain (`sole_gate_paired_short_of_its_grain`), a finished value beside finer rows is no partial of them (`finished_value_resummed_per_row`), and a gate that holds on NULL is never re-applied over a side's padding (`gate_on_padding_passes_rejected`); a value over groups is one row per tuple, never one per row of a finer bridge (`bridge_joined_whole_repeats_its_pairs`); a membership filters the key rows as any atom does (`membership_keys_are_kept_keys`; left off them, `membership_left_off_keys_keeps_rejected`), a set read in a subselect is no grain of the rows (`set_grain_is_no_row_grain`), a derived key's own grain is no key of its tuple (`derived_key_grain_splits_its_tuple`; nor of a re-sum at it, `resum_split_by_key_grain`), and a total is never read off per-key partials (`partial_read_as_total_splits`); a gate beside a membership filters the rows FINAL pairs the keys by (`gate_off_outputs_keeps_key_rows`), a re-sum of a nullable stored partial is nullable (`resum_of_nullable_partial_is_nullable`), and an aggregate of a value constant in its group is that value (`aggregate_of_group_constant`); the keys of two values at two grains are the rows' pairs, never their product (`keys_off_two_values_cross`), a gate joined to rows without its key keeps every row (`gate_key_read_by_a_set`), a distinct count is never recomputed at a finer grain (`distinct_count_at_a_finer_grain`), and a set's own rows are no rows of the select (`set_rows_are_no_bridge`); a set in an OR is read by its own membership (`set_read_by_its_own_membership`), a partial is no gate's value (`partial_is_no_gate_value`), a stored total is not re-maxed at keys beside it (`stored_total_not_remaxed`), a set's feeder is no row parent of the scan it gates (`feeder_is_no_row_parent`), a value over partials is no join key before the re-sum (`value_off_partials_is_no_key`), and a set's condition is read at its own keys (`set_condition_at_its_own_keys`); a derived key read off groups pairs with rows on nothing they hold (`derived_key_off_groups_pairs_on_nothing`), and a WHERE is applied once: a row predicate is idempotent, one over a total is not (`row_where_idempotent`, `where_over_total_not_idempotent`) (checked by `tests/discovery/test_sweep_windows_shapes.py`, `tests/discovery/test_sweep_compositions_shapes.py`, `tests/discovery/test_oracle_compositions_laws.py`, `tests/discovery/test_sweep_expr_350k_shapes.py`, `tests/discovery/test_sweep_expr_200k_shapes.py`, `tests/discovery/test_sweep_expr_150k_shapes.py`, `tests/discovery/test_sweep_expr_100k_shapes.py`, `tests/discovery/test_sweep_expr_60k_shapes.py`, `tests/discovery/test_sweep_390k_shapes.py`, `tests/discovery/test_sweep_330k_shapes.py`, `tests/discovery/test_sweep_270k_shapes.py`, `tests/discovery/test_sweep_210k_shapes.py`, `tests/discovery/test_sweep_150k_shapes.py`, `tests/test_cluster_key_lookup.py` (a cluster key looked up on grain columns the rows determine), `tests/discovery/test_spellings_60k_gates.py`, `tests/discovery/test_padded_population_gate.py`, `tests/discovery/test_total_beside_lookup_gate.py`, `tests/discovery/test_final_gate_lookups.py`, `tests/discovery/test_key_sources.py`, `tests/discovery/test_gate_value_sources.py`, `tests/discovery/test_where_hosts.py`, `tests/discovery/test_oracle_sweep_laws.py`, `tests/discovery/test_oracle_spellings_laws.py`, `tests/discovery/test_split_key_gates.py`, `tests/discovery/test_where_gate_pairing.py`, `tests/windows/test_window_order_aggregate_laws.py`, `tests/windows/test_window_order_expression_laws.py`, the window cases of `tests/discovery/test_rollup_resolution_laws.py` `tests/core/test_fixed_aggregate_select_laws.py` and `tests/core/test_fixed_value_lifecycle_laws.py`) |
| `Windows.lean` | what a window ranks and where ORDER BY sorts NULLs: a rank over the distinct tuples of its grain, the read-back onto rows, an empty `over ()`, per-engine NULL placement and its rendering | a rank over a grain's distinct values depends only on which values occur, a stream rank is right when it holds each value once and counts repeats otherwise, a read-back from a table unique on its key keeps one row per row, `over ()` is the total, the rendering places NULLs as asked on every engine, grouping by a window's value is the re-sum of its tuple's groups, never one group per tuple, an aggregate a window orders by or reads with no `by` is at the select grain, which, when it holds the partition, reads the partition's rows alone, a window over such an aggregate reads one row per group, and a filtered column beside it is no key of its rows (`filtered_passenger_repeats_groups`) (checked by `tests/discovery/test_oracle_windows_laws.py`, `tests/windows/test_window_laws.py`, `tests/windows/test_window_group_laws.py`, `tests/windows/test_window_order_aggregate_laws.py` and `tests/windows/test_window_order_expression_laws.py` on DuckDB and SQLite, `tests/windows/test_rank_beside_partial_merge.py` for a rank widened onto a partial merge, and `tests/dialect/test_null_order_renderings.py`) |
| `Filters.lean` | a `?` as a select target: what determines `x ? c`, what its rejected rows are, what a select of filtered values alone returns, and what a value its condition reads is built from | a condition and a value that are functions of a key make `x ? c` one (`filtered_value_on_its_keys`; off its keys one key shows two values, `filtered_value_off_its_keys_splits`), the rows a filter rejects in a group are one NULL row of it, so a filtered key names none of the rows it was read off and its source column is no key of a window's groups (`rejected_rows_share_one_null`, `source_column_splits_null_group`), filtered values alone are the rows the condition keeps, a membership included (`alone_keeps_passing_rows`, `case_alone_shows_rejected`), a set is no finer than the column it gates (`value_is_no_finer_than_its_reader`), a total gated by a total is a scalar (`total_gated_by_total_is_scalar`), but a total gated by a row condition is a value of each row, like `1 ? c` (`filtered_total_is_per_row`, `filtered_total_reads_one_row`), a partial grouped by a reader of its own roll-up has no build order though its value is exact (`partial_grouped_by_its_reader`, `min_of_group_mins`), and a WHERE hosted beneath an aggregate only a set reads filters no row of the statement (`gate_on_a_set_filters_no_row`); a filter pairs on its grain only as rows unique there, so a column carried below it fans out and a collapse past a paired key crosses it (`carried_column_fans_out`, `collapse_drops_paired_key`), its keys and what its condition reads are columns of its rows (`filter_keys_stay_on_its_rows`), a WHERE hosted only beneath an aggregate its condition reads filters that aggregate's rows and none of its own (`gate_on_a_condition_filters_no_row`), a filter its keys decide is shown once per value (`decided_filter_repeats_per_key`), a filter an aggregate answers is still a value of the select's rows (`filter_over_aggregate_keeps_its_rows`) and meets a WHERE gate on the gate's whole grain (`filter_meets_gate_on_its_grain`), a filtered key identifies no row (`filtered_key_identifies_no_row`), a set holds none of the select's keys and an aggregate only sets read parents no value beside them (`set_holds_no_select_keys`, `set_input_is_no_row_parent`; a key read off such an aggregate beside another group's key still crosses them, `set_input_supplies_no_output`, open), a WHERE aggregate only such an aggregate reads still filters the select's rows (`gate_beside_set_filters_rows`), a WHERE reaches a filter through its row parents, not its condition's value or a set's input (`gate_reaches_a_filter_alone`, `gate_hosted_on_set_input_alone`), a filter of a gated aggregate holds groups that passed (`hosted_content_passed_gate`), a total splits no key (`total_splits_no_key`), a condition's aggregates meet it on their whole grain (`condition_aggregates_meet_per_row`), a regrafted key keeps its pair (`regraft_keeps_paired_key`), a partial chain grouped by its head's reader has no build order (`partial_chain_reads_itself`), a set supplies no column to a group beside it (`set_supplies_no_column`), a set planned alone under the WHERE gates its filter's own rows (`set_plan_gates_its_rows`), a select target FINAL re-sources reads the WHERE-kept set (`select_reads_kept_set`), an aggregate only a set reads supplies no select key (`set_input_supplies_no_key`), a WHERE applied below a group joined back on a coarser key filters no row of the stream it joins (`coarse_side_filters_no_row`), a gate reads the WHERE's own twin of a shown aggregate (`gate_reads_its_twin`), a column a scan carries for a set alone pins none of its rows (`set_read_column_pins_no_row`), a filter meeting the WHERE's host only through its set's condition still owes the gate (`gate_reaches_a_filter_through_its_set`), a filtered value's step built per row is no lookup on its key (`lookup_side_counts_once`), and a row value keeps the key its scan read only for the WHERE (`row_value_keeps_its_key`), a window reads the rows a grouping parent's gate kept (`window_reads_gated_rows`), a filtered aggregate keyed by fewer shown keys than its rows is read off those rows (`filtered_aggregate_reads_its_rows`), a filter folded into its predicate's aggregate is no group key (`predicate_aggregate_keys_no_group`), and a `by *` total in the WHERE beside a membership gates the statement's rows (`total_gate_reaches_the_rows`), a WHERE atom over aggregates at two grains is decided at their union, so a reader of one value at its own grain filters no row (`gate_grain_is_its_atoms`), a column the WHERE reads stays on the rows a select's set reads, a join on a peel reaching no subselect (`peel_skips_a_set`), and a filter's rows are one per key it outputs, its grain's or not (`filter_rows_keyed_by_outputs`), a gate that holds on NULL passes a side's padding, so the side that applied it is the population (`padding_passes_a_restated_gate`), a filter over a host's own key holds groups that passed (`hosted_key_passed_gate`), a derived key off a peel pairs a filter on its inputs, never on nothing (`derived_key_pairs_on_its_inputs`), the all-rows marker is no key of a scan (`all_rows_marker_is_no_key`), a WHERE atom gates a set's rows with every value it reads, its `by *` total included (`gate_takes_its_total`), a window numbering a filter's rows is gated as an aggregate is (`window_counts_ungated_rows`), a set's grain names no column that reads a set (`sets_key_no_readers`), and two windows' partitions pair on the select's grain, never on their shared keys alone (`partitions_pair_on_the_select_grain`), the set a WHERE reads over every row is not the set a select reads over the kept ones (`kept_set_is_no_where_set`), a literal list is a comparison, not a set (`literal_list_is_a_comparison`), a filter shown beside the gate's host still owes the gate (`filter_beside_host_owes_gate`), a filtered aggregate's step is counted once per row (`aggregate_filter_counts_once`), a hosted content passed the gate only at its own grain (`hosted_content_keys_its_grain`), a regrouped host pins no finer key (`regrouped_host_pins_no_finer_key`), FINAL re-applies a gate a filter read past (`unfiltered_stream_reapplied`), and only at keys that determine the row columns it reads (`gate_keys_carry_its_row_columns`), a key carried onto gated rows probes the kept set, not the WHERE's (`carried_key_reads_kept_set`), a filter is a value of what it reads (`filter_value_keyed_by_reads`), a built filter is keyed by the groups its node holds (`built_filter_keys_its_groups`), a window beside the WHERE's host numbers only the kept rows (`window_beside_host_counts_ungated_rows`), a filter's rows finer than its hosted content owe the gate (`finer_filter_rows_owe_gate`), a WHERE aggregate's keys tie the scans of the select's rows (`gate_keys_tie_the_scans`), a window over groups that hold none of the gate's keys reads the gated rows (`window_off_gate_keys_reads_gated_rows`), a set's rows pass a row gate its aggregates read past (`set_rows_pass_a_row_gate`), and one a gated group's grain does not decide (`set_rows_finer_than_their_group`), a filtered set read as a value is a CASE over every row (`set_is_no_filtered_value`), a lookup step is held once per key beside a set wired for another value (`held_lookup_beside_a_set`), and a membership's filter is a value of what it tests (`membership_reads_its_value`), a host a window regroups pins no filter row (`regrouped_host_pins_no_row`), a set's dedup keeps its group though the CASE it folds into was elided (`set_dedup_keeps_its_group`), values read off two gated groups passed apart, not together (`paired_values_passed_apart`), a blend a bridge pairs on both identities joins through the bridge (`bridged_blend_pairs_through_bridge`), a sibling's finer rows folded into a side key that side (`folded_rows_key_the_side`), and a WHERE aggregate's own group keeps no row beside the statement's (`gate_group_keeps_no_row`), a set read as a row value is computed on the row (`set_read_as_row_is_computed_on_the_row`), a pairing missing a planned key waits for a side holding it (`pairing_waits_for_held_key`), a contributor folded into a sibling leaves it pairing as the contributor did (`fold_keeps_its_pairing`), and a filter's own key stands in for a select key it only claims (`claimed_key_pairs_on_held`), a side the gate pairs on a key meets every other it pairs on it (`gate_equates_both_lefts`), and a set planned alone reads the values of the rows an OR gate kept, unless its condition's groups determine its value (`set_rows_pass_an_or_gate`), a grouped value a filter's rows carry pairs on its own grain (`delivered_value_pairs_on_its_grain`), and a row stream beside a parent standing at its own grain holds only what that grain determines, though a set it only tests membership in projects none of its rows (`row_stream_beside_projected_parent`, `membership_set_projects_no_rows`), and a filter over a group's own aggregate is one value per group (`filter_over_group_sum_is_per_group`), a gate value the row scan stores needs no pairing key (`stored_gate_value_needs_no_pairing`), a window numbers only the rows a gate reading a set kept (`window_numbers_rows_a_set_gate_rejects`), a key a filter claims is no column of its rows (`claimed_key_is_no_column`), keys split over two siblings are paired by the row stream (`split_keys_pair_on_the_row_stream`), and a membership set and its filter's value are two columns of one address (`set_and_value_of_one_address`), a set holds the values of the rows its condition keeps, never a rejected row's NULL (`set_holds_kept_rows`), a set is no path for a gated host's groups to FINAL (`set_passes_no_gate`), and a condition-phase aggregate read every row where its select-phase twin reads the kept ones (`condition_twin_reads_other_rows`) (checked by `tests/discovery/test_oracle_filters_laws.py`, `tests/discovery/test_filtered_total_laws.py`, `tests/discovery/test_sweep_round_594_shapes.py`, `tests/discovery/test_sweep_round_592_shapes.py`, `tests/discovery/test_sweep_filters_shapes.py`, `tests/discovery/test_sweep_filters_gate_shapes.py` and `tests/discovery/test_sweep_joins_stand_in_shapes.py`) |
| `Rowsets.lean` | `with r as <select>` read back as a table: its rows, a count of its key, a WHERE aggregate over it, a select of its columns, membership in one, its NULL and window columns | a rowset holds the rows its select returns, its `limit` included (`limited_holds_at_most`, `rowset_reads_its_rows`; dropped with no `order by`, `limit_dropped_counts_all`), `count(r.k)` counts distinct keys, 1 on each group of `k` (`count_key_is_distinct`; off rows keyed finer, `count_key_counted_rows`), a WHERE aggregate reads every row of `r` before the row atoms keep any (`where_aggregate_reads_every_row`; after them, `where_aggregate_read_kept_rows`), a select of columns is their distinct tuples (`projection_is_distinct`; `projection_kept_repeats`), `x in r.c` is identity, NULL included (`rowset_membership_is_identity`), a NULL key is one group (`null_key_is_one_group`; `null_group_split`), a window the select computes is a column of its rows, never a total of `r` (`window_column_keyed_by_rows`, `window_column_read_as_total`), a set in the body's HAVING reads the rows its WHERE kept (`having_set_reads_kept_rows`; `having_set_read_every_row`) and the HAVING does not restate that WHERE (`where_applied_once`), a value beside a bare aggregate is keyed by the rows (`mixed_value_read_at_its_by`), and a select of a key over finer rows is distinct (`key_projection_kept_rows`), a total over one row per group is that row's value (`rollup_of_one_row`), a value over a bare aggregate is keyed by the select's rows (`bare_value_keyed_by_select`; `bare_value_claimed_its_by`), two WHERE gates hold on one row (`gates_pair_on_rows`; `gates_joined_apart`), and a column read back is read off the rows the HAVING kept (`having_keeps_rows`; `constant_read_without_rows`, `having_hoisted_into_total`), and a constant column read back alone is one row (`constant_column_is_one_row`; `constant_column_kept_repeats`), a window over a select-grain aggregate is keyed by the rows it ranks (`window_over_total_keyed_by_rows`), and a HAVING over an aggregate is no row filter (`having_over_aggregate_is_no_row_filter`); over a rowset over a rowset, a column of `s`'s identity is no value of its siblings (`identity_column_keyed_by_siblings`), and a group by a `by *` column of `r` holds no row when `r` holds none (`total_key_over_no_rows`; `total_key_read_as_grand_total`); two rowsets joined read their full join: a WHERE on one side keeps no row that side pads (`where_filters_a_union_join`; `filtered_side_padded_back`), `r.k = v` reads the joined key (`key_reads_either_side`; `key_read_off_one_side`), a `subset join` keeps the superset's keys (`subset_join_keeps_superset_keys`; `subset_join_read_inner`), a `by *` total and the rows shown read the same kept rows (`total_and_rows_read_kept_rows`; `total_hosted_alone`) and an aggregate of a side reads each of its rows once (`joined_aggregate_reads_each_row_once`, open), a column of `r` holding a total is NULL on a row of `t` alone (`total_column_padded`; `total_read_as_one_row`) and the columns shown are one joined row's (`shown_columns_are_one_rows`; `group_key_read_off_the_aggregate`), as are a window's (`window_reads_joined_rows`), which ranks the kept rows (`window_ranks_kept_joined_rows`), and a `subset join`'s key reads either side (`subset_key_reads_either_side`); an aggregate of a side reads its rows once over the joined rows, a count of its key its values (`key_count_reads_its_values`, `repeated_row_sums_once`), and the rows shown are the WHERE-kept rows beside any aggregate (`shown_rows_read_kept_rows`), a WHERE holding on NULL included (`null_test_reads_kept_rows`), a scalar of a union key reads the coalesced key (`scalar_reads_joined_key`; `scalar_computed_on_one_side`), a NULL test reads the joined rows (`null_test_reads_joined_rows`), a gate keyed by one side keeps its rows (`side_gate_keeps_its_side`), a completed key is read once (`completed_axis_read_once`), a window ranks the kept groups (`window_ranks_kept_groups`) and a NULL test on a `subset join`'s superset side reads no padding (`superset_side_null_test_holds`); a non-NULL `union` key forces no side present (`union_key_forces_no_side`), a scalar over a presence probe reads the joined rows (`probe_scalar_reads_joined_rows`), a WHERE gate stands in for no side it does not key (`gate_keeps_its_relation`), rows that read every row of a side look it up (`joined_rows_read_once`), a group by a padded column holds the padded rows (`padded_key_groups_read_once`) and a total under a WHERE keeping padded rows reads the joined rows (`total_reads_joined_rows`), and a rowset's own rows hold none of its padded rows, so they are looked up onto the joined rows' groups (`own_rows_hold_no_padding`), and a HAVING over such groups keeps the padded groups' rows (`having_keeps_padded_groups`), and a window over joined rowset columns shows the distinct tuples (`window_rows_dedup_to_shown`), an aggregate of one side keyed by the joined key reads the joined rows under a WHERE (`where_on_padding_reads_joined_rows`), as a presence probe beside it does (`presence_probe_tests_joined_rows`), a group's grain hands FINAL the rowset columns it fixes (`grain_fixed_column_read_off_group`) a count passed through a dedup is still padded (`dedup_keeps_padded_count`), a group standing in for a rowset beside that rowset's key is paired on it (`stand_in_keeps_its_relation`), and a grainless rowset column is no constant of the WHERE's (`grainless_boundary_is_no_constant`), a constant of `r` is that constant or NULL on the joined rows (`padded_constant_is_value_or_null`; `padded_constant_orders_rows`) and a key of `t` fixes none of the rows `r` alone holds (`padded_key_fixes_no_row`) (checked by `tests/discovery/test_oracle_rowsets_laws.py`, `tests/discovery/test_oracle_nested_laws.py`, `tests/discovery/test_oracle_joins_laws.py`, `tests/discovery/test_sweep_joins_shapes.py`, `tests/discovery/test_sweep_joins_stand_in_shapes.py`, `tests/discovery/test_rowset_constant_laws.py`, `tests/discovery/test_sweep_rowsets_shapes.py`, `tests/discovery/test_sweep_nested_shapes.py` and `tests/discovery/test_sweep_round_596_shapes.py`) |
| `SetOps.lean` | the `except` / `intersect` TVFs against `not in` | a value is in `A except B` iff it is in `A` and matches nothing in `B` by NULL-safe equality, `intersect` likewise, three arms fold left, and `not in` drops a NULL that `except` keeps (checked by `tests/setops/test_setops_laws.py` on DuckDB and SQLite) |
| `Scalars.lean` | calendar offsets, the type of a date offset, `greatest` / `least`, `log` | `date_add` by months clamps to the month's last day, so `date_diff` counts back the offset and the day is a real day (`add_months_diff`, `add_months_valid`); a whole-day offset of a date compares as a date under text and coerced comparison alike (`typed_eq_agrees`); each argument falling back to the others makes a NULL-propagating extreme skip NULLs (`fallback_greatest_exact`); `log(x, b)` takes the base second (`base_first_misreads`) (checked by `tests/core/test_scalar_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_scalar_law_renderings.py`) |
| `Types.lean` | the declared type of an expression as the column a persisted copy is stored in | a sum holds in the join of its operands' types and a product in the sum of their scales (`add_preserved`, `mul_preserved`), a remainder in its dividend's type (`rem_preserved`), `greatest` / `least` in the join of all arguments (`pick_preserved`); no decimal scale holds a quotient (`third_has_no_scale`), and a 4-byte float does not hold a double (`single_misses_double`); a remainder of the integer parts or of a decimal's unscaled integer drops the fraction (`integer_rem_drops_fraction`) and `x - m * trunc(x / m)` keeps it (`rem_by_trunc`) (checked by `tests/core/test_type_materialization_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_type_law_renderings.py`) |
| `Population.lean` | the population a WHERE keeps against the rows a select returns, over one stream joining `<*>`, a city and its trees, any part missing | a WHERE is checked per row, three-valued, a condition over a missing part unknown (`qualification_is_correlated`, `eval_mono`), so an independently true condition keeps the row over no records (`independent_truth_suffices`) and records that all fail keep what none keep (`nonqualifying_is_empty`, `nonqualifying_returns_empty`); an aggregate reads its argument's grain, a scalar's at most one row (`scalar_aggregate_reads_one_row`: `count(1)` 1 or 0, `sum(1)` 1 or NULL); a global aggregate is one row (`aggregate_totality`, `empty_input_is_not_empty_output`) carrying every scalar (`scalar_availability`), scalars alone a row only where the WHERE qualified one (`filtered_scalar_requires_qualification`, `unfiltered_scalar_is_one_row`) and the result a function of the population (`result_depends_on_kept`); keys beside a surviving row keep it NULL-keyed and invent none (`padded_survives_beside_total`, `padded_keys_are_kept`), by one rule for items and for any columns (`padded_is_completed`); grouped selects are one row per group held, a city with no trees among them when the WHERE keeps it (`grouped_rows_are_groups`, `grouped_empty`, `grouped_tells_empty_from_null_group`); a result is the same however each item is sourced, a stored total read only where the WHERE keeps all it was built from (`cache_sound`, `storage_independence`, `padded_storage_independence`, `grouped_storage_independence`, `total_reads_population`); HAVING filters results (`having_filters_results`, `where_admits_unsatisfying_value`) (proposed for 0.3.607; issue 1366) |
| `Padding.lean` | what an outer join puts in a row it could not match, and what a cast does to NULL | a NULL pad leaves `count` and `sum` of a right column equal to those over the matches (`null_pad_count_eq_matches`, `null_pad_sum_eq_matches`); a `0` pad counts an unmatched row and is the `max` of negative values (`default_pad_counts_unmatched`, `default_pad_max_raises`); a cast is strict (`cast_keeps_null`) (checked by `tests/engine/test_clickhouse_null_laws.py`, and by the window and select-grain law suites, which now run on ClickHouse through chdb beside DuckDB and SQLite) |
| `ExtensionGroups.lean` | the groups of a `~` member no fact names, whose rows are NULL on the keys that imply the rest of a grain | where the key is present and implies the shown value, adding the value to the grain splits no group (`keyed_groups_agree`); where it is NULL the members fold into one group (`absent_key_folds_members`), which reads a member once per row, so a count there is DISTINCT (`folded_group_repeats`, `folded_distinct_count`); paired on a key the select does not show, members sharing a value repeat its tuple (`shown_value_repeats_unshown_key`); and two aggregates of one grain pair every group only over the same rows (`same_rows_pair_every_group`, `sibling_without_rows_drops_group`) (checked by `tests/discovery/test_star_extension_rows_laws.py`) |
| `Lookup.lean` | a WHERE on a dimension's column read off a fact through a `~`/`?` key, and a count tested against zero | the WHERE over the lookup is the INNER join under it (`where_on_lookup_is_inner`); a FULL join keeps a dimension row no fact holds, which passes the WHERE with every fact column NULL (`full_lookup_adds_dimension_rows`, tpc-ds q83); a test holding alike for every count of one or more reads `count` and `count(distinct)` alike (`zero_test_ignores_repeats`), and `= 1` does not (`exact_test_reads_repeats`); an attribute merged across two dimensions holds its arm's value on a row of that arm alone, so a WHERE on it keeps that arm's padding (`merged_attribute_on_its_arm`), which a reading needing both arms' keys drops (`both_arms_reading_drops_padding`) (checked by `tests/discovery/test_dimension_filter_lookup.py` and `test_filtered_shared_attribute` in `tests/join_matrix/test_shared_attribute_aggregate_matrix.py`) |
| `StringMatch.lean` | the `like` pattern language, `ilike`, `contains`, and a string literal as each dialect reads it | a pattern with its specials escaped matches exactly its string (`escaped_literal_exact`), so every literal pattern means the same under any LIKE; a pattern with no wildcard is its string's equality (`exact_pattern_is_eq`); SQLite's GLOB over the translated pattern is the case-sensitive match (`glob_sound`); `contains` is a case-folded infix (`contains_is_folded_infix`); ClickHouse's rewrite of a computed pattern (`ch_strip_sound`) and its doubled-backslash literal (`ch_literal_roundtrip`) read back the pattern and the string; a match is NULL on a NULL operand (`like_strict`) (checked by `tests/core/test_string_match_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_string_match_renderings.py`) |
| `Strings.lean` | `len`, `substring`, `strpos`, case, `trim`, `replace` and the regex functions as characters, positions and groups | every engine's `substring` agrees once start ≥ 1 and count ≥ 0, and the renderer's clamped arguments keep the reference's characters for any start and count (`clamp_exact`, bounded; `native_positions`); the substring at `strpos(s, t)` of `len t` characters is `t` (`strpos_extract`), and an empty needle is found at 1 (`strpos_empty`); `LEN(s + 'x') - 1` is SQL Server's length (`marker_len`); `like '%'` holds for every string (`percent_matches_all`) and `x = c and x is not null` keeps what `x = c` keeps (`sibling_rejects_null`) (checked by `tests/core/test_string_function_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_string_function_renderings.py`) |
| `Casts.lean` | casts and the literal expressions the parser folds: a decimal to a smaller scale, a string or number as a bool, a bool as a string, `sqrt` / `log` outside their domain, a comparison with a NULL literal, a CASE whose arms all fold false | a decimal rescale rounds half away and ClickHouse's round-then-cast keeps it (`rescale_exact`); one table of spellings reads a string as a bool (`text_bool_exact`) and a number is true iff nonzero (`ne_zero_exact`); `sqrt` and `log` are NULL outside their domain (`domain_guard_exact`), so they are NULL-introducing (`domain_null_introducing`); a folded comparison is the Kleene one and a NULL operand is left UNKNOWN (`fold_agrees`, `fold_null_unknown`); dropping false CASE arms keeps the value and no arm left is NULL (`drop_false_arms_exact`, `no_arm_is_null`) (checked by `tests/core/test_cast_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_cast_renderings.py`) |
| `Readings.lean` | a string cast to a number or a date: the numeral grammar, the value it names, the rendered guards and reads per engine, a set of reads under membership | SQLite's GLOBs accept exactly the pattern's strings (`glob_number_exact`, bounded); the value read is the numeral's and an integer rounds it half away (`read_number_exact`); ClickHouse's read at 18 places then rounding is the exact rounding (`truncate_then_round_exact`, bounded), which truncating to the target's own scale is not (`truncate_to_target_misrounds`); a calendar that rolls an overflowing day gives a written day back iff it is real (`readback_exact`, bounded); a non-null string can read as NULL (`read_null_introducing`), and over a set with no NULL member equality is identity (`null_free_eq_exact`); a numeral past the target's range is NULL, never saturated (`saturate_in_range`, `saturation_is_not_the_value`), SQLite's digit-by-digit check of the 64-bit bound is the order (`digit_compare_exact`, bounded), and the range is checked on the rounded value (`round_can_leave_range`) (checked by `tests/core/test_text_read_laws.py`, `tests/core/test_instant_read_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_text_read_renderings.py`) |
| `Instants.lean` | a string cast to a datetime or a timestamp, and `date(s)` / `datetime(s)` / `timestamp(s)` of a string: the day count, zones, UTC, each engine's precision | the day count is linear in the day of the month, so a rolled day has the written day's count and only reading it back tells them apart (`roll_keeps_count`, bounded); under one zone a read keeps the order of local times and a zone is a shift (`utc_monotone`, `utc_shift`), which can cross midnight (`read_instant_exact`); truncating to an engine's precision composes, keeps order, and decides a comparison with a value the engine holds as the exact instant does (`trunc_trunc`, `trunc_monotone`, `trunc_ge_exact`) (checked by `tests/core/test_instant_read_laws.py` on DuckDB, SQLite and ClickHouse, and `tests/dialect/test_text_read_renderings.py`) |
| `Writings.lean` | a float, a decimal or an instant cast to a string: shortest digits laid out as `repr`, a declared scale, a fraction without trailing zeros, a timestamp at UTC; a decimal quotient | a decimal's text reads back as its value and carries its scale (`decimal_read_write`, `decimal_scale_written`, bounded); `repr`'s layout reads back as the digits and exponent it laid out (`layout_read_exact`, bounded) and is fixed exactly for an exponent in [-4, 16) (`fixed_iff`); rounding to 15 places keeps a value of 15 digits or fewer (`round15_exact`, bounded); the stripped fraction reads back and does not depend on the precision the engine holds (`fraction_read_write`, `fraction_precision_free`, bounded) (checked by `tests/core/test_text_write_laws.py` on DuckDB, SQLite and ClickHouse) |
| `Sharing.lean` | a rendering's operand: how many times a cast or a clamped substring names it, its size when nested, the draws a volatile operand reads, SQLite's flattener | inlined, `n` levels hold `k ^ n` copies of the operand (`inline_nested_ge`) and bound they grow linearly (`bound_nested`), so binding wins once its own text is under the copies it saves (`bound_le_inline`); bound, every use reads one draw (`bind_draws_once`), and a binding that reads its row's column draws per row (`correlated_per_row`); flattening a binding is inlining it (`flattened_is_inline`) ; a concept over a volatile function drawn once per row is one value to every output and to a WHERE (`drawn_outputs_agree`, `where_drawn_keeps`), and named once it needs no binding (`inlined_once_is_drawn`) (checked by `tests/core/test_bound_operand_laws.py` on DuckDB, SQLite and ClickHouse, and on SQLite 3.45 where `/usr/bin/python3` has it, and by `tests/core/test_volatile_concept_laws.py`) |
| `ValueSet.lean` | aggregates of a column a table stores at its own grain: a complete binding's values, repeat-blind and repeat-sensitive aggregates, `count` of a column against a stored row count | `min`, `max` and `count_distinct` are functions of their input's set of values (`value_set_min_exact`, `value_set_max_exact`, `value_set_count_distinct_exact`), and so is a scalar of the column alone (`SameValues.map`), so a complete binding answers them at any grain, and a column its table's grain determines holds the base rows' values under any predicate on that grain (`grain_column_values`, `grain_column_min_exact`); `count` and `sum` read repeats (`value_set_misses_repeats`); `count(cls)` is the re-sum of `count(id) by cls` over the non-null classes (`count_column_from_row_count`), and over every class it counts the NULL class's rows (`count_column_counts_null_group`) | (checked by `tests/discovery/test_value_set_laws.py`, with the row table in scope and hidden) |
| `Identity.lean` | a planned source's identifier, spelled from its members and grains; a scan's projection under a condition | unbracketed, wrapping a join and joining a wrapped side spell one identifier (`naive_wrap_of_join_collides`); with a join's members bracketed, no two sources to depth 2 share one (`bracketed_injective_bounded`); two projections of one table under one condition are projections of one read carrying both (`twin_scans_share_one_read`), and an aggregate of the table under it is the aggregate of the row twin's read (`group_reads_twin_rows`), never of a deduplicated one (`grouped_twin_drops_repeats`); a scan under a condition is its unconditioned twin filtered (`filter_reads_whole_twin`) | (checked by `tests/discovery/test_sweep_expr_500k_shapes.py` and `tests/optimization/test_merge_twin_scans.py`) |
| `Nullability.lean` | which computed values can be NULL, and what a join on a value claimed non-null loses | an aggregate other than a count is NULL on a group of all-NULL arguments (`max_of_null_group_is_null`), and so is an expression over it (`plus_of_null_is_null`); a count is 0 there (`count_of_null_group_is_zero`); a relation re-joined to itself on a NULL value with `=` loses the row (`plain_rejoin_drops_null_value`), with `is not distinct from` it keeps every row (`null_safe_rejoin_keeps_rows`) | (checked by `tests/discovery/test_sweep_expr_650k_shapes.py`) |
| `Inputs.lean` | which values a source called once per input value is called for: the provider's rows, their partners in inner-joined sources, the conjuncts that do not read the function | calling only for kept provider rows returns the same rows (`narrowed_same_rows`); a kept row's call cannot be dropped (`needed_call`); nested `key in (select ...)` is an inner-join partner chain (`chain_iff_join`); an output conjunct, one branch of an `or` and a LEFT join narrow nothing (`tests/test_input_narrowing.py`, by counted calls) |

Every bug a law or oracle sweep finds is fixed with a regression test outside
the formalization suites too: the reduced shape, with rows checked by hand, in
a plain test file (`tests/discovery/test_sweep_<range>_shapes.py` or the
area's own module). A `*_laws.py` seed list or a fuzzer family is not that
test: they run in separate CI jobs and can be re-seeded or narrowed.

## What it found

- **`not (...)` was Kleene while `not p` is two-valued**
  (`Logic.mixed_negation_breaks_de_morgan`). `where not (p or q)` dropped a row
  with an UNKNOWN `p` that `where not p and not q` kept, so parentheses changed
  the answer. Compound negation now renders `coalesce(..., false) = false`, like
  atomic negation.
- **A bare boolean beside `and` blocked conjunct splitting.** In
  `where active and sum(x ? active and y > 0) by k > 0`, `decompose_condition`
  refused to split a conjunction with a bare `active` operand. The atom then
  landed in an invalid `HAVING`, and `where true and p` answered differently
  from `where p` (`Logic.and_true_left`). The parser now normalizes operands as
  a lone `where active` already was.
- **A pinned value shared a bucket with a comparison at its reads' grain.**
  `select customer_id, status, undelivered` gave the order-less customer NULL
  status, while `select customer_id, status` gave `'in-transit'`
  (`Pin.projection_invariant`). The sibling kept the shared bucket off the
  padded rows. Pinned BASICs now bucket apart.
- **A WHERE over a named derivation in a rowset with a `subset join` could
  not be placed.** `where has_amount = true` raised "could only be placed
  after the aggregates", while its inline spelling `nullable_amount is not
  null` planned (`Pin.named_eq_inline`). The joined rowset counted as a
  row-shape barrier the atom's rows crossed, though it is a side input. This
  was latent on main: TPC-DS q29's bare `is_returned` dodged it only because
  the conjunct-split bug above kept the whole WHERE in one piece.
- **`docs/modeling_concepts.md` contradicted `docs/grain_pin.md`** on the
  padded row of a CASE with an ELSE (`Domain.pin_contradicts_stored_reading`:
  no one value satisfies both). The engine follows the pin, and the
  modeling doc is corrected.
- **Partition unions lost and doubled rows** (`Sourcing.union_perm_of_partition`:
  a union of `complete where` arms equals the table when every row satisfies
  exactly one arm). The checker that admitted a family tested coverage by
  stepping an increment across each gap. It had four holes:
  - it never tested overlap, so arms `x <= 10` and `x >= 5` doubled every row
    in between (`Sourcing.overlap_double_counts`)
  - comparisons are Kleene, so a nullable discriminator's NULL rows were in no
    arm and vanished (`Sourcing.null_escapes_comparison_arms`)
  - a `datetime` is a Python `date`, so datetimes stepped by a whole day:
    `t <= 00:00` and `t >= 20:00` "met" (`Sourcing.day_step_misses_a_time`)
  - floats stepped by machine epsilon, which `100.0 ± ε` rounds away, so
    `x < 100.0` and `x > 100.0` lost `100.0`
    (`Sourcing.absorbed_epsilon_misses_the_cut`)

  The checker now evaluates each arm once per cell: each literal, each
  non-empty open gap between adjacent literals, and NULL. Comparisons are
  constant on a cell, so this is exact on dense and discrete domains alike
  (`Sourcing.checker_exact`). A family is a source only if it partitions the
  domain. `x is null` arms are understood, and a gate that proves the
  discriminator non-null drops NULL from the domain (`Sourcing.gated_union_perm`).
  A family the old checker rejected is now admitted: a nullable discriminator
  with an `is null` arm.
- **A union's answer came back in alphabetical column order.** The fuzzer's
  `union_*_rows` laws found that when the union was the whole answer, its arms
  projected in their own order, not the select's. Set operations pair columns
  by position, so every arm now projects in the union's order.
- **A materialized copy of an arm made its family unresolvable.** A
  `partial datasource ... complete where x <= 10` built beside the roots it
  copies overlaps their `x <= 10` arm. The family as a whole is then no
  partition (`Sourcing.duplicate_arm_double_counts`). Before the cell checker
  it doubled those rows. After it, every unfiltered query over the family
  raised "unresolvable". The planner now unions an exact cover of the cells,
  one arm per cell, preferring the widest column overlap and then the most
  materialized arms. Which cover it picks cannot change the rows
  (`Sourcing.cover_choice_irrelevant`). Enum families already chose arms per
  value.
- **String discriminators get equality cells.** A plain `string` family was
  always declined. With equality atoms only, every string that is not a
  literal agrees on every atom (`Sourcing.eq_atoms_agree_off_literals`), so
  `x = 'a'`, `x != 'a'`, `x is null` is proved a partition. Order atoms on
  strings still decline, since SQL collation is not Python's order.
- **Watermarks compared across Python types by string order.**
  `Freshness.verdict_agrees_with_refresh` holds only if the Python verdict
  orders values as SQL's `>` does. `_compare_watermark_values` fell back to
  `str()` whenever two values had different Python types, and `"10" < "9"`
  (`Freshness.string_order_misses_a_refresh`). A DECIMAL root beside a CSV
  target sniffed as DOUBLE read fresh while behind, so its new rows were never
  loaded. A DECIMAL watermark restored from a `--state-input` snapshot came
  back as text and failed the same way. Numbers now compare by value, and
  snapshots restore `Decimal`. The incremental refresh of a DECIMAL key also
  crashed: the dialect could not render a `Decimal` literal in its `k > m`
  filter.
- **A fan-out merge depended on what the deltas carried.** `merge_snapshots`
  promised order independence, and three inputs broke it or its counts.
  `--state-max-partitions` trimmed a worker's scoped delta, so rebuilt slices
  stayed stale in the merge and a newly built one was never recorded
  (`StateMerge.trimmed_delta_loses_a_rebuild`). A scoped list is no longer
  trimmed. A record that only scoped deltas had reached, as on an asset's first
  fan-out, took one worker's mid-run count as its base and counted every later
  slice as new: 8 slices read `total=13, stale=4` with all of them fresh
  (`StateMerge.unlisted_slice_counts_twice`). Two scoped records now drop the
  count, and the status comes from the slices. Two claims on one slice, from a
  retried worker or a whole-table probe, were last-listed-wins
  (`StateMerge.overlapping_order_matters`), and replaying an old whole-table
  delta onto a merged file rewound its counts. Every input, the base included,
  now folds oldest first, which is the newest-claim join. Separately, a trimmed
  whole-table probe kept base slices its own count disagreed with, so later
  slices were subtracted twice and a count reached `stale=-1`. Counts are now
  recounted from a list that holds every slice and bounded by a shorter one.
- **The null-rejection walk proved columns non-null that a kept row held
  NULL.** `gather_non_null_proofs` decides when a WHERE forces a padded side
  present, which lets the planner read a partial source alone or turn an
  outer join inner. `NullReject.proofs_sound` holds only if every function
  the walk descends into is strict, and only if every operator it trusts
  rejects a NULL. Five rules broke that, and each dropped rows from a model
  whose `returns` pad through a `~` key:
  - the walk descended into every function but a short list, so `concat`,
    `concat_ws`, `isnull`, `bool` and the aggregates counted as strict
    (`NullReject.skip_null_keeps_null`). `concat(ret::string, 'z') = 'z'`
    read `returns` alone and lost every unreturned line. The walk now takes
    an allowlist, `NULL_STRICT_FUNCTIONS`, that the conformance suite checks
    on DuckDB.
  - membership matches by identity, so `x in (1, null)` keeps a NULL `x`
    and `x not in (1, 3)` does too (`NullReject.mem_null_member_keeps_null`,
    `NullReject.not_mem_keeps_null`). Both counted as proofs. An `in` now
    proves its operand only over a set known to hold no NULL: non-null
    literals, or a ROOT column no binding makes nullable, through filters
    and strict functions. A filter's padding NULL is not a member, so such a
    set now matches with plain `=`. Before, q08's zip set carried the
    padding NULL as a member and matched a sale with no store.
  - a concept computed after the join counted as a column of the side it
    reads. `is_returned <- ret is not null` is `false` on the padded row, so
    `is_returned = false` turned the join inner and kept nothing
    (`NullReject.derived_flag_breaks_upgrade`). A proof now forces a side
    only through a column read off it, and a derived concept is judged by
    its lineage (`NullReject.proofs_subst`).
  - a COUNT is 0 on a group it has no row for. `count(ret) by order_id = 0`
    proved the count's side present, and a merge partial on `~order_id` did
    not zero-fill it, so the order with no returns vanished
    (`NullReject.zero_filled_count`). A COUNT now proves only when 0 fails
    the test, and a parent partial on a key another parent holds completely
    pads like a short region.
  - the nullability inference took every strict function as total. `x % 0`,
    an absent index or key, `array_sum([])` and `stddev` of one row are NULL
    from non-null inputs (`NullReject.mod_zero_not_total`), and are now
    `NULL_INTRODUCING_FUNCTIONS`.
- **A row derivation beside a grouped sibling lost its rows.** The law
  harness pairs the padded model with one over a pre-joined table.
  `(ret_plus > 2) or (sum(qty) by order_id > 7)` duplicated every line of an
  order and admitted lines whose own atom failed, because the condition's
  FINAL merge took the aggregate's `order_id` grain and dropped `item_id`.
  A BASIC contributor its grouped siblings' grain does not determine now
  advertises its own grain.
- **`not (...)` over a membership or a `between` failed to plan.** `not (x
  between 1 and 3)` raised "Cannot parse arg purpose", and `not (x in s)`
  buried the set inside `coalesce`, where it lost its existence edge.
  Membership is total, so its negation is the complementary membership
  (`NullReject.not_mem_is_complement`). The parser emits that complement and
  pushes `not` through `and` and `or` (`Logic.not_and`, `Logic.not_or`).
- **Date offsets rendered unparenthesized.** `date_add(d, day, n + 1)`
  rendered `n + 1 * INTERVAL 1 day`, and `date_sub(d, day, -1)` rendered
  `--1`, which comments out the rest of the statement. Postgres put the
  offset inside an interval string and had no `date_sub`. Found by the
  conformance probe.
- **Staged-where collisions are necessary, not conservative**
  (`Staged.same_address_two_stages_differ`). One address cannot carry both
  stages' values, which justifies `_validate_staged_where`.
- **Datasource validation passed sources that broke the claims the planner
  trusts.** A datasource's nullability, ranges, grain, complete bindings and
  `unique` properties are taken on trust by the planner. `validate` is the only
  thing that checks them, so each check must fail exactly when its claim does
  (`Validate.*_exact`). Four did not:
  - nullability was judged on a 100-row sample ordered NULL-first. The order
    was `SUM` over one `CASE` per column, and `SUM` renders only its first
    argument, so it sorted by the key's NULL flag and a NULL past row 100
    passed (`Validate.sample_misses_null`). A correct count order would still
    let rows NULL in nullable columns crowd out a row NULL in a non-nullable
    one (`Validate.null_count_order_misses`). It is now a full-table scan.
  - completeness compared distinct counts. Complete sources holding `{1, 2}`
    and `{2, 3}` passed (`Validate.card_check_misses_disjoint`), and a partial
    source's values were never read (`Validate.card_check_ignores_partial`).
    It is now an anti-join of every other source's values against each
    complete one.
  - a `unique` property counted keys with `count(distinct k)`, which skips a
    NULL key, so a value mapping to a NULL key and to `1` passed
    (`Validate.count_distinct_misses_null_key`). The planner groups by the
    property, where NULL is one key value (`Validate.distinct_with_null`).
  - the sampled range check compared `Decimal('0.30')` with the double
    nearest `0.3`, which is smaller, and failed `numeric(10,2)[0.1..0.3]`
    (`Validate.float_bound_rejects_its_decimal`).
- **Ingest and validation disagreed on types.** A BOOLEAN column validated as
  `int`, `float` and `numeric`, since Python's `bool` is an `int`. An ingested
  UUID column (`string`) crashed validation, `DECIMAL(10,2)[]` ingested as
  `numeric`, and DuckDB's bitstring `BIT` as `bool`. Unsigned integers and
  `TIMESTAMP_S/MS/NS` ingested as `unknown`. Found by the conformance probe.

- **A summary in scope changed answers or went unused.** A summary at
  `(city, species)` storing `count(tree_id)` answers any `sum` or `count`
  whose filter and target columns its grain determines
  (`Rollup.sum_exact`, `Rollup.count_group`), grand totals and aggregates
  inside a window included (issue #782). On main, 42 of the 108 cells of that
  matrix skipped the summary, failed to plan, or returned wrong rows:
  - a filtered grand total, a window over the count and a `sum` of per-species
    counts never read it: bucketing split the rolled-up root from its filter
    column, so the planner fell back to the row-level tables. The root is now
    marked `scan_filtered` and stays on the filter's scan, and an aggregate
    nested in a window rolls up at its own grain.
  - grouping by a derivation of the summary's key (a CASE over a property of
    `species`) never matched, since a derived column's canonical address is
    not an environment key.
  - a WHERE that reads both the summary and a joined dimension
    (`city = 'B' or tree_form = 'linden'`) returned wrong rows. The pinned
    summary scan silently dropped the atom on the joined column, the re-sum
    grouped by columns only the WHERE reads, an optimizer fold of the re-sum
    into its parent kept the GROUP BY but dropped the SUM, and a grand total
    cross-joined the unfiltered sum onto the filtered rows. Such a WHERE now
    joins the dimension onto the summary rows, filters them, then sums.
  - an empty summary's grand total returned one NULL row where the row-level
    plan returns none: the re-sum lacked the `HAVING count(*) > 0` guard
    (`Rollup.bare_sum_of_count_null`, `Rollup.grand_total_count`; since
    0.3.607 that total is the select's one row, and the re-sum is coalesced
    to the count's 0).

- **A summary's `min`/`max` went unused, and a HAVING over a re-summed count
  filtered the wrong rows.** `Rollup.min_exact` and `Rollup.max_exact` prove
  `min` of per-group minimums (and `max` of maximums) is exact under any key
  predicate, and need no distinct keys, since both are idempotent. The planner
  only treated `sum`/`count` as rollable, so every coarser `min`, `max`,
  `bool_and` or `bool_or` read the row-level tables. Extending the law matrix
  with a HAVING found a silent wrong answer: when the re-sum sat above a join
  (a target or WHERE column on a joined dimension), predicate pushdown moved
  `HAVING count(..) > 1` into the summary scan. The summary column shares the
  query aggregate's address there, so the filter tested each per-species count
  instead of the re-summed one. Pushdown now keeps a predicate on a value its
  CTE rolls up.

- **One aggregate at several grains grouped the rows once per grain, and an
  aggregate at another grain beside a summary returned wrong rows.**
  `Rollup.reaggregated_sum_is_partial` (and its `count`, `min` and `max`
  twins) proves that re-aggregating a GROUP BY at grain `g` to a coarser grain
  `h ∘ g` gives the table a GROUP BY at `h ∘ g` stores, so a query's own
  groups are a summary for every coarser grain it asks for. The planner now
  computes `sum(x) by city` beside `sum(x) by city, species` as the `SUM` of
  the finer value, and a chain of grains reads the rows once (a rewrite of
  the concept until 0.3.483; since then a sourcing election,
  `aggregate_rollup.elect_partials`, that changes no lineage). The new
  multi-grain axis of the law matrix (438 cells) found five wrong answers on
  main, all with a summary in scope and an aggregate whose grain is not the
  select's: `select tree_form, count(tree_id) by *` read 12 for a two-species
  form instead of 6, `count(..) by *` beside a per-city `sum` came back per
  city, and `sum(sum(x) by city) by *` beside `sum(x) by city` returned the
  inner value un-rolled, one row per species. In all of them a rollup flag
  meant for one grain was applied at another: a rolled root bundled with the
  select's scan, a rollup inherited past the node that had already finished
  it, and a re-sourced root that projected its finer filter column.

- **A summary answered `sum(x * 2)` with its `sum(x)`, and split a group an
  expression read.** `avg` does not re-aggregate, but it is the quotient of
  two aggregates that do: `Rollup.avg_of_parts_exact` proves
  `case when count = 0 then null else sum / count end` over a summary's
  re-summed `sum(x)` and `count(x)` is the filtered `AVG` of the base rows,
  the all-NULL group included. The guard is needed because BigQuery and
  Snowflake read `NULL / 0` as 0 (`Rollup.unguarded_quotient_zero_fills`).
  The planner now builds `avg(x)` as that quotient whenever a datasource
  stores both parts, so a summary answers it at any grain it answers `sum` at.
  Before, `avg` always read the row-level tables. Extending the law matrix to
  `avg`, and to expressions over each rollable aggregate, found two silent
  wrong answers on main:
  - the signature that matches a query aggregate to a stored column named the
    columns its argument reads, not the argument. A summary's `sum(height)`
    answered `sum(height * 2)`, `min(0 - height)` and `max(height + 100)`, and
    a query's own `sum(height)` partial answered `sum(height * 2) by city`
    with no summary in scope (`Rollup.stored_column_answers_its_own_argument`).
    The signature now identifies each argument whole.
  - a summary scan grouped to a derived grain's inputs (`case when species =
    'Acer' then 'b' else 'o' end` keeps `species`) holds one partial per input
    value. A node that read the partial into an expression, as in
    `sum(height) + 1`, dropped the pending re-sum, so the `'o'` group came
    back once per species (`Rollup.unsummed_partial_splits_a_group`). A node
    now carries the re-sum of every partial it reads, not only those it
    outputs.

- **A build check judged a group by another group's values, and by values it
  had rounded.** An `assert` is checked by substituting each group's values
  into the condition and running it as a constant query, so the verdict is the
  documented rule only if that substitution is exact (`Assert.check_exact`).
  Three steps were not:
  - a `by` key the condition names (`count(id) by g >= case when g = 0 then
    80 else 5 end`) was never substituted. The constant query resolved it
    against whatever row it found, so every group was held to one group's
    threshold, failing a good build or passing a bad one
    (`Assert.unsubstituted_key_reads_another_group`).
  - values went back to Trilogy text through the formatter's renderer. A
    `Decimal` was converted to a double first, so two `numeric(38,2)` sums a
    cent apart near `5e15` compared equal and `sum(x) = prior(sum(x))` passed
    a changed build (`Assert.lossy_literal_passes_a_change`,
    `Assert.decimal_as_double_merges_cents`). A double rendered as `1e+17` or
    `1e-05`, and a string holding a quote rendered as `'O'Brien'`; neither
    parses, so the check crashed. The renderer now writes positional floats,
    picks a quote the string does not break, and spells a `Decimal` as
    `'...'::numeric(p,s)`, a cast the parser now reads as an exact constant.
    `trilogy fmt` broke on the same floats and quoted strings.
  - the answer was read with `is True`, and SQLite and MySQL return `1`, so
    every assertion failed there (`Assert.is_true_rejects_sqlite_true`).

  Groups are matched by identity, as GROUP BY groups a NULL key; an `=` join
  would report a NULL group vanished from a build that kept it
  (`Assert.sql_eq_join_vanishes_null_group`).

- **A function meant one thing on DuckDB and another elsewhere.** Each
  dialect renders a function its own way, so a query means the same everywhere
  only if each rendering computes DuckDB's value. `tests/core/test_function_laws.py`
  checks the `Functions.lean` laws on DuckDB and SQLite; on main 74 of its 163
  cases failed.
  - `/` typed an integer quotient INTEGER though DuckDB computes `7 / 2 = 3.5`.
    A datasource persisted from `x / y` stored `4`, and the planner then
    answered `select id, ratio` from that copy
    (`Functions.int_typed_quotient_breaks_materialization`). An integer
    quotient is now a DOUBLE, as is `avg` of integers, which was a 4-byte FLOAT
    and stored `1/3` as `0.33333334`. SQLite, Postgres, SQL Server and Presto
    truncate an integer quotient, so `sum(x) / count(x)` was not `avg(x)` there
    (`Functions.trunc_ratio_is_not_avg`). They now cast the dividend.
  - a cast to an integer rounded a DECIMAL half away from zero but a DOUBLE
    half to even on DuckDB and Postgres, and truncated on SQLite and SQL
    Server, so `(5 / 2)::int` was `2` while `round(5 / 2, 0)` was `3`
    (`Functions.half_even_cast_is_not_round`). Every cast of a fraction is now
    `round` first (`Functions.cast_is_round`).
  - `date_diff` counted elapsed units on SQLite (`julianday` differences, which
    also rounded 120 minutes down to 119), Postgres (interval fields) and MySQL
    (`TIMESTAMPDIFF`). 23:00 to 01:00 was 0 days there and 1 on DuckDB, and the
    count did not add along a chain (`Functions.elapsed_not_additive`). It now
    counts the boundaries of both sides truncated to the part
    (`Functions.diff_add`, `Functions.diff_eq_zero_iff`). SQL Server rendered a
    `date_diff` it has no function for.
  - `week` was `%W` on SQLite (0 for the first days of 2020, which is ISO week
    1), Sunday-based on MySQL and BigQuery, and session-dependent on Snowflake.
    It is now the ISO week everywhere, consistent with `date_trunc(x, week)`.
  - `day_of_week` is 1 on Sunday on DuckDB, SQLite and MySQL. BigQuery
    subtracted one, though its own `date_part(x, day_of_week)` did not
    (`Functions.bigquery_minus_one_disagrees`). Presto, ClickHouse and
    Snowflake returned an ISO day, and Postgres and SQL Server rendered a
    `day_of_week()` they lack. Each now shifts its native day
    (`Functions.sunday_first_from_iso`, `Functions.datefirst_independent`).

- **A partial summary answered unfiltered rollups, and a cheaper source in
  scope went unread.** Every datasource that answers a query gives its rows, so
  the choice among them is cost alone. One order needs no statistics: a source
  whose `complete where` arm implies another's and whose grain is coarser
  stores no more rows on any data (`Cost.dominated_le`). A filtered table and a
  complete summary have no such order (`Cost.partial_and_summary_incomparable`).
  `tests/discovery/test_cheapest_source_laws.py` runs 63 queries over 38 sets of
  filtered tables and summaries and checks the rows and the table read. On
  main 602 of its 2394 cases failed:
  - 338 were wrong answers. A summary with `complete where city = 'A'`, or a
    `partial datasource` summary with no arm at all, was read as complete by
    every rollup path: `select count(tree_id)` gave 3 trees for 6 and
    `select city, count(tree_id)` gave B and C a count of 0
    (`Cost.unimplied_partial_summary_loses_rows`). The rollup matchers checked
    the summary's grain and filter columns but never its arm. A partial summary
    now rolls up only under a WHERE that implies its arm
    (`Cost.partial_summary_sum_exact`), and one with no arm never does. A `~`
    key column is padding, not missing rows, so it still rolls up.
  - 64 read such a summary where it did not answer and the rows matched only
    because the data did.
  - 176 read the full table beside a `complete where city in ('A', 'B')` copy
    under `city = 'A'`, `city = 'B'` or `(city = 'A' or city = 'B')`. Implication
    compared atoms by syntax. It now also compares value pins: `x = a`,
    `x in (...)` and disjunctions of them over one column imply `x in S` when
    their values lie in `S` (`Cost.value_set_implies`,
    `Cost.disjunction_is_union`). A NULL literal matches no row, so a list
    holding one is not reasoned over (`Cost.null_member_matches_nothing`).
  - 24 read a dominated summary: `sum_cs` beside its `complete where` copy for a
    coarser rollup, `sum_c` beside its copy for a filtered grand total, and
    `sum_cs` beside the coarser `sum_s` for a grand total. The pinned
    finer-filter scan, the `complete where` scan and the legacy select
    planner's twin dedup all broke ties by datasource name. Each now ranks a
    candidate by how many others in scope dominate it, which never puts the
    costlier one first, since dominance is transitive.

- **A partition family with a value-set arm could not union, and summaries
  stacked across arms repeated a grain value.** `Stack.lean` models stacking
  a family. On main, 119 of 630 law cases failed:
  - 117 declined to answer. The family `trees_a (complete where city = 'A')`
    and `trees_bc (complete where city in ('B', 'C'))` partitions an enum
    `city`, but the enum cover search picks arms one value at a time and read
    only `x = a` claims, so `x in (...)` arms never joined a family. Taking
    them per value would be unsound: `x = 'B'` for B and `x in ('B', 'C')`
    for C count B twice (`Stack.per_value_choice_double_counts`). Since
    `x in S` is the disjunction of `x = a` over `S`
    (`Stack.in_is_eq_disjunction`), the cell checker (`Sourcing.checker_exact`)
    now reads `in` atoms, and an enum family the per-value search cannot
    cover falls back to its exact covers. `x in ('A')` builds as a
    parenthesized literal, which neither the checker nor the value-pin
    implication read; both do now.
  - 2 wrong answers. Species summaries per city, `(species, n) grain
    (species) complete where city = 'A'` (and `'B'`, `'C'`), unioned into
    one species summary that stored `Acer` once per city
    (`Stack.unbound_arm_repeats_grain`). Stacking stores one row per grain
    value, each that value's whole aggregate, when the grain determines the
    arm (`Stack.stacked_keys_nodup`, `Stack.stacked_summary_sum_exact`). An
    arm then joined a family only when its discriminator was bound or
    followed from declared keys. The next entry replaces the bound case.
- **A table binding a key rewrote that key's identity, and summary families
  never served a rollup.** A datasource binding a KEY beside its grain made
  the grain that key's `keys` (`Environment.fk_derived_keys`, last
  declaration wins), so a per-city arm binding `city` beside grain `species`
  claimed species determines city everywhere. Bindings are now functional
  dependency facts that every FD reader consults: a table binding a column
  beside its grain says its row determinants determine the column, and an
  arm's row determinants include a bound discriminator, since an arm is
  unique on its grain only among its own rows
  (`Stack.unbound_arm_repeats_grain`). On main, 77 of 810 cases in
  `tests/discovery/test_partition_family_laws.py` failed: 9 wrong answers by
  `(city, species)` and 68 declines across stacked summary families and
  bound-arm families, which now serve rollups
  (`Stack.stacked_summary_sum_exact`). Retiring the last readers of the old
  keys turned up one more wrong answer: a pinned WHERE over a merged unnest
  axis split `species` off `tree_id`, which one table binds together, and
  re-read species by ecoregion alone, returning NULL species rows (2 cases in
  `tests/engine/test_grain_pin_unnest_merge_filter.py` fail on main). The
  next entry models the bindings in Lean.

- **A grainless table's columns read as constants, no check held a binding
  across tables, and filtering facts by a dimension's unnested list
  cross-joined.** `Binding.lean` models a binding as an FD from the table's
  row determinants. On main, 58 of 300 cases in
  `tests/core/test_binding_fd_laws.py` failed: `_fd_rows` gave a grainless
  table's columns an empty grain, so `build_fd_closure` with
  `include_empty_grain=True` put every key such a table binds into every
  closure (`Binding.grainless_binding_claims_a_constant`). A grainless table
  now contributes nothing (`Binding.grainless_determines_nothing`). Each
  table's grain check proves its own bindings (`Binding.binding_holds`), but
  the planner reads them model-wide, and a species dimension binding `city`
  breaks on trees whose species sits in two cities
  (`Binding.binding_breaks_on_another_table`). Validation now checks every
  binding over the union of the tables binding its columns
  (`Binding.cross_check_exact`; 23 of 41 validation cases have no check on
  main). It flagged an existing fixture whose two region summaries disagree.
  The fuzzer's new `merged_axis_pin` family reproduces #821's wrong answer
  (24 of 168 fail before that fix) and led to a wider one on main: a WHERE on
  the unnest of a dimension's list, reached through a fact's key, paired the
  fact rows with the elements on nothing (`ON 1=1`), so
  `select tree_id where ecoregion_id = 2` returned every tree. 16 of 17 cases
  in `tests/engine/test_unnest_dimension_list_filter.py` fail on main. A ROOT
  contributor's join identity is now the keys it delivers, an unnest carries
  a join key its parent emits, the FINAL reads a contributor's columns through
  the unnest a WHERE argument is read on, and a condition copy of the unnest
  joins after the expansion instead of before it. The keyless-join guard no
  longer exempts an unnest carrying its parent's columns.
  `_pin_input_placements`' FD test and the declared-keys test it replaced
  agree on every placement in 2,314 grain-pin, unnest and partial tests
  (4,377 calls, 20 with a host); no distinguishing shape was found.
  Two mismatches the family found on random seeds were its own fixture: the
  base `events` table binds `group_id` complete while a random group has no
  event, and a `~` merge of that key licenses padding the group. With honest
  data both spellings agree (`tests/engine/test_subset_merged_key_derivation.py`).

- **Predicate pushdown and the NOT NULL strip undid each other**
  (`Fixpoint.ungated_cycles`). Pushdown pushed `tree_id is not null` into a
  scan whose `tree_id` cannot be NULL; `StripRedundantNotNull` dropped it; the
  next pass pushed it again, so every such query ran the optimizer to its pass
  cap (issue #830). Pushdown now skips an atom the stripper would drop, judged
  by the stripper's own predicate (`Fixpoint.push_keeps`); the driver now
  checks that no phase adds an atom a fact remover drops
  (`Fixpoint.strip_never_cycles`).
  The check found a second pair at once: pushdown pushed a rowset's existence
  filter into a CTE whose parents already enforced it, and
  `PredicatePushdownRemove` dropped it every pass. That remover judges atoms by
  other atoms, so it is outside the model; pushdown now gates on it too.
- **Aggregates filtered by an unnested element overcounted, and a `~` binding
  of the list's key cross-joined it.** `Unnest.lean` models a WHERE on an
  element as keeping a row iff one of its padded elements passes. On main, 248
  of 324 cases in `tests/unnest/test_unnest_filter_laws.py` fail.
  `select city, count(tree_id) where tree_eco_region = 3` returned `A 3` for
  one matching tree: the condition copy of the unnest read the list from a
  private scan without `species` and joined the trees `ON 1=1`
  (`Unnest.keyless_pair_keeps_every_row`). It now reads the shared scan, and
  an aggregate joins an unnest beside its rows on its input grain, not its
  grouping key (`Unnest.coarse_pair_overcounts`). A list repeating the
  filtered value (`[3, 3]`) counted its tree twice: the input dedup skipped a
  column the WHERE pins, which an element is not unique on
  (`Unnest.pinned_element_repeats`, `Unnest.expansion_sum_overcounts`), and the
  FINAL's element filter squared the repeats (`Unnest.self_join_squares`).
  Spelled as the key the element is merged into, every aggregate raised
  "could only be placed after the aggregates": the unnest now feeds the
  aggregate as a row parent and answers for the merged key in placement. A
  WHERE that a row with no element can pass (`e > 1 or city = 'B'`) dropped
  such rows, or padded a NULL row from the key's table
  (`Unnest.or_keeps_disjunct`, `Unnest.key_table_pads_a_row`). Any table
  binding `~species` made the unnest read a slice of the list alone, so even
  `select event_id, region_id` cross-joined every event with every region.
  The `merged_axis_pin` family adds an aggregate over the merged key and an
  OR beside it; the full fuzzer passes 3,132 of 3,132.

- **A summary answered one value under one spelling only.** `Cover.lean`
  names six rules for when a count summary covers a query, and
  `tests/discovery/test_summary_cover_laws.py` runs each rule's shapes under
  five filters. On main, 169 of the 190 coverable cases missed and 2 raised;
  now 96 miss, none raise and none answer differently. A rename
  (`species as s`) failed the "aggregate at its own grain" gate, which compared
  grains by address (`Cover.target_by_value`). A column listed twice was refused
  outright (`Cover.duplicate_target_slice`). A scalar of a stored column
  (`plant_year::int`) was never offered by the summary, because derivable
  concepts were walked only from expressions over raw columns. `plant_date.year`
  beside a stored `year(plant_date)` was bound by name only, so its WHERE ran on
  the tree rows and joined the summary count. `count_distinct(tree_id)` now reads
  as `count(tree_id)` wherever every grouping and WHERE column is a function of
  `tree_id` (`Cover.count_distinct_of_key_exact`); since 0.3.483 the two
  share a rollup signature instead, additive wherever the grain summed away
  partitions the key. A re-summed partial read
  inside an expression (`n / count(x) by *`) was put in the GROUP BY and failed
  to bind, as did a grand total joined beside it; both shapes raised on main.
  Filtered counts, totals under a WHERE the target does not determine,
  existence and relations stay misses, held by strict xfails. One shape
  disagrees on main and here: `sum(case when bucket = 'Native' then
  count(tree_id) by bucket end)` reads 8 from the trees and 4 from the summary.
- **Plans that one optimizer rule happened to repair, and padded plans that
  dropped or invented rows** (`Rewrite.lean`, 0.3.441). Disabling each rule
  over the fuzzer corpus (1,305 cases, 2,140 firings) changed no rows, but
  the TPC-DS corpus and a padded model checked against a pre-joined twin
  found eleven bugs, most on main and several masked by the rule that ran:
  - A null-sensitive value computed in a `~` scan padded to NULL
    (`pad_null_sensitive`): `where returned = false` (`returned <- rqty is
    not null`) lost every order with no return over a query or file table,
    while `select order_id, returned` said `false`. Inlining hid it over a
    plain table. `in`/`not in` count as null-sensitive (membership is total).
  - `having c > 3` beside a FROM column `c` filtered on the column and
    returned nothing (`alias_shadowed`); the alias is kept only over CTEs.
  - The FINAL WHERE read a filter-only argument its deduplicated contributor
    had projected away; pushdown moved the atom and hid it.
  - A filtered value computed per row upstream and grouped at its key's grain
    split a key into two groups (`grouped_filter_fans_out`): q97 with
    `merge_aggregate` off returned (54151, 28207) against the reference's
    (54150, 28203).
  - `where count(order_id) by cust_id = 0 select reason, ...` returned every
    row: the atom was a HAVING on the aggregate and the rows joined it
    preserving (`absent_accepting_keeps_rejected`). An atom true on an empty
    group is now restated at FINAL.
  - A gated dimension peel lost its join key (hidden by the gate, or never
    scanned), so `where count(...) by cust_id > 1 select amount, name` failed
    to plan.
  - A WHERE on an order column dropped the `~` on a notes table for the query,
    losing customers with no note (`fk_anchor_keeps_padded`): an order
    carrying the customer is an anchor, and a value it reaches through another
    `~` table keeps its row.
  - In an extent-free group a `~` lookup keyed by the span (notes beside
    customers) joined INNER and lost the customer's region; a `~` side whose
    WHERE rejects only on the shared key is not the WHERE's population; a
    merge preserving a complete binder of an extent-free span is not partial
    on it.
  - `CollapseSingleParent` folded a CTE into a table its consumer had already
    inlined, so one name meant two sources: a binder error here, and a silent
    wrong column where the names overlap.
  Not a bug: `query-3`'s narrowed `subset join` over data that breaks the
  declaration.
- **Keys a FINAL join never carried, `~` sides joined as if complete, and one
  partition arm read for the whole family** (`Rewrite.lean`, 0.3.442). The
  padded/pre-joined harness, swept over 1,200 seeds and a 270-shape family
  of two customer gates beside a row atom, found five bugs, all on main
  (28 of 138 suite cases and 125 of the 270 family shapes fail there):
  - A row-level filter argument beside a gate (`where rqty > 1 or
    sum(amount) by cust_id > 8 select name`) joined its producer ON 1=1, so
    any customer's return passed every customer (`cross_arg_leaks`). The
    argument's row stream now exposes the gate's grain it can carry, as does
    a dimension peel, and a sole contributor holding that key applies the
    WHERE before its dedup (`keyed_arg_exact`). The same demand fixes the
    pre-joined model's keyless-join failures from the last round.
  - A WHERE proof on the join key narrowed a FULL to INNER through a `~`
    lookup keyed by it (notes by customer), dropping the order whose customer
    has no note (`key_proof_keeps_lookup_gap`).
  - A FULL to a `~` side marked the complete side's key nullable, so a
    filtered aggregate beside a NULL-accepting row atom (`amount is null`,
    `not (x != k)`) was not the WHERE's population and every customer came
    back (`null_accepting_row_keeps_rejected`). A FULL whose `~` right side
    has a partner for every row is now the LEFT join at plan time
    (`subset_full_is_left`).
  - A FINAL or gated filter merge forced INNER toward its feeders even when
    the node was the bare `~` notes scan: the customer with no note was lost,
    and a gate hosted on the notes peel kept customers it rejected
    (`preserving_exact`). The merge now lets join typing decide where a feeder
    carries the key complete, and drops the node's partial stamp there.
  - TPC-DS q83 with its heal blocked returned no rows: the per-channel
    presence counts read the returns family off its CATALOG arm alone. An arm
    in two minted unions (its family, and a cover mixing sales and returns on
    `channel`) was mapped to the mixed one, so the prune that prefers the
    family union never fired.
  `merge_irrelevant_group_by`, `drop_identity_group`, the value-set upgrade,
  `fold_existence_into_aggregate` and `push_semi_join_into_aggregate` now have
  laws (`identity_group_exact`, `merged_group_sum_exact`,
  `matched_left_is_inner`, `existence_fold_exact`, `semi_join_exact`), each
  with a counterexample for its guard; the suite ablates each and checks the
  last four fire. Not a bug: `select reason, rqty` over the `~` returns reads
  the returns rows only, since no output carries an order's own attributes.
- **Summaries read past a WHERE on their own values, partials read as
  values, and atoms that mix grains placed by column** (`Rollup.lean`,
  `Rewrite.lean`, 0.3.443). Extending the rollup harness with families of
  filters the summary's grain does not determine (1,100 shapes in six
  positions, 700 in exotic ones: memberships, rowsets, windows, aggregates at
  other grains) found no plan that read a summary under a finer filter, but
  four bugs elsewhere, all on main:
  - A WHERE over the aggregate a summary stores at its own grain (`select
    city, sum(height) where sum(height) by city, species > 3`) was dropped:
    the scan routes only scalar atoms, yet the rollup pinned it as if it
    applied them (`Rollup.dropped_group_filter_overcounts`). Beside a joined
    dimension (`... > 3 or tree_form = 'linden'`) the merge re-summed the
    condition's aggregate to a grain that does not determine it and tested
    the sum (`Rollup.resummed_condition_misfilters`): a binder error, or
    wrong rows at `tree_form`. At a grain derived from a joined dimension
    (`case when tree_form = ...`) the atom ran as a semijoin on the output
    grain and kept the group it rejects. The summary rows are now filtered
    at their own grain, then re-summed (`Rollup.group_value_filter_exact`);
    a grain the summary does not bind reads the base rows.
  - A membership on a summary grain key (`species in (select ...)`) widened
    the scan to that key, and `sum(height) * 2` read each row's partial as
    the value (`Rollup.unsummed_partial_splits_a_group`): one row per
    species. A stored aggregate read below its own grain is now a partial.
  - A pre-aggregate column was peeled onto its dimension when a filter on it
    alone drops whole groups, judged per column. Inside an OR with an order
    column (`amount = 4 or note is not null`), or in a clause beside an
    aggregate conjunct, it then could not be placed (the pre-joined model
    raised on 296 of a 360-shape family), or it filtered nothing:
    `count(order_id) by region` beside `name is null or name = 'ann'`
    counted every order in the region
    (`Rewrite.push_group_mixed_atom_changes_sum`). The
    peel is now judged per atom. Keeping such a column on the row stream
    exposed a gate that holds on an empty group (`not (sum(amount) by
    cust_id > 6)`) hosted on the aggregate alone while the row stream padded
    the customer back with a count of 0; it is now re-applied at FINAL
    (`Rewrite.absent_accepting_keeps_rejected`).
  - A `by *` gate beside a nested aggregate (`select sum(sum(x) by city)
    where count(id) by * > 1`) failed to plan: the FINAL WHERE was pushed
    below the aggregate on what the group graph said its rows carry, not on
    the node built.
  An expression over an aggregate at a summary's exact grain (`sum(height) *
  2` beside `(city, species)`) now reads the stored column instead of the
  base rows, and `count_distinct` of a summary grain column reads the
  summary.

- **A window ranked the rows of a finer key, and NULLs sorted per engine.**
  `Windows.lean` evaluates a window over the rows of its own grain. On main,
  355 of 1,120 cases in `tests/windows/test_window_laws.py` fail.
  `select id, rank(g) over (order by g)` returned 25 rows for 7 ids and
  ranked `b` 5, not 2: the window read the `(id, g)` scan it shared with `id`
  and joined back on `g` (`Windows.row_stream_rank_counts_repeats`,
  `Windows.stream_join_fans_out`). The window's input dedup took its grain
  from its arguments' grains, and a property argument sits at its key; it
  now takes the window's own grain, and the FINAL reads an ancestor's
  columns through a window only where that grain determines them (TPC-DS
  q44's `rank(product_name)` beside `item_id` joins back instead).
  `count(x) over ()` was read as `count(x)`
  at the select's grain, one row's `x`; an empty `over ()` is now `by *`
  (`Windows.empty_over_is_total`). A plain `asc` rendered the direction
  alone, so SQLite, MySQL, SQL Server and BigQuery put NULLs first and
  DuckDB put them last; a rank, a `lead` or a running `sum` ordered on a
  nullable column then differed per engine
  (`Windows.bare_direction_misplaces`). A plain direction now places NULLs
  last on every engine, `nulls auto` keeps the engine's placement instead of
  rendering invalid `asc nulls auto`, and SQL Server, which has no NULLS
  FIRST/LAST, leads with a NULL flag term as MySQL did
  (`Windows.render_places`). A datasource `order by` for a file target
  rendered the ordering's text directly, bypassing the dialect, so `desc
  nulls auto` reached DuckDB as written and the write failed. The set
  operators held: 2,304 random `except` / `intersect` / `union` queries with
  NULLs and duplicates matched `SetOps.lean` on both engines.
- **Four scalar functions answered differently per engine** (`Scalars.lean`).
  The base `log(x, b)` rendered `log(x, b)`, which SQLite, Postgres,
  Snowflake and MySQL read base first, so `log(100)` was `0.5` there
  (`Scalars.base_first_misreads`), and DuckDB raised on a base that was not a
  literal. It now renders the change of base (`LOG(b, x)` on Snowflake,
  `LOG(x, b)` on SQL Server), and the base may be any number, not only
  an integer. SQLite's `+n months` let the day overflow, so
  Jan 31 plus a month was Mar 2, two months on by `date_diff`
  (`Scalars.overflow_breaks_diff`); it now builds the first of the target
  month plus the clamped day (`Scalars.first_plus_clamped_day_exact`). Every
  `date_add` was typed DATE while DuckDB and Postgres returned a timestamp and
  SQLite a datetime string, so on SQLite `date_add(d, day, 1) = e` was false
  for every row (`Scalars.stamp_text_misses_date`); a whole-day offset or
  truncation of a date now renders a date, an offset of a datetime is typed
  as its input, and a sub-day offset of a date is a DATETIME. `greatest` /
  `least` had no SQLite rendering and returned NULL on BigQuery, Snowflake,
  MySQL and Presto when any argument was NULL, unlike DuckDB and Postgres
  (`Scalars.strict_drops_present`); those now render each argument falling
  back to the others (`Scalars.fallback_greatest_exact`). SQLite also gained
  `strpos`. 55 of the 97 law cases fail on main.
- **A persisted copy rounded what the live query computed** (`Types.lean`).
  The planner answers from a datasource it built (`persist`), whose columns
  take each concept's declared type, so a declared type narrower than the
  engine's value is a silent wrong answer once the copy is read. `sqrt` and
  `**` were typed INTEGER (`sqrt(2.33)` stored `2`, and `2 ** -1` an
  integer); every `%` was INTEGER (`2.3333 % 2` stored `0`,
  `Types.fractional_rem_is_not_int`); `greatest` / `least` took their first
  argument's type (`greatest(-7, -0.6667)` stored `-1`,
  `Types.first_argument_type_drops`); a decimal beside a float merged to the
  decimal (`Types.decimal_beside_float_rounds`; a union still casts a float
  arm to the decimal, by design, so its sums do not drift), a product kept its operands'
  scale (`Types.product_scale_rounds`), and a decimal quotient its dividend's
  (`Types.third_has_no_scale`). DuckDB's and MySQL's `FLOAT` are 4 bytes, so a
  persisted float kept 24 bits: `1234567.891` read back `1234567.875`
  (`Types.single_misses_double`); a float now persists as a double on every
  dialect (Presto had no `float` type at all). SQLite's casts to a date or
  datetime rendered `cast(x as TEXT)`, which kept the time, so `t::date = d`
  was false; they now render `date(x)` / `datetime(x)`. SQLite's `floor` and
  `ceil` ran SQLAlchemy's Python `floor`, which raised on NULL, and the base
  `**` was valid SQL only on DuckDB (`power(x, y)` now; SQL Server casts the
  base to a float, since its `POWER` keeps the first argument's type).
  DuckDB's `date_trunc` to a day or coarser returned a timestamp for a
  DATE-typed concept and now returns a date. 49 of the 141 law cases fail on
  main.

- **A filtered aggregate never read a summary** (`Cover.lean` §2, extended).
  `count(x ? c)`, `sum`, `min` and `max` of `x ? c` always read the rows: the
  rollup matcher compared the aggregate's argument whole, and `x ? c` is not
  `x`. A summary storing `agg(x)` at a grain that determines `c`'s columns
  answers it as `reagg(case when c then agg(x) end)` over its rows
  (`filtered_sum_exact`, `filtered_min_exact`, `filtered_max_exact`,
  `case_count_exact`; `coalesce(.., 0)` for a count, `uncoalesced_case_count_null`).
  The matcher now pairs the filtered aggregate with the stored one
  (`BuildConcept.filtered_rollup`, `BuildDatasource.filtered_column_for`) when
  the summary binds every column `c` reads, and the rollup render emits the
  CASE where it first re-aggregates the stored column; a re-aggregation of
  partials already filtered below is a plain one. The query's concepts are
  never rewritten. A count over the filter's rows guards its fan-out on the
  rows of `x`, not of `x ? c`. `count_distinct(k ? c)` follows, through
  `rollup_operator`. A summary storing `agg(x ? c)` itself is read as
  stored, with no CASE on top: it answers a condition on any column, a
  property of its key included (`test_stored_filtered_aggregate_is_read_as_stored`),
  and now beside a target that is such a property too, which read the rows on
  main. Serving it exposed three planner bugs. A nested
  partial grouped by a stored derived column (`count(x) by species,
  plant_year` against a stored `year(plant_date)`) rebuilt that column from
  the facts and joined it back onto the summary. Two walks read the
  statement's stale lineage after `_reaggregate_partials` had rewritten it
  (`count(x)` read as the `sum(count(x) by k)` it became): `_nested_rollup_roots`
  marked the old aggregate a summary root while the render used the new one,
  and `_summary_leaves` saw the old one's row columns and declined the summary.
  Resolving the second also serves the rule-4 totals beside a rename, a scalar
  or a `coalesce` of the key under a finer WHERE (the dashboard's
  `species:sp-top-species`), with no wrong answers, including over two species
  sharing a display name (`test_target_shared_by_two_keys`). The render of a
  rolled-up concept now takes the planned rollup, not a parent's stale
  spelling of it: `count_distinct(k ? c) / count_distinct(k)` raised a
  `KeyError`. `test_filtered_rollup_laws.py` (1,440 cases over seeded random
  trees with NULLs): all read the trees on main, 0 wrong; now 960 read the
  summary, and the 480 whose condition reads a property of the summary key
  (`bucket` of `species`) still read the trees, which `test_filtered_aggregate_answers`
  holds to the reference. The cover suite's 225 coverable cases: 102 miss on
  main, 72 now, none wrong, none raise; every open shape is now also held to
  the tree rows' answer.

- **A filtered aggregate whose condition reads a property of the summary key
  read the rows, and its CASE spelling raised** (`Cover.lean` §2, a joined
  condition). `count(tree_id ? bucket = 'Native')` beside a `(city, species)`
  summary read the trees: the summary does not bind `bucket`, and the scan
  that re-aggregated the stored column could not see it. A column of `c`
  that a functional lookup joins onto the summary's rows is a function of the
  key (`joined_case_exact`, `joined_case_count_exact`); a lookup that fans a
  row out double counts (`joined_fanout_double_counts`), and a re-sum below
  the CASE is exact only at a grouping that determines `c`
  (`resum_then_case_exact`, `case_above_coarser_grouping_misreads`). The
  source search now prices that plan: a summary binding `agg(x ? c)` off a
  stored `agg(x)` owes the columns of `c` it lacks (`SourceCandidate.owes`),
  and a new obligation, `JOINED`, requires an in-cover functional chain off
  its rows to a full binder of each (the walk `labelable` uses), minted with
  no satisfiers when none exists, so that binding is then no answer. The cost
  order decides the rest: a table storing `agg(x ? c)` itself owes nothing and
  wins on sources, with no precedence rule. The emitter reads a joined scan at
  its own grain and re-aggregates at the merge, where the CASE sees `c`; the
  render is unchanged (the CASE goes on at the first re-aggregation and
  raises if a column is missing). A grand total `agg(x ? c)`, and every
  rollable total beside it, now drives the search instead of being a cross
  joined scalar. Under a WHERE finer than the target the pinned
  `_plan_joined_filter_rollup` serves it, joining the filtered aggregate's
  columns and a target that is a root property keyed in the summary's grain
  when every aggregate groups by it (one at a coarser grain beside a
  condition column is not regrouped by it: the first version did, and
  `test_rollup_resolution_laws.py`'s `or_form` caught a split group). Its
  lookups are now one request per key set: two dimensions on different keys
  of the grain were one request the search bridged through the summary
  itself, a self-join. thelook's query 16 now reads `user_product_sales`
  joined once to `users` and once to `products` instead of `order_items`.
  `agg(case when c then x [else null] end)` is the same aggregate
  (`Cover.filtered` is that CASE row by row): discovery reads either
  spelling as the pair `(x, c)` (`aggregate_filter`), in the matcher, the
  joined columns, the fan-out guard, the distinct-count rewrite and the
  rollup signature, so a summary storing one spelling answers the other.
  `count(case when c then x end)` raised at parse on main
  (`_is_constant_count_argument` did not know a CASE branch).
  `test_filtered_rollup_laws.py` now runs every case in both spellings
  (2,880 per test): on main 480 answers raise (every CASE-spelled count) and
  1,920 read the trees; now all answer and read the summary. The stored-table
  cases (320, both spellings stored and asked): 240 fail on main, 0 now. The
  cover suite's 30 open filtered shapes (`property`, `or`, `ratio`,
  `beside_plain`, `list_property`, `distinct/filtered_ratio`) are served, none
  wrong. The tree_reporting dashboards' `summary:local-native-share` and
  `species:sp-biome-fit` (seven pinned cases) read the summary.

- **A group by an unnested element counted a row once per repeat, and a
  count by a related value never read a summary** (`Cover.lean` §6, the
  pairs a relation is joined on). `select ecoregion_id, count(tree_id)` said
  ecoregion 1 holds 6 trees where `select count(tree_id) where ecoregion_id = 1`
  said 5: a species listing it twice (`[1, 1]`) counted its tree twice
  (`Cover.repeated_element_counts_once`), and `sum(dbh)` likewise. The
  aggregate's input dedup to `(tree_id, ecoregion_id)` was elided because the
  unnest's rows claim that grain, which a list repeating an element breaks;
  `by biome` deduped and answered 5. The dedup is now kept, and built even
  where the parent claims the grain, whenever the grain pairs a row key with
  one of its list's elements; a literal `unnest([1, 2, 2])` has no parent row
  and keeps its repeats as rows (`test_duckdb_filter.py::test_filter_count`).
  On main, 192 of 576 grouped cases in `tests/unnest/test_unnest_filter_laws.py`
  answer wrong; none now. With that settled, rule 6 is served:
  `select ecoregion_id, count(tree_id)` (or `biome`, or the plain element
  `tree_eco_region`, beside other summary columns) beside a `(city, species)`
  summary reads the summary LEFT-joined to the DISTINCT
  `(species, ecoregion_id)` pairs and re-sums
  (`Cover.distinct_pairs_resum_exact`, `Cover.relation_resum_count_exact`);
  a merged key FULL-joins them, as the tree plan does, so a region only a
  species with no trees lists still answers 0. `trilogy/core/processing/relation_rollup.py`
  names a related target (an element of a list keyed in the summary's grain,
  a key merged with it, or a property of such a key) and checks the rollup at
  the grain with each one replaced by its list's keys, under the usual
  guards. `tests/discovery/test_relation_rollup_laws.py` (721 cases over
  random repeated, empty and NULL lists; three spellings, six shapes, four
  filters) answers as the trees everywhere; on main its 170 servable cases
  read the trees. A table storing the count by `ecoregion_id` itself is read
  as stored, with no relation join; on main 9 of its 10 cases disagree with
  the trees, whose plan double counted a repeated element. A list the model
  declares `::unique` (`std.collection`) repeats no element, so its pairs are
  already distinct (`Cover.unique_list_pairs_are_distinct`): the grouping and
  the relation join drop their dedup, `trilogy validate` reports a list that
  breaks the claim, and over honest data the declared plan answers as the
  undeclared one with one GROUP BY fewer (576 grouped and 180 relation cases). The cover suite's `relation/*` shapes are served with no
  WHERE. Under a WHERE they still read the trees, correctly: the group graph
  filters the list's parent rows, not a rolled root.

- **A group by a window's value grouped by the window's inputs instead**
  (`Windows.lean`, grouping by a window's value). With
  `auto l <- lag(x) over (order by id)`, `select l, count(id)` returned
  `l = 10` twice, with the counts of `x = 10` and `x = 20`: a window in a
  select gave the statement its keys in its place, so the count was by `x`.
  A value window is no function of its operand
  (`Windows.lag_reads_rows_not_values`), and even a rank, which is a
  function of its tuple, splits a rank into a group per tuple
  (`Windows.group_by_tuple_splits_value`); grouping by the value is the
  re-sum over the tuples of one value (`Windows.regroup_by_value_exact`).
  A window now contributes itself to a select's grain (one ordered by an
  aggregate, which inherits that grain, still contributes its keys); its
  keys include its order columns (`rank(g) over (order by x)` ranks
  `(g, x)`, and `lag(x) over (order by id)` is a property of `id`, not of
  `x`); and the FINAL dedups a window contributor whose rows are finer than
  the select (`select g, rank(x) over (order by g)` repeated `(g, rank)` once
  per `x`), except one ordered by an aggregate, whose rows already sit at the
  select's grain. On main, 644 of 832 cases in `tests/windows/test_window_group_laws.py`
  (value and numbering windows, partitioned or not, grouped alone, beside a
  partition column or beside the operand, as an `auto` and inline) answer
  wrong; none now.

- **A window's order aggregate was given a grain of its own** (`SelectGrain.lean`,
  `Windows.lean`, an aggregate a window orders by). An aggregate with no `by`
  is at the select's raw grain wherever it appears, exactly as if written
  `by` it (`SelectGrain.bare_is_select_grain`). The build pinned one in a
  window's ORDER BY to the window's first argument, so `rank(g) over
  (partition by p order by sum(y))` in `select p, g, ...` summed `y` per `g`
  over every partition (`SelectGrain.first_argument_pin_misreads`,
  `Windows.anchor_sum_crosses_partitions`). 0.3.459 moved the pin to the
  tuple the window ranks, which is the select grain only when the select is
  no finer: under `select g, p, rank(g) over (order by sum(y))` it ranked by
  the total per `g` while `sum(y)` projected beside it was per `(g, p)`
  (`SelectGrain.window_tuple_pin_misreads`). 0.3.462 removes the pin: the
  aggregate resolves at the select grain like any other, nested in an
  expression, in a CASE or behind a name alike
  (`SelectGrain.bare_expression_on_grain`). A window ordered by one is then a
  value per select-grain tuple, and its keys are the select grain: with only
  its arguments as keys, the summary plan joined `select city, species,
  rank(species) over (order by count(tree_id))` back on `species` and gave a
  species in two cities both ranks. A window ordered by an aggregate `by`
  fixed keys (or a `group ... by`) is the same in every select
  (`SelectGrain.specified_ignores_select`) and stays a value the select
  groups by (0.3.459). Its keys include those `by` keys, named or inline: the
  v2 parser did not count a bare name in `over (order by s)` as a dependency,
  so the window hydrated before `s <- sum(y) by g, p` and kept an
  `UndefinedConcept`, its keys came out `{g}`, and `select id, r` gave a row
  up to three ranks (`Windows.order_keys_dropped_fans_out`). The 0.3.459
  suite and the rollup suite's window oracle had encoded the tuple pin; both
  now state the select grain. TPC-H `adhoc03` (`where rank customer by
  sum(total_price) desc <= 10 select count(order.id)`) had relied on the
  first-argument pin: its select has no keys, so the sum is the total
  (`SelectGrain.bare_empty_grain_is_total`) and every customer ties; it now
  writes `sum(total_price) by customer`. On main, 144 of 256 cases in
  `tests/windows/test_window_order_aggregate_laws.py` and 22 of 416 in
  `tests/windows/test_window_order_expression_laws.py` (a `by g, p` order
  named or inline, per row, alone or beside `count`; a projected `sum(y)`
  beside the rank ordered by it; a WHERE gate) answer wrong; none now.

- **An aggregate `by` fixed keys stood in for its keys in a select**
  (`SelectGrain.lean`, "An aggregate `by` fixed keys in a select"). Such an
  aggregate is a value of its keys (`SelectGrain.fixed_on_keys`); the select
  groups by the value, and its rows are the distinct tuples it projects
  (`Rows.lean`). The group check counted the aggregate's `by` keys as covered
  by any target holding a non-aggregate column, so `select g, sum(y) by id
  as s, count(id)` skipped its GROUP BY and counted 1 per id where two ids
  share `(g, s)` (`SelectGrain.by_keys_split_tuple`); the same select with
  `s <- y + 0` counted 2. The check no longer counts them for a plain
  aggregate (a rowset handle over one still anchors its rows). The FINAL
  skipped its dedup for any grouped contributor, so `select g, sum(y) by id
  as s` returned one row per id and repeated `(g, s)`
  (`SelectGrain.fixed_value_rows_distinct`); it now dedups one whose grain the
  projected tuple does not hold. That dedup re-summed every rollable aggregate it carried,
  right for a summary scan's partial and wrong for a value at its own grain:
  `where ... select g having (count(id) by g, h) > 1` re-summed the count to
  `g`. It now re-sums only a partial (`pending_rollups`). TPC-DS q23, q30,
  q65, q79, q81 and q91 grew a dedup: each drops a key its aggregate is `by`
  (q91's call-center loss is `by` marital status, which the select does not
  project), so two key tuples can share a projected tuple. All answers match
  the reference. On main, 48 of 240 cases in
  `tests/core/test_fixed_aggregate_select_laws.py` answer wrong (16 counts
  and sums beside the value, 32 repeated tuples); none now.

- **A fixed aggregate lost its value after it was selected**
  (`SelectGrain.lean`, "An aggregate of a fixed value";
  `tests/core/test_fixed_value_lifecycle_laws.py`). `s <- sum(y) by g` is a
  value of `g`, so an aggregate over it reads it once per `g` in each select
  tuple (`SelectGrain.ofValue`), and so does one over any scalar of it
  (`SelectGrain.scalar_of_fixed_on_keys`). Four places read it otherwise:
  - The input grain of an aggregate over an inline expression
    (`_aggregate_input_grain`) skipped an inner aggregate and kept its keys
    only when a scalar of them sat beside it, so `select h, sum(s + 0)`,
    `sum(s::int)` and even `sum((sum(y) by g))` (parentheses alone) read `s`
    once per row: 16 where `sum(s)` gives 11
    (`SelectGrain.fixed_value_per_row_double_counts`). The keys are now kept.
  - The input-grain dedup (`_reads_inner_aggregate_rows`) recognised an
    aggregate argument but not a scalar of one, so `sum(t)` with `t <- s`
    (or `t <- s + 0`) beside `g, h` was not deduped to `(g, h)` and double
    counted. `_function_of` now holds an aggregate `by` keys within the
    grain to be a function of it.
  - A rowset member of an aggregate keeps the METRIC purpose, and its grain
    is itself, so `concept_is_relevant` read it as covered by the selection
    (by itself) and dropped it from the outer grain: `rowset r <- select s
    as v; select r.v, count(r.v)` counted the whole rowset on every row
    (`SelectGrain.rowset_member_dropped_totals`).
  - A persisted `select g, h, s` stores the value once per `(g, h)`. The
    rollup matcher read any stored column with `s`'s signature as a partial
    at the table's grain, so after the persist `select g, s` re-summed it
    over `h` (`b`: 3 became 6), a stored `sum(y) by id` answered `sum(y)`
    in place of the stored partial beside it, and `max(s)` read the re-sum.
    A column `by` keys the table's grain does not fall within is no longer a
    partial (`BuildDatasource.holds_partial`), and a table storing the
    requested value itself is not rolled up for it.

  On main, 87 of 2,792 cases answer wrong (40 aggregates of the value in
  four spellings, all 8 rowset members, 39 of 64 persist round trips); none
  now. WHERE and HAVING over the value, and rowsets of it, held on main
  (0 of 1,920).

- **ClickHouse read a NULL as its type's default** (`Padding.lean`;
  `tests/engine/test_clickhouse_null_laws.py`). ClickHouse types are NOT
  NULL unless wrapped in `Nullable`, and its defaults fill a missing value
  with `0` or `''`. Running the window and select-grain law suites on chdb
  found five places the dialect let that through:
  - An outer join padded with `0`: `select id, count(oid)` counted 1 order
    for a customer with none, and `max(amt)` over negative amounts was 0
    (`Padding.default_pad_counts_unmatched`, `Padding.default_pad_max_raises`).
    A statement with an outer join now ends `SETTINGS join_use_nulls = 1`
    (`ClickhouseDialect.render_settings`), which also reaches its CTEs.
  - `lag`/`lead` past a partition's edge returned `0` for a NOT NULL
    operand; the operand is now `toNullable` (36 window cases).
  - `x::int` raised on any NULL, as `CAST(x AS Int64)` targets a NOT NULL
    type; a scalar cast now targets `Nullable(T)` (`Padding.cast_keeps_null`).
  - A NULL-safe join key `a = b or (a is null and b is null)` has no join
    key ClickHouse can find, so it refused every join on a nullable key
    (12 select-grain cases, 70 window-group cases); it now renders `a <=> b`.
  - A `date`/`datetime` constant was bound as a parameter, which reaches
    ClickHouse as a string: `date_trunc(t, month)` raised. Those types now
    render as typed literals (`INLINE_PARAM_DATATYPES`).

  On main, 132 ClickHouse cases fail across the suites (14 of 28 in the
  NULL suite, 36 window, 70 window-group, 12 fixed-aggregate); none now.
  The window-order and fixed-value lifecycle suites held on ClickHouse.

- **ClickHouse and SQLite broke the function and type laws** (0.3.466;
  `Functions.lean`, `Types.lean`). The function, scalar and type law suites
  now run on chdb too; their harnesses had no ClickHouse DDL. On ClickHouse:
  - `f::int` truncated (`25.8` was `25`) and `round(f, 0)` of a float was
    half to even (`-2.5` was `-2`) (`Functions.trunc_cast_is_not_round`,
    `Functions.half_even_cast_is_not_round`). A float now rounds as
    `sign(x) * floor(abs(x) * 10^n + 0.5) / 10^n`
    (`Functions.sign_round_is_round`), and a cast of a float or a decimal to
    an integer rounds first.
  - `date_diff(a, b, week)` counted Monday boundaries (Sunday to Monday was
    1) (`Functions.monday_boundaries_is_not_week_diff`); it is now whole
    7-day spans of the day difference.
  - `n % 3` of a decimal took the remainder of its unscaled integer
    (`7.5 % 3` was `0`, `7.6 % 3` was `0.0001`)
    (`Types.integer_rem_drops_fraction`); it renders
    `x - m * trunc(x / m)` (`Types.rem_by_trunc`).
  - `greatest(i, f)` of an integer and a float raised; the integers are
    widened to the float the expression is typed.
  - `date_trunc(t, day)` was a DateTime, typed DATE; it is now `toDate`.
  - A persisted `numeric(p, s)` column was created as `Decimal64(4)(p,s)`,
    which raises; `numeric(p, s)` now renders `Decimal(p,s)`
    (`NUMERIC_TYPE_NAME`).

  On SQLite, `%` casts both sides to integers, so `f % 3` and `n % 3` dropped
  the fraction (`2.79 % 3` was `2`; `Types.integer_rem_drops_fraction`); a
  fractional operand now renders `mod(x, m)`. The copy suite compared a live
  value to its stored copy, which share the error, so
  `test_remainder_keeps_the_fraction` holds `%` to a reference.

  On main, 49 cases fail: 16 of 81 ClickHouse function cases, 25 of 82
  ClickHouse type cases, and 8 of 12 SQLite remainder cases; none now. The
  scalar suite held on ClickHouse (48 cases).

- **`x / 0` had five answers, and a persisted copy forgot its NULLs**
  (0.3.469; `NullReject.lean`). A zero divisor gave `inf` or `nan` on DuckDB,
  `inf`/`nan` or an error on ClickHouse (a float or a decimal), an error on
  Postgres, NULL on SQLite and MySQL, and 0 on BigQuery and Snowflake. `x / 0`
  and `x % 0` are now NULL on every dialect: the divisor renders
  `nullif(y, 0)` unless it is a nonzero literal, and BigQuery renders
  `safe_divide` (`NullReject.guarded_div_strict`). Following from it:
  - the nullability inference took `/` as total, so `x / y` of non-null
    columns was non-null; on SQLite, where `/ 0` was already NULL, a persisted
    `q <- x / y` read back under `q is not null` kept the NULL row
    (`NullReject.div_zero_not_total`). `/` and `%` are now
    `NULL_INTRODUCING_FUNCTIONS`, except by a nonzero literal, which keeps
    `x / 100` as nullable as `x` (`NullReject.literal_divisor_total`).
  - BigQuery's `coalesce(safe_divide(x, y), 0)` read a NULL dividend as 0
    (`NullReject.zero_fill_not_strict`), and Snowflake's `div0` a zero
    divisor (`NullReject.div0_zero_is_a_value`). Neither has an engine in CI;
    `tests/dialect/test_function_law_renderings.py` pins the renderings.
  - BigQuery has no `%` operator; `%` renders `MOD`.

  A persist declared every column of the datasource it creates non-null,
  whatever the select wrote: a `?` column, a quotient, `x + 1` of a `?` column,
  `sum(v)` over a `~` join. A read of the copy then dropped `x is not null` and
  returned the NULL rows, on every engine
  (`NullReject.undeclared_copy_keeps_null`); on ClickHouse the column was NOT
  NULL and stored the NULL as 0, so `count(x)` counted it
  (`NullReject.not_null_column_stores_zero`). A created datasource now binds
  `?` every column the planned write can hold NULL in (any CTE's nullable
  columns and the outputs derived from them, `written_nullable`;
  `NullReject.inferred_copy_sound`), and ClickHouse declares those columns
  `Nullable` (`ColumnInfo.nullable` now reads the `?`; it read `optional`,
  which nothing sets).

  On main, 24 of the 32 cases of `tests/core/test_null_division_laws.py`
  fail: every DuckDB and ClickHouse zero-divisor case, every persisted-copy
  case on all three engines, the nullability case and the ClickHouse DDL
  case; none now.

- **`like`, `ilike` and `contains` meant different things per engine, and a
  ClickHouse string lost its backslashes** (0.3.470; `StringMatch.lean`).
  `trilogy/core/like_patterns.py` now states one pattern language: `%`, `_`,
  and a backslash that makes the next character literal. `like` keeps case,
  `ilike` folds it, `contains` is a case-folded substring test, and a NULL
  operand gives NULL. Every dialect renders that:
  - SQLite's LIKE folds ASCII case, so `v like 'A%'` matched `abc`
    (`StringMatch.sqlite_like_folds_case`). `like` renders `GLOB` there: a
    literal pattern is translated at compile time (`to_glob`,
    `StringMatch.glob_sound`), a computed one by a `replace` chain.
  - DuckDB and SQLite had no LIKE escape, ClickHouse, Postgres, MySQL and
    BigQuery escape with a backslash, so `a\%c` matched `a\xc` on one engine
    and `a%c` on the other (`StringMatch.unescaped_wildcard_matches_more`).
    Every dialect that takes one renders `ESCAPE '\'`, and a literal pattern is
    written with its specials escaped (`canonical`,
    `StringMatch.escaped_literal_exact`; on SQL Server `[` too). ClickHouse
    keeps the backslash before an ordinary character
    (`StringMatch.clickhouse_keeps_ordinary_escape`), so a computed pattern is
    rewritten there (`StringMatch.ch_strip_sound`).
  - `ilike` rendered verbatim on BigQuery, SQL Server, Presto and Trino, which
    have no ILIKE; it is `lower(x) like lower(p)` there.
  - `contains(s, t)` was case-insensitive on DuckDB, SQLite and BigQuery,
    case-sensitive on ClickHouse (`StringMatch.clickhouse_contains_keeps_case`)
    and Snowflake, and `CONTAINS(s, t)`, not a substring function, on Postgres,
    SQL Server, Presto and Trino. Each now folds case
    (`StringMatch.contains_is_folded_infix`); SQL Server, whose `CHARINDEX`
    finds no empty needle, matches `'%' + escaped(t) + '%'`.
  - ClickHouse reads a backslash in a string literal as an escape, and its
    renderer and chdb's parameter inlining wrote one undoubled: `where v =
    'a\b'` matched nothing, `'\x'` failed to parse, and a persisted `'\n'` was
    stored as a newline (`StringMatch.backslash_literal_halved`). Both now
    double it (`StringMatch.ch_literal_roundtrip`).
  - The executor's colon escaping read `\'` as an escaped quote on every
    dialect, so `ESCAPE '\'` on DuckDB or SQLite swallowed the next bind
    parameter. It reads a backslash as plain on standard-SQL dialects
    (`STRING_LITERAL_BACKSLASH_ESCAPES`).

  A pattern with no wildcard is that string's equality
  (`StringMatch.exact_pattern_is_eq`), and the parser now plans it as one:
  `city like 'Boston'` read the whole table beside a partition whose
  `complete where` is `city = 'Boston'`, and now reads the partition.

  On main, 25 of the 45 cases `tests/core/test_string_match_laws.py` runs
  fail: every literal and computed-pattern case on all three engines, the
  ClickHouse `contains` case, SQLite's NULL case, the three equality-planning
  cases, the persisted copy on all three engines and three ClickHouse literal
  cases; none now.

- **String functions counted bytes on ClickHouse, read positions per engine,
  and replaced or extracted differently** (0.3.471; `Strings.lean`). DuckDB
  and SQLite agree on every `substring(s, start, n)` of a 17-by-17 grid of
  positions, so they are the reference; every other dialect renders it:
  - ClickHouse's `length`, `substring` and `position` and MySQL's `LENGTH`
    count UTF-8 bytes: `len('日本')` was 6, and `substring('日本語', 3, 2)`
    split a character (`Strings.byte_length_counts_bytes`,
    `Strings.byte_position_counts_bytes`). They render `lengthUTF8`,
    `substringUTF8`, `positionUTF8` and `CHAR_LENGTH`; ClickHouse's `upper`
    and `lower` were ASCII-only and render `upperUTF8` / `lowerUTF8`.
  - Positions outside `start ≥ 1, n ≥ 0` meant different things: ClickHouse
    read start 0 as empty and a negative count as "all but the last"
    (`Strings.clickhouse_zero_start`, `Strings.clickhouse_negative_count`,
    112 of the 289 grid cells), and Postgres and SQL Server read a negative
    start as a window before the string (`Strings.standard_negative_start`).
    Every engine agrees once `start ≥ 1` and `n ≥ 0`, so a dialect that is not
    the reference clamps other positions into that form
    (`render_window_substring`, `Strings.clamp_exact`); a positive literal
    start and a non-negative literal count render as before.
  - `regexp_replace` replaced only the first match on DuckDB and Postgres
    and every match elsewhere (`Strings.replace_first_only`); both now pass
    `'g'`.
  - ClickHouse's `extract` ignored the group asked for, returning group 1 for
    `regexp_extract(s, p, 2)` and for `0` (`Strings.clickhouse_extract_ignores_group`);
    an explicit group renders `regexpExtract(s, p, g)`.
  - On dialects with no engine in CI: BigQuery's bare `TRIM` strips every
    whitespace character (`Strings.bigquery_trim_strips_tabs`), so it trims
    `' '`; SQL Server has no `length` or `STRPOS` and its `LEN` drops trailing
    spaces, so length is `LEN(s + 'x') - 1` (`Strings.marker_len`) and
    `strpos` is `CHARINDEX` with an empty needle found at 1
    (`Strings.charindex_misses_empty`); Snowflake has no `STRPOS` and renders
    `POSITION`.

  Two plans got smaller. `like '%'` keeps every non-NULL string
  (`Strings.percent_matches_all`), so the parser states it as `is not null`,
  which the NOT NULL strip can drop. And the strip now drops
  `x is not null` beside a sibling of the same AND that rejects NULL in `x`
  (`x = 'b'`, `x like 'a%'`, an OR of such): `Strings.sibling_rejects_null`.

  On main, 12 of the 52 cases `tests/core/test_string_function_laws.py` runs
  fail: every ClickHouse length, substring, strpos, case, `regexp_extract` and
  persisted-copy case, DuckDB's `regexp_replace`, and four planning cases;
  none now.
- **A literal folded by the parser and a cast rendered per dialect disagreed
  with the engine** (0.3.472; `Casts.lean`). The parser folded `null = null`
  to TRUE and `1 = null` to FALSE, where a column holding the same values
  compares UNKNOWN (`Casts.null_eq_null_folded_true`,
  `Casts.literal_substitution_changes`); `where null = null` kept every row.
  A CASE whose every arm folded false and had no ELSE rendered `CASE END`,
  which no engine parses (`Casts.empty_case_rendered`); it is NULL now
  (`Casts.no_arm_is_null`). `'t'::bool` and `'1'::bool` folded to FALSE
  (`Casts.capitalize_fold_misreads_t`), and `'3.14159'::numeric(10,2)` folded
  to all five digits, which SQLite could not bind; the fold now reads a bool
  by `trilogy.core.casts.text_to_bool`, refuses a string with no reading,
  and rounds a decimal half away to its scale. `1 < null` raised a
  `TypeError` at parse.

  A cast to `numeric(p, s)` truncated on ClickHouse (`1.005` was `1.00`;
  `Casts.clickhouse_rescale_truncates`) and kept every digit on SQLite
  (`Casts.sqlite_keeps_digits`); both round half away now. SQLite read
  `'true'` as `0` (`Casts.sqlite_true_is_false`) and kept `2::bool` as `2`,
  which `= true` misses (`Casts.sqlite_int_bool_keeps_value`); BigQuery and
  Presto refuse `'t'` and `'yes'` (`Casts.bigquery_refuses_t`); a bool cast
  to a string was `'1'` on SQLite, MySQL and SQL Server
  (`Casts.bool_text_is_digit`). Each renders the reference now. Postgres has
  no `string`, `bytes` or `double` type, SQL Server no `string`, `bool`,
  `double` or `timestamptz`, and MySQL casts to `SIGNED`, not `INTEGER` or
  `BOOLEAN`; each now names a type it has.

  `sqrt(-1)` was `nan` on DuckDB and ClickHouse and NULL on SQLite, and
  `log(0)` was `-inf` (`Casts.nan_is_not_null`); both are NULL outside their
  domain on every dialect (`Casts.domain_guard_exact`), and a base of 1 is a
  NULL change of base. Both functions were listed total, so a persisted copy
  of `sqrt(i)` declared its column non-null, and reads of it dropped
  `r is not null` and returned NULL rows; they are NULL-introducing now
  (`Casts.domain_null_introducing`).

  On main, 49 of the 83 cases `tests/core/test_cast_laws.py` runs fail; none
  now.

- **A string cast to a number or a date read differently on every engine**
  (0.3.473; `Readings.lean`). ClickHouse's `CAST` read `' 12 '`, `'1.5'` and
  `'1e3'` as an integer as NULL (`Readings.clickhouse_refuses_space`); SQLite
  read the longest numeric prefix, so `'abc'` was 0, `'1e3'::int` was 1 and
  `'12abc'` 12 (`Readings.sqlite_reads_prefix`), and truncated `'2.5'::int`
  to 2 (`Readings.sqlite_truncates_fraction`); MySQL read a prefix as SQLite
  did; DuckDB raised on any string with no reading (`Readings.duckdb_raises`).
  `'2020-02-30'::date` was March 1st on SQLite and ClickHouse and
  `'2020-13-01'` was 1970-01-01 on ClickHouse
  (`Readings.rolled_day_is_not_the_day`,
  `Readings.clickhouse_month_thirteen_is_epoch`), and SQLite read `'1.5'` as a
  Julian day (`Readings.sqlite_julian_day`). One reading
  (`trilogy.core.casts.text_to_number`, `text_to_date`) is rendered now: a
  pattern guard (`regexp_full_match`, `match`, `REGEXP`, and on SQLite a
  conjunction of GLOBs, `Readings.glob_number_exact`) around the engine's own
  read, and NULL for a string with no reading, a bool spelling included. A
  date is DuckDB's `YYYY-M-D` or `YYYY/M/D` with an optional time, as
  TPC-DS's `'1980/5/3'::date` birth dates need; a float also reads `inf` and
  `nan`. The guard reads its operand as text, since a `string` concept can be
  bound to a column the engine holds as a date (TPC-DS's `_date_string`). The
  parser's fold of a literal reads the same way (`'1.5'::int` and
  `'1e3'::int` raised a Python `ValueError`) and still refuses a literal with
  no reading. A folded infinite float rendered `CAST('inf' AS REAL)`, which
  SQLite reads as 0 (`Readings.sqlite_text_infinity_is_zero`); it renders
  `9e999` there.

  The cast was listed NULL-strict and not NULL-introducing, so a persisted
  copy of `s::int` declared its column non-null and `x in S` over a set of
  reads rendered plain equality, dropping a NULL probe that matches the NULL
  member by identity (`Readings.null_free_claim_drops_match`); both read it as
  NULL-introducing now (`Readings.read_null_introducing`). The membership test
  found a ClickHouse bug of its own: its decorrelation of `exists (... where m
  <=> x)` lost the NULL match, so `i in m` over any nullable set dropped a
  NULL `i` and `not in` kept it. ClickHouse renders an uncorrelated `IN`
  with an explicit NULL-member check now.

  On main, 84 of the 120 cases `tests/core/test_text_read_laws.py` runs
  fail; none now.

- **A string cast to a datetime read differently on every engine, and a
  number past its target's range saturated or raised** (0.3.474;
  `Instants.lean`, `Readings.lean`). A string cast to `datetime` or
  `timestamp` was a bare CAST: DuckDB raised on any string with no reading,
  and its TIMESTAMP cast dropped a zone, so `'12:34:56+02:00'` was 12:34:56
  where SQLite and ClickHouse read 10:34:56 UTC (`Instants.duckdb_drops_zone`);
  a zoneless string cast to TIMESTAMPTZ was read in the session's zone.
  `'2020-01-05 24:00:00'` was the next midnight on DuckDB and ClickHouse and
  the text `24:00:00` on SQLite (`Instants.hour_24_is_not_a_clock`);
  `'2020-02-30 00:00:00'` was March 1st on SQLite
  (`Instants.rolled_instant_is_not_the_instant`); ClickHouse read
  `'2147483648'` as seconds since 1970, `'1.5'` as a day in 2026 and
  `'20200105'` as a day (`Instants.clickhouse_epoch_seconds`); SQLite read
  `'1.5'` as a Julian day, refused a leading space, a one-digit month and
  `2020/01/05`, and refuses a zone past 14 hours
  (`Instants.sqlite_zone_limit`). One reading (`trilogy.core.casts.text_to_datetime`)
  is rendered now: a date, an optional `HH:MM:SS[.f]` and an optional zone
  (`Z`, `+HH`, `+HHMM`, `+HH:MM`), naming the UTC instant, truncated to the
  engine's precision (microseconds, ClickHouse milliseconds, SQLite whole
  seconds). `date(s)`, `datetime(s)` and `timestamp(s)` of a string are its
  cast now; each rendered a bare CAST or `toDate`, which raised on DuckDB and
  ClickHouse and rolled the day on SQLite. A literal folds the same way
  (`fromisoformat` read `'20200105'` and kept a zone unconverted), a folded
  `timestamp` is an aware UTC instant, and on SQLite a folded instant is
  inlined as `datetime('...')`: bound as a parameter, its isoformat text
  (`+00:00`, microseconds) never equalled a read
  (`Instants.bound_text_is_not_datetime_text`).

  A numeral past its target's range is NULL, as DuckDB's `TRY_CAST` gives:
  SQLite's CAST saturated `'99999999999999999999'::int` to 2^63 - 1
  (`Readings.saturation_is_not_the_value`); ClickHouse's
  `accurateCastOrNull` from a decimal raised `Convert overflow`, failing the
  whole query over one such row (`Readings.clickhouse_overflow_raises`); and
  SQLite and ClickHouse kept `'12345678901.25'::numeric(12,2)`
  (`Readings.decimal_precision_unchecked`). The guard reads the rounded value
  (`Readings.round_can_leave_range`); on SQLite a whole numeral is compared
  with the 64-bit bound digit by digit (`Readings.digit_compare_exact`). A
  literal past the 64-bit range or the declared precision is refused.

  On main, 103 of the 124 cases `tests/core/test_instant_read_laws.py` runs
  fail; none now.

- **A value cast to a string had a text per engine** (0.3.475;
  `Writings.lean`). SQLite's CAST wrote a REAL at 15 significant digits on
  SQLite 3.45, so `0.1 + 0.2` was `'0.3'` and read back as another double
  (`Writings.sqlite_fifteen_digits`), and at 17 on 3.53
  (`'0.33333333333333332'`); ClickHouse wrote the float 1.0 as `'1'` and
  `1e20` as twenty-one digits (`Writings.clickhouse_drops_point`); SQLite and
  ClickHouse wrote a `numeric(12,2)` 3.00 as `'3.0'` and `'3'`
  (`Writings.scale_dropped`); ClickHouse wrote a `DateTime64(3)` with its
  padded milliseconds (`'.250'`, `'.000'`; `Writings.clickhouse_pads_fraction`);
  and DuckDB wrote a timestamp in the session's zone
  (`Writings.session_zone_written`). One text (`trilogy.core.casts`) is
  rendered now: a float as Python's `repr` (DuckDB's own VARCHAR; SQLite picks
  the fewest of 15 to 17 printf digits that read back, ClickHouse lays out
  `toString`'s shortest digits again), a decimal with exactly its declared
  scale, an instant with its fraction's trailing zeros dropped, and a
  timestamp at UTC followed by `+00:00`. A float literal is cast to a double
  first, so a float DuckDB computes as a DECIMAL (`n + 1.5`) writes `'2.5'`,
  not `'2.5000'`, and a decimal is cast to its declared type, so DuckDB's
  DOUBLE `avg(n)` and DECIMAL(12,2) `round(n, 2)` of a `numeric(12,4)` write
  four places as SQLite and ClickHouse do.

  ClickHouse divided a decimal at the dividend's scale, so `n / 3` of a
  `numeric(12,4)` was 0.3333 where the declared type of a decimal quotient is
  a double (`Writings.clickhouse_decimal_quotient`); it divides as a Float64
  now.

  On main, 24 of the 58 cases `tests/core/test_text_write_laws.py` runs fail;
  none now.
- **A rendering named its operand hundreds of times** (0.3.476;
  `Sharing.lean`). SQLite's datetime read named its operand 756 times in
  ~120 kB of its own text, a date read 162 times and a float write 42 times,
  so `cast(cast(cast(s as datetime) as string) as datetime)` was 77 MB of SQL
  (`Sharing.sqlite_instant_blowup`); ClickHouse's datetime write of a read
  named it 29 times and the same three levels were 2.1 MB
  (`Sharing.clickhouse_instant_blowup`). The nesting also overflowed the
  100-deep parser stack of SQLite before 3.46 (Ubuntu 24.04's 3.45.1), so
  every datetime read raised `parser stack overflow` there. A random operand
  was drawn once per use, so SQLite's float write chose its digit count and
  layout from one draw and printed another (`Sharing.inline_redraws`). Each
  operand is bound once now: on SQLite a correlated subquery per level of
  named parts, with an OFFSET so the flattener does not inline the levels
  back (`Sharing.flattened_program_blowup`: 1,866 compiled instructions
  instead of 291, and a datetime read 12 times slower than bound); an
  operand with no column stays inline, as SQLite evaluates an uncorrelated
  subquery once per query (`Sharing.hoisted_draw_is_shared`). On ClickHouse
  a date or instant read, an instant write and a clamped substring bind with
  `arrayMap`; a number read stays inline, as ClickHouse computes a repeated
  expression once and the lambda doubled its time. The zone of a SQLite
  instant read is now `ltrim` of the tail, with the fraction's shape checked
  in the guard, which saves a level.

  Over 100k rows a SQLite datetime read went from 13.6 s to 1.1 s, a date
  read from 5.0 s to 0.9 s and a float write from 0.52 s to 0.23 s; a
  ClickHouse datetime read from 240 ms to 70 ms. On main, 24 of the 51 cases
  `tests/core/test_bound_operand_laws.py` runs fail (the SQLite nesting case
  runs out of memory), and 37 of 126 SQLite cases of the read and write law
  suites fail on SQLite 3.45; none now.

- **A table at its own grain could not answer an aggregate of its own
  columns alone** (0.3.477; `ValueSet.lean`). `fits (fit_class: cls, n:
  n_by_cls) grain (cls)`, with `cls` derived from a row property or a
  property of a key `fits` does not store, answered `select cls, n_by_cls`
  but raised `NoDatasourceException` for `count_distinct(cls)`, `min(cls)`,
  `sum(n_by_cls)` and `count(n_by_cls)` once the row table was hidden, as a
  datasource `assert` hides it. Two rules were missing:
  - the binding-only walk followed lineage arguments, while the graph also
    reads a stored aggregate on its grain keys, so `cls` under `sum(n_by_cls)`
    was rebuilt from `species` instead of read from `fits`. The walk now
    follows the graph's own upstream edges (`concept_graph.upstream_concepts`).
  - a repeat-blind aggregate reads only its argument's values
    (`ValueSet.value_set_min_exact`, `value_set_max_exact`,
    `value_set_count_distinct_exact`), so where no datasource binds the
    argument's row identity, a complete binding of the argument is the
    identity it is read at (`concept_graph._reads_value_set`). `count(cls)`
    reads repeats (`ValueSet.value_set_misses_repeats`) and is still
    refused. It equals the re-sum of `count(id) by cls` over the non-null
    classes (`ValueSet.count_column_from_row_count`), not over every class
    (`ValueSet.count_column_counts_null_group`); that rewrite is not
    implemented.

- **A city's species lookup read the city's tree file** (0.3.485;
  `Cost.lean`, "Under the query's WHERE"). The Urban Tree Reporting species
  page asks `select common_names[1], tree_form, growth_rate` under
  `city = 'USBOS'`: the species with a tree in the city, looked up on the
  enrichment table (`Cover.exists_by_value`). Both a `complete where
  city = 'USBOS'` tree table and the `(city, species)` count summary answer
  it, and `Cost.partial_and_summary_incomparable` says neither stores fewer
  rows, but a scan reads only what the WHERE keeps, and there the summary
  reads one row per species and the table one per tree
  (`Cost.filtered_dominated_le`). The network search ranked the summary as
  "read in full beside a pre-filtered twin" and broke the remaining tie by
  name; `dominated_reads` now counts the tree table, not the summary. The
  same card under the nativeness cross-filter still read the trees: the
  network search marked every summary filter-sensitive for a WHERE on
  `native_locality_bucket`, a species property, without the
  property-of-a-grain-key exemption the select path already applies
  (`Cover.joined_case_exact`). The existence shapes in
  `tests/discovery/test_cheapest_source_laws.py` found two more:
  - `select species where city in ('A', 'B')` read the trees: a literal
    `in` list reports one empty existence group, which the condition prune
    read as a subselect the summary could not apply.
  - a `partial datasource` summary (no arm, or an arm the WHERE does not
    imply) joined between a city-grain summary and the species table paired
    every city with the species of its own rows only: `select form where
    city in ('A', 'B')` lost city B's linden. A source holding an unknown
    subset of its rows (no `~` claim) may end a join path but is no longer
    the only link between two others.

- **A WHERE on a stored group value read the trees at a dimension's grain**
  (0.3.486; `Rollup.lean`, "Filters on a stored group value"). `select
  tree_form, sum(height) where sum(height) by city, species > 3` beside a
  `(city, species)` summary is the summary rows the gate keeps, joined to
  the enrichment table on `species`, re-summed per form
  (`Rollup.group_value_filter_joined_exact`); filtering after the re-sum
  tests each form's total (`Rollup.joined_group_filter_after_resum_misfilters`).
  `_plan_joined_filter_rollup` already built that plan, but the root gate
  (`_finer_filter_reaches_rollup`) required every demand beside an
  aggregate atom to be a stored column of the summary, so `tree_form` sent
  it to the base rows. A dimension's column keyed on the summary's grain now
  passes (`aggregate_rollup.joinable_property`, shared with the source
  pin). 30 of the 105 group-value cases in
  `tests/discovery/test_rollup_resolution_laws.py` (the `form` and
  `city_form` grains) read the trees on main; answers were right either way.
  A CASE over `tree_form`, and a grand total under `... or tree_form =
  'linden'`, still read the base rows.

- **A WHERE on a coarser group value read the trees, and the pushdown that
  serving it exposed read a partial as the value** (0.3.487; `Rollup.lean`,
  "Filters on a group value at a coarser grain"). `select species,
  sum(height) where sum(height) by city > 6` beside a `(city, species)`
  summary is the summary rows gated by the city's re-sum, joined back on
  `city`, then re-summed (`Rollup.coarse_group_value_filter_exact`). The root
  gate never offered the summary: `_conditions_supported` read
  `sum(height) by city` as a column the summary must bind. Under `joined`
  (the pinned joined plan) an aggregate at a grain inside the summary's now
  passes, since that plan computes it in its own group. Serving it surfaced
  a wrong answer in predicate pushdown: the gate's group re-sums the
  summary's `h` under the gate's own address, so the scan below it holds one
  partial per species, and the WHERE was pushed onto it (`select sum(height)
  where sum(height) by city > 6` answered 7, not 17;
  `Rollup.coarse_gate_on_partial_misfilters`). A predicate no longer pushes
  into a parent whose child re-aggregates a column it reads
  (`_parent_holds_partial`). A row column beside the gate that the target
  does not group by (`... and species != 'Tilia'` at `tree_form`) widens the
  pinned request past the target, and the search that took over re-maxed the
  gate at `(species, tree_form)` (wrong) or failed to bind it, so those
  shapes still read the trees (`_coarse_gate_beside_row_columns`). 172 of the
  280 cases in `test_coarse_group_value_filter_reads_summary` read the base
  rows on main; answers are the same either way.

- **A re-sum beside its own partials was joined on the partial** (0.3.488;
  `Rollup.lean`, "A re-sum beside the rows holding its partials").
  `select tree_form, sum(height) as v, sum(sum(height) by city) by * as w
  where species = 'Acer'` returned no rows beside a `(city, species)`
  summary. The plan held `v` per `(tree_form, city)` in one node and its
  re-sum per `tree_form` in another, and join resolution paired the two on
  every column they share, `v` included: a group whose partials differ from
  their total (`broadleaf`: 3 and 7 against 10) or are NULL lost its row
  (`Rollup.partial_is_not_a_key`). Unfiltered, a dedup folded the re-sum
  node away and hid the bug; a WHERE applied in both nodes stopped the fold.
  A partial a side still re-aggregates is no join key
  (`get_node_joins`); joined on the group key alone each row reads its
  group's value (`Rollup.resum_lookup_exact`). 15 of the 320 cases in
  `test_resum_beside_other_grain_keeps_every_group` return wrong rows on
  main.
- **A gate on a re-sum of a stored value failed to plan, and a coarse gate at
  the summary's own grain read the trees** (0.3.488). `select tree_form,
  sum(height) where sum(sum(height) by city, species) by city > 6` raised
  "Missing source map entry for local.species" with the summary in scope:
  the FINAL carried the join key `species` through a dedup group whose inner
  merge held it as a hidden handle, and `_widen_scan_chain` counted a hidden
  output as carried. It now unhides it. `select city, species, sum(height)
  where sum(height) by city > 6` read the trees: `get_rollup_concepts`
  offers no rollup to the summary's own grain, so the joined plan was never
  tried. Under a coarse gate it now is; the re-sum is an identity group
  (`Rollup.coarse_gate_at_summary_grain`). 60 of the 336 cases in
  `test_coarse_group_value_filter_reads_summary` (the summary's grain, and
  the `nested` gates) read the trees or raised on main.
- **An aggregate member of an IN list lost its grain** (0.3.489;
  `SelectGrain.membership_pin_misreads`). `select city, count(tree_id) where
  count(tree_id) by species in (1)` returned no rows, with or without a
  summary: the `in` form builds a `SubselectComparison`, whose factory built
  its left side inline, dropping the `by`, so the gate read each city's own
  count, and the planner placed it as a HAVING. `=` and a parenthesized
  member were right. The member is now instantiated as a concept at its own
  grain, as either side of a plain comparison is. 42 of the 56 IN-list gates
  in `test_coarse_group_value_filter_reads_summary` (`in_list`,
  `form_in_list`) return wrong rows on main, and with the fix they read the
  summary.
- **A HAVING over an output's own aggregate failed to render beside a
  summary** (0.3.489). `select city, sum(height) as v having sum(height) by
  city > 6` raised "Missing source reference to local.height". The select
  pins `v` to `sum(height) by city`, so build-time HAVING normalization
  found the HAVING aggregate's signature among the outputs and skipped
  promoting it, but never pointed the HAVING at `v`. Rendered inline, it read
  `height`, which the summary scan does not carry. It now reads the output.
  All 120 cases of `test_having_on_own_grain_aggregate_reads_output` raise on
  main.
- **A gate at a dimension's column reads the summary** (0.3.489;
  `Rollup.dimension_gate_exact`). `select city, sum(height) where
  sum(height) by tree_form > 6` read the trees. `sum(height) by tree_form` is
  a function of each summary row (`tree_form` is keyed on `species`), so
  `keyed_aggregate` now accepts a grain of the summary's keys and dimension
  columns keyed on them. `_plan_joined_filter_rollup` computes the gate
  grouped by its own grain, never by the key the column hangs off (0.3.488's
  probe grouped it by `species`: `Rollup.dimension_gate_by_its_key_misfilters`),
  joins the dimension columns onto the summary rows first, and joins the gate
  onto those rows on its whole grain. Joined in one merge, a `(city,
  tree_form)` gate paired with the scan on `city` alone and kept every
  `tree_form` of a passing city (`Rollup.gate_joined_on_part_of_its_grain_misfilters`;
  20 wrong-row cases mid-round). 212 of the 548 cases in
  `test_coarse_group_value_filter_reads_summary` read the trees on main.
- **A property selected beside its key was read off a group without the
  key** (0.3.490; `SelectGrain.property_without_its_key_misjoins`). `select
  city, species, tree_form, max(height) by city, tree_form as g, count(tree_id)`
  returned 10 rows for 5, with or without a summary, pairing each species
  with every form of its city. The bare count groups by `(city, species)`
  (`tree_form` is a property of `species`), and the FINAL cover took
  `tree_form` from the more downstream `(city, tree_form)` group, which the
  merge could join on `city` alone. `elect_cover` now prefers a candidate
  carrying the property's selected key (`property_with_its_key_exact`). A
  WHERE gate at `(city, tree_form)` beside the same select misjoins the same
  way. Found by a random sweep against an independent SQL oracle; the law
  harness compares with and without the summary, and both shared it.
- **A coarse gate beside a key and its dimension column misfiltered with a
  summary** (0.3.490; `Rollup.gate_resummed_at_target_misfilters`). `select
  species, tree_form, count(tree_id) where sum(height) by city > 8` returned
  `[('Acer', 'broadleaf', 3)]` for `[('Acer', 'broadleaf', 1), ('Tilia',
  'linden', 1)]`. The pinned joined plan declined: `tree_form` is no
  component of the reduced target grain `(species)`. The search that took
  over read the gate off the same summary scan as the target and re-summed it
  per species, a HAVING at the select grain. The joined plan now accepts an
  output keyed on the target grain and joins it on like a filter column, so
  the shape reads the summary. Every `species_form` gate in
  `test_coarse_group_value_filter_reads_summary` exercises it.
- **A total gate under an OR misread off a summary** (0.3.490). `select
  city, sum(height) where count(tree_id) by city > 6 or max(height) by * > 6`
  raised "Missing source reference to local.height": the joined plan never
  joins a single-row gate onto the summary rows, and under an OR the caller
  cannot split it off. Declining the joined plan alone gave wrong rows
  (`[('B', 9)]`), and `select city, tree_form, sum(height) where city = 'A'
  or max(height) by * > 6` returned wrong rows on main too: the search read
  the stored `max` as the total of each target group. `total_gate_beside_rows`
  keeps the summary out of any conjunct mixing a total with row columns
  (0 of 972 such shapes wrong, from 30), and they read the trees.
- **A dimension gate beside an unstored gate at the summary's grain
  double counted** (0.3.490). `select city, count(tree_id) where
  count_distinct(tag) by city, species = 1 and sum(height) by city, tree_form
  > 1` returned `[('A', 2), ('B', 4)]` for `[('A', 1), ('B', 2)]`: the joined
  plan cannot source `count_distinct` from the summary, and the search joined
  the `(city, tree_form)` gate onto the other gate's `(city, species)` keys on
  `city` alone (`Rollup.gate_joined_on_part_of_its_grain_misfilters`).
  `_unsourced_beside_dimension_gate` keeps the summary out of that shape.
  Across the three files (`test_rollup_resolution_laws.py`, now with a
  `species_form` grain, `test_coarse_group_value_filter.py` and
  `test_property_beside_key.py`), 47 of 3,604 cases fail on main: 44 return
  wrong rows, 2 raise, and 1 (`city = 'A' or max(height) by * > 6` at `city`)
  is right off the summary, which this guard now leaves for the trees.


- **An oracle over the raw rows found seven more bugs** (0.3.491). 8,000
  random selects (keys including a property beside its key; projected,
  nested, `by` and `?` aggregates; WHERE row atoms, gates and literal
  memberships under and/or/not, parenthesized and bare; HAVING gates) were
  checked against Python evaluating Trilogy's semantics directly
  (`tests/discovery/test_oracle_sweep_laws.py` keeps 600 of them). Main
  failed 108 (44 with wrong rows, 4 rejected by design, the rest raising);
  this round fails 8 (1 with wrong rows, the same 4 rejected), each of them
  failing on main too.
  - A literal membership gate was read as a set lookup
    (`SelectGrain.literal_membership_gate_dropped`). Its existence arguments
    are `[()]`, so placement skipped the FINAL re-filter it gives the
    comparison: `select species, min(height) by * where max(height) by city,
    species in (7, 1)` returned all four species for one. `_reads_a_set`
    reads a literal list as a comparison
    (`literal_membership_is_a_comparison`), and `holds_on_absent_group`
    decides one on an absent key (`count_membership_on_absent`).
  - A key read off a WHERE gate's own group skipped the row atoms
    (`SelectGrain.gate_group_skips_row_atoms`): `where count_distinct(tag) by
    species = 1 and city = 'B'` returned species of city A, while the
    parenthesized spelling was right. `elect_cover` demotes a condition-phase
    candidate, which reads every row by design, when a WHERE row atom never
    reaches it (it keeps a padded region's distinction otherwise).
  - A `by` grain holding a property beside its key's grain joined on the
    other columns alone (`SelectGrain.by_property_without_its_key_misjoins`;
    0.3.490's case with the property not selected): `select city, species,
    max(height) by city, tree_form, count(tree_id)` returned 10 rows for 5.
    `elect_bridges` now elects a keying bridge (the row stream holding the
    determined key) for a pairing of two grouped suppliers on fewer keys
    than one's grain determines of the other's, and the FINAL joins it
    whatever the islands.
  - A gate keyed on a property no FINAL side carries (`where
    count_distinct(tag) by tree_form > 8` beside `city, species`) raised a
    keyless join; `_gate_key_row_stream` now also takes the scan holding it.
  - With a summary, a total beside a summary-served aggregate read the base
    rows without the WHERE (`Rollup.where_filters_every_scan`): `select
    species, sum(height) by *, max(min(height) by species) where species !=
    'Tilia'` returned 17 for 15. The summary's materialized root left the
    WHERE column and `height` in two root buckets. A WHERE row argument now
    co-sources with every root bound beside it (`where_row_arg`); the shape
    reads the trees.
  - `agg(x ? c)` at the summary's own grain beside a gate selected a column
    named after the output (`tree_summary.v0`): `get_alias` matched a stored
    partial only from a finer grain. It now reads the unfiltered partial at
    any grain (`Cover.filtered_sum_exact`); 13 sweep shapes raised.
  - A HAVING aggregate `by` a grain the select grain determines (`having
    sum(height) by tree_form > 5` beside `species`) was rejected as growing
    the grain; `_promotion_grows_grain` reads a property keyed in the select
    grain as determined (`SelectGrain.determined_by_on_grain`).
  12 of the 1,200 sweep cases and 12 of the 13 regressions in
  `tests/discovery/test_where_reaches_keys.py` fail on main.
  - A sole FINAL contributor re-aggregating a gated group re-applied the
    gate at its own grain and raised a keyless join: `select tree_form,
    min(sum(height) by city, species, tree_form) where (min(height) by
    species > 1 or city = 'B')`. The re-aggregate holds only the groups the
    gate kept (`SelectGrain.regrouped_gate_is_applied`), so
    `_group_applies_conditions` now reads a grouping parent's atoms when
    every input is that parent's output or a function of its grain. This
    also plans the `in` spellings the literal-membership fix had turned
    from accidentally right into errors.
- **A wider oracle sweep found eleven more** (0.3.492). 20,000 seeds of the
  0.3.491 generator; 8,000 of them A/B'd: main fails 10 (4 wrong rows, 6
  raising), this round 2 (one shape, failing on main too), with no shape main
  gets right failing here and the summary read on as many shapes as main.
  - An atom over a row column and a finer gate (`tree_form = 'linden' or
    max(height) by city, species = 3`) beside a count by `species`, with
    `tree_form` selected, was applied after the count
    (`SelectGrain.mixed_atom_after_count_misreads`): `tree_form` was peeled
    to a dimension join because the atom held an aggregate, so the atom
    became a species semijoin. A WHERE aggregate is now a mate of the row
    columns beside it, and peels only when every grouping grain, a
    summary-served one included, determines its grain
    (`atom_on_group_key_drops_groups`).
  - A join pair was pruned as implied by another side's pair
    (`SelectGrain.pair_implied_off_its_side_misjoins`): `select city,
    species, tree_form, count(tree_id) where sum(height) by city, tree_form <
    8 or max(height) by species = 6` paired each species with every form.
    `reduce_concept_pairs` prunes a pair only where an earlier join equated
    its side with the side whose pairs imply it.
  - The same mixed atom beside `min(height) by tree_form` (`where
    (tree_form = 'broadleaf' or count(tree_id) by city, species = 1) and
    species = 'Acer'`) raised a keyless join: with `tree_form` kept on the row
    stream, FINAL reads `species` off the filtered rows, not the gate's group.
  - A FINAL re-apply of a gate the filtered branch already regrouped raised a
    keyless join (`not (avg(height) by * = 3 or avg(height) by city, species
    > 8)` beside `min(sum(height) by city, species)` by `tree_form`):
    outputs the branch's own regroup holds are covered
    (`SelectGrain.regrouped_gate_is_applied`).
  - An atom over an aggregate's grain key (`city = 'B' or ...` on a group by
    `city`) was read as decided after the aggregate, so the join plan let the
    group "carry" the atom's other columns and paired two aggregates on
    `tree_form` neither held.
  - With a summary: a dimension's column filters every scan of its key
    (`Rollup.dimension_column_filters_every_scan`; `max(height) by * where
    tree_form is null` read every tree); a scan shared by an `agg(x ? c)`
    partial carries `c` up to the CASE; a gate's twin is not carried as a
    column of a stored partial's rows; and two guards keep the summary out of
    the search when the joined plan declines (a dimension gate at a grain the
    select does not hold beside a stored gate and a row column, and an
    unsourced gate beside a coarse twin of the target), both double counted or
    raised on main.
  28 of the 40 new sweep cases (`FOUND_SEEDS`; the other 12 are the same
  seeds on the model main gets right) and all 15 regressions in
  `tests/discovery/test_where_gate_pairing.py` fail on main.
- **A second oracle family found five more** (0.3.493). The first family's
  next 3,400 seeds held one wrong row; a generator of new spellings
  (`tests/discovery/test_oracle_spellings_laws.py`: keys-only and `tree_id`
  selects, `>=`/`<=`/`!=`, a gate `is null`, two gates compared or
  subtracted, `between`, `coalesce`, a gate inside `agg(x ? c)`, a compound
  HAVING) failed 391 of 20,000 queries on main (199 wrong rows, 192 raising).
  A/B'd against main on the same 20,000: 199 wrong and 192 raising there,
  127 and 146 here, 118 fixed and none main gets right broken; the first
  family's seeds 20,000-25,000 lose their 4 raises. The summary is read on
  as many first-family shapes as main (2,120); on the second it is no longer
  read on 7 keys-only shapes whose summary plan was wrong but happened to
  return the right rows (`select city where min(height) by city >
  min(height) by species` compared `min(lo)` with itself). JOINs: 72,180 on
  main, 72,344 here.
  - Keys split over two filtered branches were paired through rows the
    WHERE never filtered (`SelectGrain.split_keys_pair_unkept`): `select city,
    tree_form, count(tree_id) by tree_form, count(tree_id) by city where
    min(height) by city, species != 7` returned `(B, broadleaf)`. Each key was
    the filtered branch's own, so no FINAL re-applied the gate; the select's
    keys must now be held together by one filtered branch.
  - With a summary, a keys-only select's gate was filtered on the summary's
    partials re-summed at the select's grain
    (`Rollup.gate_partial_resummed_off_its_grain`): `select species where
    sum(height) by city <= 2` grouped `h` by species and returned Tilia. A
    source plan whose own condition reads a partial off its grain is declined,
    and the gate's own group answers; the summary is still read.
  - A `by` value beside a row key entered the select grain
    (`SelectGrain.by_value_as_key_misjoins`): in `select tree_id, sum(height) by
    tree_form as v0, count(tree_id ? ...)` the filter was keyed on `v0`, `v0`
    read as each row's `height`, and the join on it kept one tree of six.
    `minimize_by_bindings` drops a `by` value whose keys the others bind
    (`SelectGrain.by_value_is_no_grain_key`).
  - An extra FILTER side at FINAL was paired on columns of its input rows it
    never emits: `sum(height ? max(height) by tree_form <= 5)` beside `sum(height)
    by city` raised a keyless join on main; it now bridges through the rows.
  - `city = 'B' and city = 'B'` beside a negated gate (sweep seed 2537, the
    lead #956 left) raised "Could not find CTE": a parenthetical folded into
    itself became `X and X`, another CTE identity
    (`SelectGrain.conjunction_idempotent`).

- **The spellings family's wrong rows, 127 to 5** (0.3.494). Over the
  second family's 10,000 seeds on both models (20,000 queries), the branch
  this round started from returned 127 wrong rows and raised on 145; this
  round returns 5 wrong and raises on 119, 148 fixed and none broken. The
  first family's seeds 0-10,000 stay clean.
  - A WHERE was hosted only on the group a filtered aggregate's condition
    reads (`SelectGrain.gate_host_skips_select_rows`): in `select city,
    max(height ? (city = 'A' or sum(height) by * is null)) where (min(height)
    by * = 6 or city in ('B'))` the atom sat on the `sum(height) by *` group,
    and the select's `max` aggregated the raw rows beside that value, returning
    city A. Host election counted the select's aggregate as below the host,
    but only a value of the host is joined in; its rows come straight from the
    scan. An aggregate whose aggregated rows did not pass through a host now
    hosts the atom too (`_hosts_reading_unfiltered_rows`;
    `SelectGrain.where_filters_group_rows`). This was #960's open seed 346 and
    about 100 wrong rows besides.
  - Two groups both carrying a WHERE value (`max(height) by tree_form`) were
    joined on it with `=` beside `tree_form`, dropping the NULL `tree_form`
    group (`SelectGrain.value_pair_drops_null_group`). An aggregate paired
    with itself beside every key of its grain is now decided by the grain's
    pairs (`value_paired_by_grain`).
  - An atom over aggregates of two grains and a row column (`height > 3 or
    sum(height) by species - count(tree_id) by city = 2`) refused to host on
    the row stream because the stream produces `height`; it landed on a
    derived column's group, which rendered both aggregates at the row grain
    (`sum(height)` as `height`). Only the producers of the aggregates are
    excluded now.
  - A grand total's empty-group guard was appended to a disjunctive HAVING as
    `a or b and count(*) > 0`, so a select whose WHERE kept no row returned one
    NULL row. The HAVING is parenthesized (since 0.3.607 the guard is
    `count(*) >= 0` there: such a select is one row).
  12 of the 18 cases in `tests/discovery/test_where_hosts.py` (the other 6
  guard shapes a first cut broke) and 148 of the spellings suite's 994 fail
  on the round's base.

- **The spellings family, seeds 10,000-20,000** (0.3.495). On main these
  20,000 queries returned 14 wrong rows and raised on 124; now 7 and 30, 101
  fixed and none broken. The first family's seeds 0-4,000 return the same
  rows and read the summary on the same shapes.
  - A HAVING `by` the select's rows bind was rejected as growing the grain:
    `select tree_id, max(height ? city = 'A') having count(tree_id) by city >
    2` (and `by v0` beside `city as v0`, the rename finalize writes into the
    `by`). `_grain_determined` read only property-to-key facts; it now reads
    the binding closure and resolves a pure rename
    (`SelectGrain.having_by_bound_key_is_coarser`). This was #960's seed 129
    and about 100 raises; seed 8920's wrong row went with it.
  - `select city, species, min(height ? max(height) by * = 6) where
    (avg(height) by * is null and city = 'B')` returned city B's species. The
    per-key group hosting the WHERE read `avg(height) by *` off the `?`
    total, itself a host of the atom: rejected there, its value was padding
    NULL, and `is null` held (`SelectGrain.gate_read_past_its_host_passes_absent`;
    exact for a null-rejecting atom, `gate_past_host_exact_if_null_rejecting`).
    A host now reads the aggregates of an atom that can hold on an absent
    group off an unfiltered sibling.
  - Promoting the HAVING value routed `select tree_id, species, max(height)
    by tree_form where species = 'Acer' having sum(height) by city, species >=
    2` into the path main takes for the explicit spelling `--sum(height) by
    city, species as s ... having s >= 2`, wrong on main: with the summary, the
    value was read with the rows and then bucketed at its own grain
    `(city, species)`, which the rows joined on `species` alone, doubling
    every tree (`SelectGrain.value_bucket_pairs_short_of_its_grain`). A value
    at a grain the rows determine is projected with the rows.
  15 of the 20 cases in `tests/discovery/test_gate_value_sources.py` fail on
  main (the others are the `is not null` twin, the HAVING spelling of the
  bucketed value, which main semijoined, and the explicit one without the
  summary), and 120 of the 1,120 in it and the spellings suite together.
- **The spellings family, seeds 20,000-30,000** (0.3.496). On main these
  20,000 queries returned 11 wrong rows (six seeds) and raised on 14; now none
  and 12, with no new wrong row or raise. The first family's seeds 0-4,000 stay
  clean; JOINs rise 0.2-0.3% and the summary is read on as many shapes. Seeds 10132, 11682, 19186 and 19236, open after 0.3.495, are fixed.
  - `select city, species, sum(height) by * where (max(height) by city,
    tree_form <= 3 or min(height) by species != 6)` returned `(B, Quercus)`:
    the FINAL cover took `city` off the gate's `(city, tree_form)` group and
    `species` off the `species` group, paired on `tree_form`
    (`SelectGrain.keys_off_two_groups_pair_unheld`). When no winner holds all
    the selected keys, they come off one group that does
    (`_keys_off_one_tuple`; `keys_off_one_stream_exact`).
  - `select species, tree_form, max(height) where min(height) by city,
    tree_form is null` returned every species. The FINAL re-applied the WHERE
    to the side supplying `tree_form`, re-sourced from the enrichment alone,
    while a second scan carried `city` to the gate; the enrichment met the
    gate through no tree and its padding passed
    (`SelectGrain.dimension_side_pads_gate`). A ROOT side holding a gate key
    of an atom that can hold on an absent group carries it itself
    (`_final_extra_sides`).
  - `select count(tree_id ? max(height) by * != 10), ... where (sum(height)
    by * is null and max(height) by city > 3)` returned a row with no row
    kept. The `?` stream read the total off the select's own total, a host of
    the WHERE that kept nothing, through a preserving join. 0.3.495 reroutes
    only atoms that hold on an absent group as a whole, and `max(...) > 3`
    makes this conjunction null-rejecting in `max` but not in the total
    (`SelectGrain.conjunct_read_past_its_host_passes_absent`; exact per
    argument, `gate_arg_past_host_exact_if_rejecting`). The reroute now asks
    per argument (`args_holding_on_absent`).
  - Seed 19186: `(city, tree_form)` came off the `?` filter's row stream,
    whose rows joined only beside the per-city aggregate hosting the WHERE
    (`SelectGrain.key_off_unfiltered_stream_returns_rejected`). The cover
    prefers a source whose rows passed every WHERE atom that can hold on an
    absent group; a one-row total is exempt.
  - Seed 19236: the row stream elected to bridge `min(height) by city,
    tree_form` onto the rows was asked for `tree_form`, held below a dedup it
    was never carried through, so the value met the rows on `city` alone. A
    keying bridge reaches for a stored key below it, through a dedup whose
    outputs determine the key (`SelectGrain.dedup_carries_determined`).
  15 of the 16 cases in `tests/discovery/test_key_sources.py` fail on main.
- **The spellings family, seeds 30,000-40,000** (0.3.497). On main these
  20,000 queries returned 9 wrong rows and one invalid SQL statement (six
  seeds); now 2 wrong rows (seed 30670, a lead), with no new wrong row and as
  many raises. Over seeds 0-40,000 JOINs rise 0.4% and the summary is read on 8
  fewer of 12,912 shapes; the first family's seeds 0-4,000 stay clean.
  - `select city, species, sum(height) by species, sum(min(height) by city,
    species, tree_form) where count_distinct(tag) by city, tree_form < 3`
    returned every row twice. The FINAL re-applied the gate, but the one side
    holding `tree_form` was folded into the sibling rendering `city, species`
    (`_fold_covered_contributors`), so the gate's group met the rows on `city`
    alone (`SelectGrain.gate_paired_short_of_its_grain`). A FINAL gate's grain
    keys now count as needed when folding (`_final_gate_keys`; seeds 35845,
    31847).
  - `select ..., max(height ? ...) where min(height) by species - count(tree_id)
    by * > 3` returned `(A, Quercus)`. The subtraction proves the count
    non-null, so 0.3.496 read it past a host of the WHERE, but a COUNT on a
    group no row formed is 0: `5 - 0 > 3` held on the padding
    (`SelectGrain.count_arg_past_host_passes_absent`). `args_holding_on_absent`
    now includes a COUNT unless a comparison of it to a literal rejects 0
    (seed 39340).
  - `select species, tree_form, sum(height) where (count(tree_id) by tree_form
    < count(tree_id) by species or avg(height) by city, tree_form is null)`
    returned every species. The cover took `tree_form` off the species count's
    own (condition) group, and the FINAL joined a producer of the WHERE's
    arguments FULL, keyed off another producer's columns: species with no kept
    row came back padded and passed `is null`
    (`SelectGrain.lookup_preserved_passes_padding`). The cover reads no output
    off a group producing an argument of a FINAL atom that holds on an absent
    group, and a lookup keyed off another lookup keeps no row of its own
    (`MergeNode.lookups`, `_cap_lookup_joins`; seed 31824).
  - `... where sum(height) by species is null having tree_form = 'broadleaf' or
    sum(height) by city, species < 0` with the summary rendered invalid SQL:
    predicate pushdown moved the HAVING into a group by `(city, species)` as a
    HAVING naming `tree_form`, a property of `species` but no grouped column.
    An atom over an aggregate now pushes into a group only when every row
    column it names is grouped (`_predicate_safe_past_grouping`; seed 35775).
  8 of the 10 cases in `tests/discovery/test_final_gate_lookups.py` fail on
  main.
- **The spellings family, seeds 40,000-60,000** (0.3.499). On main these
  40,000 queries returned no wrong row and raised on 51; now 5 raise, each
  only in a batch (it plans alone), with no new wrong row. The summary is read on 15 more shapes and lost on none, and
  JOINs rise 0.2%. Over seeds 0-40,000 the raises fall from 78 to 9 (5 of
  them batch-only), the same 5 wrong rows remain (the open leads), the summary
  is read on 24 more shapes and lost on none, and JOINs rise 0.14%; the first
  family's seeds 0-4,000 stay clean (one more summary read, one more JOIN).
  - `select city where sum(height) by tree_form < sum(height) by *` raised
    "Could not resolve connections" (22 of the 30 raises on seeds
    40,000-50,000). The rows a total filters are keyed on the `all_rows`
    constant, and reaching `tree_form` joins the trees to the enrichment. The
    cover search found that join, but a joined source plan refused the request
    for not binding the constant, which no scan does. A constant is a literal
    in any projection: the joined plan now carries it inline
    (`SelectGrain.constant_key_pairs_every_row`).
  - That plan exposed a name-class bug. An alias of a row value (`auto s2 <-
    status`, `s2` a pseudonym of `status`) joined the select's pinned read of
    `status` to the alias's class, so the orders' stored column, which stores
    the alias, answered the pinned read. A customer with no order then read
    the padded NULL, not the CASE's `'in-transit'`, and `status is null` kept
    it (`SelectGrain.alias_is_not_the_pinned_read`). A pseudonym the statement
    pins to its select's grain is now no spelling of an alias that is not
    pinned (`BuildEnvironment._pinned_apart`).
  - `select tree_id, avg(height) by species, min(height ? not (tag = 'x')) where
    max(height) by city, tree_form != 6 having count_distinct(tag) by city >=
    2` raised "keyless join". The FINAL plan elected two scans of the trees as
    bridges and paired the species value with only one of them, on `species`.
    The other scan, joined first, also exposed `species`, so the planned one
    was skipped as joining no new island, and the value met the rows with no
    keys (`SelectGrain.keyless_pairing_fans_out`). A bridge that is some
    contributor's only planned partner is now always joined.
  10 of the 10 cases in `tests/discovery/test_total_beside_lookup_gate.py`
  fail on main.
- **A padded side was read as the WHERE's population** (0.3.500,
  `SelectGrain.padded_side_is_not_the_population`). `select city, species,
  tree_form, min(height) by city, tree_form, sum(height ? min(height) by
  tree_form - count(tree_id) by tree_form < 0) where avg(height) by city,
  tree_form is null` returned every species, not Ulmus alone (spellings seeds
  30670 and 1117). The `?` filter's row stream FULL-joins the trees to
  per-form values that applied the WHERE; the FINAL counted that condition as
  filtering the stream, and refused the aggregate that applied it as the
  population because the stream's keys are NULL on its padded rows. A
  condition applied under a side a join pads now filters none of the joined
  rows (`collect_applied_conditions`), and a partner's NULL-keyed rows count as
  passing the WHERE only when that partner applied it
  (`_PartnerFacts.filtered_nullable`). 6 of the 8 cases in
  `tests/discovery/test_padded_population_gate.py` fail on main (the other 2
  are the `is not null` complement).
- **The batch-only raises were a model with a twin of the WHERE's aggregate**
  (0.3.500). The spellings sweep's "Missing source reference" raises that
  planned alone were read as state leaking between statements. Each one
  traces to a single output an earlier select defined (`v0`), and reproduces
  in a fresh executor with that concept declared: `auto xx <- max(max(height)
  by city, species)` beside `select city where max(height) by city, species
  is not null` raised on the summary model. The model's inner `max(height) by
  city, species` displaced the WHERE-scoped twin as the expression's
  canonical concept, the summary scan output the model's name, and the WHERE
  re-derived its value from lineage over a table with no `height`. The
  statement's own concept now keeps the slot. 5 of the 10 cases in
  `tests/discovery/test_declared_twin_gate.py` fail on main (the 5 on the base
  model are controls).
- **Seeds 60,000-90,000 of the spellings family, and the leads #988 left**
  (0.3.501). On main the range returned 13 wrong answers and 1 raise of
  60,000 queries; each traces to one of eight bugs, all fixed:
  - A filtered row value was read as a value of the select's grain
    (`SelectGrain.filtered_value_is_per_row`, seed 12917). `id ? c` built in a
    select by `(city, species)` takes that grain, and the FD facts read the
    grain as a dependency: a projection grouped by `(city, species, id ? c)`
    claimed `(city, species)` and the count over it was read off each tree as
    `1`. A FILTER value's keys are now its FD row, not its grain.
  - A gate's feeder came back as a row (`SelectGrain.gate_feeder_is_no_population`,
    seed 70075). `select tree_id, species where count(tree_id) by tree_form <=
    count(tree_id) by species and tree_form = 'linden'` returned Ulmus with a
    NULL `tree_id`: the merge hosting the counts beside the scan the row atom
    filtered was left to join typing, which preserved the species feeder. The
    merge now knows the scan applied the row atoms, so it is the population.
  - A selected column was peeled onto a gate's key past a row filter
    (`SelectGrain.peel_skips_row_filter`, seed 65409). `tree_form` was read off
    the enrichment joined to the gate's species, so a species whose only tree
    `height > 2` drops came back. A peel onto a key no select-phase aggregate
    groups by is now made only when every row filter is a value of that key.
  - A rename was re-sourced from an unfiltered scan
    (`SelectGrain.rename_keeps_filtered_rows`, seed 61261, and 62308 and
    87521). `city as v0` was moved off the WHERE's filtered scan onto a fresh
    scan of the trees, and a HAVING `count(tree_id) by city, species` over it
    counted rejected trees. A rename read off a scan holding a WHERE row
    argument keeps that scan.
  - A re-sum of stored counts was joined to the trees
    (`Rollup.resum_beside_finer_rows_multiplies`, seed 70457, and 62014).
    `count(tree_id) by tree_form` beside the summary re-summed its stored
    `count(tree_id)` partials after joining them to the trees on `(city,
    species)`, though the summary supplied every column: each partial counted
    once per tree. An unfiltered row scan finer than an aggregate's input
    grain that supplies nothing the other parents lack is dropped.
  - A stored gate value was paired short of its keys
    (`SelectGrain.peel_paired_short_of_its_keys`, seeds 85553, 21266, 33618).
    A summary column a HAVING reads is a dimension peel at `(city, species)`.
    It exposed only the value (a keyless join), and once it exposed its keys
    the FINAL still paired the per-tree value with it on `species` alone. A
    peel sending FINAL a value now exposes its keys, and a pairing short of a
    peel's keys is underkeyed, so a bridge holding both is elected.
  - A one-row WHERE argument was read off rows carrying it (seed 63248). The
    FINAL re-applying `count(tree_id) by *` read it off the most derived group
    carrying it, the per-tree filter, which pairs with no side; the `by *`
    group computing it is now preferred, and pairs as a scalar
    (`SelectGrain.constant_key_pairs_every_row`).
  - A parenthesized WHERE was one opaque atom
    (`SelectGrain.parenthesized_conjunction_is_its_atoms`, seed 18676). `where
    (a and b)` parsed as `(a and b) = true`, so no rule could place `a` or `b`
    apart, and a select the unparenthesized WHERE planned raised for a keyless
    join. The parser now reads it as the conjunction.
  Reading the parentheses as the conjunction exposed two shapes the opaque
  atom hid (seeds 1554 and 31946, wrong and raising on main without the
  parentheses): `(a and b) and c` now decomposes into three atoms, and a peel
  past a WHERE gate its key does not determine is not made.
  22 of the 29 cases in `tests/discovery/test_spellings_60k_gates.py` fail on
  main. Over spellings seeds 0-90,000 on both models, main returns 14 wrong
  answers and 5 raises of 180,000 queries, the branch none.
- **A total over every row was recomputed from the fact rows beside a
  summary** (0.3.502; `Rollup.total_gate_from_summary`,
  `Rollup.total_gate_from_summary_min`). A WHERE's `min(height) by *` is
  read before the WHERE, over every row, so a summary rolls it up whatever row
  atom sits beside it; so does the total of a select with no WHERE. The
  planner never marked a condition-only total as a summary root, and a select
  total beside rows at another grain planned as its own group over the trees,
  so `select city, species where height > 2 and min(height) by * <= 1`
  scanned the trees twice. 0.3.501's parser fix had made 16 parenthesized
  spellings hit this; before it the opaque atom re-sourced the total through
  a nested search that did read the summary. A one-row total is now its own
  summary-rolled group, cross-joined at FINAL when every atom reading it reads
  only one-row values; a keyless join onto a one-row side is INNER (a FULL
  join on `1=1` padded one NULL row once the gate left the rows empty); and a
  rolled total the plan cannot place falls back alone, keeping every other
  summary read. 5 of the 7 cases in
  `tests/discovery/test_total_summary_reads.py` fail on main (2 are guards).
  Over spellings seeds 0-90,000 x 2 models: summary reads 29,452 to 32,196
  (2,744 gained, none lost), JOINs 499,248 to 497,114, no wrong or raising
  query on either side. Of 0.3.501's 46 lost reads, 22 are regained; the other
  24 read the summary beside the same trees scan on 0.3.500, and 0.3.501's
  plan for them has as many scans and as few or fewer JOINs.
- **A widened join outlived its padding, and a WHERE gate was taken for a
  total of the select** (0.3.503). The four wrong or raising queries the
  oracle sweeps left on main, and one optimizer cycle:
  - `select city, species, tree_form, count_distinct(tag) by species as v0
    where max(height) by city, tree_form != 10` returned a `(B, Quercus)`
    row no tree has (spellings 38273,
    `SelectGrain.widening_outlives_its_padding`). The species table joined
    the per-`(city, form)` gate LEFT, and `ensure_content_preservation`
    widened the later join to the `(city, species)` pairs to LEFT to keep
    its padding. The WHERE proved the gate present and that join narrowed to
    INNER, but the widening stayed. A join now keeps the type it had before
    widening (`own_type`) and takes it back once nothing before it pads
    (`restore_unpadded_joins`).
  - `select count(min(height) by city, species) as v0 where
    (count_distinct(tag) by * = 2 and sum(height) by city < 2)` returned
    `(0,)` where the WHERE keeps no row (first family 5328, and 84194 over a
    summary's re-summed counts; `SelectGrain.where_total_over_no_rows`, which
    since 0.3.607 reads `(0,)` as the select's one row). Two
    select totals joined on nothing stay FULL, since each is the `()` group of
    its own rows. But the `by *` gate is read before the WHERE and holds a row
    either way: taken for a total, it padded the missing count, and the
    count's zero fill returned 0. A total only the WHERE reads now pairs as a
    one-row side (`SelectGrain.one_row_cross_keeps_rows`).
  - `select tree_form, sum(min(height) by species) as v0 where species =
    'Acer' or sum(height) by * = 5 having count(tree_id) by * < 3` raised a
    keyless join (first family 74021). The FINAL re-applied the row atom for
    contributors its host left unfiltered, after the atom had already been
    copied onto each of them, and FINAL had no key for `species`. That
    re-application is now dropped once the copies cover every contributor.
  - A parenthesized HAVING conjunction ran the optimizer to its pass cap
    (spellings 2936, 4849; `Fixpoint.conjunction_reported_as_new`,
    `Fixpoint.append_held_is_identity`). Pushdown compared the candidate
    `(a and b)` with the parent's AND-atoms one by one, never found it, and
    reported a change each pass that appending (which dedups atoms) never
    made. A conjunction is now held when each conjunct is, and so is an
    atom inside the parent's own parentheses (62992, 89184). No spellings
    query reaches the pass cap over seeds 0-90,000 (50 on main).
  Over seeds 0-90,000 x 2 models of both families, main returns 5 wrong
  answers and 2 raises, the branch none, with no summary read or scan lost
  and 8,933 fewer JOINs.
- **The 90k-150k sweep** (0.3.504). Seeds 90,000-150,000 of both oracle
  families had never run; on main they hold 3 wrong answers and 2 raises:
  - `select city, tree_form, sum(height) by * as v0, sum(height ? sum(height)
    by * >= 2) as v1 where max(height) by city, species is null` returned
    every `(city, form)` the trees hold (spellings 103208, 109374;
    `SelectGrain.total_off_row_stream_keeps_rejected`). The cover read the
    total off the `?` filter's row stream, which skipped the WHERE, and the
    FINAL joined the kept keys onto it. A total is read off its own one-row
    group whenever a stream skipped an atom that holds on an absent group.
  - `select tree_id, city as v0, max(height ? max(height) by city, species >=
    10) having max(height) by city, species < 5` raised (spellings 103923;
    `Rollup.renamed_grain_same_groups`). The HAVING's aggregate reads `by
    species, v0`, and the partial election compared grains by address, so its
    `by city, species` twin looked strictly finer. `_rolls_up_from` now
    compares grains through renames.
  - A `?` filter whose root row stream could not be sourced beside a
    summary-rolled `max(height) by tree_form` was built from its other parents
    and raised a keyless join (spellings 131836, summary only). An unbuilt
    group a reader needs now fails before the reader is built, and the search
    falls back to the base rows.
  - `select max(min(height) by city) as v0, min(min(height) by tree_form) as
    v1 where city = 'A'` read every city for `v1` off the summary (first
    family 93841; `Rollup.split_scan_reads_every_row`). The two rolled roots
    were split into two scans and `city` went with one. A scan-filtered root
    now shares the WHERE's scan, so both read one filtered summary scan.
  Spellings seeds 0-150,000 x 2 models: main 4 wrong and 3 raising, the
  branch none; nothing broken; no summary read lost; JOINs +63 of 816,002.
  First family 0-150,000: main 1 wrong, the branch none, the same reads,
  scans and JOINs.

- **The 150k-210k sweep** (0.3.506). Seeds 150,000-210,000 of both oracle
  families; on main the spellings hold 1 wrong answer, 1 invalid statement
  and 1 raise there, and the full A/B over 0-210,000 found one more wrong
  answer below 150,000 that the last round's sweep had passed:
  - `select tree_id, count(tree_id) by city, tree_form as v0, tag as v1 where
    not (min(height) by species != count_distinct(tag) by tree_form)` returned
    every tree (spellings 185026; `SelectGrain.pruned_coalesce_member_pads_gate`).
    The FINAL paired `min(height) by species` on `tree_form` from the row
    stream and from the LEFT-joined count; the pair reduction pruned the row
    stream's pair as implied by `species`, which left the count's padded
    `tree_form`. Several sides of one key are their coalesce, so a group is
    kept whole and `prune_outer_join_pairs` keeps the side nothing pads.
  - Two plans for one merge joined a one-row gate and a row stream on
    nothing, in opposite orders; merged into one CTE, it referenced the gate
    twice (spellings 177430, invalid; `SelectGrain.mirrored_cross_join_is_one`).
    `coalesce_duplicate_joins` now keeps one keyless cross join per pair of
    sides.
  - `min(height) by tree_form`, re-aggregated from `min(height) by species`,
    shared a group with `sum(height) by tree_form`, which a `?` filter beside
    `min(height) by species` read: the two groups read each other and the
    group graph raised a cycle (spellings 172552, summary only;
    `Rollup.merged_groups_read_each_other`). Groups that read each other split
    by each member's depth; no other group changes.
  - `select species, tree_form, min(height) where (max(height) by species > 8
    or city = 'B') and max(height) by city > 20` returned one row of NULLs
    (spellings 11684; `SelectGrain.final_reads_finer_column_off_gate`). FINAL
    re-applied the OR for the `tree_form` projection and read `city`, finer
    than its species rows, off the city gate joined FULL on nothing. A
    projection the host grain pins is re-filtered at FINAL only when the
    atom's columns are functions of that grain.
  - Efficiency: `select city, species, sum(height) by city` scanned the trees.
    An aggregate whose grain does not determine the select's rows is now
    re-summed from the summary at its own grain and joined back on it
    (`Rollup.coarse_resum_joined_on_its_grain`), when its grain is a strict
    subset of the row keys, no WHERE filters its rows and no aggregate at the
    select's rows groups by it; read at row grain it is wrong
    (`Rollup.coarse_read_at_row_grain_misreads`).
  - Spellings 0-210,000 x 2 models (420,000 queries): main 4 wrong, 1 raising
    and 2 invalid, the branch none; nothing broken; summary reads +755, scans
    -542, JOINs -2,008. The first family: nothing wrong on either side; summary
    reads +425, scans -401, JOINs -3,319.
- **The 210k-270k sweep** (0.3.508). Seeds 210,000-270,000 of both oracle
  families; on main the spellings hold 3 wrong answers and 1 invalid
  statement there, the first family none:
  - A `?` filter's re-sum of the summary beside a row scan the WHERE filtered
    joined each partial once per kept tree (spellings 262499, 267243;
    `Rollup.filtered_passenger_multiplies`, `Rollup.key_filter_is_semijoin`).
    A filtered finer root scan is dropped as a passenger when another root
    applies the same atoms.
  - A value peeled onto the summary at a key the WHERE's atom is a function of
    was joined back outer unfiltered and kept every key (spellings 237480;
    `SelectGrain.unfiltered_peel_keeps_rejected`). An aggregate peel the row
    stream's keys determine now carries the atom; a peel of plain columns does
    not (TPC-H q03's SQL grew 30% when it did).
  - Two merged plans each joined one CTE from their own side, referencing it
    twice (spellings 243699, invalid on the base model;
    `SelectGrain.rejoined_cte_is_one_conjunction`). `coalesce_duplicate_joins`
    folds an INNER re-join onto the join that brings in its later side.
  - Efficiency: `sum(height) by city where city = 'A'` beside the select's
    `(city, species)` rows re-sums the summary when every WHERE column is a
    function of the aggregate's keys
    (`Rollup.group_filter_commutes_with_resum`).
  - Spellings 0-270,000 x 2 models (540,000 queries): main 3 wrong and 1
    invalid, the branch none; nothing broken; summary reads +302, scans -228,
    JOINs +1,540. The first family: nothing wrong on either side; summary
    reads +317, scans -375, JOINs +699.

- **The 270k-330k sweep** (0.3.509). Seeds 270,000-330,000 of both oracle
  families; on main the spellings hold 2 wrong answers and 3 raises there, the
  first family none:
  - A `tree_form` lookup beside keys split over two WHERE aggregates
    (`max(height) by species`, `min(height) by city, species`) was not counted
    as covered, so FINAL never re-applied the WHERE and read `(city, species)`
    off the unfiltered group (spellings 304584;
    `SelectGrain.lookup_adds_no_tuple`,
    `SelectGrain.lookup_beside_split_keys_pairs_unkept`). A lookup a host's
    grain determines now counts as covered.
  - A bridge or a merged side exposing a column beside its planned keys
    (`city`, `tree_form` on a `?` filter; `tree_form` on a `dim:species`
    projection) was read as joining two islands, so the bridge that pairs them
    was skipped and the merge raised a keyless join (spellings 310634,
    273853; `SelectGrain.keyed_lookup_keeps_rows`,
    `SelectGrain.exposed_column_joins_nothing`). Islands are now built from
    the keys the plan pairs each side on.
  - Spellings 0-330,000 x 2 models (660,000 queries): main 2 wrong and 3
    raise, the branch none; nothing broken; summary reads +1 and scans +3 (the
    queries that raised now run), JOINs -14,476 (9,059 queries lost a JOIN, 270 gained one). The first family: nothing wrong on
    either side; summary reads and scans unchanged, JOINs -15,703 (11,108
    queries lost a JOIN, 19 gained one).

- **The 330k-390k sweep** (0.3.510). Seeds 330,000-390,000 of both oracle
  families; on main the spellings hold 1 wrong answer there (on both models),
  the first family none:
  - Two HAVING groups, `by species` and `by city, tree_form`, beside tree rows
    shared only `tree_form`, which identifies neither. The join plan paired
    them on it, so each tree met every species of its form and came back once
    per species (spellings 356401; `SelectGrain.blend_beside_finer_rows_fans_out`,
    `SelectGrain.unique_side_one_partner`). A blend between two groups that
    another supplier's rows determine is now underkeyed, and the row stream
    is elected to pair each on its own keys.
  - The re-sweep of 0-195,000 found three seeds main gets wrong, raises on or
    renders invalid SQL for, though 0.3.509's sweep reported them clean (its
    cached records predate #1014):
    - FINAL held the trees and their WHERE-filtered copy, both identified by
      nothing, and joined them only through the `(city, tree_form)` group, so
      every species of a kept form came back (62069;
      `SelectGrain.filtered_copy_paired_through_group_keeps_rejected`,
      `filtered_copy_paired_on_keys_exact`). Two scans identified by nothing
      now pair, as a lookup, on the keys the merge's suppliers are identified
      by.
    - A keyless INNER join was kept in both orientations when two CTEs
      merged, so neither side could be the base (96191). Its `unique_id` is
      now orientation-free, as a keyed INNER's already was
      (`SelectGrain.mirrored_cross_join_is_one`).
    - `JoinHoist` moved a join into a CTE and mapped every column of the
      joined CTE, one it hides included, so the SQL read a column the CTE
      does not project (153508). Only projected columns are mapped.
  - Efficiency: an aggregate by a property of the row keys (`by tree_form`
    beside `species`) is re-summed off the summary and joined back on the
    property (`Rollup.property_resum_exact`); a grain mixing a row key in
    (`by city, tree_form`) stays on the rows (`Rollup.mixed_grain_pairs_on_property`).
  - A/B: Spellings 0-390,000 x 2 models (780,000 queries) on the branch:
    nothing wrong, raising or invalid. On main, 356401 is wrong in the new
    range and 62069, 96191 and 153508 are wrong, raise or render invalid SQL
    below it.
- **A third oracle family, and the 390k-450k sweep** (0.3.511). The
  `expressions` family (`tests/discovery/test_oracle_expressions_laws.py`)
  writes what the first two never do: arithmetic over aggregates at one or
  two grains (`sum(height) / count(tree_id) by *`), an aggregate of a row
  expression, a property or derived value as a group key (`tag`, `height > 2
  as big`), and a totally ordered `order by ... limit`. On main 94 of its
  first 6,000 seeds are wrong, raise or render invalid SQL; the two older
  families hold 4 more in seeds 390,000-450,000:
  - `count(tree_id) + 1` is computed off its group's rows, and no row of a
    group reaches a column the group did not output. The join plan said the
    value could be widened to `tree_form`, which its species determines, and
    paired it with a `by city, tree_form` value on both keys; the built
    sides joined on `city` alone, or on nothing
    (`SelectGrain.value_over_group_holds_no_finer_key`,
    `value_over_group_bridged_exact`). A BASIC over grouped rows alone
    carries what they output, is a group's side when blends are counted, and
    the row stream holding both keys bridges it. A group at its input rows'
    own grain (`sum(height + 1)` by `tree_id`) is those rows, and still
    widens.
  - A bridge elected to key a pairing, not to join islands, was joined only
    at FINAL. `max(height) by city, tree_form * count(tree_id)` at `tree_id`
    merges its two inputs below FINAL, where the bridge was skipped because
    they already shared `city`
    (`SelectGrain.keying_bridge_joined_whatever_the_islands`). A BASIC's
    merge now keeps its keying bridges; an aggregate's does not, since a
    bridge joined whatever the islands repeats rows it would count.
  - The all-rows marker in a side's identity (`count(tree_id) / count(tree_id)
    by *`) was read as a key no bridge pairs on and no pairing determines, so
    the bridge was never elected and a lookup was a blend. A side grained by
    a value another side supplies (`v1` beside `tree_id`) is bridged on the
    keys that determine it.
  - A value at `(city, species)` over one input by species and one by city,
    tree_form paired them on `tree_form`: `(B, Quercus)`, a pair no tree has,
    came back (`SelectGrain.blend_under_a_finer_reader_invents_pairs`). A
    blend both sides of which the reader's grain determines is underkeyed.
  - `height > 2` is NULL where the height is. A comparison was read as never
    NULL, so a re-sum joined back on the derived key with a plain `=` and the
    NULL group's rows left a `by *` total
    (`SelectGrain.null_key_group_is_a_group`). A comparison or `between` of
    a nullable argument is nullable; `is [not] null` is not.
  - `select tree_id, sum(height + 1) * 10` rendered `height + 1 * 10`: an
    aggregate of one row is its argument, written bare into the expression
    reading it (`Scalars.bare_argument_reassociates`,
    `collapsed_argument_exact`). The collapsed argument is parenthesized.
  - Off the summary, a value over a partial (`max(height) by * - max(height)`
    by a derived form, `count(tree_id) * 10`) was computed on the summary's
    rows, one value per species, and a dedup kept each
    (`Rollup.value_off_a_partial_is_per_summary_row`). The partial is
    re-summed to its own grain before a BASIC reads it. This also plans the
    two shapes #929 left raising (`select g, level, scaled`).
  - A WHERE atom finer than a re-sum was applied above it: `select
    min(count(tree_id) by tree_form), max(height) where city = 'B' and
    species = 'Acer'` summed the stored counts by species, then joined the
    summary back to apply `city = 'B'` (first 446174, spellings 390302;
    `Rollup.filter_above_resum_keeps_rejected`, `filter_below_resum_exact`).
    The root fallback that filters above an unconditioned source declines
    when that source re-summed partials a row atom, or a gate's grain,
    splits; the rows answer. A total (`by *`) splits nothing and still reads
    the summary.
  - A HAVING `sum(height) by city, tree_form` re-summed the stored sums after
    FINAL joined them to a per-tree side on `(city, species)`: each partial
    counted once per tree (spellings 430944;
    `Rollup.resum_beside_finer_rows_multiplies`). A row stream finer than the
    partials' rows is taken once per row of theirs first.
  - A HAVING on a value computed off a re-summed partial (`count(tree_id) +
    min(height) by city, tree_form` off the summary, `having v1 <= 1`) was
    rendered in the WHERE of the CTE that re-sums it, which DuckDB rejects.
    An atom reading a value computed there off a rollup carrier is a HAVING
    atom, as one reading the carrier already was.
  - A/B: see the PR for the sweep totals. Left open: spellings 404253
    (invalid SQL); the expressions seeds it left open 0.3.512 fixed.
- **The expressions family to 60,000** (0.3.512). On main 26 of its 120,000
  queries are wrong and 103 raise; the branch leaves 6 and 7, and the two
  older families over the same seeds do not move. Fixed:
  - An expression of aggregates took the union of their `by` keys as its
    grain, and a bare aggregate added none: `count(tree_id) * min(height) by
    city` at `(city, species)` was keyed by `city`, grouped by `(city,
    value)` and joined back on `city`, so each species met its city's other
    values (2171, 4244; `SelectGrain.by_keys_alone_fan_out`,
    `bare_beside_by_is_select_grain`). With no `by` the grain walk descended
    into the aggregates' inputs: `count(tree_id) - count_distinct(tag)` was
    keyed by `tree_id`, and a summary row read beside it repeated per tree
    (43598). A bare aggregate is at the select grain; `grouping()` is a key
    of its pass, not a bare aggregate.
  - A re-sum of a partial (`count(tree_id) by *` off the per-`form0` counts)
    was judged to read rows no WHERE host filtered, since no input produces
    the column its function names, and a row atom was copied onto it where
    that column does not exist: `Missing source reference` (3102, 4180, 5715,
    5780, 48214; `SelectGrain.resum_reads_partial_rows`). A re-sum reads its
    partial's rows; the uncovered-host pass visits groups upstream first so
    a partial it filters covers its re-sum.
  - Bridge candidates were ranked by name on a tie, and `root_d1`, the
    condition-phase scan whose rows never passed the WHERE, sorted first:
    every tree came back beside LEFT-joined aggregates (33164;
    `SelectGrain.unfiltered_bridge_keeps_rejected`). A condition-phase
    group bridges an outer consumer last.
  - A derived key's lookup (`coalesce(tree_form, 'none')`) was regrafted off
    the gated rows onto a fresh scan of the forms when no WHERE row argument
    was a member of the rows; a gate filters them through a constraint edge,
    so the WHERE was dropped (9445, 58034;
    `SelectGrain.dimension_rescan_drops_gate`).
  - A `by *` total's table was peeled from the row stream under a WHERE when
    no atom read it, though it joins the WHERE's table: off the summary,
    `count_distinct(tag) by *` read every tree under `tree_form = 'linden'`
    (30258, 31752, 33606; `SelectGrain.peel_of_joined_table_reads_rejected`).
    A table sharing a column with the row stream's tables is not peeled.
- **The expressions family to 100,000** (0.3.513). On main 24 of its 200,000
  queries are wrong and 13 raise; the branch leaves 0 and 9 (the older
  families' seeds 0-60,000 lose their 5 wrong and break none). Fixed:
  - A sole side computing a value at `(city, form)` met a FINAL gate at
    `(city, species)` on `city` alone, keeping a form all of whose rows the
    gate rejected (38531), or on nothing, a keyless join (47126, 73006;
    `SelectGrain.sole_gate_paired_short_of_its_grain`). The side is
    widened to the gate's keys its rows hold, and the gate's join plan reads
    the side as built.
  - A finished bare aggregate joined beside a per-row stream was re-summed
    as a stored partial, once per row (99020, 99897;
    `SelectGrain.finished_value_resummed_per_row`). Only what a node holds as
    a rollup is a partial.
  - A side past a gate the merge re-applies was kept whole by a RIGHT join,
    and a gate holding on NULL (`sum(height) by city is null`) passed every
    rejected key's padding (2287, 7677, 23288, 42137, 50995, 60555, 62086,
    63137, 89358, 93329;
    `SelectGrain.gate_on_padding_passes_rejected`).
  - A constant carried at a key beside a gate was built as a bare constant
    claiming the key, and nothing sourced it.
- **The expressions family to 150,000** (0.3.514). On main 1 of its 300,000
  queries (seeds 0-150,000) is wrong and 13 raise; the branch leaves 0 and
  8, and breaks none. Fixed:
  - A value over a summary's rows by `species` beside a value `by tree_form`
    raised a keyless join: the plan pairs the two on `tree_form`, which
    `species` determines but the summary does not store, and no built group
    produced it keyed by `species` (62974, 66824, 105627, 127542, 147680).
    A planned key no built producer can look up is looked up off a scan of
    it beside its own keys, when the side holds them
    (`SelectGrain.lookup_keeps_rows`).
  - A value at `(city, tree_form)` over two aggregates, bridged by the rows
    by `(city, species)`, was one row per species, and FINAL joined each
    repeat back to the rows (112406;
    `SelectGrain.bridge_joined_whole_repeats_its_pairs`). A value over groups
    alone whose built rows are finer than its outputs is deduped to them
    before FINAL pairs it.
- **The expressions family to 200,000** (0.3.515). On main 4 of the
  100,000 queries over seeds 150,000-200,000 are wrong and 5 raise, and 10
  of 300,000 over seeds 0-150,000 raise; the branch leaves 0 wrong and 6
  raises (the `OPEN` leads), breaks none, and plans 1,369 fewer joins and 96
  fewer scans. Fixed:
  - A value over groups by `species` beside a value `by tree_form`, off the
    summary, was never widened to the sibling's key and no row stream held
    `tree_form` to bridge (17715). It looks the root property up off a scan
    beside its keys, unless another side holds the two together.
  - A per-tree value beside a value `by tree_form`, off the summary: the
    bridge holds `tree_form` below but never carried it (139791, 160693,
    160820, 177047, 187270, 187859, 28266, 75390). An island bridge is
    widened to the ROOT keys it joins on.
  - Beside a constant, the trees were wrapped and deduped to `city`,
    dropping the `species` they pair with `tree_form` on (193139;
    `SelectGrain.wrap_without_pair_key_crosses`). A wrap keeps the keys its
    side pairs on.
  - FINAL LEFT-joined a value gated by `sum(height) by tree_form is null`
    and re-applied the gate, which its padding passes (176152;
    `NullReject.gated_side_padding_passes_gate`). Such a side is joined INNER.
- **The expressions family to 350,000** (0.3.516). On main 2 of its 700,000
  queries (seeds 0-350,000) are wrong, 79 raise and 2 render invalid SQL;
  the branch leaves 0 of each and breaks none, at 407 more joins and 91
  more scans (over 50 queries). Fixed:
  - A value over aggregates at two grains, under a WHERE atom reading both:
    each group hosting the atom was said to hold the other's key, and the
    merge joined them ON 1=1 (205085, 78245;
    `SelectGrain.two_grain_value_without_its_pairs_invents`). A group holds
    no column of an atom it only passes through.
  - An atom hosted where `min(height) by city, species` was never joined,
    rendering the min at the host's grain (246819, 333909;
    `SelectGrain.host_grain_pin_misreads`).
  - An expression of constants was planned at no grain, and a `by *`
    aggregate inlined into a value made the all-rows constant look read by
    the select's grain; both take the select's grain.
  - A literal beside a WHERE aggregate its grain has no key for was gated by
    that aggregate alone and joined it on no key (67331, 104893, 349206;
    `SelectGrain.constant_gated_off_its_rows_invents`). A constant takes all
    of a WHERE's row feeders or none, and never hosts its atoms.
  - Reading stated columns (#1038), the FINAL fold dropped a side rendering
    a literal folded onto a sibling, or a key another side was owed but
    never given (24 seeds, e.g. 495, 21365, 99561). Folded constants count
    as the side's columns; undelivered owed keys do not.

- **The expressions family to 500,000** (0.3.519). On main its 300,000
  queries (seeds 350,000-500,000) are all right but for 68 the generator
  rejects; the branch breaks none, at 1,270 fewer scans and 2,313 fewer
  CTEs. Fixed:
  - Wrapping a join and joining a wrapped side spelled one identifier
    (`A_join_B_at_g` + `_at_g` is `A_join_` + `B_at_g_at_g`), so FINAL's
    merge folded its two parents into one, kept one of their joins, and read
    a column off a CTE it never joined (spellings 404253, the last open
    seed; `Identity.naive_wrap_of_join_collides`). A join's members are
    bracketed.
  - A scan filtered at plan time and its twin filtered by pushdown read one
    table under one WHERE twice (362641, 364578;
    `Identity.twin_scans_share_one_read`). `MergeTwinScans` folds an
    ungrouped, unjoined scan into a twin of the same table, condition and
    grain.

- **The expressions family to 650,000** (0.3.520). On main its 300,000
  queries (seeds 500,000-650,000) hold 2 wrong and 1 raising beside the 68
  the generator rejects; the branch fixes all three, breaks none, and plans
  5,857 fewer scans. Fixed:
  - A group never marked an aggregate over a nullable argument nullable, so
    FINAL's re-join of the `(city, tree_form)` group paired `max(height) +
    1` with `=` and dropped the group whose heights are all NULL (645783;
    `Nullability.max_of_null_group_is_null`,
    `Nullability.plain_rejoin_drops_null_value`). Any aggregate but a count
    over a nullable argument, and what propagates it, is nullable at its
    group.
  - A projection took a `by *` total's grain key that its merge parent hid
    as an input and raised (564837, summary model). `parent_outputs_needed`
    reads only a parent's usable outputs.
  - A grouped scan beside its ungrouped twin under one WHERE read the table
    again (500002; `Identity.group_reads_twin_rows`). `MergeTwinScans` groups
    it over the twin's rows when it reads only plain columns; a summary
    re-sum stays on its own scan.
  - The law suites caught two shapes the first cut broke: a group whose
    `sum` turned nullable, beside rows whose own WHERE atom proved it
    non-null, was preserved for its NULL group and invented a city
    (spellings 7067). A NULL key on one side that the other side's filters
    reject now preserves nothing (`_nullable_join`).

- **The expressions family to 800,000** (0.3.521). On main its 300,000
  queries (seeds 650,000-800,000) hold no wrong or raising seed beside 48
  refused, and seeds 650,000-725,000 with `--carry-state` none
  either. The branch breaks none and plans 1,189 fewer scans. Fixed:
  - A scan under a WHERE beside an unfiltered scan of the same table read the
    table again: the WHERE's `by` aggregates read every row, the select its
    kept rows (650115; `Identity.filter_reads_whole_twin`). `MergeTwinScans`
    rebases the filtered scan, grouped or not, over the unfiltered twin and
    applies its own condition there.
  - The A/B caught one shape the first cut broke (777104): the twin gained
    the read columns without the table's nullability, so
    `StripRedundantNotNull` read `height is not null` as tautological and
    dropped it. A column the rebase adds carries its table's claim.
  - Found probing the rebase, not by the sweep (the generator writes no
    membership): an aggregate a WHERE reads inside a membership's set and
    as an atom of its own raised `DisconnectedConceptsException`
    (`species in (species ? count(tree_id) by species > 1) and count(tree_id)
    by species > 0`). Its only consumer was the set, a side channel, so the
    backfill that joins a WHERE-only aggregate to the outputs skipped it. The
    backfill now looks past existence-only consumers
    (`tests/discovery/test_membership_beside_where_aggregate.py`).
  - A keyless select refused to compute the aggregate its WHERE gates on when
    both spelled it alike with an explicit `by` (`count(tree_id) by *` in
    each, 652494): the guard against a HAVING written as a WHERE matched it,
    though the WHERE reads every row at its `by` and the select the kept
    rows, and the planner keeps the two apart. Only the bare spelling is
    refused now. Every seed main refused in the swept ranges now plans and
    matches the oracle: 324 queries of the expressions family to 800,000,
    508 of `first` and 832 of `spellings` to 450,000
    (`tests/discovery/test_where_by_beside_select.py`).

- **A fourth family, `compositions`, to 30,000** (0.3.522). It composes the
  first three families' atoms with what none of them wrote: a membership
  (`x in (x ? c)`) beside the WHERE's own atoms, `/` by a value that can be
  0, an aggregate `by` a derived key, a nested aggregate inside arithmetic, a
  rank over the select's groups, and an `order by` an expression
  (`tests/discovery/test_oracle_compositions_laws.py`). On main its 60,000
  queries hold 476 wrong, 13 raising and 1 invalid. The branch leaves 35 wrong
  and 7 raising, breaks none, and plans 6 more scans and 118 more joins in
  60,000 queries. Fixed:
  - A membership OR'd with a gate beside a `by *` total was applied only to
    the total's input, so the key rows were every species
    (337; `SelectGrain.membership_left_off_keys_keeps_rejected`, the law
    `SelectGrain.membership_keys_are_kept_keys`). Placement now re-applies a
    set-reading atom at FINAL when the outputs hold every key its gates pair
    on, and copies it onto a select aggregate its host does not feed, as a
    row atom is.
  - A scan with no join read its first source's grain, which under a
    membership could be the set's (one row per `tree_form`), so a count over
    the trees collapsed to a 0/1 flag (5544;
    `SelectGrain.set_grain_is_no_row_grain`). The grain skips a source only a
    subselect reads.
  - `DropIdentityGroup` took a membership's set as the row source of a
    DISTINCT and dropped the GROUP BY (2087). A set the condition reads is no
    row source.
  - A projection grouped by a derived key's own grain (`species` of `fc`), so
    `(city, fc)` came out once per species, and FINAL trusted the grouping
    (2081; `SelectGrain.derived_key_grain_splits_its_tuple`). FINAL dedups a
    grouped node that holds a key its outputs do not determine.
  - On the summary model a value over a total (`min(height) + 0`) beside a
    nested aggregate read the total off the per-species partials the finer
    filter rollup kept for the nested one (876;
    `SelectGrain.partial_read_as_total_splits`). A projection that reads a
    partial its parent still holds per finer key now groups, which re-sums
    it, and a CTE re-summing a partial into a value guards an empty total
    (`count(*) > 0`) as an aggregate does (29674).
  - Two memberships whose sets read aggregates at the grains of the WHERE's
    own gate raised `Graph contains a cycle` (9202): the cyclic-group split
    followed lineage edges only. It follows a set's existence edges too.

- **`compositions` to 60,000** (0.3.523). On main seeds 0-60,000 (120,000
  queries) hold 89 wrong, 26 raising and 5 invalid; the branch leaves 26
  wrong, 23 raising and 1 invalid, breaks none, and plans 1 more scan, 262
  more joins and 84 fewer CTEs. Fixed:
  - A gate keyed off the outputs beside a membership (`max(height) by
    species < 1 or species in (...)` beside `city, tree_form`) was applied to
    the select aggregate's input only, so FINAL's key rows kept the rows it
    rejected (17410 and nine more;
    `SelectGrain.gate_off_outputs_keeps_key_rows`). FINAL re-applies a
    set-reading atom when a select-phase contributor holds its gates' keys or
    looks them up off a held key that is not the rows' identity; a gate that
    holds on an absent group still needs its keys held outright. A FINAL
    argument is read off an aggregate group only if the group computes it,
    never off one whose stated set carries it beside (25935).
  - On the summary model an aggregate the scan reads off a finer stored
    partial lost the partial column's `?`, so a value re-summed from it was
    paired with `=` and its NULL group came out twice (12435;
    `SelectGrain.resum_of_nullable_partial_is_nullable`).
  - A projection re-summing partials at a derived key (`sum(h) + count(id)`
    by `fc`) was widened with the key's own grain (`species`), one row per
    species (33686 and ten more; `SelectGrain.resum_split_by_key_grain`).
  - A summary's coarse rolled bucket shared its id with the entity dimension
    peeled onto the same key, so the dimension's scan was asked for the
    stored aggregate (`Missing source reference`, 28945). The rolled bucket
    has its own id.
  - An aggregate over a value its own CTE re-aggregates from a partial
    (`sum(max(h) by city)` grouped by city) rendered `sum(max(...))`, which
    the engine rejects (33591, 35053, 35546, 56071;
    `SelectGrain.aggregate_of_group_constant`). It renders the single-row
    formula of the re-aggregate.

- **`compositions` to 90,000** (0.3.524). On main seeds 0-90,000 (180,000
  queries) hold 44 wrong, 34 raising and 2 invalid; the branch leaves 10
  wrong, 8 raising and 2 invalid, breaks none, and plans 304 fewer scans,
  531 fewer joins and 977 fewer CTEs, with no summary read lost. Fixed:
  - Values by `city` and by `fc` met only through two groups at once (the
    `(city, species)` rows and `fc` by species); the bridge search tried
    one group at a time and FINAL cross-joined the values, so a form-less
    species' `(A, o)` leaked (15258, 44364;
    `SelectGrain.keys_off_two_values_cross`). Two groups are tried together
    once no single one joins an island.
  - A column a membership's set read was dropped from the select's rows
    though it also keyed a WHERE gate (`count(id) by city > 2` beside `species
    in (species ? city = 'A')`), so the gate joined the rows on nothing:
    most `keyless join` raises, and wrong key rows (9016, 24246, 26698 and
    seven more; `SelectGrain.gate_key_read_by_a_set`). A root is the set's
    alone only when everything downstream of it ends in a set.
  - A projection grouped by a derived key a sibling value is grouped by was
    widened with the key's own grain (50815;
    `SelectGrain.derived_key_grain_splits_its_tuple`).
  - A set feeds no rows. A group gated by one carried a value across its
    existence edge and recomputed it at its own grain
    (`count_distinct(tag) by form` per species; 48060, 54254, 55868;
    `SelectGrain.distinct_count_at_a_finer_grain`); FINAL elected a set's
    own rows as a bridge (55114) and read a gate's value off them (46333;
    `SelectGrain.set_rows_are_no_bridge`).
  - A gate FINAL re-applies beside a total paired the value's side on part
    of its grain, though the side carried the rest (63640, 60061;
    `SelectGrain.gate_paired_short_of_its_grain`): the merge pairs on the
    plan that asked for the carried keys.
  - Two plans of one CTE nesting the same WHERE differently (`(a and b) and
    c`, `a and (b and c)`) raised `Attempting to merge two ctes with
    different conditions` (49126, 59820; `Logic.and_assoc`). They merge on
    their atoms.

- **`compositions` to 130,000** (0.3.525). On main seeds 0-130,000 (260,000
  queries) hold 13 wrong, 11 raising and 3 invalid; the branch leaves 0
  wrong, 7 raising and 2 invalid, and breaks none. The fixes cost 5 scans and
  53 joins; the queries already right plan 27 fewer joins and 94 fewer CTEs,
  and no summary read is lost. Every fix is one of two readings: a membership's set is read by
  its own membership and feeds no rows, and a stored partial is no finished
  value until it is re-aggregated at its own grain. Fixed:
  - A set in an OR was ordered before every row argument of the OR, the WHERE
    aggregates included, so two sets each computed from an aggregate the
    other preceded closed a cycle (41277, 66218 raised `Graph contains a
    cycle`; `SelectGrain.set_read_by_its_own_membership`). A set now precedes
    only its own membership's left side.
  - A per-species gate beside a membership was asked of the root's scan, and
    the summary bound it to its `(city, species)` count (37601, 77768,
    85861; `SelectGrain.partial_is_no_gate_value`). A cross-row argument of a
    membership atom is fed and joined back like any gate.
  - A stored `by *` total a set reads was scanned beside the set's keys in
    one condition scan and re-maxed per species (47456;
    `SelectGrain.stored_total_not_remaxed`). A one-row root is its own
    condition scan, as in `partition_roots`.
  - A scan with a set's feeder as its one parent was read as at the feeder's
    grain, and the feeder's own `species = 'Acer'` as a pin on its rows, so a
    nested aggregate skipped the re-aggregation of its stored partials
    (23531, 15155, 34415, 84985; `SelectGrain.feeder_is_no_row_parent`).
  - A value over stored partials (`sum(h) by form - count(id) by form`) was
    computed per summary row and carried as a join key, so FINAL paired it
    with the finished value and kept nothing (38002, 94262;
    `SelectGrain.value_off_partials_is_no_key`). A key reading a pending
    partial is not carried.
  - A set's condition at keys its content lacks (`city ? count(id) by city,
    form > 3`) was answered by a stored count re-summed to the city (83051;
    `SelectGrain.set_condition_at_its_own_keys`). Such an aggregate is not
    read off a summary scan of the content's keys.

- **`compositions` to 200,000** (0.3.526). On main seeds 0-200,000 (400,000
  queries) hold 2 wrong, 14 raising and 8 invalid, all but three on the
  summary model; the branch leaves none and breaks none. The fixes cost 12
  scans and 39 joins, all in the queries they fix; the queries already right
  plan 10 fewer joins and none more, and no summary read is lost. Fixed:
  - A value the child of a merged aggregate groups by, or reads as its own
    input, was kept as a partial of the parent, so `select city, min(height)
    by city, species` re-minned the stored per-species minima to the city
    (found by a probe; `SelectGrain.value_at_its_own_grain_kept`).
  - A value a source stores at its own grain (`max(height) by tree_form` off
    the summary) was hosted on a row-preserving aggregate over another stored
    value, whose rows hold none of its keys, and the join back had no key
    (89278, 108631; `SelectGrain.stored_value_is_no_host_key`). It still
    rides a host over rows, or one at its own grain.
  - A filtered set's content column was read as a planned group, and the
    merge of the set beside its membership raised `Merge sources` (5754,
    32125; `SelectGrain.set_column_is_no_row`). The gate a FINAL condition
    reads is no longer produced by a set's own filter group (136658), and a
    semi-join repointed with the CTE it reads (152426).
  - A cross join to a CTE already joined INNER with no condition was emitted
    twice (`Ambiguous reference`; 32239, 71000); a window parent FINAL read
    a value through was sliced to its own outputs (13009, 127138); and a
    membership side's hidden column the WHERE reads stayed hidden (91633).

- **A fifth family, `windows`, to 12,000** (0.3.528). It writes what the
  fourth named as left: windows other than a single-term rank over the
  select's groups (`row_number`, `dense_rank`, `lag`, `lead`, running and
  partition aggregates, in both spellings), a membership inside a select
  target's `?`, a membership in a HAVING, and `/` by a `by` aggregate that can
  be 0 (`tests/discovery/test_oracle_windows_laws.py`). On main its 24,000
  queries held 971 wrong answers, 155 raises and 16 invalid statements; 21
  are left (6 wrong, 8 raising, 7 invalid, each `OPEN` in the suite), and no
  query that planned on main fails. The four older families, 20,000 queries
  each, are unchanged.
  - A window *reading* an aggregate with no `by` (`lag(min(h)) over (order
    by tall)`) was keyed on its order column's own key, so it ran over the
    trees and each group met itself as its predecessor: six rows for three
    groups (`Windows.property_key_rows_repeat_groups`,
    `Windows.repeated_group_lags_to_itself`). Only a window ordered by such
    an aggregate inherited the select grain; one reading it now does too
    (`Windows.window_over_groups_reads_groups`). 258 of the first 375
    failures were this.
  - A window's merge dropped the bridge the join plan elected to key a blend,
    so a value by `(city, tree_form)` met the trees it numbers on `city`
    alone: twelve rows for six trees
    (`SelectGrain.keying_bridge_under_window`). A window counts repeats as a
    BASIC does not, and now joins the bridge.
  - A set feeds no rows, also when it is written in a select target's `?`:
    the FINAL cover read `tree_form` off the set's own feeder
    (`SelectGrain.set_supplies_no_output`); a derived key was computed off
    it (`SelectGrain.set_is_no_row_parent`); and a filtered column's stream
    took its grain from the set beside it, so the aggregate over it was never
    computed (`SelectGrain.set_source_is_no_grain`).
  - A set written in the select or the HAVING reads the rows the WHERE kept
    (`SelectGrain.select_set_reads_kept_rows`): the two models disagreed, and
    under a WHERE aggregate neither applied it. An aggregate and the set
    reader computed from it are two build layers; the standalone feeder is
    planned under the statement's WHERE; and `PredicatePushdownRemove` no
    longer reads a set's feeder as a row parent that already applied an atom.
    A summary no longer answers `agg(x ? k in <set>)` from its partials: two
    memberships on one column read the feeder's own column as the row's.
  - A contributor folded into a sibling kept its WHERE only through a
    one-row total, which restricts no key: `select species, tree_form,
    max(max(h)) over () where city = 'B'` returned all four species.

- **The `windows` family to 60,000** (0.3.529). Seeds 12,000-60,000 (96,000
  queries) held 54 wrong answers, 51 raises and 18 invalid statements on main;
  25 are left (16 wrong, 9 raising), each failing on main too, and no query
  that was right on main fails. Nine of the 13 seeds 0.3.528 left `OPEN`
  pass. The four older families, 20,000 queries each, hold nothing new; the
  cost is joins (+433 in the family's 120,000 queries, +143 in `spellings`,
  +10 in `compositions`): a filtered stream is now paired on the keys it is
  asked to carry.
  - Two filtered columns of one aggregate (`select city, count(id ? city in
    <set>), count(id ? tag in <set>)`) are two streams of the trees. Each
    claimed the select's grain, so they were paired on `city` and every tree
    of a city met every tree of it: 16 for 4 (`Rows.coarse_pair_squares`;
    with no keys, a keyless join). A consumer that counts repeats asks its
    filtered row parents for the rows' identity, and a filtered stream is
    named by the keys it is asked to carry (`Rows.identity_pair_exact`).
  - A filtered column beside a window was kept as a key of the window's
    rows, so `row_number() over (partition by tree_form order by species)`
    numbered a species once per tree
    (`Windows.filtered_passenger_repeats_groups`).
  - A filter reading values at two grains (`city ? sum(h) by species <
    min(h) by city, tree_form`) joined them on `tree_form` alone and passed a
    city for a species it does not hold
    (`SelectGrain.blend_under_a_finer_reader_invents_pairs`): a filter's
    merge joins the bridge elected to key a blend, as a BASIC's and a
    window's do.
  - A derived key (`fc`) was computed off a group by `(city, tree_form)`
    that happened to hold its input, though `count(id) by fc` pairs it with
    the trees on `species`, which that group dropped: a keyless join
    (`SelectGrain.derived_key_off_groups_pairs_on_nothing`). A value with a
    reader other than FINAL is redirected onto grouped rows only when they
    hold its grain.
  - `PushFilteredAggregateInput` moved `x ? k in <set>` into the WHERE of a
    CTE whose only wiring for the set was the row parent the filtered column
    passed through, and rendered a column of a CTE that was never joined
    (`Rewrite.moved_membership_reads_its_set`); `CollapseSingleParent` folded
    a set into a parent that reads a set of the same address by subselect
    (the WHERE's copy of a set the select also writes) and rendered the
    parent's.
  - A HAVING on a column the select does not project is a semijoin on the
    select's keys, planned under the WHERE. The WHERE was also written into
    the set's own filter, where a set it reads was read again off the rows it
    had kept: `where tag in (tag ? count(id) by * - sum(h) by species > 3)
    having species in (...)` dropped every group, and a total in such a copy
    could not be planned at all (`Could not resolve existence clause`, 12 of
    the raises). A WHERE reading a set is no longer copied
    (`SelectGrain.where_over_total_not_idempotent`); a row predicate is safe
    to copy (`SelectGrain.row_where_idempotent`). A WHERE with an aggregate
    atom and no set is still copied, wrongly where the atom is not decided
    per whole group (`where h > 2 and count(id) by species >= 3 having tag =
    'y'` recounts two trees for three): dropping that copy raised on 78
    queries that plan on main, so it is a lead.
  - A window over a derived key beside a WHERE membership on the row key
    (`row_number() over (partition by city order by fc) where tree_id in
    (...)`) joined the key's stream to the rows on nothing and returned every
    `(city, fc)` pair: the rows' scan was not widened to the pairing key,
    because the set it reads was counted among its row parents
    (`SelectGrain.feeder_is_no_row_parent`).

- **A sixth family, `filters`, to 20,000** (0.3.531). It writes what the
  fifth names as left: a `?` as a select target outside an aggregate, alone,
  beside the select's keys, as a group key of aggregates and windows, in a
  HAVING and an `order by`, and a filtered aggregate beside the keys that
  decide its condition. Its oracle is the rule `gen_filter` documents: `x ?
  c` is `x` where `c` holds and NULL elsewhere, and filtered values alone are
  the rows the condition keeps. Every condition written is a function of the
  filtered value's keys (`Filters.filtered_value_on_its_keys`); what a
  condition off them shows is undecided and written up as a lead. On main
  seeds 0-20,000 (40,000 queries) hold 1,807 wrong answers, 1,880 raises and
  157 invalid statements; 282 are left (77 wrong, 192 raising, 13 invalid),
  and no query that was right on main fails. Seven queries (four seeds) that
  raised on main return wrong rows; every other one left fails on main the
  same way. The five older families, 20,000 queries
  each, have no status change; `windows` pays 100 joins over 81 queries for
  the filtered bridge and `spellings` 119 CTEs. Among the 36,156 queries right on both sides the family
  costs 297 joins over 231 queries and saves 475 CTEs.
  - A filtered key (`select city, tree_id ? height > 2 as f`) is `tree_id`
    where it is anything, so the group check read the rows as unique on
    `tree_id` and skipped the dedup: a city came back once per tree the
    filter rejected (`Filters.rejected_rows_share_one_null`). A filtered
    value stands for its source key only where a parent applied its
    condition.
  - A window over a filtered key grouped its input by the column the key was
    read off as well, so `row_number` numbered the NULL group once per
    height (`Filters.source_column_splits_null_group`). A value a parent
    hands over is read as itself.
  - Filtered values alone whose condition reads a set (`select city ? not
    (city in (city ? city = 'B')) as f`) stayed a CASE and showed the rejected
    rows as NULL (`Filters.case_alone_shows_rejected`): a membership was never
    moved into the node's WHERE, though its set is wired to that node either
    way. It moves for the statement's own values; in a sub-plan (a set's
    feeder, a HAVING's semijoin) it broke a windows seed and stays a CASE.
  - `select tree_id, city ? city in (city ? height > 2) as f where avg(height)
    by tree_form >= 1` recursed: the set claims the select's grain, which
    names `f`, and planned standalone beneath the WHERE it asked for `f`,
    which asks for the set (`Filters.value_is_no_finer_than_its_reader`).
    The 0.3.529 handoff's lead, and the family's largest group of raises on
    main.
  - `select species, tree_id ? min(height) by tree_form < 10 as f,
    min(height)` raised a graph cycle: the select's minimum, grouped by `f`,
    was elected as the partial `min(height) by tree_form` re-aggregates, and
    `f` reads that (`Filters.partial_grouped_by_its_reader`). A partial
    grouped by a reader of its roll-up is not elected; the value is read off
    the rows (`Filters.min_of_group_mins` says nothing is lost but a scan's
    reuse).
  - A WHERE aggregate consumed by an aggregate that only a set's condition
    reads (`species ? species in (species ? count(tree_id) by species >= 3)
    as f where sum(height) by city >= 1`) counted as hosted, so the
    statement's rows were given no gate and the placement raised `cannot be
    related to the query outputs` (`Filters.gate_on_a_set_filters_no_row`).
    Such a barrier no longer stands in for the rows, when it is no output of
    the statement and the WHERE reads no set of its own (the two cases a
    wider rule broke).
  - A total gated by a total (`(count(tree_id) by *) ? min(height) by * <=
    5`) was collapsed as a value some row of a group passes and rendered
    `max(CASE WHEN min(...) ...)`, which no engine accepts
    (`Filters.total_gated_by_total_is_scalar`).
  - `having f is not null` on a filtered column collapsed to its grain was
    rendered in the WHERE, over the `max(CASE ...)` it is computed by; it is
    a HAVING.
  - A window's input was grouped by the source of every output handed to it
    (`height` of `height > 2 as big`), so equal groups stayed apart, and it
    dropped a value its grain determines (`max(height) by tree_form` beside a
    window over species), which a later node then had no source for. It keeps
    what the grain determines and reads a handed value as itself.
  - A value `by city, tree_form` beside groups keyed by a filtered column was
    joined on `city` alone (`SelectGrain.by_property_without_its_key_misjoins`):
    the filtered rows could bridge them but, as an extra side, were never
    widened to `tree_form`. An extra filtered stream is widened to the rest of
    a supplier's grain its rows determine.
  - A WHERE aggregate was barred from a filtered column's rows by an
    aggregate inside the set that column reads by subselect: a set is no
    row-shape barrier of its reader.
  - Predicate pushdown read a column off a set feeder that is not in the
    CTE's FROM (`Rewrite.moved_membership_reads_its_set`), or not, by
    Python's hash seed: one seed planned right or rendered `Referenced table
    not found` from run to run, on main too.
  - The sweep runner ends a plan at 30 seconds: one seed loops in planning
    and stalled the pool.

- **`filters` to 40,000** (0.3.532). On main seeds 20,000-40,000 (40,000
  queries) hold 96 wrong answers, 243 raises and 11 invalid statements; the
  round fixes 25 of the wrong answers there and 13 queries left open in
  0-20,000, with no query right on main failing in either range. The five older
  families, seeds 0-10,000 (20,000 queries each), have no status change and
  no change in joins or scans. In 20,000-40,000 the round costs 45 joins over
  56 queries.
  - A filter carrying a row column its grain does not determine (`select
    city, height > 2 as big, tree_form ? tree_form in (<set>) as f`: the
    filter by `species` carried `city` per tree) was paired with the per-tree
    `big` on `species` alone, and B showed a short Acer it does not have
    (`Filters.carried_column_fans_out`). The cover takes such a column off
    the filter when a contributor the FINAL joins anyway holds it on rows of
    its own (not a group the filter reads, whose rows are the filter's), and
    the filter is then deduplicated to its grain before it pairs.
  - A filtered key collapsed to its own keys (`select city, tree_form, city ?
    sum(height) by * is null as f`) dropped the select's other key, so the
    value by `tree_form` beside it paired with every city
    (`Filters.collapse_drops_paired_key`). The collapse keeps the group's
    keys its parents hold.
  - A property shown without its key, renamed (`select tree_form as f where
    tree_form in (<set>) or tag = 'x'`), was grouped by that key hidden and
    showed broadleaf once per broadleaf species
    (`SelectGrain.hidden_key_repeats_property`). The FINAL dedup now counts a
    hidden key of a shown property, except a filtered value's own keys
    (`select name, bulk_name` is a row per product). No `?` is needed; it
    was reduced from a keyless-join raise in the family.
  - Tried and backed out: planning a filter read off its condition's
    aggregate alone as holding only what it renders, so the WHERE-kept rows
    bridge it to the select's other keys (`select city, tree_form, city ?
    sum(height) by city - count(tree_id) by city = 2 as f where max(height)
    by tree_form is not null` crosses cities and forms). It fixed that seed and
    broke 33 queries right on main, by keyless joins where the plan had read
    columns the filter passes through.
- **`filters` to 60,000** (0.3.534). On main seeds 40,000-60,000 (40,000
  queries) hold 67 wrong answers, 233 raises and 12 invalid statements. Over
  0-60,000 the round fixes 120 queries (42 wrong answers, 64 raises, 14
  invalid statements) and breaks none, with 296 fewer scans and 204 fewer
  joins (4,407 more CTEs; 65 summary reads lost, none of them adding a scan).
  The five older families, seeds 0-10,000, have no status change; `first`,
  `spellings`, `compositions` and `expressions` plan the same SQL cost, and
  `windows` has 12 fewer scans and 16 fewer joins.
  - A filtered key's keys were peeled off the row stream it reads: in
    `select tree_form, city ? city = 'A' as f where species in (<set>)` the
    WHERE's set made `species` a grouping key, `tree_form` moved to a scan of
    the species table, and the filter's rows held `f` alone. Paired with the
    forms on nothing, every form met every `f`
    (`Filters.filter_keys_stay_on_its_rows`). The peel now leaves a filter's
    keys, the columns its condition reads and the row columns a derived one
    is computed from (`fc` of `tree_form`) on the row stream. A filter an
    aggregate reads (`max(height ? c)`) keeps none there, a filtered
    aggregate's own group keys still peel, and so do a filtered column's keys
    beside a WHERE aggregate they do not determine (FINAL re-applies that
    aggregate on the peel's key). The condition's columns also cleared a
    keyless-join raise: `select tree_id, max(height) ? tree_form = 'linden'
    as f, min(height) by species` met the per-tree maximum and the species
    scan on nothing.
  - A WHERE hosted on the aggregate a filter's condition reads filtered only
    that aggregate's rows, and not the rows the filter shows: `select height
    ? count(tree_id) by
    city < 10 as f where min(height) by species < 4` showed the Quercus's 5
    (`Filters.gate_on_a_condition_filters_no_row`). A shown filter group a
    host feeds directly, whose own rows bypass every host, now counts as an
    uncovered contributor, and FINAL re-applies the atom where the filter's
    grain determines the keys of the atom's aggregates. A set planned under
    the WHERE (`_CleanFeederCache`, a HAVING membership's subselect) is left
    out: there the same rule cost 2,000 joins over 40,000 queries and broke
    six (below).
  - A filter its keys decide was grouped by those keys hidden: `select city,
    fc, tree_form ? species in (<set>) as f` showed `(A, b, NULL)` once per
    broadleaf species (`Filters.decided_filter_repeats_per_key`). The FINAL
    dedup's exception for a filtered value's keys now holds only where its
    condition reads finer than them (`select name, bulk_name` is a row per
    product because `quantity` is an order's).
  - Not fixed, and not counted above: a set planned under the WHERE reads
    rows the WHERE never filtered when its condition is an aggregate's.
    `select city ? city in (city ? max(height) by * > 0 and height = 5) as f
    where min(height) by species < 4` returns A on main and on the branch;
    the answer is empty.
- **`filters` to 80,000** (0.3.535). On main seeds 60,000-80,000 (40,000
  queries) hold 61 wrong answers, 199 raises and 15 invalid statements. Over
  0-80,000 the round fixes 138 queries (28 wrong answers, 110 raises; 25 in
  0-20,000, 83 in 20,000-60,000, 30 in 60,000-80,000) and breaks none right
  on main, with 576 fewer scans and 2,068 more joins (0.3%; 1,428 of them on
  1,316 queries main already answered). The five older families, seeds
  0-10,000, have no status change and no change in joins; the twin-scan
  rebase below takes 374 scans off them (`first` 180, `spellings` 112,
  `expressions` 39, `windows` 37, `compositions` 6).
  - A shown filter an aggregate answers was read off that aggregate alone:
    in `select city, tree_form, city ? sum(height) by city > 2 as f where
    max(height) by tree_form is not null` the filter's group claims the
    select's grain, `(city, tree_form)`, but its build dropped the row
    parent as redundant beside the city sum, so its rows held cities and no
    form. FINAL paired it with the WHERE's forms on nothing and city A met
    the linden only B has (`Filters.filter_over_aggregate_keeps_its_rows`).
    A filter only FINAL reads now asks its parents for the shown keys of
    its grain and the shown keys those determine, so the row stream stays
    beside the aggregate. A filter inside a set, one another group reads,
    and a filtered aggregate keyed by shown keys (which pairs on them) are
    left as they were: each broke seeds right on main when included. A
    sibling filter in the claimed grain is no key of these rows.
  - Efficiency: a grouped scan under a WHERE and a HAVING (`max(height) by
    city, species is not null` inside a set) never rebased onto its row
    twin under the same WHERE, because `MergeTwinScans` compared the whole
    condition. It now names the rows by the WHERE alone and keeps the HAVING
    on the grouped CTE; a HAVING that reads a set, or a QUALIFY, still
    scans apart.
  - Not fixed: 9919 and 28312 raised on main and return wrong rows. In
    `select species, (min(height) by tree_form) ? tree_form in (tree_form ?
    min(height) by city, species >= 0) as f` the cover elects the set's
    inner `by city, species` aggregate to supply `species`, and FINAL does
    not deduplicate it.

- **`filters` to 100,000** (0.3.536). On main seeds 80,000-100,000 (40,000
  queries) hold 62 wrong answers, 196 raises and 12 invalid statements. Over
  0-100,000 the round fixes 590 queries (58 wrong answers, 503 raises, 29
  invalid) and breaks none right on main, with 867 fewer joins and 4 more
  scans on queries main already answered. Three seeds (25203, 49355, 71788)
  that raised or were invalid on main now return wrong rows: each reaches a
  WHERE on an aggregate off the select's grain that main answers wrong alone.
  - A set holds only the rows its own condition kept, so the final cover
    elects no set to hold select keys (`set_holds_no_select_keys`), and no
    aggregate only sets read regrafts a derived key.
  - A shown filter only FINAL reads meets the WHERE gate on the gate's full
    grain, and passes its row parents through whole
    (`filter_meets_gate_on_its_grain`, `filtered_key_identifies_no_row`).
  - `DropIdentityGroup` takes no unique key off a parent that supplies a
    membership set; the gate backfill under a WHERE membership skips `by *`
    totals (`gate_beside_set_filters_rows`).
  - Two merged copies of one datasource that each joined the same CTE
    rendered it under one alias twice; the duplicate joins now coalesce.
  - Not fixed: excluding a set's inner aggregate from the cover
    (`set_input_supplies_no_output`) fixed 17550 but broke four seeds right
    on main, so it was dropped; 17550 is open again.

- **`filters` to 120,000** (0.3.537). On main seeds 100,000-120,000 (40,000
  queries) hold 26 wrong answers, 67 raises and 6 invalid statements. Over
  0-120,000 the round fixes 199 queries (75 wrong answers, 122 raises, 2
  invalid), with 817 fewer joins and 14 more scans on queries main already
  answered, and 42 fewer summary-table reads. 15 queries right on main (8
  seeds) now raise; none returns wrong rows.
  - A WHERE reaches a filter's rows through its row parents: a filter FINAL
    alone reads is gated whatever its grain (`gate_reaches_a_filter_alone`),
    and a gate goes on the statement's rows, not on a group only sets read
    (`gate_hosted_on_set_input_alone`). A filter whose content is a gated
    aggregate is not gated again (`hosted_content_passed_gate`), and a
    filtered value the other keys decide is no key of the FINAL rows.
  - A total in a filter's condition no longer makes it collapse to its keys
    (`total_splits_no_key`); a filter's bridges carry the grains of the
    aggregates its condition reads (`condition_aggregates_meet_per_row`).
  - A partial is not elected when its chain of re-aggregations is grouped by
    a reader of its head (`partial_chain_reads_itself`; it recursed or built
    a cycle on 48 seeds).
  - Not fixed: hosting the gate on the statement's rows raises where those
    hosts cannot carry the gate's grain (8532, 17300, 18372, 39289, 50368),
    and the total and content-hosted rules turn 59678, 72714 and 91381 into
    keyless joins beside a window or a derived key. All eight are `OPEN`.
  - Not fixed: 112517 (base) reads `fc` off the `(city, tree_form)` minimum a
    total rolls up and meets the tags on `city` alone
    (`regraft_keeps_paired_key`). Counting FINAL as a pairing reader of the
    regrafted group fixed it and broke TPC-DS q25 and q66, so it is `OPEN`.
- **`filters` to 140,000** (0.3.538). On main seeds 120,000-140,000 (40,000
  queries) hold 29 wrong answers, 76 raises and 7 invalid statements. Over
  0-140,000 the round fixes 150 queries (net 77 fewer wrong answers, 56 fewer
  raises, 10 fewer invalid), with 12,930 fewer joins, 108 fewer scans and
  2,060 more summary-table reads. 7 queries right on main now fail; all are
  `OPEN`.
  - A set beside a grouping group feeds it no rows, so it supplies no column
    the group's demand counts as provided (`set_supplies_no_column`).
  - A set planned under the WHERE reads the rows the WHERE kept: the
    WHERE's aggregates gate the set's row inputs, reached through its
    condition (`set_plan_gates_its_rows`), and the select's membership tests
    read that kept set (`select_reads_kept_set`).
  - An aggregate only a set reads supplies no select key, unless the select
    reads its own members (`set_input_supplies_no_key`).
  - Not fixed: gating a set on the summary model renders the gate off the
    summary scan, which raises (62004, 77287, 138477, 138625) or drops a row
    (47078). 25496 is main's stray WHERE row beside a window, which a limit
    used to hide. 129123 in full still pairs on one column: the filter cannot
    expose its grain keys.
- **`filters` to 320,000** (0.3.545). On main seeds 260,000-320,000
  (120,000 queries) hold 31 wrong answers, 21 raises and 6 invalid
  statements; the round fixes 31 of them (15 wrong answers, 12 raises, 4
  invalid). Over the full range 0-320,000 (640,000 queries, every one swept
  on main) it fixes 146 (88 seeds): wrong answers 97 to 57, raises 137 to 57,
  invalid 42 to 16, none broken. On the 639,724 queries both answer: joins
  +7,044 (6,634 queries gain one or more, 1,147 lose one), 8 more scans,
  summary reads +1, none lost.
  - A set's gate restricts the set, not a sibling row: the filter beside it
    reads every row (`set_gate_restricts_no_row`, 269661).
  - The cover prefers a group whose rows passed every WHERE atom, not only
    the atoms that hold on an absent group (`cover_reads_gated_rows`, 270862;
    16847). This is what costs the 8 scans (below).
  - A key's content is no hosted group: A came back with no form
    (`key_content_hosts_no_rows`, 260615).
  - A filter reads finished partials (`filter_reads_finished_partial`,
    294582), and FINAL reads a built filter only on the columns it was built
    with (`filter_pairs_on_built_columns`, 279431), each key of its claimed
    grain that is a row function of them included
    (`filter_derives_its_row_keys`, 268726).
  - A shared-grain join is kept when it is the only side holding both halves
    of a split grain (`split_grain_join_pairs`, 261790).
  - A roll-up stays out of a filter's grouping: the summary model rendered
    `max(CASE WHEN max(hi) ...)` (262536, 265046, 278425).
  - A grouped side carries a grouped or filter sibling's row key its own
    keys determine (`species` of `tree_id`; 44547, 66658, 70364, 178520), and
    a filter's value it holds every key of: the counts by `(city, fc)` beside
    a window by `(fc, v0)` pair on `v0` (`pair_on_looked_up_value`, 110957).
  - FINAL looks a row column up off no filter's rows, which its condition
    kept: `tree_form` read off a WHERE set's gated stream dropped every row
    (`lookup_reads_ungated_rows`, 244567; 177741, 219659).
  - The first versions of the last two broke 110957, 177741, 178520, 219659
    and 244567, right on main; the full-range sweep found them after
    0-260,000 slices did not, and they are in `FOUND_SEEDS`.
- **`windows` to 180,000: one set address, two sets** (0.3.558). On main
  seeds 100,000-180,000 of `windows` (160,000 queries) hold 6 wrong answers
  and 9 raises; the round fixes all 6 and 3 raises, and breaks none, joins
  -678, CTEs +948. Nine seeds `OPEN` on main below 100,000 now pass, among
  them the HAVING-beside-a-WHERE-gate lead three rounds carried. 1-in-40
  samples of `first` and `spellings` (0-390,000) and `filters` (0-700,000)
  and 1-in-5 of `windows` (0-100,000), 114,000 queries, break none and fix
  5 more; `first` and `spellings` render byte for byte as on main. Over all
  274,000 queries joins -977, scans and summary reads unchanged but for
  -6 reads, CTEs +2,093: a select-phase set under a WHERE aggregate is
  planned beneath it, standalone.
  - A set's address names its expression, not the rows it reads: in the
    WHERE it reads every row, in a select target or the HAVING the rows the
    WHERE kept. The select's copy was planned under the WHERE only when the
    WHERE did not also read it, so it read the WHERE's (124103). Predicate
    pushdown took a membership a parent states over the WHERE's feeder as
    already applied (`PredicatePushdownRemove`), or adopted that feeder
    when pushing, and dropped the HAVING
    (`SelectGrain.having_set_reads_kept_rows`, 154543, 16181). A pushed set
    column a CTE computes itself promoted with no feeder, and
    `merge_irrelevant_group_by` folded a HAVING set's dedup into a scan that
    reads the same address as its WHERE's set (58098; both raised).
  - The HAVING's semijoin restated the WHERE in its set. Planned under the
    WHERE already, the copy read the WHERE's aggregates over the rows it
    kept: `count(tree_id) by *` was 5 of 6 and Quercus dropped
    (`SelectGrain.having_restated_where_recounts`; 126365, and the open
    95045, 67809, 78937, 51466, 54409). The restatement once gave a gate
    atom a host (10318 raised without it); the planner no longer needs it,
    and 10318 now plans.
  - A filter planned standalone under a WHERE aggregate kept the grain of
    the select it was built in, and on the summary paired with rows the
    summary does not hold: a keyless join (136364, 179898; 66427, 115231).
    The kept feeder searches it at its own column's grain.
  - Not fixed (each raises on main too): 134516 (`Could not resolve
    connections`), 150491 (a `by *` total rendered at a keyed grain), 168674
    (keyless join), and the older 1210, 28981, 68226, 73510.
- **`windows` to 100,000, and the nightly's regression** (0.3.557). On main
  seeds 60,000-100,000 of `windows` (80,000 queries) hold 27 wrong answers
  and 7 raises; the round fixes 23 and breaks none, joins -106. 1-in-20
  samples of `first` and `spellings` (0-390,000), 1-in-5 of `windows`
  (0-60,000) and 1-in-20 of `filters` (0-700,000) break none: over those
  172,000 queries joins -18 and CTEs +14, scans and summary reads unchanged.
  - A filter's CASE renders as its content when an INNER parent holds its
    predicate. `JoinHoist` asked which dim columns a child still reads by
    rendering it without the predicate it moves, but with the join, so the
    join being hoisted proved its own column unused; after the hoist the
    CASE read a column no source had (`Rewrite.case_elided_exact`,
    `hoist_takes_elision_proof`). Six `first`/`spellings` seeds raised every
    night since seam 49 (131421, 136182, 159332, 204180, 276188, 295277).
  - A value over aggregates at `species` and `tree_form` stands at
    `species`. The rows at `tree_id` widened only to a grouped or filter
    sibling's keys, so FINAL elected the `tree_form` aggregate as a bridge
    and each tree met every species of its form
    (`SelectGrain.coarse_bridge_fans_out`; 68068 and 13 more queries). A
    BASIC sibling's keys now count.
  - A window claims the NULL its function can return: a running `max` over
    a nullable aggregate is NULL on a first row whose value is, and FINAL
    paired on it with `=` (`Windows.running_max_null_first_row`,
    `running_max_keeps_value`; 98766, 93708, 95949).
  - A ROOT that pairs on its own keys also carries a sibling's key they look
    up: a species scan beside a summary rolled to `tree_form` paired on
    nothing (80344, a keyless join). A key equal to its own (a subset
    join's member) is not looked up: carrying it inner-joined the rowset
    and dropped the anchor rows outside it.
  - Three seeds open on main below 60,000 now pass (18040, 43504, 47444).
  - Not fixed (each wrong on main too): a HAVING set beside a WHERE gate,
    whose semijoin restates the WHERE over kept rows (95045, 67809, 78937),
    and raises 66427, 68226, 73510.
- **`filters` to 700,000** (0.3.556). On main seeds 660,000-700,000 (80,000
  queries) hold 6 wrong answers, 2 raises and 1 invalid; the round fixes 4
  (660213, 660832, both models) and breaks none. On a 1-in-20 sample of
  0-660,000 (66,000 queries) it fixes and breaks none. Over both (146,000 queries)
  joins +85 (85 queries more, 17 fewer), CTEs +146, scans and summary reads
  unchanged: the extra joins pair a projected stream back to its rows.
  - A filter's rows delivering a grouped value they carry pair on its
    grain: `count(tree_id) by city, tree_form` beside `v0` paired on
    `tree_form` alone, and A's three broadleafs read B's count
    (`delivered_value_pairs_on_its_grain`, 660832).
  - A row stream beside a parent standing at its own grain holds only what
    that grain determines: `form0` read off a filter at `species` beside a
    total was taken to carry `city`, found no column and crossed every form
    with every city (`row_stream_beside_projected_parent`, 660213).
  - The first version of the second followed a filter's membership set to
    its grouping and took the filter as projected too, pairing `fc` with
    the rows on `species` alone (`membership_set_projects_no_rows`, 691038,
    found by the range's A/B). A set only tested for membership pairs no row.
    Taking a derived step over grouped parents as projected too dropped the
    filter columns a city build's dedup step carries, and the build paired
    on them (`tree_reporting/test_builds.py`): only a filter is projected
    through its parents.
- **`filters` to 660,000** (0.3.555). On main seeds 620,000-660,000 (80,000
  queries) hold 2 wrong answers and 2 invalid; the round fixes the 2 (652125)
  and breaks none. On a 1-in-12 sample of 0-620,000 it breaks none, and fixes
  the older 281660, 402349 and 538864 (summary). Over both (183,334 queries)
  joins +1,813 over 429 queries, CTEs +1,707, scans unchanged, summary reads
  +135.
  - A join onto two sides on a key no earlier join equated them on keeps
    both equalities: the walk dropped the second side's `city` as redundant
    and A's Acers met B's (`gate_equates_both_lefts`, 402349). The earlier
    INNER join between the two takes the key.
  - A set planned alone under an OR gate reads its values off the gated
    rows: its count was gated, its forms read off every row of the passing
    city (`set_rows_pass_an_or_gate`, 652125, 281660). The gate is hosted
    on the scan its filter reads, unless the set's condition needs a group
    whose keys determine its value (a value with no gated row forms no
    group). That is the joins: the gated scan is a second join where the set
    reads values its condition's groups do not key (`tree_id` beside `by
    tree_form`, `tag` beside `by city`); main is right on those by the data.
- **`filters` to 620,000** (0.3.554). On main seeds 580,000-620,000 (80,000
  queries) hold 2 wrong answers, 2 raises and 3 invalid; the round fixes the
  2 (618120) and breaks none, joins unchanged, CTEs -4, scans and summary
  reads unchanged. On a 1-in-12 sample of 0-580,000 (96,720 queries) it
  fixes 12 (112517, 141488, 175744, 354330, 436742, 520804, 576179) and
  breaks none, joins +4 (233117, 354330: the lookup that keys the pairing).
  - A set also read as a row value is computed on the row: the count read
    the set's subselect feeder as a column outside its FROM
    (`set_read_as_row_is_computed_on_the_row`, 576179). A node's own source
    map and a merge of two resolved sources both skip the feeder where one
    side reads the value as a row.
  - A pairing that lacks a planned key one side holds waits, in the join
    walk, for a third side holding it: the count met the `(city, tree_form)`
    sums on `city, v0` and every A species took both forms
    (`pairing_waits_for_held_key`, 520804). Waiting on a key no third side
    holds only reordered the walk and joined a gate FULL (599983).
  - A FINAL contributor folded into a sibling leaves the sibling holding its
    group, so the plan widens it to that group's keys and it pairs as the
    contributor did (`fold_keeps_its_pairing`, 436742).
  - A filter's own key stands in for a select key it only claims, and the
    other side looks it up (`claimed_key_pairs_on_held`, 354330). Promoting
    every column the claimed key determines cost 307 joins over 262 queries;
    only the filter's pinned keys are promoted.
  - A derived key is not regrafted onto grouped rows a set reads when they
    lack its grain: FINAL pairs it on that grain (`regraft_keeps_paired_key`,
    112517, 141488, 618120). Counting FINAL as a pairing reader everywhere had
    broken TPC-DS q25 and q66; counting it where the host feeds a set does not.
- **`filters` to 580,000** (0.3.553). On main seeds 540,000-580,000 (80,000
  queries) hold 6 wrong answers, 1 raise and 2 invalid; the round fixes the 6
  (547660, 554244, 570362) and breaks none, joins -1, CTEs +32, scans and
  summary reads unchanged. On a 1-in-12 sample of 0-540,000 (90,000
  queries) it fixes 382884 (base) and breaks none, joins unchanged, CTEs +61.
  - A blend between suppliers that a bridge already pairs on identity is
    dropped: the by-species and by-form groups met on a filtered value NULL
    everywhere, every species to every form (`bridged_blend_pairs_through_bridge`,
    554244).
  - A sibling folded into a side whose rows are finer than the side's keys
    counts as the side's own: B's Acer read A's minimum when the fold paired
    on `species` alone (`folded_rows_key_the_side`, 570362). Counting every
    folded sibling cost joins on 541084, 541506, 548077 and 576414; only a
    fold with finer content grain (a filter's, not the select's) counts.
  - Groups computed only for the WHERE (condition-phase aggregates) never keep
    a row of their own: outer-joined beside the select's rows, `sum(height)
    by species is null` held on their padding and brought back a city the
    WHERE drops (`gate_group_keeps_no_row`, 547660). `_cap_gate_joins` caps
    RIGHT and FULL joins onto a gate, at aggregate merges and at FINAL.
- **`filters` to 540,000** (0.3.552). On main seeds 500,000-540,000 (80,000
  queries) hold 19 wrong answers and 4 raises; the round fixes 11 (527117,
  528309, 529221, 531905, 532925, 539591) and breaks none, joins +6, CTEs,
  scans and summary reads unchanged. On a 1-in-8 sample of
  0-380,000 (95,000 queries, main swept at 0e10a6a) it fixes 5 (323880,
  327544, 329184) and breaks none, joins +1, CTEs +3.
  - A gated host whose groups a window regroups pins no filter row:
    `_content_hosted` excused a filter keyed one to one by the `(city,
    species)` counts, but only the window by `city` read them, so FINAL
    paired the filter's ungated pairs on `city` and showed the Ulmus the
    WHERE drops (`regrouped_host_pins_no_row`; the "window over an aggregate
    is not gated" lead; no seed of the range). A host now excuses a row
    filter only when its groups reach FINAL through a group at least as fine
    that shows an output. It costs the 6 joins (506177, 518748, 534567: the
    gate restated where FINAL already pairs the filter INNER on a gated side).
  - `merge_irrelevant_group_by` folded a set's dedup into the scan that
    collapses its filter per species, whose WHERE (the filter's predicate)
    elided the CASE; pushdown then moved that WHERE below, the stamp came
    back at the dedup's grain, the filter itself, and `MAX(CASE ...)` with no
    GROUP BY answered the set with one form (`set_dedup_keeps_its_group`,
    539591, summary only; 527117, 528309, 531905, 532925). The fold re-decides the
    parent's stamps at the child's grain. Blocking the fold instead fixed it
    and cost 16,891 CTEs over the range.
  - Pushdown's transitive hop dropped FINAL's restatement because each
    column the gate reads came off a gated ancestor, but two ancestors, met
    on rows of an ungated stream: A's Acer read A's minimum off one group and
    the Acers' off another, a pair neither tested (`paired_values_passed_apart`,
    529221). The hop now needs one ancestor to supply every column.
  - Not fixed (in the handoff): 508385, 513155, 520804, 534766, 538864;
    raises 502563, 529058, 530670.
- **`filters` to 500,000** (0.3.551). On main seeds 460,000-500,000 (80,000
  queries) hold 11 wrong answers, 3 raises and 7 invalid statements; the
  round fixes 7 (474429, 488901, 495470, 498843) and breaks none, joins
  +518, CTEs +672, scans -7, summary reads +86. It also fixes 452943, open
  since 0.3.550. On a 1-in-8 sample of 0-380,000 (95,000 queries, against
  main's records at 4719a1e, before 0.3.550) it breaks none: wrong 7 to 2,
  raises 13 to 9, joins +798.
  - A set's rows pass the WHERE's gate: its aggregates read the kept rows,
    but its own rows came off the ungated scan, so a tuple the WHERE drops
    met the kept rows' aggregates and joined the set
    (`set_rows_pass_a_row_gate`, 452943; `set_rows_finer_than_their_group`,
    474429). Planning a set alone, the gate is hosted on the scan of the
    set's rows too, unless they pair with a gated group whose grain decides
    what they show or the gate itself. The first version gated the set's
    filter itself, which renders an aggregate atom inline at the filter's
    grain (144447, 95264 invalid), and gated a dimension peel beside the
    scan (32380 raised); both were right on main and are in `FOUND_SEEDS`.
  - A filtered set another concept reads as a value (`count(tree_id ? c)`
    beside `tree_id in (tree_id ? c)`) is one group built twice: the set,
    the rows `c` keeps, and the value, a CASE over every row; read off the
    set, the count lost every group with no linden (`set_is_no_filtered_value`,
    488901). Walking the set under the condition label instead read it over
    every row, not the kept ones.
  - A lookup step is held once per key though a set is wired below it for
    the WHERE: only a filter whose own condition reads a set keeps its
    feeder's rows (`held_lookup_beside_a_set`, 498843: A's Acers summed to 6).
  - A membership's filter is a value of what it tests (`tag` of `tag in
    <set>`), so the counts by `(species, tag, v1)` key a filter by `(species,
    tag)` to a window by `(species, v1)`, which FINAL had paired on
    `species` alone (`membership_reads_its_value`, 495470). Reading every
    condition argument as a value broke 302185.
  - Not fixed: 436742, 466642, 472860, 468556 (in the handoff), 460742,
    471484, 473047, 495074, 498324.
- **`filters` to 460,000** (0.3.550). On main seeds 420,000-460,000 (80,000
  queries) hold 8 wrong answers, 9 raises and 4 invalid statements; the
  round fixes 10 (427448, 438085, 438261, 447252, 447377) and breaks none,
  joins +52, CTEs +6, scans +6 (the fixed seeds now plan), summary reads +4.
  It also fixes 399191 and 380776, open since 0.3.549.
  - A hosted aggregate passed the gate per its own groups: a filter keyed
    finer than its content's grain read rows that never met it, so Quercus
    showed beside the kept broadleaf (`finer_filter_rows_owe_gate`, 399191).
    Rows keyed one to one by a host of an aggregate the filter's condition
    reads are that host's groups and are still excused (424050).
  - A WHERE aggregate's keys tie the scans of the select's rows, as a WHERE
    row argument does: split from the gated stream, a filter's scan had no
    key to re-apply the gate on, and the plan raised a keyless join
    (`gate_keys_tie_the_scans`, 427448, 438261, 447252; 380776).
  - A window over groups that hold none of the gate's keys numbers them
    after the gate is joined on nothing: the gate reaches the rows the window
    reads (`window_off_gate_keys_reads_gated_rows`, 447377, 438085). The first
    version also took windows over aggregates and over the select's own
    groups, and broke 9 queries right on main (428019, 440994, 452092,
    452443, 456994), now in `FOUND_SEEDS`. It also fixes the `windows`
    family's `OPEN` 3018 and 58115.
  - Not fixed: 436742, 452943 (reduced, in the handoff), 420028, 424532,
    424947, 439175.
- **`filters` to 420,000** (0.3.549). On main seeds 380,000-420,000 (80,000
  queries) hold 11 wrong answers, 4 raises and 4 invalid statements; the
  round fixes 4 (399347, 415104) and breaks none, joins -7, CTEs +19, no scan
  or summary read moved. Over 0-380,000 it fixes 6 more (324222, 51436,
  216029, 365745) and breaks none: 17 wrong, 52 raising and 17 invalid left,
  each failing the same way on main.
  - A filter claims the select's grain but holds its groups' keys: where its
    node lacks a pairing's key, the columns that key determines and the
    filter holds key the join in its place (`built_filter_keys_its_groups`,
    324222). Narrowing what the filter claims instead broke 8 seeds right on
    main (382064, 385880, 386754, 389664, 398665, 412117, 418930, 419148).
  - A window numbering rows beside the WHERE's host, not only below it, reads
    the gated rows (`window_beside_host_counts_ungated_rows`, 415104).
  - Not fixed: 354330, 380776, 399191 (reduced, in the handoff), and 381187,
    382884, 391379, 392700, 398329, 402349, 409042.
- **`filters`: main's regressions and three leads** (0.3.548). Main raised
  `Missing source map entry` on 25 queries (14 seeds) since 0dc73d5; the
  round fixes them and 5381, 91381, 261807, 296704 and 357526. Over 0-20,000
  (40,000 queries) it breaks none, joins +29 (25 queries, most a keyed bridge
  where main crossed two filters on `1=1`), CTEs +7, no scan or summary read
  moved. Over 0-380,000 (760,000 queries) it breaks none: each of its 23
  wrong, 52 raising and 17 invalid queries fails the same way on main.
  - A `QueryDatasource` and a `CTE` own their concept lists: a node handed
    its own to each resolution and grew them after, rewriting the earlier
    resolutions' outputs (no theorem; `tests/test_plan_list_ownership.py`).
  - A join key carried onto rows a WHERE gated with a set of the same
    address probes the WHERE's set, not the kept rows' it reads
    (`carried_key_reads_kept_set`, 357526).
  - A filter is a value of its content's grain and its condition's: the row
    stream holding `big` and `species` pairs a filter by `big` as a lookup
    and bridges it to one by `species`, where the two were crossed on
    nothing (`filter_value_keyed_by_reads`, 296704; 261807, 5381, 91381).
  - Not fixed: a filter over `city, species` groups paired on `species`
    alone (`built_filter_keys_its_groups`, 324222, 354330), and 281660.
- **`filters` to 380,000** (0.3.547). On main seeds 320,000-380,000 (120,000
  queries) hold 21 wrong answers, 9 raises and 3 invalid statements; the round
  leaves 7, 7 and 3. Over the full range 0-380,000 (760,000 queries, main swept
  locally at 8692e1d) it fixes 43 (22 seeds) and breaks none: wrong answers 76
  to 41, raises 91 to 83, invalid 17. On queries both answer, joins -1,421
  (598 up, 1,394 down) and CTEs +664; no scan more, summary reads +16, none
  lost. FINAL holds a gate only on groups no row-keyed reader pins, and a
  filter whose content its host carries is no unfiltered stream.
  - The set a WHERE reads over every row is not the one a select target reads
    over the kept rows: a CASE elided as implied by the WHERE's twin counted a
    dropped tree (`kept_set_is_no_where_set`, 275116).
  - A literal `in (...)` list beside a total was read as a set and got no
    gate grain (`literal_list_is_a_comparison`, 313914).
  - A filter shown beside the gate's host read the rows beside it and owes
    FINAL the gate, also where its branch keys no shown column
    (`filter_beside_host_owes_gate`, 309283; `unfiltered_stream_reapplied`,
    333300; 366506 through a derived key).
  - A lookup side stays whole on the row columns only it outputs, and a
    filtered aggregate's step built per row is no value of the keys it pairs
    on (`aggregate_filter_counts_once`, 305799, 18629).
  - A hosted content passed the gate only at its own grain: finer filter rows
    the gate pairs on are gated again (`hosted_content_keys_its_grain`, 360768,
    339324), and a host regrouped past a key pins it on no row
    (`regrouped_host_pins_no_finer_key`, 326039, 367969, 371180).
  - FINAL re-applies a gate only at keys that determine its row columns
    (`gate_keys_carry_its_row_columns`, 202700) and on rows no window numbered
    first (240133); the first versions broke these and 320174, 337508, 360794,
    363929, 366732, right on main, all in `FOUND_SEEDS`.
- **`filters` cover keys** (0.3.546). Over 0-320,000 (640,000 queries, main's
  side swept once and reused) the round fixes 2 (seed 287310, both models)
  and breaks none: wrong answers 57 to 55. 776 statements change; joins +21
  (63 queries up, 33 down), CTEs +500, no scan more, summary reads +1.
  - A row column shown without its key is a key of the select's rows: `city`
    and `tag` beside a window over a filter came off separate groups and
    showed `(B, x)` (`shown_properties_key_one_tuple`, 287310). The final
    cover now counts a shown root property whose keys are all unshown among
    the keys one tuple must supply.
- **`filters` to 260,000** (0.3.544). On main seeds 240,000-260,000 (40,000
  queries) hold 4 wrong answers, 14 raises and 5 invalid statements; the
  round fixes 11 of them (4 wrong answers, 7 raises). Over the full range
  0-260,000 (520,000 queries) it fixes 106 (56 seeds): wrong answers 84 to
  66, raises 202 to 116, invalid 38 to 36, none broken; summary reads +970
  (7 lost, none with an extra scan); joins +444, +576 on statements that
  failed before and -132 on ones that already passed.
  - A WHERE atom's `by *` total beside a value its condition reads goes with
    it onto a set's rows (`gate_takes_its_total`, 235307).
  - A window numbering the rows by row values is gated like an aggregate
    reading them (`window_counts_ungated_rows`, 240133), unless the atom reads
    a set (240967) or the window sits at the grain of the select's
    aggregates, where it numbers groups (187656).
  - FINAL pairs its bridges on the select's grain: two windows partitioned by
    `(city, tag)` and `(tag, v1)` met on `tag` alone
    (`partitions_pair_on_the_select_grain`, 257753).
  - Two sets each read by a select column claimed the other's reader as a
    key and the planner recursed (`sets_key_no_readers`, 256563, the 5 `OPEN`
    recursion seeds and 40 more). Asked of a set no select column reads, it
    joined on no key in 202 queries, which a 4,000-seed slice did not show.
  - Not fixed: 217347, 240270, and a filter bridge FINAL never widens (248230).
- **`filters` to 240,000** (0.3.543). On main seeds 220,000-240,000 (40,000
  queries) hold 6 wrong answers, 35 raises and 3 invalid statements; the
  round fixes 32 of them (4 wrong answers, 28 raises) and breaks none.
  Over the full range 0-240,000 (480,000 queries) it fixes 182 (91 seeds):
  wrong answers 88 to 80, raises 362 to 188, none broken and no summary read
  lost; joins +1,713 (0.09%), 1,615 of them on statements that failed before
  and +98 on ones that already passed.
  - The all-rows marker carries the select's grain; expanded as grain keys
    it demanded the select's computed columns, which no scan holds, and every
    statement with a set over a `by *` total beside a WHERE gate raised
    (`all_rows_marker_is_no_key`, 225484 and 11 more; `OPEN` 7232, 7739,
    13411, 17742, 8532, 39289). Only its scanned columns expand now, and a
    dedup under a row count shows the marker a parent hid (130215).
  - A side that applied a gate holding on NULL is the population: FINAL read
    `sum(height) by tree_form is null` off a padded side and passed it
    (`padding_passes_a_restated_gate`, 226656).
  - A filter whose content is the host's own key holds the host's groups, so
    the gate is not restated over a FULL join with the trees
    (`hosted_key_passed_gate`, 217166).
  - A derived key computed off a dimension peel pairs a filter on its inputs'
    keys; FINAL joined them on nothing (`derived_key_pairs_on_its_inputs`,
    222515). Asked of every derived key, it cost 344 queries a join each.
  - Not fixed: 217347 (a window over a filter read off ungated rows), 235307.
- **`filters` to 220,000** (0.3.542). On main seeds 200,000-220,000 (40,000
  queries) hold 12 wrong answers, 26 raises and 1 invalid statement. Over
  0-220,000 (440,000 queries) the round fixes 13 wrong answers (8 seeds) and
  breaks none, at 147 fewer joins, 34 fewer scans, 402 more summary reads
  and 7 lost (none with an extra scan); 443 queries still fail.
  - A WHERE atom over aggregates at two grains is decided at their union, so
    a value read at its own grain is backfilled onto the rows
    (`gate_grain_is_its_atoms`, 190661). A `by *` total,
    or an atom beside a set, keeps its own grain: widening those fixed 12294,
    25230, 78425 and 91969 but broke 4617, 48509 and six more.
  - A WHERE column stays on the rows a select's set reads; a peel joined at
    FINAL reaches no subselect (`peel_skips_a_set`, 201221).
  - A filter's rows are one per key it outputs, so it pairs on all of them,
    not only its grain's (`filter_rows_keyed_by_outputs`, 201879).
  - 38645, 60455, 70281, 95097 and 97681, wrong on main, answer right too.
  - Not fixed: 204389 (two filters paired on nothing; treating a filter over
    its aggregate's groups as rowless broke five seeds), 198442, 217166.
- **`filters` to 200,000** (0.3.541). On main seeds 180,000-200,000 (40,000
  queries) hold 14 wrong answers, 48 raises and 11 invalid statements; the
  round fixes 30 of them (10 wrong answers, 16 raises, 4 invalid) and breaks
  none, at 288 more joins over 132 queries and no lost summary read.
  Over all of 0-200,000 (400,000 queries) against the round's base, the
  branch fixes 219 failing queries (51 wrong answers, 156 raises, 12 invalid)
  and breaks none, at 2,785 more joins over 1,425 queries, 47 more summary
  reads and none lost; 417 queries still fail.
  - A FINAL dedups a merge that takes a shown property off rows at a key the
    shown columns do not determine: `tree_form`'s grain is its `species`, so
    rows at `(city, species)` read as unique at `city, tree_form`
    (`rows_past_a_property_key`, 11995).
  - A window reads its rows before FINAL can gate them: its merge now knows
    a grouping parent's WHERE atoms as FINAL's does, so it no longer
    FULL-joins the ungated filter rows beside the gated aggregate
    (`window_reads_gated_rows`, 196634, 180857, 183197, 191590, 198475).
  - A filtered aggregate keyed by fewer shown keys than its rows hold
    (`(count(tree_id) by tree_form) ? c` beside `city`) reads the row stream
    for the rest; read off the aggregate alone, FINAL crossed the cities with
    the forms (`filtered_aggregate_reads_its_rows`, 190095; the keyless joins
    183022, 183175). Exempting keys the other shown keys determine saved 75
    joins and lost both keyless-join fixes, so it is not in.
  - A filter folded into the group of its predicate's aggregate renders the
    aggregate inline: it is no GROUP BY key there unless its CASE is elided
    (`predicate_aggregate_keys_no_group`, 196668, 198644).
  - A `by *` total in the WHERE is kept off the statement's rows only where
    an atom reads it beside a membership (`total > x or tag in <set>`); in an
    atom of its own it is backfilled like any WHERE value, and its hosts are
    no longer the set's alone (`total_gate_reaches_the_rows`; six of the
    seven `DisconnectedConceptsException` raises: 182211, 182890, 186629,
    191380, 194381, 198735). Dropping the
    guard entirely broke 182674, 185850 and 186115, each an OR.
- **`filters` to 180,000** (0.3.540). On main seeds 160,000-180,000 (40,000
  queries) hold 11 wrong answers, 55 raises and 6 invalid statements. Over
  0-117,000 and 160,000-180,000 (274,000 queries) the round fixes 58 queries
  (12 wrong answers, 46 raises, ten of them `OPEN` seeds) and breaks none,
  with 371 fewer joins and 1,030 fewer CTEs; summary reads are unchanged.
  - A WHERE gate reaches a filter through the filter of a set its condition
    reads: neither passes the host's rows on (`gate_reaches_a_filter_through_its_set`,
    160158).
  - A filtered value's step built per row repeats its value once per row of
    its key; paired on the column it filters, it is a lookup and is deduped
    (`lookup_side_counts_once`, 167663).
  - A projection that dropped a root key it read only for its WHERE still
    renders it, so a row value keeps its key (`row_value_keeps_its_key`,
    178393 and the keyless joins 2486, 5962, 9759, 12138).
- **`filters` to 160,000** (0.3.539). On main seeds 140,000-160,000 (40,000
  queries) hold 21 wrong answers, 50 raises and 7 invalid statements. Over
  0-160,000 the round fixes 15 queries (9 wrong answers, 6 raises) and
  breaks none, with 38 more joins over 320,000 queries.
  - A gate planned off the summary reads the WHERE's own twin of a shown
    aggregate: the scan handed back the select's alias of the same stored
    column, which the gate never read (`gate_reads_its_twin`; the five
    0.3.538 summary regressions).
  - A WHERE applied below a group says, of the finer rows joined to that
    group on its keys, only that the keys belong to a kept row, until a group
    collapses them to those keys again; nor does a set's subselect filter
    the rows it gates. FINAL had taken such a side as the WHERE's population
    and kept its rejected rows (`coarse_side_filters_no_row`, 151597).
  - A stored aggregate a scan carries for a set's condition alone pins none
    of the scan's rows, so FINAL dedups them (`set_read_column_pins_no_row`,
    152317).
  - Not fixed (each wrong on main too): a derived key read off a peel beside
    a filter's rows (141488, 146267, the 83978 lead), windows over filtered
    keys (141534, 148111), and the `cannot be related` WHERE-gate hosts.
- **A seventh family, `rowsets`, to 3,000** (0.3.559). It writes one of the
  `filters`, `windows`, `compositions` or `expressions` selects as `with r as
  <select>` and reads it back: a select of its columns, aggregates and ranks
  grouped by them, a WHERE over `r.` columns with `by` and `by *` gates, a
  HAVING, an order and a limit, or a base select testing `x [not] in r.c`
  (`Rowsets.lean`). On main seeds 0-3,000 (6,000 queries) hold 62 wrong
  answers and 712 raises, most a RecursionError through a set feeder. The
  round fixes 756 (56 wrong answers, 700 raises) and breaks none: 1210, a
  recursion on main, now reaches the `windows` family's open 1210. Of the
  queries right on both sides, 17 on the summary model stop reading it with
  no more scans, 278 plans join less and 10 more.
  - A rowset `limit` with no `order by` was dropped by the passthrough fold,
    so `count(r.species)` over `limit 1` read 4
    (`Rowsets.limit_dropped_counts_all`).
  - A set feeding a rowset column recursed forever: existence wiring walked
    past the rowset boundary into a body already wired, and a handle's own
    sets were read off its lineage again.
  - `count(r.k)` grouped by `r.k` counted the rows of `r` holding `k`, not its
    values (`Rowsets.count_key_counted_rows`): a count of a rowset key renders
    DISTINCT when the rowset's row identity holds a column beyond the group
    keys and the counted key.
  - A WHERE aggregate over `r` (`max(r.n) by * > 2 and r.n < 3`) read only
    the rows the row atom kept (`Rowsets.where_aggregate_read_kept_rows`): its
    host is no boundary the row atoms are restricted to.
  - A select of `r`'s columns repeated a tuple once per row sharing it
    (`Rowsets.projection_kept_repeats`; 2995), and a NULL group was split in
    two (`Rowsets.null_group_split`): a rowset's aggregate column anchored its
    row, as if no two rows of `r` could share its value. TPC-DS q46 and q68
    now dedup their final rows with a second GROUP BY: `bought` is one row per
    (customer, city, ticket), the select shows no customer key, and no FD
    says a ticket has one customer (dsdgen nulls the keys line by line; 134,298
    of 240,000 tickets mix a key and a NULL). Their rows and times are
    unchanged.
  - A window the select computes was keyless in `r`, so it read as one value
    for the statement (`Rowsets.window_column_read_as_total`): it is keyed by
    the rowset's grain, as an aggregate column is.
  - Not fixed then, fixed in 0.3.560 (below): a HAVING membership inside a
    rowset read its set over every row (1258, 1294, 1542, 1654), and a `by *`
    gate over a body with a window was rendered in a keyed CTE (822, 1262,
    1810, 2573).
- **`rowsets` to 12,000** (0.3.560). On main seeds 0-12,000 (24,000
  queries) hold 32 wrong answers, 37 raises and 6 invalid; the round fixes
  66 (32 wrong, 34 raises) and breaks none, and seeds 0-4,000 of the six
  older families plan as on main (0 broken, joins, scans and CTEs equal).
  Each of the four changes was ablated on the seeds it touches; each is
  needed.
  - A set written in a rowset body's HAVING read every row: the nested
    select's HAVING sourced its set with no conditions, where a select read
    bare plans it under its WHERE (`Rowsets.having_set_read_every_row`;
    24 queries). It is now planned under the body's WHERE, one row per set
    value, as `_CleanFeederCache` does for a top-level select-phase set.
  - The HAVING over a body's node restated the WHERE that node had applied
    (`Rowsets.where_applied_once`): with a window in the body, the restated
    `by *` total was not a column of the HAVING's node and rendered as a
    keyed aggregate or a missing reference (822, 1262, 1810, 2573, 1654; 32
    queries).
  - A value holding an aggregate with no `by` (`sum(height) by fc +
    count_distinct(tag)`) claimed its `by` sibling's grain, so its rowset
    handle was keyed by `fc` and a count grouped by it read every row of `fc`
    (`Rowsets.mixed_value_read_at_its_by`; 3013, 3506, 10738). The handle is
    keyed by the rowset's rows, as a grain-less aggregate's is.
  - A body's FINAL merge claimed the grain its suppliers pin (`city`, for
    `city ? sum(height) by city > 2`) beside a root supplying `species`, a key
    `city` does not determine, so `select r.city` read the body's rows
    undeduplicated (`Rowsets.key_projection_kept_rows`; 11907). The merge
    grain takes every output key the pins do not determine.
  - Cost: planning the HAVING's set under the WHERE adds a scan of what the
    body already scanned: +376 joins and +73 scans over 24,000 queries, on
    158 of them; the other three changes cost nothing.
  - Not fixed (each failing on main too): 4394 and 8574 (a `by *` total over
    a one-row rowset reads a column its CTE lacks), 9747 (`height ? city =
    'B' as v0 where city = 'B'` is exposed as `r.height`, not `r.v0`), and
    1210, the `windows` seed it wraps.
- **`rowsets` to 48,000** (0.3.561). On main seeds 0-48,000 (96,000
  queries) hold 10 wrong answers, 11 raises and 14 invalid; the round fixes 30 (8 wrong, 10 raises, 12 invalid) and breaks none, and seeds
  0-4,000 of the six older families plan as on main (0 broken, scans equal, joins within -2 and +4).
  - A `by *` total over a rowset already at one row per group skipped its
    regroup and read the partial's column off a CTE that lacks it
    (`Rowsets.rollup_of_one_row`; 4394, 8574, 16129, 17959, 37020: invalid
    SQL). The re-aggregate renders as its partial's value, under the filter
    of a filtered rollup.
  - `max(height) - max(height) by species` declared `species` determined it,
    so the domain graph keyed the rowset column by `species` and a count by
    `r.species` read both of Acer's values
    (`Rowsets.bare_value_claimed_its_by`; 13593). A value over a bare
    aggregate that a rowset reads back is keyed by the grain of its body
    (`Rowsets.bare_value_keyed_by_select`).
  - Two WHERE gates of a gated FINAL were each read off their own group and
    joined on nothing, so a city passed beside a species it never holds
    (`Rowsets.gates_joined_apart`; 19402). With two or more gates, the cover
    prefers a group holding the statement's rows
    (`Rowsets.gates_pair_on_rows`).
  - A constant column read back with its body's HAVING keeping nothing
    returned a row: the reading CTE rendered with no FROM, and a constant
    select under a LIMIT resolved to a fresh constant row, dropping its
    filtering parent and the LIMIT (`Rowsets.constant_read_without_rows`;
    43144). A sole parent that filters or limits keeps the FROM, and keeps
    the select off the constant path.
  - JoinHoist moved a HAVING's join into a sibling total over its keys, so
    the rows read back were every species
    (`Rowsets.having_hoisted_into_total`; 28839), and raised where an ORDER
    BY read the join's side (13499). The hoist needs the predicate's keys
    read off the parent it targets.
  - Collapsing a child into its parent showed columns the child had hidden,
    so their pruned inputs rendered as missing references (19359): a sole
    consumer's hidden columns stay hidden.
  - A filter whose condition is the body's WHERE (`height ? city = 'B' as
    v0 where city = 'B'`) was exposed under its content's name, `r.height`,
    not its alias (9747, 31807, 32567, 44603). The alias wins.
  - Cost: +5 joins and +8 scans over 96,000 queries. Dropping the
    bare-value FD instead of keying it by the body's grain cost +259 joins (a
    key kept beside the value joined back on the row key). The gate cover
    moves only beside a second gate, where a lone gate's group is the cheaper
    cover.
  - Not fixed: 29554 (the oracle rounds inner `avg` rows before averaging
    them), 1210 (`windows`), 8628 (`expressions`, summary).
- **`rowsets` to 96,000, and constant bodies** (0.3.562). On main seeds
  48,000-96,000 (96,000 queries) hold 14 failing queries. Over 0-96,000
  (192,000 queries) the round fixes 3 (2 wrong, 1 invalid) and breaks none,
  with -5,317 scans and -26 joins; seeds 0-4,000 of the six older families
  plan as on main. The generator writes no constant body, so
  `tests/discovery/test_rowset_constant_laws.py` crosses five constant bodies
  with WHEREs, tails and reads: 77 of 1,408 cases fail on main.
  - A constant column read back alone repeated once per row its body kept
    (`Rowsets.constant_column_kept_repeats`): `merge_irrelevant_group_by`
    folded the dedup away. A body whose outputs are all constants (a rowset
    column of one included) groups by a constant
    (`Rowsets.constant_column_is_one_row`), and a parent at most one row
    keeps its FROM, so a WHERE or HAVING keeping nothing returns nothing.
  - `order by v0` over a constant rendered `ORDER BY 0`, a column position:
    a constant ORDER BY item is dropped.
  - `count(max(height)) over (partition by city order by sum(height))` was
    keyed by its partition, so `sum(r.v1)` by `(v1, city)` summed the city
    (`Rowsets.window_over_total_keyed_by_rows`; 86962). A window over a
    select-grain aggregate is keyed by the rowset's rows.
  - A dedup folded into a group whose value is a product of aggregates moved
    the body's HAVING into a WHERE (`Rowsets.having_over_aggregate_is_no_row_filter`;
    73053, invalid SQL on summary): such a value holds its parent's GROUP BY.
  - Cost: a scan whose WHERE tests a set re-read the table beside an
    unfiltered twin; it now reads the twin's rows and keeps its sets
    (`MergeTwinScans`), seed 2102 from 2 scans to 1.
  - Not fixed: 73345 (raises; three ingredients together), 54171, 68226,
    73510, 74039 and 75995 (the wrapped select's own), 29554 (the harness).
- **`nested`: a rowset over a rowset** (0.3.563). A new family
  (`tests/discovery/test_oracle_nested_laws.py`) names the `rowsets` read of
  `r` as `s` (`with s as` or `rowset s <-`) and reads `s` back: grouped,
  aggregated, ranked, filtered, tested against `r` (`s.city in r.city`), or
  as a set for a base select. On main seeds 0-40,000 (80,000 queries) hold
  660 wrong answers, 7 raises and 2 invalid; the round fixes 664 and breaks
  none, with -1,160 joins, -3,400 CTEs and no query scanning more.
  `rowsets` 0-24,000 plans as on main but for -10 joins, and seeds 0-4,000
  of the six older families plan as on main.
  - `r.v0`, a count `r` keys by `(city, species)`, read into `s` beside
    `r.city` alone was keyed by `s.city`: the rowset rule that keys a keyless
    value column by the grain gave a column of the grain itself the other
    grain columns as keys. So `s`'s rows claimed one per city, a select of
    `s.city` under a WHERE kept a row per `v0`, a sum by `s.city` split, and a
    `by *` total was read per row (`Rowsets.identity_column_keyed_by_siblings`;
    889; 648 of the 664). Such a column is a property of the rowset's rows,
    with no keys.
  - Grouped by a `by *` column of `r`, `s`'s count over an `r` holding no
    row returned one row of 0 (`Rowsets.total_key_read_as_grand_total`;
    32981, 37649): the total drops out of the GROUP BY, and the empty-group
    guard (`count(*) > 0`) did not see an aggregate computed under a rowset
    handle. It reads the handle's body column now
    (`Rowsets.total_key_over_no_rows`).
  - A body with no keys (`select r.v0, rank r.v0 order by max(r.v0) by r.v0`
    over a one-row `r`) claimed the rank column's grain, so a total over `s`
    rendered at a keyed grain and raised (9770, 27926, 37350). Such a body is
    one row: its boundary claims no grain.
  - Not fixed: 38152 (the 29554 harness rounding), 1210 (`windows`), 8628
    (`expressions`, summary).
- **`joins`: two rowsets joined** (0.3.564). A new family
  (`tests/discovery/test_oracle_joins_laws.py`) joins a `rowsets` select `r`
  to a grouped select `t` (`union`, `subset` or `equal join` on a shared
  column, each declaration true of the data) and reads both: their columns, an
  aggregate of either side, a `by *` total, a WHERE, HAVING, `order by` and
  `limit`. The oracle full-joins the two rowsets, NULL pairing NULL, reads
  `r.k` as the joined key (`is null` on it as a presence probe) and an
  aggregate of a side once per row of that side. On main seeds 0-20,000
  (40,000 queries) hold 1,932 wrong answers and 1,128 raises; the round
  fixes 978 and breaks none, at 933 more joins (0.7%): 1,080 wrong and 1,002 raises
  remain.
  - A WHERE on one side's columns was applied below that side's aggregate,
    then the filtered aggregate was full-joined back to the other rowset: the
    keys it rejected came back padded (`Rowsets.filtered_side_padded_back`;
    `where t.w1 < 2` returned every species). The union join now drops a
    side's padding when the WHERE that side applied rejects it off the key
    (`Rowsets.where_filters_a_union_join`), reading only that side's own
    columns: `year`, read off the anchor, keeps a rowset's padded tickets.
  - `where r.k = v` on the union key narrowed the relation's own join to
    INNER, dropping a row of `t` alone holding `v`
    (`Rowsets.key_read_off_one_side`): the relation's pairing reads the key
    coalesced, so its proofs no longer narrow it (`Rowsets.key_reads_either_side`).
  - A `by *` total beside two joined rowsets took the WHERE at its input, the
    grouping barrier, and FINAL showed every joined row
    (`Rowsets.total_hosted_alone`). A WHERE that rejects NULL is applied at
    FINAL too when the rows shown reach it past the barrier and no keyed
    aggregate read the unfiltered rows (`Rowsets.total_and_rows_read_kept_rows`):
    either the barrier is the only aggregate beside FINAL, or it is a total
    over the joined keys and every sibling aggregate is keyed by the rows
    shown. A NULL-accepting WHERE (`r.k is null or ...`) is left open: FINAL
    reads NULL where the plan padded.
  - A WHERE aggregate's condition-phase input was elected the barrier host,
    so its rows were filtered before the aggregate read them (seed 70;
    `Rowsets.where_aggregate_reads_every_row`).
  - A `subset join` value of `r` beside a count over the joined rows was read
    partial off `r`'s handle, ignoring that `t`'s pseudonym binds the key
    complete, and joined back INNER: the keys `r` lacks were dropped
    (`Rowsets.subset_join_read_inner`; 141;
    `Rowsets.subset_join_keeps_superset_keys`). Only a pseudonym that is no
    declared subset binds a key complete: `merge sat_launch into ~id` leaves
    `id` partial where only satellites bind it.
  - An aggregate's `by` was reduced by the global FD graph, which reads a
    rowset column as its base column: `t.tree_id` determined `r.city` through
    `tree_id -> city` though the rowsets join on species alone (12693, a
    keyless join on main; 303). Each column is now dropped only when the
    others determine it within one rowset's rows, crossing to another rowset
    only through a join key's pseudonym, or when it is another rowset's
    column whose rows the `by` does not fix: the aggregate reads its own
    side once per row, so that column only fans it out (3238). Two
    aggregates over the same joined rows no longer defer each other's WHERE
    to FINAL, which held none of the WHERE's keys (13830).
  - Not fixed: an aggregate of one side fanned out over a sibling's rows
    (`Rowsets.joined_aggregate_reads_each_row_once`, 345), NULL-accepting WHEREs
    beside a padded side (40, 80, 348), keyless
    joins (14, 28, 96, 191, 288, 325, 385, and 14535 beside a coarser sibling
    aggregate) and missing source references
    (39, 133, 136).
- **`joins`: keyless joins** (0.3.567). The `joins` family's largest group
  of failures, 838 of its 1,002 raises on main, was the planner refusing a
  keyless join it had built itself. On seeds 0-20,000 (40,000 queries) the
  round fixes 939, leaving 959 wrong answers and 180 raises (from 1,076 and
  1,002). No query main answered right is answered wrong; 39 that raised on
  main now return wrong rows, each in an open lead below. Queries right on
  both sides cost 202 more joins (0.1%). The other families plan as on main
  (`rowsets` and `nested` 0-2,000, +4 and +6 joins; the six older families
  0-1,000).
  - A column of `r` holding a `by *` total or an `over ()` window was
    claimed one row (`SINGLE_ROW`, read off the content it wraps), so the
    join plan paired `r` with `t` on nothing and the guard refused the cross
    join (14, 288, 325, 385; `Rowsets.total_read_as_one_row`). It is a
    column of `r`'s rows, NULL on a row of `t` alone
    (`Rowsets.total_column_padded`): a rowset handle is one row only where
    its body is.
  - `select t.w0, r.v0, min(r.v0) by t.w0` read `t.w0` off the aggregate's
    groups and `r.v0` off `r`, which share no key, so the FINAL paired them
    on nothing (191; `Rowsets.group_key_read_off_the_aggregate`). The
    columns shown are one joined row's
    (`Rowsets.shown_columns_are_one_rows`). Two groups paired on the columns
    they share hold those tuples only where the shared columns fix one
    group's shown columns, through the rowset handles they key: the pairing
    is a lookup. Paired on `r.tag` beside `t` keyed by `city`, `r.v0` and
    `t.w0` crossed per tag (`Rowsets.shared_key_that_fixes_nothing`). An
    aggregate with no lookup to any other group holding shown columns, or
    one hosting the WHERE alone (a rejected tag came back through it, 6929),
    has its rowset columns read off their own rowsets, which pair through the
    relation. Lookups need only reach every holder: `max(r.v0)` keyed by
    `r.tree_id` and `avg(t.w1) by t.w0` each look `t` up, not each other
    (13823). A shared key that fixes nothing was the first rule's escape
    hatch: moved beside a key that is a lookup, a count lost its zero fill
    (2316).
  - Read off its own rowset, a column the relation pads is NULL on the
    other rowset's rows alone, and an aggregate grouped by it holds those
    rows in its NULL group: the two now pair null-safely (10905), as region
    padding already did (`_pairs_relation_padding`).
  - Not fixed: an aggregate of one side fanned out over a sibling's rows
    (345, 248, 3077, 15756), NULL-accepting WHEREs beside a padded side (40,
    80, 2228, 2799), a WHERE aggregate keyed by the other side's column
    (618, 6319, 7716, 10330), and missing source references (39, 133, 136).
- **`joins`: windows over joined rows, subset keys** (0.3.568).
  - A window over the joined rows ranks one joined row's columns
    (`Rowsets.window_reads_joined_rows`). `rank t.city` beside `r.tree_form`
    folded `t`'s rowset into a window over `t.city` alone, which `r` was
    then joined to on nothing: every key of `r` beside every city. A window
    now declines a contributor whose relation key its grain misses and that
    pairs with a contributor the window never read (`_pairs_past`); a window
    over an aggregate of the joined rows still folds both sides. Either test
    alone is wrong: the key test added joins (502, 6256), and the pairing
    test alone left `r` a FINAL contributor joined LEFT, past the WHERE
    (2617).
  - A window ranks the rows the WHERE kept
    (`Rowsets.window_ranks_kept_joined_rows`). A WHERE on one side's column
    left that side's rowset as a host (it is a side of the active relation)
    and fell to FINAL, past the window: the window ranked rejected rows, and
    the window's CTE did not carry the other side's key FINAL read, so the
    render raised `Missing source reference` (39, 136). A window over rows
    downstream of every dropped side now hosts the atom as its input filter,
    as a GROUP BY barrier does; a window over an aggregate numbers groups
    and is no such host (204 broke without that).
  - A window a FINAL-deferred WHERE wraps owes FINAL the columns it holds as
    real outputs, not hidden bridges: `r.tag` beside `rank r.tag` under a
    `by *` WHERE total was a bridge the wrapping merge could not read (133).
  - `r.k` under a `subset join` reads the joined key, as under a `union join`
    (`Rowsets.subset_key_reads_either_side`). `where r.k = 'linden'` was
    taken as proof `r` was present, so the join narrowed to `r`'s rows and
    dropped the row of `t` alone; a WHERE on any statement-scoped relation
    key now proves no endpoint (`JoinProofs.relation_keys`; 1388, 1672,
    2493). Main was right on 2334 by that narrowing alone; the barrier
    entry below fixes its rollup.
  - Decided: whether a NULL key is a member of a declared relation has two
    readings. The join matrix (`tests/join_matrix`) reads it as one, so a
    NULL group only the subset side holds breaks the declaration and drops;
    the family's oracle read it as no value. The family now declares
    `subset`/`equal` only where both agree and falls back to `union`
    elsewhere (371 of 20,000 seeds).
  - Two joins of one side pair it both ways (`a.k = b.k` and `b.k = a.k`
    through different FINAL contributors) when no right side repeats, and
    the render raised `Invalid join configuration`. `get_query_node` now
    coalesces mirrored joins as it does repeated right sides (11536).
  - A WHERE hosted before a GROUP BY (the barrier above a dropped rowset
    host) filters every sibling aggregate over the joined rows, and of a
    rollup chain the finest: hosted on `sum(t.w0) by r.v0` rolled up from
    the select's `sum(t.w0)` (`Rollup.reaggregated_sum_is_partial`), it left
    the finer unfiltered, and the rollup re-joined it to `t`'s rows on
    `t.w0` (2334; main was right only through the narrowing above). A
    sibling hosted alone left the other reading unfiltered rows.
  - An INNER join key a CTE's own FULL join pads is NULL there, whatever its
    producer proves: `SimplifyNullSafeJoins` turned a gate's `is not
    distinct from` into `=` and dropped its NULL group (10551).

- **`joins`: the shown rows are the WHERE's, key counts read values** (0.3.569).
  Swept seeds 0-40,000 (80,000 queries, base and summary models; 20,000-40,000
  new to the family): 410 queries that were wrong or raised on main are
  right, none that were right broke.
  - The rows a select shows are the WHERE-kept joined rows, whatever
    aggregate sits beside them (`Rowsets.shown_rows_read_kept_rows`). A WHERE
    on a join key is hosted at the grouping barriers, and FINAL reapplied it
    only when the first barrier was a `by *` total or no sibling aggregate
    read unfiltered rows. Beside `max(r.v0)` keyed by the join key, `r.v1`
    and `t.w0` came off the rowsets past both barriers and every species was
    shown (935). FINAL now reapplies the atom whenever it shows a rowset
    column no barrier computes or groups by (`_shown_past_barriers`); with
    the aggregates in that test as well, the aggregates' own outputs
    counted as unfiltered and FINAL read a padded key (2408, 24615).
  - A WHERE that holds on NULL keeps rows the same way
    (`Rowsets.null_test_reads_kept_rows`): `where r.v0 is null`, `not (t.k
    = v)` were never reapplied at FINAL, since FINAL can read padding as a
    NULL that passes. Reapplied everywhere it broke 10 seeds main had
    right. It is reapplied only for the new reason above, and only under a
    coalescing (`union`) relation (`_null_holds_at_final`), since a `subset`
    relation's FINAL re-joins the side it narrowed (7429, 19118, 35255).
    Scoped to that reason, a presence probe of a key the select does not
    show needs no guard (8224, 3985); guarding it left 22 queries wrong. Widened
    to the older reapply reasons too it fixed 10 more queries and cost 40
    joins on queries main had right.
  - An aggregate reads its input rows once each
    (`Rowsets.key_count_reads_its_values`, `Rowsets.repeated_row_sums_once`).
    Beside another rowset's columns the joined rows repeat one side's row
    once per row it joined: `count(r.tree_id)` by `r.tree_id, t.w0` was 4 for
    one tree (8085), and `sum(r.v0)` by the same keys summed it 4 times (248,
    345, 1527). The planner skipped bringing the input to its grain whenever
    that grain was the group's own. One grain rule now decides, with no
    per-function cases: where the planner's input grain is finer than the
    group, the input is brought to it first; where it is the group's own,
    each group has one input row repeated by the join, so the planner records
    the aggregate (`at_grain_aggregates`) and it renders as that row's value,
    `f(MAX(arg))`, without a dedup step. A rowset member is read at its
    rowset's identity, so a rowset behaves as the select it wraps (1784,
    36154).
  - `MergeTwinScans` folded a scan whose filter virtual is computed in the
    scan (no read of its own) into its twin and raised a `KeyError` (9981).
    Such a scan is no twin.
  - Cost: 58 queries (of 80,000) take more joins than main, none fewer
    (+62 joins, +12 CTEs). About 25 are a WHERE reapplied where FINAL in fact
    read filtered rows but no barrier's grain proves it; the rest bring an
    aggregate's input to a grain finer than its group across a join. The
    dedup keeps a key's join twin the applied WHERE reads (`r.city` beside
    `t.city`), or FINAL cannot prove the side's padding fails that WHERE
    (36913).

- **`joins`: union keys read every side, gates keep their side** (0.3.570).
  Swept seeds 0-60,000 (120,000 queries, base and summary models; 40,000-60,000
  new to the family): 418 queries that were wrong on main are right (209
  seeds), and none that were right broke. Main holds 983 failing queries in
  that range, the branch 565.
  - A scalar over a `union join` key reads the coalesced key
    (`Rowsets.scalar_reads_joined_key`, `Rowsets.scalar_computed_on_one_side`).
    `upper(r.species)` was computed on `r`'s rows and padded after, so a row
    of `t` alone showed NULL (1004, 40595, 3319). The scalar's upstream now
    reads every member of the coalescing relation its arguments name, unless
    it is a presence probe.
  - A WHERE beside a rowset FINAL shows is reapplied when FINAL reads a
    column off any rowset's unfiltered rows, not only the boundaries it
    dropped (779, 5740, 6212, 9410), and under `union` when every candidate
    host is itself a barrier (1088, 3009, 4552, 9810). An atom on a join key
    or its presence whose shown columns a barrier computes or groups by is
    not reapplied (`_barrier_columns`, 40202). A presence probe keeps main's
    placement: past a barrier it reads one side's padding (4920, 50292). A
    NULL-holding WHERE on the superset keys of a `subset join` holds at
    FINAL too (40). Under `subset` the every-host-a-barrier rule broke
    13435, 15937, 25820, 57872, so it is `union` only.
  - A WHERE holding on NULL over a rowset's column reads the joined rows
    (`Rowsets.null_test_reads_joined_rows`): a rowset boundary is relatable
    through the scoped join keys of its own rowset, whatever columns it
    lists, so `t.c is null` is not pushed inside `t` (3441, 639, 2862, 4889,
    5245, 6109, 7724, 8595, and 19 more past 10,000). It also lets a
    NULL-rejecting WHERE on a rowset's column filter inside that rowset, and
    is most of the cost win below.
  - A NULL test on a `subset join`'s superset side holds at FINAL
    (`Rowsets.superset_side_null_test_holds`) where every other side's
    column shown comes off the filtered rows: FINAL pads none of that side's
    rows back, so it is reapplied there. Deferred past `t`'s boundary and
    left to the aggregate's input alone, FINAL showed the rows the WHERE
    rejected (54051, 32450; main held 54051 only because `r` was empty, and
    fails the reduced shape with it).
  - A WHERE aggregate keyed by one side's key keeps that side's rows
    (`Rowsets.side_gate_keeps_its_side`): `_cap_gate_joins` capped a gate's
    join to the select's side even on a coalesced key, and lost the rows of
    the other side (40938, 618, 2397, 8164). A union key also proves no side
    present when typing joins (`downgrade_join_for_proofs`), so 8164's join
    stays FULL.
  - An aggregate that shows the completed key and already reads its mate's
    boundary is not joined to that boundary again
    (`Rowsets.completed_axis_read_once`): the re-join brought back a city
    the WHERE rejected (3684, 8228, 8420). Skipped also where another
    contributor shows the key, it lost `t`'s side of the key (981, 28994).
  - A window over an aggregate's groups ranks the kept groups
    (`Rowsets.window_ranks_kept_groups`): the aggregate's group is a barrier
    for a WHERE its window ranks, so the WHERE filters its input (3781, 5757,
    9331, 9365, 9536, 16950). Not when the WHERE reads a join key, where it
    already held (8866, 11084), nor the window's partition, which keeps or
    drops whole partitions (46077).
  - Cost: 4,256 fewer joins and 2,325 fewer CTEs over the 120,000 queries.
    Of the queries right on both, 4,438 take fewer joins and 262 more.
  - Still open: a NULL-holding WHERE under `subset` (812, 2332, 5052), a
    WHERE aggregate keyed by the other side's non-key column
    (7056, 5000), window ranks with join-key atoms (1891, 2553), and
    keyless-join raises (6453, 7946, 40487).

- **`joins`: union keys force no side; joined rows are read once** (0.3.571).
  Swept seeds 0-80,000 (160,000 queries, base and summary models; 60,000-80,000
  new to the family): 212 queries that were wrong on main are right (106
  seeds), and none that were right broke. Main holds 760 failing queries in
  that range (565 in 0-60,000, 195 in 60,000-80,000), the branch 548 (417 and
  131).
  - A non-NULL `union` key forces no side present
    (`Rowsets.union_key_forces_no_side`): the key is either side's, so
    `where t.tree_id = 'b1'` keeps the row of `r` alone. Read as proof that
    `t` is present, the join was narrowed INNER and the row dropped (60204).
    `_coalesced_beside` keeps the key unprovable only where the other side
    shows a column of its own; a side the WHERE alone reads still narrows.
  - A scalar over a presence probe reads the joined rows
    (`Rowsets.probe_scalar_reads_joined_rows`): `not (r.k is not null)` was
    computed on `r`'s rows, where the probe is never NULL (61441).
  - A WHERE gate stands in for a scoped-join rowset's boundary only if it
    holds that rowset's join keys (`Rowsets.gate_keeps_its_relation`): a gate
    keyed by `t.city` covered `t`, and the aggregate crossed `r` with it on
    `1=1` (61305, 8247). Restricted to condition-phase gates: any grouping
    group broke 347.
  - A side whose rows a merge FULL-joined on the coalesced key is a lookup
    off those rows (`Rowsets.joined_rows_read_once`, `JoinFacts.read_through`):
    FULL-joined back, the rows its WHERE rejected came back padded (60615).
    It holds whichever left the walk pairs the side with, so a side paired
    with the other rowset is made a lookup off the stream's root too (23072,
    27477, which an earlier draft broke).
  - A LEFT lookup nothing later joins onto moves past a later join that pads
    its stream (`Rowsets.padded_key_groups_read_once`): `min(r.v0) by t.w0`
    met no row of `r` alone (7716, 7448).
  - A `by *` total under a `union join` is a lookup: LEFT-joined on
    nothing, NULL on a row of the other side, which it never read (69864,
    63135, 67358, 78422, 64812, 63652, 71304). INNER, a total empty over its
    own side dropped every row of the other. A count is 0 over no rows, not
    NULL, so a count still reads the joined rows when the WHERE tests its key
    or holds on NULL over its rowset's columns
    (`Rowsets.total_reads_joined_rows`); not one the WHERE itself reads (70).
  - A side grouped by a key the other side pads (`sum(r.v0) by t.w1`, whose
    NULL group is the rows of `r` alone) joins after that side: walked
    first, its NULL group paired with nothing and came back a row of its own
    (14598).
  - A WHERE gate keyed by a `subset` or `merge` mate of a rowset's join key
    holds that key, and stands in for the rowset (685): the mate is the key on
    every row. A `union` mate is NULL on the other side's rows, and does not.
  - Cost: 220 more joins and 219 more CTEs over the 160,000 queries. Of the
    queries right on both, 186 take more joins (+190) and 70 fewer (-80).
    The rest are gates keyed off the join key (`max(t.w1) by r.city` over a
    `species` join, `min(r.v0) by *`): the shape main crossed with the other
    side on `1=1` (8247, 61305), right there only by its data.

- **`joins`: padded keys stay keys; WHERE reaches FINAL past every pad**
  (0.3.572). Swept seeds 0-100,000 (200,000 queries, base and summary models;
  80,000-100,000 new to the family): 298 queries that were wrong on main
  are right (149 seeds), and none that were right broke. Main holds 687
  failing queries in that range (547 in 0-80,000, 140 in 80,000-100,000;
  70 of them raise), the branch 389 (309 and 80; 8 raise).
  - A kept output a contributor bridges hidden (`r.tag` beside its `union`
    mate `t.tag`) is unhidden for the merge that wraps FINAL's WHERE: left
    hidden, the merge had no source for it (`Missing source reference`: 1294,
    4207, 61501).
  - Another rowset's column leaves an aggregate's `by` only when the `by`
    fixes no row of that rowset and the rest of it fixes every column of the
    aggregate's own (`Rowsets.partner_column_splits_rows`): `min(r.v0) by
    t.city, r.city` merged the groups `t.city` splits (40487). The second
    condition alone broke 32696 and 71088, where the first holds.
  - A join plan's boundary columns are read off rowset outputs, inputs and
    members, and off grain components only as a fallback: a grain spelled
    by a mate named the other rowset, and the join lost its axis: `rank r.v0
    over t.tree_id order by max(r.v0) by t.tree_id` crossed every value of
    `r` with every tree (6453, 7946, 8066, 9345, 63589).
  - A padded join key (both sides of a `union`, the target of a `subset`)
    never leaves a `by` (`_fd_minimal_lineage`) nor the select grain
    (`_keep_padded_join_keys`): reduced to the side that determines it,
    a `subset` side's key showed padded rows as NULL (81677, 68147, 78180,
    78434, law seed 90).
  - A proof on a `union` key keeps the side it is read off
    (`Rowsets.union_key_proof_keeps_padded_side`): branch proofs passed
    no coalescing keys, so `r.species = 'Acer'` narrowed FULL to RIGHT
    (88992).
  - A NULL test on a `subset` key, or a presence probe, holds at FINAL
    (`Rowsets.subset_key_null_test_holds`): hosted beside a `by *` total
    alone, FINAL showed the rows it rejected (83532, 89410, 94635).
  - A window over an aggregate's groups reads the WHERE the aggregate
    applied only when no other rowset's rows join in after it: `rank t.w0
    over r.v0` under `union join` read `r`'s rows past the aggregate's
    filtered input (92376, 92859, 92881, 93612, 94700, 95062, 98910, 99197,
    83909).
  - `not (x is null)` (`coalesce(x is null, False) = False`) proves `x`
    non-null, so the reapply at FINAL sees it reject padding (81505).
  - Under `union`, a WHERE hosted at an aggregate is reapplied at FINAL when
    FINAL shows a column off a stream the hosts never filtered, the atom
    rejects padding, and its aggregates are keyed by join keys FINAL shows
    (80231, 99418). An atom holding on NULL read FINAL's padding as a pass
    (22786, 40391, 81386), and one keyed off the join key paired on nothing
    there (4920, 24191, 37699).
  - Cost: 548 more joins and 688 more CTEs over the 200,000 queries. Of the
    queries right on both, 1,508 take more joins (+1,560) and 846 fewer
    (-1,212). The more are the `union` reapply at FINAL, which joins the
    WHERE aggregate in once more; where another conjunct FINAL already
    applies rejects the padding (`r.city = 'B' and max(t.w0) by t.tree_id
    <= 2`), it is redundant.
  - Still open: a `union` key's own-side dependencies fix no row the other
    side alone holds (`Rowsets.padded_column_fixes_no_row`): `_fd_rows`
    reads `r.species -> r.tree_form` on the coalesced key, and `avg(t.w1)
    by r.species, t.tag` renders as a grain match (87373, 88127, 90946,
    97527). Skipping the row fixed them and stranded `where t.tree_form =
    'linden'` past the aggregates (31656). More in
    `docs/handoff_formalization_next.md` area 4c.

- **`joins`: padded aggregate reads, rowset bridges, WHERE holds past
  padding; the WHERE hosted once on the joined rows** (0.3.576). Swept seeds
  0-180,000 (360,000 queries, base and summary models) against main at
  de023b9: 166 queries that were wrong on main are right (83 seeds), and none
  that were right broke. Main holds 222 failing queries in that range (24
  raise), the branch 56 (6 raise).
  - The WHERE has one home: a `joined_rows` group over the joined rowsets
    that every consumer reads (`v4_helper/joined_rows.py`), padded by a
    `padded_rows` layer where a padded join needs its NULL rows. Condition
    placement puts an atom there instead of copying it down each branch and
    reapplying it at FINAL, which drops most of the old FINAL reapplies.
  - The host reads a rowset at its own row grain, or through a WHERE
    aggregate that carries its rows; FINAL reads the host's columns off the
    filtered grouping rather than a fresh unfiltered read.
  - A presence probe that would read padding past the host keeps its plan.
  - A never-padded (superset) side's own atom stays on its rowset only when
    that rowset is keyed by the join key and the atom rejects NULL: a finer
    side's filter drops no partner, and NULL-holding atoms pass the padded
    rows (11754, 57676, 174572, 177619, 178242).
  - A presence probe on a side's key reads that side's own column, not the
    coalesced key (`Rowsets.presence_probe_reads_own_side`).
  - A rowset is a bridge only on the axes its rows hold uniquely
    (`Rowsets.bridge_unique_on_its_key`).
  - Under a padded join (`union`, or `subset` on its subset side) a WHERE
    keeps padded rows an aggregate must read: a key test feeding a count
    (`Rowsets.padded_group_counts_zero`), a NULL test over a padded column the
    group does not fix (`Rowsets.padded_null_test_drops_partnered_keys`), and
    a WHERE aggregate keyed by a padded column
    (`Rowsets.where_aggregate_groups_padded_rows`; 135371, 28020, 53709,
    150849). A one-rowset test keyed by the joined key adds only NULLs, and
    keeps main's plan (63651).
  - A `by *` total makes no rowset finer, and an empty total pads `subset`
    rows as a lookup (`Rowsets.total_makes_no_rowset_finer`,
    `Rowsets.empty_total_pads_subset_rows`); a barrier coarser
    than a shown column fixes no row (`Rowsets.total_by_coarser_key_fixes_no_row`).
  - A WHERE host keeps the columns of the rows it kept
    (`Rowsets.host_holds_kept_columns`; 81985), unless a padded join pads them
    and FINAL does not reapply the WHERE (158095, 133808); groups filtered
    below a window that a rowset reaches around do not hold the WHERE
    (`Rowsets.filtered_groups_rejoined_hold_no_where`; 89516).
  - A `union` join-key atom filters the rows a window ranks
    (`Rowsets.where_on_union_key_filters_ranked_rows`; 2553).
  - A WHERE gate stands in for a rowset only where it holds that rowset's
    relation key: a key the gate carries beside its grain counts only where
    the grain determines the rowset's rows (`max(r.v0) by r.species` does not
    hold `r.tree_form` over rows keyed by `r.v0` too; 135559, 49370, 161866).
    A repeat read of a rowset is told apart only by its row-value arguments,
    and twin scans under a rank stay apart (16403, 76455, 7275, 13364).
  - Tried and dropped as unsound: folding an output window into the host,
    and widening grouped readers to the host's columns. The widening read a
    column across a padded join as if the join key fixed it (10958) and
    mutated shared group nodes into keyless joins (25757).
  - Cost (0.3.578, against main at 0.3.577 over seeds 0-180,000): 166
    queries fixed, none broken; 60,730 queries take fewer joins and 2 (one
    seed, 162979) more, none more scans; net -95,875 joins, -73,011 CTEs
    and -21 scans, no summary read lost. 162979 is in
    `local_scripts/oracle_sweep/accepted_regressions.json` (a WHERE
    aggregate keyed by a hidden column, grouped off the host and joined
    back; open).

- **`joins`: a NULL-holding WHERE reads padded rows; narrowed joins read
  every row; a barrier's WHERE reapplied beside totals** (0.3.575). Swept
  seeds 0-140,000 (280,000 queries, base and summary models): 53 queries
  that were wrong on main are right (27 seeds), and none that were right broke. Main
  holds 207 failing queries in that range (13 raise), the branch 154
  (11 raise).
  - A `union` member keeps its own address when the grain pin asks whether the
    select keys fix a WHERE's reads (`Rowsets.null_absorbing_where_reads_padded_rows`):
    `t.tree_id -> t.species` fixes `r.tree_form` on `r`'s rows only, so
    `not (sum(r.v1) by r.tree_form = 5)` was evaluated on `r`'s rows and the
    row of `t` alone dropped (5000). A query `subset` join pads its subset side
    the same way (`DomainGraph.padded_members`,
    `Rowsets.subset_side_absorbs_on_padded_rows`); a global `merge` pads
    nothing. Under `subset` alone, a value keyed by select keys skips the pin: FINAL
    joins it on them, and a padded row reads its NULL group
    (`_keyed_by_select`, 757).
  - Rows filtered off a join that kept every row of a side read that side as
    a lookup (`Rowsets.narrowed_join_reads_every_row`): read-through asked
    for a FULL join, and the covered rule had narrowed it to LEFT/RIGHT, so
    FINAL FULL-joined the unfiltered side back (120503, 96). Not where a
    NULL-holding atom reads the side's own columns (18028, 78572, 80372).
    An authored `subset` side is narrowed too: its unmatched rows were shed
    with their partner (`Rowsets.subset_side_shed_with_partner`, 95660).
  - A WHERE hosted at a barrier is reapplied at FINAL past every barrier, not
    the first (`Rowsets.barrier_filters_only_its_rows`; 122736, 133300).
    Under `union` the barriers' join peers do not stand for FINAL's columns
    (42378, 114278, 117030, 121715, 125523), and a window beside the barriers
    reads unfiltered rows (92125). The reapply is skipped where one barrier's
    rows look the rest of FINAL's columns up inside the same rowset
    (`_looked_up_beside`; 9315 and 117030 need the same rowset).
  - A WHERE gates the rows an aggregate reads
    (`Rowsets.where_gates_aggregate_input`): an aggregate group was taken for
    a side of the active relation, so the WHERE waited for FINAL and
    `min(t.w0)` summed rows it rejects (84357). An aggregate reading another
    aggregate the WHERE gates still defers (5276); one computing another
    WHERE atom's value gates no rows (128899, 102741).
  - Cost: 714 fewer joins and 813 fewer CTEs over the 279,793 queries right on
    both, no more scans; 115 take more joins (+116), 792 fewer. The more-joins seeds
    are in `local_scripts/oracle_sweep/accepted_regressions.json`: mostly the
    `union` reapply past every barrier, which main skipped by reading only the
    first (a `by *` total); see handoff area 4c.

- **`joins`: a joined key's own-side column fixes it on that side's rows
  only; padded NULL groups are lookups** (0.3.574). Swept seeds 0-140,000
  (280,000 queries, base and summary models; 120,000-140,000 new to the
  family): 194 queries that were wrong on main are right (97 seeds), and none
  that were right broke. Main holds 401 failing queries in that range (344 in
  0-120,000, 57 in 120,000-140,000; 15 raise), the branch 207 (186 and 21).
  - Under `union` (and `subset`, whose subset side pads too), an FD from one
    side's column into the join key holds on that side's rows only
    (`Rowsets.own_column_fixes_key_on_own_rows`): a NULL `r.species` groups
    every row `r` pads, whatever their key. `joined_fd_closure` reads the
    strict closure with a padded key reached only through its whole group, and
    the grouping consumers (`_minimize_build_grain`, `_splits_aggregate_groups`,
    `determined_past_nulls`, build grain reduction, `_model_fd_preserves`) use
    it, so `avg(t.w1) by r.species, t.tag` is no grain match (87373, 88127,
    90946, 97527, 26949). The strict closure is unchanged: applied there it
    broke the join matrix's union pairing, and skipping the FD row outright
    stranded a WHERE past the aggregates (31656).
  - An aggregate grouped by a column a query-scoped join pads holds a NULL
    group of exactly the stream's padded rows
    (`Rowsets.padded_key_groups_read_once`): joined on that column it is a
    lookup into the stream, not a side to preserve, when no atom filters the
    joined rows (70073, 74260, 81833, 126991; with one, 131051 broke).
    A grouped stream's NULL group carries what the join pads, so
    `_model_fd_preserves` reads it through the joined closure (21260, 13501).
  - A side holding such a NULL group waits, in the join walk, for an unjoined
    side that lacks the padded column and hosts the rows or carries a scoped
    join key, and seeds no tree before it unless it holds a scoped key itself:
    seeded, it met the guest's rows before any were padded (74623, 12995, a
    reduced `subset` case); keyed, it pairs on the key first (96964, and six
    rank-window seeds that broke without the exemption).
  - Past `by *` totals alone, a NULL-holding atom on the superset side's
    columns holds at FINAL (`Rowsets.superset_side_null_test_holds`; 20230,
    5052, 66586, 77613, 21662, 22424); a keyed barrier still reapplies (63216).
  - An aggregate whose parents read one side of the join alone holds none
    of its padding, so there the side's own columns fix the key
    (`reads_padded_rows`): `count(t.tree_id)` over `t` surfaces
    `t.tree_form` and FINAL does not join `t` back on its grain (4244).
  - Cost: 148 more joins and 679 fewer CTEs over the 279,599 queries right on
    both, no more scans; 194 take more joins (+216), 68 fewer. Those sampled are
    aggregates reading both sides (`min(r.v0) by t.species`), whose NULL group
    holds every row the other side lacks: main surfaced the key there and
    split that group, wrong where it holds two keys (14499, varied).

- **`joins`: the subset side's NULL test holds at FINAL; gate rows pad no
  total** (0.3.573). Swept seeds 0-120,000 (240,000 queries, base and summary
  models; 100,000-120,000 new to the family): 112 queries that were wrong on
  main are right (56 seeds), and none that were right broke. Main holds 456
  failing queries in that range (390 in 0-100,000, 66 in 100,000-120,000;
  8 raise), the branch 344 (292 and 52).
  - A total LEFT-joined off a stream of WHERE gates alone is INNER
    (`Filters.gate_row_pads_no_total`): a gate's row stands for no row of the
    select, so the padded total was one (nightly `first` 302783).
  - Under `subset`, an atom holding on NULL over the subset side's columns
    holds at FINAL (`Rowsets.subset_side_null_test_holds`): FINAL FULL-joins
    that side on its key, padded exactly where the joined rows pad it, so
    `where r.v0 is null` beside a `by *` total alone showed every row of the
    superset side (8572, 2332, 5585, 8441, 8887, 61172, 63202, 73467, 74038).
    The superset side's own columns hold there only as before (54051).
    FINAL skips the reapply where it could not change a row: the
    barriers' groups (closed over the grains they determine) cover every
    column shown, and each aggregate beside them reads every superset-side
    rowset shown (`GroupBucket.populations`), so no row the filter rejected
    joins back. 11029 plans one JOIN; 93431 and 85933 keep the reapply.
  - A join key FINAL shows past a barrier counts as covered only where a
    barrier holds it, not whenever it is a join member (60648, reduced).
  - A ranked aggregate keyed by a join key renders as its own CTE under
    `subset`, so a key WHERE filters the groups the window ranks (1891).
    Under `union` FINAL filters and the guard stays (31987); 2553 is open.
  - `read_through` covers declared subset keys as well as FULL-declared ones.
  - Among the sides that can join whole, one that determines a planned key
    a walked side holds, and still pairs with an unwalked side, joins after
    the others (`JoinFacts.awaits_its_key`): met on the rest of the key
    alone, `max(t.w0) by r.species, t.city` fanned out (84804, reduced).
    Passed over when no other side was whole, it handed the step to a side
    that was not, and a window joined on half its partition fanned out
    (`filters` 436742, caught by the law suite).
  - Seeds 0-20,000 of `filters`, `windows` and `first`, A/B against main:
    none broken, the same joins, 66 fewer CTEs.
  - Tried and backed out: reading `rows` through any join of the side
    (INNER pairings drop rows: 53493, 76784, 78572 broke) or a RIGHT join's
    preserved side (11 `union` seeds broke, 18028 among them); seeding the
    join walk at the read-through reader (duplicate CTE aliases in 20 seeds).
    91908 wants the first done soundly: a RIGHT join reads every row of its
    other side when that side's keys are among the preserved side's. 812
    needed the superset side's NULL test held unconditionally, which broke
    63216; 89209 needed the reader-seeded walk.
  - Cost: 2 more joins and 34 fewer CTEs over the 239,544 queries right on
    both (8 take one more, 6 one fewer). Of the 8, 49910, 82466 and 95081
    keep FINAL's reapply where a barrier's groups do not hold every column
    shown, and 66809 is join order.

- **A read rerouted to a parent that had hidden the column** (0.3.582,
  `Rewrite.carry_shows`, `Rewrite.carry_old_reads_hidden`). The nightly
  `spellings` sweep was red from 0.3.576 on five seeds (20221, 94759, 191703,
  250720, 362302) with SQL the engine rejects: a column read off a CTE that
  does not select it. `ReuseParentLookup` reads a lookup's columns off a
  parent that already joined it; since 6300073 it also fires on an INNER join
  every row matches, and so runs after `HideUnusedConcepts` has hidden, in that
  parent, a column no consumer read yet. Its carry skipped any column the
  parent already output, hidden or not, so the reroute read a hidden column,
  and the next hide pass hid the lookup's copy too. The carry now shows every
  column it reroutes. Regression rows in
  `tests/optimization/test_reuse_parent_lookup_hidden.py` (9 of 10 fail on
  main).

- **Groups of the joined rows looked up onto a rowset's own rows** (0.3.583,
  `Rowsets.own_rows_hold_no_padding`). `joins` 137479, reduced: `with r as
  select species, tree_form, min(height) by tree_form as v2 where species =
  'Acer'; with t as select species, tree_form; select r.tree_form, r.v2,
  t.tree_form, count(t.species) as c union join r.species = t.species`
  returned 1 row of 4 (`subset join` too). The count groups the joined rows
  by `r.tree_form, t.tree_form`; its NULL `r.tree_form` group holds the rows
  of `t` alone. FINAL read `r.v2` off `r`'s own rows and kept them as the
  preserved side, pairing the groups onto them: two rules each read that
  NULL group as one a row of `r` would meet. Under `union` the host rule
  (`r` covers the merge grain, reduced through the joined key) kept `r`;
  under `subset` the guest-padding lookup rule (`_guest_padding_only`)
  did. A side's rows now say whether they come through the statement's join
  of rowsets (`SideFacts.reads_scoped_join`), and a padded NULL group beside
  rows that do not, in a merge that does not join the rowsets itself
  (`_padding_unheld`), keeps its own rows. Regression rows in
  `tests/discovery/test_sweep_joins_shapes.py` (4 of 6 fail on main).
- **A HAVING kept a padded group's rows apart from the rows it groups**
  (0.3.583, `Rowsets.having_keeps_padded_groups`). `joins` 83855, reduced:
  `with r as select tree_form, species ? species = 'Quercus' as v0 where
  tree_form = 'broadleaf'; with t as select tree_form, max(height) as w0;
  select r.v0, t.w0, min(t.w0) by t.w0 as p0, min(t.w0) by r.v0 as p1 subset
  join r.tree_form = t.tree_form having p1 != 10` lost the two rows of `t`
  alone, which the HAVING keeps (without it the rows were right). The lookup
  reading of a padded NULL group (`_guest_padding_only`) waited for no atom to
  filter the joined rows (131051 dropped padded ones), and otherwise preserved
  the group: it seeded the walk, and reached `t` only through `r`'s own rows.
  A filtered group now pairs with the rows INNER: the groups the atom kept
  meet the rows it kept, padded ones included, and 131051 is unchanged.
- **A rowset column read as the select's aggregate** (0.3.583,
  `Rowsets.window_rows_dedup_to_shown`). `joins` 10735, reduced: `rowset r <-
  select city, tree_id ? height > 2 as v0, species ? max(height) by tree_form
  > 0 as v1; rowset t <- select city, max(height) as w0; select r.city, r.v1,
  t.w0, rank t.w0 over r.city order by t.w0 desc as p0 equal join r.city =
  t.city` showed `(A, Acer)` twice: `r`'s rows `a1` and its NULL `v0` share
  it. FINAL's dedup skips a window ordered by a select-grain aggregate
  (`_reads_aggregate`), and that test recursed through `t.w0` into its body's
  `max(height)`. A rowset column is a column of its rows; the test stops at
  one.
- **An aggregate of one side keyed by the joined key filtered on its own
  rows** (0.3.584, `Rowsets.where_on_padding_reads_joined_rows`). `joins`
  101681, reduced: `with r as select city, species where city = 'B'; rowset
  t <- select species, max(height) as w0; select t.species, count(r.city) as
  p0 subset join r.species = t.species where r.city is null` returned no row
  (`count(r.city) + 0`: all four species) where Quercus and Ulmus count 0.
  The count's argument reads `r` alone, so the joined-rows host was skipped
  ("each side filters its own rows") and the WHERE ran on `r`'s rows below
  it: the padded groups it keeps never existed there. A group keyed by
  another rowset's column, or by a join key, reads that rowset's rows too
  (`_needs_joined_rows`). The same rule fixes `joins` 57714 (`where t.tag is
  null` beside `sum(t.w0)` grouped by the `union` key returned `r`'s rows
  padded; `Rowsets.presence_probe_tests_joined_rows`).
- **A `union` key test narrowed the join beside an atom holding on NULL**
  (0.3.584, `Rowsets.union_key_forces_no_side`). `joins` 107665 and 20054,
  reduced: `rowset r <- select species, sum(height) as v0 where city = 'B';
  with t as select species, city, count(tree_id) as w0; select r.species,
  t.city union join r.species = t.species where r.v0 is null and r.species =
  'Quercus'` returned no row of `(Quercus, A)`. A key test on a coalescing
  relation proves no side present, but `_relation_proofs` kept it as a proof
  whenever another atom passed a NULL, on a claim that the merge re-joins
  the sides FULL above it; here it narrowed the merge INNER. The exemption
  (`JoinProofs.accepts_null`) is gone.
- **A rowset column read off its own rowset beside a group whose grain fixes
  it** (0.3.584, `Rowsets.grain_fixed_column_read_off_group`). `joins`
  45002, reduced: `with r as select tag, tree_id, count(tree_id) as v0; with
  t as select tag, tree_id, count(tree_id) as w0 where height > 2; select
  r.v0, r.tag, t.tree_id, max(t.w0) by r.v0 as p0, sum(r.v0) as p1 equal
  join r.tag = t.tag` returned six rows of three. `p1`'s grain dropped
  `r.tag` through `t.tree_id -> t.tag = r.tag`, so no group offered it and
  FINAL read it off `r`'s rows, paired on `r.v0` alone. A group keyed across
  two rowsets offers FINAL the shown rowset columns its joined closure fixes
  (`_rowset_columns_fixed_here`); the plan has one join fewer.
- **A padded COUNT left NULL under FINAL's dedup** (0.3.584,
  `Rowsets.dedup_keeps_padded_count`). `joins` 39794, reduced: `select r.v0,
  t.species, count(r.city) as p0, avg(t.w0) by r.v0 as p1 subset join
  r.species = t.species` showed NULL counts for the species `r` lacks. A
  grouping source zero-filled only the counts it re-sums; FINAL grouped only
  to dedup and passed the count through from a parent it left-joined. A
  count a grouping source reads from a parent is padded like any other
  (`QueryDatasource._read_from_parents`).
- **A filter over a re-summed aggregate collapsed into `MAX(CASE ...)`**
  (0.3.584, `Filters.filter_over_group_sum_is_per_group`). `joins` 75995's
  wrapped select, reduced on the summary model: `select species, species ?
  sum(height) by species != 2 as v0, tree_form ? tree_form in (tree_form ?
  city = 'B') as v1` rendered `max(CASE WHEN sum(...) != 2 ...)`, which no
  engine accepts. `v1` made FINAL group to the species grain, and `v0`'s
  predicate read the partial FINAL re-sums there. A predicate over the
  grain and aggregates the CTE evaluates is one value per group, so it no
  longer collapses (`collapsed_filters`).
- **A summary peel bridged on a column it does not hold** (0.3.585,
  `Cover.peel_bridges_only_on_its_columns`). `joins` 124972 and 160896's
  wrapped selects, reduced on the summary model: `select city, species,
  sum(height) as v0, count(tag) by city + count(tag) by tree_form as v1,
  max(tag) as v2` raised a keyless join. The merge of the values by `city`
  and by `tree_form` elected the dimension peel at `city, species` (read
  off `tree_summary` for `v0`) as its bridge, on the claim that `species`
  determines `tree_form`; the summary holds no `tree_form`, so the peel
  could not be widened to it. A peel bridges only on the columns it
  outputs (`_peels_short_of_keys`); otherwise the row stream holding the
  form is elected, as on the base model.
- **Two parents covering each other were both dropped** (0.3.585,
  `SelectGrain.mutual_cover_drops_both`). `joins` 73345 and 73510's wrapped
  selects, reduced: `select species, max(max(height) by city, species) +
  max(height) by tree_form as v2 where tree_id in (tree_id ? count(tree_id)
  by city, species - count(tag) by city, tree_form > 0) or count(tree_id) by
  city, species = 1` raised a keyless join (73345: no connection). The
  by-species group's row stream sits below the WHERE's set, and the set's
  condition aggregate at `city, species` carries `tree_form` too: each
  provided what the other did, so `_covered_by_descendant` dropped both and
  the group lost `tree_form`. A parent is dropped only for a cover it does
  not cover back, or for its lineage descendant. The same rule fixes `joins` 229886 (`renders
  no column` for a rowset's window column) and `windows` 28981, 68226, 73510
  and 134516, and `filters` 12425.
- **A rowset's columns lost the FDs among its select's outputs** (0.3.585,
  `Rowsets.rowset_keeps_select_fds`, `species_off_value_pairs_every_tree`).
  `joins` 238518, reduced: `rowset r <- select species, tree_id, sum(height)
  as v0; rowset t <- select species, tag, count(tree_id) as w0; select
  t.species, r.tree_id, t.w0, rank t.w0 order by max(t.w0) by t.species,
  r.tree_id, t.w0 asc as p0 equal join r.species = t.species` showed every
  tree beside every species. The `by` dropped `t.species` through `r.tree_id
  -> r.species = t.species` (the domain graph knows `tree_id -> species`),
  but `build_fd_closure` held only what a rowset column's own grain says, so
  no group could carry `t.species` and the window's merge read it off `t`'s
  rows paired on `t.w0` alone. A rowset's columns are its select's outputs
  renamed over a subset of the rows, so what one output's closure fixes, its
  rename fixes among the rowset's columns (`_rowset_rows`); the plan has one
  join fewer. Lifting the closure exposed a false row it read: an
  expression over a bare aggregate (`sum(height) / (sum(height) by city -
  7)`) carried its other parents' grain, `city`, though the bare `sum` is at
  its select's (`city, tag`); it now takes its select copy's grain (`joins`
  205557 and 213062 went wrong without it).
- **A presence probe computed off a grain's coalesced key** (0.3.586,
  `Rowsets.probe_off_grain_key_drops_padded_row`). `joins` 206983, reduced:
  `with r as select tree_id, max(height) as v0; rowset t <- select tree_id,
  max(height) as w0 where height > 2; select r.v0, count(t.w0) as p0 union
  join r.tree_id = t.tree_id where t.tree_id is null or min(r.v0) by
  r.tree_id >= 1` dropped the trees `t` pads whose `v0` is NULL (a2, a4);
  182774 is the same with `t.species is null`.
  The WHERE aggregate's group is keyed by the join key, and the demand pass
  lets a grouping group compute any value of its grain keys itself; the
  probe's one lineage parent is the key, so the group computed
  `coalesce(t.tree_id)` off the joined key, which holds `r`'s value on the
  padded rows, and `t.k is null` never held. A probe is never
  computed off a grain key (`_group_reads`): it is read from its own side's
  boundary, which materializes it before the join.
- **A window beside a WHERE read through another rowset ranked one side's
  rows** (0.3.586, `Rowsets.padded_null_group_split_by_join_key`). `joins`
  208609, reduced: `rowset r <- select tree_form, count(tree_id) as v0,
  sum(height) as v1; with t as select tree_form, species, count(tree_id) as
  w0 where height > 2; select r.v1, t.w0, rank t.w0 order by t.w0 asc as p0
  union join r.tree_form = t.tree_form where sum(r.v0) by t.species != 1`
  dropped the rows `t` pads. Windows were exempt from the joined-rows host,
  so the WHERE was placed on the window over `t`'s rows and FINAL joined
  `r` INNER. A window now needs the host when the WHERE reads a rowset it
  does not (`_needs_joined_rows`). Hosted, the WHERE aggregate was handed
  the host's grain as outputs and grouped by `t.tree_form` beside
  `t.species`: on the padded rows that is the coalesced join key, so the
  NULL species group the two padded rows share split in two, each summing
  1. An aggregate of the joined rows the host reads back takes no join key
  from the host's grain unless its own grain fixes that relation on the
  joined rows (`_coalesced_keys_off_grain`). Withholding every sibling's
  key, from any consumer, cost 20 seeds of `joins` 0-240,000 a join.
- **Harness: an average rounded before it was aggregated** (0.3.586). The
  oracle's `avg` returned six decimals, so an `avg` over a rowset's `avg`
  column, or a sum of averages, differed from the engine in the sixth
  decimal: `joins` 31648, 69527, 106522, 108648, 141842, 149219,
  187310, 191023, 191982, 211562, 216440 and 232976, `rowsets` 29554 and
  `nested` 38152 were listed wrong on main. The oracle's `avg` is now an
  exact `Fraction`, rounded only where rows are compared (`normalize`); a
  rowset's literal drawn from it is the six-decimal value the query
  writes (`shown`), so the generated queries are byte-identical (checked
  over 100,000 seeds of each of the nine families).
- **A rowset's FD read on the rows its join pads** (0.3.587,
  `Rowsets.padded_determinant_splits_null_group`). `joins` 236662, reduced:
  `with r as select species, tree_form, count(tree_id) as v1 where species
  = 'zzz'; with t as select tree_form, city, max(height) as w0 where tag =
  'x'; select r.species, r.tree_form, t.city, sum(t.w0) by r.species as p0
  subset join r.tree_form = t.tree_form where r.v1 is null` showed `p0` 5,
  2 and NULL where every row's is 7. Inside `r`, `species` fixes
  `tree_form`, so the aggregate's capability (the concept graph's FD) held
  `r.tree_form`, and FINAL read it off the aggregate
  (`_held_off_joined_rows`) and paired on it. On the rows `r` pads that
  column is `t`'s key beside a NULL species, so the NULL group split per
  key. A group of the joined rows holds a shown column only where the
  joined FD closure of its grain fixes it, the WHERE's one-literal pins
  included (`where t.tag = 'x'` fixes the coalesced key: 237129), and only
  when it aggregates another rowset's columns
  (`_split_null_group_changes_values`): the column can vary only across the
  rows the grain's rowset pads, whose own columns are all NULL, so an
  aggregate of them reads the same on any split
  (`Rowsets.own_side_aggregate_ignores_split`; narrowed without that test,
  183381, 213687 and 237129 each took a join more than main).
- **A padded NULL group paired onto one side's own rows** (0.3.587,
  `Rowsets.padded_group_pairs_onto_joined_rows`). `joins` 195572, reduced:
  `with r as select tree_form, sum(height) as v0, count(tree_id) as v1;
  with t as select tree_form, tag, max(height) as w0 where height > 2;
  select t.tag, r.v1, sum(r.v1) by t.tag as p0, min(r.v0) by r.v1 as p1
  subset join t.tree_form = r.tree_form` showed `(NULL, 1, NULL, 2)` beside
  the right `(NULL, 1, 2, 2)`. `p0`'s NULL group is the rows `t` pads
  (guest padding), and `t`'s own side holds no NULL tag, so the join typing
  read the group as unpaired and preserved it (RIGHT). Beside the INNER
  join to `p1` that preserved side reseeded the walk (`_preserved_past_inner`),
  which then started from `p0`, joined `t`'s own rows on `t.tag =` and
  FULL-joined `r` back. Joined after the side holding the scoped join, the
  stream holds the padded rows that group stands for: it is a LEFT lookup
  (`_guest_lookup`), null-safe on the key.
- **A `by *` total dropped by an identity dedup** (0.3.587,
  `Rowsets.total_rides_any_dedup`). `joins` 210839 raised `renders no column
  for _r_v2`; reduced it needs no join: `with r as select city, tree_form as
  fc, height as v0, tree_form ? max(height) by * != 10 as v1, min(height) by
  * as v2; select r.city, r.v2`. FINAL read the total through the `fc`
  stream as a passthrough, then deduplicated that stream to its declared
  identity (`species`, `_at_declared_identity`) keeping only outputs in the
  identity's FD closure, which names no `by *` value. A one-row output is a
  function of any key and now stays.
- **Harness: values rounded either side of a boundary** (0.3.587). Rows
  were compared after rounding both sides to six decimals, so a value the
  engine's double and the exact oracle put either side of a rounding
  boundary read as wrong rows (1/128 rounds to 0.007812, the double one ulp
  above to 0.007813). Rows now compare as bags with each number within
  1e-9 of its partner (`same_rows`); `normalize` still prints them.
- **A shared producer widened in place** (0.3.588,
  `Windows.shared_producer_widened_fans_out`). `windows` 34305, reduced:
  `select tree_id, sum(height) by city, tree_form + count(tree_id) by
  species as v0, count(tree_id ? city in (city ? city = 'A')) as v1,
  sum(height ? tree_id in (tree_id ? height < 8)) as v2` showed a1 and a2
  twice. The node computing `v0` reads the tree rows and renders deduped
  to its outputs `(city, species, v0)`. A filter looked `v0` up off it on
  `tree_id` (`_key_lookup`), widening that node in place: its dedup was
  gone, and FINAL, reading the same node as one row per `(city, species)`,
  fanned out. A producer whose outputs do not hold its grain is widened as
  a copy (`_lookup_carrier`). `windows` 20332 renders the original's dedup
  as one CTE more than main, whose final lookup fanned out the same way: it
  was right only under a HAVING that kept one tree per `(city, tree_form)`.
- **A rank ordered by a stored aggregate** (0.3.588,
  `Windows.stored_order_window_counts_ungated_rows`). `windows` 40037 on the
  summary model, reduced: `select city, species, sum(count(tree_id)) over ()
  as v1, dense_rank() over (order by max(height) desc nulls last) as v2
  where count(tree_id) by * != 6 or species = 'Tilia'` ranked Tilia 4th of
  every group, not 1st of the one kept. A window ordered by an aggregate
  numbers groups the aggregate's placement gates (187656), but where a scan
  stores the aggregate (`_stored`) no group computes it, so the window reads
  the scan's ungated rows: it hosts the gate itself, one reading a set
  included (`_reads_stored_aggregate`; 240967 keeps sets off other windows).
  A group at the window's grain excuses it only when the window reads
  through that group.
- **A rowset's window claimed its partition** (0.3.588,
  `Rowsets.window_over_select_aggregate_claims_no_partition`). `joins` 72242
  and 31210 (wrong on main's nightly records; neither was listed): `with r
  as select city, height > 2 as big, count(min(height)) over (partition by
  city order by sum(height) asc nulls first) as v0` claims `city -> v0`, but
  `r` has a row per `(city, big)` and `v0` is 0 and 1 in city A. A dedup
  grouped by `v0` and dropped it as determined, and FINAL paired the copies
  on the rest: every row twice. A rowset's window over a select-grain
  aggregate is one value per the select's row (`_reads_select_grain_row`,
  the 213062 rule for expressions). A plain select's window keeps its row:
  dropping it there cost 421 queries of `windows` 0-20,000 a join. So does
  one that orders no rows: `min(c) over (partition by city)` is one value
  per city (`Rowsets.unordered_window_is_partition_value`). `joins` 20114
  takes a join more than main, which read a running window's partition FD
  to compute `min(t.w0) by t.city` in the `(t.city, r.v0)` group: right
  there only as `t.city` fixes `t.w0`; a `count` in its place is wrong on
  main.
- **A rowset's filtered key read as a constant** (0.3.588,
  `Rowsets.grainless_rowset_column_is_no_constant`). `joins` 57199: `with r
  as select species, tree_form, city ? avg(height) by * <= 10 as v0` leaves
  `r.v0` without a grain (it is a component of `r`'s, the q05 rule), and the
  FD closure reads an empty grain as a constant. Rows joined to `r` were not
  deduped to the select's grain under a rank, which counted each Acer tree
  once per city. A multi-row rowset column with no grain claims nothing
  (`_grainless_rowset_column`), unless the rowset is `limit 1`: one row, so
  every column is a constant (`rowsets` 4063 took a join more without that).
- **Harness: a SQLite float text past 15 digits** (0.3.588).
  `test_volatile_operand_drawn_once[SQLITE]` held a text to `repr` when the
  double it reads back as has a short one; SQLite's last digit can land on
  such a neighbour (`0.10000000000000001`), one draw all the same. The text's
  own digits now pick the check (`test_sqlite_text_past_fifteen_digits`).
- **A gate FINAL owed was dropped beside a stored aggregate** (0.3.589,
  `Filters.stored_gate_value_needs_no_pairing`). `filters` 683500 on the
  summary: `select tree_id, count(tree_id) by * as v0 where city in (city ?
  species = 'Ulmus') or sum(height) by city, species - max(height) by * = 2`
  returned B's trees too. FINAL re-applies a gate reading a set only where
  it can pair each aggregate the gate reads (`_final_pairs_set_gates`); the
  summary stores the `(city, species)` sum, so the scan FINAL reads holds it
  as a column and no `species` to pair on, and the gate was skipped. An
  aggregate a contributor holds needs no pairing.
- **A window numbered rows a set gate rejects** (0.3.589,
  `Filters.window_numbers_rows_a_set_gate_rejects`). `filters` 513155 and
  96629: `select tree_id, city ? min(height) by city != 9 as v0, row_number()
  over (partition by v0 order by tree_id desc) as v1 where min(height) by
  city, species < 5 or species in (species ? tree_form is null)` kept every
  tree. A set is no input filter of a window (240967), so the gate was
  hosted on the aggregate `v0` reads alone and the window read the ungated
  scan. Such a window's scan now hosts the gate, as a set's filter's does
  (`_hosts_reading_unfiltered_rows`).
- **A filter's claimed key was taken for a column** (0.3.589,
  `Filters.claimed_key_is_no_column`). `select city, species, tree_form,
  (max(height) by tree_form) ? min(height) by species > 0 as v0, row_number()
  over (partition by species order by city desc) as v2` raised `renders no
  column for city, v2`: the filter claims the select's grain but is built off
  its aggregates, so its node holds no `city`. The window's row parent was
  projected without the key its sibling "supplied". A filter supplies a
  source column only when its node holds it (`group_merge._supplied`).
- **Keys split over two siblings were paired by neither** (0.3.589,
  `Filters.split_keys_pair_on_the_row_stream`). `filters` 689177: with
  `(sum(height) by city) ? city = 'A' as v1` beside that `v0`, one filter
  holds `species` and the other `city`. Each key being some sibling's, the
  row parent was projected to `tree_form` alone, and sharing that with one
  filter counted as a pairing with both: the filters met `on 1=1`, eight
  rows for five. The parent keeps its keys while a sibling holding one is
  met by neither its projection nor, on an unfiltered column, a sibling
  that is (`grain_contract._unbridged`).
- **A group stood in for a rowset beside that rowset's key** (0.3.590,
  `Rowsets.stand_in_keeps_its_relation`). `joins` 277059: `with r as select
  species, tree_form; with t as select tree_form, species, count(tree_id) as
  w0; select t.tree_form, t.w0, r.species, rank r.species over t.tree_form
  order by max(t.w0) by t.tree_form, t.w0, r.species asc as p0 equal join
  r.tree_form = t.tree_form` ranked each `(form, species)` pair once per `t`
  row sharing a count. The aggregate, at `(r.species, t.w0)`, covered `r` as
  the window's parent, and the merge paired it with `t` on `t.w0` alone: `r`'s
  join key `tree_form` was gone, so every `t` row with that count met every
  species. A stand-in that drops a rowset's relation key does not cover the
  rowset for a consumer reading rows (a window) beside a sibling that is
  read for the key and that the stand-in would meet on a column short of
  the sibling's key (`_drops_relation_side`, the rule a gate already had,
  with `_fans_out`); the query takes the join main skipped. Wider
  forms each cost correct queries a join: any sibling outputting the key
  (34 of `joins` 0-2,500, and 347 broken: a sibling the stand-in covers too
  reads no key), a sibling met on its own key (251950), one sharing no
  column, which the merge bridges on carried keys (257759), and an
  aggregate consumer, which rolls the stand-in's rows up at their grain
  (259234).
- **A grainless rowset column was a constant to the WHERE** (0.3.590,
  `Rowsets.grainless_boundary_is_no_constant`). `joins` 250095: `with r as
  select city, species ? tree_form is null as v0; ... select t.city, r.v0,
  max(t.w0) by t.city as p0 equal join r.city = t.city where r.v0 is null`
  returned the non-NULL `v0` rows too. `r.v0` is a component of `r`'s grain,
  so its bucket has none, and the barrier closure took an empty grain for
  "every key held": the NULL test read as decided below FINAL, which then
  skipped it. The 0.3.588 rule for the FD closure, at the closure that hosts
  a WHERE (`_barrier_closure`).
- **A set's existence source outlived its CTE** (0.3.590,
  `Filters.set_and_value_of_one_address`). `joins` 255598 and 275742, and
  bare: `select city, count(tree_id ? height is not null) as v0 where tree_id
  in (tree_id ? height is not null)` rendered a FROM-less reference to the
  set's CTE (`Referenced table ... not found`). The aggregate's input and the
  WHERE's set are one address; when the aggregate's group folded into its
  child, the parent kept reading the address through the set's existence
  source, though the child now computes it. `apply_child_merge` takes such an
  input off the child, as it does an output.
- **A select-phase aggregate took its WHERE-phase twin through a set**
  (0.3.591, `Filters.set_twin_feeds_no_value`). `joins` 259271, bare: `select
  species ? sum(height) by species > 4 as s where species in s and
  count(tree_id) by * <= 30` raised `renders no column`, and with `by city
  >= 4` in place of the total it showed a NULL row beside Quercus. The WHERE
  tests the set over every row and the select reads `s` over the kept rows,
  so `sum(height) by species` is planned once per phase. `record_twin_reuse`
  took the WHERE-phase group as the select-phase one's twin because it is
  upstream, but only through the set's existence edge: a set feeds no rows,
  so the value never reached the consumer, which output no sum. A twin is
  reused only along row edges.
- **A side lost a column the FINAL cover elected it for** (0.3.591,
  `Filters.elected_value_is_kept`). `filters` 409042, reduced: `select
  tree_id, species ? species = 'Acer' as v0, tree_id ? tree_id in (tree_id ?
  count(tag) by species = 5) as v1, count(tag) by species as v2` raised
  `renders no column for v0`. FINAL elects the `v0, v1` filter for `v0`; the
  count's group claims it can render `v0` (a value of its `species`), and
  projecting the filter to the merge grain took `v0` off it on that claim.
  A column the cover elected a parent for, and a sibling claims without
  outputting it, stays on that parent's projection when it is a value of the
  columns the projection keeps (`final_merge_sides._claimed_off`,
  `grain_contract._keeping`); one keyed off a column the projection drops,
  the sibling renders by that key. The claim still counts in the siblings'
  supply: discounting it there changed whether a parent is projected at all
  (28 `joins` queries in 240,000-260,000 took a join more), and keeping every
  claimed column cost 14 `filters` queries in 0-8,000 a join or two each.
- **A total beside a membership gated only a set's rows** (0.3.591,
  `Filters.total_beside_a_set_gates_the_rows`). `filters` 534766, reduced:
  `select tree_form, species ? tree_form in (tree_form ? sum(height) by city,
  species < 0) as v0 where count(tree_id) by * = 0 or tree_id in (tree_id ?
  height > 100)` keeps no row, yet returned every form. A `by *` total an
  atom reads beside a membership was never backfilled onto the statement's
  rows (`_total_beside_a_set`, kept because it once raised 182674, 185850 and
  186115 with `Could not resolve connections`); its only host was the scan
  under the set's aggregate. 0.3.543 removed that error's cause, and the
  three seeds plan right with the total backfilled like any WHERE value only
  sets read, so the exception is gone.

- **A set over a nullable value held its rejected rows' NULL** (0.3.592,
  `Filters.set_holds_kept_rows`). Reduced from the handoff's lead: `select
  tree_id where city = 'A' and max(height) by species in (max(height) by
  species ? species = 'Acer')` kept `a4` (Ulmus, no height) beside the Acer
  trees, on main too. The set's filter reads the aggregate the membership's
  left side is, so `_drop_implied_ordering_edges` took its EXISTENCE edge
  (the consumer reaches it by lineage), and the builder, seeing no set, built
  it as a CASE stream: every species but Acer added a NULL member, which
  identity matching paired with Ulmus's NULL max. The dropped edge's source is
  now marked (`GroupAttrs.feeds_set_past_lineage`), and a group so marked that
  only FINAL reads, never as a value, is built as a set
  (`group_build._read_as_set`): its WHERE keeps the rows the condition passes.
- **A filter read past a gated host through a set was excused the gate**
  (0.3.592, `Filters.set_passes_no_gate`). `filters` 472860, reduced: `select
  city, tree_form, city ? city in (city ? count_distinct(tag) by city,
  tree_form = 2) as v0, min(min(height) by city, tree_form) over (partition by
  tree_form) as v1 where count(tree_id) by city, species >= 2` showed B beside
  A, on main too. The gate's host is the `(city, tree_form)` aggregate that
  feeds the window and the set's condition. `v0`'s rows were taken for the
  host's groups (`_content_hosted`), which `_groups_reach_final` found reaching
  FINAL through the set's filter; and with the window partitioned by `v0`
  too, the filter was not read by FINAL alone, so it was never flagged as read
  past the host. A host's groups reach FINAL along row edges only, and a
  filter whose other readers the host covers counts as read past it
  (`_read_by_final_alone(..., covered)`, in the flagging test only: the
  reapply test keeps the strict form, which 240133 needs).
- **A select-phase aggregate read its condition-phase twin's every-row
  value** (0.3.592, `Filters.condition_twin_reads_other_rows`). `filters`
  508385, reduced: `select species, tree_form ? tree_form in (tree_form ?
  avg(height) by species != 5) as v0 where (count(tree_id) by species <= 2 or
  city = 'B') and not (tree_form in (tree_form ? avg(height) by species !=
  5))` showed every `v0` NULL; Acer over the kept rows (`b1`) averages 7, so
  broadleaf is a member. A WHERE aggregate gets its own `_wscope` address,
  but one inside a set keeps its address in both phases, so
  `record_twin_reuse` took the condition-phase group as the select-phase
  one's twin, and the gate's join passed its value on to every select-phase
  reader. A condition-phase twin is reused by a select-phase group only when
  every value the WHERE reads is at that group's grain or coarser, so it
  keeps or drops whole groups (`final_cover._same_rows`; TPC-DS 44's per-item
  gate keeps its one scan). A select-phase group's condition-phase parents no
  longer offer a value a select-phase aggregate recomputes, unless a gate
  reads it (`group_build._without_condition_twins`).
- **A filter built off a group's rows was read as the select's rows**
  (0.3.593, `Filters.filter_over_groups_keys_them`). `filters` 204389,
  reduced: `select height > 2 as big, tree_form ? min(height) by tree_form !=
  1 as v0, sum(height) by big as v1` returned nine rows for four, a `FULL
  JOIN ... on 1=1` no guard caught. The filter's condition reads only an
  aggregate by `tree_form`, so its node was built off that aggregate's groups
  alone (its root parent supplied nothing and was sliced off), one row per
  form, while its group still claimed the select's grain. The tree rows
  holding `big` and `tree_form` therefore paired with it on a key that
  identified neither side, a BLEND, which `elect_bridges` never elects, and
  the two suppliers stayed islands. FINAL now reads the node: a filter whose
  one parent is a `GroupNode` is unique at that group's keys
  (`grain_contract._filter_group_keys`), so the row stream looks it up and
  bridges it to the sum by `big`. A stored column in the key's place (`tag`)
  rode the filter's rows and was right on main; a derived or renamed key
  (`height > 2`, `tag as k`) has its own group. 27 of the 252 cases of
  `test_filter_over_groups_laws.py` failed on main this way.
- **A rollup at a renamed grain was summed twice** (0.3.593,
  `Rollup.renamed_grain_is_final`). `select city as k, species ? min(height)
  by tree_form != 2 as v0, sum(height) by k as v1` on the summary model
  showed 16 for A's Acer. The stored sums were re-summed by `city`, but
  `pending_rollups` compared the value's grain, written `k`, with its rows'
  `city` by address and found it still partial, so FINAL summed it again
  over the two Acer trees it was joined to. `at_own_grain` now reads a
  rename an aggregate is grouped by as the address it names when no concept
  map is passed (`aggregate_rollup._renamed_bys`). One of the 252 cases.
- **A filtered total was planned as one value of the statement** (0.3.594,
  `Filters.filtered_total_is_per_row`, `Filters.filtered_total_reads_one_row`).
  `select species, tag, (max(height) by *) ? tag = 'x' as f` showed 7 on the
  `y` row; named (`max(height) by * as m, m ? tag = 'x' as f`) it returned
  ten rows for five, FINAL crossing both values with every row on `on 1=1`;
  `select species, (max(height) by *) ? species = 'Acer'` showed 7 on every
  species. `calculate_granularity` let a filter inherit its content's single
  row and ignored what its condition read, so the CASE was grouped to the
  total's empty grain. A filter is now one row only when its condition reads
  one too; at parse time a written total takes its condition's keys, as `1 ?
  c` did (`filter_item_to_concept`; a bare aggregate keeps the select grain
  it takes later); and an aggregate over `((t) + 1) ? c` reads its rows by
  those keys rather than walking into the scalar
  (`_walk_aggregate_grain_inputs`). The same rule fixes the constant twin
  `sum((1 + 1) ? tag = 'x')` (2 on main, 8) and the raise of `select tag, 1 ?
  (max(height) by *) > 3`, and retires the filter's scalar collapse. 700 of
  the 1,000 cases of `test_filtered_total_laws.py` fail on main.
- **A concept over `random` was drawn once per name** (0.3.595,
  `Sharing.select_twice_redraws`, `Sharing.where_redraws`,
  `Sharing.twin_scan_redraws`). With `x <- random(1000) + id * 0`, `select
  id, x, x * 2 as y` showed a `y` that was twice another draw, `where x >
  0.5` kept rows by one draw and showed another (about half the rows shown
  failed it), `sum(x)` and `max(x)` at the row grain differed, `select id, x,
  max(x) by g` showed rows above their group's max, and `where id in (id ? x
  > 0.5)` showed rows whose `x` failed it. The renderer inlines a concept's
  lineage wherever a CTE computes it, and the planner scans a table once per
  branch, so every name and every branch drew anew; SQLite's flattener
  re-inlined a CTE's column into each consumer naming it, and ClickHouse
  runs a CTE again at each reference. A final pass
  (`optimizations/volatile_draws.py`) now gives each draw one CTE: it splits
  a CTE naming a draw twice into an inner CTE drawing it as a column, points
  a CTE that scans a table (or folded it in) at that table's drawing scan,
  looks a draw up there by the table's key where a CTE draws over rows a
  parent passed it (whether or not the draw reads that key: `z <-
  random(1000) + g * 0` is one value per row too), and folds two drawing
  scans of the same rows into one.
  SQLite and ClickHouse materialize a CTE that draws (ClickHouse under
  `enable_materialized_cte`). A draw named once is left inline
  (`Sharing.inlined_once_is_drawn`). On main, 85 of the 90 cases of
  `tests/core/test_volatile_concept_laws.py` fail, and 29 of the 31 of
  `test_volatile_concept_shapes.py`.
- **A padded constant was dropped from ORDER BY, and a window over padded
  rows claimed the shown tuples' grain** (0.3.596,
  `Rowsets.padded_constant_is_value_or_null`,
  `Rowsets.padded_constant_orders_rows`, `Rowsets.padded_key_fixes_no_row`;
  `joins` 325328 and 336500, wrong on both models). With `r` holding Acer
  alone and `v0 <- 1 + 10`, `select t.tree_id, r.v0 union join r.species =
  t.species order by r.v0 asc nulls first limit 2` showed two Acer trees:
  the renderer drops an ORDER BY term it reads as a constant, and
  `_constant_column` called a rowset's column of one a constant wherever it
  was read, though it is NULL on every row the join pads. A column is now a
  constant of a CTE only where that CTE renders it, not where it reads it off
  a parent. Separately, `select t.tree_id, r.v0, rank r.v0 over t.tree_id
  order by r.v0, sum(t.w0) by * as p0` showed `(NULL, 1)` twice, once for
  each of Tilia and Ulmus (rows of `r` alone): `WindowNode` declared the
  grain of its projection, `(r.v0, t.tree_id)`, over joined rows at
  `(r.species, t.tree_id)`, so the merge beside the total read them as
  deduped. A window keeps its parents' rows, so it now inherits their grain,
  as `FilterNode` and `SelectNode` do, spelled as its projection's where that
  is the same key under a joined name (`r.tree_id` for `t.tree_id`), so a
  window still shares a CTE with a sibling reporting that name (83372, which
  the plain inheritance cost a join); the window alone was right on main
  because a GroupNode sat above it. The same rule fixes `nested` 111's
  shape, unswept as wrong because its WHERE empties it: a rowset `s` at
  `(species, tree_form)` whose window ranks `r`'s rows, one per city, under
  `count(s.species)` counted Acer once per city; the group now dedups first.
  16 of the 17 cases of `test_sweep_round_596_shapes.py` fail on main.

- **A window beside a pinned value dropped the pin, and two windows in an OR
  raised a cycle** (0.3.597, `Pin.lookup_drops_padded_anchor`,
  `Reads.mutual_reads_cycle`, `Reads.ordered_reads_acyclic`; found probing
  `tests/helpers/models.CUSTOMERS_DERIVED`, both on main). `select customer_id,
  status, order_seq` gave cat, the customer with no order, a NULL `status`,
  where `select customer_id, status` and the same select under `where
  customer_id = 3` give `'in-transit'`; `coalesce(amount, 0)` beside a window
  read NULL, not 0. With a window present, the read election re-homed the
  pinned BASIC onto a dimension lookup at its reads' own key (the order),
  dropping its edge from the customers' domain, so the CASE ran on order rows
  before the join padded cat. A pinned group now takes no dimension lookup.
  Separately, `select status, count(customer_id) as n where order_seq is null
  or order_rank > 1` raised `Graph contains a cycle`: every read is elected
  over one graph before any is applied, and the two windows, each holding the
  other's inputs, elected each other. A read whose parent already reads its
  group is now skipped. 14 of the 14 cases of `test_sweep_round_597_shapes.py`
  fail on main, and the fuzzer's `pin_beside_window_invariant` fails on 30 of
  32 datasets there.

- **A WHERE holding on a padded row dropped it under two `~` families**
  (0.3.598, `NullReject.constant_names_no_population`,
  `NullReject.literal_in_or_null_keeps_padding`,
  `NullReject.constant_keeps_all_or_none`; found probing
  `tests/helpers/models.LINE_ITEMS`, both on main). `select user_id,
  product_id, state, count(line_id) as n` holds user 3 and product 3, neither
  with a line, each padded by the FULL join of the two families. Under `where
  1 = 1` (or `true`) product 3 was gone: the constant was applied in every
  branch, so the users' branch read as the WHERE's population and was joined
  INNER, though a constant passes the padding as it passes the rows. A
  constant now makes no side the population. `where user_id in (1, 2, 3) or
  user_id is null` dropped the same row, where `user_id = 1 or user_id is null`
  kept it: the region-domain placement that renders such an atom after the
  join skipped any atom with `existence_arguments`, and a literal list's is
  `[()]`, truthy, so the atom was pushed into each branch and the same
  narrowing followed. The placement now asks whether any argument is a set.
  11 of the 11 cases of `test_sweep_round_598_shapes.py` fail on main; two
  are a window beside a NULL-absorbing value, which lost both padded rows.
- **An OR across two `~` families lost a padded row beside a lookup**
  (0.3.599, `NullReject.final_restate_reads_padding`, `NullReject.keep_idem`;
  found probing `LINE_ITEMS` with WHEREs that hold on a padded row, on main).
  `select user_id, product_id, state, count(line_id) as n where state = 'ca'
  or cost > 2.5` lost product 3, which no line references: the aggregate
  applied the WHERE on its input rows, where product 3's own `cost` is 3, but
  the region-domain placement restated it at FINAL because `state` is an
  output the aggregate does not emit. FINAL read `cost` off the side joining
  products to lines, which pads product 3, so the restated atom was UNKNOWN.
  A lookup the host's grain determines adds no row, so the atom is no longer
  restated for one. 98 of 378 crossed probes (an OR of a user-side and a
  product-side atom, beside `state` or `cost` and a count or `revenue`) fail
  on main, none on the branch; 6 of 6 cases of
  `test_sweep_round_599_shapes.py` fail on main.
- **A set OR'd across two `~` families lost and invented rows** (0.3.600,
  `NullReject.joined_set_loses_member`, `NullReject.set_condition_proves_no_row`;
  found probing `LINE_ITEMS` with a set in the OR, the lead 0.3.599 left).
  `select user_id, product_id where user_id = 3 or product_id in (product_id ?
  cost > 2.5)` returned every user and every product unpaired, for `(3,
  NULL)` and `(NULL, 3)`. Three causes, each needed: a membership skipped the
  region-domain placement, so the atom filtered the line rows only and FINAL
  padded every user and product back; the set's condition scan carried the
  lines' span (`carry_region_spans`), so the set read only products with a
  line and lost product 3; and `collect_applied_conditions` counted the set's
  own `cost > 2.5` as a branch's proof, typing the `cost` lookup beside a
  count INNER. A membership now takes the region-domain placement when it
  can hold on a padded row (the atom's proofs miss a column it reads); a scan
  whose condition subgraph reaches the statement only through existence edges
  carries no span; a set's subselect is no branch whose conditions every row
  passed. 150 of 240 cases of `test_two_family_set_laws.py` fail on main,
  none on the branch; 7 of 7 cases of `test_sweep_round_600_shapes.py` fail
  on main.

- **A select's values beside empty rows** (0.3.607, issue 1366;
  `Rollup.grand_total_count`, `Rollup.bare_sum_of_count_null`,
  `SelectGrain.where_total_over_no_rows`, `Rowsets.empty_total_pads_subset_rows`).
  `select tree_id, through` over an empty source with a stored `<*>` scalar
  returned `(NULL, watermark)`, with a datasource `where` none, and a
  constant (`select tree_id, 1`) none either. A selected value is
  information available whatever the rows hold, so it is kept: a constant,
  a `by *` total or a stored `<*>` property beside keyed rows is one row with
  NULL keys when the rows are empty (`select tree_id, count(tree_id) by *` is
  `(NULL, 0)`), and a select with no keys is one row, its aggregates over the
  rows the WHERE kept (`select count(tree_id) where city = 'Y'` is `(0,)`).
  The `HAVING count(*) > 0` guard stays for a keyed select's empty group and
  is `count(*) >= 0` for a select with no keys and a `by *` total, so a
  HAVING tests the total's one row (`having v0 > 5` beside a constant
  `v0 = 1` drops it, and stays a HAVING rather than folding into the
  scan's WHERE); a re-summed count is coalesced to 0. A filter restricts a
  select to the rows it keeps, so a select with a WHERE or a HAVING, or one
  reading a rowset whose body has either, pads nothing, and so does a
  select whose only values are a row's (`case when ... then max(x) by *
  end`). A rowset body with no keys and an aggregate is one row whatever it
  keeps, so a read of its columns is one row even where the plan drops its
  unread aggregate. A WHERE testing a one-row value can be applied after the
  aggregates (a `by *` gate, a summary's fused HAVING, an aggregate of a
  one-row column), so such a select's result is read off one row, and a
  CTE with no keys that filters its one row aggregates instead of collapsing.
  A build writes the select's rows alone, never the padded one: a table of
  keyed rows holds no row for a total beside none.
- **One-row values are planned apart from the rows** (0.3.607;
  `Population.padded`). The rows above were first kept by rewriting finished
  CTEs. The planner joins them instead (`v4_node_generators/one_row_select.py`):
  a select's totals, stored scalars and rows LEFT JOIN onto a constant row, and
  each side is searched under the WHERE, which so runs beneath every aggregate.
  The optimizer drops the constant where a side always has a row
  (`drop_constant_base`). A value over both sides, and the HAVING, are computed above the
  join. A total whose WHERE compares a one-row value with its rows, or whose
  argument is one, is aggregated from its population, stated: the planner
  hosts such a condition above the aggregate, where it would drop the total's
  row.
- **A value is on the row its grain names** (0.3.607; `Expr.isTotal`).
  `(count(x) by *) + x` kept a total's row when a select wrote it and not when
  the model named it. It reads a key, so it is that key's row's, however it is
  written: only a `<*>` column stands a row over none. A select that wants the
  row shows the total beside it.
- **A kept row with none of the select's keys** (0.3.607, issue 1382;
  `Population.keyless_kept_reads_the_city`). `where pop > 15 select tree, 1`
  over a kept city with no trees returned no row, and `count(1) by *` beside
  `tree` counted 0: the joins drop the city. Where a source binds the WHERE's
  key `~`, the select's constants are joined to the part of the WHERE that
  reads no key of its own (`unrecorded_rows.keyless_condition`), and its rows join
  onto that row. A key bound complete always has a child row, and plans as it
  did. Not covered: a WHERE that reads an aggregate, a window or a
  subselect.
- **No rank on a padded row** (0.3.607, issue 1382). A rank ordered by a total
  was 1 on the row padded over no rows and one ordered by a column NULL. A
  rank is a place among the rows and that row is none of them, so it is NULL,
  as `lag` and `sum` are; a window count there is 0.

## Limits

The model is a reference semantics, not a refinement proof of the planner.
Populations are lists, and conditions and aggregates are functions over them.
Joins appear only through padding and fan-out. Freshness assumes arrivals
land strictly past the watermark: a late row with a tied or NULL key is
invisible to the verdict and the refresh alike
(`Freshness.tie_is_invisible`, `Freshness.null_key_is_invisible`). That is a
property of `MAX`-based watermarks, not a bug the model can fix. `x / 0`
and `x % 0` are NULL on every dialect, so `/` is strict and total only by a
nonzero literal. The cell checker is proved
exact over integers; the Python twin applies the same cells to dense domains
without a successor step. Window frames other than the default
(`rows between ...`), ROLLUP subtotal rows and unions are modelled at the
level the laws need.
- **A total showed the rows it counts** (0.3.607, `Population.padded`). `select
  tree, count(city) by *` over trees that bind the city `~` had a
  `(NULL, n)` row for the cities with no trees: a total demanded its region as
  a count per group does (`region_domain_base._counted`), so FINAL padded it.
  A total beside rows now reads the region itself (`SpanScope.totalled`), off
  a slice of its own where it shares the rows' scan, and the rows hold only
  what the select shows. A FINAL contributor holding every city was also
  folded into rows holding some, which lost the city with no trees under a
  WHERE one join further. Open: a total over a rowset, whose body is planned
  once for both, still pads the rows.
