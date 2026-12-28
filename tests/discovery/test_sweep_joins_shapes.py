"""The reduced shapes of the joined rowsets family (0.3.564).

`formal/Trilogy/Rowsets.lean`: two rowsets under a query-scoped join read
their full join, a NULL key pairing a NULL. A WHERE on one side's columns
keeps no row that side pads (`where_filters_a_union_join`): filtered below an
aggregate and full-joined back to the other rowset, the rejected keys came
back padded (`filtered_side_padded_back`). `r.k = v` reads the joined row's
key, a row of `t` alone included (`key_reads_either_side`); the join was
narrowed to INNER on it. A `by *` total and the rows shown both read the
WHERE-kept rows (`total_and_rows_read_kept_rows`); hosted on the total's
input alone, every joined row was shown. A WHERE aggregate reads every row
(`where_aggregate_reads_every_row`); its input took the WHERE's row atom. A
`subset join`'s superset keys stay (`subset_join_keeps_superset_keys`); read
partial off the subset side's handle, a value of `r` was joined back INNER.

0.3.567: a column of `r` holding a `by *` total is a column of `r`'s rows,
NULL on a row of `t` alone (`total_column_padded`); claimed one row, it was
joined to `t` on nothing, a keyless join. The columns shown are one joined
row's (`shown_columns_are_one_rows`); read off an aggregate grouped by one of
them beside the other's rowset, they were paired on nothing, or on a column
that fixes neither group's (`shared_key_that_fixes_nothing`). A group with a
lookup to some holder keeps its columns; one hosting the WHERE alone does
not.

0.3.568: a window over the joined rows ranks one joined row's columns
(`window_reads_joined_rows`): folded into a window over `t.city` alone,
`t`'s rowset was joined to `r` on nothing. It ranks the rows the WHERE kept
(`window_ranks_kept_joined_rows`), so a WHERE on one side's column is its
input filter; left to FINAL it ranked rows the WHERE rejected, and the
column FINAL read off the window had no source. `r.k` under a `subset join`
reads the joined key as under a `union join` (`key_reads_either_side`):
read as `r`'s own column, `where r.k = v` dropped the row of `t` alone.
Two merges of the same rowsets joined each way round (`r LEFT JOIN t`, `t
RIGHT JOIN r`) are one relation, and folded into one CTE they joined each
side onto the other: a cycle no base could be read off. A WHERE hosted
before the GROUP BY filters the finest select aggregate's input: on the
coarser one rolled up from its groups it left the finer unfiltered, and
the rollup re-joined them to the rows on a value they share.

0.3.570: a scalar over a join key reads the joined key
(`scalar_reads_joined_key`). A WHERE on a side's column under a `union join`
is a WHERE on the joined rows (`null_test_reads_joined_rows`): pushed inside
the side's rowset, the other side's padded rows passed it, and a side's WHERE
gate keyed by its own key is that side's rows (`side_gate_keeps_its_side`).
FINAL reapplies it beside any rowset's unfiltered column, not only the
atom's own (`shown_rows_read_kept_rows`), never where every shown column
came off a filtered aggregate (re-read there, `r.k` is `r`'s own key), and
never re-joins a side a contributor already read (`completed_axis_read_once`).
A window over an aggregate's groups ranks the groups the WHERE kept
(`window_ranks_kept_groups`). A NULL test on a `subset join`'s superset
side holds at FINAL when every other side's column shown comes off the
filtered rows (`superset_side_null_test_holds`): FINAL pads none of that
side's rows back, and left unapplied it showed the rows the WHERE rejected.

0.3.571: a `union` key a WHERE proves non-NULL is either side's, so it
forces neither present beside a side showing columns of its own
(`union_key_forces_no_side`); narrowed INNER, `r`'s lone row was dropped. A
scalar over a presence probe reads it on the joined rows
(`probe_scalar_reads_joined_rows`). A WHERE gate over a rowset's rows does
not stand in for that rowset unless it holds its join keys
(`gate_keeps_its_relation`). Rows that read every row of a side through a
FULL join look that side up (`joined_rows_read_once`), and a lookup keyed on
a padded column joins after the padding (`padded_key_groups_read_once`). A
total under a WHERE that keeps a row its rowset pads reads the joined rows
(`total_reads_joined_rows`).

0.3.572: a kept output a contributor bridges hidden (`r.tag` beside its
`union` mate) is read by the merge wrapping FINAL's WHERE. A column of another
rowset leaves an aggregate's `by` only when the `by` fixes no row of that
rowset and the rest of it fixes the aggregate's own row
(`partner_column_splits_rows`): `min(r.v0) by t.city, r.city` merged the
groups `t.city` splits. A join plan names a boundary's rowsets off its
columns, not a grain a mate spells: `rank r.v0 over t.tree_id order by
max(r.v0) by t.tree_id` crossed every value of `r` with every tree. A padded
join key never
leaves a `by` or the select grain. A `union` key proof forces neither side
present (`union_key_proof_keeps_padded_side`), and a NULL test on a `subset`
key or a presence probe holds at FINAL (`subset_key_null_test_holds`).

0.3.574: a `union` key's own-side column fixes it on that side's rows only
(`own_column_fixes_key_on_own_rows`): grouped by `r.species`, a NULL group of
the rows `r` pads holds many keys, so `avg(t.w1) by r.species, t.tag` is no
grain match and its input is not one row per group. An aggregate grouped by a
column the join pads holds a NULL group of those padded rows, which the
stream holds: it is a lookup, not preserved, and it waits for the side that
pads (`padded_key_groups_read_once`). Past `by *` totals alone, a NULL test on
the superset side's column holds at FINAL (`superset_side_null_test_holds`).

0.3.575: a WHERE holding on NULL reads the row of `t` alone, where `r`'s
columns are NULL (`null_absorbing_where_reads_padded_rows`): pinned only to
the select keys its reads do not fix, it took `t.tree_id -> t.species` as
fixing `r.species`, which holds on `r`'s rows only, and was evaluated on `r`'s
rows. Rows filtered off a join that kept every row of `r` hold every key of
`r` they did not reject, however the covered rule narrowed that join
(`narrowed_join_reads_every_row`). A WHERE hosted at an aggregate filters that
aggregate's rows alone, so beside a `by *` total FINAL still reapplies it
(`barrier_filters_only_its_rows`). A query `subset` join pads its subset side
as `union` pads either (`subset_side_absorbs_on_padded_rows`): that side's key
speaks for its own rows only, so a NULL-absorbing read of it is pinned the
same way.

0.3.576: a presence probe reads its own side, never the axis
(`presence_probe_reads_own_side`). A WHERE holding on NULL over a padded
column the group does not fix keeps the padded rows, so an aggregate shown at
the row grain reads the joined rows (`padded_null_test_drops_partnered_keys`,
`padded_group_counts_zero`); a key test does so only for an aggregate a window
ranks by (`where_on_union_key_filters_ranked_rows`). A total makes no rowset
finer (`total_makes_no_rowset_finer`), an empty total of a `subset` side pads
its rows (`empty_total_pads_subset_rows`), and a WHERE host's columns are the
kept ones under a padded join unless FINAL reapplies it
(`host_holds_kept_columns`). Groups filtered below a window that a padded join
brings rowset rows around hold no WHERE for it
(`filtered_groups_rejoined_hold_no_where`).

0.3.583: groups of the joined rows whose NULL key group holds the rows a
rowset was padded on are the rows, and a rowset's own rows are looked up onto
them (`own_rows_hold_no_padding`): kept as the preserved side, every group
of the other rowset alone was lost. A HAVING over such groups keeps the rows
of the groups it kept, padded ones included (`having_keeps_padded_groups`):
preserved as the walk's first side, the group met `t`'s rows only through
`r`'s own and lost those of `t` alone. A window over the joined rows shows
their distinct tuples when it reads only rowset columns
(`window_rows_dedup_to_shown`): a rowset column read as the select's
aggregate through its body skipped the dedup.

0.3.584: an aggregate of one side grouped by the joined key reads the joined
rows (`where_on_padding_reads_joined_rows`): its groups hold the other
side's rows too, so a WHERE on its own side's columns that holds on NULL keeps
the padded groups (a COUNT reads 0 there) and rejects the groups whose own
rows it rejected. Filtered on its own rows first, the padded groups came
back for every key, or none at all once the merge narrowed INNER. A `union`
key test beside an atom holding on NULL forces no side present: narrowed
INNER, the row of `t` alone was lost. A group keyed across both rowsets
holds the shown rowset columns its grain fixes through a join key
(`grain_fixed_column_read_off_group`): read off their own rowset and paired
on the rest of the grain, every tag met every tree. A group keyed by a join
key reads both sides' rows, so a presence probe beside it tests the joined
rows: placed on the side's own aggregate, it emptied that side and the other
came back padded. A COUNT a grouping source only passes through (FINAL's
dedup) is its parent's, so a join there that pads it reads 0
(`dedup_keeps_padded_count`): only a count the source computes or re-sums is
its own.

0.3.585: a merge's bridge holds the key it pairs on as a column
(`Cover.peel_bridges_only_on_its_columns`). On the summary model a
dimension peel off `tree_summary` at `city, species` was elected to bridge a
value by `city` and one by `tree_form`, though it holds no `tree_form`: the
merge joined keyless and the plan raised (124972, 160896). Two parents of
a group can each stand in for the other (the row stream under a WHERE's set
and a grouping sibling the set reads, both holding `tree_form`): dropped
both, the group lost the column and its readers joined keyless or found no
connection (73345, 73510, 229886). The lineage descendant stays. A
rowset's columns keep the FDs among its select's outputs
(`Rowsets.rowset_keeps_select_fds`): the `by` dropped `t.species` through
`r.tree_id -> r.species = t.species`, which the planner's FDs did not hold,
so no group carried it and it was read off `t`'s rows paired on `t.w0`
alone, every tree beside every species (238518).

0.3.586: a presence probe reads its member's own side
(`probe_off_grain_key_drops_padded_row`). A WHERE aggregate grouped by a
join key took the probe on that key for a value of its grain and computed
it there, off the joined key the padded rows hold from the other side, so
`t.k is null` never held and the padded rows were dropped.

A window ranks the joined rows the WHERE kept: one beside a WHERE that reads
another rowset needs them hosted, and an aggregate over them groups by its
own grain alone (`padded_null_group_split_by_join_key`). Exempt, the window
ranked `t`'s rows and FINAL dropped the rows `t` pads; hosted, the WHERE
aggregate `by t.species` was grouped by the host's join key too, which
split the NULL species group the padded rows share.

0.3.587: a group of the joined rows holds a column its grain fixes only
through the joined FD closure (`padded_determinant_splits_null_group`):
`r.species -> r.tree_form` holds on `r`'s rows, but on the rows `r` pads
`r.tree_form` is `t`'s key beside a NULL species, so `sum(t.w0) by
r.species` read off the WHERE host was grouped by the key and its NULL group
split per key; one of the grain's own rowset's columns reads the same on
any split of the rows that rowset pads, all NULL there, and keeps main's plan
(`own_side_aggregate_ignores_split`). An aggregate of the joined rows whose
NULL group is padding is a lookup of the stream once the scoped join padded it
(`padded_group_pairs_onto_joined_rows`): typed as preserving, its join
reseeded the walk off itself and paired its NULL group onto `t`'s own rows,
which hold none. A stream deduplicated to its identity keeps a `by *` total
(`total_rides_any_dedup`); dropped, the total passed through it rendered
nowhere.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects
from trilogy.core.statements.author import SelectStatement
from trilogy.parser import parse_text

SPECIES = (
    "with r as select species, min(height) as v0;\n"
    "with t as select species, sum(height) as w1;\n"
)
CITY = (
    "with r as select city, count(tree_id) as v0;\n"
    "with t as select city, tag, max(height) as w0;\n"
)
TAG = (
    "with r as select tag, sum(height) as v0 where tag = 'x';\n"
    "with t as select tag, count(tree_id) as w0;\n"
)

FORM_B = (
    "rowset r <- select tree_form, max(height) as v0 where city = 'B';\n"
    "with t as select tree_form, city, count(tree_id) as w0;\n"
)
TAG_TOTALS = (
    "with r as select tag, max(height) as v0, sum(height) as v1;\n"
    "with t as select tag, count(tree_id) as w0 where tag = 'x';\n"
)

CASES = [
    # `sum(t.w0) by r.v0` rolls up the select's `sum(t.w0)`: both filtered
    (
        (
            "rowset r <- select species, max(height) as v0 where city = 'A';\n"
            "with t as select species, count(tree_id) as w0 where tag = 'x';\n"
            "select r.v0, t.w0, sum(t.w0) by r.v0 as p0, sum(t.w0) as p1 "
            "subset join r.species = t.species where r.species = 'Quercus';"
        ),
        [(5, 1, 1, 1)],
    ),
    # a window over `t.city` beside `r`'s key: one joined row's, not crossed
    (
        FORM_B + "select r.tree_form, t.city, rank t.city order by t.city asc "
        "as p0 union join r.tree_form = t.tree_form;",
        [("broadleaf", "A", 1), ("broadleaf", "B", 2), ("linden", "B", 2)]
        + [(None, "A", 1)],
    ),
    # ranks the two kept rows
    (
        FORM_B + "select r.tree_form, t.city, rank t.city order by r.tree_form "
        "asc as p0 union join r.tree_form = t.tree_form where t.city = 'A';",
        [("broadleaf", "A", 1), (None, "A", 2)],
    ),
    (
        FORM_B + "select r.tree_form, t.city, rank t.city order by r.tree_form "
        "asc as p0 union join r.tree_form = t.tree_form where r.v0 = 7;",
        [("broadleaf", "A", 1), ("broadleaf", "B", 1)],
    ),
    # `r.tag` passed through the window beside a WHERE total
    (
        TAG_TOTALS + "select r.tag, rank r.tag order by r.tag asc as p0 "
        "union join r.tag = t.tag where sum(t.w0) by * > 0;",
        [("x", 1), ("y", 2)],
    ),
    (
        TAG_TOTALS + "select r.tag, t.w0, rank r.tag order by r.tag asc as p0 "
        "union join r.tag = t.tag where sum(r.v1) by * > 0;",
        [("x", 4, 1), ("y", None, 2)],
    ),
    # two merges of `r` and `t`, one joined each way round, fold to one join
    (
        (
            "with r as select city, species, count(tree_id) as v0 where city = 'B';\n"
            "rowset t <- select city, count(tree_id) as w0;\n"
            "select r.species, t.w0, max(t.w0) as p0, count(r.species) as p1 "
            "union join r.city = t.city;"
        ),
        [("Acer", 2, 2, 1), ("Tilia", 2, 2, 1), (None, 4, 4, 0)],
    ),
    # linden is `t`'s alone: `r.tree_form` is the joined key there
    (
        (
            "with r as select tree_form, sum(height) as v0 where city = 'B' and "
            "species = 'Acer';\nwith t as select tree_form, sum(height) as w0;\n"
            "select r.v0, t.w0 subset join r.tree_form = t.tree_form "
            "where r.tree_form = 'linden';"
        ),
        [(None, 2)],
    ),
    # every species back, padded
    (
        SPECIES + "select t.species, r.v0, sum(t.w1) as p0 union join "
        "r.species = t.species where t.w1 < 2;",
        [],
    ),
    (
        SPECIES + "select t.species, r.v0, sum(t.w1) as p0 union join "
        "r.species = t.species where t.w1 < 3;",
        [("Tilia", 2, 2)],
    ),
    # city B's rows too
    (
        CITY + "select r.v0, t.tag, max(t.w0) by * as p0 union join "
        "t.city = r.city where r.city = 'A';",
        [(4, "x", 5), (4, "y", 5)],
    ),
    (
        CITY + "select r.v0, t.tag, sum(r.v0) by * as p0 union join "
        "t.city = r.city where r.city = 'A';",
        [(4, "x", 4), (4, "y", 4)],
    ),
    # dropped: the join was INNER on `r.tag`
    (
        TAG + "select r.tag, r.v0, t.w0 union join r.tag = t.tag where r.tag = 'y';",
        [("y", None, 2)],
    ),
    # a presence test of `r`'s own key (the intersection idiom)
    (
        TAG + "select r.tag, r.v0, t.w0 union join r.tag = t.tag where r.tag is null;",
        [("y", None, 2)],
    ),
    # the total read no row
    (
        (
            "with r as select tag, sum(height) as v0 where height > 2;\n"
            "with t as select tag, tree_form, count(tree_id) as w0 "
            "where species != 'Acer';\n"
            "select t.w0, r.v0 union join r.tag = t.tag "
            "where t.w0 is null and sum(t.w0) by * < 8;"
        ),
        [(None, 7)],
    ),
    # Quercus and Ulmus dropped
    (
        (
            "with r as select species, count(tree_id) as v0 where city = 'B';\n"
            "with t as select species, city, count(tree_id) as w0;\n"
            "select r.species, t.w0, r.v0, count(t.city) as p0 "
            "subset join r.species = t.species;"
        ),
        [
            ("Acer", 1, 1, 1),
            ("Acer", 2, 1, 1),
            ("Quercus", 1, None, 1),
            ("Tilia", 1, 1, 1),
            ("Ulmus", 1, None, 1),
        ],
    ),
    # NULL on the forms `r` lacks: raised a keyless join
    (
        (
            "with r as select tree_form, count(species) by * as v0 "
            "where tree_form = 'linden';\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select r.v0, t.tree_form union join r.tree_form = t.tree_form;"
        ),
        [(1, "linden"), (None, "broadleaf"), (None, None)],
    ),
    (
        (
            "with r as select tree_form, max(height) by * as v0 "
            "where tree_form = 'linden';\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select r.v0, t.tree_form, t.w0 union join r.tree_form = t.tree_form;"
        ),
        [(2, "linden", 2), (None, "broadleaf", 7), (None, None, None)],
    ),
    # `t.w0` read off the aggregate's groups: raised a keyless join
    (
        (
            "with r as select tag, count(tree_id) as v0;\n"
            "with t as select tag, count(tree_id) as w0;\n"
            "select t.w0, r.v0, min(r.v0) by t.w0 as p0 subset join r.tag = t.tag;"
        ),
        [(4, 4, 4), (2, 2, 2)],
    ),
    (
        (
            "with r as select tag, count(tree_id) as v0 where city = 'A';\n"
            "with t as select tag, count(tree_id) as w0;\n"
            "select t.w0, r.v0, max(r.v0) by t.w0 as p0 union join r.tag = t.tag;"
        ),
        [(4, 3, 3), (2, 1, 1)],
    ),
    # paired on `tag`, which fixes neither `v0` nor `w0`: six rows on main
    (
        (
            "with r as select city, tag, count(tree_id) as v0;\n"
            "with t as select city, max(height) as w0;\n"
            "select r.tag, r.v0, t.w0, min(r.v0) by t.w0, r.tag as p0 "
            "union join r.city = t.city;"
        ),
        [("x", 3, 5, 3), ("y", 1, 5, 1), ("x", 1, 7, 1), ("y", 1, 7, 1)],
    ),
    # each aggregate is a lookup off `t`, not off each other: a NULL-group row
    (
        (
            "with r as select tree_id, sum(height) as v0;\n"
            "with t as select tree_id, count(tree_id) as w0, max(height) as w1 "
            "where tag = 'x';\n"
            "select t.tree_id, t.w0, r.v0, max(r.v0) as p0, avg(t.w1) by t.w0 as p1 "
            "subset join t.tree_id = r.tree_id;"
        ),
        [
            ("a1", 1, 3, 3, 10 / 3),
            ("a2", None, None, None, None),
            ("a3", 1, 5, 5, 10 / 3),
            ("a4", 1, None, None, 10 / 3),
            ("b1", None, 7, 7, None),
            ("b2", 1, 2, 2, 10 / 3),
        ],
    ),
    # `r.tag` read off the WHERE aggregate's groups: a rejected tag came back
    (
        (
            "with r as select tag, max(height) as v0 where species != 'Acer';\n"
            "with t as select tag, tree_id, sum(height) as w0 where tag = 'x';\n"
            "select t.tree_id, r.tag, r.v0, min(r.v0) as p0 subset join "
            "t.tag = r.tag where sum(r.v0) by r.tag >= 10;"
        ),
        [],
    ),
    # `r`'s row repeats over `t`'s four rows of `x`: counted 4 on main
    (
        (
            "with r as select tag, tree_id, sum(height) as v0;\n"
            "with t as select tag, species, count(tree_id) as w0 where tag = 'x';\n"
            "select r.tree_id, t.w0, count(r.tree_id) as p0 union join r.tag = t.tag;"
        ),
        [
            ("a1", 1, 1),
            ("a2", None, 1),
            ("a3", 1, 1),
            ("a4", 1, 1),
            ("b1", None, 1),
            ("b2", 1, 1),
        ],
    ),
    # the same repeat under a sum: summed 4 times on main
    (
        (
            "with r as select tag, tree_id, sum(height) as v0;\n"
            "with t as select tag, species, count(tree_id) as w0 where tag = 'x';\n"
            "select r.tree_id, t.w0, sum(r.v0) as p0 union join r.tag = t.tag;"
        ),
        [
            ("a1", 1, 3),
            ("a2", None, None),
            ("a3", 1, 5),
            ("a4", 1, None),
            ("b1", None, 7),
            ("b2", 1, 2),
        ],
    ),
    # the deduped input keeps `r.city`, so FINAL proves its padding fails the
    # WHERE: without it the re-joined `r.v1` brought back every city (36913)
    (
        (
            "with r as select city, max(height) as v0, sum(height) as v1;\n"
            "with t as select city, species, max(height) as w0;\n"
            "select t.city, r.v1, t.w0, avg(r.v0) as p0 union join r.city = t.city "
            "where min(r.v1) by r.city <= 2;"
        ),
        [],
    ),
    # two tags of a city share `r.v0`: summed once per (city, v0), not per tag
    (
        (
            "with r as select city, tag, max(1) as v0;\n"
            "rowset t <- select city, sum(height) as w0;\n"
            "select t.city, r.v0, t.w0, sum(t.w0) as p1 union join r.city = t.city;"
        ),
        [("A", 1, 8, 8), ("B", 1, 9, 9)],
    ),
    # `r.v0` claims `tree_form` but `r` has a row per species: summed per row
    # (36154)
    (
        (
            "with r as select species, tree_form, "
            "avg(max(height)) over (partition by tree_form) as v0;\n"
            "with t as select species, tree_form, count(tree_id) as w0, "
            "max(height) as w1 where height > 2;\n"
            "select r.tree_form, r.v0, t.tree_form, sum(r.v0) as p0 "
            "subset join t.species = r.species;"
        ),
        [
            ("broadleaf", 6, "broadleaf", 12),
            (None, None, None, None),
            ("linden", 2, None, 2),
        ],
    ),
    # the averaged `r.v0` is one value per `r.city`, so repeats leave it alone
    # and no dedup is needed (1784)
    (
        (
            "rowset r <- select city, count(tree_id) * count_distinct(tag) by city as v0 "
            "order by v0 desc nulls first, city desc nulls last limit 3;\n"
            "with t as select city, tag, max(height) as w0 where city = 'A';\n"
            "select r.city, r.v0, t.w0, max(t.w0) as p0, avg(r.v0) as p1 "
            "subset join t.city = r.city;"
        ),
        [("A", 8, 5, 5, 8), ("A", 8, None, None, 8), ("B", 4, None, None, 4)],
    ),
    # `r.v1` read off `r` past the filtered aggregates: every species shown
    (
        (
            "with r as select species, count(tree_id) as v0, sum(height) as v1 "
            "where city = 'A';\n"
            "with t as select species, count(tree_id) as w0, max(height) as w1 "
            "where tag = 'x';\n"
            "select r.species, r.v1, t.w0, max(r.v0) as p0, sum(t.w1) by * as p1 "
            "union join r.species = t.species where r.species = 'Tilia';"
        ),
        [("Tilia", None, 1, None, 2)],
    ),
    # a WHERE holding on NULL, hosted at the aggregate alone: every row shown
    (
        (
            "with r as select tree_id, count(tree_id) as v0 where city = 'B';\n"
            "rowset t <- select tree_id, count(tree_id) as w0 where tag = 'x';\n"
            "select r.v0, t.w0, avg(t.w0) by t.w0 as p0 "
            "union join r.tree_id = t.tree_id where r.v0 is null;"
        ),
        [(None, 1, 1)],
    ),
    (
        (
            "rowset r <- select tree_form, max(height) as v0;\n"
            "with t as select tree_form, city, sum(height) as w0, "
            "count(tree_id) as w1 where city = 'B';\n"
            "select r.tree_form, r.v0, t.w1, min(t.w1) by r.tree_form as p0 "
            "union join r.tree_form = t.tree_form where r.v0 is null;"
        ),
        [(None, None, None, None)],
    ),
    # a presence test of a shown key: every joined row came back
    (
        (
            "with r as select tree_id, max(height) as v0, sum(height) as v1 "
            "where city = 'B';\n"
            "rowset t <- select tree_id, sum(height) as w0, max(height) as w1 "
            "where species != 'Acer';\n"
            "select t.tree_id, r.v1, t.w1, avg(t.w1) by t.tree_id as p0 "
            "union join r.tree_id = t.tree_id where t.tree_id is null;"
        ),
        [("b1", 7, None, None)],
    ),
    # reapplied at FINAL, a `subset` relation's re-join read padding as NULL
    (
        (
            "with r as select tree_form, sum(height) as v0 where tag = 'x';\n"
            "with t as select tree_form, count(tree_id) as w0 where city = 'A';\n"
            "select t.tree_form, r.tree_form, r.v0, t.w0, min(t.w0) as p0 "
            "subset join t.tree_form = r.tree_form where r.v0 is null;"
        ),
        [(None, None, None, 1, 1)],
    ),
    # ... as did a probe of a key the select does not show
    (
        (
            "with r as select tree_id, count(tree_id) as v0;\n"
            "with t as select tree_id, tree_form, sum(height) as w0 "
            "where city = 'A';\n"
            "select t.tree_form, r.v0, max(r.v0) as p0 "
            "union join r.tree_id = t.tree_id where t.tree_id is null "
            "order by p0 desc nulls last, r.v0 desc nulls first, "
            "t.tree_form asc nulls first limit 1;"
        ),
        [(None, 1, 1)],
    ),
    # a filter's virtual computed in a scan folded into its twin: a KeyError
    (
        (
            "with r as select tree_id, min(height) + max(height) by species as v0 "
            "where tree_id in (tree_id ? city = 'B') having v0 <= 10;\n"
            "with t as select tree_id, max(height) as w0 where city = 'B';\n"
            "select r.v0, t.w0, avg(r.v0) as p0, min(t.w0) as p1 "
            "union join r.tree_id = t.tree_id;"
        ),
        [(4, 2, 4, 2), (None, 7, None, 7)],
    ),
    # 0.3.570: `upper(r.species)` reads the joined key: NULL on `t`'s rows
    (
        (
            "with r as select species, sum(height) as v1 where city = 'B';\n"
            "with t as select species, max(height) as w0;\n"
            "select upper(r.species) as u, t.w0 union join r.species = t.species;"
        ),
        [("ACER", 7), ("QUERCUS", 5), ("TILIA", 2), ("ULMUS", None)],
    ),
    # both aggregates filtered: FINAL re-read `r.city` off `r`'s own rows
    (
        (
            "rowset r <- select city, sum(height) as v1 where city = 'A';\n"
            "rowset t <- select city, count(tree_id) as w0 where city = 'B';\n"
            "select r.v1, t.w0, avg(r.v1) by * as p0, max(r.v1) as p1 "
            "union join r.city = t.city where r.city = 'B';"
        ),
        [(None, 2, None, None)],
    ),
    # `t`'s gate is `t`'s rows: capped LEFT, `t` was dropped beside an empty `r`
    (
        (
            "with r as select city, tree_form, max(height) as v1 where city = 'C';\n"
            "with t as select tree_form, max(height) as w0 where city = 'A';\n"
            "select r.v1, r.tree_form, t.w0, count(r.city) as p0 union join "
            "r.tree_form = t.tree_form where sum(t.w0) by t.tree_form >= 5;"
        ),
        [(None, "broadleaf", 5, 0)],
    ),
    # a NULL-holding atom over the superset's key is reapplied at FINAL
    (
        (
            "with r as select tree_id, count(tree_id) as v0;\n"
            "with t as select tree_id, tag, max(height) as w0;\n"
            "select r.v0, t.tag, sum(r.v0) by * as p0 subset join t.tree_id = "
            "r.tree_id where r.tree_id is null or r.tree_id = 'a3';"
        ),
        [(1, "x", 1)],
    ),
    # `t.w0` is read off `t`'s unfiltered rows: `r.big` reapplied at FINAL
    (
        (
            "with r as select city, height > 2 as big, max(height) as v0 "
            "where city = 'A';\n"
            "with t as select city, sum(height) as w0;\n"
            "select t.city, r.v0, t.w0, min(t.w0) by t.city as p0, max(t.w0) as p1 "
            "union join r.city = t.city where r.big = true;"
        ),
        [("A", 5, 8, 8, 8)],
    ),
    # an OR across both sides, hosted on the aggregate alone
    (
        (
            "with r as select tree_form, sum(height) as v0, max(height) as v1 "
            "where species != 'Acer';\n"
            "rowset t <- select tree_form, max(height) as w0, count(tree_id) as w1;\n"
            "select r.v1, r.tree_form, t.w1, max(r.v0) as p0 union join "
            "r.tree_form = t.tree_form where r.tree_form = 'linden' or t.w0 > 10;"
        ),
        [(2, "linden", 1, 2)],
    ),
    # the aggregate read both sides: `r` re-joined to complete the axis came
    # back with the city the WHERE rejected
    (
        (
            "rowset r <- select city, count(tree_id) as v0 where city = 'B';\n"
            "with t as select city, tree_form, count(tree_id) as w0 "
            "where city = 'A';\n"
            "select t.w0, t.city, r.v0, avg(t.w0) as p0 union join r.city = t.city "
            "where not (t.city is null);"
        ),
        [(1, "A", None, 1), (3, "A", None, 3)],
    ),
    # `t.tag is null` filtered `t`'s rows below the join: `r`'s padded passed
    (
        (
            "with r as select species, tree_id, count(tree_id) as v0;\n"
            "with t as select species, tag, max(height) as w0;\n"
            "select r.tree_id, t.w0, max(r.v0) as p0 union join "
            "r.species = t.species where t.tag is null;"
        ),
        [],
    ),
    # `r`'s gate under a union join is `r`'s rows: Tilia, `t`'s padding, kept
    (
        (
            "with r as select species, sum(height) as v0;\n"
            "rowset t <- select species, sum(height) as w0 where city = 'A';\n"
            "select r.species, r.v0, t.w0, count(t.w0) as c union join "
            "r.species = t.species where max(r.v0) by r.species < 8;"
        ),
        [("Quercus", 5, 5, 1), ("Tilia", 2, None, 0)],
    ),
    # ranked the groups the WHERE rejects
    (
        (
            "rowset r <- select city, max(height) as v1 where city = 'A';\n"
            "with t as select city, species, sum(height) as w0;\n"
            "select r.v1, t.w0, rank t.w0 over r.v1 order by max(t.w0) by r.v1, "
            "t.w0 asc as p0 union join r.city = t.city where t.w0 = 5;"
        ),
        [(5, 5, 1)],
    ),
    (
        (
            "rowset r <- select city, max(height) as v1 where city = 'A';\n"
            "with t as select city, species, sum(height) as w0;\n"
            "select r.v1, t.w0, rank t.w0 over r.v1 order by max(t.w0) by r.v1, "
            "t.w0 asc as p0 union join r.city = t.city where t.w0 is null;"
        ),
        [(5, None, 1)],
    ),
    # FINAL showed the superset side's rows the WHERE rejected (54051)
    (
        (
            "with r as select tree_form, max(height) as v0 where city = 'Z';\n"
            "rowset t <- select tree_form, count(tree_id) as w0, sum(height) as w1;\n"
            "select t.tree_form, r.v0, t.w1, sum(t.w0) by r.v0 as p0 "
            "subset join r.tree_form = t.tree_form where t.w1 is null;"
        ),
        [(None, None, None, 1)],
    ),
    # 0.3.571: a non-NULL `union` key forced `t` present: `r`'s b1 dropped
    (
        (
            "with r as select tree_id, sum(height) as v0;\n"
            "rowset t <- select tree_id, count(tree_id) as w0 where species != 'Acer';\n"
            "select t.tree_id, r.v0, t.w0, sum(r.v0) as p0 union join "
            "r.tree_id = t.tree_id where t.tree_id = 'b1';"
        ),
        [("b1", 7, None, 7)],
    ),
    # the probe under `not` was computed on `r`'s rows, where it is never NULL
    (
        (
            "with r as select city, species, max(height) as v0 "
            "where species = 'Acer' having v0 < 6;\n"
            "with t as select city, tag, max(height) as w0 where tag = 'x';\n"
            "select r.v0, avg(t.w0) as p0 union join r.city = t.city "
            "where not (r.city is not null);"
        ),
        [(None, 2)],
    ),
    # the gate keyed by `t.city` stood in for `t`: crossed with `r` on 1=1
    (
        (
            "with r as select tree_form, max(height) as v0 where tag = 'x';\n"
            "with t as select tree_form, city, sum(height) as w0 where height > 2;\n"
            "select r.v0, t.city, count(t.city) as p0 subset join "
            "t.tree_form = r.tree_form where min(t.w0) by t.city > 6;"
        ),
        [(5, "A", 1), (5, "B", 1)],
    ),
    # `t` FULL-joined back to the gated count: its rows came back padded
    (
        (
            "with r as select species, tag, max(height) as v2 "
            "where species = 'Tilia';\n"
            "with t as select species, sum(height) as w0 where city = 'A';\n"
            "select r.species, t.w0, count(r.species) as p1 union join "
            "r.species = t.species where min(r.v2) by r.tag <= 6;"
        ),
        [("Tilia", None, 1)],
    ),
    # the group by `t.w0` was joined to `t` before `r`'s lone rows padded it
    (
        (
            "rowset r <- select tree_form, count(tree_id) as v0, max(height) as v1;\n"
            "with t as select tree_form, sum(height) as w0 where height > 2;\n"
            "select r.v0, t.w0, min(r.v0) by t.w0 as p0 union join "
            "r.tree_form = t.tree_form where min(r.v1) by t.tree_form < 5;"
        ),
        [(1, None, 1)],
    ),
    # a total read `t`'s rows alone under a WHERE a row of `r` alone passes
    (
        (
            "with r as select tree_form, max(height) as v0;\n"
            "with t as select tree_form, max(height) as w0 where city = 'A';\n"
            "select r.v0, t.w0, sum(t.w0) by * as p0 union join "
            "r.tree_form = t.tree_form where t.tree_form = 'linden';"
        ),
        [(2, None, None)],
    ),
    (
        (
            "with r as select tree_id, sum(height) as v0 where city = 'A';\n"
            "with t as select tree_id, species, sum(height) as w0 where tag = 'x';\n"
            "select r.v0, t.species, sum(t.w0) by * as p0 union join "
            "r.tree_id = t.tree_id where t.species is null;"
        ),
        [(None, None, None)],
    ),
    (
        (
            "rowset r <- select species, sum(height) by tree_form as v0;\n"
            "rowset t <- select species, sum(height) as w0 where city = 'B';\n"
            "select r.v0, t.w0, min(t.w0) by * as p0 union join "
            "r.species = t.species where t.species is null;"
        ),
        [(15, None, None), (None, None, None)],
    ),
    # a side the joined rows read through, FULL-joined off another side
    (
        (
            "with r as select tag, count(tree_id) as v0;\n"
            "rowset t <- select tag, sum(height) as w0;\n"
            "select t.tag, t.w0, r.v0, avg(r.v0) as p0 union join "
            "r.tag = t.tag where t.w0 is null;"
        ),
        [],
    ),
    (
        (
            "rowset r <- select tree_id, max(height) as v0, sum(height) as v1;\n"
            "rowset t <- select tree_id, count(tree_id) as w0;\n"
            "select t.w0, r.tree_id, r.v1, avg(r.v1) as p0 union join "
            "r.tree_id = t.tree_id where t.w0 is null;"
        ),
        [],
    ),
    # a count over no rows of `t` is 0 on a row of `r` alone, any other NULL
    (
        (
            "with r as select tree_id, count(tree_id) as v1 where tag = 'x';\n"
            "with t as select tree_id, max(height) as w0 where city = 'A';\n"
            "select r.v1, t.w0, count(t.w0) by * as p1, sum(t.w0) by * as p2 "
            "union join r.tree_id = t.tree_id where t.tree_id = 'b2';"
        ),
        [(1, None, 0, None)],
    ),
    (
        (
            "with r as select tree_id, count(tree_id) as v1 where tag = 'x';\n"
            "with t as select tree_id, max(height) as w0 where city = 'Z';\n"
            "select r.tree_id, count(t.w0) by * as p1, sum(t.w0) by * as p2 "
            "union join r.tree_id = t.tree_id;"
        ),
        [("a1", 0, None), ("a3", 0, None), ("a4", 0, None), ("b2", 0, None)],
    ),
    # `p0`'s NULL `t.w1` group is the rows of `r` alone: it pairs once `r` joined
    (
        (
            "with r as select tree_id, sum(height) as v0;\n"
            "with t as select tree_id, max(height) as w0, count(tree_id) as w1 "
            "where height > 2;\n"
            "select r.tree_id, t.w1, r.v0, sum(r.v0) by t.w1 as p0 union join "
            "r.tree_id = t.tree_id where min(t.w1) by t.tree_id != 5 "
            "or sum(t.w0) by * > 8;"
        ),
        [
            ("a1", 1, 3, 15),
            ("a2", None, None, 2),
            ("a3", 1, 5, 15),
            ("a4", None, None, 2),
            ("b1", 1, 7, 15),
            ("b2", None, 2, 2),
        ],
    ),
    (
        (
            "with r as select city, tag, count(tree_id) as v0;\n"
            "with t as select tag, species;\n"
            "select r.tag, r.v0, count(t.species) as p0 union join r.tag = t.tag where count(t.species) by * >= 4;"
        ),
        [("x", 1, 4), ("x", 3, 4), ("y", 1, 1)],
    ),
    (
        (
            "with r as select species, sum(height) as v0;\n"
            "with t as select species, tree_id, count(tree_id) as w0;\n"
            "select t.tree_id, r.v0, rank r.v0 over t.tree_id order by max(r.v0) by t.tree_id desc as p1 equal join r.species = t.species;"
        ),
        [
            ("a1", 10, 1),
            ("a2", 10, 1),
            ("a3", 5, 1),
            ("a4", None, 1),
            ("b1", 10, 1),
            ("b2", 2, 1),
        ],
    ),
    (
        (
            "with r as select tree_form, city, count(tree_id) as v0;\n"
            "with t as select tree_form, city, max(height) as w0;\n"
            "select t.city, r.city, min(r.v0) as p0 union join r.tree_form = t.tree_form;"
        ),
        [("A", "A", 1), ("A", "B", 1), ("B", "A", 3), ("B", "B", 1)],
    ),
    (
        (
            "rowset r <- select species, sum(height) as v0 where species != 'Acer';\n"
            "with t as select species, sum(height) as w0 where height > 2;\n"
            "select t.w0, r.v0, sum(t.w0) by * as p0 union join r.species = t.species where r.v0 is null and r.species = 'Acer';"
        ),
        [(10, None, 10)],
    ),
    (
        (
            "with r as select city, count(tree_id) as v0 where tag = 'x';\n"
            "with t as select city, tree_form, sum(height) as w0;\n"
            "select r.v0, t.w0, sum(t.w0) by * as p0 subset join t.city = r.city where not (t.city = 'A');"
        ),
        [(1, 2, 9), (1, 7, 9)],
    ),
    (
        (
            "with r as select species, tree_form where species = 'Tilia';\n"
            "with t as select tree_form, max(height) as w1 where height > 2;\n"
            "select r.tree_form, r.species, t.w1, count(r.species) as p0 subset join r.tree_form = t.tree_form;"
        ),
        [("broadleaf", None, 7, 0)],
    ),
    # 8572, reduced: the subset side's NULL test reads its padding too
    (
        (
            "with r as select species, sum(height) as v0 where tag = 'x';\n"
            "with t as select species, sum(height) as w0, count(tree_id) as w1;\n"
            "select t.w0, avg(r.v0) by * as p0 subset join r.species = t.species "
            "where r.v0 is null;"
        ),
        [(None, None)],
    ),
    # 60648, reduced: `r.tree_id` shown off `r`, no barrier holding the key
    (
        (
            "rowset r <- select tree_id, tree_form, sum(height) as v0;\n"
            "with t as select tree_id, count(tree_id) as w0 where tag = 'x';\n"
            "select r.tree_id, t.w0, max(t.w0) by t.w0 as p0 subset join "
            "t.tree_id = r.tree_id where r.v0 is null;"
        ),
        [("a2", None, None), ("a4", 1, 1)],
    ),
    # 84804, reduced: `p1`'s groups wait for `r.species` before meeting `t`
    (
        (
            "with r as select species, tree_form, sum(case when tag = 'x' then height "
            "else 0 end) / count(tree_id) as v0 having v0 < 5;\n"
            "with t as select tree_form, city, sum(height) as w0;\n"
            "select r.species, r.v0, t.city, max(r.v0) by r.v0 as p0, max(t.w0) by "
            "r.species, t.city as p1 subset join r.tree_form = t.tree_form;"
        ),
        [
            ("Acer", 1, "A", 1, 8),
            ("Acer", 1, "B", 1, 7),
            ("Tilia", 2, "B", 2, 2),
            (None, None, "A", None, None),
        ],
    ),
    # 1891, reduced: a key WHERE filters the rows the window ranks
    (
        (
            "with r as select tree_id, sum(height) as v0;\n"
            "with t as select tree_id, tag, max(height) as w0;\n"
            "select t.tag, t.tree_id, rank t.tree_id over t.tag order by max(r.v0) by "
            "t.tree_id desc as p0 subset join r.tree_id = t.tree_id "
            "where t.tree_id = 'b2';"
        ),
        [("x", "b2", 1)],
    ),
    # 93431: groups by `t.w0` beside `r.v0`: a rejected Tilia row rejoins
    (
        (
            "with r as select tree_id, tag, sum(height) as v0, count(tree_id) as v1;\n"
            "rowset t <- select tree_id, species, count(tree_id) as w0, sum(height) as w1;\n"
            "select t.w0, r.v0, min(r.v1) by t.w0 as p0 equal join r.tree_id = t.tree_id "
            "where not (t.species = 'Tilia');"
        ),
        [(1, 3, 1), (1, None, 1), (1, 5, 1), (1, 7, 1)],
    ),
    # 85933: `min(r.v1)` over `r` alone beside `t`'s kept rows pads `r`
    (
        (
            "rowset r <- select species, tree_form, 1 / count(tree_id) as v0, rank "
            "tree_form over species order by count(tree_id) by species, tree_form desc "
            "nulls last as v1, max(height) / (count_distinct(tag) - 1) as v2 where "
            "species in (species ? species in ('Acer', 'Ulmus')) and not (species in "
            "(species ? height is not null));\n"
            "rowset t <- select tree_form, count(tree_id) as w0;\n"
            "select t.tree_form, r.v1, t.w0, min(r.v0) by t.tree_form as p0, min(r.v1) "
            "as p1 subset join r.tree_form = t.tree_form where r.v2 is null;"
        ),
        [
            (None, 1, 1, 1.0, 1),
            ("broadleaf", None, 4, None, None),
            ("linden", None, 1, None, None),
        ],
    ),
    # 87373: `r.species` is NULL on every row `r` pads, whatever the key
    (
        (
            "with r as select species, tree_form where tree_form = 'linden';\n"
            "with t as select tree_form, tag, max(height) as w1;\n"
            "select r.species, t.tag, avg(t.w1) as p0 union join "
            "r.tree_form = t.tree_form;"
        ),
        [("Tilia", "x", 2), (None, "x", 5), (None, "y", 7)],
    ),
    # 88127: the NULL group reads three rows of `t`, not one
    (
        (
            "with r as select species, tree_form where tree_form = 'linden';\n"
            "with t as select tree_form, tag, max(height) as w0;\n"
            "select r.species, t.w0, avg(t.w0) by r.species as p0 union join "
            "r.tree_form = t.tree_form;"
        ),
        [("Tilia", 2, 2), (None, 5, 6), (None, 7, 6), (None, None, 6)],
    ),
    # 70073: `r` is empty, so the NULL group of `r.big` is city A's padded row
    (
        (
            "with r as select city, height > 2 as big, max(height) as v0 where "
            "max(height) by city is null;\n"
            "with t as select city, count(tree_id) as w0, max(height) as w1 where "
            "city = 'A';\n"
            "select r.big, t.w0, avg(t.w1) by r.big as p0, min(t.w1) by t.w0 as p1 "
            "subset join r.city = t.city;"
        ),
        [(None, 4, 5, 5)],
    ),
    # 74623: a1 is `t`'s alone, in the NULL group of `r.v0` beside a4
    (
        (
            "with r as select tree_id, height as v0, count(tree_id) as v1 where "
            "species != 'Acer';\n"
            "with t as select tree_id, max(height) as w0 where tag = 'x';\n"
            "select r.v0, t.tree_id, avg(t.w0) by r.v0 as p0, max(r.v1) by t.tree_id "
            "as p1 subset join r.tree_id = t.tree_id;"
        ),
        [(2, "b2", 2, 1), (5, "a3", 5, 1), (None, "a1", 3, None), (None, "a4", 3, 1)],
    ),
    # 20230: FINAL shows `t`'s rows the WHERE rejected beside the total
    (
        (
            "with r as select tree_form, count(tree_id) as v0;\n"
            "with t as select tree_form, sum(height) as w0;\n"
            "select r.v0, t.w0, avg(r.v0) by * as p0 subset join "
            "r.tree_form = t.tree_form where t.w0 is null;"
        ),
        [(1, None, 1)],
    ),
    # 26949: `r.tree_form` fixes `r.v0` only on `r`'s own rows
    (
        (
            "with r as select tree_form, max(height) as v0;\n"
            "with t as select tree_form, tree_id where height > 2;\n"
            "select r.v0, t.tree_id, sum(r.v0) by t.tree_id as p0 union join "
            "r.tree_form = t.tree_form;"
        ),
        [(2, None, 2), (7, "a1", 7), (7, "a3", 7), (7, "b1", 7), (None, None, 2)],
    ),
    # a guest-padded `t` waits for `r`, which lacks its key, before it seeds
    (
        (
            "rowset r <- select tag, city where species = 'Ulmus';\n"
            "rowset t <- select tag, max(height) as w0 where city = 'B';\n"
            "select r.city, t.w0, min(t.w0) by r.city as p0 subset join "
            "r.tag = t.tag where max(t.w0) by r.tag >= 1;"
        ),
        [("A", 2, 2), (None, 7, 7)],
    ),
    # 14499, varied: the NULL group of `t.species` is every row `t` lacks,
    # broadleaf and the NULL form alike, so it is one group, not one per key
    (
        (
            "with r as select tree_form, sum(height) as v0;\n"
            "rowset t <- select tree_form, species where species = 'Tilia';\n"
            "select t.species, r.v0, min(r.v0) by t.species as p0 union join "
            "r.tree_form = t.tree_form;"
        ),
        [("Tilia", 2, 2), (None, 15, 15), (None, None, 15)],
    ),
    # 5000: `r.tree_form` is `r.species`'s, which `t.tree_id` fixes on `r`'s
    # rows only, so the NULL-absorbing WHERE is pinned to `t.tree_id` too
    (
        (
            "with r as select city, species, tree_form, min(height + 1) as v1 "
            "where city = 'A';\n"
            "rowset t <- select species, tree_id, sum(height) as w0;\n"
            "select r.city, t.w0 union join r.species = t.species where "
            "not (sum(r.v1) by r.tree_form = 5);"
        ),
        [("A", 3), ("A", 5), ("A", 7), ("A", None), (None, 2)],
    ),
    (
        (
            "with r as select city, species, tree_form, min(height + 1) as v1 "
            "where city = 'A';\n"
            "rowset t <- select species, tree_id, sum(height) as w0;\n"
            "select r.city, t.w0 union join r.species = t.species where "
            "not (sum(t.w0) by r.tree_form = 5);"
        ),
        [("A", 3), ("A", 5), ("A", 7), ("A", None), (None, 2)],
    ),
    # 120503: the filtered aggregate read every row of `r` through the LEFT
    # join the covered rule narrowed FULL to, so `r` is its lookup
    (
        (
            "rowset r <- select tree_id, max(height) as v0;\n"
            "rowset t <- select tree_id, max(height) as w1 where height > 2;\n"
            "select r.tree_id, r.v0, avg(r.v0) as p0 union join r.tree_id = "
            "t.tree_id where t.tree_id is null;"
        ),
        [("a2", None, None), ("a4", None, None), ("b2", 2, 2)],
    ),
    # 122736: the WHERE hosted at the `by r.tag` barrier filters it, so FINAL
    # still reapplies it beside the `by *` total
    (
        (
            "with r as select city, tag, min(coalesce(height, 0)) as v0 where "
            "species != 'Tilia' having v0 = 2;\n"
            "with t as select city, count(tree_id) as w0;\n"
            "select r.tag, t.w0, avg(t.w0) by * as p0, avg(t.w0) by r.tag as p1 "
            "subset join r.city = t.city where r.city = 'B';"
        ),
        [(None, 2, 2, 2)],
    ),
    # the subset side's key holds on its own rows only: CASE's ELSE fires on
    # the row `r` pads, as under `union`
    (
        (
            "with r as select city, species, tree_form, min(height + 1) as v1 "
            "where city = 'A';\n"
            "rowset t <- select species, tree_id, sum(height) as w0;\n"
            "select t.tree_id, case when r.city is null then 'pad' else r.city end "
            "as c subset join r.species = t.species;"
        ),
        [
            ("a1", "A"),
            ("a2", "A"),
            ("a3", "A"),
            ("a4", "A"),
            ("b1", "A"),
            ("b2", "pad"),
        ],
    ),
    (
        (
            "with r as select city, species, tree_form, min(height + 1) as v1 "
            "where city = 'A';\n"
            "rowset t <- select species, tree_id, sum(height) as w0;\n"
            "select t.tree_id, t.w0 subset join r.species = t.species where "
            "coalesce(sum(r.v1) by r.tree_form, 0) = 0;"
        ),
        [("a4", None), ("b2", 2)],
    ),
    # 139876: `t`'s NULL tree_form group passes the WHERE; the linden row `t`
    # pads must not read it through
    (
        (
            "rowset r <- select tree_form, sum(height) as v0 where city = 'B';\n"
            "rowset t <- select tree_form, count(tree_id) as w0 where city = 'A';\n"
            "select r.tree_form, t.tree_form, r.v0, t.w0, sum(r.v0) as p0, max(t.w0) "
            "by t.tree_form as p1 union join r.tree_form = t.tree_form where "
            "sum(t.w0) by t.tree_form > 0;"
        ),
        [("broadleaf", "broadleaf", 7, 3, 7, 3), (None, None, None, 1, None, 1)],
    ),
    # 24171: FINAL shows only columns the two barriers group by or look up
    (
        (
            "with r as select city, species ? tree_form = 'broadleaf' as v0, "
            "count_distinct(tag) as v2;\n"
            "with t as select city, tree_id, count(tree_id) as w1 where height > 2;\n"
            "select t.tree_id, t.w1, r.v0, count(t.tree_id) as p0, avg(t.w1) by t.w1 "
            "as p1 subset join t.city = r.city where r.v2 < 2;"
        ),
        [
            ("a1", 1, "Quercus", 1, 1),
            ("a1", 1, None, 1, 1),
            ("a3", 1, "Quercus", 1, 1),
            ("a3", 1, None, 1, 1),
            ("b1", 1, "Acer", 1, 1),
            ("b1", 1, None, 1, 1),
        ],
    ),
]

# 117030: under `union` FINAL joins `r`'s own rows back beside a barrier
# grouped by `t.city`, so the WHERE on `t.w0` is reapplied there
CASES.append(
    (
        (
            "rowset r <- select city, tag, rank() over (order by max(height) by city, "
            "tag desc nulls first) as v0, count_distinct(tag) as v1 where species in "
            "(species ? height is not null) having v0 = 3;\n"
            "with t as select city, species, max(height) as w0, count(tree_id) as w1 "
            "where city = 'B';\n"
            "select t.species, r.city, r.v0, avg(t.w0) as p0 union join r.city = "
            "t.city where t.w0 != 8;"
        ),
        [("Acer", "B", None, 7), ("Tilia", "B", None, 2)],
    )
)

# 84357: the WHERE gates `sum(t.w0)`'s own input beside `r`, not only FINAL's
# rows; 95660: `t`'s rows the WHERE sheds with their `r` row stay shed
CASES += [
    (
        (
            "with r as select tree_form, count(tree_id) as v0 where city = 'A';\n"
            "with t as select tree_form, tree_id, max(height) as w0 where city = 'A';\n"
            "select t.tree_form, r.v0, t.w0, sum(t.w0) by t.tree_form as p0 subset "
            "join t.tree_form = r.tree_form where not (min(t.w0) by t.tree_id != 3);"
        ),
        [("broadleaf", 3, 3, 3), ("broadleaf", 3, None, 3), (None, 1, None, None)],
    ),
    (
        (
            "with r as select tree_form, tag, max(height) as v0, count(tree_id) as v1;\n"
            "with t as select tree_form, species, max(height) as w0 where height > 2;\n"
            "select r.v0, t.species, sum(r.v1) by r.v0 as p0, max(t.w0) by r.v0 as p1 "
            "subset join t.tree_form = r.tree_form where not (min(r.v1) by "
            "t.tree_form != 8);"
        ),
        [],
    ),
]

# 128899: another WHERE atom's aggregate computes a value, gating no rows the
# outer aggregate reads, so the atom still gates that aggregate's input
CASES.append(
    (
        (
            "with r as select species, tree_id, sum(height) as v0, max(height) as v1;\n"
            "with t as select species, max(height) as w0 where city = 'B';\n"
            "select r.v0, t.w0, sum(r.v1) as p0 subset join t.species = r.species "
            "where sum(t.w0) by * <= 8 and sum(r.v0) by r.species >= 5;"
        ),
        [],
    )
)

# 92125: a window beside the barrier ranks the sides' unfiltered rows, so the
# `union` presence probe is reapplied at FINAL
CASES.append(
    (
        (
            "rowset r <- select tree_id, count_distinct(tag) * min(height) as v0, "
            "count_distinct(tag) as v1 where tree_form in (tree_form ? tree_form is "
            "null and avg(height) by tree_form < 8) and species in (species ? height "
            "is not null and city = 'A');\n"
            "with t as select tree_id, count(tree_id) as w0;\n"
            "select t.tree_id, r.v1, t.w0, min(t.w0) as p0, rank t.w0 over t.tree_id "
            "order by max(t.w0) by t.tree_id, r.v1, t.w0 asc nulls last as p1 union "
            "join r.tree_id = t.tree_id where r.tree_id is not null and t.tree_id is "
            "not null;"
        ),
        [],
    )
)

# 98818: `r.city` is held only beside `r`'s own rows, so the WHERE is not
# pinned to it, and the rows `r` pads keep their NULL-absorbed WHERE
PADDED_WHERE_ROWSET = (
    "rowset r <- select city, species, tree_form, max(height) by city, species "
    "as v0, min(height ? city in (city ? sum(height) by species = 6)) as v1 "
    "where height > 2;\n"
    "with t as select species, max(height) as w0, sum(height) as w1;\n"
    "select r.species, r.city, t.w1 {join} join r.species = t.species where "
    "not (sum(r.v0) by r.tree_form = 8);"
)
CASES += [
    (
        PADDED_WHERE_ROWSET.format(join=join),
        [
            ("Acer", "A", 10),
            ("Acer", "B", 10),
            ("Quercus", "A", 5),
            ("Tilia", None, 2),
            ("Ulmus", None, None),
        ],
    )
    for join in ("union", "subset")
]

# 11029: the window's groups by `t.tree_id` hold every row `t.w0 is null` kept,
# so FINAL does not join `t` back to test it again
WINDOW_OVER_FILTERED = (
    "with r as select tag, sum(height) as v0;\n"
    "with t as select tag, tree_id, count(tree_id) as w0;\n"
    "select r.tag, r.v0, t.tree_id, rank t.tree_id over r.tag order by max(t.w0) by "
    "r.tag, r.v0, t.tree_id asc nulls last as p0 equal join r.tag = t.tag where "
    "t.w0 is null;"
)

PADDED_NULL_TEST = (
    "with r as select species, sum(height) as v0;\n"
    "with t as select species, tag, max(height) as w0 where city = 'A';\n"
    "select r.species, {agg} as p0 union join r.species = t.species where {where};"
)
CASES += [
    # 122158: the probe of `t.tree_form` reads `t`'s side alone
    (
        (
            "with r as select species, tree_form, max(height) as v1;\n"
            "with t as select tree_form, species, count(tree_id) as w1;\n"
            "select r.v1, t.w1 union join r.tree_form = t.tree_form where t.tree_form "
            "is null;"
        ),
        [(None, 1)],
    ),
    # 131414: `t` bridges the window's `t.tree_form` to the total `by t.w0`
    (
        (
            "with r as select tree_form, tree_id;\n"
            "with t as select tree_form, count(tree_id) as w0;\n"
            "select r.tree_id, rank r.tree_id over r.tree_form order by r.tree_id as "
            "p0, sum(t.w0) by t.w0 as p1 union join r.tree_form = t.tree_form;"
        ),
        [
            ("a1", 1, 4),
            ("a2", 2, 4),
            ("a3", 3, 4),
            ("b1", 4, 4),
            ("a4", 1, 2),
            ("b2", 1, 2),
        ],
    ),
    # `t.tag is null` keeps only the row `t` pads
    (
        PADDED_NULL_TEST.format(agg="avg(t.w0)", where="t.tag is null"),
        [("Tilia", None)],
    ),
    (
        PADDED_NULL_TEST.format(agg="count(t.w0)", where="t.tag is null"),
        [("Tilia", 0)],
    ),
    (
        PADDED_NULL_TEST.format(agg="max(t.w0)", where="coalesce(t.tag, 'q') = 'q'"),
        [("Tilia", None)],
    ),
    # 135371: the NULL `t.tag` group is `r`'s padded rows
    (
        PADDED_NULL_TEST.format(agg="avg(t.w0)", where="sum(r.v0) by t.tag <= 8"),
        [("Tilia", None)],
    ),
    # 61748: the total `by r.city` fixes no row of `r` at `r.species`
    (
        (
            "rowset r <- select city, species, max(height) as v0;\n"
            "rowset t <- select city, max(height) as w0;\n"
            "select r.city, r.species, t.w0, min(t.w0) by r.city as p0 subset join "
            "t.city = r.city where r.v0 is null;"
        ),
        [("A", "Ulmus", 5, 5)],
    ),
    # 81985: shown columns off the aggregates hosting the WHERE, not the rowsets
    (
        (
            "with r as select city, count(tree_id) as v0;\n"
            "with t as select city, tree_form, sum(height) as w0, max(height) as w1 "
            "where tag = 'x';\n"
            "select r.city, r.v0, t.w1, sum(t.w1) by r.v0 as p0, max(t.w0) as p1 union "
            "join r.city = t.city where t.w0 > 5 or r.city is null;"
        ),
        [("A", 4, 5, 5, 8)],
    ),
    # 2553: a join-key atom under `union` filters the rows a window ranks
    (
        (
            "with r as select city, species, count(tree_id) as v0;\n"
            "with t as select species, sum(height) as w0;\n"
            "select r.city, r.species, t.w0, rank t.w0 over r.city order by max(t.w0) "
            "by r.city, r.species, t.w0 desc as p0 union join r.species = t.species "
            "where t.species = 'Tilia';"
        ),
        [("B", "Tilia", 2, 1)],
    ),
    # 89209: a `by *` total makes no rowset finer than the WHERE's host
    (
        (
            "with r as select tree_id, tag, max(height) as v0;\n"
            "with t as select tree_id, count(tree_id) as w0, max(height) as w1 "
            "where tag = 'x';\n"
            "select r.tree_id, r.tag, t.w0, sum(r.v0) as p0, max(t.w1) by * as p1 "
            "union join r.tree_id = t.tree_id where min(t.w1) by r.tag < 0;"
        ),
        [(None, None, None, None, None)],
    ),
    # 138254: a total of a `subset` side over no rows is NULL beside the others
    (
        (
            "with r as select tree_form, count(tree_id) as v1;\n"
            "with t as select tree_form, species, sum(height) as w1 where height > 2;\n"
            "select r.v1, t.w1, avg(t.w1) by * as p0 subset join t.tree_form = "
            "r.tree_form where t.tree_form = 'linden';"
        ),
        [(1, None, None)],
    ),
    # a count over a padded tag reads 0 where the WHERE holds on its NULL
    (
        (
            "with r as select tag, sum(height) as v0;\n"
            "with t as select tag, tree_id, sum(height) as w0, max(height) as w1 "
            "where species != 'Acer';\n"
            "select r.tag, r.v0, max(t.w0) as p0, count(t.tree_id) as p1 union join "
            "r.tag = t.tag where t.w1 is null;"
        ),
        [("x", 10, None, 1), ("y", 7, None, 0)],
    ),
    # 89516: a window over the filtered groups reads both boundaries past them
    (
        (
            "rowset r <- select city, sum(height) as v0;\n"
            "with t as select city, count(tree_id) as w0 where city = 'A';\n"
            "select r.city, t.city, r.v0, t.w0, rank t.w0 over r.city order by "
            "max(t.w0) by r.city, t.city, r.v0, t.w0 desc as p0 union join r.city = "
            "t.city where t.city = 'B';"
        ),
        [("B", "B", 9, None, 1)],
    ),
    # 158095: FINAL reapplies the host's WHERE, so the boundary's rows serve
    (
        (
            "with r as select tree_form, sum(height) as v0, count(tree_id) as v1;\n"
            "with t as select tree_form, city, sum(height) as w0;\n"
            "select t.tree_form, t.city, r.v1, count(t.city) as p0 subset join "
            "t.tree_form = r.tree_form where not (t.w0 > 1);"
        ),
        [(None, "A", 1, 1)],
    ),
    # 163707: an `equal` join pads nothing: the host's columns pair INNER
    (
        (
            "with r as select tree_form, species, max(height) as v0;\n"
            "with t as select tree_form, city, sum(height) as w0, count(tree_id) as "
            "w1;\n"
            "select t.w0, t.city, r.species, max(t.w0) as p0 equal join r.tree_form "
            "= t.tree_form where t.w1 is not null;"
        ),
        [
            (2, "B", "Tilia", 2),
            (7, "B", "Acer", 7),
            (7, "B", "Quercus", 7),
            (8, "A", "Acer", 8),
            (8, "A", "Quercus", 8),
            (None, "A", "Ulmus", None),
        ],
    ),
    # 150849: a keyed test off the joined key drops the padded rows
    (
        (
            "with r as select tree_id, count(tree_id) as v0;\n"
            "rowset t <- select tree_id, tag, sum(height) as w0 where city = 'B';\n"
            "select r.tree_id, t.tag, max(t.w0) as p0 union join r.tree_id = "
            "t.tree_id where max(t.w0) by t.tag >= 8;"
        ),
        [],
    ),
    # 53709
    (
        (
            "with r as select city, max(height) as v0;\n"
            "rowset t <- select city, tree_id, count(tree_id) as w0 where city = 'A';\n"
            "select r.city, r.v0, min(t.w0) as p1 union join r.city = t.city where "
            "min(t.w0) by t.tree_id != 5;"
        ),
        [("A", 5, 1)],
    ),
    # 63651: one rowset's test by the joined key; its padded rows add NULLs
    (
        (
            "with r as select city, max(height) as v0;\n"
            "rowset t <- select city, max(height) as w0;\n"
            "select t.city, r.v0, t.w0, max(t.w0) by t.city as p0 union join "
            "r.city = t.city where min(t.w0) by t.city != 10;"
        ),
        [("A", 5, 5, 5), ("B", 7, 7, 7)],
    ),
    # 137479: groups of the joined rows looked up off `r`'s own rows
    (
        (
            "with r as select species, tree_form, min(height) by tree_form as v2 "
            "where species = 'Acer';\n"
            "with t as select species, tree_form;\n"
            "select r.tree_form, r.v2, t.tree_form, count(t.species) as c union join "
            "r.species = t.species;"
        ),
        [
            ("broadleaf", 3, "broadleaf", 1),
            (None, None, "broadleaf", 1),
            (None, None, "linden", 1),
            (None, None, None, 1),
        ],
    ),
    (
        (
            "with r as select species, tree_form, min(height) by tree_form as v2 "
            "where species = 'Acer';\n"
            "with t as select species, tree_form;\n"
            "select r.tree_form, r.v2, t.tree_form, count(t.species) as c subset join "
            "r.species = t.species;"
        ),
        [
            ("broadleaf", 3, "broadleaf", 1),
            (None, None, "broadleaf", 1),
            (None, None, "linden", 1),
            (None, None, None, 1),
        ],
    ),
    (
        (
            "with r as select species, tree_form, max(height) by tree_form as v2 "
            "where species != 'Tilia';\n"
            "with t as select species, tree_form where species != 'Quercus';\n"
            "select r.tree_form, r.v2, t.tree_form, count(t.species) as c union join "
            "r.species = t.species;"
        ),
        [
            ("broadleaf", 7, "broadleaf", 1),
            ("broadleaf", 7, None, 1),
            (None, None, "linden", 1),
            (None, None, None, 1),
        ],
    ),
    # 83855: a HAVING keeps the padded group's rows of `t` alone
    (
        (
            "with r as select tree_form, species ? species = 'Quercus' as v0 "
            "where tree_form = 'broadleaf';\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select r.v0, t.w0, min(t.w0) by t.w0 as p0, min(t.w0) by r.v0 as p1 "
            "subset join r.tree_form = t.tree_form having p1 != 10;"
        ),
        [
            ("Quercus", 7, 7, 7),
            (None, 7, 7, 2),
            (None, 2, 2, 2),
            (None, None, None, 2),
        ],
    ),
    (
        (
            "with r as select tree_form, species ? species = 'Quercus' as v0 "
            "where tree_form = 'broadleaf';\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select r.v0, t.w0, min(t.w0) by r.v0 as p1 "
            "subset join r.tree_form = t.tree_form having p1 > 2;"
        ),
        [("Quercus", 7, 7)],
    ),
    # 10735: a window ordered by a rowset column is deduped to the shown tuples
    (
        (
            "rowset r <- select city, tree_id ? height > 2 as v0, species ? "
            "max(height) by tree_form > 0 as v1;\n"
            "rowset t <- select city, max(height) as w0;\n"
            "select r.city, r.v1, t.w0, rank t.w0 over r.city order by t.w0 desc as p0 "
            "equal join r.city = t.city;"
        ),
        [
            ("A", "Acer", 5, 1),
            ("A", "Quercus", 5, 1),
            ("A", None, 5, 1),
            ("B", "Acer", 7, 1),
            ("B", "Tilia", 7, 1),
        ],
    ),
    # 101681: an aggregate of one side keyed by the joined key reads the
    # joined rows under a WHERE holding on that side's padding
    (
        (
            "with r as select city, species where city = 'B';\n"
            "rowset t <- select species, max(height) as w0;\n"
            "select t.species, count(r.city) as p0 "
            "subset join r.species = t.species where r.city is null;"
        ),
        [("Quercus", 0), ("Ulmus", 0)],
    ),
    (
        (
            "with r as select city, species where city = 'B';\n"
            "rowset t <- select species, max(height) as w0;\n"
            "select t.species, count(r.city) + 0 as p0 "
            "subset join r.species = t.species where r.city is null;"
        ),
        [("Quercus", 0), ("Ulmus", 0)],
    ),
    (
        (
            "with r as select city, species where city = 'B';\n"
            "rowset t <- select species, max(height) as w0;\n"
            "select t.species, count(r.city) as p0 subset join r.species = t.species "
            "where r.city is null or r.city = 'B';"
        ),
        [("Acer", 1), ("Quercus", 0), ("Tilia", 1), ("Ulmus", 0)],
    ),
    (
        (
            "with r as select city, species where city = 'B';\n"
            "rowset t <- select species, max(height) as w0;\n"
            "select t.species, count(r.city) as p0 "
            "union join r.species = t.species where not (r.city = 'A');"
        ),
        [("Acer", 1), ("Quercus", 0), ("Tilia", 1), ("Ulmus", 0)],
    ),
    # 107665: a key test beside an atom holding on NULL forces no side present
    (
        (
            "rowset r <- select species, sum(height) as v0 where city = 'B';\n"
            "with t as select species, city, count(tree_id) as w0;\n"
            "select r.species, t.city union join r.species = t.species "
            "where r.v0 is null and r.species = 'Quercus';"
        ),
        [("Quercus", "A")],
    ),
    (
        (
            "rowset r <- select species, sum(height) as v0 where city = 'B';\n"
            "with t as select species, city, count(tree_id) as w0;\n"
            "select r.species, t.city subset join r.species = t.species "
            "where r.v0 is null and r.species = 'Quercus';"
        ),
        [("Quercus", "A")],
    ),
    (
        (
            "rowset r <- select species, sum(height) as v0 where city = 'B';\n"
            "with t as select species, city, count(tree_id) as w0;\n"
            "select r.species, t.city union join r.species = t.species "
            "where r.v0 is null and r.species = 'Acer';"
        ),
        [],
    ),
    # 45002: a rowset column the grain fixes through a join key comes off the
    # group, not off its own rowset paired on the rest of the grain
    (
        (
            "with r as select tag, tree_id, count(tree_id) as v0;\n"
            "with t as select tag, tree_id, count(tree_id) as w0 where height > 2;\n"
            "select r.v0, r.tag, t.tree_id, max(t.w0) by r.v0 as p0, sum(r.v0) as p1 "
            "equal join r.tag = t.tag;"
        ),
        [(1, "x", "a1", 1, 4), (1, "x", "a3", 1, 4), (1, "y", "b1", 1, 2)],
    ),
    # 57714: a presence probe beside an aggregate keyed by the joined key
    # tests the joined rows, not the side's own
    (
        (
            "with r as select tag, max(height) as v0;\n"
            "with t as select tag, city, sum(height) as w0;\n"
            "select r.tag, t.city, sum(t.w0) as p0 union join r.tag = t.tag "
            "where t.tag is null;"
        ),
        [],
    ),
    (
        (
            "with r as select tag, max(height) as v0;\n"
            "with t as select tag, city, sum(height) as w0 where tag = 'x';\n"
            "select r.tag, t.city, count(t.w0) as p0 union join r.tag = t.tag "
            "where t.tag is null;"
        ),
        [("y", None, 0)],
    ),
    # 39794: a count FINAL passes through a dedup GROUP BY is still padded
    (
        (
            "with r as select city, species, max(height) as v0 where city = 'B';\n"
            "rowset t <- select species, sum(height) as w0;\n"
            "select r.v0, t.species, count(r.city) as p0, avg(t.w0) by r.v0 as p1 "
            "subset join r.species = t.species;"
        ),
        [
            (None, "Quercus", 0, 5),
            (None, "Ulmus", 0, 5),
            (2, "Tilia", 1, 2),
            (7, "Acer", 1, 10),
        ],
    ),
    # 147230, 160927: a rowset column a group of the joined rows fixes by its
    # grain comes off that group, not off its own rowset's rows, where a
    # padded row holds no value to pair on
    (
        (
            "with r as select city, count(tree_id) as v1 where city = 'B';\n"
            "rowset t <- select city, tree_form, sum(height) as w0;\n"
            "select r.v1, t.city, t.tree_form, sum(t.w0) by r.v1 as p0, "
            "avg(t.w0) as p1 subset join r.city = t.city;"
        ),
        [
            (2, "B", "broadleaf", 9, 7),
            (2, "B", "linden", 9, 2),
            (None, "A", "broadleaf", 8, 8),
            (None, "A", None, 8, None),
        ],
    ),
    (
        (
            "with r as select city, tree_form, sum(height) as v0;\n"
            "rowset t <- select city, count(tree_id) as w0 where city = 'A';\n"
            "select r.city, t.w0, r.tree_form, max(t.w0) as p0, "
            "max(t.w0) by t.w0 as p1 subset join t.city = r.city;"
        ),
        [
            ("A", 4, "broadleaf", 4, 4),
            ("A", 4, None, 4, 4),
            ("B", None, "broadleaf", None, None),
            ("B", None, "linden", None, None),
        ],
    ),
]


def run(model: str, query: str) -> list:
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    return sorted(normalize(exec.execute_raw_sql(sql).fetchall()), key=repr)


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", CASES)
def test_joined_rowset_shape(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


def test_gate_keyed_by_subset_mate_covers_rowset():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE)
    sql = exec.generate_sql(
        "with r as select tag, count(tree_id) / (max(height) - min(height)) as v0;\n"
        "rowset t <- select tag, count(tree_id) as w0;\n"
        "select t.w0, r.v0, rank r.v0 over t.w0 order by max(r.v0) by t.w0, "
        "r.v0 asc nulls last as p0 subset join t.tag = r.tag "
        "where min(r.v0) by t.tag > 1;"
    )[-1]
    assert sql.count(" JOIN ") == 1


def test_one_side_aggregate_surfaces_its_key():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE)
    sql = exec.generate_sql(
        "rowset r <- select tree_form, count(tree_id) as v0;\n"
        "rowset t <- select tree_form, tree_id, count(tree_id) as w0;\n"
        "select t.tree_id, r.v0, count(t.tree_id) as p0 union join "
        "r.tree_form = t.tree_form;"
    )[-1]
    # the base model's species join and the FULL join; no join back onto `t`
    assert sql.count(" JOIN ") == 2


def test_select_grain_matches_parsed_grain_under_union():
    env, _ = parse_text(BASE)
    env, statements = parse_text(
        "with r as select tag, count(tree_id) as v0;\n"
        "with t as select tag, species;\n"
        "select r.tag, t.tag, r.v0 union join r.tag = t.tag;",
        env,
    )
    select = statements[-1]
    assert isinstance(select, SelectStatement)
    assert select.calculate_grain(env, select.local_concepts) == select.grain


@pytest.mark.parametrize("model", ["base", "summary"])
def test_filtered_side_read_once_skips_final_reapply(model: str):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(WINDOW_OVER_FILTERED)[-1]
    assert sql.count(" JOIN ") == 1
    assert exec.execute_raw_sql(sql).fetchall() == []


# main's join counts: a barrier keyed by every shown column hands FINAL filtered
# rows (202, 24376), and a row-level WHERE is read on the joined rows (127570)
READ_ONCE = [
    (
        (
            "with r as select species, tag, lead(min(height) by species, tag) over "
            "(partition by species order by sum(height) by species, tag asc nulls "
            "first, tag asc nulls first) as v0, dense_rank() over (order by "
            "min(height) by species, tag desc nulls last, species asc nulls first, "
            "tag asc nulls last) as v1, avg sum(height) over species order by tag "
            "desc nulls first as v2 where max(height) by species - min(height) by "
            "city > 2 order by coalesce(v0, -1) desc nulls last, species desc nulls "
            "last, tag desc nulls last, v0 asc nulls last, v1 desc nulls last, v2 "
            "asc nulls first limit 1;\n"
            "rowset t <- select tag, count(tree_id) as w0, sum(height) as w1;\n"
            "select t.w0, r.v0, min(t.w1) as p0, count(r.species) as p1 subset join "
            "r.tag = t.tag where r.v1 != 10;"
        ),
        4,
        [(4, 7, 10, 1)],
    ),
    (
        (
            "rowset r <- select tag, min(case when tag = 'x' then height else 0 end) "
            "as v0 where city = 'A' having v0 > 5;\n"
            "with t as select tag, species, sum(height) as w0 where height > 2;\n"
            "select t.species, r.v0, max(t.w0) by * as p0, rank r.v0 over t.species "
            "order by max(t.w0) by t.species, r.v0 desc nulls last as p1 union join "
            "r.tag = t.tag where r.tag = 'zz';"
        ),
        2,
        [(None, None, None, None)],
    ),
    (
        (
            "with r as select city, tag, count(tree_id) / (count(tree_id) by city - 2) "
            "as v0;\n"
            "with t as select tag, species, max(height) as w0 where tag = 'x';\n"
            "select r.city, t.w0 subset join t.tag = r.tag where not (t.w0 > 0);"
        ),
        2,
        [("A", None), ("B", None)],
    ),
    (
        (
            "with r as select tag, city, sum(height) as v0 where city = 'A';\n"
            "with t as select tag, max(height) as w0, count(tree_id) as w1 where "
            "city = 'A';\n"
            "select t.tag, r.city, t.w1 subset join r.tag = t.tag where not "
            "(max(r.v0) by t.tag <= 0);"
        ),
        3,
        [("x", "A", 3), ("y", "A", 1)],
    ),
    (
        (
            "with r as select city, count(tree_id) as v0 where species != 'Acer';\n"
            "with t as select city, max(height) as w0, count(tree_id) as w1;\n"
            "select t.city, r.v0, t.w1, sum(r.v0) as p0, rank t.w1 over t.city order "
            "by max(t.w1) by t.city, r.v0, t.w1 asc nulls last as p1 subset join "
            "r.city = t.city where r.city = 'B';"
        ),
        2,
        [("B", 1, 2, 1, 1)],
    ),
    (
        (
            "with r as select city, tag, sum(height + 1) + sum(height + 1) as v0 where "
            "not (city in (city ? avg(height) by city, tree_form >= 3)) and tree_id in "
            "(tree_id ? height between 3 and 7) order by coalesce(v0, -1) desc nulls "
            "last, city asc nulls first, tag asc nulls first, v0 desc nulls first "
            "limit 2;\n"
            "with t as select tag, tree_form, max(height) as w0, sum(height) as w1;\n"
            "select r.tag, r.city, t.w0, sum(t.w1) as p0, count(r.city) as p1 union "
            "join r.tag = t.tag where t.tree_form = 'zz' having p1 != 8;"
        ),
        2,
        [],
    ),
    (
        (
            "rowset r <- select species, tag, rank tag over species order by "
            "max(height) by species, tag asc nulls last as v0 where height is not "
            "null;\n"
            "with t as select tag, city, max(height) as w0 where city = 'B';\n"
            "select r.tag, t.city, r.v0 subset join t.tag = r.tag where not "
            "(max(r.v0) by t.city < 8);"
        ),
        3,
        [],
    ),
    (
        (
            "rowset r <- select species, city, max(height) as v0;\n"
            "with t as select species, count(tree_id) as w0;\n"
            "select t.species, r.v0, t.w0, max(r.v0) as p0, max(t.w0) as p1 union "
            "join r.species = t.species where r.species is not null;"
        ),
        1,
        [
            ("Acer", 3, 3, 3, 3),
            ("Acer", 7, 3, 7, 3),
            ("Quercus", 5, 1, 5, 1),
            ("Tilia", 2, 1, 2, 1),
            ("Ulmus", None, 1, None, 1),
        ],
    ),
    (
        (
            "rowset r <- select tag, sum(height) as v0;\n"
            "with t as select tag, max(height) as w0 where city = 'B';\n"
            "select r.v0, t.w0, max(t.w0) by r.v0 as p0, rank t.w0 over r.v0 order "
            "by max(t.w0) by r.v0, t.w0 asc nulls last as p1 subset join r.tag = "
            "t.tag where r.tag = 'zz' or t.w0 < 0 having p0 > 6;"
        ),
        2,
        [],
    ),
    (
        (
            "with r as select tree_form, sum(height) as v0;\n"
            "rowset t <- select tree_form, sum(height) as w0;\n"
            "select r.tree_form, t.tree_form, r.v0, t.w0, min(r.v0) as p0 union "
            "join r.tree_form = t.tree_form where not (min(t.w0) by t.tree_form < 5);"
        ),
        2,
        [("broadleaf", "broadleaf", 15, 15, 15), (None, None, None, None, None)],
    ),
    (
        (
            "rowset r <- select species, max(height) as v0;\n"
            "with t as select species, city, sum(height) as w0 where city = 'B';\n"
            "select r.species, r.v0, t.city, min(t.w0) as p0 union join "
            "r.species = t.species where min(r.v0) by t.city < 1;"
        ),
        2,
        [],
    ),
    (
        (
            "with r as select species, tree_id ? city = 'A' as v0;\n"
            "with t as select species, max(height) as w0;\n"
            "select r.v0, t.w0, sum(t.w0) as p0 union join r.species = t.species "
            "where max(t.w0) by r.species != 2;"
        ),
        2,
        [("a1", 7, 7), ("a2", 7, 7), ("a3", 5, 5), (None, 7, 7)],
    ),
    (
        (
            "with r as select tag, max(height) as v0;\n"
            "with t as select tag, sum(height) as w0;\n"
            "select r.tag, r.v0, t.w0, min(t.w0) as p0, sum(r.v0) by r.tag as p1 "
            "union join r.tag = t.tag where min(r.v0) by * > 2 or r.tag = 'zz';"
        ),
        2,
        [("x", 5, 10, 10, 5), ("y", 7, 7, 7, 7)],
    ),
    (
        (
            "with r as select city, max(height) as v0;\n"
            "with t as select city, sum(height) as w0 where city = 'A';\n"
            "select t.w0, r.v0, rank r.v0 over t.w0 order by max(t.w0) by t.w0, "
            "r.v0 asc nulls last as p0 union join r.city = t.city "
            "where min(t.w0) by t.city != 6;"
        ),
        1,
        [(8, 5, 1)],
    ),
    (
        (
            "with r as select tree_id, max(height) as v0;\n"
            "with t as select tree_id, count(tree_id) as w0, max(height) as w1;\n"
            "select t.w0, r.v0, rank r.v0 over t.w0 order by max(r.v0) by t.w0, "
            "r.v0 asc nulls last as p0 subset join t.tree_id = r.tree_id "
            "where min(t.w1) by r.tree_id >= 6;"
        ),
        1,
        [(1, 7, 1)],
    ),
    (
        (
            "rowset r <- select city, sum(height) as v0;\n"
            "with t as select city, max(height) as w0 where city = 'A';\n"
            "select t.w0, r.v0, rank r.v0 over t.w0 order by max(t.w0) by t.w0, "
            "r.v0 asc nulls last as p0 subset join t.city = r.city "
            "where max(t.w0) by r.city = 5;"
        ),
        1,
        [(5, 8, 1)],
    ),
    # a WHERE gate carrying the join key its grain determines stands in for
    # the rowset (49370, 161866)
    (
        (
            "with r as select tag, count(tree_id) as v0, sum(height) as v1 "
            "where city = 'B';\n"
            "rowset t <- select tag, tree_id, count(tree_id) as w0;\n"
            "select r.v1, t.w0, avg(r.v0) by r.v1 as p0 equal join r.tag = t.tag "
            "where min(r.v0) by t.tree_id <= 10;"
        ),
        5,
        [(2, 1, 1), (7, 1, 1)],
    ),
    (
        (
            "rowset r <- select tree_form, species, max(height) as v0;\n"
            "with t as select tree_form, city, max(height) as w0, sum(height) as w1;\n"
            "select t.tree_form, r.species, t.w1, max(t.w1) as p0 equal join "
            "r.tree_form = t.tree_form where max(t.w1) by r.species > 1 "
            "or t.tree_form = 'broadleaf';"
        ),
        4,
        [
            ("broadleaf", "Acer", 7, 7),
            ("broadleaf", "Acer", 8, 8),
            ("broadleaf", "Quercus", 7, 7),
            ("broadleaf", "Quercus", 8, 8),
            ("linden", "Tilia", 2, 2),
        ],
    ),
    # a shown rowset column whose join mate is in the grain pairs on the mate
    # at FINAL, not off a rejoined group (40350)
    (
        (
            "with r as select tag, tree_id, sum(height) as v0 where species != 'Acer';\n"
            "rowset t <- select tag, max(height) as w0 where height > 2;\n"
            "select t.tag, r.tag, r.tree_id, t.w0, rank t.w0 over t.tag order by "
            "max(r.v0) by t.tag, r.tag, r.tree_id, t.w0 desc nulls last as p0, "
            "count(r.tree_id) as p1 subset join r.tag = t.tag;"
        ),
        3,
        [
            ("x", "x", "a3", 5, 1, 1),
            ("x", "x", "a4", 5, 3, 1),
            ("x", "x", "b2", 5, 2, 1),
            ("y", "y", None, 7, 1, 0),
        ],
    ),
    # a group of the joined rows keeps a fixed column only for a sibling
    # FINAL pairs on, not one FINAL reads elsewhere (3532)
    (
        (
            "with r as select species, count(tree_id) as v0;\n"
            "with t as select species, count(tree_id) as w0, max(height) as w1 "
            "where tag = 'x';\n"
            "select t.w1, t.species, r.v0, max(r.v0) as p0, rank r.v0 over t.w1 "
            "order by max(r.v0) by t.w1, t.species, r.v0 asc nulls last as p1 "
            "subset join r.species = t.species;"
        ),
        4,
        [
            (2, "Tilia", 1, 1, 1),
            (3, "Acer", 3, 3, 1),
            (5, "Quercus", 1, 1, 1),
            (None, "Ulmus", 1, 1, 1),
        ],
    ),
]


@pytest.mark.parametrize("query, joins, expected", READ_ONCE)
def test_filtered_rows_read_once(query: str, joins: int, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE)
    sql = exec.generate_sql(query)[-1]
    assert sql.count(" JOIN ") == joins
    rows = exec.execute_raw_sql(sql).fetchall()
    assert sorted(normalize(rows), key=repr) == sorted(normalize(expected), key=repr)


PEEL_BRIDGES = [
    (
        (
            "select city, species, sum(height) as v0, count(tag) by city + "
            "count(tag) by tree_form as v1, max(tag) as v2;"
        ),
        [
            ("A", "Acer", 3, 8, "y"),
            ("A", "Quercus", 5, 8, "x"),
            ("A", "Ulmus", None, 5, "x"),
            ("B", "Acer", 7, 6, "y"),
            ("B", "Tilia", 2, 3, "x"),
        ],
    ),
    (
        (
            "select city, species, bool_and(tall) as v0, count(tree_id) by city + "
            "count_distinct(tag) by tree_form as v1, min(coalesce(height, 0)) as v2;"
        ),
        [
            ("A", "Acer", False, 6, 0),
            ("A", "Quercus", True, 6, 5),
            ("A", "Ulmus", None, 5, 0),
            ("B", "Acer", True, 4, 7),
            ("B", "Tilia", False, 3, 2),
        ],
    ),
    (
        (
            "with r as select city, species, tree_form, min(height) by tree_form / "
            "count(tree_id) by city as v0, max(height) by city, species as v1, "
            "avg(height + 1) as v2 where species != 'Tilia';\n"
            "rowset t <- select city, max(height) as w0;\n"
            "select r.v0, t.city, t.w0 subset join r.city = t.city;"
        ),
        [(0.75, "A", 5), (3, "B", 7), (None, "A", 5)],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", PEEL_BRIDGES)
def test_bridge_holds_its_pairing_key(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


MUTUAL_COVER = [
    (
        (
            "select species, max(max(height) by city, species) + max(height) by "
            "tree_form as v2 where tree_id in (tree_id ? count(tree_id) by city, "
            "species - count(tag) by city, tree_form > 0) or count(tree_id) by "
            "city, species = 1;"
        ),
        [("Acer", 14), ("Quercus", 12), ("Tilia", 4), ("Ulmus", None)],
    ),
    (
        (
            "with r as select tree_form, count(max(height) by city, species, "
            "tree_form) - max(height) as v0 where min(height) by city, species <= 8 "
            "or not (species in (species ? count_distinct(tag) by city, species != "
            "min(height) by tree_form and coalesce(tree_form, 'none') = 'none'));\n"
            "with t as select tree_form, max(height) as w0;\n"
            "select t.tree_form, r.v0, t.w0, min(t.w0) by t.tree_form as p0, "
            "min(t.w0) as p1 equal join r.tree_form = t.tree_form where r.v0 < 3 "
            "having p1 >= 6;"
        ),
        [("broadleaf", -4, 7, 7, 7)],
    ),
    (
        (
            "rowset r <- select species, tree_form, sum(count(tree_id) by city, "
            "species) / (sum(height) by * - 7) as v0, avg(height) as v1, "
            "max(max(height) by city, species) / (max(height) by tree_form - 5) as "
            "v2 where (tree_id in (tree_id ? count(tree_id) by city, species - "
            "count_distinct(tag) by city, tree_form > 3) or count(tree_id) by city, "
            "species = max(height) by *);\n"
            "rowset t <- select tree_form, tag, sum(height) as w0 where city = 'A';\n"
            "select t.tree_form, r.species, t.w0, rank t.w0 over t.tree_form order "
            "by max(t.w0) by t.tree_form, r.species, t.w0 desc nulls last as p0 "
            "subset join r.tree_form = t.tree_form where max(t.w0) by t.tag <= 10 "
            "or r.v1 is null;"
        ),
        [
            ("broadleaf", None, 8, 1),
            ("broadleaf", None, None, 2),
            (None, None, None, 1),
        ],
    ),
    (
        (
            "with r as select species, tree_form, rank() over (partition by "
            "tree_form order by count(tree_id) by species, tree_form asc nulls "
            "first) as v0 where ((tree_form in (tree_form ? height between 2 and 5 "
            "or sum(height) by city, species < 0) or avg(height) by city >= 1) and "
            "(sum(height) by species is null or tree_id in (tree_id ? "
            "count_distinct(tag) by city, tree_form < 10 or sum(height) by species "
            "- count(tree_id) by city, species = 3)));\n"
            "with t as select tree_form, count(tree_id) as w0 where city = 'A';\n"
            "select r.v0, t.w0, min(r.v0) as p0 subset join t.tree_form = "
            "r.tree_form;"
        ),
        [(1, 1, 1), (1, 3, 1), (1, None, 1), (2, 3, 2)],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", MUTUAL_COVER)
def test_mutual_cover_keeps_descendant(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


RSPECIES = (
    "rowset r <- select species, tree_id, sum(height) as v0;\n"
    "rowset t <- select species, tag, count(tree_id) as w0;\n"
)

ROWSET_FDS = [
    (
        RSPECIES + "select t.species, r.tree_id, t.w0, rank t.w0 order by "
        "max(t.w0) by t.species, r.tree_id, t.w0 asc as p0 equal join "
        "r.species = t.species;",
        [
            ("Acer", "a1", 1, 1),
            ("Acer", "a2", 1, 1),
            ("Acer", "b1", 1, 1),
            ("Quercus", "a3", 1, 1),
            ("Tilia", "b2", 1, 1),
            ("Ulmus", "a4", 1, 1),
            ("Acer", "a1", 2, 7),
            ("Acer", "a2", 2, 7),
            ("Acer", "b1", 2, 7),
        ],
    ),
    (
        RSPECIES + "select t.species, r.tree_id, t.w0, rank t.w0 over t.species "
        "order by max(t.w0) by t.species, r.tree_id, t.w0 asc nulls last as p0, "
        "count(r.tree_id) as p1 equal join r.species = t.species having p1 < 10;",
        [
            ("Acer", "a1", 1, 1, 1),
            ("Acer", "a1", 2, 4, 1),
            ("Acer", "a2", 1, 1, 1),
            ("Acer", "a2", 2, 4, 1),
            ("Acer", "b1", 1, 1, 1),
            ("Acer", "b1", 2, 4, 1),
            ("Quercus", "a3", 1, 1, 1),
            ("Tilia", "b2", 1, 1, 1),
            ("Ulmus", "a4", 1, 1, 1),
        ],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", ROWSET_FDS)
def test_rowset_keeps_select_fds(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


PROBES_OFF_OWN_SIDE = [
    (
        (
            "with r as select tree_id, max(height) as v0; rowset t <- select "
            "tree_id, max(height) as w0 where height > 2; select r.v0, count(t.w0) "
            "as p0 union join r.tree_id = t.tree_id where t.tree_id is null or "
            "min(r.v0) by r.tree_id >= 1;"
        ),
        [(2, 0), (3, 1), (5, 1), (7, 1), (None, 0)],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", PROBES_OFF_OWN_SIDE)
def test_probe_reads_own_side_under_grain_key(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


RFORM = (
    "rowset r <- select tree_form, count(tree_id) as v0, sum(height) as v1; "
    "with t as select tree_form, species, count(tree_id) as w0 where height > 2; "
)
WINDOWS_ON_JOINED_ROWS = [
    (
        RFORM + "select r.v1, t.w0, rank t.w0 order by t.w0 asc as p0 union join "
        "r.tree_form = t.tree_form where sum(r.v0) by t.species != 1;",
        [(15, 1, 1), (15, 2, 2), (2, None, 3), (None, None, 3)],
    ),
    (
        RFORM + "select t.tree_form, r.v1, t.w0, rank t.w0 over t.tree_form order "
        "by max(t.w0) by t.tree_form, r.v1, t.w0 asc nulls last as p0 union join "
        "r.tree_form = t.tree_form where sum(r.v0) by t.species != 1 and "
        "r.tree_form is null;",
        [(None, None, None, 1)],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", WINDOWS_ON_JOINED_ROWS)
def test_window_ranks_hosted_joined_rows(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


TAG_SUMS = (
    "with r as select tree_form, sum(height) as v0, count(tree_id) as v1; "
    "with t as select tree_form, tag, max(height) as w0 where height > 2; "
)
TFORM_X = "with t as select tree_form, city, max(height) as w0 where tag = 'x'; "
PADDED_GROUPS = [
    (
        "with r as select species, tree_form, count(tree_id) as v1 where species "
        "= 'zzz'; " + TFORM_X + "select r.species, r.tree_form, t.city, sum(t.w0) "
        "by r.species as p0 subset join r.tree_form = t.tree_form where r.v1 is null;",
        [(None, "broadleaf", "A", 7), (None, "linden", "B", 7), (None, None, "A", 7)],
    ),
    (
        "with r as select species, tree_form, count(tree_id) as v1 where species "
        "= 'Tilia'; " + TFORM_X + "select r.species, r.tree_form, t.city, "
        "sum(t.w0) by r.species as p0 subset join r.tree_form = t.tree_form "
        "where r.v1 is null;",
        [(None, "broadleaf", "A", 5), (None, None, "A", 5)],
    ),
    (
        TAG_SUMS + "select t.tag, r.v1, sum(r.v1) by t.tag as p0, min(r.v0) by "
        "r.v1 as p1 subset join t.tree_form = r.tree_form;",
        [("x", 4, 4, 15), ("y", 4, 4, 15), (None, 1, 2, 2)],
    ),
    (
        TAG_SUMS + "select t.tag, r.v1, sum(r.v1) by t.tag as p0 subset join "
        "t.tree_form = r.tree_form;",
        [("x", 4, 4), ("y", 4, 4), (None, 1, 2)],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", PADDED_GROUPS)
def test_padded_null_group_read_off_joined_rows(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


TOTAL_BESIDE_GATE = (
    "with r as select city, tree_form as fc, height as v0, tree_form ? "
    "max(height) by * != 10 as v1, min(height) by * as v2; "
)
TOTALS_THROUGH_DEDUP = [
    (TOTAL_BESIDE_GATE + "select r.city, r.v2;", [("A", 2), ("B", 2)]),
    (
        TOTAL_BESIDE_GATE + "with t as select city, species; select r.city, r.v2, "
        "t.species union join r.city = t.city;",
        [
            ("A", 2, "Acer"),
            ("A", 2, "Quercus"),
            ("A", 2, "Ulmus"),
            ("B", 2, "Acer"),
            ("B", 2, "Tilia"),
        ],
    ),
]


@pytest.mark.parametrize("model", ["base", "summary"])
@pytest.mark.parametrize("query, expected", TOTALS_THROUGH_DEDUP)
def test_total_kept_through_identity_dedup(model: str, query: str, expected: list):
    assert run(model, query) == sorted(normalize(expected), key=repr)


OWN_SIDE_SPLITS = [
    (
        (
            "with r as select tree_form, tree_id, sum(height) as v0 where tag = 'x'; "
            "rowset t <- select tree_form, count(tree_id) as w0 where city = 'B'; "
            "select r.tree_id, r.tree_form, t.w0, avg(r.v0) by r.tree_id as p0, "
            "count(r.tree_id) as p1 union join r.tree_form = t.tree_form where "
            "max(r.v0) by * > 8;"
        ),
        4,
        [],
    ),
    (
        (
            "with r as select city, max(height) as v0; with t as select city, "
            "tree_id, max(height) as w0, count(tree_id) as w1 where species != "
            "'Acer'; select t.tree_id, t.city, r.v0, min(t.w1) by t.tree_id as p0, "
            "max(t.w0) by t.tree_id as p1 union join r.city = t.city where t.w0 != 8 "
            "or r.city = 'B';"
        ),
        1,
        [("a3", "A", 5, 1, 5), ("b2", "B", 7, 1, 2)],
    ),
    (
        (
            "rowset r <- select tag, max(height) as v0 where species != 'Acer'; with "
            "t as select tag, tree_id, max(height) as w0; select r.tag, t.tree_id, "
            "r.v0, min(r.v0) by t.tree_id as p0 union join r.tag = t.tag where t.tag "
            "= 'x';"
        ),
        1,
        [("x", "a1", 5, 5), ("x", "a3", 5, 5), ("x", "a4", 5, 5), ("x", "b2", 5, 5)],
    ),
]


@pytest.mark.parametrize("query, joins, expected", OWN_SIDE_SPLITS)
def test_own_side_aggregate_keeps_held_columns(query: str, joins: int, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE)
    sql = exec.generate_sql(query)[-1]
    assert sql.count(" JOIN ") == joins
    rows = exec.execute_raw_sql(sql).fetchall()
    assert sorted(normalize(rows), key=repr) == sorted(normalize(expected), key=repr)
