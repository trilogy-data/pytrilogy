"""Generic, copy-pasteable Trilogy syntax examples for less-common patterns.

Only the one-line headers are embedded in the always-loaded syntax reference
(cheap); each FULL example is fetched on demand via
``trilogy agent-info syntax example <name>`` so the prompt stays small.

Examples use small, well-known generic datasets - the **iris** flower
measurements and a textbook **university enrollments** schema (students,
courses, enrollments). They teach the SYNTAX of a pattern, not any particular
schema - adapt the concept names to whatever model ``trilogy explore`` shows you.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SyntaxExample:
    name: str
    title: str
    summary: str  # one-liner shown in the header list
    body: str


_EXAMPLES: list[SyntaxExample] = [
    SyntaxExample(
        name="python-datasource",
        title="Python script datasource - Arrow IPC producer plus Trilogy model",
        summary=(
            "run a local Python script as a datasource: wrap a function in "
            "`trilogy.io.run`, which writes the Arrow IPC stream to stdout for "
            "you from a table, dataframe, or list of dicts; declare concepts, map "
            "script columns in `datasource (...)`, use `grain (...) file "
            "`path.py`;`, then reference locally declared concepts WITHOUT the "
            "datasource name as a prefix"
        ),
        body="""\
# Python datasources require `enable_python_datasources = true` under
# `[engine.config]` in trilogy.toml. Create these TWO files side by side.
#
# File 1: fibonacci.py
# ---------------------------------------------------------------------------
# #!/usr/bin/env -S uv run
# # /// script
# # requires-python = ">=3.11"
# # dependencies = ["pyarrow>=16", "pytrilogy"]
# # ///
#
# from trilogy.io import run
#
#
# def fibonacci():
#     values = [0, 1]
#     while len(values) < 20:
#         values.append(values[-1] + values[-2])
#     return [{"index": i, "value": v} for i, v in enumerate(values)]
#
#
# if __name__ == "__main__":
#     raise SystemExit(run(fibonacci))
#
# `run` converts whatever you return -- a pyarrow table, a pandas/polars frame,
# a list of dicts, or an iterator of those -- and gives the script a CLI
# (`--limit`, `--filter`, `--columns`, `--describe`). Run
# `trilogy source describe ./fibonacci.py` to print the datasource block below
# instead of writing it against a guessed schema.
#
# IMPORTANT: stdout must contain ONLY the Arrow IPC stream. Send diagnostics
# to stderr. A PEP 723 block lets `uv run` install script dependencies.
#
# File 2: query.preql
# ---------------------------------------------------------------------------
key index int;
property index.value int;

# The left side is the physical Arrow column; the right side is the Trilogy
# concept declared above. The file suffix identifies this as a Python source.
datasource fibonacci_numbers (
    index: index,
    value: value,
)
grain (index)
file `./fibonacci.py`;

# A datasource declaration does NOT create a namespace. Use local concepts as
# `index` and `value`, NOT `fibonacci_numbers.index` / `.value`.
select
    index,
    value,
order by index;
""",
    ),
    SyntaxExample(
        name="query-structure",
        title="Full query structure - every clause and where it goes (+ rowsets)",
        summary="the exact clause order of a query, and how to define a rowset",
        body="""\
# Every Trilogy query has the SAME fixed skeleton. Top-level statements come
# first (each ends with `;`), then ONE query whose clauses appear in this exact
# order - each clause is OPTIONAL except `select`:
#
#   <top-level statements>;        # import / key / property / auto / metric /
#                                  #   rowset / merge / def / datasource / parameter
#   where   <row condition>        # 1. filter INPUT rows (BEFORE aggregation)
#   select  <col>, <agg> as name,  # 2. the projection - grouping is AUTOMATIC by the
#                                  #      non-aggregated columns (never write GROUP BY)
#   <subset|union|equal join a = b (=c)?>* # 3. blend models (zero or more joins; one per concept RIGHT AFTER the
#                                  #      select list - the SQL-like spot)
#   having  <result condition>     # 4. filter on an AGGREGATED / joined RESULT
#   order by <col> asc|desc        # 5. sort
#   limit   <n>                    # 6. cap rows
import enrollments as enroll;
import students as students;

# --- TOP-LEVEL DEFINITIONS (reusable; all live ABOVE the query) -------------
# An `auto`/`metric`/`property`/`key` defines a field. It expands inline wherever
# referenced (a macro), re-evaluated in the referencing query's scope.
auto completed_credits <- sum(enroll.credits ? enroll.completed = true);

# A ROWSET is a NAMED select: `rowset <name> <- <a full select>;`. It runs as its
# own scoped query (its own where/select/having) and exposes its outputs as
# `<name>.<col>`. ALIAS every column you reuse downstream with `as`.
rowset dept_totals <- select
    enroll.department as department,
    sum(enroll.credits) as total_credits,
;

# --- THE QUERY - clauses in the fixed order above ---------------------------
where enroll.year >= 2015                   # 1. WHERE: per-row filter, before aggregation
select                                      # 2. SELECT: grouped automatically by students.major
    students.major,
    count(enroll.id) as enrollments,
    --completed_credits,                    #    a leading `--` HIDES a column from the output
subset join enroll.student_id = students.id  # 3. JOIN: blend students onto enrollments (after the select list)
having completed_credits > 0                # 4. HAVING: condition on an aggregated RESULT
order by enrollments desc nulls first       # 5. ORDER BY
limit 100;                                  # 6. LIMIT

# Reference a rowset's outputs as `<rowset>.<output>` in a later query.
select
    dept_totals.department,
    dept_totals.total_credits,
order by dept_totals.total_credits desc nulls first
limit 100;

# ---------------------------------------------------------------------------
# NOTES:
#  - Joins sit RIGHT AFTER the select list (the SQL-like, preferred spot). They
#    may also appear before `select` - both parse - but keep them after the
#    select list for consistency.
#  - `where` filters INPUT rows (before aggregation). To filter on something only
#    known AFTER the join / aggregation (e.g. comparing two joined rowsets'
#    counts), select that value (hide it with `--`) and test it in `having` -
#    `having` is the post-aggregation/output filter. There is only ONE `where`.
#  - Output rows dedupe to the select grain. To keep legitimate duplicates (one
#    row per matching fact), select the fact's grain keys - hide with `--` if
#    they shouldn't appear in the output.
#  - No FROM, GROUP BY, DISTINCT, SELECT *, subqueries, or SQL-style set/JOIN
#    operators. Grouping is automatic; blend with the scoped `join` above.
""",
    ),
    SyntaxExample(
        name="chart",
        title="Chart statement - layers, roles, settings and reference lines",
        summary=(
            "drawing a result rather than tabulating it: `chart layer <type> "
            "( <role> <- <expr> as <name>, ... )` is a STATEMENT that wraps its "
            "own query - the bindings ARE the select; layers, roles, scales, "
            "reference lines and `from <select>`"
        ),
        body="""# `chart` is a top-level statement, like `select` - it wraps a query AND says
# how to draw it. It renders wherever results render: a trilogy code block in a
# `trilogy render` report, a studio cell, terminal output, and
# `copy into png|svg|html|pdf '<path>' from chart ...` for a standalone image.
import enrollments as enroll;

# --- 1. Minimal form --------------------------------------------------------
# `layer <type> ( <role> <- <expr> [as <name>], ... )`. The bindings ARE the
# select: grouping is automatic by the non-aggregated ones, exactly as in a
# query. NEVER write a separate `select` for a chart.
chart layer bar ( x_axis <- enroll.department, y_axis <- sum(enroll.credits) as credits );

# A COMPUTED binding must be aliased: `y_axis <- sum(enroll.credits) as credits`.
# A bare concept reference needs no alias (`x_axis <- enroll.department`) but may
# take one as a display label. `y_axis <- sum(...)` with no `as` is a parse error.
# `title '...'` after a binding sets its axis/legend title verbatim:
# `y_axis <- sum(enroll.credits) as credits title 'Credits Earned'`.
#
# GRAIN: every binding is a select column, so binding a FINER concept to any
# role (color, group, annotation, ...) refines the grain and splits the marks -
# exactly as adding that column to a select would. Aggregate annotations at the
# mark's own grain (`count(enroll.id) as ...`) instead of binding a detail field.

# --- 2. Every part of the statement -----------------------------------------
# Components may appear in any order after `chart`; at least one `layer` is
# required, and multiple `layer`s compose into one overlaid chart.
chart
  set show_title                            # title from the value-axis label
  set hide_legend
  set scale_y: log                          # scale_x | scale_y : linear | log | sqrt
  layer bar (
    x_axis <- enroll.department,
    y_axis <- sum(enroll.credits) as credits,
    color <- enroll.completed,              # one legend series per value
    annotation <- count(enroll.id) as enrollments   # text label on each mark
  )
  order by credits desc                     # category order follows ORDER BY
  limit 10                                  # (ascending when there is no ORDER BY)
  place hline at 5 as target;               # reference rule; `place vline at ...`
                                            # too. `at` takes a literal; `as <label>`
                                            # is optional

# --- 3. `from <select>` - when the bindings cannot express the query ---------
# Bindings alone have no `where` / `having` / hidden columns. Add `from` plus a
# COMPLETE select, which carries its own clauses in the usual order:
chart layer line (
    x_axis <- enroll.year,
    y_axis <- completions,
    color <- enroll.department
  )
  from
  where enroll.year >= 2016
  select
    enroll.year,
    enroll.department,
    count(enroll.id ? enroll.completed = true) as completions
  order by enroll.year asc;
# With `from select`, EVERY binding must be a bare reference to one of the
# select's outputs - put transformations inside the select - and layer-level
# `order by` / `limit` are rejected: they belong to the select.

# --- 4. Types ---------------------------------------------------------------
#   bar       vertical bars: x_axis = category, y_axis = measure
#   barh      horizontal bars: x_axis = MEASURE, y_axis = category (roles swap)
#   line      x_axis = the ordered axis (date/year), y_axis = measure
#   point     scatter; `size <- <measure>` scales the marks
#   area      line, filled
#   headline  big KPI number - needs only `x_axis <- <measure> as <name>`
#   donut     the numeric binding sizes the slices; the other positional one -
#             or `color` - names them. No annotations.
#   heatmap   x_axis and y_axis are BOTH categories, `color` is the measure
#   boxplot   x_axis = category, y_axis = the distribution being summarized
# `treemap` parses but no renderer implements it; the error names what does.
chart layer barh ( x_axis <- sum(enroll.credits) as credits, y_axis <- enroll.department );
chart layer headline ( x_axis <- count(enroll.student_id) as students );
chart layer donut ( x_axis <- enroll.department, y_axis <- sum(enroll.credits) as credits );
chart layer heatmap (
    x_axis <- enroll.year,
    y_axis <- enroll.department,
    color <- sum(enroll.credits) as credits
);
# A boxplot summarizes RAW rows, so its select has to carry the fact's row grain
# - hidden with `--` - or output dedup collapses the distribution to the set of
# distinct values.
chart layer boxplot ( x_axis <- enroll.department, y_axis <- enroll.credits )
  from select --enroll.id, enroll.department, enroll.credits;

# --- 5. Roles ---------------------------------------------------------------
#   x_axis, y_axis          position
#   color                   one series per value, WITH a legend
#   size                    mark size (point)
#   group                   side-by-side bars, or a per-series split on
#                           line/point/area - no legend
#   x_trellis / y_trellis   small multiples (columns / rows)
#   annotation              per-mark text label
#   geo                     reserved - parses, then raises
# Each role may be bound at most once per layer; an unknown role name is a parse
# error. Trellis roles cannot combine with multiple layers, placements, or
# annotations (Vega-Lite forbids facets inside layered charts).
chart layer bar (
    x_axis <- enroll.year,
    y_axis <- sum(enroll.credits) as credits,
    group <- enroll.department              # side-by-side bars, no legend
);

# EXPLICIT SERIES COLORS: select a `string::hex` column (the trait comes from
# `import std.color;`) alongside a `color` binding and each color value takes the
# hex code found on its rows (missing -> gray); bind the hex column itself to
# `color` to use the codes directly.
""",
    ),
    SyntaxExample(
        name="filtered-aggregate",
        title="Filtered aggregate - aggregate only the rows matching a condition",
        summary=(
            "aggregating only the rows matching a condition, and counting rows "
            "correctly"
        ),
        body="""\
# `?` is a local filter - a filter that applies only to the prior expression-
# several differently-filtered measures can share one select. Add `by <grain>`
# to pin an aggregate to a grain other than the select's.
import iris as iris;

select
    iris.species,
    avg(iris.petal_length) as avg_petal,
    avg(iris.petal_length ? iris.petal_width > 1.5) as avg_petal_wide_only,
    count(iris.petal_length ? iris.sepal_length > 6.0) as long_sepal_count,
order by iris.species asc;

# COUNTING ROWS: `count(k ? cond)` counts DISTINCT values of k - `count` is
# distinct-by-argument. To count matching ROWS, count the model's unique grain /
# row key (often named `row_key`), NOT a non-unique sub-key. e.g. counting line
# items by `count(line_number ? cond)` collapses to the number of distinct line
# numbers (1..7) and undercounts - use `count(row_key ? cond)`.

# COMPOSITE GRAIN: when SEVERAL keys together identify the thing you are counting,
# name them with `grain(...)` instead of picking one:
#   count(grain(sales.order_id, sales.item_id))                 # order+item lines
#   count(distinct(grain(cust.first_name, cust.last_name, sales.date)))
# `grain(...)` is NEVER NULL, so a combination with a missing member (a customer
# with no last name) still counts - whereas `count(last_name)` silently drops it.
# It composes with `?` like any expression: count(grain(a, b) ? cond).
""",
    ),
    SyntaxExample(
        name="row-level-where-vs-having",
        title=(
            "Row-level filter (WHERE) vs aggregate filter (HAVING) - don't wrap a "
            "per-row threshold in max()/min()"
        ),
        summary="choosing between WHERE and HAVING for a threshold condition",
        body="""\
# A non-aggregate, per-ROW condition belongs in WHERE - it filters the rows that
# feed every aggregate, BEFORE grouping. HAVING is ONLY for filtering on an
# aggregate RESULT. These are different operations; do not substitute one for the
# other.
import iris as iris;

# RIGHT - keep only large-sepal FLOWERS, then average their petals.
# `sepal_length > 6.0` is a per-row test on a column -> WHERE.
where iris.sepal_length > 6.0
select
    iris.species,
    avg(iris.petal_length) as avg_petal,
order by iris.species asc;

# WRONG - `having max(iris.sepal_length) by iris.species > 6.0` does NOT keep
# large-sepal rows. It keeps whole SPECIES whose single largest flower exceeds
# 6.0, then averages ALL of that species' flowers (small ones included). Wrapping
# a per-row threshold in max()/min() in HAVING silently changes the meaning, and
# AND-ing it with another filter (e.g. a rank cutoff) often yields 0 rows because
# the two now select disjoint populations.
#
# Pick by what the condition is ABOUT:
#   per-row value of a column   -> WHERE     `where x.amount > 10000`
#   an aggregate's result       -> HAVING    `having total_amount > 10000`
#                                             (select it, hide with `--`)
#   aggregate just SOME rows    -> inline `?` `sum(x.amount ? x.amount > 10000)`
#
# An aggregate condition CAN go in WHERE as a pre-filter (`where count(x) > 0`);
# it groups by the SELECT grain unless pinned with `by <grain>` (`by *` = a
# whole-table total). SCOPE: a WHERE aggregate computes over ALL rows of the
# model - the other WHERE predicates never narrow its input (HAVING, selected,
# and inline-`?` aggregates DO see the filtered rows). `by` pins the groups,
# never the input rows; for an aggregate over the filtered rows use `having`
# or a `then where` stage.
#
# The SELECT then recalculates: a WHERE on an aggregate or window only picks the
# rows, and the selected value is computed over the rows it kept. With
# `auto rk <- rank(id) over (order by v desc);`
#   `where rk = 2 select id, rk`  -> the row ranked 2 of all rows, shown as rk = 1
#   `select id, rk having rk = 2` -> the same row, shown as rk = 2
# To filter on the value the query shows, use HAVING.
""",
    ),
    SyntaxExample(
        name="nested-aggregate-group-average",
        title="Compare a per-entity total to the group average of those totals",
        summary=(
            'the "above 1.2x the group norm" ask: inner `sum(x) by entity, group`, '
            "outer `avg(inner) by group`; use WHERE for the comparison when a separate "
            "output-only filter must not narrow the benchmark"
        ),
        body="""\
# Compare each entity's total to the GROUP AVERAGE of those per-entity totals
# (the "above 1.2x the group norm" pattern). Give EACH grain its own `by`: the
# inner total is per (entity, group); the outer average re-aggregates those
# totals up to the group. 
# since the aggregates are in the having, both are aggregates *after* the id filter is applied
import enrollments as enroll;

auto student_dept_credits <- sum(enroll.credits) by enroll.student_id, enroll.department;
auto dept_avg_credits <- avg(student_dept_credits) by enroll.department;

where enroll.student_id > 103
select
    enroll.student_id,
having student_dept_credits > 1.2 * dept_avg_credits;

# BENCHMARK OVER FULL POPULATION + FILTERED OUTPUT: if the department average must span
# EVERY student but the output should contain only target students (id > 103), put the aggregate
# comparison in WHERE alongside the output-only filter. Aggregate conditions in WHERE do
# not filter one another's inputs, so `student_id > 103` does not narrow the department
# benchmark. Do NOT put the comparison in HAVING after the output filter; that computes a
# target-students-only department average.
where
    student_dept_credits > 1.2 * dept_avg_credits
    and enroll.student_id > 103
select
    enroll.student_id,
    enroll.department,
    student_dept_credits,
;

# SCOPED INPUT POPULATION: when the totals and their group average must use only
# rows from a specific period, bind that condition inside the inner aggregate.
# A separate output-only filter still belongs in the final WHERE and does not
# narrow the rows feeding either aggregate.
auto student_dept_credits_2024 <- sum(enroll.credits ? enroll.year = 2024)
    by enroll.student_id, enroll.department;
auto dept_avg_credits_2024 <- avg(student_dept_credits_2024) by enroll.department;

where
    student_dept_credits_2024 > 1.2 * dept_avg_credits_2024
    and enroll.student_id > 103
select
    enroll.student_id,
    enroll.department,
    student_dept_credits_2024,
;

# HIDDEN GROUP KEY: if the requested output is one row per (student, department)
# but displays only student_id, keep department in the select with the `--`
# PREFIX. Otherwise identical displayed student rows are deduplicated and the
# required per-department row grain is lost.
where student_dept_credits_2024 > 1.2 * dept_avg_credits_2024
select
    enroll.student_id,
    --enroll.department,
;

# For more complex boundaries, compute the full-population benchmark in a separate rowset
# with no output filter, then apply the subset filter only in the final selection.
""",
    ),
    SyntaxExample(
        name="pivot-columns",
        title="Pivot dimension values into columns",
        summary=(
            "turn distinct values of a dimension into columns with a reusable "
            "`def` macro + filtered aggregate"
        ),
        body="""\
# A `def` macro expands inline at each `@call`. Pair it with a filtered
# aggregate to project one column per category value (a pivot). With no row
# dimension in the select this yields a single summary row.
import iris as iris;

def species_avg(s) -> avg(iris.petal_length ? iris.species = s);

select
    @species_avg('setosa') as setosa_avg_petal,
    @species_avg('versicolor') as versicolor_avg_petal,
    @species_avg('virginica') as virginica_avg_petal,
;
""",
    ),
    SyntaxExample(
        name="case-when",
        title="Conditional values with case (relabel codes / bucket a measure)",
        summary=(
            "`case when <cond> then <val> ... else <val> end` to relabel codes or "
            "bucket a measure into a derived value, then group by it"
        ),
        body="""\
# `case when <cond> then <val> ... else <val> end` builds a derived value.
# Assign it to an `auto` concept, then group/filter by it like any other.
# Use `else null` when unmatched rows should drop out of downstream grouping.
import iris as iris;

auto petal_size <- case
    when iris.petal_length < 2.0 then 'small'
    when iris.petal_length < 5.0 then 'medium'
    else 'large'
end;

select
    petal_size,
    count(iris.petal_length) as flower_count,
    avg(iris.petal_width) as avg_petal_width,
order by flower_count desc;
""",
    ),
    SyntaxExample(
        name="window-period-over-period",
        title="Period-over-period ratio with a window function",
        summary=(
            "`lead`/`lag` over (order by ...) to compare a row to an offset period; "
            "build a scoped set with `<col> ? <cond>` and filter with `in`"
        ),
        body="""\
# `<col> ? <cond>` builds a filtered set of values you can match with `in`.
# lead()/lag() over (order by ...) compares each row to an offset row - here
# each year's enrollment count divided by the PRIOR year's.
import enrollments as enroll;

auto recent_years <- enroll.year ? enroll.year >= 2015;

def vs_prior_year(amt) -> round(amt / (lag(amt, 1) over (order by enroll.year asc)), 2);

where enroll.year in recent_years
select
    enroll.year,
    @vs_prior_year(count(enroll.id)) as enrollment_growth,
having
    enrollment_growth is not null
order by enroll.year asc nulls first;
""",
    ),
    SyntaxExample(
        name="union-stack-channels",
        title="Stack rows from several sources/channels with the union(...) TVF",
        summary="stacking several sources/channels together as rows",
        body="""\
# `union(...)` is a relational table-valued function: it STACKS the rows of TWO OR
# MORE self-contained `select` arms, positionally (like SQL `UNION ALL`), into one
# named result. Use it to combine CHANNELS / SOURCES / labeled populations - ONE
# ARM PER SOURCE, to any amount. It
# is a row STACK, NOT a key-join: arms are matched by COLUMN POSITION, so every arm
# must project the same number of columns, in the same order and types, as the
# trailing `-> (...)` output list.
import enrollments as enroll;

# IMPORTANT: each arm is an INLINE, self-contained select written directly inside
# the `union(...)` - you CANNOT pass the name of a previously-defined rowset as an
# arm; put the full select logic (its own `where`, its own aggregation) in the arm.
# The arms' i-th column maps to the i-th name in the `-> (...)` output list; the
# surface names inside each arm need not match - only POSITION does. Each arm may
# group by its own dims (here `course`), so an arm can emit MANY rows.
with by_channel as union(
    (where enroll.department = 'Biology'
     select
        'Biology' as channel,
        enroll.course as course,
        count(enroll.id) as enrollments,
    ),
    (where enroll.department = 'Chemistry'
     select
        'Chemistry' as channel,
        enroll.course as course,
        count(enroll.id) as enrollments,
    ),
    (where enroll.department = 'Physics'
     select
        'Physics' as channel,
        enroll.course as course,
        count(enroll.id) as enrollments,
    )
) -> (channel, course, enrollments);

# Reference the stacked outputs as `<rowset>.<output>`.
select
    by_channel.channel,
    by_channel.course,
    by_channel.enrollments,
order by by_channel.channel, by_channel.enrollments desc nulls first
limit 100;

# ---------------------------------------------------------------------------
# NOTES:
#  - Pass TWO OR MORE arms - add a fourth/fifth the same way; one arm per source.
#  - The trailing `-> (channel, course, enrollments)` NAMES the positional outputs;
#    column order / count / type must line up across every arm.
#  - Every union output is treated as a KEY (grain component). To RE-AGGREGATE the
#    stack (e.g. a grand total across channels), wrap it in an outer aggregate:
#        select sum(by_channel.enrollments) as total;
#  - An arm may carry its OWN query-scoped join (`select ... subset join b = a`
#    after its select list) - localize each source's join to the arm that needs it.
#  - This is NOT the forbidden SQL `UNION` keyword between two selects; it is the
#    `union(...)` function form - the cleanest way to stack rows from several
#    sources.
#  - AGGREGATING across a union/set-op: an arm's `select` dedups to its own output
#    grain BEFORE stacking (all selects are select distinct), 
#    so stacking raw per-row values (a measure, a `1` flag)
#    and summing/counting OUTSIDE the union silently undercounts whenever two source
#    rows in one arm project the same tuple (e.g. two same-priced sales in a week).
#    Pre-aggregate INSIDE each arm (`sum(sales) as v`, `count(enroll.id) as cnt` - as this
#    example's `count(enroll.id)` does), or pull the arm's grain key through as an
#    extra output column so every fact row stays distinct (downstream selects can
#    just ignore it). And count a GUARANTEED-non-null key, never a nullable display
#    column: `except`/`intersect` keep all-null rows (NULL-safe), which
#    `count(nullable_col)` then silently skips.
""",
    ),
    SyntaxExample(
        name="except-intersect-setops",
        title="Set difference / co-occurrence across sources with except(...) / intersect(...)",
        summary="set difference or co-occurrence across sources",
        body="""\
# `except(...)` and `intersect(...)` are relational table-valued functions with the
# SAME shape as `union(...)`: TWO OR MORE inline self-contained select arms, matched
# by COLUMN POSITION to the trailing `-> (...)` output list. They are SQL SET
# operators, which differ from the union stack in three ways:
#   - the output is DEDUPLICATED (distinct rows);
#   - whole rows are compared with NULL-SAFE equality (NULL matches NULL - the
#     same identity semantics as `in` / `not in` membership);
#   - for `except(...)` ARM ORDER MATTERS: the FIRST arm is the base population and
#     every later arm is subtracted from it, left to right.
# Use `except` for "combinations in A that never appear in B (or C)" and
# `intersect` for "combinations present in every source".
import enrollments as enroll;

# Distinct (course, year) combinations Biology offered that Chemistry did not.
with bio_only as except(
    (where enroll.department = 'Biology'
     select enroll.course as course, enroll.year as year),
    (where enroll.department = 'Chemistry'
     select enroll.course as course, enroll.year as year)
) -> (course, year);

select
    bio_only.course,
    bio_only.year,
order by bio_only.course asc nulls first, bio_only.year asc nulls first
limit 100;

# Counting the surviving combinations is the idiomatic anti-membership count
# (e.g. "customers who bought in store but never online"):
#     from except((...store combos...), (...web combos...)) -> (last, first, day)
#     select count(day) as combos;
# ---------------------------------------------------------------------------
# NOTES:
#  - Same arm rules as `union(...)`: inline arms only, positional binding, equal
#    column count/order/types per arm; reference outputs as `<rowset>.<output>`.
#  - `except((a), (b), (c))` means (a EXCEPT b) EXCEPT c - subtract left to right.
#    `intersect(...)` keeps rows present in EVERY arm (order does not matter).
#  - Outputs are DISTINCT rows: aggregate them directly (`count(x)`) for "how many
#    unique combinations" - no extra dedup step needed.
""",
    ),
    SyntaxExample(
        name="scoped-join",
        title="Blend two models in one query with a scoped subset/union/equal join",
        summary="blending a second fact model or rowset into one query",
        body="""\
# A query-scoped `join` blends a second model into ONE select without editing the
# model files (the query-local equivalent of `merge`). A join DECLARES how the
# two keys' value domains relate - it never drops rows (rendering is always
# row-preserving; restrict rows with explicit `is not null` filters):
#   subset join a = b  -> declares a's values are contained in b's (a is the
#                         narrow side, b superset, all values in a in b)
#   union  join a = b  -> neither domain contains the other; the key coalesces
#                         and unmatched rows from EITHER side are kept
#   equal  join a = b  -> ONE domain: a is an alias of b, every value on either
#                         side is on the other (`merge a into b` scoped to this
#                         query); the join renders inner. Two rowsets ranking
#                         the same rows two ways pair this way.
# `merge subset|union|equal a = b;` declares the same relation for every query
# in the file.
# Place the clause(s) RIGHT AFTER the `select` list (the SQL-like spot).
import enrollments as enroll;
import students as students;

# (1) SINGLE-KEY blend: bring students onto enrollments by the shared student
# key. Enrollment student ids are a SUBSET of all student ids, so declare that;
# majors with no enrollments are preserved with a NULL count.
select
    students.major,
    count(enroll.id) as enrollments,
subset join enroll.student_id = students.id
order by enrollments desc nulls first
limit 100;

# The select plus its join clause(s) is ONE statement, so it must end with `;`
# even when no `order by`/`limit` follows the join - a quick probe that stops
# right after the join clause still needs the terminator:
select
    students.major,
    count(enroll.id) as enrollments,
subset join enroll.student_id = students.id;

# ---------------------------------------------------------------------------
# (2) MULTI-KEY blend - JOIN ON THE FULL GRAIN. When facts share a COMPOSITE
# grain, write ONE join clause per key. `trilogy explore` shows each fact's grain
# as `@<k1, k2>` (e.g. a sales/returns fact keyed `@<department, course>`);
# matching only ONE key fans out and DOUBLE-COUNTS. Two rowsets, joined on both
# of their shared keys:
rowset completed_by <- where enroll.completed = true
    select enroll.department as dept, enroll.course as course, count(enroll.id) as completed_cnt;
rowset incomplete_by <- where enroll.completed = false
    select enroll.department as dept, enroll.course as course, count(enroll.id) as incomplete_cnt;
rowset null_completed <- where enroll.completed is null
    select enroll.department as dept, enroll.course as course, count(enroll.id) as null_completed_cnt;

select
    completed_by.dept,
    completed_by.course,
    completed_by.completed_cnt,
    incomplete_by.incomplete_cnt,
    null_completed.null_completed_cnt,
union join completed_by.dept = incomplete_by.dept = null_completed.dept
union join completed_by.course = incomplete_by.course = null_completed.course
order by completed_by.dept asc nulls first
limit 100;

# ---------------------------------------------------------------------------
# (3) SELF-PAIR across two periods/sets (period-over-period) - a useful shape
# for "this year vs last year": build one rowset per period (each aggregated to
# the SAME keys), filter to restrict to output to one side or the other
# in having clause.

rowset y2020 <- where enroll.year = 2020 select enroll.department as dept, count(enroll.id) as cnt;
rowset y2021 <- where enroll.year = 2021 select enroll.department as dept, count(enroll.id) as cnt;

select
    y2020.dept,
    y2020.cnt as cnt_2020,
    y2021.cnt as cnt_2021,
    y2021.cnt - y2020.cnt as yoy_diff,
union join y2020.dept = y2021.dept
having y2021.cnt is not null
order by yoy_diff desc nulls first
limit 100;

# ---------------------------------------------------------------------------
# (4) EXPRESSION join keys - a key may be ANY expression (arithmetic, an
# aggregate, a window), not just a bare field. Here each year is matched to the
# PRIOR year by joining on an OFFSET key (`prev_year.yr + 1`), so the prior
# year's count lands on the current row without a self-merge. Only `=` equality
# is supported (a key below comparison level - wrap a comparison in parens).
rowset cur_year  <- select enroll.year as yr, count(enroll.id) as cnt;
rowset prev_year <- select enroll.year as yr, count(enroll.id) as cnt;

select
    cur_year.yr,
    cur_year.cnt as this_year,
    prev_year.cnt as prior_year,
union join cur_year.yr = prev_year.yr + 1
order by cur_year.yr asc
limit 100;

# NOTES:
#  - JOIN ON THE FULL GRAIN: one `join` clause per key in the two facts' shared
#    `@<...>` grain. Under-joining (one key of a multi-key grain) can cause
#    duplication. Chain `= c` to also pull a base key into the join
#    group so its properties stay reachable (`union join a.k = b.k = base.k`).
#  - Stacked clauses of the SAME type can share one prefix via `and`:
#    `union join a.k1 = b.k1 and a.k2 = b.k2` == two stacked `union join` clauses.
#    `and` joins distinct KEY-EQUALITY groups (not filters); `= c` chains keys into
#    ONE group - both compose: `union join a.k = b.k = base.k and a.k2 = b.k2`.
#    A COMMA never separates join groups (it is a select-list separator only):
#    `union join a.k1 = b.k1, a.k2 = b.k2` is an error - use `and`.
#  - Terminate the statement with `;` after the LAST clause, whatever that clause
#    is (join, `having`, `order by`, `limit`).
#  - A join key may be ANY expression (a computed/offset key, an aggregate, a
#    window), not only a bare field - see (4). Only `=` equality is supported.
#  - Joins NEVER drop rows: for an intersection (rows present in BOTH sides),
#    add explicit conditions - `where <side_a attr> is not null and <side_b
#    attr> is not null`. A one-sided `is not null` keeps the other side's
#    exclusive rows. Either spelling reads as "did this side match?": the
#    side's own JOIN KEY (`where a.k is not null`, tested per side even though
#    the projected key is the coalesced group axis) or any of its measures /
#    attributes (`where a.cnt is not null`). Same in `having`.
#  - `left`/`full`/`inner`/`right`/`cross join` are NOT valid query-scoped joins
#    (they error) - only `subset`/`union`/`equal`. Map an old `left join a = b` to
#    `subset join b = a` (swap operands) and `full join a = b` to
#    `union join a = b`. A union key-group must be ALL union (can't mix with
#    subset on the SAME key; `union join a = b = c` chains one union group);
""",
    ),
    SyntaxExample(
        name="existence-anti-join",
        title="Existence / anti-join across models",
        summary=("keeping or excluding rows by whether a key matches another model"),
        body="""\
# `in` / `not in` against another model's key is the semi-join / anti-join
# idiom - no manual JOIN. Use it instead of `count(...) is null` hacks.
# Membership is IDENTITY matching and total: NULL matches NULL, the result is
# never NULL, and `not in` is the EXACT complement of `in` - a NULL in the set
# does not empty an anti-join (no SQL NOT-IN footgun), and NULL-keyed rows land
# in exactly one of the two sides. For strict SQL parity, filter NULLs
# explicitly (`where key is not null and key in other.key`).
import students as students;
import enrollments as enroll;

# semi-join: majors with at least one student enrolled in 'Biology 101'
auto bio_students <- enroll.student_id ? enroll.course = 'Biology 101';
where students.id in bio_students
select students.major, count(students.id) as enrolled_students;

# anti-join: students who never enrolled in ANY course
where students.id not in enroll.student_id
select students.major, count(students.id) as never_enrolled;

# NULLABLE FLAG: a flag that is true only when a match exists and NULL otherwise
# (e.g. `enroll.completed` set only for graded rows) needs `is null` for the
# "never matched" case - `not flag` evaluates NULL→dropped, losing those rows.
where enroll.completed is null
select enroll.student_id;

# COMPOSITE (multi-column) membership: to test a MULTI-PART key against a set,
# wrap both sides in matching tuples - `(a, b) in (set.a, set.b)`. This matches
# ROW-WISE (the whole tuple must appear as one row of the set), so it is NOT the
# same as `a in set.a and b in set.b`, which matches the parts independently and
# lets unrelated cross-pairs through. Build the set as a `rowset` selecting the
# key columns, then test the tuple with `in` / `not in`. Prefer this over
# concatenating the parts into a single string key.
rowset multi_course_pairs <- select
    enroll.department as dept,
    enroll.course as course,
having count(distinct(enroll.year)) > 1;      # (dept, course) offered in >1 year

where (enroll.department, enroll.course)
    in (multi_course_pairs.dept, multi_course_pairs.course)
select enroll.student_id, count(enroll.id) as enrollments;
""",
    ),
    SyntaxExample(
        name="set-intersect-difference",
        title="Set intersection / difference on a multi-column key (presence per group)",
        summary=(
            "count tuples present in / absent from other groups via per-group "
            "presence flags - the multi-column INTERSECT/EXCEPT idiom"
        ),
        body="""\
# To intersect or difference rows on a MULTI-COLUMN key (the SQL INTERSECT /
# EXCEPT of several columns), group by the full key tuple and build a presence
# flag per set with `sum(case when <set> then 1 else 0 end)`. Grouping keeps
# NULL key parts as their own group (correct INTERSECT/EXCEPT semantics).
# (Avoid concatenating nullable fields into a single key: `||` over a NULL
# yields NULL, and `concat()`/`concat_ws()` skip NULLs, which conflates
# distinct tuples - tuple grouping handles NULL parts correctly.)
import enrollments as enroll;

# Presence of each (student_id, course) tuple among completed vs open enrollments.
auto in_completed <- sum(case when enroll.completed = true then 1 else 0 end)
    by enroll.student_id, enroll.course;
auto in_open <- sum(case when enroll.completed = false then 1 else 0 end)
    by enroll.student_id, enroll.course;

select
    # intersection: tuples appearing in BOTH sets
    sum(case when in_completed > 0 and in_open > 0 then 1 else 0 end) as in_both,
    # difference: tuples completed but never open (completed EXCEPT open)
    sum(case when in_completed > 0 and in_open = 0 then 1 else 0 end) as completed_only,
;
""",
    ),
    SyntaxExample(
        name="dedup-before-aggregate",
        title="Deduplicate identical rows before aggregating (UNION DISTINCT)",
        summary=(
            "a `rowset <- select <cols>` collapses identical tuples to one row "
            "(SELECT-grain group by) before a downstream sum - the `distinct`/UNION substitute"
        ),
        body="""\
# `distinct` and UNION are not available. To collapse identical tuples to one
# row BEFORE aggregating (so duplicates don't double-count), materialize the
# tuple in a `rowset <- select <cols>`: a rowset select groups at its own grain,
# emitting one row per distinct tuple. Then aggregate over the rowset's columns.
#  - ALIAS every rowset column you reference downstream with `as`. Without `as`,
#    the column keeps its FULL source path under the rowset name - `select
#    sales.item.brand_id` is reachable as `rs.sales.item.brand_id`, NOT
#    `rs.brand_id`. `as brand_id` makes it `rs.brand_id`.
import enrollments as enroll;

# Collapse repeat (student, course) enrollments to one row each (a student who
# took a course in multiple years counts once).
rowset unique_sc <- select
    enroll.student_id as sid,
    enroll.course as course,
;

# Count over the deduplicated rows - identical (student, course) pairs counted once.
select
    unique_sc.course,
    count(unique_sc.sid) as distinct_students,
order by unique_sc.course asc;
""",
    ),
    SyntaxExample(
        name="rollup",
        title="Subtotals + grand total in one pass with `select *rollup((select …), keys)`",
        summary="subtotals and a grand total in one pass, and labeling the levels",
        body="""\
# `rollup((select ...), d1, d2)` wraps a WHOLE select - in its own parentheses -
# and lists the keys after it. `select *rollup(...)` runs it: the `*` spreads the
# call's columns into the result. It computes the inner select at MULTIPLE grain
# levels in one pass - the grouping sets (d1, d2), (d1), () - i.e. per-(d1,d2)
# leaf rows, a subtotal per d1, and a grand total. It applies to EVERY aggregate
# in the inner select, so all measures share one consistent grouping.
#   select *cube((select ...), d1, d2);                       every key combination
#   select *grouping_sets((select ...), (d1, d2), (d1), ());  exactly these sets; () = grand total
# There is NO `by rollup (...)` clause - the call is the only form.
import enrollments as enroll;

# `grouping(d)` = 1 when d is ROLLED UP on a row (a subtotal/grand-total row), 0 on
# a leaf - use it to LABEL those rows: the rolled-up dimension is otherwise NULL
# and would collide with any genuine NULL in the data.
select *rollup((
    select
        case when grouping(enroll.department) = 1 then 'ALL DEPARTMENTS'
             else enroll.department end as department,
        case when grouping(enroll.course) = 1 then 'all courses'
             else enroll.course end as course,
        sum(enroll.credits) as total_credits
), enroll.department, enroll.course)
having total_credits > 0
order by department asc nulls first, course asc nulls first
limit 100;

# To keep working with the rolled rows (filter a level, rank, join), NAME the call
# and read its columns through the name, like any rowset:
with rolled as rollup((
    select
        enroll.department,
        sum(enroll.credits) as total_credits,
        grouping(enroll.department) as is_total
), enroll.department);

select rolled.department, rolled.total_credits
where rolled.is_total = 0
order by rolled.total_credits desc
limit 5;

# ---------------------------------------------------------------------------
# NOTES:
#  - SHAPE: `select *rollup(` + `(select ...)` + `, key1, key2` + `)` + clauses + `;`.
#    The inner select keeps its own parentheses; the keys are the fields to roll up,
#    in hierarchy order, written as they are inside the inner select
#    (`enroll.department`, or a select alias). Without the `*` it is not a query.
#  - WHERE GOES INSIDE, THE REST FOLLOWS THE CALL: a `where` on input rows is written
#    inside the inner select (BEFORE the rollup); `having`, `order by` and `limit`
#    come after the closing `)` and apply to the rolled-up rows. The HAVING filters
#    EVERY grouping level - subtotal and grand-total rows too. They refer to the
#    inner select's column names.
#  - A NAMED call (`with rolled as rollup(...);`) takes NO clauses after it and no
#    `*`; filter and sort in the select that reads it.
#  - SORT: use EXACTLY the sort the question asks for. Rollup rows are ordinary rows
#    and sort with everything else (their rolled-up dimensions are NULL, hence
#    `nulls first`/`nulls last` decides where they land). Sorting by LEVEL is OPTIONAL
#    and only when you actually want leaves/subtotals/totals grouped together: ORDER BY
#    cannot compute a fresh aggregate, so PROJECT the level (`grouping(a) + grouping(b)`)
#    as a HIDDEN (`--`) column and sort by its alias:
#        --grouping(enroll.department) + grouping(enroll.course) as _level
#        order by _level asc, department asc nulls first
#    Do NOT add `_level` to a sort the question already specified - a leading sort key
#    changes WHICH rows survive a `limit`, so it can silently drop the totals.
#  - COMPOSITE measures just work: `sum(a) - sum(b) as net` rolls up BOTH operands
#    to the same levels because the rollup covers the whole select.
#    To zero-fill a measure, wrap it: `coalesce(sum(a), 0) as a`.
#  - FILTER-BEFORE-ROLLUP vs `having`: a `having x > t` inside the rolled select filters
#    EVERY level AFTER the rollup, so the subtotal/total rows still AGGREGATE the
#    below-threshold leaves (they just aren't displayed). To keep only leaf groups meeting a
#    threshold and roll up JUST those survivors, filter the leaves in a rowset FIRST
#    (`with kept as select d1, d2, sum(x) as v having v > t;`), then roll up over it:
#    `select *rollup((select kept.d1, kept.d2, sum(kept.v) as v), kept.d1, kept.d2);`. `having` on
#    the rollup itself is the wrong tool when subtotals must exclude the filtered-out leaves.
""",
    ),
    SyntaxExample(
        name="rank-over-rollup",
        title="Rank within each rollup level (one window over the rollup)",
        summary=(
            "rank rollup subtotals/leaves with a SINGLE `rank(a,b) over (partition by "
            "level, parent ...)` - not separate ranks per level"
        ),
        body="""\
# When ranking the rows of a ROLLUP within each hierarchy level, use ONE
# multi-key window over the rollup output. `grouping()` gives the level; the
# window partitions by (level, parent) so leaves rank within their parent and
# subtotals rank among themselves - all in one pass. Do NOT write separate rank
# concepts per level (they mis-rank across the wrong row set). The aggregates and
# grouping() level concepts are plain - the `rollup(...)` call around the inner
# select stamps the grouping onto all of them.
import enrollments as enroll;

auto total <- count(enroll.id);
auto g_course <- grouping(enroll.course);
auto g_year <- grouping(enroll.year);
auto level <- g_course + g_year;   # 0 = leaf, 1 = course subtotal, 2 = grand total
auto parent <- case when g_year = 0 then enroll.course else null end;
auto rnk <- rank(enroll.course, enroll.year)
    over (partition by level, parent order by total desc);

select *rollup((
    select
        enroll.course,
        enroll.year,
        total,
        level,
        --parent,
        rnk
), enroll.course, enroll.year)
order by level desc nulls first, parent asc nulls first, rnk asc nulls first
limit 100;

# ---------------------------------------------------------------------------
# NOTE - a composite aggregate over a rollup (a difference/ratio of sums) needs
# NO special handling: `sum(profit) - sum(loss) as net` rolls up both operands
# to the same levels, because the rollup is a property of the whole select,
# not of one aggregate.
#
# NOTE - keep the rank INSIDE the rolled select, as above. A rank written over a
# NAMED rollup (`with r as rollup(...); select rank(r.a, r.b) over (...)`) ranks
# the distinct (r.a, r.b) tuples, and a subtotal row can share its displayed
# values with another row. If you must rank outside, project the level in the
# rolled select (`grouping_id(a, b) as lvl`) and pass it as a rank key too:
# `rank(r.a, r.b, r.lvl) over (...)`.
""",
    ),
    SyntaxExample(
        name="staged-membership",
        title="Stage a coarse-grain membership set, then filter a fine-grain query",
        summary=("filtering a fine-grain query by a set computed at a coarser grain"),
        body="""\
# When a query filters on a condition computed at a COARSER grain (e.g. "items
# sold in all 3 channels", "courses offered in more than one year"), compute that
# membership set in its own `rowset` and filter the fine-grain query with `in`.
# Staging keeps the coarse aggregate from entangling with the fine-grain
# aggregates (which otherwise re-aggregate / over-count).
import enrollments as enroll;

# Coarse stage: courses offered in more than one year.
rowset multi_year <- select
    enroll.course as course,
    --count(distinct(enroll.year)) as year_count,
having year_count > 1
;

# Fine stage: enrollments per course, only for those courses.
where enroll.course in multi_year.course
select
    enroll.course,
    count(enroll.id) as enrollments,
order by enrollments desc
limit 100;
""",
    ),
    SyntaxExample(
        name="correlated-exists-via-grouped-counts",
        title="Correlated EXISTS / NOT-EXISTS over rows of the SAME model",
        summary=(
            "translate `EXISTS other` / `NOT EXISTS other matching` over the same "
            "model into two `count(...) by <grain>` compared in `where` "
            "(`> 1` = another exists, `= 1` = no other matches) - pin the correlation grain with `by`"
        ),
        body="""\
# A self-referential EXISTS / NOT-EXISTS (e.g. "the ONLY enrollee who completed
# a course that had more than one enrollee") becomes TWO filtered counts pinned
# to the correlation grain, compared in `where`:
#   count(k) by <grain> > 1            # EXISTS another row in the group
#   count(k ? cond) by <grain> = 1     # NOT EXISTS another row matching cond
#                                         (exactly one matches: the row itself)
# An aggregate condition in `where` groups by the SELECT grain unless pinned.
# When the correlation grain DIFFERS from the select grain - as here
# (correlate by course, select per student) - you MUST pin it with `by <grain>`;
# a bare `count(...) > 0` would group by the select grain and give wrong rows.
# SCOPE: the pin fixes only the GROUPS. A `where` aggregate always computes
# over ALL rows of the model; the other `where` predicates never narrow its
# input rows - exactly right for whole-table EXISTS checks like this one. If
# the aggregate should see only already-filtered rows, use `having` or stage
# it with `then where` (a stage's aggregates see only rows passing earlier
# stages).
import enrollments as enroll;

auto enrollees_per_course <- count(enroll.student_id) by enroll.course;
auto completers_per_course <- count(enroll.student_id ? enroll.completed = true) by enroll.course;

where
    enroll.completed = true
    and enrollees_per_course > 1     # the course had at least one OTHER enrollee
    and completers_per_course = 1    # and no OTHER enrollee completed it
select
    enroll.student_id,
    count(enroll.course) as sole_completions
order by sole_completions desc
limit 100;
""",
    ),
    SyntaxExample(
        name="recursive-rollup",
        title="Roll a hierarchy up to its roots with `recurse_edge`",
        summary=(
            "walk a parent pointer (folder tree, org chart, process tree) to the "
            "top of each chain with `recurse_edge(key, parent)`, then aggregate "
            "per root"
        ),
        body="""# `recurse_edge(child, parent)` follows a parent pointer to the top of its chain.
# For each row it returns the ROOT reached from that row (the row itself when its
# parent is null), so grouping by it rolls every descendant up to its root.
# Define it once as an `auto` concept in the model; queries then use it like any
# other field.
key folder_id int;
property folder_id.parent_id int?; # null at a top-level folder
property folder_id.name string;
property folder_id.size_bytes int;
auto root_folder_id <- recurse_edge(folder_id, parent_id);

datasource folders (folder_id: folder_id, parent_id: parent_id, name: name, size_bytes: size_bytes)
grain (folder_id)
query '''
select 1 as folder_id, null as parent_id, 'home' as name, 10 as size_bytes
union all select 2, 1, 'docs', 200
union all select 3, 2, 'drafts', 50
union all select 4, null, 'tmp', 5
union all select 5, 4, 'cache', 900
''';

# each top-level folder with everything below it
select
    root_folder_id,
    count(folder_id) as folders,
    sum(size_bytes) as total_bytes
order by total_bytes desc;

# ---------------------------------------------------------------------------
# NOTES:
#  - The argument ORDER matters: the key first, then its parent pointer.
#  - A null parent ends the walk, and so does a parent with no row of its own;
#    the value is the last row reached. Stop a walk early by nulling the parent
#    in the data (e.g. at a boundary you do not want to roll across).
#  - To show the ROOT's own attributes (its name) next to the rollup, import the
#    model a second time under another name and merge the recursive concept into
#    its key: `import folders as root; merge root_folder_id into root.folder_id;`
#    then `select root.name, sum(size_bytes) ...`.
""",
    ),
]

SYNTAX_EXAMPLES: dict[str, SyntaxExample] = {e.name: e for e in _EXAMPLES}


def example_headers() -> str:
    """Compact `- name - summary` list embedded in the syntax reference."""
    return "\n".join(f"- `{e.name}` - {e.summary}" for e in _EXAMPLES)


def example_index() -> str:
    """Standalone listing for the CLI (headers + how to fetch a full example)."""
    return (
        "Available Trilogy syntax examples - print one with "
        "`trilogy agent-info syntax example <name>`:\n\n" + example_headers()
    )


def render_example(name: str) -> str | None:
    """Full example body for ``name``, or None if there is no such example."""
    example = SYNTAX_EXAMPLES.get(name)
    if example is None:
        return None
    return f"# {example.title}\n\n{example.body.strip()}\n"


def available_names() -> list[str]:
    return [e.name for e in _EXAMPLES]
