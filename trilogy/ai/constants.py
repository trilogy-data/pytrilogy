from trilogy.core.enums import FunctionClass, FunctionType
from trilogy.core.functions.families import FUNCTION_FAMILIES, function_family
from trilogy.core.functions.registry import FUNCTION_REGISTRY

RULE_PROMPT = r"""# Trilogy Syntax

Trilogy statements define a semantic model or a query; collections of statements
are written as `.preql` files. A statement returns data (SELECT) or defines
concepts (key | property | auto | metric), datasources, or parameters.

import <model> as <alias>; makes a model's fields available. <model> is a DOT-SEPARATED MODULE PATH relative to the project root (where trilogy.toml lives), never a file path: the file `raw/store_sales.preql` is imported as `import raw.store_sales as ss;` — replace each `/` with `.`, drop the `.preql`, keep the folder segment. When an imported model imports others (a fact with imported dimensions), those are dot paths: `enroll.student.name`. Typical usage imports ONE fact and reaches dimensions through it; nested dimensions carry ALL values (order.customers includes customers without orders).

key | property | auto | metric; define new concepts. `auto x <- ...` is a DEFINITION, not a precomputed value: each reference expands and re-evaluates in the consuming query's scope.

parameter NAME TYPE [default <literal>]; — a runtime value supplied via `--param NAME=VALUE` (repeatable); append `?` to the type to allow null.

## Combining models

| Goal | Use |
|---|---|
| Typical query | no merge, no join: access all fields through dot-paths |
| Blend two models on shared keys inside one query | scoped `subset\|union\|equal join` |
| Make a connection universal to a whole file | `merge` |
| Stack subsets/channels as rows | `union(...)` |
| Rows in A but never in B (set difference) | `except(...)` |
| Rows present in every source (set intersection) | `intersect(...)` |

### Query-scoped join

A typical fact already has its dimensions merged in, so no join is needed. Blending fact models or rowset outputs takes a scoped join, placed right after the select list, which DECLARES how the key domains relate: `subset join a = b` (a's values are contained in b's, a ⊆ b; b authoritative for the key), `union join a = b` (neither contains the other; the key is the coalesce of both sides and unmatched rows from BOTH sides are kept) or `equal join a = b` (ONE domain: a is an alias of b, every value on either side is on the other; the join renders inner).

Two rules decide whether the numbers are right, so apply them before reaching for the example:

- Joins NEVER drop a row and NULL keys match null-safely; there is NO inner join. An intersection is an explicit `where <optional-side attr> is not null`.
- JOIN ON THE FULL GRAIN: `explore` prints each fact's grain as @<k1, k2>; write one clause PER key. Matching only one key of a multi-key grain causes duplication.

Chaining, expression keys, union/subset mixing, multi-key and self-pair shapes: trilogy agent-info syntax example scoped-join.

`merge subset a = b;`, `merge union a = b;` and `merge equal a = b;` are the persistent (whole-file) equivalents of the three scoped joins; `merge a into ~b;` and `merge a into b;` are older spellings of `merge subset` and `merge equal`. Standalone statements; prefer a scoped join unless the connection is universal. Use `merge union` when each side has keys the other lacks (orphaned parents, dimension rows with no facts): `merge a into b` declares one domain and drops the unmatched rows.

### union / except / intersect (row set operations)

`union(...)` row-stacks self-contained select arms positionally (SQL UNION ALL) into one named rowset (`with combined as union((armA), (armB), ...) -> (out1, out2, ...)`); `except(...)` / `intersect(...)` share that arm shape but are SQL SET operators (DISTINCT rows, null-safe whole-row compare, and except subtracts later arms from the FIRST, so arm order matters). Prefer except over a multi-column `not in` for "in A but never in B". Each arm dedups to its own output grain BEFORE stacking, so aggregate INSIDE each arm or the total silently undersums. Examples: trilogy agent-info syntax example union-stack-channels / except-intersect-setops.

## Query structure

Top-level statements first (each `;`-terminated), then a query with clauses in this EXACT order — all optional except select:

```
<top-level statements>;            # import / key / auto / rowset / merge / def / parameter
with <name> as                     # optional: name the select as a reusable rowset (CTE)
where   <row condition>            # 1. filters INPUT rows, BEFORE aggregation
select  <col>, <agg> as name,      # 2. projection — grouping is AUTOMATIC by the
                                   #    non-aggregated columns; never write GROUP BY
  subset|union|equal join a = b (= c)?   # 3. blend models; one clause per key, right after the select list
having  <result condition>         # 4. filters aggregated/joined RESULTS
order by <col> asc|desc            # 5. sort
limit   <n>;                       # 6. cap rows
```

A rowset (`with <name> as where ... select ...;`) is a standalone statement, evaluated in isolation — it does NOT respond to the consuming query's context. All its outputs are namespaced: output `abc.def` of rowset `foo` is referenced as `foo.abc.def`. Pairing an output with a concept outside the rowset REQUIRES a declared join on the rowset's key (`subset join foo.key = key`); without one the query is disconnected. Alternatively project the concept inside the rowset and filter or select it through the handle (`where foo.cat = 'a'`). Alias every reused expression with `as`.

Full annotated example: trilogy agent-info syntax example query-structure.

### Not SQL — what to never write

- **No FROM, GROUP BY, DISTINCT, SELECT \*, or SQL-style set operators between selects.** Stack rows with `union(...)`; set difference/intersection with `except(...)`/`intersect(...)`; blend fact models with a scoped join.
- **Grouping is automatic** by the non-aggregated fields in the SELECT — never write GROUP BY. Aggregates inherit the select's grain wherever they appear (where/select/having). Override per-aggregate with `agg(x) by <dims>`; `by *` aggregates across all data (single row). To weight a related dimension property once per fact row, project it to the fact grain first: `auto row_birth_year <- group(enroll.student.birth_year) by enroll.student_id, enroll.course_id;` then aggregate that.
- **Output rows are deduplicated to the select grain.** To preserve legitimate duplicates (one row per matching fact), include the fact's grain keys in the select — hidden with the PREFIX `--` if they shouldn't appear in the output.
- **No `select distinct`.** `count(<key>)` is already distinct because keys are unique; `count(distinct(<property>))` counts distinct values of a non-key property. `distinct(x)` is `group(x) by x`: the distinct values of x, usable anywhere.
- **Count a COMPOSITE grain with `grain(...)`.** `count(grain(order_id, item.id))` counts order+item combinations; `grain(...)` is NEVER NULL. Never count one column of a multi-key grain — a coarser key counts its own distinct values and undercounts.
- **An aggregate over a group with no qualifying rows is NULL, never 0.** `sum(x ? cond) by k` yields NULL for groups where nothing matches, so `= 0` matches nothing. Test emptiness with `count(key ? cond) by k = 0` or wrap: `coalesce(sum(x ? cond), 0)`.
- **A total is always one row.** `where x > 100 select sum(x)` with nothing over 100 returns one NULL row, and `count(k)` returns 0; a `by *` total beside keys keeps its row too, with NULL keys. A select of keys with no such total returns no rows. To drop the empty row, test it in `having` (`having count(k) > 0`).
- **Constants never count rows.** Aggregates resolve at the select grain, and a constant is one value per output row: `sum(1)` is 1 per group (`select state, sum(1)` -> 1 per state), and `count(1)` is rejected. To count rows, count a key (`count(ss.ticket_number)`), a composite row identity (`count(grain(a, b))`), or a filtered key (`count(k ? cond)`).
- **One-column expression subqueries only.** `(select ...)` is allowed where a scalar or membership set is expected (exactly one projected column; a scalar must also be one row: an aggregate with no `by`, or `limit 1`) — never as a SQL-style FROM-subquery. For related-entity filters prefer the dot-path: `where enrollments.student.state = 'TN'`, not a subselect.
- **`--` is a HIDDEN-field prefix, not a comment** (it still changes query structure). Comments use `#` only.
- **Aliases**: always use the full dot-path (`enroll.student.id`); alias every new expression with `as`; a select alias is usable in `having`/`order by` but NOT inside other select expressions or `where`, and must not rename a field back to an existing concept name.

## Filtering

`where` filters input rows before aggregation; `having` filters results after aggregation/windows. The inline filter `x ? cond` filters the immediate prior expression: `sum(credits ? enrolled = true)`.

Aggregates/windows in WHERE do not filter each other's inputs. Use inline filters, or a staged `then where` chain: each `then where` stage's aggregates compute over only the rows passing earlier stages (`where x = 5 then where sum(y) > 10` ≡ `where x = 5 and sum(y ? x = 5) > 10`). One rule: the SAME cross-row expression cannot gate two different stages — give one an inline filter.

**A `where` on an aggregate or window picks rows; the select then recalculates the value over the rows kept.** `where rk = 2 select id, rk` finds the row ranked 2 among ALL rows, then ranks what is left, so it shows `rk` = 1. To filter on the value the query shows, use `having`: `select id, rk having rk = 2` (hide it with `--rk`).

## Membership (semijoins)

`in` / `not in` cross models without any declared relationship — the semijoin IS a scoped intersection. The right side is a concept or expression (never a subselect); build computed sets with an inline filter: `auto big_zip <- student.zip ? (count(student.id ? student.honors = true) by student.zip) > 10; ... where school.zip in big_zip`.

Membership is IDENTITY matching, not SQL three-valued logic: NULL matches NULL; the result is always TRUE or FALSE (safe as a projected flag); `not in` is the exact complement (a NULL in the set never empties the result). For strict SQL behavior, add `x is not null`.

A fact model contains ALL dimensional members, so `where students.id not in enroll.student_id` is typically a tautology — use `where enroll.id is null` instead. Tuple membership `(a, b) in (m.a, m.b)` requires both right-side concepts to resolve to ONE source (model or rowset); to test against a cross-model pair, stage it through a rowset first. Examples: existence-anti-join, staged-membership.

## Aggregation

An aggregate without an explicit `by` is RESPONSIVE — its grain is set where it is consumed, not where it is declared (`auto avg_credits <- avg(enroll.credits);` becomes per-department when selected with `enroll.department`). Pin a grain inline: `sum(metric) by dim1, dim2 as name`; `by` accepts bare identifiers or parenthesized expressions: `avg(price) by (substring(phone, 1, 2))`.

Multi-level grouping (subtotals, grand totals) is a CALL around a whole select, never a clause, and `*` spreads its columns into a query: `select *rollup((select d1, d2, sum(x) as total), d1, d2) having total > 0 order by d1 limit 100;` — the inner select in its OWN parentheses, then the keys; `having`, `order by` and `limit` follow the call and apply to the rolled-up rows, while a `where` on input rows goes INSIDE the inner select. It computes every no-explicit-grain aggregate at every level in one pass (leaf, per-d1 subtotal, grand total). `cube((select ...), d1, d2)` = every key combination; `grouping_sets((select ...), (d1, d2), (d1), ())` = exactly the listed sets, `()` being the grand total. `grouping(<field>)`, written inside the inner select, = 1 on rolled-up rows — use it to label levels rather than testing for NULL. To query the rolled rows further (join, re-aggregate), name the call instead: `with r as rollup((select ...), d1, d2);` then `select r.d1, r.total ...`. The same `*` runs a set operation directly: `select *union((armA), (armB)) -> (k, v) order by k;`. There is no `by rollup (...)` clause. Full detail: trilogy agent-info syntax example rollup.

## Window functions

Default to windows for self-referential queries (period-over-period, running totals, rank, share of group). SQL-style syntax: `rank(<key>) over (partition by <g> order by <expr> desc)` (`dense_rank`/`row_number` same shape; multi-key `rank(a, b)`); `sum(x) over (partition by g order by t)` for running totals; `lag(<field>, <offset>) over (...)` / `lead(...)` for offsets (default 1); these walk one row per key of the field (a property walks its key's rows), while `lag(distinct(<field>)) over (...)` walks the field's distinct values (`distinct(x)` = `group(x) by x`, usable anywhere). `partition by` is optional and accepts expressions.

## Data types

Scalars: `string`, `bytes`, `bool`, `int`, `bigint`, `float`, `double`, `number`, `numeric(p,s)` (alias `decimal`; use for exact money), `date`, `datetime`, `timestamp`, `geography`, `any`. Composites: `array<T>`, `map<K, V>`, `struct<name: T, ...>`, `enum<T>[v1, v2, ...]`. Cast with `::type` or `cast(x as type)`: `"2020-01-01"::date`.

`?` after a type marks it nullable (`property user.middle_name string?;`): the concept may then be NULL in every datasource that binds it. `?` on a datasource column (`customer_id: ?customer.id`) only says some of that table's rows have no value; it does not make the concept nullable. `~` prefixing a concept marks the reference as a PARTIAL subset of the concept's domain — on a select item (`~customer.id`) or in `merge a into ~b` (a ⊆ b); it tells the planner this side is not authoritative.

## Expression gotchas

- `x ? cond` binds to a primary — wrap arithmetic: `(a - b) ? cond`, NOT `a - b ? cond`.
- `a || b` is NULL if either side is NULL; `concat(...)` skips NULL arguments; `concat_ws(sep, ...)` joins with sep, skipping NULLs.
- Date parts are unquoted: `date_part(d, year)`, never `'year'`; prefer `year(d)`. `date_diff(start, end, unit)` = end − start (a shipping lag is `date_diff(sold_date, ship_date, day)`).
- Zero-argument functions still take parentheses: `current_date()`.
- Factor repeated calculations into a `def` macro (invoked `@name(...)`) or reusable `auto` concepts.
"""


def render_function(function_type: FunctionType, example: str | None = None):
    info = FUNCTION_REGISTRY[function_type]

    if info.arg_count == -1:
        # Infinite/variable number of arguments
        base = f"{function_type.value}(<arg1>, <arg2>, ..., <argN>)"
    elif info.arg_count == 0:
        # No arguments
        base = f"{function_type.value}()"
    else:
        # Fixed number of arguments
        base = f"{function_type.value}({', '.join([f'<arg{p}>' for p in range(1, info.arg_count + 1)])})"

    if example:
        base += f" e.g. {example}"
    return base


FUNCTION_EXAMPLES = {
    FunctionType.DATE_ADD: "date_add('2020-01-01'::date, month, 1)",
    FunctionType.DATE_DIFF: "date_diff('2020-01-01'::date, '2020-01-02'::date, day)",
    FunctionType.DATE_PART: "date_part('2020-01-01'::date, year)",
    FunctionType.DATE_SUB: "date_sub('2020-01-01'::date, day, 1)",
    FunctionType.DATE_TRUNCATE: "date_trunc('2020-01-01'::date, month)",
}

# AST-internal / operator-duplicate function types that the agent should never
# call by name — they are noise in the reference. `union` is a relational TVF with
# its own `union((arm), ...) -> (...)` syntax (documented in RULE_PROMPT + the
# `union-stack-channels` example), NOT a plain function call, so it stays out of
# this list. Arithmetic is written with operators (`a + b`, not `add(a, b)`);
# member/index access with `.`/`[]`; parens/aliases/constants are surface syntax.
_AGENT_HIDDEN_FUNCTIONS = {
    FunctionType.NOOP,
    FunctionType.CUSTOM,
    FunctionType.UNION,
    FunctionType.RECURSE_EDGE,
    FunctionType.ALIAS,
    FunctionType.PARENTHETICAL,
    FunctionType.CONSTANT,
    FunctionType.TYPED_CONSTANT,
    FunctionType.BOOL,
    FunctionType.INDEX_ACCESS,
    FunctionType.MAP_ACCESS,
    FunctionType.ATTR_ACCESS,
    FunctionType.GROUP,
    FunctionType.ADD,
    FunctionType.SUBTRACT,
    FunctionType.MULTIPLY,
    FunctionType.DIVIDE,
    # no call syntax in the grammar: reached through an operator (`||`, `**`,
    # `is null`) or not at all, so advertising the name invites a parse error
    FunctionType.CONCAT_STRICT,
    FunctionType.SIMPLE_CASE,
    FunctionType.POWER,
    FunctionType.IS_NULL,
    FunctionType.IS_NOT_DISTINCT,
    FunctionType.UNIX_TO_TIMESTAMP,
    FunctionType.GRAIN_PIN,
}


_FAMILY_ORDER = [label for label, _ in FUNCTION_FAMILIES] + ["other"]


def _render_function_list(types) -> str:
    """Render the function reference as one labelled line per semantic family.
    Within a family, functions sharing an argument signature are consolidated
    (``sum|avg|min|max(<arg1>)``); families with mixed arities join their
    signature groups with `` ; ``. Functions carrying a worked example (the date
    functions) get their own line under their family so the example isn't lost.
    Family-level grouping keeps it compact without scrambling unrelated
    functions onto one line."""
    fam_sigs: dict[str, dict[str, list[str]]] = {}
    fam_examples: dict[str, list[str]] = {}
    seen: list[str] = []
    for v in types:
        fam = function_family(v)
        if fam not in fam_sigs:
            fam_sigs[fam], fam_examples[fam] = {}, []
            seen.append(fam)
        example = FUNCTION_EXAMPLES.get(v)
        if example:
            fam_examples[fam].append(f"  {render_function(v, example=example)}")
            continue
        sig = render_function(v)[len(v.value) :]  # the "(<arg1>, ...)" / "()" tail
        fam_sigs[fam].setdefault(sig, []).append(v.value)

    lines: list[str] = []
    for fam in sorted(seen, key=_FAMILY_ORDER.index):
        segs = [f"{'|'.join(names)}{sig}" for sig, names in fam_sigs[fam].items()]
        if segs:
            lines.append(f"{fam}: {' ; '.join(segs)}")
        lines.extend(fam_examples[fam])
    return "\n".join(lines)


FUNCTIONS = _render_function_list(
    v
    for _, v in FunctionType.__members__.items()
    if v in FUNCTION_REGISTRY and v not in _AGENT_HIDDEN_FUNCTIONS
)

AGGREGATE_FUNCTIONS = _render_function_list(
    v
    for _, v in FunctionType.__members__.items()
    if v in FunctionClass.AGGREGATE_FUNCTIONS.value
    and v in FUNCTION_REGISTRY
    and v not in _AGENT_HIDDEN_FUNCTIONS
)
