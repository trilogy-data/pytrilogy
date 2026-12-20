# Modeling concepts

A Trilogy model is built from three ideas:

1. **Keys** define a domain, alone or in combination.
2. **Properties** hang off a domain's keys.
3. **Domains** are bounded sets of facts: a property has a value only where its
   keys exist.

Take customers and orders. A customer's address and name are properties of
`customer.id`. An order's ship date, product and destination are properties of
`order.id`.

A derived concept belongs to the domain of the keys it reads. This one is a
property of `order.id` too, whether the model declares it there or Trilogy
infers it:

```
auto is_shipped <- case when ship_date is not null then true else false end;
```

## Domains decide what NULL means

When a query is resolved, the domains of its outputs decide what each row is,
which matters most for NULLs. Suppose not every customer has an order:

```
select
    customer.id,
    ship_date,
    is_shipped,
    case when ship_date is not null then true else false end as is_shipped_two;
```

The customer with no order gets NULL for `ship_date`, and `false` for both
`is_shipped` and `is_shipped_two`: a CASE with an ELSE (or a `coalesce`)
absorbs NULL, so it is evaluated on the select's own row, where the missing
order reads as NULL and the ELSE fires (`docs/grain_pin.md`). A NULL-propagating
expression (`upper(ship_date)`, `ship_date is null` alone) stays NULL there.

The invariant is still that **a query returns the same rows whether a derived
property is computed or stored**, but a column stored at the order grain only
answers selects whose rows its orders cover. Read through the join, it would
give NULL on the padded row while the pinned value is `false`, and no single
value satisfies both (`formal/Trilogy/Domain.lean`,
`pin_contradicts_stored_reading`). So a pinned select computes the expression
and never reads the column.

The pin depends only on the select's keys: an order-grain output beside it
(`select customer.id, is_shipped, ship_date`) adds the order key, which the
reads already cover, so the customer without an order keeps `false`
(`Pin.projection_invariant`).

## Two places to write `?`

Whether NULL is in a concept's range is the concept's to say, once:

```
key region string?;          # NULL is a region
key customer_id int;         # no customer is NULL
```

A concept that declares `?` has NULL in its domain: `region string?` over
`east` and `west` is the three members `east`, `west` and NULL, by the
declaration and whatever any table holds. A join on it pairs NULL with NULL
(`is not distinct from`), and that is the only difference from a concrete
member. A binding that claims the whole domain claims the NULL member too, a
dimension's key column included; a table without it holds a subset and binds
`~`. So a nullable key plans as a non-null one does: a fact beside its
dimension is a LEFT join from the fact, and two complete bindings join INNER.

A datasource binding says two other things, both about its own rows. `~`
says the rows hold a subset of the concept's members. `?` says some rows hold
none: `?customer_id` on a fact of sales with guest checkouts is complete (every
customer buys) and still has rows naming no customer; `~?customer_id` is a
subset with such rows. Neither widens the concept: `customer_id` stays
non-null, and so does the customer dimension's key, which is what lets the
planner join a fact to it with plain `=` and narrow an outer join to it.

Rows that name no member are still one group per key. With `returns` and
`payments` both binding `?customer_id`,

```
select customer_id, sum(returns.amount) as returned, sum(payments.amount) as paid;
```

gives one row per customer and one row for the returns and payments that name
none, as it would if both facts were one table: a select has one row per value
of its grain, and grouping the stored result again could not keep two NULL
rows apart.

## Windows run over their operand's rows

`lag`/`lead` read the rows their operand lives on. A property brings its keys
into that row stream, wherever it appears in the window, so
`lag(species) over (order by dominance_rank)` walks one row per tree (species
is a property of `tree_id`), and tied `dominance_rank` values stay separate
rows. A partition or order field the stream already carries adds nothing;
any other field brings its own keys.

To walk the distinct values of a property instead, wrap the operand in
`distinct(...)`. `distinct(species)` is sugar for `group(species) by species`
anywhere an expression goes; here it makes the stream one row per species.

```
auto prev_species <- lag(distinct(species), 1) over (order by dominance_rank asc);
```

`order by` a property of `tree_id` (say `planted`) would still bring
`tree_id` back in, because one species has many planted years.

`rank` and `dense_rank` rank the distinct tuples of their
argument, partition and order fields, not the rows the argument lives on:
`rank(species) over (order by count(tree_id) by species desc)` ranks species,
and a select of `tree_id` beside it reads each tree's species' rank. The rank
is the same whatever else the select projects (`formal/Trilogy/Windows.lean`).
`row_number` has the same shape and numbers those tuples one apiece: over a
select's own output fields that is one number per output row. Order it by
something that tells the tuples apart, or ties fall in whatever order the
engine reads them.

## A list's elements, and `::unique`

`unnest(xs)` gives one row per element of a list. Grouping by an element
counts a parent row once in each group its list names, however often it names
it, so the group's answer is the answer filtered to it:

```
property species.native_ecoregions list<int>;
auto ecoregion <- unnest(native_ecoregions);

select ecoregion, count(tree_id) as trees;   # a tree listing [1, 1] counts once in 1
```

A list may repeat a value, so that grouping deduplicates each `(row, element)`
pair. When the model knows each list holds a value at most once, declare it
with the `unique` trait from `std.collection`, and the plan drops that dedup:

```
import std.collection;

property species.native_ecoregions list<int>::unique;
```

The trait is a claim about the data, like a grain: `trilogy validate` reports
any row whose list repeats an element, and a false claim over unchecked data
counts that row twice. It is a different promise from `unique property`, which
says a property's value is held by one key. A property of the element
(`biome` of an ecoregion) still deduplicates: two ecoregions share a biome
(`formal/Trilogy/Cover.lean`, `unique_list_pairs_are_distinct`).

## NULLs sort last

A bare `asc` or `desc` places NULLs last in both directions, on every
dialect; `nulls first` moves them to the front and `nulls last` is the bare
form. Engines disagree on an unplaced ORDER BY (SQLite, MySQL, SQL Server and
BigQuery put NULLs first under `asc`, Postgres and Snowflake under `desc`),
so those dialects render the placement explicitly, and `nulls auto` asks for
the engine's own placement. This matters beyond display order: a rank over a
nullable column numbers the NULL group by where it sorts.
