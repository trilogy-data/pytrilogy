# NULL-absorbing expressions take the select's grain

A derived concept is a function of its keys and is defined where every key is
present: `status <- case when delivery_date is not null then 'delivered' else
'in-transit' end`, keyed on the order, has no value for a customer with no order
(a `~customer_id` row). Nothing here changes that rule. What changes is WHICH keys
an expression read by a select is a function of: like a bare aggregate, a
NULL-absorbing expression takes the select's keys as inputs, so it is keyed on them
and the key-domain rule defines it on every row the select has.

## The rule

`coalesce(...)`, a `CASE ... ELSE ...` and a null test (`x is null`, `x is not
null`) take a value where their inputs are NULL, so where they are evaluated
decides what they say on a padded row. A select evaluates them on its own row,
the way a bare aggregate groups by the select's grain: the select's other keys
become implicit inputs.

```
select customer_id, status;          -- cat (no orders): 'in-transit'
select customer_id, coalesce(amount, 0) as a;   -- cat: 0
where amount is null select customer_id;        -- cat, and any NULL amount
select order_id, status;             -- unchanged: the expression's own grain
```

- **One address, one value per statement.** Grouping keys, a bare aggregate's
  inputs and the WHERE read the same pinned value, as they read the same bare
  aggregate: `where status = 'in-transit'` keeps cat, `count(status)` per customer
  counts cat's row, `sum(coalesce(amount, 0))` per customer gives cat 0. An inline
  expression pins like its named spelling, and a null test like the CASE that
  spells it, on a key as on a property: `where order_id is null select
  customer_id` is cat. `order_id is not null and amount is null` asks for an
  order whose amount is NULL.
- **No anchor, no pin.** `where amount is null select 1` over no orders keeps
  nothing, and `where order_id is null select order_id` makes up no order: a
  select with no other key has no row lacking the inputs
  (`formal/Trilogy/Population.lean`, `Pred.pinned`).
  Nor does an aggregate give one to a row naming none: over lines of which some
  name no supplier, `sum(coalesce(weight, 1))`, in total or per supplier,
  defaults the suppliers alone. The keyspace states the rows naming no member
  of a key (`Keyspace.unnamed_regions`), and grouping gives the aggregates of
  that key's members a bucket reading the other rows (`member_rows`); the
  expression is left as written. A group of another key (`by qty`), and a row that shows the
  value itself, read the default.
  A member its own table lacks (`supplier_id: ~supplier_id`) is still a member,
  and has the default: an aggregate gate (`where sum(coalesce(weight, 1)) by
  supplier_id > 0`) reads the key from a source holding all of them. A gate
  with no default reads the partial table alone, as the join back pads the
  missing member NULL (`gate_members`).
- **Nothing to absorb, no pin.** A null test of a column the WHERE already
  proves present says the same on every row kept, so it is left where it is
  (`grain_pin.present_under`).
- **An aggregate with a `by` defines its own input rowset:** its inputs pin to
  that `by`, not to the outer select. `sum(coalesce(amount, 0)) by customer_id`
  gives cat 0; `sum(amount_or_zero) by order_id` reads order rows and pins nothing.
- **A pinned expression evaluates its whole tree on the select's row.** Named
  derived values it reads are inlined (`flag <- case when undelivered ...` reads
  `delivery_date is null` on cat's row: 1), stopping at an inline aggregate or
  `group()`, which have their own rows. A value computed from a pinned value is
  pinned: `concat(name, '-', status)` is `'cat-in-transit'`.
- **Only keys a row can hold without the inputs pin.** A select key whose rows
  always carry the expression's inputs (the inputs' rows hold every key value, or
  every key row carries the inputs: an order carries its customer) adds nothing.
  So customer-level `case when count(order_id) by customer_id > 0 ... else ...`
  beside order rows is not pinned to the order.
- **Not pinned:** a select with no other key (`select status, count(customer_id)`
  keeps its NULL group); a ROLLUP/CUBE select, whose outputs are grouping keys
  of the subtotal pass; a scope with no `~` binding or coalescing join (nothing
  pads); a presence probe, which tests its own side of a join; a `grain()` hash.
- **A rowset is a select:** a value pinned in its body is a real value of its rows.

## Persistence

The pin is part of the lineage, so its canonical name differs from the
expression's. A column persisting `status` at the order grain answers
`select order_id, status` and every select whose keys the order's rows cover, and
is never read for a select that pins it. Materialization invariance holds: the
oracle twins in `tests/helpers/models.py` bind the same derived concepts as
columns, and every query returns the same rows on both.

## Mechanism

- `FunctionType.GRAIN_PIN(expr, *anchors)` renders as `expr`
  (`trilogy/core/grain_pin.py`).
- `Factory._grain_pinned` applies it where a bare aggregate resolves its grain,
  against `Factory.select_anchors`: each output's entity keys (a derived key or
  grouping value read through to the entities under it, an inline aggregate read
  on its `by`), FD-reduced, a declared join's two keys folded into one. A keyless
  metric and an aggregate grouped by the other outputs contribute none. The
  select's projection and WHERE factories carry the anchors, a datasource's does
  not; `_build_aggregate_input` swaps in an explicit `by`'s keys. An inline
  NULL-absorbing expression nests as its own concept, like an inline aggregate.
- An anchor is uncovered, and pins, only if some row can hold it without the
  expression's reads: not when a complete table of the anchor (or of the output
  column) carries the reads on each row, nor when the reads' rows hold every
  anchor value, nor when every anchor row carries the reads.
- The keyspace keys a pin on its anchors (`keyspace_entities._entity_keys`), so it is
  defined on the extension region and the region domain feeds it, as it feeds an
  aggregate by the span.
- A pinned value planned in a group of its own (its reads reach the anchor only
  through a many-valued path, such as an `unnest` element merged into a key)
  preserves its anchors, and every group feeding FINAL exposes the anchors it
  can (`group_graph_io._final_pin_anchors`), so FINAL pairs the value with the row
  stream on them rather than on nothing.
- That group, and the scans feeding only it, complete their relations inside
  the pin, so a WHERE atom over the row stream alone does not treat the stream
  as one side of them (`placement_scope._pin_sealed_relatable`): it stays
  on the row scan, which can then read the `complete where` binding it implies.
  An atom keyed within the anchors is copied onto the scans the pin is
  evaluated over (`PlacementReason.PIN_INPUT`): it keeps or drops an anchor's
  rows whole, so the pin needs no anchor it drops. So is an atom on a row
  stream carrying the anchors that reads nothing those scans read
  (`city = 'A'` beside a species-anchored bucket): the scan then reads the
  anchors' own rows, so a species whose `unnest` is empty keeps its padded
  ELSE value instead of vanishing with the empty unnest.
- A merged unnest axis (`merge tree_eco_region into ecoregion_id`) is a relation,
  and roots on its two sides are sourced apart. A root on no side of it (`city`,
  a key bound beside the rows) is not, so the roots stay one scan rather than
  sourcing it alone and joining it to the pinned value on nothing
  (`group_rule_roots._relation_splits`).
- `is_null_absorbing` decides what pins, `NULL_ABSORBING_FUNCTIONS` its
  functions: another function whose output the
  select grain changes is added there, with oracle cases.
- A pinned value read by a WHERE makes the condition node absorb the region, so
  a value keyed on the solid rows alone (an aggregate by a no-ELSE CASE) can
  meet a stream whose key is NULL both as a value and as padding. A key NULL by
  absence never pairs with a value-NULL group: the join keeps its null-safe
  pairing and excludes the padded rows by a key NULL exactly there
  (`join_padding._padding_guard`, carried as `BaseJoin.condition`).
- A rowset body's keyspace is keyed by the addresses the body declared; its
  witness reads it by the handle content's declared address, never by the
  canonical spelling, which another rowset's hidden alias can take.

A check that compares a pinned concept to a datasource column must compare
`canonical_address`, not `address`: the two share an address.
