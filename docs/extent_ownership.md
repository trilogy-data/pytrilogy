# Extent ownership: who manufactures a `~` span's extension rows

A column-level `~` binding licenses **domain extension**: unmatched members of
that key's dimension enter the result once, carrying their own attributes, with
every concept outside the key's functional closure NULL
(`trilogy/core/processing/partial_bridging.py`).

The semantics say those rows exist. They do not say which part of the plan
builds them. Left to each branch, every branch that touches a `~` key pads its
own joins, so the same extension member is manufactured two or three times
over, and the FINAL assembly either reunites the copies null-safely or reads
them through a plain equality that throws them away. A plan containing a join
whose rows the same plan discards is a logical-plan defect.

So extent routing is a decision, taken once, before any node is built.

## The election

`trilogy/core/processing/v4_helper/extent_ownership.py`, called at the end of
`build_group_graph` once the FINAL contract is known.

1. **Which spans are in play.** The election does not decide this; it is handed
   `Keyspace.output_demanded_spans` (`trilogy/core/models/keyspace.py`). A span
   is in play when the statement's row universe has a live region that span
   keeps apart (unmatched dimension members, or a needed source holding only
   part of a region beside one holding all of it), and some output is a
   function of what the span alone reaches, because an extension row exists to
   carry one dimension member's own attributes. A `~` FK that only shows up as
   a join axis, or a `~` on a source the statement never needs, puts nothing
   in play, so the election returns empty and the whole mechanism is inert
   (the common case: TPC-DS and TPC-H rarely demand one). A span only a
   base-region completion pads (`returns` beside `lines`, kept by no extension
   region) is elected as any other. A region kept only by a completion is
   elected too: its owner keeps the other branches' joins on solid keys, where
   padding it everywhere would grow a plan by a CTE and a join.
2. **Who owns each span.** No rank: each rule below names one group, a set of
   groups, or none, and nothing counts or compares. An elected span is one of
   two kinds, read off the keyspace.

   A span of a region with **rows of its own** (not only a completion's) is
   held by the **source** padding them (`_region_source`): the exposer no
   other exposer of the span is upstream of (the lone source: the row stream,
   the rowset boundary whose body padded it, the lone source of a RELATION or
   PADDED region), or, among several, the statement's row stream
   (`RootReason.ROW_STREAM`). That source is a **leaf**, and a holder as a
   domain is. Under `where coalesce(sum(target) by bucket, 0) = 0`, the
   statement's rows and the WHERE's own scan both expose the bucket no order
   names: the row stream holds it, so the WHERE's scan pairs on solid keys,
   and the WHERE's test, reading the row stream, extends it. Where several
   sources and no row stream expose it, the span is not elected and each
   branch pads it, as a span no group exposes is padded.

   Under a WHERE the facts already join the dimension to be filtered, and a
   domain beside them would read it again to restore its unmatched members.
   Where one row stream holds every row the WHERE keeps (`DomainKind.FILTERED`:
   nothing takes a value on a padded row, the WHERE empties every other region,
   and no grouping drops this one's rows on the way,
   `region_entry.grouped_away`), the region gets no domain:
   the row stream carries its spans and is the holder. It keeps the region's
   members whole, since one peeled off would take the filter with it, and its
   merges extend the spans because they own them (`SpanScope.own`), whatever
   columns they emit.
   Several aggregates over it read it as built: a narrower slice for each would
   join the dimension again (`group_parent_slices._shares_filtered_rows`).
   A select showing a value of the region its aggregate does not group by
   (`name` beside `code`) keeps the domain: FINAL joins that value back on.

   A WHERE empties a region when it rejects a NULL absent there, or one absent
   on every side of an `or` (`origin = 'Yank' or origin_city = 'c2'`, of a
   destination no flight names: `rejected_by_sides`). Heals read the same proof.

   A span kept only by a completion (`Keyspace.completion_kept_spans`: `notes`
   beside `customers`), or by a base-region completion (`returns` beside
   `lines`), has no rows of its own: every row is the complete source's, which
   whatever pads it joins its partial one onto. Every copy holds every member,
   so nothing is lost and nothing is padded twice whoever pads, and **no group
   holds the span**.

   A **lookup** (a ROOT group only FINAL reads) does not complete a
   completion-kept span it exposes. Doing so would complete the lookup's
   partial source against the complete one, a CTE and a join, where FINAL can
   join the partial source onto rows that already hold every member. That is a
   fact of the group, not of the election (`group_build._lookup_spans`), and
   the lookup's scope reads those spans as `SpanScope.unextended`: no row of
   them is its to make. The rule is for completion-kept spans alone: a region
   with rows of its own still needs its lookup to pad.
3. **Who may pad.** That depends on the span's kind. A **holder** (a region
   domain, or a leaf) has the region's rows, so the holder and its readers
   pad: its rows flow down to them. A holder is a leaf the plan reads, not a
   routed span: `ExtentOwnership.holders` maps each holder group to its spans,
   its built node is stamped with them (`StrategyNode.region_spans`), and a
   group reads the holders a parent it is built from reads (`SpanScope.reads`).
   Domains sharing a span (`{tail_num}` and `{model_code, tail_num}`) each
   hold it, so a group reading either reads it. Within a reader, only a merge
   joining the holder's rows pads: a side reading the stamp
   (`merge_node_joins.joined_scope`). A ROOT that would re-scan the holder's
   table reads the holder's built node instead: source search swaps the node
   in for a scan binding a span the group reads whole, where the node holds
   the same rows at the scan's grain (`source_holders._read_holders`), and a
   ROOT re-asking the holder's own question under a row WHERE is the holder's
   node, filtered (`group_build._holder_read`). A re-scan no built node can
   stand in for holds the span, as any other side. Every other group is
   **extent-free** for the holder's span: it holds it (`SpanScope.held`). A
   completion has no holder, so any group may pad it, bar a lookup (above).

Where a region's rows enter is decided first (`region_entry`), by where
the row stream joins the region's source. An aggregate keyed on what only that
source holds (`by pop`) puts the join below it: the region's rows enter there
(`DomainKind.PADDED`), and a gate joins the one stream once. Where every
aggregate is keyed on the spans (`by city`), the solid rows group without the
source, and the rows come from a domain of their own (`DomainKind.OWN`). They
do too wherever an aggregate or FINAL would take a value off a padded row, or
the stream would fork under a gate (`rows_enter_below` names each case).

A WHERE atom reading what two regions hold apart (`origin = 'Xray' or model =
'm3'`) is no one domain's to test, so both are PADDED into the stream the
aggregates read and it is tested there (`rows_filtered_together`). Not under a
select with no aggregate, nor where that stream loses a region's rows: a
grouping none of whose values is on them, a key they share a NULL with a fact
on, or a shown value looked up beside an aggregate keyed on what they lack.

Before any of this, a region whose rows one group already holds is not
elected. A region domain's own group (`DomainKind.OWN`) owns its spans, and it
holds every region those spans keep apart: twins (`{model_code}` and
`{model_code, tail_num}`, both `~[model_code]`) are rows of one dimension,
which the domain is built from, so neither is a region without a domain
(`Keyspace.regions_of`). Nor is a region without a domain kept apart by a
domain's span (the `tail_num` of an aircraft no flight names, beside the model
domain): with a declined span read as a full binding, the domain's rows alone
keep every row. These are the holders (`ExtentOwnership.holders`), beside the
leaves.

A leaf is the group that holds its region's rows as any source holds its own.
FINAL reads a leaf's span off the reader of the leaf furthest down where one
holds it (`elect_cover`: a holder that is not a domain group): under the WHERE
above, the test reading both the row stream and the WHERE's scan, so the sum
is not joined back onto the padded customer by its NULL bucket.

The result rides on the FINAL sink's `GroupAttrs.extent_ownership`, and each
group's build reads its scope off it and the group graph
(`group_build._group_span_scope`, the one place a group's scope is made): it
holds every holder span that neither it nor a parent node it is built from
reads. The inline fold asks a ROOT's source search under the same scope, its
parents' reads taken off the plan (`group_build.planned_span_scope`).
The plan's scope, which FINAL and a region domain build under, reads
every span, and holds only what the plan reading it does (a rowset body's
reader). FINAL re-sources a ROOT contributor under the scope its `RootRequest`
was built under, not a second derivation of it. A fold after the election
rewires a folded group's readers onto its parents, which keeps every line
between groups that stay.

## What extent-free means

Each group's build runs under its scope (`strategy_common.under_span_scope`
sets `environment.span_scope`), and every `MergeNode` captures the scope at
construction, before the node resolves: a routing decided after resolution
would leave the padding's nullable marks behind. Four things follow, in the
join typing (`trilogy/core/processing/join_typing.py`, `join_sides.py`,
`join_facts.py`) and source search:

- **`~` grants no row intent.** With a clean fact/dimension split the fact side
  anchors and equality sheds the members it never referenced. When both sides
  bind the key `~`, `partial_binding_sources` decides: two projections of the
  SAME leaf binding cover the same subset, so the span drops out of the typing
  and the remaining keys decide; PEER facts (sales and returns each referencing
  their own slice of the group domain) each hold rows the other lacks, and
  dropping either side's is a chasm rather than an extension, so their typing
  stands whoever owns the extent. A side keyed by the span itself is its
  dimension, not a peer fact (`aircraft_model` beside `aircraft`, both binding
  `~model_code`): what it holds and the other side lacks are the region's
  extension rows, so the merge keeps the other side only. Nor is a side
  partial on the other side's own row keys a fact: it holds a slice of those
  rows (an unnest of the trees that have a list, partial on `tree_id` beside
  the trees), so it anchors nothing and the remaining rules type the pair.
- **Inherited padding is absence, not content.** A shared ancestor may
  legitimately pad on the way to the owner (`NullProvenance.padded_by` finds
  exactly the addresses it padded: span-keyed joins and lookups chained off a
  key they padded). Downstream of the owner's branch those NULLs are somebody
  else's rows, so they do not make a key nullable here and do not drive
  preservation or null-safe pairing.
- **No host, no reunion.** A suppressed span is not a licensed key for hosting
  (`SideFacts.hosts`, `join_typing._sole_host`), and `_unextended_join`
  grants its `~` mark no row intent, so an extent-free merge neither hosts
  extension rows nor preserves to reunite them. The same rule types a span of
  a region nothing demands and a `~` key the merge never emits, unless an
  authored relation types the pair: each is a key this merge does not extend.
- **No completion either.** Source search reads the same set
  (`SpanScope.declined`): a fact's own `~` column on a span the group does not
  extend binds as fully as the read needs (network build and select merge
  promote it, `_complete_partial_requested` leaves it alone), whether another
  group owns the span or nothing demands its region.

A `group ... by` none of whose values exists on a region
(`group_build.absent_spans`: `group(seats) by id` beside a model no flight
reaches) is extent-free for that region's spans whatever the election says.
Where its ROOT parent emits one of its `by` keys NULL by padding
(`_pads_keys`), it reads a slice of that parent (`_slice_scope`) planned
without the `~` the region's witnesses bind (below); where the parent pads
none, it reads the parent as any reader does. Its padded rows are NULL on
every key it groups by, so grouping them makes one NULL group of every
extension member's values, and a reader pairing back on the key null-safely
reads it as theirs. That holds for a span no group owns too, where every
branch otherwise pads its own copy. An aggregate is not included: its row on
the region (a count of 0) is the region's own. An extent-free reader's other
inherited padding is absence its merge sheds, and a solid slice there loses
rows. What leaves the slice is the `~` that pads those regions
(`_absent_padding_spans`): the spans keeping each apart (`tail` as well as
`model`: an aircraft no flight reaches pads the grouping as its model does),
less those of a region the group has a value on (`group(seats) by tail` keeps
the unflown tail), and the `~` each region's witnesses bind on its keys
(`Region.witness_spans`): the region is read off
the fewest-`~` path (`aircraft_by_id` binding `model_code` whole), but the
parent may join through another (`aircraft_by_tail` binding it `~`) and pad
the same rows. Where every binding of a key is `~` (the model table and the
aircraft both `~model_code`), the keyspace builds the region such a group
reads only because the group is there: elsewhere the join's own padding
already shows the members, and no reader groups it.

Declining to extend narrows the branch, and it has to say so: the merge marks
every declined span it holds a `~` binding for as PARTIAL
(`MergeNode._declined_partials`), whether another group owns it or nothing
demands its region. That is what makes the assembly above preserve the owner
instead of INNER-joining it against a branch that no longer pads itself to the
full domain. A rowset boundary does the same for the regions it hands over,
read off the same declined set as the spans its body is planned without. What
an extension row of the span's region carries is marked with it only where
another group holds those rows (`SpanScope.carries`, reading `SpanScope.held`;
a merge reads it under its joined scope). A span the group's own grouping's
absence declines (`absent_spans`) is `unextended`, as one of a region nothing
demands is: no one holds extension rows of it for this group. Marking what an
undemanded region carries too would keep the same rows but type
dimension-chain joins FULL where they are INNER. The keyspace says which
columns ride a span (`Keyspace.carried_on`), and nothing about the carried
marks reads the election. Past the merge, nothing reads the routing itself.

## What an aggregate groups an extension row by

A grain is minimized by the keys that imply the rest of it: `id, mname` groups
by `id`. On an extension row `id` is NULL and implies nothing, so an aggregate
at the minimized grain folds every such row into one NULL group whatever the
select shows of it. Four decisions, all in the group graph, keep them apart
(`formal/Trilogy/ExtensionGroups.lean`):

1. **An aggregate states the shown values it would lose**
   (`region_groups.group_by_shown_values`, before the groups are built): those
   of each region it counts, and of any region whose rows could pair with that
   group's. They split no group where the keys are present. A member reading a
   key the grouping keys no longer fix there is `folded`: a count of it is
   DISTINCT, and any other measure a repeat changes reads its rows at that key.
2. **One that counts nothing of the region carries the key to pair on**
   (`region_domain_streams.key_aggregates_apart`), unless it holds the shown
   value itself.
3. **Aggregates of one grain read the same regions under a WHERE testing one**
   (`region_domain_feeds._reads_beside`): their groups are the same only over
   the same rows, so a sibling that lacked them would drop the group.
4. **The FINAL contract names the keys the outputs do not tell apart**
   (`FinalAssemblyContract.unshown_region_keys`): joined on one, two members
   sharing every shown value are one row, whatever `required_grain` implies.
   That dedup is marked `repeats_at_grain`, so the node layer does not drop it
   as an identity (`is_identity_group`) on the same implication.

## Rows a WHERE and several aggregates share

`region_rows.host_region_rows` mints one group under FINAL that unites the
solid rows with the region domains, applies the WHERE there, and feeds every
aggregate and FINAL. Without it, aggregates keyed apart
(`max(x) by climate` beside `sum(x) by region`) meet at FINAL through a domain
no WHERE has cut, which holds pairs the WHERE rejected.

It is minted only where the rows really are one stream: one ROOT scan at the
grain of the aggregated values, each domain feeding every aggregate that
counts it, and no other reader of either. Two rules keep a region's rows single:

- The scan holds a region that has no domain. A domain's scan beside it does
  not extend that region too (`group_build._spans_beside_domain`), and the scan
  supplies that region's columns (`GroupAttrs.solid_region_columns`).
- On the scan, a region's rows are NULL on the keys they lack, as a fact with
  no such key is. A WHERE aggregate by one of those keys has a value for the
  facts only, so no host is minted there (`_Stream.tested_apart`).

## No row the WHERE never met

`region_coverage` holds one rule for every way an atom is placed: FINAL reads a
region's rows from groups past the atom, or tests the atom itself. It follows
the rows from each domain along the graph's row edges and stops at the atom's
hosts; a group reached and feeding FINAL holds untested rows. What FINAL needs
of it that no tested reader of it holds decides:

- nothing: the edge to FINAL goes;
- a value the tested readers' columns fix (`state` of a tested `user_id`): the
  group stays, as a lookup;
- anything else: FINAL is a host of the atom too (`with_final_hosts`).

A host may read the domain's rows itself, through the value it tests (`up_name`
of every customer, for `up_name in <set>`). An atom no NULL passes then keeps no
row beside those, so the domain's own edges to the host's readers carry nothing
new and are dropped (`_edges_past_hosts`).

`with_final_hosts` answers during placement, so the passes after it read the
hosts as they are. `read_tested_rows` asks the same question of the finished
placements, drops the edges, and raises on a gap left open. The FINAL's cover,
its bridges and its region contributors are then elected from the groups with an
edge to it: a dropped group cannot come back as a side of a join.

The rule keeps unfiltered rows out. It does not say that every row the WHERE
keeps is there: that is the job of the shared rows above.

## Identity

Extent routing is not part of a source's identity. A scan routed to pad and
its twin routed not to are different relations, but what differs is their
joins, and a preserving join is identity on its own (`_preserving_`). Two
sources the routing split with the same joins are one relation, so two
groupings of one padded join share its CTE.

## One source of truth

`final_cover.elect_cover` reads the election rather than re-deriving
ownership from built outputs. That is load-bearing, not tidiness: a predicted
election that diverges from the actual one leaves a contributor dangling and
the statement fails to bind at render time. It reads the owner of a span only:
a column a region domain carries is ranked as any other output, so it comes
off the same read of the domain as its span.

## What this leaves behind

The reunion machinery (the padding-provenance matrix) is a safety net for
plans that still split a span across owners, not the mechanism that makes the
common case correct.

It pairs two padded keys null-safely only when the padding shares provenance.
Two sides padded for *different* spans (a product never sold, a user who never
ordered) name different members, and pairing them would invent a row, so
`NullProvenance.padded_by` attributes padding to the span that caused it, and
disjoint attributions join FULL on plain equality. A side padded, NULL on every
key, for a region the other holds no row of is kept too, where the other cannot
be NULL on every key and so has nothing it would pair with
(`join_typing._pads_alone`). Two sides each grouped to
exactly the join's keys are the exception: each holds one NULL group, the
select's one row of no key, and the two pair (`join_padding._one_group_each`).
A span that is a property is padded by a join on its dimension's key as by one
on itself. The spans it looks for are
the ones the keyspace has a region for, not every `~` address in the model; a
rowset body pads for its own regions under its own spelling, and its witness
names each by the handle the plan reads (`Keyspace.witnessed`); the host grain
reads the plan's own spans. The group graph also keeps such families together
where it can (`root_dimension_clusters._keep_extension_families_together`), so
rule 3 above has a joint owner to elect.

A join keyed on something that is not a `~` span at all, whose rows no output
reads (an invisible CONTRIBUTOR), is a separate defect class, fixed at the
planner (`final_merge_sides._fold_covered_contributors`);
`tests/optimization/test_no_invisible_contributor_joins.py` asserts a plan
joins nothing it does not read.
