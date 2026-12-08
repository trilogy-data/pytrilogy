# Extent ownership: who manufactures a `~` span's extension rows

A column-level `~` binding licenses **domain extension**: unmatched members of
that key's dimension enter the result once, carrying their own attributes, with
every concept outside the key's functional closure NULL
(`trilogy/core/processing/partial_bridging.py`).

The semantics say those rows exist. They do not say which part of the plan
builds them, and for a long time nothing else did either. Each branch that
touched a `~` key padded its own joins, so the same extension member was
manufactured two or three times over; the FINAL assembly then picked one copy
to anchor on and either reunited the rest null-safely or read them through a
plain equality that threw them away. A plan containing a join whose rows the
same plan discards is a logical-plan defect, and the only layer that could see
it was the CTE optimizer, which is why the first fix lived there
(`PruneInvisibleOuterJoins`; since deleted, the planner no longer builds these
joins).

Extent routing is now a decision, taken once, before any node is built.

## The election

`trilogy/core/processing/v4_helper/extent_ownership.py`, called at the end of
`build_group_graph` once the FINAL contract is known.

1. **Which spans are in play.** The election does not decide this; it is handed
   `Keyspace.output_demanded_spans` (`trilogy/core/models/keyspace.py`). A span is in play when the statement's row
   universe has a live region that span keeps apart (unmatched dimension
   members, or a needed source holding only part of a region beside one holding
   all of it), and some output is a function of what the span alone reaches,
   because an extension row exists to carry one dimension member's own
   attributes. A `~` FK that only shows up as a join axis, or a `~` on a source
   the statement never needs, puts nothing in play, so the election returns
   empty and the whole mechanism is inert (the common case: TPC-DS and TPC-H
   rarely demand one). A span only a base-region completion pads (`returns`
   beside `lines`, kept by no extension region) is elected as any other:
   seam 56 of the audit left it unowned, padded in each branch, and seam 71
   measured that electing it moves no plan. A region kept only by a
   completion is elected too: its owner keeps the other branches' joins on
   solid keys, and padding it everywhere grows about 40 plans by a CTE and a
   join (seam 56).
2. **Who owns each span.** No rank: each rule below names one group or
   none, and nothing counts or compares (seam 66 of the audit).
   Every elected span is owned where its sources' copies **meet** (`_meet`,
   seam 66 of the audit), a span kept only by a completion
   (`Keyspace.completion_kept_spans`) included: seam 64's rule for those (the
   exposer reading every other, else the one reading a column only the
   partial source binds) folded into the meet in seam 76. Every ROOT exposer
   of the span (the statement's row stream, a scan the WHERE reads for itself) joins the
   dimension and pads its own copy of the region's rows. The first exposer
   that is or reads every one of them is where those copies reach one group:
   it owns the span, the sources are its ancestors and pad on the way, and
   every reader past it pairs on solid keys. The
   meet replaced seam 65's sink rule (the exposer reading every other owns
   the span), which named a group below the meet, so the groups between the
   two padded too. A lone source is its own meet. Under `where coalesce(sum(target) by bucket, 0) = 0`, the WHERE's
   test reads the statement's rows and the WHERE's own scan, so it owns the
   bucket no order names, and the `sum(target) by bucket` beside it, which
   reads only the statement's rows, pads nothing: its padding would pair
   with the value-NULL bucket's target.
   Where no one exposer is that meet (two row streams nothing reads
   together: `avg(customer_id) by *`, scanned for the WHERE, beside the
   statement's own rows), the span has **no owner**
   (`ExtentOwnership.unowned`) and each branch pads it, as a span no group
   exposes is padded.
   A **lookup** (a ROOT group only FINAL reads) never owns a span kept only by
   a completion (`Keyspace.completion_kept_spans`: `notes` beside
   `customers`). Owning one would complete the lookup's partial source against
   the complete one, a CTE and a join, where FINAL can join the partial source
   onto rows that already hold every member. A span only lookups expose is
   not elected (seam 81 of the audit: holding it from every group moved no
   plan once a declined span read as a full binding). The exclusion is
   for completion-kept spans alone: a region with rows of its own still needs
   its lookup to pad (seam 57 of the audit).
   A meet that reads no other exposer is the one group padding the span:
   the **lone source**. Where the span's region has rows of its own (not
   only a completion's), that source holds them as a domain holds its own:
   it is a **leaf**, and a holder (seam 82 of the audit). Every other meet
   (a completion-kept span or a base-region completion, whose rows are a
   complete source's; copies two sources pad) is a **sink**.
3. **Who may pad.** That depends on the owner's kind, because rows flow
   opposite ways through the two (`ExtentOwnership.extends`, seam 72 of the
   audit). A **holder** (a region domain, or a leaf) has the region's
   rows, so the holder and its readers pad: its rows flow down to them. A
   **sink** (any other meet) gathers padded copies, so the
   sink and its feeders pad: their copies flow down to it. Every other group
   is **extent-free** for that span. Seam 71 measured that neither half
   stands for both: the owner's whole line for every owner grows about 20
   plans, and ancestors alone lose rows. A lone source's readers may take
   either side for a region with rows of its own (seam 82 moved no plan),
   but not for a completion-kept span: a lookup reading the stream would
   complete its partial source against the complete one again.

Before any of this, a region whose rows one group already holds is not
elected. A region domain's own group (`DomainKind.OWN`) owns its spans, and
it holds every region those spans keep apart: twins (`{model_code}` and
`{model_code, tail_num}`, both `~[model_code]`) are rows of one dimension,
which the domain is built from, so neither is a region without a domain
(`Keyspace.regions_of`, seam 65). Nor is a region without a domain kept
apart by a domain's span (the `tail_num` of an aircraft no flight names,
beside the model domain): until seam 81 the span was also met where that
region's copies met (`padded_elsewhere`), two owners on one key, but with a
declined span read as a full binding (seams 77 to 80) the domain's rows
alone keep every row. These are the holders (`ExtentOwnership.holders`).

A leaf is the group that holds its region's rows as any source holds its
own: the scope's row stream that pads the region, or the rowset boundary
whose body padded it. Seam 63 named it off the region's bucketless
`DomainKind` (ROW_STREAM, BOUNDARY), and seam 81 left its spans unrouted;
seam 82 found it as the meet that reads no other exposer, which names the
same group for those kinds and also the lone source of a RELATION or PADDED
region, and routes it as any holder (holding its spans from the groups off
its line moved no plan at seam 81). A RELATION whose copies meet past every
source (the union machinery builds its rows) is sunk. FINAL reads a leaf's
span off a reader of the leaf where one holds it (`elect_cover`: a holder
that is not a domain group).
The result rides on the FINAL sink's `GroupAttrs.extent_ownership`, and each
group's build reads its extent-free set off it and the group graph
(`suppressed_for`). A fold after the election rewires a folded group's
readers onto its parents, which keeps every line between groups that stay:
over the 19,738 extent-file tests, no build read a set other than the one the
election would have stored.

## What extent-free means

`build_strategy_node` scopes `environment.extent_free_spans` around each group's
build, and every `MergeNode` captures it at construction, before the node
resolves: a routing decided after resolution would leave the padding's nullable
marks behind. Three things follow, all in
`trilogy/core/processing/join_resolution.py`:

- **`~` grants no row intent.** With a clean fact/dimension split the fact side
  anchors and equality sheds the members it never referenced. When both sides
  bind the key `~`, `partial_binding_sources` decides: two projections of the
  SAME leaf binding cover the same subset, so the span drops out of the typing
  and the remaining keys decide; PEER facts (sales and returns each referencing
  their own slice of the group domain) each hold rows the other lacks, and
  dropping either side's is a chasm rather than an extension, so their typing
  stands whoever owns the extent. A side keyed by the span itself is its
  dimension, not a peer fact (`aircraft_model` beside `aircraft`, both
  binding `~model_code`): what it holds and the other side lacks are the
  region's extension rows, so the merge keeps the other side only. Nor is
  a side partial on the other side's own row keys a fact: it holds a slice of
  those rows (an unnest of the trees that have a list, partial on `tree_id`
  beside the trees), so it anchors nothing and the remaining rules type the
  pair (seam 76 of the audit).
- **Inherited padding is absence, not content.** A shared ancestor may
  legitimately pad on the way to the owner (`span_padded_addresses` finds
  exactly the addresses it padded: span-keyed joins and lookups chained off a
  key they padded). Downstream of
  the owner's branch those NULLs are somebody else's rows, so they do not make a
  key nullable here and do not drive preservation or null-safe pairing.
- **No host, no reunion.** A suppressed span is not a licensed key for hosting
  (`SideFacts.hosts`, `_sole_host` in `join_resolution.py`), and
  `_unextended_join` grants its `~` mark no row intent, so an extent-free
  merge neither hosts extension rows nor preserves to reunite them. The same
  rule types a span of a region nothing demands and a `~` key the merge never
  emits, unless an authored relation types the pair (seam 77 of the audit):
  each is a key this merge does not extend.
- **No completion either.** Source search reads the same set
  (`SpanScope.declined`): a fact's own `~` column on a span the group does
  not extend binds as fully as the read needs (network build and select
  merge promote it, `_complete_partial_requested` leaves it alone), whether
  another group owns the span or nothing demands its region (seam 78).

A `group ... by` none of whose values exists on a region
(`strategy_builder.absent_spans`: `group(seats) by id` beside a model no
flight reaches) is extent-free for that region's spans whatever the election
says. Where its ROOT parent emits one of its `by` keys NULL by padding
(`_pads_keys`), it reads a slice of that parent planned without them
(`_slice_scope`); where the parent pads none, it reads the parent as any
reader does. Its padded rows are NULL on every key it groups by, so
grouping them makes one NULL group of every extension member's values, and a
reader pairing back on the key null-safely reads it as theirs. That holds for
a span no group owns too, where every branch otherwise pads its own copy. An
aggregate is not included: its row on the region (a count of 0) is the
region's own. Only those spans leave the slice: an extent-free reader's other
inherited padding is absence its merge sheds, and a solid slice there loses
rows (seam 59 of the audit). With them goes the `~` each such region's
witnesses bind on its keys (`Region.witness_spans`): the region is read off
the fewest-`~` path (`aircraft_by_id` binding `model_code` whole), but the
parent may join through another (`aircraft_by_tail` binding it `~`) and pad
the same rows (seam 60). Where every binding of a key is `~` (the model table
and the aircraft both `~model_code`), the keyspace builds the region such a
group reads only because the group is there (seam 61): elsewhere the join's
own padding already shows the members, and no reader groups it.

Declining to extend narrows the branch, and it has to say so: the merge marks
every declined span it holds a `~` binding for as PARTIAL
(`MergeNode._declined_partials`), whether another group owns it or nothing
demands its region (seam 79 of the audit). That is what makes the assembly
above preserve the owner instead of INNER-joining it against a branch that no
longer pads itself to the full domain. A rowset boundary does the same for
the regions it hands over, read off the same declined set as the spans its
body is planned without. What an extension row of the span's region carries
is marked with it only where another group holds those rows
(`SpanScope.carries`, reading `SpanScope.held`). A span the group's own
grouping's absence declines (`absent_spans`) is `unextended`, as one of a
region nothing demands is (seam 80 of the audit): no one holds extension
rows of it for this group. Marking what an undemanded region carries too
keeps the same rows but types six
dimension-chain joins FULL where they were INNER (seam 79). The keyspace says which columns ride a span (`Keyspace.carried_on`), and
nothing about the carried marks reads the election (seams 68 and 70 of the
audit). Past the merge, nothing reads the routing
itself: seam 67 of the audit deleted the extent-free reads of the
WHERE-population test (`grain_utility._is_filter_population`), the
rowset-boundary carry test, the coalesced-key proof and the optimizer's
value-completeness veto, with `deep_extent_free_spans` and
`QueryDatasource.extent_free_carried`. None moved a row or a plan.

## Identity

Extent routing is not part of a source's identity (seam 72 of the audit). It
used to be (`QueryDatasource.extent_free_spans`, for the reason `limit` is):
a scan routed to pad and its twin routed not to are different relations. They
still are, but what differs is their joins, and a preserving join is identity
on its own (`_preserving_`). Two sources the routing split with the same joins
are one relation: dropping the stamp lets two groupings of one padded join
share its CTE, and no row moves.

## One source of truth

`final_cover.elect_cover` reads the election rather than re-deriving
ownership from built outputs. That is load-bearing, not tidiness: a predicted
election that diverges from the actual one leaves a contributor dangling and the
statement fails to bind at render time. It reads the owner of a span only: a
column a region domain carries is ranked as any other output, so it comes off
the same read of the domain as its span (seam 67 of the audit).

## What this leaves behind

The reunion machinery (the padding-provenance matrix) is now a safety net for plans that still split a
span across owners, not the mechanism that makes the common case correct.

That net had a hole: it paired any two padded keys null-safely, assuming the
padding shared provenance. Two sides padded for *different* spans (a product
never sold, a user who never ordered) name different members, and pairing them
invents a row. `join_resolution._span_padded_addresses` attributes padding to
the span that caused it; disjoint attributions join FULL on plain equality.
The spans it looks for
are the ones the keyspace has a region for, not every `~` address in the model;
a rowset body pads for its own regions under its own spelling, and its witness
names each by the handle the plan reads (`Keyspace.witnessed`); the host grain
reads the plan's own spans. The group graph also
keeps such families together where it can
(`root_partition._keep_extension_families_together`), so rule 3 above has a
joint owner to elect.

`PruneInvisibleOuterJoins` is gone. It survived this landing because it still
changed two statements outside the tpc corpus (gcat's aggregate query, thelook
`adhoc04`), and in both the dead join was keyed on something that is not a `~`
span at all: invisible CONTRIBUTORS, a separate defect class. Both are now
fixed at the planner (`group_graph._fold_covered_contributors`), and
`tests/optimization/test_no_invisible_contributor_joins.py` asserts the field
report's plan joins nothing it does not read.
