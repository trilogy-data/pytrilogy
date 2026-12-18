"""v2-native rowset concept derivation.

Replaces direct calls to ``trilogy.core.construction.concepts.rowset_to_concepts`` from
v2 rule modules. Reads source concepts through ``context.concepts`` and
records pseudonym/alias origin updates as structured data so no
hydrate-time writes to ``environment.concepts`` or
``environment.alias_origin_lookup`` happen here. The list of
``AliasUpdate`` records is stashed on ``SemanticState`` and drained by
``RowsetStatementPlan.commit`` at commit time.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING

from trilogy.core.constants import rowset_alias_prefix
from trilogy.core.enums import (
    ConceptSource,
    Derivation,
    Granularity,
    Purpose,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    Metadata,
    address_with_namespace,
)
from trilogy.core.models.author.functions import AggregateWrapper, Function
from trilogy.core.models.author.grain_reduction import reads_select_aggregate
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    RowsetLineage,
    SelectLineage,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.statements.author import (
    MultiSelectStatement,
    RollupSelectStatement,
    RowsetDerivationStatement,
    SelectStatement,
)

if TYPE_CHECKING:
    from trilogy.parsing.v2.rules_context import RuleContext


@dataclass
class AliasUpdate:
    """Pending alias/pseudonym entry for a rowset output concept.

    ``RowsetStatementPlan.commit`` consumes these to write
    ``environment.alias_origin_lookup`` and mirror the rowset pseudonym
    into ``environment.concepts`` at materialization time, so hydrate
    and validate never touch those maps directly.
    """

    new_address: str
    origin_address: str
    rowset_name: str
    concept: Concept


@dataclass
class RowsetConceptResult:
    concepts: list[Concept]
    alias_updates: list[AliasUpdate] = field(default_factory=list)


def _unmangle_alias_name(name: str, rowset_name: str) -> str:
    """Recover the user-facing alias name from its hidden per-rowset name.

    SELECT aliases declared inside a rowset are stored under the hidden
    name ``_{rowset_name}_{name}`` (see
    ``SemanticState.mangle_rowset_alias``). The rowset *output* concept
    must carry the user-facing name (``cust_id``, not
    ``_buyers_a_cust_id``). ``rowset_name`` is exact here, so stripping
    the precise prefix is unambiguous even when names contain underscores.
    """
    prefix = rowset_alias_prefix(rowset_name)
    if name.startswith(prefix):
        return name[len(prefix) :]
    return name


def rowset_output_namespace(
    rowset_name: str,
    rowset_namespace: str,
    source_namespace: str,
) -> str:
    """Target namespace for a rowset output concept.

    When the source concept's namespace matches the rowset's own
    namespace, the output collapses to ``{rowset_name}`` (so
    ``local.revenue`` in a ``local``-scoped rowset becomes
    ``even_orders.revenue``). Otherwise the source namespace is nested
    under the rowset name.
    """
    if not source_namespace or source_namespace == rowset_namespace:
        return rowset_name
    return f"{rowset_name}.{source_namespace}"


def _reads_select_grain(lineage: object, context: RuleContext) -> bool:
    """Whether an expression holds an aggregate with no `by`: computed at the
    select's grain, whatever grain its scoped siblings claim."""
    if isinstance(lineage, AggregateWrapper):
        return not lineage.by
    if isinstance(lineage, Function):
        return any(_reads_select_grain(arg, context) for arg in lineage.arguments)
    if isinstance(lineage, (ConceptRef, Concept)):
        concept = context.concepts.require(lineage.address)
        return (
            concept.derivation == Derivation.AGGREGATE and not concept.grain.components
        )
    return False


def _signature_name(
    body: SelectStatement | MultiSelectStatement, address: str
) -> str | None:
    """The `-> (...)` name a rollup call gives this output, if it has one."""
    if isinstance(body, RollupSelectStatement):
        visible = [i.aligned_concept for i in body.align.items if not i.hidden]
        names = body.outputs
    elif isinstance(body, SelectStatement):
        # a call whose post-aggregate columns were lifted over its relation
        hidden = body.hidden_components
        visible = [c.address for c in body.output_components if c.address not in hidden]
        names = body.signature
    else:
        return None
    if not names or address not in visible:
        return None
    return names[visible.index(address)].name


def _rowset_concept(
    orig_address: ConceptRef,
    rowset: RowsetDerivationStatement,
    context: RuleContext,
    pre_output: list[Concept],
    orig: dict[str, Concept],
    orig_map: dict[str, Concept],
    alias_updates: list[AliasUpdate],
) -> None:
    orig_concept = context.concepts.require(orig_address.address)
    # a rollup TVF's output is named for the arm column it re-exposes
    body: SelectStatement | MultiSelectStatement = rowset.select
    surface = orig_concept
    if isinstance(body, RollupSelectStatement):
        surface = context.concepts.require(
            body.arm_concept[orig_address.address].address
        )
        body = body.selects[0]
    elif isinstance(body, SelectStatement) and orig_address.address in body.labels:
        # a lifted arm's select: each output shows as the arm column it computes
        surface = context.concepts.require(body.labels[orig_address.address].address)
    name = _unmangle_alias_name(surface.name, rowset.name)
    base_namespace = rowset_output_namespace(
        rowset.name, rowset.namespace, surface.namespace
    )
    signed = _signature_name(rowset.select, orig_address.address)
    if signed is not None:
        name = signed
        base_namespace = rowset.name
    new_concept = Concept(
        name=name,
        datatype=orig_concept.datatype,
        purpose=orig_concept.purpose,
        lineage=None,
        grain=orig_concept.grain,
        metadata=Metadata(concept_source=ConceptSource.CTE),
        namespace=base_namespace,
        # A rowset output snapshots its source's identity, including keys a
        # datasource declaration implies — the rowset namespace has no
        # datasource of its own to re-derive them from later.
        keys=orig_concept.keys,
        derivation=Derivation.ROWSET,
        granularity=orig_concept.granularity,
        pseudonyms={
            address_with_namespace(x, rowset.name)
            for x in orig_concept.pseudonyms
            if x in context.environment.alias_origin_lookup
        },
    )
    for pseudonym_address in orig_concept.pseudonyms:
        if pseudonym_address not in context.environment.alias_origin_lookup:
            continue
        new_address = address_with_namespace(pseudonym_address, rowset.name)
        alias_updates.append(
            AliasUpdate(
                new_address=new_address,
                origin_address=pseudonym_address,
                rowset_name=rowset.name,
                concept=new_concept,
            )
        )
    for equivalent_address in orig_concept.equivalent_addresses:
        orig[equivalent_address] = new_concept
    orig_map[new_concept.address] = orig_concept
    if (
        orig_concept.derivation == Derivation.BASIC
        and _reads_select_grain(orig_concept.lineage, context)
    ) or (
        orig_concept.derivation == Derivation.WINDOW
        and reads_select_aggregate(orig_concept, context.concepts.get)
    ):
        # `sum(x) by k + count(y)`: claims `k`, is a value of the select's rows;
        # so is a window ordered by `sum(y)`, whatever its partition claims
        new_concept.grain = Grain()
        new_concept.keys = set()
    pre_output.append(new_concept)


def _stamp_rowset_lineage(
    pre_output: list[Concept],
    orig_map: dict[str, Concept],
    rowset: RowsetDerivationStatement,
    select_lineage: SelectLineage | MultiSelectLineage,
) -> None:
    for x in pre_output:
        x.lineage = RowsetItem(
            content=orig_map[x.address].reference,
            rowset=RowsetLineage(
                name=rowset.name,
                derived_concepts=[y.reference for y in pre_output],
                select=select_lineage,
                scalar=rowset.scalar,
            ),
        )


def _rowset_identity(
    select_lineage: SelectLineage | MultiSelectLineage, orig: dict[str, Concept]
) -> tuple[set[str], bool]:
    """The rowset's grain in its own (namespaced) output space, and whether
    every component of the select grain is an output."""
    # The select grain remapped through `orig`, exactly as the dimension
    # columns are remapped. Grain-less columns (unspecified aggregates like
    # `max(..) as in_year1`) live at this grain but carry empty grain from the
    # select output, so they'd otherwise read as scalar downstream. Restricted
    # to plain-select rowsets: a multiselect's grain is alignment-based and its
    # per-arm grouping (rollup) / source maps don't fit this single-grain rule.
    if not isinstance(select_lineage, SelectLineage):
        return set(), False
    rowset_grain = {
        orig[c].address for c in select_lineage.grain.components if c in orig
    }
    return rowset_grain, all(c in orig for c in select_lineage.grain.components)


def _regrain_rowset_column(
    x: Concept,
    orig: dict[str, Concept],
    rowset_grain: set[str],
    identity_in_outputs: bool,
    default_grain: Grain,
) -> None:
    """A rowset column's keys and grain remapped into the rowset's own
    output space."""
    if x.keys:
        if all(k in orig for k in x.keys):
            x.keys = {orig[k].address if k in orig else k for k in x.keys}
        else:
            x.keys = set()
    if not x.grain.components and rowset_grain and x.address not in rowset_grain:
        x.grain = Grain(components=set(rowset_grain))
        x.keys = set(rowset_grain)
        # A grain-less aggregate (e.g. `sum(x) as total`) inherited the
        # inner aggregate's SINGLE_ROW granularity (abstract grain). Now
        # that it carries the rowset's concrete grain it is one row per
        # grain key — multi-row. Leaving it SINGLE_ROW makes downstream
        # grouping treat it as a grand-total scalar (q54 cross-join bug).
        #
        # Guard `x.address not in rowset_grain`: a column is grain-less for
        # two reasons. An unspecified aggregate (q54) is NOT itself part of
        # the row grain, so it must adopt the rowset grain. But a 1:1
        # passthrough of an already-abstract source (a union/rowset output,
        # which carries no key narrower than the full row) IS listed as a
        # grain component — re-graining it to the full rowset grain makes it
        # self-referential (a pseudo-key of the sibling columns), so a
        # downstream global aggregate over it never collapses and fans out
        # on the row grain (q05). Leave it abstract, mirroring its source.
        x.granularity = Granularity.MULTI_ROW
    elif all(c in orig for c in x.grain.components):
        x.grain = Grain(components={orig[c].address for c in x.grain.components})
    else:
        # A column whose own key the rowset hides (`item_name` without
        # `item_sk`) lives at the rowset's identity: its select grain
        # when every component is an output, else the whole tuple.
        x.grain = (
            Grain(components=set(rowset_grain))
            if identity_in_outputs and rowset_grain
            else default_grain
        )
    # When the source dimension carried no key of its own, its alias is
    # keyed by the source concept itself; remapping that through `orig`
    # (a rowset derived twice from a shared parent) yields a self-key
    # (`p.brand` keyed by `p.brand`). A self-referential key makes the
    # dimension read as already-grouped and drops it from the rowset's
    # grain, collapsing the outer join to 1=1. Strip it so the dimension
    # stays a free grain component, matching the once-derived case.
    if x.keys:
        x.keys.discard(x.address)
    # A value the select computes per row (a window over its groups)
    # carries no keys of its own; in the rowset it is a column of the
    # rowset's rows, keyed by their grain, as an aggregate column is.
    # Keyless and single-row, it reads as one value for the statement.
    if x.purpose == Purpose.METRIC and not x.keys and x.grain.components:
        x.keys = set(x.grain.components) - {x.address}
        x.granularity = Granularity.MULTI_ROW
    # A column of the rowset's identity (`r.v0` grouped by `s`) is no value
    # of its sibling columns: it is a dimension of the rowset's rows.
    if x.purpose == Purpose.METRIC and x.address in rowset_grain:
        x.purpose = Purpose.PROPERTY
        x.keys = set()


def rowset_to_concepts_v2(
    rowset: RowsetDerivationStatement,
    context: RuleContext,
) -> RowsetConceptResult:
    """Derive rowset output concepts via ``context.concepts``.

    Reads source concepts through the parser-owned lookup and returns
    structured alias update records. No parse-time writes to
    ``environment.concepts`` or ``environment.alias_origin_lookup`` occur
    here; ``RowsetStatementPlan.commit`` applies the updates.
    """
    pre_output: list[Concept] = []
    orig: dict[str, Concept] = {}
    orig_map: dict[str, Concept] = {}
    alias_updates: list[AliasUpdate] = []
    for orig_address in rowset.select.output_components:
        _rowset_concept(
            orig_address,
            rowset,
            context,
            pre_output,
            orig,
            orig_map,
            alias_updates,
        )
    select_lineage = rowset.select.as_lineage(context.environment)
    _stamp_rowset_lineage(pre_output, orig_map, rowset, select_lineage)
    if rowset.scalar:
        for x in pre_output:
            x.grain = Grain()
            x.keys = set()
            x.granularity = Granularity.SINGLE_ROW
        return RowsetConceptResult(concepts=pre_output, alias_updates=alias_updates)
    default_grain = Grain.from_concepts([*pre_output])
    rowset_grain, identity_in_outputs = _rowset_identity(select_lineage, orig)
    for x in pre_output:
        _regrain_rowset_column(
            x, orig, rowset_grain, identity_in_outputs, default_grain
        )
    return RowsetConceptResult(
        concepts=pre_output,
        alias_updates=alias_updates,
    )


def apply_alias_updates(
    updates: list[AliasUpdate],
    environment: Environment,
) -> None:
    """Materialize alias updates into the environment during commit.

    This is an allowed parse-time env write: it runs from
    ``RowsetStatementPlan.commit`` as final statement materialization,
    not during hydrate/validate. The corresponding concept store write
    is the only rowset-side exception to the v2 no-mutation rule.
    """
    for update in updates:
        origin = environment.alias_origin_lookup[update.origin_address]
        environment.concepts[update.new_address] = update.concept
        environment.alias_origin_lookup[update.new_address] = dc_replace(
            origin, namespace=f"{update.rowset_name}.{origin.namespace}"
        )
