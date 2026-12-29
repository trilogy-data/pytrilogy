"""The errors raised when a query's concepts or filters cannot be connected,
with the hints they carry."""

from typing import TYPE_CHECKING

from trilogy.constants import VIRTUAL_CONCEPT_PREFIX
from trilogy.core.enums import Derivation
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    UnresolvableQueryException,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_implication import (
    conditions_mutually_exclusive,
)
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.models.build.lineage import BuildRowsetItem, BuildRowsetLineage
from trilogy.core.processing.disconnected_components import (
    _aggregate_grain_only_parents,
    _bound_addresses,
    _crossjoinable,
    _reading_anchors,
    disconnected_components,
)
from trilogy.core.processing.disconnected_hints import (
    _rowset_join_advice,
    connected_equivalent_suggestions,
    membership_span_note,
    rowset_relation_hints,
)
from trilogy.core.processing.discovery_utility import (
    READ_THROUGH_DERIVATIONS,
    _alias_source,
    _anchor_nodes,
    _output_is_rootless,
    _scalar_rooted,
    _strip_default_namespace,
    get_upstream_concepts,
)
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.graph_models import ReferenceGraph


def _rowset_handles_read_by_scalars(
    outputs: list[BuildConcept],
) -> list[BuildConcept]:
    """Multi-row rowset handles a single-row output aggregates over.

    ``disconnected_components`` skips a scalar as freely crossjoinable, which
    holds with no WHERE. With one, `sum(rs.amt) where cat = 'a'` has a row
    population to define, and it is the handle's rows: the WHERE must reach
    THEM. Walk the scalar's lineage down to the first multi-row concept; a
    handle found there is what the output anchors on. A single-row handle (a
    scalar rowset) is a keyless join and stays skipped."""
    found: dict[str, BuildConcept] = {}
    for output in outputs:
        if not _crossjoinable(output) or output.derivation == Derivation.ROWSET:
            continue
        stack = list(output.concept_arguments)
        seen: set[str] = set()
        while stack:
            arg = stack.pop()
            if arg.address in seen:
                continue
            seen.add(arg.address)
            if arg.derivation == Derivation.ROWSET:
                if not _crossjoinable(arg):
                    found.setdefault(arg.address, arg)
                continue
            if _crossjoinable(arg):
                stack.extend(arg.concept_arguments)
    return list(found.values())


def _rowset_grain_keys(
    outputs: list[BuildConcept], grain_only: dict[str, set[str]]
) -> list[BuildConcept]:
    """Rowset handles an output aggregate is grouped `by` without reading them
    (`sum(x) by rs.key`). A grain-only key is no join edge, but grouping by a
    rowset's rows pairs them with the measure's, and that pairing needs a
    declared join."""
    found: dict[str, BuildConcept] = {}
    stack = list(outputs)
    seen: set[str] = set()
    while stack:
        concept = stack.pop()
        if concept.address in seen or concept.derivation == Derivation.ROWSET:
            continue
        seen.add(concept.address)
        keys = grain_only.get(concept.address, set())
        for arg in concept.concept_arguments:
            if arg.address in keys and arg.derivation == Derivation.ROWSET:
                found.setdefault(arg.address, arg)
            elif arg.derivation in READ_THROUGH_DERIVATIONS:
                stack.append(arg)
    return list(found.values())


def _is_global_aggregate_gate(
    group: list[BuildConcept], output_addresses: set[str]
) -> bool:
    """True when a disconnected subgraph is a pure WHERE aggregate gate rather
    than a missing join: every member is an aggregate row-arg (not an output).
    The planner bridges such a gate via its grain and cross-joins the constant
    outputs. A disconnected raw-column arg implies a row-level correlation
    that genuinely needs a join, so it is NOT a gate and must still raise."""
    return all(
        c.address not in output_addresses and c.derivation == Derivation.AGGREGATE
        for c in group
    )


def raise_if_disconnected_for(
    outputs: list[BuildConcept],
    conditions: "BuildWhereClause | None",
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    line_number: int | None = None,
    excluded_addresses: frozenset[str] = frozenset(),
    scope: "BuildRowsetLineage | None" = None,
    comp_of: dict[str, int] | None = None,
) -> None:
    """Connectivity gate for a select's required concepts (outputs plus WHERE
    row args): raise the typed subgraph error when they span unconnected
    reference-graph components. Crossjoinable concepts are skipped by
    ``disconnected_components``. A disconnected subgraph consisting solely of
    aggregate WHERE row-args is a global filter gate, not a missing join, and
    is dropped before counting (``_is_global_aggregate_gate``). Shared by the
    top-level select and nested rowset inner selects so the diagnostic is
    identical; ``scope`` is the rowset whose body this select is, if any."""
    concepts = list(outputs)
    output_addresses = {c.address for c in concepts}
    outputs_rootless = _output_is_rootless(outputs)
    if conditions:
        concepts += [
            c for c in conditions.row_arguments if c.address not in output_addresses
        ]
        # a WHERE gives a scalar's rows a population to define: a scalar over
        # a rowset handle anchors on the handle, and is not an EXISTS gate
        if any(not _crossjoinable(c) for c in concepts):
            handles = _rowset_handles_read_by_scalars(outputs)
            if handles:
                outputs_rootless = False
                output_addresses |= {c.address for c in handles}
                concepts = unique(concepts + handles, "address")
    grain_only = _aggregate_grain_only_parents(environment)
    bound = _bound_addresses(g)
    grain_keys = _rowset_grain_keys(outputs, grain_only)
    output_addresses |= {c.address for c in grain_keys}
    concepts = unique(concepts + grain_keys, "address")
    subgraphs = disconnected_components(
        environment,
        concepts,
        g,
        excluded_addresses=excluded_addresses,
        grain_only=grain_only,
        bound=bound,
        comp_of=comp_of,
    )
    # what an output reads is the output's own demand, never a WHERE gate
    required = output_addresses | {
        anchor.address
        for output in outputs
        for anchor in _reading_anchors(output, grain_only, bound)
    }
    subgraphs = [
        grp
        for grp in subgraphs
        if not _is_global_aggregate_gate(grp, required)
        and not (outputs_rootless and all(c.address not in required for c in grp))
    ]
    if len(subgraphs) > 1:
        message = format_disconnected_subgraphs_error(
            subgraphs, environment, g, line_number, excluded_addresses
        )
        note = membership_span_note(conditions, subgraphs, environment, g)
        if note:
            message = f"{message}\n{note}"
        hints = rowset_relation_hints(subgraphs, environment, g, excluded_addresses)
        if hints:
            message += _rowset_join_advice(hints, scope, conditions, subgraphs)
        raise DisconnectedConceptsException(
            message,
            subgraphs=[[c.address for c in group] for group in subgraphs],
        )


def format_disconnected_subgraphs_error(
    subgraphs: list[list[BuildConcept]],
    environment: BuildEnvironment | None = None,
    g: "ReferenceGraph | None" = None,
    line_number: int | None = None,
    excluded_addresses: frozenset[str] = frozenset(),
) -> str:
    def label(concept: BuildConcept) -> str:
        # name the model path behind a select alias, which is what the
        # reader has to re-route
        source = _alias_source(concept)
        shown = _strip_default_namespace(concept.address)
        if source is concept:
            return shown
        return f"{shown} (= {_strip_default_namespace(source.address)})"

    def render(group: list[BuildConcept]) -> str:
        labels = sorted(label(c) for c in group)
        # drop internal _virt_* scaffolding, but keep raw if that empties a group
        cleaned = [a for a in labels if VIRTUAL_CONCEPT_PREFIX not in a]
        return "{" + ", ".join(cleaned or labels) + "}"

    rendered = "; ".join(render(group) for group in subgraphs)
    location = f" (statement at line {line_number})" if line_number else ""
    head = (
        "Discovery error: cannot merge all concepts into one connected query"
        f"{location}. The requested concepts split into {len(subgraphs)} "
        f"disconnected subgraphs: {rendered}."
    )

    suggestions = (
        connected_equivalent_suggestions(environment, subgraphs, g, excluded_addresses)
        if environment is not None and g is not None
        else []
    )
    if suggestions:
        lines = "\n".join(
            f"  - {disc} is disconnected, did you mean `{conn}`? "
            "(connected to the other concepts)"
            for disc, conn in suggestions
        )
        example = suggestions[0][1]
        return (
            f"{head}\n{lines}\nThese look like separately-imported copies of models "
            "already reachable through a connected import; chain through that path "
            f"(e.g. `{example}`) instead of importing a second, disconnected copy."
        )
    return f"{head} Are you missing a join or merge statement to relate them?"


def _filter_hidden_concepts(
    output_concepts: list[BuildConcept],
) -> list[BuildConcept]:
    """The concepts a FILTER output hides inside its lineage: the value it
    filters and its ``? <cond>`` row-arguments. The top-level disconnect check
    only sees outputs + WHERE row-args, so a filter whose condition can't be
    related to the value it filters never splits; it dead-ends on the opaque
    virtual address. Surfacing these lets the reachability check see it."""
    extra: list[BuildConcept] = []
    for c in output_concepts:
        if not isinstance(c.lineage, BuildFilterItem):
            continue
        extra.extend(c.lineage.content_concept_arguments)
        extra.extend(c.lineage.where.row_arguments)
    return extra


def filter_disconnect_context(output_concepts: list[BuildConcept]) -> str:
    """Context appended to the disconnected-subgraphs message when the split
    runs through a filter on a rowset output: names the concrete ways to relate
    the filtered value and the condition concept (pull the condition into the
    rowset, compare via a membership set, or join the rowset back to the
    source). Empty string when no such filter is involved."""
    for c in output_concepts:
        if not isinstance(c.lineage, BuildFilterItem):
            continue
        content = c.lineage.content
        if not isinstance(content, BuildConcept) or not isinstance(
            content.lineage, BuildRowsetItem
        ):
            continue
        rs = content.lineage.rowset
        missing = unique(
            [
                a
                for a in c.lineage.where.row_arguments
                if a.address not in set(rs.derived_concepts)
            ],
            "address",
        )
        if missing:
            names = ", ".join(f"`{a.address}`" for a in missing)
            return (
                f" Here {names} is referenced only inside a filter on rowset output "
                f"`{content.address}` (rowset `{rs.name}`), and isn't related to it "
                f"without a join. Relate them by adding {names} to rowset `{rs.name}`"
                "'s select, by an existence comparison against a base-concept set "
                f"(e.g. `{content.address} in (<base concept> ? <condition>)`), or by "
                "joining the rowset back to the source."
            )
    return ""


def _reachable_components(
    concept: BuildConcept,
    environment: BuildEnvironment,
    comp_of: dict[str, int],
) -> set[int]:
    """Component ids the concept's own row sources land in, walking its whole
    lineage. A single-row aggregate has no component of its own; its sources do."""
    found: set[int] = set()
    for address in {concept.address} | get_upstream_concepts(concept):
        resolved = environment.concepts.get(address)
        if resolved is None or _crossjoinable(resolved):
            continue
        for node in _anchor_nodes(resolved):
            if node in comp_of:
                found.add(comp_of[node])
    return found


def raise_if_where_outside_partitions(
    outputs: list[BuildConcept],
    conditions: "BuildWhereClause | None",
    environment: BuildEnvironment,
) -> None:
    """Post-failure refiner: every source of some output's root is a partial
    whose `complete where` the WHERE excludes, so no source holds those rows."""
    if conditions is None:
        return
    datasources = list(environment.datasources.values())
    for output in outputs:
        for address in sorted({output.address} | get_upstream_concepts(output)):
            binding = [
                ds
                for ds in datasources
                if any(c.address == address for c in ds.output_concepts)
            ]
            if binding and all(
                ds.non_partial_for is not None
                and any(c.address == address for c in ds.partial_concepts)
                and conditions_mutually_exclusive(
                    conditions.conditional, ds.non_partial_for.conditional
                )
                for ds in binding
            ):
                scopes = "; ".join(
                    f"{ds.name} (complete where {ds.non_partial_for.conditional})"
                    for ds in binding
                    if ds.non_partial_for is not None
                )
                raise UnresolvableQueryException(
                    f"Query is unresolvable: the WHERE ({conditions.conditional})"
                    f" falls outside every source of"
                    f" {_strip_default_namespace(address)}: {scopes}."
                )


def raise_if_where_population_split(
    outputs: list[BuildConcept],
    conditions: "BuildWhereClause | None",
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    comp_of: dict[str, int],
    line_number: int | None = None,
) -> None:
    """Post-failure refiner: a top-level WHERE defines ONE row population, so every
    output must read from a source the filter can reach.

    ``raise_if_disconnected_for`` skips single-row outputs as freely crossjoinable.
    That is right with no WHERE (two scalar aggregates over unrelated models are a
    well-defined cross join) and wrong with one, because an output whose source no
    join relates to the filter would ride through silently unfiltered. Anchor those
    skipped outputs by their upstream row sources instead and name the split.
    Checked before discovery, which would otherwise plan the stranded output as an
    unfiltered cross join under an EXISTS gate. Scalars over grain-() roots read
    one row whatever the WHERE selects, so the EXISTS gate is all they need. So
    does a value only a table holds that the WHERE itself tests: what it is
    computed from is in no source to be related."""
    # the v4 helpers import this module
    from trilogy.core.processing.v4_helper.materialized_scan import only_stored

    if conditions is None:
        return
    filter_args = [c for c in conditions.row_arguments if not _crossjoinable(c)]
    if not filter_args:
        return
    filter_components: set[int] = set()
    for arg in filter_args:
        filter_components |= _reachable_components(arg, environment, comp_of)
    if not filter_components:
        return
    tested = {c.address for c in conditions.row_arguments}
    stranded = [
        c
        for c in outputs
        if not _scalar_rooted(c)
        and not (c.address in tested and only_stored(c, environment))
        and (components := _reachable_components(c, environment, comp_of))
        and not components & filter_components
    ]
    if not stranded:
        return
    filter_addrs = sorted(_strip_default_namespace(c.address) for c in filter_args)
    stranded_addrs = sorted(_strip_default_namespace(c.address) for c in stranded)
    location = f" (statement at line {line_number})" if line_number else ""
    raise DisconnectedConceptsException(
        f"WHERE input(s) {filter_addrs} cannot restrict output(s) "
        f"{stranded_addrs}{location}: no join or merge relates the filter's source "
        "to the source of those outputs, so the WHERE has no single row population "
        "to define -- the outputs would cross-join in unfiltered. Add a join/merge "
        "relating them, or scope the filter to the source it belongs to with an "
        "inline filtered aggregate (e.g. `sum(x ? <condition>)`).",
        subgraphs=[
            [c.address for c in stranded],
            [c.address for c in filter_args],
        ],
    )


def raise_if_filter_disconnected(
    output_concepts: list[BuildConcept],
    environment: BuildEnvironment,
    g: "ReferenceGraph",
    extra_required: list[BuildConcept] | None = None,
    comp_of: dict[str, int] | None = None,
) -> None:
    """Re-run the reachability check with FILTER outputs' hidden condition
    concepts surfaced (see ``_filter_hidden_concepts``). When that splits the
    set, raise the standard named-subgraph error plus a rowset-filter-specific
    hint. No-op otherwise, so the caller falls through to the generic error."""
    # Drop the FILTER outputs themselves: their connectivity is fully captured by
    # the surfaced content + condition concepts, and the virtual filter concept
    # has no condition edges in the graph (see add_concept), so keeping it would
    # surface a bare `_virt_*` orphan subgraph when its content is islanded.
    real_outputs = [
        c for c in output_concepts if not isinstance(c.lineage, BuildFilterItem)
    ]
    required = unique(
        real_outputs
        + list(extra_required or [])
        + _filter_hidden_concepts(output_concepts),
        "address",
    )
    groups = disconnected_components(environment, required, g, comp_of=comp_of)
    if len(groups) > 1:
        raise DisconnectedConceptsException(
            format_disconnected_subgraphs_error(groups, environment, g)
            + filter_disconnect_context(output_concepts),
            subgraphs=[[c.address for c in group] for group in groups],
        )
