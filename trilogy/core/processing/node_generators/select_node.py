from collections.abc import Iterable

from trilogy.constants import logger
from trilogy.core.enums import Derivation, FunctionType
from trilogy.core.exceptions import NoDatasourceException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    CanonicalBuildConceptList,
)
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.processing.aggregate_rollup import (
    holds_every_kept_row,
    source_rollup_concepts,
)
from trilogy.core.processing.node_generators.select_merge_node import (
    gen_select_merge_node,
)
from trilogy.core.processing.nodes import (
    StrategyNode,
)
from trilogy.core.processing.utility import padding

LOGGER_PREFIX = "[GEN_SELECT_NODE]"


def root_is_unsourced(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """A ROOT concept no datasource in the environment binds, under any
    spelling."""
    if concept.derivation != Derivation.ROOT:
        return False
    if concept.canonical_address in environment.materialized_canonical_concepts:
        return False
    return not any(_pseudonym_is_sourced(p, environment) for p in concept.pseudonyms)


def validate_query_is_resolvable(
    addresses: Iterable[str],
    environment: BuildEnvironment,
) -> None:
    """A requested unsourced ROOT is a model defect no planner can repair: no
    retry with other conditions or a wider output set will conjure a column.
    Say so."""
    for address in addresses:
        concept = environment.concepts.get(address)
        # Locally derived, or a pseudonym spelling: not this concept's own claim.
        if concept is None or concept.address != address:
            continue
        if not root_is_unsourced(concept, environment):
            continue
        pinned = _stored_pinned_readers(concept, environment)
        if pinned:
            raise NoDatasourceException(
                f"{pinned[0].address} is stored only at its own grain "
                f"({', '.join(sorted(pinned[0].keys or ()))}); this select's grain "
                "is not that, so it is evaluated on the select's row instead "
                f"(a grain pin), which reads {concept.address}, a concept no "
                "datasource binds. Select it beside the keys it is stored at, or "
                f"bind {concept.address}."
            )
        raise NoDatasourceException(
            f"No datasource exists for root concept {concept}, and no resolvable "
            f"pseudonyms found from {concept.pseudonyms}. This query is "
            "unresolvable from your environment. Check your datasources and "
            "imports to make sure this concept is bound."
        )


def _stored_pinned_readers(
    root: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Values this statement pins to its own grain that read `root`, though
    a datasource persists them at theirs (`grain_pin`)."""
    stored = {
        column.concept.address
        for datasource in environment.datasources.values()
        for column in datasource.columns
    }
    return [
        concept
        for concept in environment.concepts.values()
        if isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.GRAIN_PIN
        and concept.address in stored
        and root.address in {a.address for a in concept.lineage.concept_arguments}
    ]


def _pseudonym_is_sourced(address: str, environment: BuildEnvironment) -> bool:
    concept = environment.alias_origin_lookup.get(address) or environment.concepts.get(
        address
    )
    if concept is None:
        return False
    # A non-ROOT pseudonym is derivable; a ROOT one needs its own column.
    return (
        concept.derivation != Derivation.ROOT
        or concept.canonical_address in environment.materialized_canonical_concepts
    )


def gen_select_node(
    concepts: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    depth: int,
    accept_partial: bool = False,
    fail_if_not_found: bool = True,
    conditions: BuildWhereClause | None = None,
    outputs: list[BuildConcept] | None = None,
) -> StrategyNode | None:
    """`outputs`, when given, are the `concepts` that survive `conditions`: the
    rest are read only by the WHERE, so they set no grain."""
    datasources = g.scope.datasources
    target_grain = BuildGrain.from_concepts(outputs or concepts)
    rollup_materialized = {
        concept.canonical_address
        for datasource in [*datasources, *g.datasources.values()]
        if holds_every_kept_row(datasource, conditions)
        for concept in source_rollup_concepts(
            datasource=datasource,
            requested_concepts=concepts,
            concepts_by_address=environment.concepts,
            datasources=datasources,
            conditions=conditions,
            target_grain=target_grain,
        )
    }
    all_lcl = CanonicalBuildConceptList(concepts=concepts)
    # search all concepts here, including partial
    materialized_lcl = CanonicalBuildConceptList(
        concepts=[
            x
            for x in concepts
            if x.canonical_address in environment.materialized_canonical_concepts
            or x.canonical_address in rollup_materialized
            or x.derivation == Derivation.CONSTANT
        ]
    )
    if materialized_lcl != all_lcl:
        missing = all_lcl.difference(materialized_lcl)
        logger.info(
            f"{padding(depth)}{LOGGER_PREFIX} Skipping select node generation for {concepts}"
            f" as it + optional includes non-materialized concepts (looking for all {all_lcl}, missing {missing})."
        )
        validate_query_is_resolvable(missing, environment)
        if fail_if_not_found:
            raise NoDatasourceException(f"No datasource exists for {concepts}")
        return None

    return gen_select_merge_node(
        concepts,
        g=g,
        environment=environment,
        depth=depth,
        accept_partial=accept_partial,
        conditions=conditions,
        outputs=outputs,
    )
