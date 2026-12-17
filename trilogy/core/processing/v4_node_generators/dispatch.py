"""Per-derivation generator registry for the v4 walker. Every generator takes
explicit parent StrategyNodes (decided by stage 2, the group graph) instead of
a `source_concepts` callback."""

from collections.abc import Callable
from dataclasses import dataclass

from trilogy.core.enums import Derivation
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.nodes import StrategyNode
from trilogy.core.processing.v4_helper.history import V4History

from .aggregate import gen_aggregate
from .basic import gen_basic
from .constant import gen_constant
from .filter import gen_filter
from .group_to import gen_group_to
from .recursive import gen_recursive
from .root import gen_root
from .rowset import gen_rowset
from .subselect import gen_subselect
from .union import gen_union
from .unnest import gen_unnest
from .window import gen_window

GeneratorFn = Callable[..., "StrategyNode | None"]


# Every group-level derivation the v4 walker can emit has a native generator.
# MULTISELECT is intentionally absent: it never reaches here. A top-level
# multiselect/union TVF is intercepted in `concept_strategies_v4._search_concepts`
# (`multiselect.gen_multiselect` / `union_select.gen_union_select`), and a
# rowset-wrapped one is planned inside `rowset.resolve_rowset`. An unknown
# derivation reaching `build_node` is a real bug.
_GENERATORS: dict[Derivation, GeneratorFn] = {
    Derivation.ROOT: gen_root,
    Derivation.BASIC: gen_basic,
    Derivation.AGGREGATE: gen_aggregate,
    Derivation.WINDOW: gen_window,
    Derivation.FILTER: gen_filter,
    Derivation.CONSTANT: gen_constant,
    Derivation.UNNEST: gen_unnest,
    Derivation.UNION: gen_union,
    Derivation.SUBSELECT: gen_subselect,
    Derivation.GROUP_TO: gen_group_to,
    Derivation.ROWSET: gen_rowset,
    Derivation.RECURSIVE: gen_recursive,
}


def build_node(
    *,
    derivation: Derivation,
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    conditions: BuildWhereClause | None,
    preexisting_conditions: BuildWhereClause | None = None,
    intrinsic_filter_pushdown: bool = True,
    existence_source: bool = False,
    collapse_to_grain: bool = True,
    set_filter_pushdown: bool = False,
    grain_keys: frozenset[str] = frozenset(),
    complete_partials: bool = True,
    history: V4History,
    g: ReferenceGraph,
    staged_conditions: list[BuildWhereClause] | None = None,
    depth: int = 0,
    arm_local: bool = False,
) -> StrategyNode | None:
    """Dispatch on `derivation`. Only the generators that re-enter the planner
    take `history` (ROOT for datasource selection, ROWSET and SUBSELECT for
    their nested selects) and `g` (ROOT, SUBSELECT and FILTER; a rowset body
    builds its own graph); the rest ignore them. `depth` only indents the trace of a
    nested plan.

    `preexisting_conditions` means "an ancestor already applied this, don't
    re-emit it" everywhere EXCEPT ROOT, which re-sources from datasources
    instead of consuming `parents`; there it means the opposite, and gen_root
    must apply it to whatever it re-plans.

    Every group-level derivation is native; an unknown one is a real bug, so
    we raise rather than degrade (there is no fallback planner)."""
    fn = _GENERATORS.get(derivation)
    if fn is None:
        raise ValueError(
            f"No v4 node generator for derivation {derivation!r}; "
            f"known: {sorted(d.value for d in _GENERATORS)}"
        )
    options = _NodeOptions(
        preexisting_conditions,
        intrinsic_filter_pushdown,
        existence_source,
        collapse_to_grain,
        set_filter_pushdown,
        grain_keys,
        complete_partials,
        history,
        g,
        staged_conditions,
        depth,
        arm_local,
    )
    keywords = _KEYWORDS.get(derivation, _preexisting_keywords)(options)
    return fn(outputs, parents, environment, conditions, **keywords)


@dataclass(frozen=True)
class _NodeOptions:
    """Every option `build_node` takes; each derivation's generator reads its
    own share."""

    preexisting_conditions: BuildWhereClause | None
    intrinsic_filter_pushdown: bool
    existence_source: bool
    collapse_to_grain: bool
    set_filter_pushdown: bool
    grain_keys: frozenset[str]
    complete_partials: bool
    history: V4History
    g: ReferenceGraph
    staged_conditions: list[BuildWhereClause] | None
    depth: int
    arm_local: bool


def _root_keywords(o: _NodeOptions) -> dict[str, object]:
    # ROOT re-sources from datasources rather than from `parents`, so any
    # atom an ancestor group applied is absent from the rows it plans;
    # `gen_root` needs to know about it, not just record it.
    return {
        "preexisting_conditions": o.preexisting_conditions,
        "complete_partials": o.complete_partials,
        "history": o.history,
        "g": o.g,
        "staged_conditions": o.staged_conditions,
        "arm_local": o.arm_local,
    }


def _rowset_keywords(o: _NodeOptions) -> dict[str, object]:
    return {"history": o.history, "depth": o.depth}


def _subselect_keywords(o: _NodeOptions) -> dict[str, object]:
    return {
        "preexisting_conditions": o.preexisting_conditions,
        "history": o.history,
        "g": o.g,
    }


def _filter_keywords(o: _NodeOptions) -> dict[str, object]:
    return {
        "preexisting_conditions": o.preexisting_conditions,
        "intrinsic_filter_pushdown": o.intrinsic_filter_pushdown,
        "existence_source": o.existence_source,
        "collapse_to_grain": o.collapse_to_grain,
        "set_filter_pushdown": o.set_filter_pushdown,
        "grain_keys": o.grain_keys,
        "g": o.g,
    }


def _preexisting_keywords(o: _NodeOptions) -> dict[str, object]:
    return {"preexisting_conditions": o.preexisting_conditions}


_KEYWORDS: dict[Derivation, Callable[[_NodeOptions], dict[str, object]]] = {
    Derivation.ROOT: _root_keywords,
    Derivation.ROWSET: _rowset_keywords,
    Derivation.SUBSELECT: _subselect_keywords,
    Derivation.FILTER: _filter_keywords,
}
