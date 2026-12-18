"""A volatile value is drawn once per row (`formal/Trilogy/Sharing.lean`).

The renderer inlines a concept's lineage wherever a CTE computes it, so a
concept over `random` named twice in one CTE (an output beside an expression
of it, a WHERE on it, two aggregates of it) is two draws: `select x, x * 2`
disagreed with itself and `where x > 0.5` kept rows by one draw and showed
another. The planner also scans a table once per branch, and each branch drew
its own. Once every other rule has run, so none inlines a draw again:

- a CTE naming a draw twice is split: an inner CTE draws it as a column and
  the CTE reads it from there (`_isolate`);
- a bare scan drawing over a whole table is that table's drawer; a CTE that
  scans the table, or folded it in, reads its rows off the drawer instead
  (`_read_over`), and one drawing over rows a parent passes it looks the draw
  up there by the table's key (`_look_up`);
- two drawing scans of the same rows fold into one (`_fold_twin_draws`).
"""

from __future__ import annotations

from collections import Counter
from dataclasses import is_dataclass, replace

from trilogy.constants import logger
from trilogy.core.enums import VOLATILE_FUNCTIONS, Derivation, JoinType
from trilogy.core.models.build.concept import BuildConcept, get_concept_arguments
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair
from trilogy.core.optimizations.base_optimization import optimization_log
from trilogy.utility import append_new, assume_unique, field_values, unique

COMPONENT = "IsolateVolatileDraws"


def draws(node: object) -> bool:
    """Whether `node`, inline, calls a volatile function (not through the
    concepts it reads)."""
    if isinstance(node, BuildConcept):
        return False
    if isinstance(node, BuildFunction) and node.operator in VOLATILE_FUNCTIONS:
        return True
    if isinstance(node, (list, tuple)):
        return any(draws(x) for x in node)
    if is_dataclass(node) and not isinstance(node, type):
        return any(draws(value) for _, value in field_values(node))
    return False


def _sets(cte: CTE) -> dict[str, list[str]]:
    """The sets this CTE reads by subselect: `existence_source_map` also
    mirrors its columns."""
    return {
        k: v for k, v in cte.existence_source_map.items() if k not in cte.source_map
    }


def _computed(cte: CTE, concept: BuildConcept) -> bool:
    return concept.lineage is not None and not cte.source_map.get(concept.address)


def draws_volatile(cte: CTE | UnionCTE) -> bool:
    """Whether `cte` draws a volatile column, which a consumer must read
    as one value however often it names it."""
    return isinstance(cte, CTE) and any(
        c.derivation == Derivation.BASIC and _computed(cte, c) and draws(c.lineage)
        for c in cte.output_columns
    )


def _roots(cte: CTE) -> list[BuildConcept]:
    roots = list(cte.output_columns)
    if cte.condition is not None:
        roots += cte.condition.row_arguments
    if cte.order_by is not None:
        for item in cte.order_by.items:
            roots += get_concept_arguments(item.expr)
    return roots


def _walk(
    cte: CTE,
    concept: BuildConcept,
    sets: dict[str, list[str]],
    uses: Counter[str],
    reads: dict[str, BuildConcept],
    below: dict[str, set[str]],
) -> set[str]:
    """Count each draw `concept` renders here; collect the columns it reads.
    Lineage is a DAG: a concept met again renders the draws under it again,
    counted from `below` without walking it again."""
    if concept.address in below:
        uses.update(below[concept.address])
        return below[concept.address]
    found: set[str] = set()
    below[concept.address] = found
    if concept.address in sets:
        return found
    if not _computed(cte, concept):
        reads.setdefault(concept.address, concept)
        return found
    assert concept.lineage is not None
    if concept.derivation == Derivation.BASIC and draws(concept.lineage):
        uses[concept.address] += 1
        reads.setdefault(concept.address, concept)
        found.add(concept.address)
    for arg in concept.lineage.concept_arguments:
        found |= _walk(cte, arg, sets, uses, reads, below)
    return found


def _redrawn(cte: CTE) -> dict[str, BuildConcept] | None:
    """The columns an inner CTE must supply so each draw is named once, if
    this CTE names one twice (a GROUP BY renders an output again)."""
    uses: Counter[str] = Counter()
    reads: dict[str, BuildConcept] = {}
    sets = _sets(cte)
    below: dict[str, set[str]] = {}
    for root in _roots(cte):
        _walk(cte, root, sets, uses, reads, below)
    if not uses:
        return None
    if cte.group_to_grain or max(uses.values()) > 1:
        return reads
    return None


def _isolate(cte: CTE) -> CTE | None:
    if (
        cte.rollup_concepts
        or cte.partial_sources
        or cte.grouping_sets is not None
        or cte.join_derived_concepts
    ):
        return None
    reads = _redrawn(cte)
    if reads is None:
        return None
    columns = assume_unique(list(reads.values()))
    inner = replace(
        cte,
        name=f"{cte.name}_draw",
        output_columns=columns,
        condition=None,
        group_to_grain=False,
        hidden_concepts=set(),
        existence_source_map={},
        order_by=None,
        limit=None,
        partial_concepts=[],
        collapsed_filters=None,
        at_grain_aggregates=frozenset(),
        distinct_counts=frozenset(),
    )
    cte.source_map = {
        k: [inner.name] if k in reads else v for k, v in cte.source_map.items()
    }
    for address in reads:
        cte.source_map[address] = [inner.name]
    cte.existence_source_map = {
        k: [inner.name] if k in reads else v
        for k, v in cte.existence_source_map.items()
    }
    named = {
        n
        for m in (cte.source_map, cte.existence_source_map)
        for v in m.values()
        for n in v
    }
    cte.parent_ctes = unique(
        [inner, *[p for p in cte.parent_ctes if p.name in named]], "name"
    )
    cte.source = replace(
        cte.source,
        datasources=[inner.source],
        base_datasource=inner.source,
        joins=[],
        source_map={
            k: {inner.source} if v else v for k, v in cte.source.source_map.items()
        },
    )
    cte.joins = []
    cte.inlined_parents = []
    cte.semi_join_filters = []
    cte.input_provider = None
    cte.input_values = None
    cte.base_name_override = inner.name
    cte.base_alias_override = inner.name
    logger.info(
        optimization_log(
            COMPONENT, f"{cte.name}: draws {sorted(reads)} once in {inner.name}"
        )
    )
    return inner


def _rows(cte: CTE) -> tuple | None:
    """What an ungrouped CTE's rows are: its FROM, joins and WHERE."""
    if cte.group_to_grain or cte.limit is not None or cte.order_by:
        return None
    return (
        cte.base_name,
        cte.base_alias,
        tuple(str(j) for j in cte.joins),
        tuple(sorted(p.name for p in cte.parent_ctes)),
        tuple(sorted(p.name for p in cte.inlined_parents)),
        str(cte.condition),
        tuple(str(s) for s in cte.semi_join_filters),
        frozenset(c.address for c in cte.partial_concepts),
    )


def _drawn(cte: CTE) -> frozenset[str]:
    return frozenset(
        c.address
        for c in cte.output_columns
        if c.derivation == Derivation.BASIC and _computed(cte, c) and draws(c.lineage)
    )


def _covers(keep: CTE, drop: CTE) -> bool:
    present = {c.address for c in keep.output_columns}
    return all(c.address in present for c in drop.output_columns)


def _drawer_of(cte: CTE) -> tuple[BuildDatasource, str] | None:
    """The table `cte` draws over whole, and its token for it: a bare scan
    of it, unfiltered."""
    scan = _scanned(cte)
    if (
        scan is None
        or cte.joins
        or cte.parent_ctes
        or len(cte.inlined_parents) > (scan[2] is not None)
        or cte.condition is not None
        or _rows(cte) is None
        or cte.partial_concepts
        or not _drawn(cte)
    ):
        return None
    return scan[0], scan[1]


def _expose(
    drawer: CTE, table: BuildDatasource, token: str, reads: list[BuildConcept]
) -> None:
    """`drawer` outputs each column of `table` in `reads`."""
    present = {c.address for c in drawer.output_columns}
    nullable = {c.address for c in table.nullable_concepts}
    for column in reads:
        drawer.hidden_concepts.discard(column.address)
        if column.address in present:
            continue
        present.add(column.address)
        if column.address in nullable:
            drawer.nullable_concepts.append(column)
        append_new(drawer.output_columns, column)
        append_new(drawer.source.output_concepts, column)
        drawer.source_map[column.address] = [token]
        drawer.source.source_map[column.address] = {table}


def _scanned(cte: CTE) -> tuple[BuildDatasource, str, DatasourceCTE | None] | None:
    """The table `cte` reads its rows from, the token its columns name it by,
    and the scan it folded the table in from, if it did."""
    for parent in cte.inlined_parents:
        if cte.source_key_for(parent) == cte.base_alias:
            return parent.datasource, cte.source_key_for(parent), parent
    base = cte.source.base_datasource
    if isinstance(base, BuildDatasource) and not cte.joins:
        return base, base.safe_identifier, None
    return None


def _read_over(cte: CTE, drawers: dict[str, tuple[CTE, str]]) -> None:
    """A CTE drawing over a table it scans or folded in reads that table's
    rows and their draws off the table's drawer instead."""
    scan = _scanned(cte)
    if scan is None:
        return
    table, token, folded = scan
    if table.identifier not in drawers:
        return
    drawer, drawn_token = drawers[table.identifier]
    shared = _drawn(cte) & _drawn(drawer)
    if drawer is cte or not shared:
        return
    known = [
        *cte.output_columns,
        *cte.source.input_concepts,
        *cte.source.output_concepts,
    ]
    if folded is not None:
        known += folded.output_columns
    reads = [
        c
        for c in unique(known, "address")
        if token in cte.source_map.get(c.address, [])
    ]
    _expose(drawer, table, drawn_token, reads)
    if folded is not None:
        cte.replace_dependency(folded, drawer)
        # read as a WITH entry, never folded in: the draw is its column
        cte.inlined_parents = [p for p in cte.inlined_parents if p.name != drawer.name]
    if isinstance(cte, DatasourceCTE):
        cte.__class__ = CTE  # type: ignore[assignment]
        del cte.datasource
    cte.add_dependency(drawer)
    stale = {token, table.safe_identifier} | ({folded.name} if folded else set())
    for mapping in (cte.source_map, cte.existence_source_map):
        for address, names in mapping.items():
            mapping[address] = [drawer.name if n in stale else n for n in names]
    for address in shared:
        cte.source_map[address] = [drawer.name]
        cte.source.source_map[address] = {drawer.source}
    cte.source.datasources = [d for d in cte.source.datasources if d is not table] + [
        drawer.source
    ]
    cte.source.base_datasource = drawer.source
    cte.base_name_override = drawer.name
    cte.base_alias_override = drawer.name
    logger.info(
        optimization_log(
            COMPONENT, f"{cte.name} reads {sorted(shared)} off {drawer.name}"
        )
    )


def _node_for(cte: CTE, token: str) -> CTE | UnionCTE | None:
    return next(
        (
            p
            for p in [*cte.parent_ctes, *cte.inlined_parents]
            if cte.source_key_for(p) == token
        ),
        None,
    )


def _look_up(cte: CTE, drawers: dict[str, tuple[CTE, str]]) -> None:
    """A CTE drawing over rows a parent passes it, carrying the grain key of
    a table that has a drawer, looks the draw up there by that key: the draw
    is one value per row of the table."""
    for drawer, token in drawers.values():
        table = _scanned(drawer)
        if drawer is cte or table is None:
            continue
        grain = table[0].grain.components
        for concept in list(cte.output_columns):
            if concept.address not in _drawn(cte) & _drawn(drawer):
                continue
            assert concept.lineage is not None
            carried = [*concept.lineage.concept_arguments, *cte.output_columns]
            keys = list({k.address: k for k in carried if k.address in grain}.values())
            sources = [cte.source_map.get(k.address, []) for k in keys]
            if {k.address for k in keys} != grain or any(len(s) != 1 for s in sources):
                continue
            nodes = [_node_for(cte, s[0]) for s in sources]
            if any(n is None or n is drawer for n in nodes):
                continue
            _expose(drawer, table[0], token, keys)
            cte.add_dependency(drawer)
            cte.joins.append(
                Join(
                    right=drawer,
                    join_type=JoinType.LEFT_OUTER,
                    pairs=[
                        ConceptPair(left=k, right=k, node=n)
                        for k, n in zip(keys, nodes)
                        if n is not None
                    ],
                )
            )
            cte.source_map[concept.address] = [drawer.name]
            cte.source.source_map[concept.address] = {drawer.source}
            logger.info(
                optimization_log(
                    COMPONENT,
                    f"{cte.name} looks {concept.address} up off {drawer.name}",
                )
            )


def _fold_twin_draws(
    output: list[CTE | UnionCTE], root_cte: CTE | UnionCTE, inlined: set[str]
) -> list[CTE | UnionCTE]:
    """Two CTEs drawing one value over the same rows (a row read beside a
    group of those rows) draw it once: the second folds into the first, when
    the first outputs every column the second does."""
    kept: dict[tuple, CTE] = {}
    dropped: list[CTE] = []
    for cte in output:
        if not isinstance(cte, CTE) or cte is root_cte or cte.name in inlined:
            continue
        rows = _rows(cte)
        drawn = _drawn(cte)
        if rows is None or not drawn:
            continue
        twin = next((k for r, k in kept.items() if r == rows), None)
        if twin is None or not drawn & _drawn(twin) or not _covers(twin, cte):
            kept.setdefault(rows, cte)
            continue
        twin.hidden_concepts &= cte.hidden_concepts
        for consumer in output:
            if isinstance(consumer, CTE) and any(
                p.name == cte.name for p in consumer.parent_ctes
            ):
                consumer.replace_dependency(cte, twin)
        dropped.append(cte)
        logger.info(optimization_log(COMPONENT, f"{cte.name} folds into {twin.name}"))
    return [c for c in output if c not in dropped]


def isolate_volatile_draws(
    input: list[CTE | UnionCTE], root_cte: CTE | UnionCTE
) -> list[CTE | UnionCTE]:
    """Split every CTE that names a volatile draw twice. Runs last: a rule
    that later moved a WHERE or folded a CTE would inline the draw again."""
    output = list(input)
    inlined = {p.name for c in output if isinstance(c, CTE) for p in c.inlined_parents}
    pending = [root_cte, *[c for c in input if c is not root_cte]]
    while pending:
        cte = pending.pop()
        if not isinstance(cte, CTE):
            continue
        inner = _isolate(cte)
        if inner is not None:
            output.append(inner)
            pending += [inner, cte]
    drawers: dict[str, tuple[CTE, str]] = {}
    for cte in output:
        if isinstance(cte, CTE) and (drawn := _drawer_of(cte)) is not None:
            drawers.setdefault(drawn[0].identifier, (cte, drawn[1]))
    everything = [*output, *([root_cte] if root_cte not in output else [])]
    for cte in everything:
        if isinstance(cte, CTE):
            _read_over(cte, drawers)
    for cte in everything:
        if isinstance(cte, CTE):
            _look_up(cte, drawers)
    return _fold_twin_draws(output, root_cte, inlined)
