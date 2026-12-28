"""A select showing a one-row value: a constant row, with the one-row values
and the select's rows LEFT joined onto it.

Every side is searched under the WHERE, so the filter runs beneath the
aggregates and nothing above the join can drop the row but the HAVING:

- a total: the rows the WHERE kept, aggregated, in one graph with the select's
  rows where neither side alone reads a summary;
- a stored `<*>` scalar or a constant beside a total: itself, unfiltered;
- a scalar or a constant with no total: joined to the condition set, so it is
  shown exactly where the WHERE kept a row.

A build (`rows_only`) writes the select's rows alone: the one-row values are
joined onto them, so where there are none it writes none.

The optimizer drops the constant where a side always has its row
(`drop_constant_base`).
"""

from dataclasses import dataclass, replace

from trilogy.core.constants import INTERNAL_NAMESPACE
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFunction,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildSelectLineage,
)
from trilogy.core.models.core import DataType
from trilogy.core.processing.discovery_utility import row_reads
from trilogy.core.processing.nodes import GroupNode, SelectNode, StrategyNode
from trilogy.core.processing.unrecorded_rows import without_records
from trilogy.core.processing.utility import walk_lineage
from trilogy.core.processing.v4_helper import BuildInfo, V4History
from trilogy.core.processing.v4_helper.final_totals import join_onto
from trilogy.core.processing.v4_helper.one_row_values import (
    SelectSides,
    is_single,
    select_sides,
)
from trilogy.utility import unique

# the record a total over a literal reads: `count(1)` counts the condition set
ONE = BuildConcept(
    name="_one",
    canonical_name="_one",
    namespace=INTERNAL_NAMESPACE,
    datatype=DataType.INTEGER,
    purpose=Purpose.CONSTANT,
    build_is_aggregate=False,
    derivation=Derivation.CONSTANT,
    granularity=Granularity.SINGLE_ROW,
    grain=BuildGrain(),
    lineage=BuildFunction(
        operator=FunctionType.CONSTANT,
        output_data_type=DataType.INTEGER,
        output_purpose=Purpose.CONSTANT,
        arguments=[1],
        arg_count=1,
    ),
)


@dataclass
class _Search:
    history: V4History
    environment: BuildEnvironment
    depth: int
    g: ReferenceGraph
    conditions: list[BuildWhereClause]
    staged: list[BuildWhereClause] | None
    kept: BuildWhereClause | None = None
    read_stored: bool = True

    def run(
        self,
        concepts: list[BuildConcept],
        filtered: bool = True,
        shown_totals: frozenset[str] = frozenset(),
    ) -> BuildInfo:
        # the planner re-enters here from its nested-select generators
        from trilogy.core.processing.concept_strategies_v4 import search_concepts

        return search_concepts(
            mandatory_list=concepts,
            history=self.history,
            environment=self.environment,
            depth=self.depth,
            g=self.g,
            conditions=self.conditions if filtered else [],
            staged_conditions=self.staged if filtered else None,
            shown_totals=shown_totals,
            read_stored=self.read_stored,
        )

    def totals(self, totals: list[BuildConcept]) -> list[StrategyNode] | BuildInfo:
        """The totals' nodes, each one row or, past a gate, none."""
        # `(count(id) by *) ? c` is no row where the total fails `c`
        sure = [t for t in totals if isinstance(t.lineage, BuildAggregateWrapper)]
        found: list[StrategyNode] = []
        # `count(1)` reads one row: planned with `sum(x)` it costs a scan more
        one_row = [t for t in sure if all(is_single(a) for a in _total_arguments(t))]
        over_rows = [t for t in sure if t not in one_row]
        for group in (over_rows, one_row, [t for t in totals if t not in sure]):
            if not group:
                continue
            if group is one_row and self._kept_without_rows():
                info = self._over_one_row(group)
            else:
                named = group[0] in sure and self.conditions
                shown = frozenset(t.address for t in group if named)
                info = self.run(group, shown_totals=shown)
            node = info.strategy_node
            if node is None:
                return info
            # a one-row value it read to test is not its to show
            node.set_output_concepts(unique(group, "address"))
            found.append(node)
        return found

    def _kept_without_rows(self) -> bool:
        """The WHERE reads rows, yet may be true over none (`fun > 5 or x > 1`)."""
        return (
            self.kept is not None
            and without_records(self.kept) is not None
            and not all(is_single(r) for reads in self._atom_reads() for r in reads)
        )

    def _over_one_row(self, totals: list[BuildConcept]) -> BuildInfo:
        """Totals of one-row values, over those as a select shows them."""
        values = [a for t in totals for a in _total_arguments(t)]
        sides = SelectSides(scalars=values, rows=[self.one()], kept=self.kept)
        info = _search_sides(self, sides, unique([*values, self.one()], "address"))
        if info.strategy_node is None:
            return info
        return BuildInfo(
            strategy_node=GroupNode(
                output_concepts=totals,
                input_concepts=info.strategy_node.usable_outputs,
                environment=self.environment,
                parents=[info.strategy_node],
                force_group=True,
                depth=self.depth,
            )
        )

    def _atom_reads(self) -> list[list[BuildConcept]]:
        return [
            row_reads(atom)
            for clause in self.conditions
            for atom in decompose_condition(clause.conditional)
        ]

    def summarized(self, concepts: list[BuildConcept], records: set[str]) -> bool:
        """Summaries and dimensions answer `concepts` over the rows the WHERE
        keeps, no table holding the `records` read."""
        where = [r for clause in self.conditions for r in clause.row_arguments]
        read = unique([*concepts, *where], "address")
        roots = self.stored(concepts).union(
            *(
                self.stored([tested, *tested.lineage.by], [])
                for tested in _aggregates(where, frozenset())
                if isinstance(tested.lineage, BuildAggregateWrapper)
            )
        )
        if _over_records(read, roots):
            return False
        held = {
            c.address
            for source in self.g.scope.datasources
            if not records <= {c.address for c in source.output_concepts}
            for c in source.output_concepts
        }
        return _columns(read, roots) <= held

    def computes_groups(self, sides: SelectSides) -> bool:
        """A summary is read, and the rows or the WHERE group records: each
        value it holds is gated and joined apart from theirs."""
        where = [r for clause in self.conditions for r in clause.row_arguments]
        return bool(self.stored([*sides.rows, *sides.totals])) and any(
            not is_single(a) for a in _aggregates([*sides.rows, *where], frozenset())
        )

    def unjoined(
        self, concepts: list[BuildConcept], roots: frozenset[str], records: set[str]
    ) -> bool:
        """The table of the `records` holds all `concepts` and the WHERE read
        beside `roots`, so reading them apart repeats no join."""
        where = [r for clause in self.conditions for r in clause.row_arguments]
        read = _columns([*concepts, *where], roots) | records
        return not _aggregates(where, frozenset()) and any(
            read <= {c.address for c in source.output_concepts}
            for source in self.g.scope.datasources
        )

    def stored(
        self,
        concepts: list[BuildConcept],
        conditions: list[BuildWhereClause] | None = None,
    ) -> frozenset[str]:
        """What the planner first tries to read rather than compute."""
        # the planner re-enters here from its nested-select generators
        from trilogy.core.processing.concept_strategies_v4 import (
            first_materialized_roots,
        )

        return first_materialized_roots(
            unique(concepts, "address"),
            self.environment,
            self.conditions if conditions is None else conditions,
            self.g,
        )

    def joined(self, rows: list[BuildConcept], total: BuildConcept) -> bool:
        """One table holds all the rows read, and `total` reads another. A shown
        `~` column it holds in part: the rows join the complete one too."""
        where = [r for clause in self.conditions for r in clause.row_arguments]
        shown = _columns(rows)
        reads = shown | _columns(where)
        both = reads | _columns([total])
        tables = [
            (
                {c.address for c in source.output_concepts},
                {c.address for c in source.partial_concepts},
            )
            for source in self.g.scope.datasources
        ]
        return any(
            reads <= held and not shown & partial for held, partial in tables
        ) and not any(both <= held for held, _ in tables)

    def one(self) -> BuildConcept:
        self.environment.concepts.setdefault(ONE.address, ONE)
        return ONE


def _columns(
    concepts: list[BuildConcept], stop: frozenset[str] = frozenset()
) -> set[str]:
    """The stored columns `concepts` read, those under a `stop` left out."""
    return {
        c.address
        for c in walk_lineage(concepts, descend=lambda c: c.address not in stop)
        if c.lineage is None and c.address not in stop
    }


def _over_records(concepts: list[BuildConcept], stored: frozenset[str]) -> bool:
    """Whether `concepts` aggregate a column, not only `stored` values."""
    return any(
        _columns(_total_arguments(c), stored)
        for c in walk_lineage(concepts, descend=lambda c: c.address not in stored)
        if c.address not in stored and isinstance(c.lineage, BuildAggregateWrapper)
    )


def _total_arguments(total: BuildConcept) -> list[BuildConcept]:
    assert isinstance(total.lineage, BuildAggregateWrapper)
    return total.lineage.function.concept_arguments


def search_select(
    built: BuildSelectLineage | BuildMultiSelectLineage,
    outputs: list[BuildConcept],
    history: V4History,
    environment: BuildEnvironment,
    depth: int,
    g: ReferenceGraph,
    conditions: list[BuildWhereClause],
    staged_conditions: list[BuildWhereClause] | None = None,
    stacked: bool = False,
) -> BuildInfo:
    """Plan a select's outputs, its one-row values apart from its rows. A union
    or merge arm (`stacked`) is its rows alone."""
    search = _Search(history, environment, depth, g, conditions, staged_conditions)
    sides = None if stacked else select_sides(built, outputs, environment)
    if sides is None:
        return search.run(outputs)
    return _search_sides(replace(search, kept=sides.kept), sides, outputs)


def _beside(search: _Search, sides: SelectSides) -> list[StrategyNode] | BuildInfo:
    """The stored scalars' node, if any is shown."""
    if not sides.scalars:
        return []
    info = search.run(unique(sides.scalars, "address"), filtered=False)
    return [info.strategy_node] if info.strategy_node else info


def _search_rows(search: _Search, rows: list[BuildConcept]) -> BuildInfo:
    side = unique(rows, "address")
    if all(c.derivation == Derivation.FILTER for c in side):
        # alone, `id ? c` is the ids c keeps; beside a value, every row's
        side = unique([*side, search.one()], "address")
    return search.run(side)


def _search_shared(
    search: _Search, sides: SelectSides, shared: list[BuildConcept]
) -> BuildInfo:
    return search.run(
        unique([*sides.rows, *shared], "address"),
        shown_totals=frozenset(t.address for t in shared),
    )


def _scans(node: StrategyNode, records: set[str]) -> bool:
    """Whether the plan reads a table holding the `records`."""
    if (
        isinstance(node, SelectNode)
        and node.datasource is not None
        and records <= {c.address for c in node.datasource.output_concepts}
    ):
        return True
    return any(_scans(parent, records) for parent in node.parents)


def _search_base(search: _Search, sides: SelectSides) -> BuildInfo:
    """The one row the rest is joined onto."""
    if sides.kept is None or sides.totals:
        return search.run([search.one()], filtered=False)
    unrecorded = without_records(sides.kept)
    keyless = replace(search, conditions=[sides.kept], staged=None, kept=unrecorded)
    one = [search.one()]
    if unrecorded is None or unrecorded == sides.kept:
        return keyless.run(one)
    return _search_sides(keyless, SelectSides(rows=one, kept=unrecorded), one)


def _holds(node: StrategyNode, outputs: list[BuildConcept]) -> bool:
    held = {c.address for c in node.usable_outputs}
    return held == {c.address for c in outputs}


def _shared(search: _Search, sides: SelectSides) -> list[BuildConcept]:
    """The totals planned in one graph with the rows, building once what both
    need. A total over a one-row value reads another population. Summaries that
    answer both sides, or the rows' aggregates beside the totals' scan, are read
    apart. So are rows one table holds and a total joining another to it: no key
    is shown to pair them on. A gate of one-row values that a total does not
    read past is `final_totals`' to refuse, off the plan."""
    if not sides.rows:
        return []
    totals = [
        t
        for t in unique(sides.totals, "address")
        if isinstance(t.lineage, BuildAggregateWrapper)
        and not all(is_single(a) for a in _total_arguments(t))
    ]
    records = _columns(totals)
    if search.summarized(sides.rows, records):
        if search.summarized(totals, records):
            return []
        together = search.stored([*sides.rows, *totals])
        if (
            together
            and not _over_records(sides.rows, together)
            and search.unjoined(sides.rows, together, records)
        ):
            return []
    if _aggregates(sides.rows, frozenset()):
        return totals
    if all(c.derivation == Derivation.FILTER for c in sides.rows):
        # `id ? c` alone is told apart by the rows it is read on
        return []
    return [t for t in totals if not search.joined(sides.rows, t)]


def _aggregates(
    concepts: list[BuildConcept], stop: frozenset[str]
) -> list[BuildConcept]:
    """The aggregates `concepts` compute, those under a `stop` left out."""
    return [
        c
        for c in walk_lineage(
            concepts, descend=lambda c: not c.is_aggregate and c.address not in stop
        )
        if c.is_aggregate and c.address not in stop
    ]


def _search_sides(
    search: _Search, sides: SelectSides, outputs: list[BuildConcept]
) -> BuildInfo:
    shared = _shared(search, sides)
    held = frozenset(t.address for t in shared)
    together = _search_shared(search, sides, shared) if shared else None
    if together and search.computes_groups(sides):
        # a plan that scans the records anyway saves nothing by a summary
        plan = together.strategy_node or _search_rows(search, sides.rows).strategy_node
        if plan and _scans(plan, _columns(sides.totals)):
            search = replace(search, read_stored=False)
            together = _search_shared(search, sides, shared)
    if together is None or together.strategy_node is None:
        # no plan, or a summary holds a total only with the rows' keys
        together, held = None, frozenset()
    totals = search.totals(
        [t for t in unique(sides.totals, "address") if t.address not in held]
    )
    if isinstance(totals, BuildInfo):
        return totals
    beside = _beside(search, sides)
    if isinstance(beside, BuildInfo):
        return beside
    shown = sides.rows
    if sides.kept and not (sides.rows or sides.totals):
        # nothing keyed is shown: the rows the WHERE keeps are its one record
        shown = [search.one()]
    rows: list[StrategyNode] = []
    if shown:
        info = together or _search_rows(search, shown)
        if info.strategy_node is None:
            return info
        rows = [info.strategy_node]
    if sides.rows and search.environment.rows_only:
        return BuildInfo(
            strategy_node=join_onto(
                rows[0],
                [],
                [*totals, *beside],
                outputs,
                search.environment,
                search.depth,
            )
        )
    if beside and not sides.totals and sides.kept is None:
        # neither side surely has a row
        return BuildInfo(
            strategy_node=join_onto(
                beside[0],
                rows,
                [],
                outputs,
                search.environment,
                search.depth,
                full=True,
            )
        )
    base = _search_base(search, sides)
    if base.strategy_node is None:
        return base
    others = [*totals, *beside]
    if not rows and not others and _holds(base.strategy_node, outputs):
        return base
    # the condition set's row is one of no key: rows it says nothing of stand
    # without it
    return BuildInfo(
        strategy_node=join_onto(
            base.strategy_node,
            rows,
            others,
            outputs,
            search.environment,
            search.depth,
            full=not sides.totals,
        )
    )
