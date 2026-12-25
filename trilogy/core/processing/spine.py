"""A select's one-row values and its rows, planned apart.

A total (`count(x) by *`, or any aggregate of a select with no keys) reads the
rows a WHERE kept, so it is one row whatever the WHERE keeps; a keyed select
beside it may have no rows at all. The two are separate relations: the one-row
values are the spine, and the select's rows are LEFT joined onto it, so an
empty row side leaves the spine's row with NULL keys
(`formal/Trilogy/Population.lean`, `padded`).

Every side of rows is searched under the WHERE, so the filter runs beneath the
aggregates and nothing above the join can drop the spine's row but the HAVING.
What each one-row value is one row of decides how it is planned:

- a total: the rows the WHERE kept, aggregated;
- a stored `<*>` scalar or a constant beside a total: itself, unfiltered;
- a scalar or a constant with no total: joined to the condition set, so it is
  shown exactly where the WHERE kept a row.

A value over both sides (`(count(x) by *) + x`), or one that is not NULL over
missing rows (`coalesce(sum(x), 0)`), is computed above the join, where the
padded row evaluates it like any other.
"""

from dataclasses import dataclass, field, replace
from typing import Any

from trilogy.core.constants import INTERNAL_NAMESPACE
from trilogy.core.enums import (
    ZERO_DIVISOR_FUNCTIONS,
    BooleanOperator,
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
    Modifier,
    Purpose,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildGrain,
    get_concept_arguments,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_null_proofs import (
    gather_non_null_proofs,
    propagates_argument_nulls,
    zero_unmatched,
)
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildWhereClause,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFunction,
    is_grain_pinned,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSelectLineage,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.processing.join_facts import OUTER_JOIN_TYPES
from trilogy.core.processing.nodes import GroupNode, MergeNode, StrategyNode
from trilogy.core.processing.nodes.base_node import NodeJoin
from trilogy.core.processing.v4_helper import BuildInfo, V4History
from trilogy.core.processing.v4_helper.strategy_common import (
    _leaf_datasources,
    _strategy_nodes,
)
from trilogy.utility import assume_unique, unique

ROW_VALUES = (Derivation.AGGREGATE, Derivation.WINDOW)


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
class Spine:
    """The columns each side holds: the select's outputs, or the operands of
    one computed above the join."""

    totals: list[BuildConcept] = field(default_factory=list)
    scalars: list[BuildConcept] = field(default_factory=list)
    constants: list[BuildConcept] = field(default_factory=list)
    rows: list[BuildConcept] = field(default_factory=list)
    # the condition set whose one row is the spine, where no total is
    kept: BuildWhereClause | None = None


def _arguments(concept: BuildConcept) -> list[BuildConcept]:
    return concept.lineage.concept_arguments if concept.lineage else []


def _single(concept: BuildConcept) -> bool:
    """A one-row value of the select's own; a rowset's column is a key of its
    reader, of a one-row body too."""
    return (
        concept.granularity == Granularity.SINGLE_ROW
        and concept.derivation != Derivation.ROWSET
    )


def _stored_scalar(concept: BuildConcept) -> bool:
    return concept.lineage is None and _single(concept)


def _reads_any(concept: BuildConcept, addresses: set[str]) -> bool:
    return any(
        a.address in addresses or _reads_any(a, addresses) for a in _arguments(concept)
    )


def _over_row_value(concept: BuildConcept) -> bool:
    """An aggregate or a window of the rows, or an expression over one."""
    return (concept.derivation in ROW_VALUES and not _single(concept)) or (
        concept.derivation == Derivation.BASIC
        and any(_over_row_value(a) for a in _arguments(concept))
    )


def _over_unmatched_count(lineage: object) -> bool:
    if (
        not isinstance(lineage, BuildFunction)
        or lineage.operator not in ZERO_DIVISOR_FUNCTIONS
    ):
        return False
    divisor = lineage.arguments[1]
    return (
        isinstance(divisor, BuildConcept)
        and not _single(divisor)
        and zero_unmatched(divisor)
    )


def _null_unmatched(concept: BuildConcept) -> bool:
    """NULL on the padded row by what it reads there: a NULL, or a divisor
    that counts the rows, 0 there (`guard_divisor`)."""
    if concept.derivation != Derivation.BASIC:
        return not (_single(concept) or zero_unmatched(concept))
    if _over_unmatched_count(concept.lineage):
        return True
    return propagates_argument_nulls(concept) and any(
        _null_unmatched(a) for a in _arguments(concept)
    )


def _over_spine(concept: BuildConcept) -> bool:
    return any(
        (_single(a) and a.derivation != Derivation.CONSTANT)
        or (a.derivation == Derivation.BASIC and _over_spine(a))
        for a in _arguments(concept)
    )


def _computed_above(concept: BuildConcept, shown: set[str], grain: set[str]) -> bool:
    """A row's value the padded row evaluates: over a one-row value, over an
    aggregate or a window that leaves it a value, over a column shown beside
    it, or of the select's keys. Any other is NULL there whatever it computes."""
    return (
        concept.derivation == Derivation.BASIC
        and bool(_arguments(concept))
        and (
            _over_spine(concept)
            or (
                _over_row_value(concept)
                and not _null_unmatched(concept)
                and not zero_unmatched(concept)
            )
            or (
                not propagates_argument_nulls(concept)
                and (concept.address not in grain or _reads_any(concept, shown))
            )
        )
    )


def _place(
    concept: BuildConcept, spine: Spine, shown: set[str], grain: set[str]
) -> None:
    if concept.derivation == Derivation.CONSTANT:
        spine.constants.append(concept)
    elif concept.derivation == Derivation.BASIC and (
        _single(concept) or _computed_above(concept, shown, grain)
    ):
        for argument in _arguments(concept):
            _place(argument, spine, shown, grain)
        if not _arguments(concept):
            spine.constants.append(concept)
    elif not _single(concept):
        spine.rows.append(concept)
    elif concept.lineage is None:
        spine.scalars.append(concept)
    else:
        spine.totals.append(concept)


def _stored_keys(concept: BuildConcept) -> set[str] | None:
    """The keys of the stored columns a value reads, or None where it reads
    more than the columns of its own row (an aggregate, a window)."""
    if concept.derivation == Derivation.CONSTANT or _stored_scalar(concept):
        return set()
    if concept.derivation == Derivation.AGGREGATE and concept.grain.total:
        return set()
    if concept.derivation == Derivation.ROOT:
        return set(concept.keys or ()) or {concept.address}
    if concept.derivation != Derivation.BASIC:
        return None
    return _keys_read(_arguments(concept))


def _keys_read(concepts: list[BuildConcept]) -> set[str] | None:
    out: set[str] = set()
    for concept in concepts:
        keys = _stored_keys(concept)
        if keys is None:
            return None
        out |= keys
    return out


def _parents(key: str, environment: BuildEnvironment) -> dict[str, bool]:
    """The keys `key` determines through the sources at its grain, and whether
    each may have a row with no `key` (a city, where trees list only some)."""
    found: dict[str, bool] = {}
    pending = [(key, False)]
    while pending:
        current, childless = pending.pop()
        for source in environment.datasources.values():
            if source.grain.components != {current}:
                continue
            for column in source.columns:
                address = column.concept.address
                if column.concept.purpose != Purpose.KEY or address in (key, current):
                    continue
                may_lack = childless or Modifier.PARTIAL in column.modifiers
                if found.get(address, False) >= may_lack and address in found:
                    continue
                found[address] = may_lack
                pending.append((address, may_lack))
    return found


def _listed(key: str, environment: BuildEnvironment) -> bool:
    """A source holds every value of `key`, those with no child row too."""
    return any(
        source.grain.components == {key}
        and any(c.concept.address == key and c.is_complete for c in source.columns)
        for source in environment.datasources.values()
    )


def _known_without(expr: Any, keys: set[str] | None) -> Any:
    """`expr` as far as a row holding none of `keys` (None: no key at all)
    knows it, or None. A `coalesce` is known up to the first argument that
    reads one: NULL there leaves it unknown, not at its next argument."""
    read = _keys_read(get_concept_arguments(expr))
    if read is not None and not (read if keys is None else read & keys):
        return expr
    if isinstance(expr, BuildParenthetical):
        return _known_without(expr.content, keys)
    if isinstance(expr, BuildComparison):
        left = _known_without(expr.left, keys)
        right = _known_without(expr.right, keys)
        if left is None or right is None:
            return None
        return replace(expr, left=left, right=right)
    if (
        not isinstance(expr, BuildFunction)
        or expr.operator not in (FunctionType.COALESCE, FunctionType.PARENTHETICAL)
        or is_grain_pinned(expr)
    ):
        return None
    known: list = []
    for argument in expr.arguments:
        part = _known_without(argument, keys)
        if part is not None:
            known.append(part)
        if part is not argument:
            break
    return replace(expr, arguments=known) if known else None


def _without_keys(condition: object, keys: set[str] | None = None) -> BoolExpr | None:
    """What decides `condition` on a row holding none of `keys`, or no key at
    all: a part that reads one is unknown there, a null test too. None where
    nothing does."""
    if isinstance(condition, BuildParenthetical):
        inner = _without_keys(condition.content, keys)
        return None if inner is None else BuildParenthetical(content=inner)
    if isinstance(condition, BuildConditional):
        left = _without_keys(condition.left, keys)
        right = _without_keys(condition.right, keys)
        if left is not None and right is not None:
            return replace(condition, left=left, right=right)
        if condition.operator == BooleanOperator.AND:
            return None
        return left if left is not None else right
    if not isinstance(condition, (BuildComparison, BuildBetween)):
        return None
    if any(condition.existence_arguments):
        return None
    known = _known_without(condition, keys)
    return known if isinstance(known, (BuildComparison, BuildBetween)) else None


def _keyless_condition(
    spine: Spine, where: BuildWhereClause, environment: BuildEnvironment
) -> BuildWhereClause | None:
    """The WHERE as a row with none of the select's keys reads it, where one
    may be kept: `where pop > 15 select tree, 1` keeps a city with no trees."""
    keys = _keys_read([c for c in spine.rows if c.derivation == Derivation.ROOT])
    read = _keys_read(list(where.row_arguments))
    if not keys or not read or read <= keys or any(where.existence_arguments):
        return None
    reduced = _without_keys(where.conditional, keys)
    parents = [_parents(key, environment) for key in keys]
    if reduced is None or not any(
        all(p.get(k, False) for p in parents) and _listed(k, environment)
        for k in read - keys
    ):
        return None
    return BuildWhereClause(conditional=reduced)


def _without_records(where: BuildWhereClause) -> BuildWhereClause | None:
    """The WHERE as a row holding no record reads it, where a part of it could
    be true there: `where 1 = 1 or x > 100` keeps one over no `x`. The engine
    evaluates that part, so a literal is told true or false nowhere here."""
    reduced = _without_keys(where.conditional)
    return None if reduced is None else BuildWhereClause(conditional=reduced)


def _having_rejects_padding(built: BuildSelectLineage, spine: Spine) -> bool:
    """The HAVING needs a value the padded row holds NULL: beside constants
    alone, that row is never shown."""
    if built.having_clause is None:
        return False
    proven = gather_non_null_proofs(built.having_clause.conditional)
    return any(r.address in proven and not zero_unmatched(r) for r in spine.rows)


def _merged_constant(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """A key merged with a constant, or an expression over constants."""
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation == Derivation.BASIC:
        return all(_merged_constant(a, environment) for a in _arguments(concept))
    twins = [environment.alias_origin_lookup.get(p) for p in concept.pseudonyms]
    return any(t is not None and t.derivation == Derivation.CONSTANT for t in twins)


def select_spine(
    built: BuildSelectLineage | BuildMultiSelectLineage,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> Spine | None:
    """The sides of a select, or None for one that is all rows, or that has
    only scalars, which the WHERE keeps or drops as it does a row."""
    if not isinstance(built, BuildSelectLineage) or environment.grouping is not None:
        return None
    if not any(_single(c) for c in outputs if c.address not in built.hidden_components):
        # a value's grain says whose row it is on: one of a key's grain is that
        # row's, whatever total it reads, and a total only the HAVING reads is
        # tested, not shown
        return None
    spine = Spine()
    where = built.where_clause
    shown = {c.address for c in outputs}
    for concept in outputs:
        _place(concept, spine, shown - {concept.address}, built.grain.components)
    if spine.rows:
        # beside a key (a one-row body's column is one) a bare aggregate groups
        # by it
        spine.rows += [t for t in spine.totals if not t.grain.total]
        spine.totals = [t for t in spine.totals if t.grain.total]
    elif spine.totals and all(t.derivation == Derivation.FILTER for t in spine.totals):
        # `(count(id) by *) ? c` alone is the rows `c` keeps
        return None
    if where is not None:
        spine.kept = _keyless_condition(spine, where, environment) or _without_records(
            where
        )
    if spine.totals:
        return spine
    if not spine.rows:
        # a condition that reads no record is a filter like any other
        filters = where is None or _keys_read(list(where.row_arguments)) == set()
        return None if filters or spine.kept is None else spine
    if not (spine.scalars or spine.constants) or all(
        _merged_constant(r, environment) for r in spine.rows
    ):
        return None
    if _having_rejects_padding(built, spine):
        return None
    return spine if where is None or spine.kept else None


@dataclass
class _Totals:
    """The totals' nodes: one row each, and those a condition of one-row values
    alone may leave without it (hosted with the total, it tests the total's
    row). That row is the one over nothing, a LEFT JOIN's NULLs, its counts 0."""

    heads: list[StrategyNode] = field(default_factory=list)
    gated: list[StrategyNode] = field(default_factory=list)
    # one is aggregated from a stated population
    stated: bool = False
    # one is over a one-row value: a record of the condition set, not of rows
    over_one_row: bool = False


@dataclass
class _Search:
    history: V4History
    environment: BuildEnvironment
    depth: int
    g: ReferenceGraph
    conditions: list[BuildWhereClause]
    staged: list[BuildWhereClause] | None
    kept: BuildWhereClause | None = None

    def run(self, concepts: list[BuildConcept], filtered: bool = True) -> BuildInfo:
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
        )

    def totals(self, totals: list[BuildConcept]) -> _Totals | BuildInfo:
        """The totals' nodes. One whose population the WHERE decides by more
        than its rows is aggregated from that population, stated."""
        detached = [t for t in totals if self._detached(t)]
        rest = [t for t in totals if t not in detached]
        # `(count(id) by *) ? c` is no row where the total fails `c`
        sure = [t for t in rest if isinstance(t.lineage, BuildAggregateWrapper)]
        # one of a stored scalar or a constant reads that value's row, not the rows
        scalar = [t for t in sure if _over_scalar(t)]
        constant = [t for t in sure if not _total_arguments(t)]
        over_rows = [t for t in sure if t not in (*scalar, *constant)]
        found = _Totals(over_one_row=bool(scalar or constant))
        gated = [t for t in rest if t not in sure]
        for group in (over_rows, scalar, constant, gated):
            if not group:
                continue
            info = self.run(group)
            node = info.strategy_node
            if node is None:
                return info
            # a one-row value it read to test is not its to show
            node.set_output_concepts(unique(group, "address"))
            surely = group[0] in sure and not self.gated()
            (found.heads if surely else found.gated).append(node)
        # one relation per population: the columns of every total over its rows
        inputs: dict[tuple[str, ...], list[BuildConcept]] = {}
        for total in detached:
            key = tuple(sorted(c.address for c in self._row_keys(total)))
            inputs.setdefault(key, []).append(total)
        for group in inputs.values():
            columns = [c for total in group for c in self._population(total)]
            info = self._records(unique(columns, "address"))
            if info.strategy_node is None:
                return info
            found.heads.append(self._aggregate(group, info.strategy_node))
            found.stated = True
            found.over_one_row |= any(
                all(_single(a) for a in _total_arguments(t)) for t in group
            )
        return found

    def _records(self, population: list[BuildConcept]) -> BuildInfo:
        """The rows a stated total aggregates. A one-row argument has the
        condition set's record, a row kept with none of the keys included."""
        scalars = [c for c in population if c.address != ONE.address]
        if not all(_single(c) for c in population):
            return self.run(population)
        rows = [self.one()]
        if self.kept is not None:
            spine = Spine(scalars=scalars, rows=rows, kept=self.kept)
            return _search_sides(self, spine, population)
        if not scalars:
            return self.run(rows)
        record = self.run(rows)
        beside = self.run(scalars, filtered=False)
        if record.strategy_node is None or beside.strategy_node is None:
            return record if record.strategy_node is None else beside
        return BuildInfo(
            strategy_node=_joined(
                record.strategy_node,
                [],
                [beside.strategy_node],
                population,
                self,
                full=False,
            )
        )

    def _detached(self, total: BuildConcept) -> bool:
        """The WHERE compares a one-row value with the total's rows, or the
        total's argument is one."""
        if not self.conditions or not isinstance(total.lineage, BuildAggregateWrapper):
            return False
        arguments = total.lineage.function.concept_arguments
        return all(_single(a) for a in arguments) or any(
            any(_single(r) for r in reads) and not all(_single(r) for r in reads)
            for reads in self._atom_reads()
        )

    def _atom_reads(self) -> list[list[BuildConcept]]:
        return [
            _row_reads(atom)
            for clause in self.conditions
            for atom in decompose_condition(clause.conditional)
        ]

    def gated(self) -> bool:
        """A condition of one-row values alone keeps every row or none."""
        return any(all(_single(r) for r in reads) for reads in self._atom_reads())

    def _row_keys(self, total: BuildConcept) -> list[BuildConcept]:
        """What identifies a row of a total's input: a repeated value is as
        many records as rows hold it."""
        keys: list[BuildConcept] = []
        for argument in _total_arguments(total):
            if isinstance(argument.lineage, BuildRowsetItem):
                rowset = argument.lineage.rowset
                keys += self.environment.rowset_row_identity(rowset)
            keys += [
                self.environment.concepts[a]
                for a in sorted({*(argument.keys or ()), *argument.grain.components})
                if a in self.environment.concepts
            ]
        return unique(keys, "address")

    def _population(self, total: BuildConcept) -> list[BuildConcept]:
        """The columns of a total's input: its arguments, by their row's keys."""
        arguments = _total_arguments(total)
        if not arguments:
            return [self.one()]
        return unique([*arguments, *self._row_keys(total)], "address")

    def one(self) -> BuildConcept:
        self.environment.concepts.setdefault(ONE.address, ONE)
        return ONE

    def _aggregate(
        self, totals: list[BuildConcept], population: StrategyNode
    ) -> StrategyNode:
        return GroupNode(
            output_concepts=totals,
            input_concepts=population.usable_outputs,
            environment=self.environment,
            parents=[population],
            force_group=True,
            depth=self.depth,
        )


def _total_arguments(total: BuildConcept) -> list[BuildConcept]:
    assert isinstance(total.lineage, BuildAggregateWrapper)
    return total.lineage.function.concept_arguments


def _over_scalar(total: BuildConcept) -> bool:
    arguments = _total_arguments(total)
    return bool(arguments) and all(_stored_scalar(a) for a in arguments)


def _row_reads(atom: BoolExpr) -> list[BuildConcept]:
    """The columns a condition reads, through its expressions."""
    out: list[BuildConcept] = []
    stack = list(BuildWhereClause(conditional=atom).row_arguments)
    while stack:
        concept = stack.pop()
        if concept.derivation == Derivation.BASIC:
            stack.extend(_arguments(concept))
        elif concept.derivation != Derivation.CONSTANT:
            out.append(concept)
    return out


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
    spine = None if stacked else select_spine(built, outputs, environment)
    if spine is None:
        return search.run(outputs)
    return _search_sides(replace(search, kept=spine.kept), spine, outputs)


def _beside(search: _Search, spine: Spine) -> list[StrategyNode] | BuildInfo:
    """The stored scalars' node, if any is shown."""
    if not spine.scalars:
        return []
    info = search.run(unique(spine.scalars, "address"), filtered=False)
    return [info.strategy_node] if info.strategy_node else info


def _search_rows(search: _Search, rows: list[BuildConcept]) -> BuildInfo:
    side = unique(rows, "address")
    if all(c.derivation == Derivation.FILTER for c in side):
        # alone, `id ? c` is the ids c keeps; beside a value, every row's
        side = unique([*side, search.one()], "address")
    return search.run(side)


def _search_base(
    search: _Search, spine: Spine, totals: list[StrategyNode]
) -> BuildInfo:
    """The spine's own row, where no total surely has one."""
    if totals:
        return BuildInfo(strategy_node=totals[0])
    if spine.kept is None or spine.totals:
        return search.run([search.one()], filtered=False)
    unrecorded = _without_records(spine.kept)
    keyless = replace(search, conditions=[spine.kept], staged=None, kept=unrecorded)
    one = [search.one()]
    if unrecorded is None or unrecorded == spine.kept:
        return keyless.run(one)
    return _search_sides(keyless, Spine(rows=one, kept=unrecorded), one)


def _holds(node: StrategyNode, outputs: list[BuildConcept]) -> bool:
    held = {c.address for c in node.usable_outputs}
    return held == {c.address for c in outputs}


def _total_heads(
    planned: StrategyNode, totals: list[BuildConcept]
) -> list[StrategyNode] | None:
    """The nodes of a plan that compute `totals` over all they read, each one
    row whatever that is, or None where one is computed any other way."""
    wanted = {t.address for t in totals}
    heads: list[StrategyNode] = []
    for node in _strategy_nodes(planned):
        held = {c.address for c in node.usable_outputs}
        if (
            isinstance(node, GroupNode)
            and node.conditions is None
            and held & wanted
            and all(_single(c) for c in node.usable_outputs)
        ):
            heads.append(node)
            wanted -= held
    return None if wanted else heads


def _without_heads(
    planned: StrategyNode, heads: list[StrategyNode], totals: list[BuildConcept]
) -> StrategyNode:
    """The rows of a plan that joins `heads` to them, deduplicated where it is:
    a one-row value beside them splits no group."""
    addresses = {t.address for t in totals}
    rows = planned.copy()
    if planned.resolve().group_required:
        rows.force_group, rows.grain = True, None
    if not rows.conditions or not addresses & {
        c.address for c in rows.conditions.row_arguments
    }:
        rows.parents = [p for p in rows.parents if not any(p is h for h in heads)]
        rows.input_concepts = assume_unique(
            [c for c in rows.input_concepts if c.address not in addresses]
        )
    rows.set_output_concepts(
        assume_unique([c for c in rows.output_concepts if c.address not in addresses])
    )
    return rows


def _reads(nodes: list[StrategyNode]) -> set[str]:
    return {source for node in nodes for source in _leaf_datasources(node)}


def _keyed_joins(nodes: list[StrategyNode]) -> int:
    """The joins on a key in the plans, one both hold counted once."""
    pending: list[QueryDatasource] = [n.resolve() for n in nodes]
    seen: dict[str, int] = {}
    while pending:
        source = pending.pop()
        if source.identifier in seen:
            continue
        seen[source.identifier] = sum(
            isinstance(j, Join) and bool(j.concepts or j.pairs) for j in source.joins
        )
        pending += [d for d in source.datasources if isinstance(d, QueryDatasource)]
    return sum(seen.values())


def _graft(
    search: _Search, spine: Spine, heads: list[StrategyNode], rows: list[StrategyNode]
) -> tuple[list[StrategyNode], list[StrategyNode]]:
    """The totals and the rows read off one plan, so what both need is built
    once. Apart, a total may read a summary: it does where that joins no more."""
    apart = [*heads, *rows]
    totals = unique(spine.totals, "address")
    planned = _search_rows(search, [*spine.rows, *totals]).strategy_node
    if planned is None or not _reads([planned]) <= _reads(apart):
        return heads, rows
    shared = _total_heads(planned, totals)
    if shared is None:
        return heads, rows
    grafted = [_without_heads(planned, shared, totals)] if rows else []
    saved = _keyed_joins(apart) - _keyed_joins([*shared, *grafted])
    one_input = _reads(heads) <= _reads(rows) or _reads(heads) <= _reads([planned])
    if saved < 0 or (saved == 0 and not one_input):
        return heads, rows
    return shared, grafted


def _search_sides(
    search: _Search, spine: Spine, outputs: list[BuildConcept]
) -> BuildInfo:
    totals = search.totals(unique(spine.totals, "address"))
    if isinstance(totals, BuildInfo):
        return totals
    beside = _beside(search, spine)
    if isinstance(beside, BuildInfo):
        return beside
    rows: list[StrategyNode] = []
    shown = spine.rows
    if spine.kept and not (spine.rows or spine.totals):
        # nothing keyed is shown: the rows the WHERE keeps are its one record
        shown = [search.one()]
    if shown:
        info = _search_rows(search, shown)
        if info.strategy_node is None:
            return info
        rows = [info.strategy_node]
    if (
        totals.heads
        and (rows or totals.stated)
        and not totals.gated
        and not totals.over_one_row
        # a gate of one-row values may test the rows above what a total reads
        and not search.gated()
    ):
        totals.heads, rows = _graft(search, spine, totals.heads, rows)
    if beside and not spine.totals and spine.kept is None:
        # neither side surely has a row
        return BuildInfo(
            strategy_node=_joined(beside[0], rows, [], outputs, search, full=True)
        )
    base = _search_base(search, spine, totals.heads)
    if base.strategy_node is None:
        return base
    others = [*totals.heads[1:], *totals.gated, *beside]
    if not rows and not others and _holds(base.strategy_node, outputs):
        return base
    # the condition set's row is one of no key: rows it says nothing of stand
    # without it
    return BuildInfo(
        strategy_node=_joined(
            base.strategy_node,
            rows,
            others,
            outputs,
            search,
            full=not spine.totals,
        )
    )


def may_pad(ctes: list[CTE | UnionCTE]) -> bool:
    """A plan that can return a row its rows did not hold: one with an outer
    join on nothing."""
    return any(
        isinstance(join, Join)
        and join.join_type in OUTER_JOIN_TYPES
        and not join.pairs
        and not join.concepts
        and join.condition is None
        for cte in ctes
        for join in (cte.joins if isinstance(cte, CTE) else [])
    )


def _apart(base: StrategyNode, beside: list[StrategyNode]) -> list[StrategyNode]:
    """The nodes that resolve to a source of their own: one read off another's
    rows, by the same grouping, is merged into it."""
    by_source = {n.resolve().identifier: n for n in [*reversed(beside), base]}
    return [n for n in beside if by_source[n.resolve().identifier] is n]


def _joined(
    base: StrategyNode,
    rows: list[StrategyNode],
    beside: list[StrategyNode],
    outputs: list[BuildConcept],
    search: _Search,
    full: bool,
) -> StrategyNode:
    """`base`'s row, the rows, and the one-row values beside them, each NULL
    where it has none; `full` where `base` may have no row either."""
    padded = [(p, JoinType.FULL if full else JoinType.LEFT_OUTER) for p in rows]
    left = [(p, JoinType.LEFT_OUTER) for p in beside]
    joined = [*padded, *left] if full else [*left, *padded]
    parents = [base, *(p for p, _ in joined)]
    own = _apart(base, parents[1:])
    return MergeNode(
        input_concepts=unique(
            [c for p in parents for c in p.usable_outputs], "address"
        ),
        output_concepts=unique(outputs, "address"),
        environment=search.environment,
        parents=parents,
        node_joins=[
            NodeJoin(left=base, right=p, join_type=how, concepts=[], keeps_row=True)
            for p, how in joined
            if any(p is n for n in own)
        ],
        partial_concepts=unique(
            [c for p in parents for c in p.partial_concepts], "address"
        ),
        nullable_concepts=unique(
            [c for p in parents[0 if full else 1 :] for c in p.usable_outputs],
            "address",
        ),
        preserve_parents=True,
        depth=search.depth,
    )
