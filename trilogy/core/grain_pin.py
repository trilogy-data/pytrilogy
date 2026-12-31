"""A NULL-absorbing expression read by a select is pinned to the select's grain.

``coalesce(x, d)`` and a CASE with an ELSE take a value where their reads are
NULL, so where they are evaluated decides what they say on a row a ``~``
binding pads. Evaluated at their reads' own keys they are absent there (NULL);
evaluated on the select's row the fallback fires. A select evaluates them on
its row, the way a bare aggregate groups by the select's grain: every select
key their reads' rows do not cover becomes an input of a ``GRAIN_PIN``.

The Factory applies it where it resolves a bare aggregate's grain, so every
read of the address in the statement (output, grouping key, aggregate input,
WHERE) carries the one pinned value. The pin is part of the lineage: a column
persisted at the reads' own grain answers only a select its reads cover.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import replace as dc_replace
from typing import Any, TypeGuard

from trilogy.constants import MagicConstants
from trilogy.core import graph as nx
from trilogy.core.constants import GRAIN_NULL_SENTINEL
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    DatasourceState,
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.having_normalization.aggregates import _child_exprs
from trilogy.core.models.author.concept import Concept, ConceptRef, UndefinedConcept
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    NegatedCondition,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    WindowItem,
)
from trilogy.core.models.author.lineage import RowsetItem, SelectLineage
from trilogy.core.models.environment.environment import Environment

# What takes a value where its arguments are NULL; a CASE does so through
# its ELSE.
NULL_ABSORBING_FUNCTIONS = frozenset({FunctionType.COALESCE})


def _lookup(
    address: str, local: Mapping[str, Concept], environment: Environment
) -> Concept | None:
    concept = local.get(address) or environment.concepts.get(address)
    if concept is None or isinstance(concept, UndefinedConcept):
        return None
    return concept


def is_null_test(expr: Any) -> TypeGuard[Comparison]:
    """`x is [not] null`: true or false where `x` is NULL."""
    return (
        isinstance(expr, Comparison)
        and expr.operator in (ComparisonOperator.IS, ComparisonOperator.IS_NOT)
        and expr.right is MagicConstants.NULL
    )


def is_null_absorbing(expr: Any) -> TypeGuard[Function | Comparison]:
    """A null test, a `coalesce` or a CASE with an ELSE. A `grain()` hash's
    sentinel coalesce is not a fallback: it makes the hash total over a NULL
    member, and a padded row is still no combination."""
    if is_null_test(expr):
        return True
    if not isinstance(expr, Function):
        return False
    if expr.operator == FunctionType.CASE:
        return any(isinstance(a, CaseElse) for a in expr.arguments)
    return (
        expr.operator in NULL_ABSORBING_FUNCTIONS
        and GRAIN_NULL_SENTINEL not in expr.arguments
    )


def absorbs_null(expr: Any) -> bool:
    """A NULL-absorbing function in a row expression, outside any inline
    aggregate (whose argument is read on the aggregate's input rows)."""
    if is_null_absorbing(expr):
        return True
    if isinstance(expr, AggregateWrapper):
        return False
    return any(absorbs_null(child) for child in _child_exprs(expr))


def reads_nested_value(expr: Any) -> bool:
    """An aggregate, window or filter in `expr`: a value built as its own
    concept, at its own grain, not on the rows the expression is read on."""
    if isinstance(expr, (AggregateWrapper, WindowItem, FilterItem)):
        return True
    return any(reads_nested_value(child) for child in _child_exprs(expr))


def inline_basic(expr: Any, environment: Environment) -> Any:
    """`expr` with every derived row value it reads by name replaced by its
    lineage, so a pinned expression evaluates its whole tree on the select's
    row (`flag <- case when undelivered ...` as `case when delivery_date is
    null ...`)."""
    if isinstance(expr, ConceptRef):
        read = _lookup(expr.address, {}, environment)
        if read is None or read.derivation != Derivation.BASIC or not read.lineage:
            return expr
        return inline_basic(read.lineage, environment)
    # an inline aggregate or group() is its own concept over its own rows
    if isinstance(expr, AggregateWrapper) or (
        isinstance(expr, Function) and expr.operator == FunctionType.GROUP
    ):
        return expr
    if isinstance(expr, Function):
        return dc_replace(
            expr, arguments=[inline_basic(a, environment) for a in expr.arguments]
        )
    if isinstance(expr, (Comparison, Conditional)):
        return dc_replace(
            expr,
            left=inline_basic(expr.left, environment),
            right=inline_basic(expr.right, environment),
        )
    if isinstance(expr, Parenthetical):
        return dc_replace(expr, content=inline_basic(expr.content, environment))
    if isinstance(expr, CaseWhen):
        return dc_replace(
            expr,
            comparison=inline_basic(expr.comparison, environment),
            expr=inline_basic(expr.expr, environment),
        )
    if isinstance(expr, CaseSimpleWhen):
        return dc_replace(
            expr,
            value_expr=inline_basic(expr.value_expr, environment),
            expr=inline_basic(expr.expr, environment),
        )
    if isinstance(expr, CaseElse):
        return dc_replace(expr, expr=inline_basic(expr.expr, environment))
    return expr


def _row_keys(concept: Concept) -> set[str]:
    if concept.purpose == Purpose.KEY:
        return {concept.address}
    if concept.derivation == Derivation.CONSTANT:
        return set()
    if concept.keys:
        return set(concept.keys)
    return set(concept.grain.components) or {concept.address}


def _merge_origins(
    concept: Concept,
    local: Mapping[str, Concept],
    environment: Environment,
    graph: DomainGraph,
) -> list[Concept]:
    """The derivations computing a lineage-less key through its join group:
    `merge merged_species into species` gives `species` the value of
    `merged_species`. Empty for a key no member of its group derives."""
    if concept.lineage is not None:
        return []
    group = graph.join_key_groups().get(graph.canonical(concept.address), set())
    return [
        origin
        for member in sorted(group - {concept.address})
        if (origin := _lookup(member, local, environment)) is not None
        and origin.lineage is not None
    ]


def _entity_keys(
    concept: Concept,
    local: Mapping[str, Concept],
    environment: Environment,
    graph: DomainGraph,
    answers: dict[str, frozenset[str]] | None = None,
) -> frozenset[str]:
    """The entities `concept` is a function of, as the keyspace reads them
    (`keyspace_entities._entity_keys`): a key is its own entity unless derived (`c` of
    `customer_id as c`, or a key a merge computes), and a derived grouping
    value (`count(..) by status`) stands for the rows it is keyed on, never as
    an input another pinned value could be derived beside. A single-row value
    (a `<*>` constant) sits beside every row and is no row identity.

    Reads can cycle (a keyless rowset column's grain lists its sibling
    columns), so the walk is over strongly connected components: a cycle
    reading nothing outside itself is identified by its members that can be
    their own identity, the whole keyless rowset.

    `answers` holds what earlier walks under one `local` answered, every
    concept they passed included; left out, the graph's own, when nothing is
    local."""
    if concept.granularity == Granularity.SINGLE_ROW:
        return frozenset()
    if answers is None:
        answers = {} if local else graph.entity_keys
    if concept.address in answers:
        return answers[concept.address]
    reads = nx.DiGraph()
    concepts = {concept.address: concept}
    stack = [concept]
    while stack:
        current = stack.pop()
        reads.add_node(current.address)
        for read in _entity_reads(current, local, environment, graph):
            if read.granularity == Granularity.SINGLE_ROW:
                continue
            reads.add_edge(current.address, read.address)
            if read.address not in concepts and read.address not in answers:
                concepts[read.address] = read
                stack.append(read)
    # sinks first, so every component a cycle reads is already answered
    for members in nx.strongly_connected_components(reads):
        if not answers.keys().isdisjoint(members):
            continue
        out: frozenset[str] = frozenset().union(
            *(
                answers[read]
                for m in members
                for read in reads.successors(m)
                if read not in members
            )
        )
        answer = out or frozenset(
            m
            for m in members
            if _own_identity(concepts[m], set(reads.successors(m)) - members)
        )
        answers.update(dict.fromkeys(members, answer))
    return answers[concept.address]


def _entity_reads(
    concept: Concept,
    local: Mapping[str, Concept],
    environment: Environment,
    graph: DomainGraph,
) -> list[Concept]:
    if concept.purpose == Purpose.KEY and concept.derivation != Derivation.BASIC:
        return _merge_origins(concept, local, environment, graph)
    if concept.derivation == Derivation.BASIC and concept.lineage is not None:
        addresses = expression_reads(concept.lineage)
    else:
        addresses = _row_keys(concept) - {concept.address}
    return [
        read
        for address in sorted(addresses)
        if (read := _lookup(address, local, environment)) is not None
    ]


def _own_identity(concept: Concept, reads_outside: set[str]) -> bool:
    """With nothing else to stand on: a key no merge outside its cycle
    derives, or a stored or rowset column. A keyless aggregate, metric or
    derived value has none (an abstract count resolves its grain through the
    very select it would anchor)."""
    if concept.purpose == Purpose.KEY and concept.derivation != Derivation.BASIC:
        return not reads_outside
    return concept.purpose != Purpose.METRIC and concept.derivation in (
        Derivation.ROOT,
        Derivation.ROWSET,
    )


def expression_reads(expr: Any) -> set[str]:
    """Addresses `expr` reads rows of: an inline aggregate is read on its
    `by`, never on its argument's rows."""
    if isinstance(expr, ConceptRef):
        return {expr.address}
    if isinstance(expr, AggregateWrapper):
        return set().union(*(expression_reads(b) for b in expr.by))
    return set().union(*(expression_reads(child) for child in _child_exprs(expr)))


def _own_keys(
    expr: Any, environment: Environment, anchors: set[str], graph: DomainGraph
) -> set[str]:
    """The entities of the rows `expr` reads; a bare inline aggregate is read
    on `anchors`, the select's grain."""
    if isinstance(expr, ConceptRef):
        read = _lookup(expr.address, {}, environment)
        return set(_entity_keys(read, {}, environment, graph)) if read else set()
    if isinstance(expr, AggregateWrapper):
        if not expr.by:
            return set(anchors)
        return set().union(
            *(_own_keys(b, environment, anchors, graph) for b in expr.by)
        )
    return set().union(
        *(_own_keys(child, environment, anchors, graph) for child in _child_exprs(expr))
    )


def select_anchors(
    base: SelectLineage,
    environment: Environment,
    graph: DomainGraph,
) -> dict[str, frozenset[str]] | None:
    """Each output's own row identity, or None when nothing is pinned: every
    output of a ROLLUP/CUBE select is a grouping key, evaluated on the rows the
    pass groups and never on its subtotal rows, and a statement nothing pads
    has no row lacking what another holds (`_may_pad`). FD-reduced per output, so a
    window's partition key (determined by the row it numbers) is not a row of
    the select."""
    if base.grouping is not None or not _may_pad(graph):
        return None
    out: dict[str, frozenset[str]] = {}
    outputs = {ref.address for ref in base.selection}
    answers: dict[str, frozenset[str]] | None = {} if base.local_concepts else None
    for ref in base.selection:
        concept = _lookup(ref.address, base.local_concepts, environment)
        if concept is None or _restates_outputs(concept, outputs):
            continue
        # a declared join's two keys are one select key
        keys = _entity_keys(concept, base.local_concepts, environment, graph, answers)
        out[concept.address] = graph.fd_minimal(graph.canonical(k) for k in keys)
    return out


def by_anchors(
    by: list[ConceptRef],
    environment: Environment,
    graph: DomainGraph,
) -> dict[str, frozenset[str]]:
    """An aggregate's `by` as anchors: its input rowset is keyed on them, not
    on the outer select's rows."""
    out: dict[str, frozenset[str]] = {}
    for ref in by:
        concept = _lookup(ref.address, {}, environment)
        if concept is not None:
            keys = _entity_keys(concept, {}, environment, graph)
            out[concept.address] = graph.fd_minimal(graph.canonical(k) for k in keys)
    return out


def _restates_outputs(concept: Concept, outputs: set[str]) -> bool:
    """An aggregate grouped by the other outputs restates their rows."""
    lineage = concept.lineage
    return (
        isinstance(lineage, AggregateWrapper)
        and {b.address for b in lineage.by} <= outputs
    )


def _reads(
    address: str, target: str, environment: Environment, graph: DomainGraph
) -> bool:
    """`address` is derived from `target`: a select key computed from the
    pinned value cannot be one of its inputs. A joined key is read through
    every member of its join group (`merge merged_species into species`
    computes `species` as `merged_species`)."""
    members = graph.join_key_groups()
    seen: set[str] = set()
    stack = [address]
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        stack.extend(members.get(graph.canonical(current), ()))
        concept = _lookup(current, {}, environment)
        if concept is None or concept.lineage is None:
            continue
        for ref in concept.lineage.concept_arguments:
            if ref.address == target:
                return True
            stack.append(ref.address)
    return False


def _may_pad(graph: DomainGraph) -> bool:
    """A row can lack what another holds only through a `~` binding or a
    padding (union/full/subset) join somewhere in the statement's scope."""
    return any(not b.complete for b in graph.binding_edges) or bool(
        graph.padded_members()
    )


def _and_atoms(condition: Any) -> list[Any]:
    if isinstance(condition, Conditional) and condition.operator == BooleanOperator.AND:
        return _and_atoms(condition.left) + _and_atoms(condition.right)
    if isinstance(condition, Parenthetical):
        return _and_atoms(condition.content)
    return [condition]


def _unwrapped(expr: Any) -> Any:
    while True:
        if isinstance(expr, Parenthetical):
            expr = expr.content
        elif isinstance(expr, Function) and expr.operator == FunctionType.PARENTHETICAL:
            expr = expr.arguments[0]
        else:
            return expr


def _tested(expr: Any, holds: bool, environment: Environment) -> str | None:
    """The column a null test, or a flag naming one, finds present where it
    is true (`holds`) or false."""
    expr = _unwrapped(expr)
    if isinstance(expr, ConceptRef):
        flag = _lookup(expr.address, {}, environment)
        if flag is None or flag.derivation != Derivation.BASIC:
            return None
        expr = flag.lineage
    if not is_null_test(expr) or not isinstance(expr.left, ConceptRef):
        return None
    present = (expr.operator == ComparisonOperator.IS_NOT) is holds
    return expr.left.address if present else None


def _present_in(atom: Any, environment: Environment) -> str | None:
    if not isinstance(atom, Comparison):
        return _tested(atom, True, environment)
    if isinstance(atom, NegatedCondition):
        # a test written out is never NULL, as a flag naming one may be
        operand = _unwrapped(atom.operand)
        return _tested(operand, False, environment) if is_null_test(operand) else None
    if isinstance(atom.right, bool) and atom.operator in (
        ComparisonOperator.EQ,
        ComparisonOperator.IS,
    ):
        return _tested(atom.left, atom.right, environment)
    return _tested(atom, True, environment)


def present_under(where: WhereClause | None, environment: Environment) -> set[str]:
    """The columns a null test in `where` finds present on every row it
    keeps: a test of one there answers alike on any row, so needs no pin. A
    `not flag` keeps a NULL flag, so only a pinned one drops the row."""
    if where is None:
        return set()
    found = {_present_in(a, environment) for a in _and_atoms(where.conditional)}
    return {address for address in found if address is not None}


def statement_graph(
    graph: DomainGraph, where: WhereClause | None, environment: Environment
) -> DomainGraph:
    """`graph` as the statement filtered by `where` sees it: a datasource
    whose `complete where` the WHERE implies holds every row the statement
    can (see `DomainGraph.with_conditions_met`). Only a datasource the
    statement can read: a persist's own target is unpublished while it is
    built, and its WHERE implies the target's `complete where` by design."""
    if where is None:
        return graph
    atoms = _and_atoms(where.conditional)
    readable = {
        ds.identifier
        for ds in environment.datasources.values()
        if ds.status == DatasourceState.PUBLISHED
    }
    return graph.with_conditions_met(
        lambda binding: binding.datasource in readable
        and all(a in atoms for a in _and_atoms(binding.condition))
    )


def _held_beside(reads: set[str], key: str, graph: DomainGraph) -> bool:
    """A table holding `key`'s whole domain carries `reads` on each of its
    rows: no row of `key` lacks them."""
    bound = graph.bound_by_datasource()
    return any(reads <= bound[ds] for ds in graph.whole_domain_holders(key))


def _co_held_only_beside(
    own: set[str], keys: set[str], bound: dict[str, set[str]]
) -> bool:
    """Several anchors that only ever meet on the expression's own rows: every
    table holding them together holds its keys too (an item and a date meet on
    the sale), so no row has them all without its reads."""
    if len(keys) < 2:
        return False
    holders = [concepts for concepts in bound.values() if keys <= concepts]
    return bool(holders) and all(own <= concepts for concepts in holders)


def _always_beside(own: set[str], key: str, graph: DomainGraph) -> bool:
    """No select row holds `key` without the rows `expr` reads: those rows
    hold every `key` (`covers`), every `key` row carries them (an order
    carries its customer), or a table holding `key`'s whole domain does."""
    return (
        graph.covers(own, key)
        or all(graph.determines({key}, o) for o in own)
        or _held_beside(own, key, graph)
    )


def _rowset_of(address: str, environment: Environment) -> str | None:
    concept = _lookup(address, {}, environment)
    if concept is not None and isinstance(concept.lineage, RowsetItem):
        return concept.lineage.rowset.name
    return None


def _rowset_beside(
    own: set[str], key: str, graph: DomainGraph, environment: Environment
) -> bool:
    """`key` and the keys `expr` reads are one rowset's columns: a select row
    holds `key` only off a row of it, which carries the reads too; one a join
    pads lacks both (98818: `r.city` beside `sum(r.v0) by r.tree_form`). A `~`
    binding pads rows inside the rowset, holding `key` without the reads."""
    if any(not b.complete for b in graph.binding_edges):
        return False
    rowsets = {_rowset_of(a, environment) for a in own | {key}}
    return len(rowsets) == 1 and None not in rowsets


def _on_every_row(own: set[str], graph: DomainGraph, environment: Environment) -> bool:
    """The rows `expr` reads are a `subset` join's superset side, which no
    join pads: every select row holds them (7393: `max(r.v0) by t.tag` under
    `subset join r.tag = t.tag`)."""
    if not own or any(not b.complete for b in graph.binding_edges):
        return False
    kept = {_rowset_of(a, environment) for a in graph.subset_hosts()}
    padded = {_rowset_of(a, environment) for a in graph.padded_members()}
    sides = {_rowset_of(a, environment) for a in own}
    return None not in sides and sides <= kept - padded


def _keyed_by_select(own: set[str], keys: set[str], graph: DomainGraph) -> bool:
    """Under `subset` alone, the value is keyed by select keys: FINAL joins it
    on them, a row the subset side pads reading its NULL group (757: `max(r.v0)
    by t.city` beside `t.city`). Under `union` either side pads that key, and
    a `~` binding pads rows inside a source."""
    return (
        bool(own)
        and own <= keys
        and not graph.coalescing_relation_members()
        and all(b.complete for b in graph.binding_edges)
    )


def _unpadded_canonical(address: str, graph: DomainGraph) -> str:
    """A join key's canonical, but for a padded member (`union`, or `subset`'s
    subset side): the other side's rows hold its group key without its side's
    rows, so it speaks only for its own."""
    if address in graph.padded_members():
        return address
    return graph.canonical(address)


def pin_keys(
    expr: Any,
    owner: str | None,
    anchors: Mapping[str, frozenset[str]],
    environment: Environment,
    graph: DomainGraph,
    named: Callable[[str], frozenset[str]],
) -> frozenset[str]:
    """The select keys `expr` must take as inputs: for each NULL-absorbing
    expression in it, the keys (but `owner`'s own) the rows it reads do not
    cover, and whatever a derivation it reads by name is pinned to (`named`):
    a value computed from a pinned one is pinned with it. An inline aggregate
    pins its own argument when it is built."""
    if isinstance(expr, ConceptRef):
        read = _lookup(expr.address, {}, environment)
        if read is None or read.derivation != Derivation.BASIC:
            return frozenset()
        return named(read.address)
    if isinstance(expr, AggregateWrapper):
        return frozenset()
    out: set[str] = set()
    for child in _child_exprs(expr):
        out |= pin_keys(child, owner, anchors, environment, graph, named)
    if is_null_absorbing(expr):
        reads = {r.address for r in expr.concept_arguments}
        bound = graph.bound_by_datasource()
        keys = {
            k
            for address, ks in anchors.items()
            # a table holding the output column carries the reads beside it
            if address != owner and not _held_beside(reads, address, graph)
            for k in ks
            if k != owner and not (owner and _reads(k, owner, environment, graph))
        }
        read_keys = _own_keys(expr, environment, keys, graph)
        own = {_unpadded_canonical(k, graph) for k in read_keys}
        # a select key its reads join on is evaluated on the joined rows
        joined = {graph.canonical(k) for k in read_keys}
        uncovered = {
            k
            for k in keys - own - joined
            if not _always_beside(own, k, graph)
            and not _rowset_beside(own, k, graph, environment)
        }
        if (
            not _co_held_only_beside(own, uncovered, bound)
            and not _on_every_row(own, graph, environment)
            and not _keyed_by_select(own, keys, graph)
        ):
            out |= uncovered
    return frozenset(out)


def grain_pin(expr: Any, keys: frozenset[str], environment: Environment) -> Function:
    return Function(
        operator=FunctionType.GRAIN_PIN,
        output_datatype=expr.output_datatype,
        output_purpose=(
            expr.output_purpose if isinstance(expr, Function) else Purpose.PROPERTY
        ),
        arguments=[expr, *(environment.concepts[k].reference for k in sorted(keys))],
        arg_count=-1,
    )
