"""A datasource declaration without an address, its assertions, and one
composed from the templates it extends."""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import BooleanOperator
from trilogy.core.models.author.concept import ConceptRef, Grain
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.functions import FunctionCallWrapper
from trilogy.core.models.author.lineage import OrderBy
from trilogy.core.models.datasource.address import Address, StorageValue
from trilogy.core.models.datasource.columns import ColumnAssignment
from trilogy.core.models.datasource.freshness import FreshnessLag

AssertionCondition = (
    SubselectComparison
    | Comparison
    | Conditional
    | Parenthetical
    | Between
    | FunctionCallWrapper
)


@dataclass(kw_only=True)
class DatasourceAssertion:
    """A boolean over aggregates of a build of the datasource, checked before
    the build replaces the asset. ``prior(expr)`` inside the condition is the
    same expression over the asset being replaced. A ``@function(...)`` call
    whose body is such a boolean is kept as the call, so it renders as
    written; planning unwraps it."""

    condition: AssertionCondition
    line_no: int | None = None

    def __str__(self) -> str:
        return str(self.condition)

    def with_namespace(self, namespace: str) -> "DatasourceAssertion":
        return DatasourceAssertion(
            condition=self.condition.with_namespace(namespace), line_no=self.line_no
        )


@dataclass(kw_only=True)
class DatasourceTemplate:
    """The declarative parts of a datasource, without a physical location.

    Declared by a ``datasource`` statement that names no address, query or
    file, and reused through ``datasource child extends template``: every
    part is added to the child's own. A template never reaches the planner;
    it lives in ``Environment.datasource_templates``.
    """

    name: str
    namespace: str = DEFAULT_NAMESPACE
    columns: list[ColumnAssignment] = field(default_factory=list)
    grain: Grain | None = None
    where: WhereClause | None = None
    non_partial_for: WhereClause | None = None
    incremental_by: list[ConceptRef] = field(default_factory=list)
    partition_by: list[ConceptRef] = field(default_factory=list)
    freshness_by: list[ConceptRef] = field(default_factory=list)
    freshness_probe: str | None = None
    refresh_script: str | None = None
    allowed_lag: FreshnessLag | None = None
    order_by: OrderBy | None = None
    storage: dict[str, StorageValue] = field(default_factory=dict)
    assertions: list[DatasourceAssertion] = field(default_factory=list)
    is_partial: bool = False
    column_level_partial_addresses: set[str] = field(default_factory=set)
    # What this declaration itself extended, for rendering.
    extends: list[str] = field(default_factory=list)
    # A concrete base's location, inherited when the child names none.
    address: "Address | None" = None
    # script paths as written, keyed by the path they resolved to
    written_paths: dict[str, str] = field(
        default_factory=dict, compare=False, repr=False
    )
    # filters as written, keyed by clause and the text they have with constants
    # inlined
    written_filters: dict[tuple[str, str], WhereClause] = field(
        default_factory=dict, compare=False, repr=False
    )

    @property
    def identifier(self) -> str:
        if not self.namespace or self.namespace == DEFAULT_NAMESPACE:
            return self.name
        return f"{self.namespace}.{self.name}"

    def with_namespace(self, namespace: str) -> "DatasourceTemplate":
        from trilogy.core.models.author.concept import address_with_namespace

        new_namespace = (
            namespace + "." + self.namespace
            if self.namespace and self.namespace != DEFAULT_NAMESPACE
            else namespace
        )
        return DatasourceTemplate(
            name=self.name,
            namespace=new_namespace,
            columns=[c.with_namespace(namespace) for c in self.columns],
            grain=self.grain.with_namespace(namespace) if self.grain else None,
            where=self.where.with_namespace(namespace) if self.where else None,
            non_partial_for=(
                self.non_partial_for.with_namespace(namespace)
                if self.non_partial_for
                else None
            ),
            incremental_by=[c.with_namespace(namespace) for c in self.incremental_by],
            partition_by=[c.with_namespace(namespace) for c in self.partition_by],
            freshness_by=[c.with_namespace(namespace) for c in self.freshness_by],
            freshness_probe=self.freshness_probe,
            refresh_script=self.refresh_script,
            allowed_lag=self.allowed_lag,
            order_by=self.order_by.with_namespace(namespace) if self.order_by else None,
            storage=dict(self.storage),
            assertions=[a.with_namespace(namespace) for a in self.assertions],
            is_partial=self.is_partial,
            column_level_partial_addresses={
                address_with_namespace(addr, namespace)
                for addr in self.column_level_partial_addresses
            },
            extends=[address_with_namespace(e, namespace) for e in self.extends],
            address=self.address,
        )


def _and_where(parts: list[WhereClause | None]) -> WhereClause | None:
    present = [p for p in parts if p is not None]
    if not present:
        return None
    combined = present[0].conditional
    for clause in present[1:]:
        combined = Conditional(
            left=combined, right=clause.conditional, operator=BooleanOperator.AND
        )
    return WhereClause(conditional=combined)


def _single_setting(
    attribute: str,
    read: Callable[["DatasourceTemplate"], Any],
    child: "DatasourceTemplate",
    bases: list["DatasourceTemplate"],
) -> Any:
    """The child's value when it declares one, else the one value the bases
    agree on. Two bases disagreeing is a conflict the child must settle."""
    own = read(child)
    if own:
        return own
    declared: dict[str, tuple[str, Any]] = {}
    for base in bases:
        value = read(base)
        if value:
            declared.setdefault(str(value), (base.identifier, value))
    if len(declared) > 1:
        spelled = ", ".join(f"{name}: {value}" for name, value in declared.values())
        raise ValueError(
            f"`{attribute.replace('_', ' ')}` differs between extended"
            f" datasources ({spelled}); declare it on the extending datasource."
        )
    return next(iter(declared.values()))[1] if declared else own


def compose_datasource(
    child: "DatasourceTemplate", bases: list["DatasourceTemplate"]
) -> "DatasourceTemplate":
    """``child`` with every base's parts added in. Columns and assertions are
    unioned (a column the child re-binds takes the child's binding), ``where``
    and ``complete where`` are AND-combined, and a single-valued setting
    (grain, refresh keys, lag, address) is the child's, else the bases'."""
    if not bases:
        return child
    columns: dict[str, ColumnAssignment] = {}
    for source in [*bases, child]:
        for column in source.columns:
            columns[column.concept.address] = column
    seen: set[str] = set()
    assertions: list[DatasourceAssertion] = []
    for source in [*bases, child]:
        for assertion in source.assertions:
            if str(assertion) not in seen:
                seen.add(str(assertion))
                assertions.append(assertion)
    return DatasourceTemplate(
        name=child.name,
        namespace=child.namespace,
        columns=list(columns.values()),
        grain=_single_setting("grain", lambda d: d.grain, child, bases),
        where=_and_where([*(b.where for b in bases), child.where]),
        non_partial_for=_and_where(
            [*(b.non_partial_for for b in bases), child.non_partial_for]
        ),
        incremental_by=_single_setting(
            "incremental_by", lambda d: d.incremental_by, child, bases
        ),
        partition_by=_single_setting(
            "partition_by", lambda d: d.partition_by, child, bases
        ),
        freshness_by=_single_setting(
            "freshness_by", lambda d: d.freshness_by, child, bases
        ),
        freshness_probe=_single_setting(
            "freshness_probe", lambda d: d.freshness_probe, child, bases
        ),
        refresh_script=_single_setting(
            "refresh_script", lambda d: d.refresh_script, child, bases
        ),
        allowed_lag=_single_setting(
            "allowed_lag", lambda d: d.allowed_lag, child, bases
        ),
        order_by=_single_setting("order_by", lambda d: d.order_by, child, bases),
        storage=_single_setting("storage", lambda d: d.storage, child, bases),
        assertions=assertions,
        is_partial=child.is_partial or any(b.is_partial for b in bases),
        column_level_partial_addresses=set().union(
            child.column_level_partial_addresses,
            *(b.column_level_partial_addresses for b in bases),
        ),
        extends=child.extends,
        address=_single_setting("address", lambda d: d.address, child, bases),
    )
