import copy
import shlex
from collections.abc import Callable, ItemsView, ValuesView
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from trilogy.constants import DEFAULT_NAMESPACE, MagicConstants
from trilogy.core.enums import (
    AddressType,
    BooleanOperator,
    ComparisonOperator,
    DatasourceState,
    Derivation,
    Modifier,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    HasUUID,
    LooseConceptList,
    Namespaced,
    get_concept_arguments,
)
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    HavingClause,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import OrderBy
from trilogy.core.models.copying import install_dataclass_deepcopy
from trilogy.core.models.datasource.address import (
    SCRIPT_ARGS_SEPARATOR,
    Address,
    StorageValue,
)
from trilogy.core.models.datasource.columns import ColumnAssignment, RawColumnExpr
from trilogy.core.models.datasource.freshness import FreshnessLag
from trilogy.core.models.datasource.template import (
    DatasourceAssertion,
    DatasourceTemplate,
)

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment
    from trilogy.core.statements.author import SelectStatement

LOGGER_PREFIX = "[MODELS_DATASOURCE]"


@dataclass
class DatasourceMetadata:
    freshness_concept: Concept | None
    partition_fields: list[Concept] = field(default_factory=list)
    line_no: int | None = None


ConceptLookup = Callable[[str], Concept | None]


def resolves_from(address: str, stored: set[str], lookup: ConceptLookup) -> bool:
    """`address` is a stored column, a constant, or a row-level derivation of
    those. A concept that does not resolve yet is left to runtime."""
    if address in stored:
        return True
    concept = lookup(address)
    if concept is None or concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    return all(
        resolves_from(ref.address, stored, lookup)
        for ref in concept.lineage.concept_arguments
    )


def _and_atoms(condition: Any) -> list[Any]:
    """The conjuncts of a top-level AND, through parentheses; any other
    condition is one atom."""
    if isinstance(condition, Parenthetical):
        return _and_atoms(condition.content)
    if isinstance(condition, Conditional) and condition.operator == BooleanOperator.AND:
        return _and_atoms(condition.left) + _and_atoms(condition.right)
    return [condition]


def safe_grain(v) -> Grain:
    if isinstance(v, dict):
        components = v.get("components", set())
        if isinstance(components, list):
            components = set(components)
        return Grain(components=components, where_clause=v.get("where_clause"))
    elif isinstance(v, Grain):
        return v
    elif not v:
        return Grain(components=set())
    else:
        raise ValueError(f"Invalid input type to safe_grain {type(v)}")


@dataclass(kw_only=True, eq=False)
class Datasource(HasUUID, Namespaced):
    name: str
    columns: list[ColumnAssignment]
    address: Address | str
    grain: Grain = field(default_factory=lambda: Grain(components=set()))
    namespace: str | None = DEFAULT_NAMESPACE
    metadata: DatasourceMetadata = field(
        default_factory=lambda: DatasourceMetadata(freshness_concept=None)
    )
    where: WhereClause | None = None
    non_partial_for: WhereClause | None = None
    # True when non_partial_for was *derived* from the defining SELECT's
    # WHERE/HAVING (persist-with-WHERE) rather than authored as a
    # `complete where`. The condition is already embedded in that SELECT, so a
    # persist must not inject it again — and its HAVING atoms would be illegal
    # as a pre-aggregation WHERE. See process_persist.
    non_partial_for_embedded: bool = False
    status: DatasourceState = DatasourceState.PUBLISHED
    incremental_by: list[ConceptRef] = field(default_factory=list)
    partition_by: list[ConceptRef] = field(default_factory=list)
    freshness_by: list[ConceptRef] = field(default_factory=list)
    freshness_probe: str | None = None
    refresh_script: str | None = None
    # Lag this datasource is allowed to run behind its upstream before it
    # counts as stale. Non-roots only — a root's own freshness is never judged.
    allowed_lag: FreshnessLag | None = None
    # The order rows are written in, and options for the written format.
    # Write-side only: neither changes what the datasource answers.
    order_by: OrderBy | None = None
    storage: dict[str, StorageValue] = field(default_factory=dict)
    assertions: list[DatasourceAssertion] = field(default_factory=list)
    # Datasources this one was composed from (`extends a, b`), and the parts
    # it declared itself; the fields above hold the composed result. Kept so
    # the declaration renders as written rather than flattened.
    extends: list[str] = field(default_factory=list)
    authored: DatasourceTemplate | None = None
    # script paths as written, keyed by the path they resolved to
    written_paths: dict[str, str] = field(
        default_factory=dict, compare=False, repr=False
    )
    # filters as written, keyed by clause and the text they have with constants
    # inlined
    written_filters: dict[tuple[str, str], WhereClause] = field(
        default_factory=dict, compare=False, repr=False
    )
    is_root: bool = False
    is_partial: bool = False
    # Addresses of columns that carried Modifier.PARTIAL *before* the
    # `partial datasource` keyword stamped PARTIAL onto every column. These
    # represent intrinsic column-level partials (e.g. ``~order_id``) — the
    # column is missing values even within the table's complete-for slice —
    # and survive a covering UNION. Table-level stamps do not.
    column_level_partial_addresses: set[str] = field(default_factory=set)
    # The file this datasource was declared in; None when it was declared in
    # the entrypoint text itself. With ``name`` it identifies the declaration
    # across every namespace an import chain spells it under.
    declared_in: str | None = None

    @property
    def safe_address(self) -> str:
        if isinstance(self.address, Address):
            # Sources of one program share its location but are distinct assets,
            # as are runs of it with different arguments.
            address = self.address.location
            if self.address.source_name:
                address = f"{address}#{self.address.source_name}"
            if self.address.type.is_program and self.address.arguments:
                # Quoted, so ('a b') and ('a', 'b') differ; plain either way, so
                # the asset is the same whether its args travel encoded or not.
                args = shlex.join(self.address.declared_args)
                address = f"{address}{SCRIPT_ARGS_SEPARATOR}{args}"
            return address
        return self.address

    def repoint(self, address: "str | Address") -> "Datasource":
        """Point this datasource at a different physical location, leaving its
        columns/grain/semantics untouched. A bare string is treated as a table
        name; the renderer backticks it only if it isn't a bare identifier.
        Used to redirect any datasource — table, file, remote, query — at a
        stand-in table (e.g. a unit-test mock). Mutates in place and returns
        self for chaining."""
        if isinstance(address, str):
            address = Address(location=address, type=AddressType.TABLE)
        self.address = address
        return self

    def __eq__(self, other):
        if not isinstance(other, Datasource):
            return False
        return (
            self.name == other.name
            and self.namespace == other.namespace
            and self.grain == other.grain
            and self.address == other.address
            and self.where == other.where
            and self.columns == other.columns
            and self.non_partial_for == other.non_partial_for
        )

    def duplicate(self) -> "Datasource":
        return copy.deepcopy(self)

    def self_scope(self, lookup: ConceptLookup) -> WhereClause | None:
        """The part of its `complete where` a read of this datasource alone can
        check: the conjuncts its columns store or derive row by row. The rest
        reads through other datasources, and a build holds it by construction
        (`process_persist` injects the whole clause), so it is taken as held."""
        if self.non_partial_for is None:
            return None
        stored = {c.concept.address for c in self.columns}
        atoms = _and_atoms(self.non_partial_for.conditional)
        kept = [
            atom
            for atom in atoms
            if all(
                resolves_from(ref.address, stored, lookup)
                for ref in get_concept_arguments(atom)
            )
        ]
        if len(kept) == len(atoms):
            return self.non_partial_for
        if not kept:
            return None
        combined = kept[0]
        for atom in kept[1:]:
            combined = Conditional(
                left=combined, right=atom, operator=BooleanOperator.AND
            )
        return WhereClause(conditional=combined)

    @property
    def concrete_columns(self) -> dict[str, ColumnAssignment]:
        return {c.alias: c for c in self.columns if c.is_concrete}  # type: ignore[misc]

    @property
    def hidden_concepts(self) -> list[Concept]:
        return []

    @property
    def identifier(self) -> str:
        if not self.namespace or self.namespace == DEFAULT_NAMESPACE:
            return self.name
        return f"{self.namespace}.{self.name}"

    @property
    def is_refreshable_root(self) -> bool:
        """A root trilogy drives via subprocess rather than SQL persist.

        Needs both halves: the probe decides staleness, the script fixes it.
        A root with only one of them stays untouchable.
        """
        return bool(self.is_root and self.refresh_script and self.freshness_probe)

    @property
    def is_managed(self) -> bool:
        """Whether trilogy owns refresh for this datasource."""
        return not self.is_root or self.is_refreshable_root

    @property
    def safe_identifier(self) -> str:
        return self.identifier.replace(".", "_")

    @property
    def output_lcl(self) -> LooseConceptList:
        return LooseConceptList(concepts=self.output_concepts)

    def __post_init__(self) -> None:
        self.namespace = self.namespace or DEFAULT_NAMESPACE
        if isinstance(self.address, str):
            self.address = Address(location=self.address)
        self.grain = safe_grain(self.grain)

    def add_column(
        self,
        concept: Concept,
        alias: str | RawColumnExpr | Function,
        modifiers: list[Modifier] | None = None,
    ):
        self.columns.append(
            ColumnAssignment(
                alias=alias, concept=concept.reference, modifiers=modifiers or []
            )
        )

    def __add__(self, other):
        if not other == self:
            raise ValueError(
                "Attempted to add two datasources that are not identical, this is not a valid operation"
            )
        return self

    def __repr__(self):
        return f"Datasource<{self.identifier}@<{self.grain}>"

    def __str__(self):
        return self.__repr__()

    def __hash__(self):
        return self.identifier.__hash__()

    def with_namespace(self, namespace: str):
        from trilogy.core.models.author.concept import address_with_namespace

        new_namespace = (
            namespace + "." + self.namespace
            if self.namespace and self.namespace != DEFAULT_NAMESPACE
            else namespace
        )
        new = Datasource(
            name=self.name,
            namespace=new_namespace,
            grain=self.grain.with_namespace(namespace),
            address=self.address,
            columns=[c.with_namespace(namespace) for c in self.columns],
            where=self.where.with_namespace(namespace) if self.where else None,
            non_partial_for=(
                self.non_partial_for.with_namespace(namespace)
                if self.non_partial_for
                else None
            ),
            non_partial_for_embedded=self.non_partial_for_embedded,
            status=self.status,
            incremental_by=[c.with_namespace(namespace) for c in self.incremental_by],
            partition_by=[c.with_namespace(namespace) for c in self.partition_by],
            freshness_by=[c.with_namespace(namespace) for c in self.freshness_by],
            # Paths to scripts, not concepts: a namespace has nothing to say
            # about them, and dropping them makes an imported refreshable root
            # unrefreshable under its alias.
            freshness_probe=self.freshness_probe,
            refresh_script=self.refresh_script,
            allowed_lag=self.allowed_lag,
            order_by=self.order_by.with_namespace(namespace) if self.order_by else None,
            storage=dict(self.storage),
            assertions=[a.with_namespace(namespace) for a in self.assertions],
            extends=[address_with_namespace(e, namespace) for e in self.extends],
            authored=self.authored.with_namespace(namespace) if self.authored else None,
            is_root=self.is_root,
            is_partial=self.is_partial,
            column_level_partial_addresses={
                address_with_namespace(addr, namespace)
                for addr in self.column_level_partial_addresses
            },
            declared_in=self.declared_in,
        )
        return new

    def as_template(self) -> DatasourceTemplate:
        """This datasource's declarative parts, as a base for `extends`."""
        return DatasourceTemplate(
            name=self.name,
            namespace=self.namespace or DEFAULT_NAMESPACE,
            columns=list(self.columns),
            grain=self.grain if self.grain.components else None,
            where=self.where,
            non_partial_for=self.non_partial_for,
            incremental_by=list(self.incremental_by),
            partition_by=list(self.partition_by),
            freshness_by=list(self.freshness_by),
            freshness_probe=self.freshness_probe,
            refresh_script=self.refresh_script,
            allowed_lag=self.allowed_lag,
            order_by=self.order_by,
            storage=dict(self.storage),
            assertions=list(self.assertions),
            is_partial=self.is_partial,
            column_level_partial_addresses=set(self.column_level_partial_addresses),
            extends=list(self.extends),
            address=self.address if isinstance(self.address, Address) else None,
            written_paths=dict(self.written_paths),
            written_filters=dict(self.written_filters),
        )

    def create_update_statement(
        self,
        environment: "Environment",
        where: WhereClause | None = None,
        line_no: int | None = None,
    ) -> "SelectStatement":
        from trilogy.core.statements.author import Metadata, SelectItem, SelectStatement

        # TODO(safeguard): inject non_partial_for into WHERE so out-of-partition rows
        # can never be written even when source-selection is wrong. Blocked on first
        # fixing source-selection to prefer the exact-matching partial source automatically.

        # The datasource's own `where` is applied to every read of it, so the
        # build writes only the rows a read keeps: a filter on the finished
        # rows (HAVING), never a WHERE that would recompute the columns'
        # aggregates over the surviving rows. Incremental keys scope the build.
        # The `where` reads only stored columns and row-level derivations of
        # them (validated at parse), so a derived gate rides along hidden
        # without changing the build's grain.
        having = (
            HavingClause(conditional=self.where.conditional) if self.where else None
        )
        stored = [col.concept.address for col in self.columns]
        derived = list(
            dict.fromkeys(
                ref.address
                for ref in (having.concept_arguments if having else [])
                if ref.address not in stored
            )
        )
        return SelectStatement.from_inputs(
            environment=environment,
            selection=[
                SelectItem(content=ConceptRef(address=address), modifiers=[])
                for address in stored
            ]
            + [
                SelectItem(
                    content=ConceptRef(address=address), modifiers=[Modifier.HIDDEN]
                )
                for address in derived
            ],
            where_clause=self._pin_grain(where),
            having_clause=having,
            meta=Metadata(line_number=line_no) if line_no else None,
        )

    def _pin_grain(self, where: WhereClause | None) -> WhereClause | None:
        """An authored `~` column outside the grain licenses extension rows: one per
        member the grain's rows never cite, NULL at the grain. The target is
        built from its grain's rows, so pin its grain columns non-null (which
        also heals the partial into a plain scan)."""
        grain = self.grain.components
        pins = [
            Comparison(
                left=col.concept,
                right=MagicConstants.NULL,
                operator=ComparisonOperator.IS_NOT,
            )
            for col in self.columns
            if col.concept.address in grain
            and self.column_level_partial_addresses - grain
        ]
        if not pins:
            return where
        conditional: Comparison | Conditional = pins[0]
        for pin in [*pins[1:], *([where.conditional] if where else [])]:
            conditional = Conditional(
                left=conditional, right=pin, operator=BooleanOperator.AND
            )
        return WhereClause(conditional=conditional)

    @property
    def concepts(self) -> list[ConceptRef]:
        return [c.concept for c in self.columns]

    @property
    def group_required(self):
        return False

    @property
    def nullable_concepts(self) -> list[ConceptRef]:
        return [c.concept for c in self.columns if Modifier.NULLABLE in c.modifiers]

    @property
    def output_concepts(self) -> list[ConceptRef]:
        return self.concepts

    @property
    def partial_concepts(self) -> list[ConceptRef]:
        return [c.concept for c in self.columns if Modifier.PARTIAL in c.modifiers]

    @property
    def column_level_partial_concepts(self) -> list[ConceptRef]:
        """Columns with intrinsic (pre-stamp) PARTIAL — survive a covering UNION."""
        if not self.column_level_partial_addresses:
            return []
        return [
            c.concept
            for c in self.columns
            if c.concept.address in self.column_level_partial_addresses
        ]


class EnvironmentDatasourceDict(dict):
    def __init__(self, *args, **kwargs) -> None:
        # See EnvironmentConceptDict.mutations — same contract. A plain-dict
        # subclass must also hook update(): dict.update bypasses __setitem__.
        self.mutations: int = 0
        # See EnvironmentConceptDict.content_version — effective writes only.
        self.content_version: int = 0
        super().__init__(self, *args, **kwargs)

    def __setitem__(self, key: str, value: Datasource) -> None:
        self.mutations += 1
        if dict.get(self, key) is not value:
            self.content_version += 1
        super().__setitem__(key, value)

    def __delitem__(self, key: str) -> None:
        self.mutations += 1
        self.content_version += 1
        super().__delitem__(key)

    def update(self, *args, **kwargs) -> None:  # type: ignore[override]
        self.mutations += 1
        self.content_version += 1
        super().update(*args, **kwargs)

    def pop(self, *args):
        self.mutations += 1
        self.content_version += 1
        return super().pop(*args)

    def __getitem__(self, key: str) -> Datasource:
        try:
            return super().__getitem__(key)
        except KeyError:
            if DEFAULT_NAMESPACE + "." + key in self:
                return self.__getitem__(DEFAULT_NAMESPACE + "." + key)
            if "." in key and key.split(".", 1)[0] == DEFAULT_NAMESPACE:
                return self.__getitem__(key.split(".", 1)[1])
            raise

    def values(self) -> ValuesView[Datasource]:  # type: ignore
        return super().values()

    def items(self) -> ItemsView[str, Datasource]:  # type: ignore
        return super().items()

    def duplicate(
        self, memo: dict[int, Any] | None = None
    ) -> "EnvironmentDatasourceDict":
        new = EnvironmentDatasourceDict()
        memo = {} if memo is None else memo
        new.update({k: copy.deepcopy(v, memo) for k, v in self.items()})
        return new


install_dataclass_deepcopy(globals())
