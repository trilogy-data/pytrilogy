"""Tables folded into the CTEs reading them (`InlineDatasource`), taken back out
while a pass rewrites joins. A folded table goes by its alias in a source map
and by its CTE's name on a join, so a pass comparing the two misses it."""

from collections.abc import Mapping
from copy import copy
from dataclasses import dataclass, replace

from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.utility import assume_unique, unique


@dataclass
class _Reads:
    """What a CTE reads its sources by."""

    source_map: dict[str, list[str]]
    existence: dict[str, list[str]]
    parents: list[CTE | UnionCTE]
    inlined: list[DatasourceCTE]
    base: tuple[Address | str | None, str | None]
    source: QueryDatasource
    joined: dict[str, CTE | UnionCTE]

    @classmethod
    def of(cls, cte: CTE) -> "_Reads":
        return cls(
            source_map={k: list(v) for k, v in cte.source_map.items()},
            existence={k: list(v) for k, v in cte.existence_source_map.items()},
            parents=list(cte.parent_ctes),
            inlined=list(cte.inlined_parents),
            base=(cte.base_name_override, cte.base_alias_override),
            source=cte.source,
            joined={
                node.name: node
                for join in cte.joins
                if isinstance(join, Join)
                for node in join.participants()
            },
        )

    def same_names(self, other: "_Reads") -> bool:
        return (
            self.source_map == other.source_map
            and self.existence == other.existence
            and self.base == other.base
            and [p.name for p in self.parents] == [p.name for p in other.parents]
        )

    def apply(self, cte: CTE) -> None:
        cte.source_map = self.source_map
        cte.existence_source_map = self.existence
        cte.parent_ctes = assume_unique(self.parents)
        cte.inlined_parents = self.inlined
        cte.base_name_override, cte.base_alias_override = self.base
        cte.source = self.source
        _repoint(cte, self.joined)


@dataclass
class TableFolds:
    """The scans taken out of their readers, those that were CTEs all along
    too (`live`), and the readers' reads folded and unfolded."""

    scans: list[tuple[DatasourceCTE, DatasourceCTE]]
    readers: list[tuple[CTE, _Reads, _Reads]]
    live: set[str]

    def refold(self, ctes: list[CTE | UnionCTE]) -> None:
        """Fold each scan back into its readers, but one the pass wrote on or
        reads by name."""
        kept = {s.name for s, before in self.scans if not _same_scan(s, before)}
        for cte in ctes:
            if isinstance(cte, CTE):
                kept |= {s.name for s in cte.padded_scalars} | set(cte.row_marks)
        kept &= {s.name for s, _ in self.scans}
        restored = set()
        held: dict[int, set[str]] = {}
        for reader, folded, unfolded in self.readers:
            if not any(
                p.name in kept for p in unfolded.parents
            ) and unfolded.same_names(_Reads.of(reader)):
                folded.apply(reader)
                restored.add(id(reader))
            held[id(reader)] = {p.name for p in folded.inlined}
        scans = {s.name: s for s, _ in self.scans if s.name not in kept}
        fresh = scans.keys() - self.live
        for cte in ctes:
            if not isinstance(cte, CTE) or id(cte) in restored:
                continue
            for parent in list(cte.parent_ctes):
                if parent.name in fresh | (held.get(id(cte), set()) & scans.keys()):
                    cte.inline_parent_datasource(scans[parent.name])
        read = {parent.name for c in ctes for parent in c.parent_ctes}
        ctes[:] = [c for c in ctes if c.name not in fresh or c.name in read]


def _same_scan(scan: DatasourceCTE, before: DatasourceCTE) -> bool:
    return (
        scan.output_columns == before.output_columns
        and scan.condition is before.condition
        and scan.marks_rows == before.marks_rows
        and not scan.joins
        and not scan.parent_ctes
    )


def _is_scan(cte: CTE | UnionCTE | None) -> bool:
    """`cte` still reads its table's rows as they are: a pass may have given
    one a parent, or grouped it."""
    return (
        isinstance(cte, DatasourceCTE)
        and isinstance(cte.source.base_datasource, BuildDatasource)
        and not (cte.parent_ctes or cte.joins or cte.group_to_grain)
    )


def _scan(folded: DatasourceCTE) -> DatasourceCTE:
    """The CTE a folded table was, with every column of the table. Its readers
    hold any condition it had."""
    table = folded.source.base_datasource
    assert isinstance(table, BuildDatasource)
    columns: list[BuildConcept] = unique(
        [*folded.output_columns, *table.output_concepts], "address"
    )
    token = table.safe_identifier
    return replace(
        folded,
        datasource=table,
        output_columns=assume_unique(columns),
        source_map={**{c.address: [token] for c in columns}, **folded.source_map},
        partial_concepts=unique(
            [*folded.partial_concepts, *table.partial_concepts], "address"
        ),
        nullable_concepts=unique(
            [*folded.nullable_concepts, *table.nullable_concepts], "address"
        ),
        hidden_concepts=set(),
        condition=None,
    )


def _repoint(cte: CTE, nodes: Mapping[str, CTE | UnionCTE]) -> None:
    for join in cte.joins:
        if isinstance(join, Join):
            join.repoint(lambda node: nodes.get(node.name, node))


def _unfold_into(cte: CTE, scans: dict[str, DatasourceCTE]) -> None:
    names = {cte.resolve_render_alias(p.name): p.name for p in cte.inlined_parents}
    tables = {
        p.datasource.safe_identifier: scans[p.name].source for p in cte.inlined_parents
    }
    base = names.get(cte.base_alias) if cte.base_alias_override else None
    if base is None and cte.is_root_datasource and len(names) == 1 and not cte.joins:
        base = next(iter(names.values()))
    cte.source_map = {
        a: [names.get(n, n) for n in read] for a, read in cte.source_map.items()
    }
    cte.existence_source_map = {
        a: [names.get(n, n) for n in read]
        for a, read in cte.existence_source_map.items()
    }
    cte.parent_ctes = unique(
        [*cte.parent_ctes, *(scans[p.name] for p in cte.inlined_parents)], "name"
    )
    cte.inlined_parents = []
    _repoint(cte, scans)
    # a source may be another CTE's too, and is read through the scan's
    cte.source = copy(cte.source)
    cte.source.datasources = [
        tables.get(d.safe_identifier, d) if isinstance(d, BuildDatasource) else d
        for d in cte.source.datasources
    ]
    if base is not None:
        cte.base_name_override = cte.base_alias_override = base
        cte.source.base_datasource = None


def unfold_tables(ctes: list[CTE | UnionCTE]) -> TableFolds:
    """Make each table folded into one of `ctes` a CTE of its own again."""
    named = {c.name: c for c in ctes}
    scans: dict[str, DatasourceCTE] = {}
    readers: list[tuple[CTE, _Reads, _Reads]] = []
    for cte in ctes:
        if (
            not isinstance(cte, CTE)
            or isinstance(cte, RecursiveCTE)
            or not cte.inlined_parents
            or not all(
                _is_scan(p) and _is_scan(named.get(p.name, p))
                for p in cte.inlined_parents
            )
        ):
            continue
        for parent in cte.inlined_parents:
            if parent.name not in scans:
                known = named.get(parent.name)
                scans[parent.name] = (
                    known if isinstance(known, DatasourceCTE) else _scan(parent)
                )
        folded = _Reads.of(cte)
        _unfold_into(cte, scans)
        readers.append((cte, folded, _Reads.of(cte)))
    ctes[:0] = [s for name, s in scans.items() if name not in named]
    return TableFolds(
        [(s, replace(s)) for s in scans.values()], readers, scans.keys() & named.keys()
    )
