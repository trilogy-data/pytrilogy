"""Building a select's and a multi-select's lineage, and a datasource."""

from __future__ import annotations

from typing import Any

from trilogy.core.domain_minting import assemble_full_graph
from trilogy.core.enums import Derivation, JoinType
from trilogy.core.grain_pin import statement_graph
from trilogy.core.models.author.concept import Grain
from trilogy.core.models.author.lineage import MultiSelectLineage, SelectLineage
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.factory.expressions import FactoryExpressions
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRollupSelectLineage,
    BuildSelectLineage,
)
from trilogy.core.models.datasource.datasource import Datasource


class FactoryLineage(FactoryExpressions):
    """Building a select's and a multi-select's lineage, and a datasource."""

    def _build_select_lineage(self, base: SelectLineage) -> BuildSelectLineage:
        from trilogy.core.where_scope_normalization import WHERE_SCOPE_SALT

        base, anchors = self._normalized_select(base)
        materialized: dict[str, BuildConcept] = {}
        factory = self._select_scope_factory(
            base,
            anchors,
            grain=base.grain,
            local_concepts=materialized,
            select_grouping=base.grouping,
        )
        where_scope_twins = self._where_scope_twins(base)
        for k, v in base.local_concepts.items():
            if k in where_scope_twins:
                continue
            materialized[k] = factory.build(v)
        where_factory = self._select_scope_factory(
            base,
            anchors,
            grain=Grain(),
            # Bare aggregates in WHERE co-grain to the SELECT grain (like HAVING)
            # instead of resolving to a global scalar; plain row predicates still
            # build at row grain (`grain=Grain()`).
            aggregate_grain=base.grain,
            local_concepts={},
            # cross-row virtuals in the WHERE are population-scope gates and
            # must not share addresses with select-scope twins
            virtual_scope_salt=WHERE_SCOPE_SALT,
        )
        # Build the WHERE-scope twins here so their refs resolve — in this
        # factory, like their inline equivalents, so bare aggregates co-grain
        # identically and nested cross-row virtuals get salted addresses.
        for k in where_scope_twins:
            where_factory.local_concepts[k] = where_factory.build(
                base.local_concepts[k]
            )
        where_clause = (
            where_factory.build(base.where_clause) if base.where_clause else None
        )
        # `then where` stages build AFTER the combined clause with the SAME
        # factory: the shared caches make every stage expression resolve to the
        # exact BuildConcept address it has in the combined clause, which the
        # staged discovery pass depends on to map atoms and hosts.
        staged_where_clauses = (
            [where_factory.build(wc) for wc in base.where_clauses]
            if len(base.where_clauses) > 1
            else []
        )
        # if the where clause derives new concepts
        # we need to ensure these are accessible from the general factory
        # post resolution
        for bk, bv in where_factory.local_concepts.items():
            # but do not override any local cahced grains
            if bk in materialized:
                continue
            materialized[bk] = bv
        return BuildSelectLineage(
            selection=_built_selection(base, factory, materialized),
            hidden_components=base.hidden_components,
            order_by=(factory.build(base.order_by) if base.order_by else None),
            limit=base.limit,
            meta=base.meta,
            local_concepts=materialized,
            grain=self.build(base.grain),
            having_clause=(
                factory.build(base.having_clause) if base.having_clause else None
            ),
            # this uses a different grain factory
            where_clause=where_clause,
            where_clauses=staged_where_clauses,
            authored_where_clause=base.where_clause,
            row_gate=factory.build(base.row_gate) if base.row_gate else None,
        )

    def _normalized_select(
        self, base: SelectLineage
    ) -> tuple[SelectLineage, dict[str, frozenset[str]] | None]:
        """Resolve non-output HAVING references (hidden aggregate promotion,
        finer-dim grain-key semijoin) before building. Runs here — not at
        parse — so the authored statement and environment stay untouched;
        minted concepts ride the returned copy's local_concepts. Then split
        dual-scope WHERE references (a cross-row select output also used as a
        row gate) into a minted WHERE-scope twin, and pin each output to its
        row keys."""
        from trilogy.core.grain_pin import select_anchors
        from trilogy.core.having_normalization.normalize import normalize_select_having
        from trilogy.core.where_scope_normalization import normalize_select_where_scope

        base = normalize_select_having(base, self.environment)
        base = normalize_select_where_scope(base, self.environment)
        anchors = select_anchors(
            base,
            self.environment,
            statement_graph(
                assemble_full_graph(self.environment, self.domain_graph),
                base.where_clause,
                self.environment,
            ),
        )
        return base, anchors

    def _select_scope_factory(
        self,
        base: SelectLineage,
        anchors: dict[str, frozenset[str]] | None,
        **scope: Any,
    ) -> FactoryLineage:
        """A factory for one scope of a select (its projection, its WHERE),
        sharing this one's caches and join set."""
        return type(self)(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
            select_anchors=anchors,
            select_where=base.where_clause,
            **scope,
        )

    def _where_scope_twins(self, base: SelectLineage) -> set[str]:
        """WHERE-scope twins (normalize_select_where_scope) are the local
        concepts referenced by the WHERE but absent from the environment.
        They build ONLY in the where factory (whose salt scope-splits their
        nested cross-row virtuals); building them here too would put a
        second, select-scoped variant of the same address into play."""
        if not base.where_clause:
            return set()
        where_refs = {r.address for r in base.where_clause.row_arguments} | {
            r.address for group in base.where_clause.existence_arguments for r in group
        }
        return {
            k
            for k in base.local_concepts
            if k in where_refs and k not in self.environment.concepts
        }

    def _build_multi_select_lineage(
        self,
        base: MultiSelectLineage,
        build_cls: type[BuildMultiSelectLineage] = BuildMultiSelectLineage,
        derivation: Derivation = Derivation.MULTISELECT,
        outputs_only: bool = False,
        extra_lineage_kwargs: dict[str, Any] | None = None,
    ) -> BuildMultiSelectLineage:
        """Every output of a multi-select carries its own copy of the whole
        statement as its lineage, so each output rebuilt every arm, and a
        nested union once per output per enclosing output. Past its grain,
        built here for the names it reads and writes in this factory, the
        build is a function of the statement, the environment and the join
        set alone: one serves every factory sharing the cache."""
        final_grain = self.build(base.grain)
        key = (
            base.__class__,
            tuple(sorted(base.derived_concepts)),
            tuple(self.scoped_joins),
        )
        held = self.multi_select_build_cache.get(key)
        if (
            held is not None
            and held[1].grain == final_grain
            and (held[0] is base or held[0] == base)
        ):
            return held[1]
        lineage = self._build_multi_select_lineage_once(
            base, final_grain, build_cls, derivation, outputs_only, extra_lineage_kwargs
        )
        self.multi_select_build_cache[key] = (base, lineage)
        return lineage

    def _build_multi_select_lineage_once(
        self,
        base: MultiSelectLineage,
        final_grain: BuildGrain,
        build_cls: type[BuildMultiSelectLineage],
        derivation: Derivation,
        outputs_only: bool,
        extra_lineage_kwargs: dict[str, Any] | None,
    ) -> BuildMultiSelectLineage:
        local_build_cache: dict[str, BuildConcept] = {}

        parents: list[BuildSelectLineage] = [self.build(x) for x in base.selects]
        base_local = parents[0].local_concepts

        for select in parents[1:]:
            for k, v in select.local_concepts.items():
                base_local[k] = v

        derived_base = self._multi_select_outputs(
            base, final_grain, derivation, local_build_cache
        )
        all_input: list[BuildConcept] = []
        for parent in parents:
            all_input += parent.output_components
        final = _visible_outputs(base, derived_base, all_input, outputs_only)
        # Only global environment MERGEs (not the enclosing scope's query-level
        # JOIN clauses) apply when building the align/derive/order/having and
        # where clauses: a parent scope's JOIN is local to that select, but a
        # MERGE canonicalizes a key everywhere — including the arm selects, so
        # the align identities must collapse the same way for find_source.
        env_scoped_joins = [
            j for j in self.scoped_joins if j in self.environment.merges
        ]
        if build_cls is BuildRollupSelectLineage:
            # the arm's columns as its own pass built them: only that factory
            # carries the grouping spec its aggregates and flags resolve under
            for built in all_input:
                local_build_cache.setdefault(built.address, built)
        factory = self._env_merge_factory(
            env_scoped_joins, grain=base.grain, local_concepts=local_build_cache
        )
        where_factory = self._env_merge_factory(env_scoped_joins)
        lineage = build_cls(
            # we don't build selects here; they'll be built automatically in query discovery
            selects=base.selects,
            grain=final_grain,
            align=factory.build(base.align),
            derive=factory.build(base.derive) if base.derive else None,
            # self.align.with_select_context(
            #     local_build_cache, self.grain, environment
            # ),
            namespace=base.namespace,
            hidden_components=base.hidden_components,
            order_by=factory.build(base.order_by) if base.order_by else None,
            limit=base.limit,
            where_clause=(
                where_factory.build(base.where_clause) if base.where_clause else None
            ),
            having_clause=(
                factory.build(base.having_clause) if base.having_clause else None
            ),
            local_concepts=base_local,
            build_output_components=final,
            build_concept_arguments=all_input,
            **(extra_lineage_kwargs or {}),
        )
        for k in base.derived_concepts:
            local_build_cache[k].lineage = lineage
        return lineage

    def _multi_select_outputs(
        self,
        base: MultiSelectLineage,
        final_grain: BuildGrain,
        derivation: Derivation,
        local_build_cache: dict[str, BuildConcept],
    ) -> list[BuildConcept]:
        """Each concept the multi-select derives, at its grain; its lineage is
        the statement, set once that is built."""
        derived_base = []
        for k in base.derived_concepts:
            if k in local_build_cache:
                x = local_build_cache[k]
            else:
                base_concept = self.environment.concepts[k]
                x = BuildConcept(
                    name=base_concept.name,
                    canonical_name=base_concept.name,
                    datatype=base_concept.datatype,
                    purpose=base_concept.purpose,
                    build_is_aggregate=False,
                    derivation=derivation,
                    lineage=None,
                    grain=final_grain,
                    keys=self._build_keys(base_concept.keys),
                    namespace=base_concept.namespace,
                )
                local_build_cache[k] = x
            derived_base.append(x)
        return derived_base

    def _env_merge_factory(
        self, env_scoped_joins: list[tuple[str, str, JoinType]], **scope: Any
    ) -> FactoryLineage:
        """A factory under the environment's merges alone, sharing this one's
        caches."""
        return type(self)(
            environment=self.environment,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=self.grain_build_cache,
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            scoped_joins=env_scoped_joins,
            **scope,
        )

    def _build_datasource(self, base: Datasource):
        from trilogy.constants import CONFIG

        use_cache = CONFIG.generation.datasource_build_cache
        ds_key = f"{base.namespace}.{base.name}"
        if use_cache:
            cached_ds = self.datasource_build_cache.get(ds_key)
            if cached_ds is not None:
                return cached_ds
        local_cache = self._datasource_local_scope(base.grain)
        factory = type(self)(
            grain=base.grain,
            environment=self.environment,
            local_concepts=local_cache,
            pseudonym_map=self.pseudonym_map,
            grain_build_cache=(
                self.grain_build_cache
                if CONFIG.generation.datasource_build_cache
                else None
            ),
            canonical_build_cache=self.canonical_build_cache,
            multi_select_build_cache=self.multi_select_build_cache,
            # collapse merged-away source keys (and mark partial bindings) when
            # building this datasource's columns/grain.
            scoped_joins=self.scoped_joins,
            join_scope=self.join_scope,
        )
        # Filter out columns with undefined concepts (e.g., at max import depth)
        columns = [
            col
            for c in base.columns
            if (col := factory._build_column_assignment(c)) is not None
        ]
        rval = BuildDatasource(
            name=base.name,
            columns=columns,
            address=base.address,
            grain=factory._build_grain(base.grain),
            namespace=base.namespace,
            metadata=base.metadata,
            where=(factory.build(base.where) if base.where else None),
            non_partial_for=(
                factory.build(base.non_partial_for) if base.non_partial_for else None
            ),
            column_level_partial_addresses=set(base.column_level_partial_addresses),
            subset_merge_addresses={
                c.concept.address
                for c in columns
                if c.origin_concept_address in factory.scoped_partial_sources
            },
        )
        if use_cache:
            self.datasource_build_cache[ds_key] = rval
        return rval


def _built_selection(
    base: SelectLineage, factory: FactoryLineage, materialized: dict[str, BuildConcept]
) -> list[BuildConcept]:
    """Each output as the select's factory built it. We don't know the grain
    of an aggregate at assignment time, so one not yet built is built at this
    point in the tree (a cached environment value may not have the right
    grain)."""
    final: list[BuildConcept] = []
    for original in base.selection:
        if original.address in materialized:
            built = materialized[original.address]
        else:
            built = factory.build(original)
            materialized[original.address] = built
        final.append(built)
    return final


def _visible_outputs(
    base: MultiSelectLineage,
    derived_base: list[BuildConcept],
    all_input: list[BuildConcept],
    outputs_only: bool,
) -> list[BuildConcept]:
    """Inner-select hidden_components prune the output here. The align
    identity stays in for the join resolver and is dropped at render time via
    `hidden_components`. A union TVF (`outputs_only`) exposes only its bound
    output columns; the arms' internal (per-arm mangled) columns must not
    surface."""
    if outputs_only:
        return list(derived_base)
    align_hidden: set[str] = {
        item.aligned_concept for item in base.align.items if item.hidden
    }
    select_hidden = base.hidden_components - align_hidden
    return [x for x in derived_base + all_input if x.address not in select_hidden]
