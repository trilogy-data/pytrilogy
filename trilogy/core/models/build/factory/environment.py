"""Building an environment: whole, from a recorded baseline, rebased,
extended or as a delta, one unit at a time."""

from __future__ import annotations

from dataclasses import replace as dc_replace
from typing import TYPE_CHECKING

from trilogy.core.domain_minting import assemble_full_graph
from trilogy.core.enums import DatasourceState
from trilogy.core.models.build.factory.lineage import FactoryLineage
from trilogy.core.models.build.scope import EnvBaseline, EnvUnit
from trilogy.core.models.environment.environment import Environment


class FactoryEnvironment(FactoryLineage):
    """Building an environment: whole, from a recorded baseline, rebased,
    extended or as a delta, one unit at a time."""

    if TYPE_CHECKING:

        def _env_run_unit(
            self, new, base, section, key, author_ref, canonical_addr
        ): ...

    def _build_environment(self, base: Environment):
        new = self._env_shell(base)
        for section, key, author_ref, canonical_addr in self._env_units(base):
            self._env_run_unit(new, base, section, key, author_ref, canonical_addr)
        return self._env_finish(new)

    def _env_shell(self, base: Environment):
        from trilogy.core.models.build.environment import BuildEnvironment

        return BuildEnvironment(
            namespace=base.namespace,
            cte_name_map=base.cte_name_map,
            scoped_partial_derived=(
                (self.scoped_merge_sources & self.scoped_partial_sources)
                - self.scoped_outer_identity_sources
            ),
            domain_graph=assemble_full_graph(base, self.domain_graph),
        )

    def _env_units(self, base: Environment):
        """The top-level steps of an environment materialization, in build
        order. One definition serves the plain build, the recorded (baseline)
        build and the delta replay, so the three cannot drift."""
        for k, v in base.concepts.all_items():
            yield "concept", k, v, None
        for k, d in base.datasources.items():
            if d.status != DatasourceState.PUBLISHED:
                continue
            yield "datasource", k, d, None
        for k, a in base.alias_origin_lookup.items():
            yield "alias", k, a, None
        # Build-scoped joins collapse each source to its canonical target in
        # new.concepts. Populate alias_origin_lookup for joined sources so
        # references / output aliases to a merged-away source still resolve. The
        # entry is the source built as ITSELF (its own identity), pointed at the
        # canonical target as a pseudonym. Legacy direct merge_concept calls may
        # have rewritten concepts[source] = target, so prefer the original
        # source from alias_origin_lookup when present.
        for source_addr, canonical_addr in self.scoped_merge_map.items():
            src = base.alias_origin_lookup.get(source_addr) or base.concepts.data.get(
                source_addr
            )
            if src is None:
                continue
            yield "merge", source_addr, src, canonical_addr

    def _env_finish(self, new):
        # add in anything that was built as a side-effect
        for bk, bv in self.local_concepts.items():
            if bk not in new.concepts:
                new.concepts[bk] = bv
                # a model's spelling of one expression never displaces the
                # statement's (a WHERE-scoped twin beside `auto x <- max(v)`)
                held = new.canonical_concepts.get(bv.canonical_address)
                if held is None or held.address not in self._statement_locals:
                    new.canonical_concepts[bv.canonical_address] = bv
        new.gen_concept_list_caches()
        return new

    def build_environment_recorded(self, base: Environment) -> EnvBaseline:
        """`_build_environment` with per-unit footprints captured: the baseline
        for `build_environment_delta`. Built with NO select overlay, so every
        unit's result is context-free for this (environment, scoped-join set)."""
        new = self._env_shell(base)
        units: list[EnvUnit] = []
        for section, key, author_ref, canonical_addr in self._env_units(base):
            units.append(
                self._env_run_recorded_unit(
                    new, base, section, key, author_ref, canonical_addr
                )
            )
        return EnvBaseline(
            environment=self._env_finish(new),
            end_locals=self.local_concepts,
            units=units,
            unit_keys={(u.section, u.key) for u in units},
            concept_count=len(base.concepts.data),
        )

    def _env_run_recorded_unit(
        self, new, base, section, key, author_ref, canonical_addr
    ) -> EnvUnit:
        footprint: set[str] = set()
        writes: set[str] = set()
        self._env_footprint = footprint
        self._env_writes = writes
        try:
            self._env_run_unit(new, base, section, key, author_ref, canonical_addr)
        finally:
            self._env_footprint = None
            self._env_writes = None
        return EnvUnit(
            section=section,
            key=key,
            author_ref=author_ref,
            canonical_addr=canonical_addr,
            footprint=frozenset(footprint),
            written=tuple(writes),
        )

    def _env_copy_unit(self, new, held, unit: EnvUnit) -> None:
        if unit.section == "concept":
            v_build = held.concepts[unit.key]
            new.concepts[unit.key] = v_build
            new.canonical_concepts[v_build.canonical_address] = v_build
        elif unit.section == "datasource":
            new.datasources[unit.key] = held.datasources[unit.key]
        else:  # alias / merge both land in alias_origin_lookup
            a_build = held.alias_origin_lookup[unit.key]
            new.alias_origin_lookup[unit.key] = a_build
            new.canonical_concepts[a_build.canonical_address] = a_build

    def build_environment_rebased(
        self, base: Environment, donor: EnvBaseline, dirty: set[str]
    ) -> EnvBaseline:
        """`build_environment_recorded` for `base`, a duplicate of the
        environment `donor` was recorded over: a unit whose author object is
        still the duplicate of the donor's, and reads none of the `dirty`
        names, takes the donor's result; every other unit is built here. This
        factory's `local_concepts` must be `rebase_locals(donor, dirty)`.

        Sound where `dirty` holds every name whose build can differ: the
        concepts rebound or removed since duplication plus everything the
        author model reads them through (`reference_index.dependents`). A
        unit outside that set is built from equal author objects reading
        equal author objects, and reads nothing else of the model that a
        concept added later would not also leave alone."""
        new = self._env_shell(base)
        new.class_baseline = donor.environment
        held = {(u.section, u.key): u for u in donor.units}
        units: list[EnvUnit] = []
        for section, key, author_ref, canonical_addr in self._env_units(base):
            found = held.get((section, key))
            if found is not None and key not in dirty:
                self._env_copy_unit(new, donor.environment, found)
                units.append(dc_replace(found, author_ref=author_ref))
            else:
                units.append(
                    self._env_run_recorded_unit(
                        new, base, section, key, author_ref, canonical_addr
                    )
                )
        return EnvBaseline(
            environment=self._env_finish(new),
            end_locals=self.local_concepts,
            units=units,
            unit_keys={(u.section, u.key) for u in units},
            concept_count=len(base.concepts.data),
        )

    def build_environment_extend(self, base: Environment, baseline: EnvBaseline):
        """Append to `baseline` the units `base` gained since it was recorded
        (a `select ... as alias` registers a concept; a bundle stamped on
        structure_version survives that). This factory's `local_concepts` must
        BE `baseline.end_locals`. Sound by the delta argument: a unit reads
        only end-state names, and every name already recorded resolves to the
        value the baseline built for it, so an appended unit builds exactly as
        it would have at the end of a full recording."""
        new = baseline.environment
        appended = False
        for section, key, author_ref, canonical_addr in self._env_units(base):
            if (section, key) in baseline.unit_keys:
                continue
            baseline.units.append(
                self._env_run_recorded_unit(
                    new, base, section, key, author_ref, canonical_addr
                )
            )
            baseline.unit_keys.add((section, key))
            appended = True
        if appended:
            # a rowset or filter the new units define adds subset edges
            new.domain_graph = assemble_full_graph(base, self.domain_graph)
            self._env_finish(new)
        baseline.concept_count = len(base.concepts.data)
        return baseline

    def build_environment_delta(self, base: Environment, baseline: EnvBaseline):
        """Materialize this factory's overlay (its `local_concepts`) as
        baseline + delta: replay only the units whose footprint touches a name
        the overlay actually CHANGES relative to the baseline's builds, copy
        the rest. Change propagates: a replayed unit's writes are re-diffed so
        a downstream unit reading them replays too.

        Sound because a unit's result can differ between two materializations
        of one (environment, scoped-join set) only through a `local_concepts`
        lookup — the footprint records exactly those — and because an
        end-state read is deterministic: any name a unit would have built on
        demand resolves to the same value the baseline recorded for it."""
        from trilogy.core.models.build.environment import BuildEnvironment

        overlay = dict(self.local_concepts)
        end = baseline.end_locals
        # Changed = IDENTITY mismatch, never `==`: BuildConcept equality is
        # deliberately weak (name/type/purpose/namespace/grain — it ignores
        # lineage and canonical_name), so two builds of one address can compare
        # equal while carrying different lineage hashes. Identity is exact
        # here: the shared build caches return the baseline's own object
        # whenever the build context truly matches, so a distinct object means
        # a (possibly) different build and the unit replays.
        changed: set[str] = set()
        for name, value in overlay.items():
            if end.get(name) is not value:
                changed.add(name)
        # Working locals: overlay first (its insertion order is what a full
        # build would start from), then the baseline's builds for everything
        # the overlay does not shadow.
        for name, value in end.items():
            self.local_concepts.setdefault(name, value)
        b_env = baseline.environment
        new = BuildEnvironment(
            namespace=b_env.namespace,
            cte_name_map=b_env.cte_name_map,
            scoped_partial_derived=b_env.scoped_partial_derived,
            domain_graph=b_env.domain_graph,
            class_baseline=b_env,
        )
        for unit in baseline.units:
            if changed and not unit.footprint.isdisjoint(changed):
                writes: set[str] = set()
                self._env_writes = writes
                try:
                    self._env_run_unit(
                        new,
                        base,
                        unit.section,
                        unit.key,
                        unit.author_ref,
                        unit.canonical_addr,
                    )
                finally:
                    self._env_writes = None
                for name in writes:
                    if end.get(name) is not self.local_concepts.get(name):
                        changed.add(name)
            else:
                self._env_copy_unit(new, b_env, unit)
        return self._env_finish(new)
