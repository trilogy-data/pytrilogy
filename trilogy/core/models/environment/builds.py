"""An environment built for planning: for a select, as a shared baseline,
or as a delta over one, and the stamp that says a build is still good."""

from __future__ import annotations

from typing import TYPE_CHECKING

from trilogy.core.enums import JoinType
from trilogy.core.models.environment.bindings import EnvironmentBindings

if TYPE_CHECKING:
    from trilogy.core.models.build.concept import BuildConcept
    from trilogy.core.models.build.environment import BuildEnvironment


class EnvironmentBuilds(EnvironmentBindings):
    """An environment built for planning: for a select, as a shared baseline,
    or as a delta over one, and the stamp that says a build is still good."""

    if TYPE_CHECKING:

        def _materialize_factory(
            self,
            local_concepts: dict | None,
            pseudonym_map: dict[str, set[str]] | None,
            grain_build_cache: dict | None,
            canonical_build_cache: dict | None,
            datasource_build_cache: dict | None,
            scoped_joins: list[tuple[str, str, JoinType]] | None,
            multi_select_build_cache: dict | None = None,
        ): ...

    def materialize_for_select(
        self,
        local_concepts: dict[str, BuildConcept] | None = None,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ) -> BuildEnvironment:
        return self._materialize_factory(
            local_concepts,
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        ).build(self)

    def materialize_join_key(
        self, scoped_joins: list[tuple[str, str, JoinType]] | None
    ) -> tuple[tuple[str, str, JoinType], ...]:
        """The scoped-join tuple a materialization actually builds under (env
        merges folded in, as `_materialize_factory` does) — the cache key for
        `EnvBaseline` reuse across the statement and its nested arms."""
        folded = list(scoped_joins or [])
        seen = set(folded)
        for merge in self.merges:
            if merge not in seen:
                seen.add(merge)
                folded.append(merge)
        return tuple(folded)

    def materialize_baseline(
        self,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ):
        """Materialize with NO select overlay, recording per-unit footprints:
        the reusable half of every nested-select materialization under this
        scoped-join set. Pair with `materialize_delta`."""
        factory = self._materialize_factory(
            {},
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        return factory.build_environment_recorded(self)

    def shared_baseline(
        self,
        store: dict,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ):
        """The baseline for `scoped_joins`, recorded into `store` on first ask
        and brought up to date on every later one. One spelling for the
        statement and for the nested arms that share its store."""
        caches = (
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        key = self.materialize_join_key(scoped_joins)
        baseline = store.get(key)
        if baseline is None:
            baseline = store[key] = self.materialize_baseline(*caches)
            return baseline
        return self.ensure_baseline(baseline, *caches)

    def ensure_baseline(
        self,
        baseline,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ):
        """Bring a cached baseline up to date with concepts registered since
        it was recorded (see `build_environment_extend`). Only concept
        additions can reach a still-valid bundle: every other author mutation
        moves the bundle stamp or the join key."""
        if len(self.concepts.data) == baseline.concept_count:
            return baseline
        factory = self._materialize_factory(
            baseline.end_locals,
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        return factory.build_environment_extend(self, baseline)

    def materialize_delta(
        self,
        baseline,
        local_concepts: dict,
        pseudonym_map: dict[str, set[str]] | None = None,
        grain_build_cache: dict | None = None,
        canonical_build_cache: dict | None = None,
        datasource_build_cache: dict | None = None,
        scoped_joins: list[tuple[str, str, JoinType]] | None = None,
        multi_select_build_cache: dict | None = None,
    ) -> BuildEnvironment:
        """`materialize_for_select`, computed as baseline + overlay delta.
        Byte-equivalent to the full build (see `build_environment_delta` for
        the soundness argument); the full spelling remains the reference."""
        factory = self._materialize_factory(
            local_concepts,
            pseudonym_map,
            grain_build_cache,
            canonical_build_cache,
            datasource_build_cache,
            scoped_joins,
            multi_select_build_cache,
        )
        return factory.build_environment_delta(self, baseline)

    def build_stamp(self) -> tuple:
        """Identifies one content state for everything a build reads; see
        `query_build_caches._session_build_caches` for what each part covers."""
        return (
            self.concepts.structure_version,
            self.datasources.content_version,
            self.concepts.mutations if self.concepts.has_overlays else -1,
            len(self.alias_origin_lookup),
            tuple(sorted((k, d.status.value) for k, d in self.datasources.items())),
        )
