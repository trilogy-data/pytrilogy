"""`formal/Trilogy/Rollup.lean` (`renamed_grain_is_final`): an aggregate
grouped by a rename is at its own grain on rows at the address it names."""

from tests.discovery.test_oracle_sweep_laws import BASE
from trilogy import Dialects
from trilogy.core.models.build.concept import BuildGrain
from trilogy.core.processing.aggregate_rollup import at_own_grain, pending_rollups


def test_renamed_grain_is_final():
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(
        BASE + "auto k <- city; auto kk <- k; auto by_k <- sum(height) by kk;"
    )
    concepts = exec.environment.materialize_for_select().concepts
    city = BuildGrain(components={"local.city"})
    species = BuildGrain(components={"local.species"})
    by_k = concepts["local.by_k"]
    assert at_own_grain(by_k, city)
    assert not at_own_grain(by_k, species)
    assert pending_rollups([by_k], city) == []
    assert pending_rollups([by_k], species) == [by_k]
    assert at_own_grain(
        concepts["local.height"], BuildGrain(components={"local.tree_id"})
    )
