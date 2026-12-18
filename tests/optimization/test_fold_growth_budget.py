"""`CollapseSingleParent` folds a child into its parent unless that repeats
more SQL than `fold_growth_budget`: a computed column read N times becomes N
copies of its expression."""

from collections.abc import Iterator
from unittest.mock import Mock

import pytest

from trilogy import Dialects, Environment
from trilogy.constants import CONFIG
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.optimizations.render_probe import _rendered
from trilogy.dialect.base import BaseDialect

MODEL = """
key id int;
property id.g string;
property id.x float;
property id.y float;
datasource rows (id, g, x, y) grain (id) address rows_table;
"""

KEPT = "x"
for _round in range(4):
    KEPT = f"case when abs(y - 0.4 * least(greatest({KEPT}, 0.0), 50.0)) <= 3.0 then {KEPT} else null end"

WIDE = MODEL + f"""
auto kept <- {KEPT};
auto n <- count(kept) by g;
auto mean_x <- avg(kept) by g;
auto mean_xy <- avg(kept * y) by g;
auto mean_xx <- avg(kept * kept) by g;
auto slope <- (mean_xy - mean_x * mean_x) / (mean_xx - mean_x * mean_x);
auto sigma <- sqrt((mean_xx - mean_x * mean_x) * (1 - slope * slope) * n / (n - 2));
select g, n, slope, sigma, mean_xy - slope * mean_x as intercept;
"""

NARROW = MODEL + "select g, sum(x) / count(x) + sum(x) as shifted;"


DEFAULT = CONFIG.optimizations.fold_growth_budget
UNBOUNDED = 10**9


@pytest.fixture(autouse=True)
def budget() -> Iterator[None]:
    yield
    CONFIG.optimizations.fold_growth_budget = DEFAULT


def generate(text: str, growth_budget: int = DEFAULT) -> str:
    CONFIG.optimizations.fold_growth_budget = growth_budget
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    return executor.generate_sql(text)[-1]


def test_a_repeated_expression_stays_a_cte():
    folded = generate(WIDE, UNBOUNDED)
    kept = generate(WIDE)
    assert kept.count("least(") < folded.count("least(") / 4
    assert len(kept) < len(folded) / 4
    assert " as (\n" in kept and " as (\n" not in folded


def test_a_small_repeat_still_folds():
    unbounded = generate(NARROW, UNBOUNDED)
    assert generate(NARROW) == unbounded
    assert " as (\n" not in unbounded
    assert " as (\n" in generate(NARROW, 0)


class Unrenderable(BaseDialect):
    def render_concept_sql(
        self,
        c: BuildConcept,
        cte: CTE | UnionCTE,
        alias: bool = True,
        raise_invalid: bool = False,
    ) -> str:
        raise ValueError(c.address)


def test_an_unrenderable_column_repeats_nothing():
    environment = Environment()
    environment.parse(MODEL)
    column = environment.materialize_for_select().concepts["x"]
    assert _rendered(Unrenderable(), [column], Mock(spec=CTE)) == [""]
