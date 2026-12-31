import pytest

from trilogy import Dialects

MODEL = """
key tree_id int;
property tree_id.lat int;
{cell}
property cell.snapped int;
auto placed <- coalesce(snapped, lat);
auto shifted <- placed + 1;
"""


@pytest.mark.parametrize(
    "cell, grain",
    [
        ("auto cell <- lat * 10;", {"local.tree_id"}),
        ("property tree_id.cell int;", {"local.tree_id"}),
        ("key cell int;", {"local.tree_id", "local.cell"}),
    ],
    ids=["derived", "stored", "key"],
)
def test_a_property_of_a_grain_key_is_no_grain_key(cell: str, grain: set[str]):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(cell=cell))
    for name in ("placed", "shifted"):
        assert executor.environment.concepts[name].grain.components == grain
