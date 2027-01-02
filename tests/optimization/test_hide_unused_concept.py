from trilogy.core.models.build.concept import BuildGrain
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.optimizations.hide_unused_concept import HideUnusedConcepts


def _simple_cte(name: str, datasource, columns) -> CTE:
    return CTE(
        name=name,
        source=QueryDatasource(
            input_concepts=list(columns),
            output_concepts=list(columns),
            datasources=[datasource],
            grain=BuildGrain(),
            joins=[],
            source_map={c.address: {datasource} for c in columns},
            base_datasource=datasource,
        ),
        output_columns=list(columns),
        parent_ctes=[],
        grain=BuildGrain(),
        source_map={c.address: [datasource.name] for c in columns},
        existence_source_map={},
    )


def _simple_union(name: str, branches: list[CTE], columns) -> UnionCTE:
    return UnionCTE(
        name=name,
        source=QueryDatasource(
            input_concepts=list(columns),
            output_concepts=list(columns),
            datasources=[b.source for b in branches],
            grain=BuildGrain(),
            joins=[],
            source_map={c.address: {b.source for b in branches} for c in columns},
        ),
        parent_ctes=list(branches),
        internal_ctes=list(branches),
        output_columns=list(columns),
        grain=BuildGrain(),
    )


def test_hide_branch_only_union_outputs(test_environment):
    env = test_environment.materialize_for_select()
    products = env.datasources["products"]
    product_id = env.concepts["product_id"]
    category_id = env.concepts["category_id"]
    branch = _simple_cte("branch", products, [product_id, category_id])
    union = _simple_union("unioned", [branch], [product_id])

    assert HideUnusedConcepts()._hide_branch_only_outputs(union) is True
    assert category_id.address in branch.hidden_concepts
    assert product_id.address not in branch.hidden_concepts


def test_hide_branch_only_keeps_one_visible_projection(test_environment):
    env = test_environment.materialize_for_select()
    products = env.datasources["products"]
    product_id = env.concepts["product_id"]
    branch = _simple_cte("branch", products, [product_id])
    union = _simple_union("unioned", [branch], [])

    assert HideUnusedConcepts()._hide_branch_only_outputs(union) is False
    assert branch.hidden_concepts == set()


def test_an_arm_read_alone_projects_what_its_union_does(test_environment):
    env = test_environment.materialize_for_select()
    products = env.datasources["products"]
    columns = [env.concepts["product_id"], env.concepts["category_id"]]
    shared = _simple_cte("shared", products, columns)
    other = _simple_cte("other", products, columns)
    union = _simple_union("unioned", [shared, other], columns)
    rule = HideUnusedConcepts()
    read = {"unioned": {c.address for c in columns}, "shared": {columns[0].address}}
    reader = _simple_cte("reader", products, columns)
    rule._used_maps = {
        id(reader): (reader, read),
        id(union): (union, {}),
    }
    inverse_map = {
        "unioned": [reader],
        "shared": [reader, union],
        "other": [union],
    }

    for cte in (shared, other, union):
        rule.optimize(cte, inverse_map)
    assert not shared.hidden_concepts
    assert not other.hidden_concepts
