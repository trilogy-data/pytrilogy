from trilogy import Environment
from trilogy.core.enums import SourceType
from trilogy.core.models.build.concept import BuildGrain
from trilogy.core.models.execute.cte import CTE
from trilogy.core.models.execute.datasource import QueryDatasource


def test_datasource_and_cte_own_their_concept_lists():
    env = Environment()
    env.parse("key a int; key b int;")
    built = env.materialize_for_select()
    a, b = built.concepts["local.a"], built.concepts["local.b"]
    inputs, outputs = [a], [a]
    qds = QueryDatasource(
        input_concepts=inputs,
        output_concepts=outputs,
        datasources=[],
        grain=BuildGrain(),
        joins=[],
        source_map={"local.a": set()},
        source_type=SourceType.SELECT,
    )
    cte = CTE(
        name="c",
        source=qds,
        output_columns=qds.output_concepts,
        source_map={},
        grain=BuildGrain(),
    )
    inputs.append(b)
    outputs.append(b)
    qds.output_concepts.append(b)
    assert qds.input_concepts == [a]
    assert cte.output_columns == [a]
