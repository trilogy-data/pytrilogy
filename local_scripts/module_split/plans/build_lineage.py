MODULE = "trilogy/core/models/build.py"
RUNTIME = True
GROUPS = [
    (
        "build_lineage",
        "A built statement's lineage: a select and a union or rollup over a\nmulti-select (`BuildSelectLineage`...), a rowset, a subselect, and the grouping sets\nof an aggregate.",
        [
            "BuildSelectLineage",
            "BuildUnionSelectLineage",
            "BuildRollupSelectLineage",
            "BuildAlignItem",
            "BuildAlignClause",
            "BuildDeriveClause",
            "BuildDeriveItem",
            "BuildOrderBy",
            "BuildRowsetLineage",
            "BuildRowsetItem",
            "BuildSubselectItem",
            "BuildGroupingSets",
            "get_grouped_aggregate_wrapper",
        ],
    ),
]
