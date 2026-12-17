MODULE = "trilogy/core/models/execute.py"
RUNTIME = True
GROUPS = [
    (
        "execute_cte_sources",
        "A CTE's fields (`CTEFields`) and its sources: its base, its parents\nand the datasources folded into it.",
        ["CTEFields"],
    ),
    (
        "execute_cte_grouping",
        "A CTE's grouping: the concepts it groups by, the filters it collapses\nto its grain, and where its condition is placed.",
        ["filter_case_elided"],
    ),
]
