MODULE = "trilogy/core/models/execute.py"
RUNTIME = True
GROUPS = [
    (
        "execute_joins",
        "One join, whatever it joins (`Join`): its NULL guard, the sources it\nnames (`NamedSource`, `ResolvedSource`), and the folds that drop a\nrepeated join.",
        [
            "NamedSource",
            "ResolvedSource",
            "Join",
            "GuardTerm",
            "JoinGuard",
            "guard_text",
            "coalesce_duplicate_joins",
            "_fold_rejoined_base",
            "_pair_side",
            "_node_name",
            "_node_key",
            "_bind_guard",
        ],
    ),
    (
        "execute_datasource",
        "A resolved row source (`QueryDatasource`): what a strategy node\nresolves to, and a CTE is built from.",
        ["QueryDatasource", "SourceJoin"],
    ),
]
