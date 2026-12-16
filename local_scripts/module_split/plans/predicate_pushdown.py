MODULE = "trilogy/core/optimizations/predicate_pushdown.py"
GROUPS = [
    (
        "predicate_pushdown_safety",
        "Whether a predicate is safe past a CTE's grouping, windows and null\nextension, and the padding a child adds.",
        [
            "_predicate_safe_past_grouping",
            "_predicate_safe_past_windows",
            "_predicate_safe_past_null_extension",
            "_passes_padding_a_child_adds",
            "_parent_materialized_addrs",
            "_parent_nullable_in_cte",
        ],
    ),
    (
        "predicate_pushdown_branches",
        "The branches a predicate can be pushed into, and what each already holds.",
        [
            "_actionable_branches",
            "_branch_constraint_implies",
            "_parent_holds_the_same_concepts",
        ],
    ),
    (
        "predicate_pushdown_removal",
        "Removing a pushed predicate a parent enforces.",
        ["_pushdown_removal", "_feeds_another_set", "_reads_rollup"],
    ),
]
