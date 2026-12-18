MODULE = "trilogy/core/having_normalization/normalize.py"
GROUPS = [
    (
        "aggregates",
        "Reading the aggregates out of an author expression: their names and\nsignatures, the wrappers a condition or a grouping holds, and the child\nexpressions every walk over the tree descends through.",
        [
            "_GROUPING_FNS",
            "_strip_local_namespace",
            "_macro_inner_aggregate",
            "_concept_address",
            "_aggregate_full_signature",
            "_render_aggregate",
            "scalar_where_aggregate_advice",
            "_collect_condition_aggregates",
            "_aggregate_node_has_nested_aggregate",
            "_child_exprs",
            "_expression_contains_window",
            "_window_key_addresses",
            "_collect_aggregate_wrappers",
            "_is_grouping_aggregate",
            "_is_standard_grouping_aggregate",
            "_collect_standard_grouping_wrappers",
            "_is_window_item",
            "_bare_row_refs",
        ],
    ),
    (
        "substitution",
        "Replacing the aggregates of a condition tree by the concepts that\nname them.",
        ["_substitute_condition_tree", "_substitute_having_aggregates"],
    ),
    (
        "promotion",
        "Whether promoting an aggregate to the select's grain grows it: the\ngrain a set of concepts determines, through renamed sources and chained\nderivations, and a single-row rowset scalar.",
        [
            "_promotion_grows_grain",
            "_grain_determined",
            "_rename_source",
            "_ChainedConcepts",
            "_is_single_row_rowset_scalar",
        ],
    ),
]
