MODULE = "trilogy/core/processing/nodes/merge_node.py"
CLASS = "MergeNode"
LAYERS = [
    (
        "merge_node_joins",
        "MergeNodeJoins",
        "A merge's fields and its joins: given, inferred from the planned pairs,\nnarrowed by its proofs, and settled.",
        [
            "*attrs",
            "__init__",
            "translate_node_joins",
            "create_full_joins",
            "_host_grain",
            "_demanded_domains",
            "_inferred_joins",
            "generate_joins",
            "_gate_sources",
            "_row_reads",
            "_join_proofs",
            "_settled_joins",
            "_settle_join_types",
        ],
    ),
    (
        "merge_node_sides",
        "MergeNodeSides",
        "A merge's sides: its parents deduplicated, existence-only parents set\naside, and a merge of one side dropped.",
        ["_existence_only", "_merge_sides", "_merged_sources", "_dropped_merge"],
    ),
    (
        "merge_node_rows",
        "MergeNodeRows",
        "A merge's joined rows: the joins, whether they group, and the counts\nthey zero-fill.",
        [
            "_zero_filled_counts",
            "_group_decision",
            "_joined_rows",
            "_pregrain_components",
        ],
    ),
    (
        "merge_node_outputs",
        "MergeNodeOutputs",
        "A merge's resolved datasource: its source maps, coalesced keys, grain,\nrollups and declined partials.",
        [
            "_source_maps",
            "_coalesce_key_classes",
            "_final_grain",
            "_rollups",
            "_merged_datasource",
            "_declined_partials",
        ],
    ),
]
