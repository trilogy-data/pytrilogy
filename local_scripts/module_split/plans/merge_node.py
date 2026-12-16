MODULE = "trilogy/core/processing/nodes/merge_node.py"
GROUPS = [
    (
        "merge_node_records",
        "The records a merge's resolve passes between its steps.",
        ["_SourceKeys", "_MergeSides", "_JoinedRows", "_SourceMaps", "LOGGER_PREFIX"],
    ),
    (
        "merge_node_joins",
        "A merge's fields and its joins: given, inferred from the planned pairs,\nnarrowed by its proofs, and settled (`MergeNodeJoins`).",
        [
            "_forced_seed",
            "_cap_lookup_joins",
            "_cap_gate_joins",
            "_resolve_node",
            "joined_scope",
            "_own_proofs",
            "_branch_proofs",
            "_request_filtered",
            "_drop_self_joins",
            "_keep_no_right_row",
        ],
    ),
    (
        "merge_node_sides",
        "A merge's sides: its parents deduplicated, existence-only parents set\naside, and a merge of one side dropped (`MergeNodeSides`).",
        [
            "_has_applied_condition",
            "deduplicate_nodes_and_joins",
            "deduplicate_nodes",
            "_held_groups",
            "_credit_folded",
            "_planned_source_pairs",
            "_supplied_elsewhere",
            "_planned_source_ranks",
        ],
    ),
    (
        "merge_node_rows",
        "A merge's joined rows: the joins, whether they group, and the counts\nthey zero-fill (`MergeNodeRows`).",
        ["_full_join_concepts"],
    ),
    (
        "merge_node_outputs",
        "A merge's resolved datasource: its source maps, coalesced keys, grain,\nrollups and declined partials (`MergeNodeOutputs`).",
        ["_join_padded_addresses", "_key_equivalence_classes"],
    ),
]
