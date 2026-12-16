MODULE = "trilogy/core/processing/node_generators/select_merge_node.py"
GROUPS = [
    (
        "select_pruned_graph",
        "The pruned concept graph a select merge searches: rollup edges, relevant\ndatasets and concept nodes, and partial edges dropped.",
        ["create_pruned_concept_graph", "LOGGER_PREFIX"],
    ),
    (
        "select_graph_sources",
        "Concepts sourced through the pruned graph: subgraphs, candidates and the\nscans built for them.",
        [
            "_source_concepts_via_graph",
            "NO_SCANS",
            "SourcedScans",
            "_condition_can_apply_after_node_merge",
            "_conditions_can_be_sourced_by_components",
            "_node_condition_atoms",
        ],
    ),
    (
        "select_root_searches",
        "A select merge's root searches and its normal scans.",
        ["_root_searches"],
    ),
    (
        "select_merge_parents",
        "A select merge over its parents: condition routing and grouping.",
        [
            "_merge_over_parents",
            "_RequestSplit",
            "_condition_remaining_after_parents",
            "_joint_plan",
        ],
    ),
]
