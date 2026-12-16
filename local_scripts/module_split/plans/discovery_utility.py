MODULE = "trilogy/core/processing/discovery_utility.py"
GROUPS = [
    (
        "group_required",
        "Whether a node must group to reach its target grain: the parents' effective\ngrain and the checks that decide it.",
        ["check_if_group_required"],
    ),
    (
        "disconnected_components",
        "The components a discovery's concept graph splits into, with rowset\nislands welded to their consumers.",
        [
            "_component_map",
            "disconnected_components",
            "_aggregate_grain_only_parents",
            "_bound_addresses",
            "_crossjoinable",
            "_existence_addresses",
            "_first_component",
            "_reading_anchors",
            "connectivity_map",
        ],
    ),
    (
        "disconnected_hints",
        "The hints a disconnected-query error carries: rowset relations, membership\nspans and connected equivalents.",
        [
            "rowset_relation_hints",
            "membership_span_note",
            "_rowset_join_advice",
            "connected_equivalent_suggestions",
        ],
    ),
    (
        "disconnected_errors",
        "The errors raised when a query's concepts or filters cannot be connected,\nwith the hints they carry.",
        [
            "raise_if_disconnected_for",
            "format_disconnected_subgraphs_error",
            "raise_if_filter_disconnected",
            "raise_if_where_population_split",
            "raise_if_where_outside_partitions",
        ],
    ),
]
