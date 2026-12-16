MODULE = "trilogy/core/processing/v4_helper/planned_keys.py"
GROUPS = [
    (
        "planned_key_sides",
        "A planned join's sides: the groups, columns and region reads each holds.",
        [
            "_join_elected_bridges",
            "_region_reads_by_side",
            "_group_region_reads",
            "_planned_region_reads",
            "side_members",
            "_held_columns",
            "_side_cover",
            "_side_columns",
            "_planned_join",
            "_planned_side",
            "_held_groups",
            "side_groups",
            "_origin_group",
            "_origin_singleton",
            "_gates_alone",
            "_join_key_concepts",
        ],
    ),
    (
        "planned_key_widening",
        "A scan chain widened to carry a join key.",
        [
            "_widen_scan_chain",
            "_WIDENABLE_PROJECTIONS",
            "_carry_needs_own_node",
            "_reads_pending_partial",
            "_row_source_parents",
        ],
    ),
    (
        "planned_join_keys",
        "The join keys a node carries: widenings with carried keys, passthrough\ngroups and unnests.",
        ["_carry_join_keys"],
    ),
    (
        "planned_key_lookups",
        "Planned keys projected through lookups: the lookups, their merge and the\nrendered keys.",
        ["_project_planned_keys"],
    ),
]
