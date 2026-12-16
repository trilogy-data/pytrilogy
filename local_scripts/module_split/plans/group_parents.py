MODULE = "trilogy/core/processing/v4_helper/group_parents.py"
GROUPS = [
    (
        "group_parent_dedup",
        "An aggregate's input deduplicated to the grain it reads: the columns,\nthe parents already at that grain and the row-preserving test.",
        ["_dedup_aggregate_input"],
    ),
    (
        "group_parent_shapes",
        "A group's parents shaped for its rows: windows at a grain, first-row reads\nand the partials they finish.",
        ["_window_rows_at_grain", "_read_first_rows", "_finish_read_partials"],
    ),
    (
        "group_parent_slices",
        "A consumer's parent: the slice it requests and builds.",
        ["_parent_for_consumer", "_ParentReads"],
    ),
    (
        "group_parent_reads",
        "The parent nodes a group reads: candidates, roots a slice reads and\nthe parents a descendant covers.",
        ["_parent_nodes_for"],
    ),
]
