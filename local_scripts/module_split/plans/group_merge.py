MODULE = "trilogy/core/processing/v4_helper/group_merge.py"
GROUPS = [
    (
        "group_premerge",
        "A group's pre-merge parents: keyed parents, held lookup sides, the merge\nplan and node, and the parents pruned or bridged.",
        ["_pre_merge_parents"],
    ),
    (
        "group_merge_aggregates",
        "Region aggregate parents of a merge, and the inline arguments they name.",
        ["_region_aggregate_parents", "_ParentMerge", "_pre_merge_group_parents"],
    ),
    (
        "group_merge_passengers",
        "Finer passengers a merge drops, and the filters applied beside them.",
        ["_drop_finer_passengers"],
    ),
]
