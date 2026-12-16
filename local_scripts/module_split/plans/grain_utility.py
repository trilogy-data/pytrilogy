MODULE = "trilogy/core/processing/grain_utility.py"
GROUPS = [
    (
        "join_proofs",
        "Join downgrades a merge proves: the proofs a join's sides carry and the\njoin types they settle.",
        [
            "JoinProofs",
            "downgrade_join_for_proofs",
            "downgrade_directional_join_for_proofs",
            "_relation_proofs",
            "force_domain_sides",
            "_nullable_addresses",
            "_joins_a_coalescing_relation",
        ],
    ),
    (
        "join_filter_narrowing",
        "Joins narrowed by a filtered branch: the population a filter keeps and the\nsubset full joins it closes.",
        ["tighten_join_for_filtered_branch", "narrow_subset_full_join"],
    ),
    (
        "join_type_narrowing",
        "A merge's join-type narrowing passes, over its proofs and filtered branches.",
        [
            "narrow_join_types",
            "narrow_directional_join_types",
            "narrow_joins_read_by_inner",
        ],
    ),
]
