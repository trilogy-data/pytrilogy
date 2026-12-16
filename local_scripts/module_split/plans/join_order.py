MODULE = "trilogy/core/processing/join_order.py"
GROUPS = [
    (
        "join_typing",
        "A join's type: what each side pads (nullable, extent and value padding)\nand the type that follows.",
        [
            "get_join_type",
            "_gated_pair",
            "_passes_on_padding",
            "_preserving",
            "_trace_join_type",
            "_unfiltered_copy",
        ],
    ),
    (
        "join_narrowing",
        "The join walk's narrowings: a covered, gated or rejected-padding join\nnarrowed to the rows it keeps.",
        [
            "_narrow_covered",
            "_narrow_gated",
            "_narrow_rejected_padding",
            "_intact",
            "_without_preserving",
        ],
    ),
    (
        "join_preservation",
        "What a join walk preserves: the leads it equates and the content-preservation\ncheck after the walk.",
        [
            "ensure_content_preservation",
            "_equated_lead",
            "_joined_onto",
            "_inner_equated",
        ],
    ),
]
