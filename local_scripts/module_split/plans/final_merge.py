MODULE = "trilogy/core/processing/v4_helper/final_merge.py"
GROUPS = [
    (
        "final_merge_sides",
        "FINAL's merge sides: the contributors' shapes and the covered contributors\nfolded into them.",
        ["_shaped_final_sides"],
    ),
    (
        "final_merge_bridges",
        "The bridges FINAL's merge joins: padding streams paired inside a bridge and\nre-sourced root bridges.",
        ["_joined_final_bridges"],
    ),
    (
        "final_merge_roots",
        "FINAL's re-sourced roots: a fresh ROOT re-source for a contributor and the\nroots read at their declared identity.",
        ["_resourced_root_contributor", "_resourced_final_roots"],
    ),
]
