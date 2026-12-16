MODULE = "trilogy/core/processing/v4_helper/final_assembly.py"
GROUPS = [
    (
        "final_assembly_records",
        "FINAL assembly's facts record and the filter-argument reads its steps share.",
        ["_FinalFacts", "_filter_arg_producers", "_region_paired_args", "_final_dedup"],
    ),
    (
        "final_sole_contributor",
        "FINAL over one contributor: the sole contributor's projection, grain and\nfilters.",
        ["_assemble_sole_contributor"],
    ),
    (
        "final_facts",
        "The facts FINAL's assembly reads: its contributors, cover and filters.",
        ["_final_facts"],
    ),
]
