MODULE = "trilogy/core/processing/join_key_cover.py"
GROUPS = [
    (
        "join_key_twins",
        "A twin's cover: whether one side's key rows cover its twin's.",
        ["_cover_twin", "_CoverScan", "_Covers", "_merged_rows", "_null_alike"],
    ),
    (
        "join_key_carries",
        "What each side of a join carries: its concept providers.",
        ["_Carries", "_computed_unpadded"],
    ),
    (
        "join_key_pairs",
        "A join's covered key pairs: a pair's cover, within, over every row and\npast a filter.",
        ["_covered_keys"],
    ),
]
