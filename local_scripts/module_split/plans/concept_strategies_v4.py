MODULE = "trilogy/core/processing/concept_strategies_v4.py"
GROUPS = [
    (
        "v4_helper/materialized_scan",
        "What a datasource scan materializes: the reads the materialized-root pre-pass\nshares.",
        [
            "_datasource_materializes",
            "_scan_rows_at_grain",
            "_exactly_materialized",
            "_conditions_cannot_move",
            "_lineage_derivations",
            "lineage_sourceable",
            "_RootDemand",
            "_keyed_grain",
        ],
    ),
    (
        "v4_helper/materialized_rollups",
        "Materialized roots a stored rollup answers: the coarse, total, nested and\nfiner-filter rollups.",
        [
            "_rollup_sources",
            "_coarse_rolls_up",
            "_total_rolls_up",
            "_nested_rollup_roots",
            "_finer_filter_reaches_rollup",
            "_with_rollups",
            "_stored_coarser_roots",
        ],
    ),
    (
        "v4_helper/materialized_roots",
        "The materialized-root pre-pass: the roots a query reads from stored columns\ninstead of planning their lineage.",
        ["materialized_root_addresses"],
    ),
    (
        "v4_helper/plan_front",
        "A plan front: the materialized roots one graph build plans from, and its key.",
        ["plan_front", "plan_front_key", "coarse_rolled_roots", "scan_filtered_roots"],
    ),
    (
        "v4_helper/front_build",
        "One discovery's build from its concept graph, and the nested-select\nconstructs that own their build.",
        [
            "_build_from_graph",
            "_own_construct_build",
            "_summary_fallbacks",
            "_trace_fallback",
        ],
    ),
]
