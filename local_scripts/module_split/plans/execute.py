MODULE = "trilogy/core/models/execute.py"
RUNTIME = True
GROUPS = [
    (
        "execute_pairs",
        "A join's key pairs: one pair of concepts (`ConceptPair`), its null-safe\nmodifiers, and the key groups a join's pairs coalesce and preserve.",
        [
            "ConceptPair",
            "PairT",
            "NodeT",
            "OtherNodeT",
            "pair_modifiers",
            "pair_matches_nulls",
            "coalesced_key_groups",
            "preserved_key_pairs",
        ],
    ),
    (
        "execute_sources",
        "What a CTE reads from its sources: a source binding, an unnest, a\nsemi-join filter, an input restriction and the column a datasource\nbinds a concept to.",
        [
            "SourceBinding",
            "SemiJoinFilter",
            "InputRestriction",
            "InputProvider",
            "ConditionPlacement",
            "UnnestJoin",
            "_datasource_column_for_concept",
        ],
    ),
    (
        "execute_filters",
        "A CTE's filters at its grain: the counts a filter zero-fills, and when\na filter collapses to the grain it is read at.",
        [
            "zero_filled_counts",
            "collapses_at",
            "collapsed_filters",
            "_computed_over",
            "_same_conjunction",
            "_spells",
            "_reads_same_sets",
        ],
    ),
    (
        "execute_merges",
        "Merging two CTEs or query datasources: their parents, partial sources,\npadded sides, and the joins one absorbs from the other.",
        [
            "merge_ctes",
            "_merged_sources",
            "_merged_partials",
            "_null_extended_sides",
            "_padded_sides",
            "_absorb_mirrored",
            "_absorb_join",
            "_null_extended_names",
            "_pair_norm",
        ],
    ),
    (
        "recursive_cte",
        "A recursive CTE and its step (`RecursiveCTE`, `RecursiveStepCTE`).",
        ["RecursiveCTE"],
    ),
]
