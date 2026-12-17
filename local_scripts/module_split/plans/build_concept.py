MODULE = "trilogy/core/models/build.py"
RUNTIME = True
GROUPS = [
    (
        "build_args",
        "What every built value answers: the concepts it reads\n(`BuildConceptArgs`), and the names a built concept is addressed by.",
        [
            "BuildConceptArgs",
            "ConstantInlineable",
            "canonical_address_for",
            "GROUPING_IDENTITY_FUNCTIONS",
        ],
    ),
    (
        "build_concept",
        "A built concept (`BuildConcept`), its grain (`BuildGrain`), the\naggregate it may wrap, and the concept lists and arguments read off it.",
        [
            "concepts_to_build_grain_concepts",
            "concept_is_relevant",
            "concept_collection_equivalent_addresses",
            "BuildAggregateWrapper",
            "LooseBuildConceptList",
            "CanonicalBuildConceptList",
            "get_concept_arguments",
            "get_concept_row_arguments",
            "get_rendered_concept_arguments",
            "is_grouping_identity",
            "BuildParamaterizedConceptReference",
            "_BuildConceptSet",
            "_concept_is_relevant",
            "BuildMultiSelectLineage",
        ],
    ),
    (
        "build_items",
        "The built items an expression holds: CASE branches, windows, ORDER BY\nitems and filters.",
        [
            "BuildCaseWhen",
            "BuildCaseSimpleWhen",
            "BuildCaseElse",
            "BuildNumberingWindowItem",
            "BuildNavigationWindowItem",
            "BuildWindowItem",
            "BuildOrderItem",
            "BuildFilterItem",
        ],
    ),
]
