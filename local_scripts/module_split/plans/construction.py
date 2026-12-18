MODULE = "trilogy/core/construction/concepts.py"
RUNTIME = True
GROUPS = [
    (
        "nested_windows",
        "The windows an expression nests, and the subexpressions a walk over one\nreads.",
        [
            "_gather_nested_windows",
            "_nested_window_grain_refs",
            "_subexpressions",
            "_orderings",
            "_window_over_refs",
            "_WINDOW_ITEM_TYPES",
        ],
    ),
    (
        "grain_reduction",
        "The grain a list of concepts reduces to: the ones relevant to it, less\nwhat the others' bindings determine.",
        [
            "concepts_to_grain_concepts_ordered",
            "concepts_to_grain_concepts",
            "reads_select_aggregate",
            "minimize_by_bindings",
            "_bindings_minimal",
            "atom_is_relevant",
        ],
    ),
    (
        "nullability",
        "Whether a derived concept can be null, read off its lineage.",
        ["get_lineage_modifiers", "_function_is_nullable"],
    ),
    (
        "parents",
        "The concepts a derived concept reads, the ones that give it row\nidentity, and the purpose and keys they give it.",
        ["get_purpose_and_keys", "get_relevant_parent_concepts", "_row_parents"],
    ),
    (
        "membership",
        "Membership and pattern tests rewritten into their row-tuple and\nequality forms.",
        [
            "row_tuple_function",
            "rewrite_composite_membership",
            "resolve_subquery_membership",
            "like_or_equality",
        ],
    ),
    (
        "naming",
        "The name a virtual concept is given, from the expression it derives.",
        ["generate_concept_name", "ArbitraryInput"],
    ),
    (
        "windows",
        "The steps of a window concept: its ordering keys, and the grain a\nnumbering or a frame reads.",
        [
            "_numbering_window_to_concept",
            "_window_order_refs",
            "_carried_by_stream",
            "_frame_ref_grain",
        ],
    ),
    (
        "functions",
        "A concept derived from a function, an aggregate, a comparison, a\nconstant or a subselect.",
        [
            "function_to_concept",
            "group_function_to_concept",
            "agg_wrapper_to_concept",
            "constant_to_concept",
            "comparison_to_concept",
            "subselect_to_concept",
        ],
    ),
    (
        "arguments",
        "A function's arguments, each made a concept reference.",
        ["process_function_arg"],
    ),
    (
        "selects",
        "The concepts a multiselect's align, a union's columns and a derive\nclause define.",
        ["align_item_to_concept", "union_item_to_concept", "derive_item_to_concept"],
    ),
]
