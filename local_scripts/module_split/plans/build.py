MODULE = "trilogy/core/models/build.py"
GROUPS = [
    (
        "build_rowsets",
        "A rowset handle's rowset and its body column: which rowset a concept\nreads, the body address a handle stands for, and the key a count reads.",
        [
            "rowset_of",
            "handle_content",
            "counted_key",
            "body_address",
            "body_column",
            "rowsets_read_by",
        ],
    ),
    (
        "build_datasource",
        "A built datasource: its columns, grain and partial bindings\n(`BuildDatasource`), and a union of them (`BuildUnionDatasource`).",
        [
            "BuildColumnAssignment",
            "BuildDatasource",
            "BuildUnionDatasource",
        ],
    ),
    (
        "build_scope",
        "What a build reads its names through: the statement's scoped joins\n(`JoinScope`), the environment's locals and their pseudonyms.",
        [
            "JoinScope",
            "EnvUnit",
            "EnvBaseline",
            "rebase_locals",
            "scope_tagged_joins",
            "get_canonical_pseudonyms",
        ],
    ),
    (
        "build_constants",
        "Folding a constant while building: a literal comparison, a bare\nconstant, and what a materialized constant reads.",
        [
            "_fold_literal_comparison",
            "_constant_value",
            "_bare_constant",
            "is_constant",
            "materialize_constant",
            "requires_concept_nesting",
            "_constant_bool_comparison",
            "FOLDED_SCALARS",
        ],
    ),
    (
        "build_factory",
        "Building an author model into its build twin (`Factory`).",
        ["Factory"],
    ),
]
