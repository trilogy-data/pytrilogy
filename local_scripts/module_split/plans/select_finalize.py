MODULE = "trilogy/parsing/v2/select_finalize/finalize.py"
GROUPS = [
    (
        "undefined",
        "Undefined references in a select's clauses: collected, then raised as one\nerror that names each.",
        [
            "collect_clause_undefined",
            "raise_collected_undefined",
            "_raise_undefined",
            "_staged_addresses",
            "_is_unresolved",
            "_undefined_ref",
            "_UndefinedRef",
        ],
    ),
    (
        "aliases",
        "The select's output aliases as a rename map from source to output.",
        ["_alias_rename_map"],
    ),
    (
        "clauses",
        "A select's WHERE, HAVING and ORDER BY checked against its outputs, with\nthe expressions they restate substituted by those outputs.",
        ["_validate_syntax"],
    ),
    (
        "grouping",
        "A select's grouping sets carried to the outputs that read them: grouped\npassthroughs, identity outputs and the HAVING's grouping flags.",
        [
            "_propagate_select_grouping",
            "_promote_having_grouping_to_outputs",
            "_substitute_window_grouping_outputs",
            "_extend_grain_with_grouping_identity",
            "_existing_grouping_outputs",
            "_grouping_arg_key",
            "_item_lineage",
            "_lineage_reaches",
        ],
    ),
]
