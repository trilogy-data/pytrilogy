MODULE = "trilogy/core/models/environment/environment.py"
CLASS = "Environment"
LAYERS = [
    (
        "definitions",
        "EnvironmentDefinitions",
        "What an environment defines: adding, validating and removing a concept,\na datasource or a rowset, and freezing it against any of them.",
        [
            "freeze",
            "thaw",
            "set_parameters",
            "validate_concept",
            "add_datasource_template",
            "datasource_base",
            "add_datasource",
            "delete_datasource",
            "add_rowset",
            "retire_rowset",
            "_retire_readers",
            "_add_path_concepts",
            "__post_init__",
            "user_concepts",
            "concepts_at_line",
        ],
    ),
    (
        "bindings",
        "EnvironmentBindings",
        "What an environment's bindings and merges declare: the functional\ndependencies its datasources bind, and a `merge` as a join pair.",
        [
            "binding_fds",
            "binding_determines",
            "bound_on",
            "binding_closure",
            "merge_to_join",
            "add_merge_join",
            "_lint_merge_declaration",
        ],
    ),
    (
        "builds",
        "EnvironmentBuilds",
        "An environment built for planning: for a select, as a shared baseline,\nor as a delta over one, and the stamp that says a build is still good.",
        [
            "materialize_for_select",
            "materialize_join_key",
            "materialize_baseline",
            "shared_baseline",
            "ensure_baseline",
            "materialize_delta",
            "build_stamp",
        ],
    ),
    (
        "importing",
        "EnvironmentImports",
        "Merging another environment in under an alias: its concepts, bare or\nprojected into the namespace, and what rides along with them.",
        [
            "add_import",
            "_bulk_merge_projected_concepts",
            "_merge_imported_concept",
        ],
    ),
]
DECLARE = {
    "EnvironmentDefinitions": ["add_concept", "remove_concept"],
    "EnvironmentBuilds": ["_materialize_factory"],
}
