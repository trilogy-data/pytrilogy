MODULE = "trilogy/core/models/environment/environment.py"
RUNTIME = True
GROUPS = [
    (
        "fields",
        "An environment's fields.",
        ["EnvironmentFields"],
    ),
    (
        "definitions",
        "What an environment defines: adding, validating and removing a concept,\na datasource or a rowset, and freezing it against any of them.",
        ["_reads_any"],
    ),
]
