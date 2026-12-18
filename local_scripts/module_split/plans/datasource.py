MODULE = "trilogy/core/models/datasource/datasource.py"
GROUPS = [
    (
        "address",
        "Where a datasource's rows are: its address and the arguments a script\nsource takes, a query or file source, and the storage options a write\nmay set.",
        [
            "ArgumentValue",
            "AddressArgument",
            "SCRIPT_ARGS_SEPARATOR",
            "Address",
            "Query",
            "File",
            "StorageValue",
            "STORAGE_OPTIONS",
            "STORAGE_CHOICES",
            "check_storage_options",
            "validate_storage",
        ],
    ),
    (
        "freshness",
        "How a datasource is kept fresh: its update keys and the lag it may run.",
        [
            "UpdateKeyType",
            "LAG_UNIT_SECONDS",
            "FreshnessLag",
            "UpdateKey",
            "UpdateKeys",
        ],
    ),
    (
        "columns",
        "A datasource's column bindings.",
        ["RawColumnExpr", "ColumnAssignment"],
    ),
    (
        "template",
        "A datasource declaration without an address, its assertions, and one\ncomposed from the templates it extends.",
        [
            "AssertionCondition",
            "DatasourceAssertion",
            "DatasourceTemplate",
            "compose_datasource",
        ],
    ),
]
