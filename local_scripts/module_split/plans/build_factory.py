MODULE = "trilogy/core/models/build_factory.py"
GROUPS = [
    (
        "factory_pins",
        "A factory's state and what it reads before building a concept: the\nselect's pins, a concept's resolution grain, its keys and its grain.",
        ["_rowset_determines", "_fans_out_past", "MultiSelectBuildCache"],
    ),
    (
        "factory_expressions",
        "Building an expression: a primitive, a function and its arguments,\nwindows, conditions, presence probes and constants.",
        ["_is_cross_row_instantiation"],
    ),
]
