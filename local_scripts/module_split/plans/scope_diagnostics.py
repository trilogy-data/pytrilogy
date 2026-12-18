MODULE = "trilogy/core/scope_diagnostics/extract.py"
GROUPS = [
    (
        "scopes",
        "The scope a derived value is computed over: its population, grain,\nwindow and row filters, and the role it plays in the statement.",
        ["Role", "ScopeOrder", "DerivedValueScope", "_short"],
    ),
    (
        "render",
        "Rendering derived-value scopes and the expressions they hold for a\nreader.",
        [
            "_UNRESTRICTED",
            "render_scope_expr",
            "_render_scoped_join",
            "render_derived_value_scopes",
        ],
    ),
    (
        "value_warnings",
        "Warnings read off the scopes: a filtered window, and a scoped join\nside nothing reads.",
        [
            "derived_value_warnings",
            "_window_filter_is_deliberate",
            "scoped_join_unused_side_warnings",
        ],
    ),
]
