MODULE = "trilogy/core/query_processor.py"
GROUPS = [
    (
        "query_ctes",
        "A planned node's CTEs: its source map, base name and alias, joins and\nclass.",
        ["datasource_to_cte"],
    ),
    (
        "query_build_caches",
        "The build caches a session shares across statements, and the baseline\nfactory they fork from.",
        ["_session_build_caches", "_baseline_factory", "_shared_baseline"],
    ),
    (
        "query_node",
        "A statement's planned node: discovery, connectivity and unresolved-output\nchecks, the HAVING wrap and the ORDER BY carry.",
        ["get_query_datasources", "LOGGER_PREFIX"],
    ),
    (
        "query_persist",
        "A persist statement: its projection, the scoped stages it partitions and\nthe nulls it writes.",
        ["process_persist"],
    ),
]
