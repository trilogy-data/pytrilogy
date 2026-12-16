MODULE = "trilogy/core/processing/v4_helper/network_build.py"
GROUPS = [
    (
        "network_candidates",
        "A source network's candidates: scans, connectors, relevant nodes and the\ndominated arms dropped.",
        ["_network_candidates", "_concept", "connector_join_keys"],
    ),
    (
        "network_inputs",
        "A source network's inputs: what each node emits, the probes it offers and\nthe columns it owes.",
        [
            "_network_inputs",
            "_NetworkInputs",
            "rollup_concepts_by_node",
            "terminal_addresses",
        ],
    ),
    (
        "network_nulls",
        "Null reads of a network's expressions: null-sensitive and null-absorbing.",
        ["null_sensitive", "absorbs_null"],
    ),
]
