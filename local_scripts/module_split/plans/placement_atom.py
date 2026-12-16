MODULE = "trilogy/core/processing/v4_helper/placement_atom.py"
GROUPS = [
    (
        "placement_upstream",
        "An atom's upstream-most placements: the hosts reading unfiltered rows and\nthe set gates FINAL pairs.",
        ["_upstream_most_placements"],
    ),
    (
        "placement_region_domain",
        "An atom placed on a region domain: its grouping hosts and the rows and\noutputs beside them.",
        ["_region_domain_placement"],
    ),
    (
        "placement_candidates",
        "An atom's candidate groups, and the entity peels beside a row stream.",
        ["_atom_candidates"],
    ),
    (
        "placement_elected_hosts",
        "The hosts an atom is elected to: the elected, post-aggregation and\nrow-stream hosts.",
        [
            "_elected_hosts",
            "_post_aggregation_hosts",
            "_row_stream_hosts",
            "_reads_past_region_domain",
            "_upstream_most",
        ],
    ),
    (
        "placement_host_filters",
        "The narrowings of an atom's hosts: cross-grain, unbarred, within a\nproducer's closure, joined rows and the disconnected gate.",
        [
            "_cross_grain_hosts",
            "_unbarred_hosts",
            "_within_producer_closures",
            "_joined_rows_placement",
            "_disconnected_gate",
        ],
    ),
]
