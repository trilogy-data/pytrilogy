MODULE = "trilogy/core/processing/v4_helper/root_partition.py"
GROUPS = [
    (
        "root_partition_base",
        "The root demand record and the entity-bucket reads the root partition's\nsteps share.",
        ["_RootDemand", "_entity_key", "_peel_into_entity_bucket", "_grouping_keys"],
    ),
    (
        "root_dimension_clusters",
        "The ROOT dimension peel's clusters: which entity clusters split off the root\ndemand, and where each moves.",
        ["_split_root_dimension_clusters"],
    ),
    (
        "root_peel",
        "The ROOT dimension peel: the args each reader needs and the entity clusters\npeeled for them.",
        ["_peel_entity_clusters"],
    ),
    (
        "root_condition_scans",
        "The roots a condition's calculation reads: its d1 subgraph and the\nexistence-only roots it prunes.",
        ["_condition_calc_roots"],
    ),
]
