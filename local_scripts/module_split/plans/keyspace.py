MODULE = "trilogy/core/processing/v4_helper/keyspace.py"
GROUPS = [
    (
        "keyspace_regions",
        "A keyspace's extension regions: each region's peers, what empties it, its\nown reach and spans.",
        [
            "_extension_region",
            "_completions",
            "_entity_reach",
            "_identifying_keys",
            "_identity_cause",
        ],
    ),
    (
        "keyspace_region_reads",
        "The reads of a keyspace's regions: axis arms, connected spans and\nwitnesses.",
        ["_region_reads", "_RegionReads", "null_rejected"],
    ),
    (
        "keyspace_witness",
        "A rowset's witness: its key handles, regions and span spellings.",
        ["rowset_witness", "RowsetWitness", "RowsetRegion"],
    ),
    (
        "keyspace_facts",
        "The model facts a scope reads: sources, row identities, generated domains\nand carried columns.",
        [
            "scope_facts",
            "ModelFacts",
            "_carried",
            "_stamped",
            "_SourceFacts",
            "Carried",
            "_better",
            "_identifying",
        ],
    ),
    (
        "keyspace_entities",
        "The entity keys a group reads, by address, grouping and grain pin.",
        ["_entity_keys", "entity_keys", "_Declared", "lineage_reads"],
    ),
]
