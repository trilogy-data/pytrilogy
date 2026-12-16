MODULE = "trilogy/core/processing/v4_helper/region_domains.py"
GROUPS = [
    (
        "region_domain_base",
        "A region domain's record, and the region reads its steps share: whether a\nregion is demanded, padded, mixed or split.",
        [
            "RegionDomain",
            "_counted",
            "_mixes_region",
            "_pads_region",
            "_region_is_demanded",
            "_splits_for_region",
        ],
    ),
    (
        "region_domain_scope",
        "A region's domain: its scope, members, undelivered filters, null members\nand padding values.",
        ["_region_domain"],
    ),
    (
        "region_domain_feeds",
        "Region domains fed to present scalars: who reads a domain, who counts it\nand the solid roots detached from it.",
        ["feed_region_domains_to_present_scalars"],
    ),
    (
        "region_domain_streams",
        "Row streams and producers a region domain splits or detaches: carried-only\nrow streams, key aggregates apart and FINAL span producers.",
        [
            "split_carried_only_row_streams",
            "key_aggregates_apart",
            "carry_region_spans",
            "detach_final_span_domain_producers",
            "_carried_arguments",
            "_reads_only_carried",
        ],
    ),
]
