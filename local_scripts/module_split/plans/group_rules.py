MODULE = "trilogy/core/processing/v4_helper/group_rules.py"
GROUPS = [
    (
        "group_rule_base",
        "The bucket records and reads every grouping rule shares.",
        [
            "NodeItem",
            "EnsureAssignedFn",
            "_sig_digest",
            "_bucket_for",
            "_add_member",
            "_add_members",
            "_by_shape",
            "_split_by_label",
            "_components",
            "overlap_components",
            "_lineage_reach",
            "_feeds_extra_signature_group",
            "_lineage_layers",
            "_stop_signature",
        ],
    ),
    (
        "group_rule_roots",
        "The ROOT grouping rule: relation sides, cosourced components and keyed\nroot buckets.",
        ["partition_roots"],
    ),
    (
        "group_rule_aggregates",
        "The AGGREGATE grouping rule: grouped and standard aggregates by grouping\nmode.",
        ["partition_aggregates"],
    ),
    (
        "group_rule_signatures",
        "The signature grouping rules: filters, basics and windows bucketed by\ntheir stopping signature and grain.",
        [
            "partition_filters_by_signature",
            "partition_basics_by_signature",
            "partition_windows",
        ],
    ),
]
