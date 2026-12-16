MODULE = "trilogy/core/domain_graph.py"
CLASS = "DomainGraph"
LAYERS = [
    (
        "domain_graph_keys",
        "DomainGraphKeys",
        "A domain graph's edges, their canonical collapse, and the key sets read\noff them: subsets, relation keys, bindings and grain keys.",
        ['*attrs', '__init__', 'add_edge', 'add_binding', 'add_fd', '_invalidate_fds', 'bound_by_datasource', 'whole_domain_holders', 'canonical_map', 'canonical', 'declared_subset_pairs', 'declared_subset_anchors', 'subset_sources', 'subset_join_map', 'outer_relation_keys', 'coalescing_relation_members', 'padded_members', 'subset_hosts', 'authored_join_members', 'incomparable_keys', 'equal_narrowable_keys', 'declared_relation_keys', 'full_relation_keys', 'left_anchor_keys', 'statement_subset_pairs', 'statement_subset_anchors', 'statement_kept_side_keys', 'join_key_groups', 'binding_sources', 'sole_grain_keys'],
    ),
    (
        "domain_graph_proofs",
        "DomainGraphProofs",
        "What a domain graph proves: equivalence, subset and relation between\nconcepts, and what a set of concepts determines or covers.",
        ['_equivalence_classes', '_subset_reachable', '_declared_incomparable', 'proven_subset', 'proven_within', '_structurally_equal', 'relation', '_conditioned_same_class', 'determines', '_canonical_fd_edges', '_fd_closure', 'covers', '_covering_fds', 'fd_minimal', 'contradicts'],
    ),
]
