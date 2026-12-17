MODULE = "trilogy/core/domain_graph.py"
GROUPS = [
    (
        "domain_edges",
        "The domain graph's edges: a value-set relation between two concepts\n(`DomainEdge`), a datasource's binding of one (`BindingEdge`), a functional\ndependency (`FDEdge`), and the edges a join or a lineage declares.",
        [
            "DomainRelation",
            "EdgeProvenance",
            "EdgeScope",
            "ResolvedRelation",
            "DomainEdge",
            "BindingEdge",
            "FDEdge",
            "tag_scoped_joins",
            "declared_edge_from_join",
            "structural_domain_edge",
        ],
    ),
    (
        "domain_minting",
        "Minting an environment's structural, binding and FD edges, and the full\ngraph a build reads (`assemble_full_graph`), cached per environment.",
        ["assemble_full_graph", "derived_key_inputs"],
    ),
]
