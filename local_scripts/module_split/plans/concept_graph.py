MODULE = "trilogy/core/processing/v4_helper/concept_graph.py"
GROUPS = [
    (
        "concept_graph_aggregates",
        "The concept graph's aggregate passes: outputs hosted on row-preserving\naggregates, and aggregates constrained by root conditions.",
        [
            "_host_outputs_on_row_preserving_aggregates",
            "_constrain_aggregates_by_root_conditions",
        ],
    ),
    (
        "concept_graph_relations",
        "The concept graph's relation passes: unsourced relation mates, collapsed\nrelation origins and rowset handle relations.",
        [
            "_unsourced_relation_mates",
            "_walk_collapsed_relation_origins",
            "_add_rowset_handle_relations",
            "computed_origin_relation_members",
            "_memberships",
        ],
    ),
    (
        "concept_graph_conditions",
        "The concept graph's condition walk: the graph walk, its conditions and\nstaged labels.",
        ["_graph_walk", "_walk_conditions", "_staged_condition_labels"],
    ),
    (
        "concept_graph_existence",
        "The concept graph's existence edges: existence-only marks, sources,\nconstraint edges and atom uses.",
        [
            "_mark_existence_only",
            "_atom_uses",
            "_walk_existence_sources",
            "_add_constraint_edges",
            "_add_existence_edges",
            "_sink_ids",
        ],
    ),
]
