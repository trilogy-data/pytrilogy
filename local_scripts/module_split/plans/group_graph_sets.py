MODULE = "trilogy/core/processing/v4_helper/group_graph_sets.py"
GROUPS = [
    (
        "group_graph_set_records",
        "The records the concept-set passes share: a group's facts and an input pass.",
        ["GroupFacts", "_InputPass", "_leaf_inputs", "GroupIOPlan"],
    ),
    (
        "group_graph_io",
        "A group's inputs and outputs: the concepts each group reads and publishes.",
        ["_group_inputs"],
    ),
    (
        "group_graph_facts",
        "The facts a group states: its grain, with the overrides a grouping parent,\na window or a scalar spine widens it by.",
        ["_stated_facts"],
    ),
    (
        "group_graph_capability",
        "What a group can forward: the capability each group hands its consumers.",
        ["_forward_capability", "_CapabilityPass"],
    ),
]
