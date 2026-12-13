"""A sub-graph label: the scope a concept is planned in, and its phase.

The scope is "" for the outer query and the rowset (or union arm) name for
rowset internals. A concept reached through the WHERE recursion is planned in
the condition phase, written as a suffix: the same concept can appear once in
the SELECT (blank) sub-graph and once in the WHERE (condition) sub-graph, and
the suffix keeps the two nodes apart. A `then where` chain gives each stage's
cross-row computations a distinct input population (the rows passing the
stages before it), so each stage after the first plans under a stage-qualified
condition label, splitting its whole lineage subtree from the other stages'.

This module is the label format's only parser; readers ask a labelled record
(`Labelled`) for its scope, phase and stage.
"""

PHASE_CONDITION_SUFFIX = "@condition"
_STAGE_QUALIFIER_PREFIX = ":s"


def _split_condition_label(label: str) -> tuple[str, int | None] | None:
    """(scope, stage index) of a condition-phase label, or None for any other.
    The stage is None for the plain `@condition` phase."""
    scope, sep, qualifier = label.partition(PHASE_CONDITION_SUFFIX)
    if not sep:
        return None
    if not qualifier:
        return scope, None
    if qualifier.startswith(_STAGE_QUALIFIER_PREFIX):
        stage = qualifier[len(_STAGE_QUALIFIER_PREFIX) :]
        if stage.isdigit():
            return scope, int(stage)
    return None


def label_scope(label: str) -> str:
    parsed = _split_condition_label(label)
    return label if parsed is None else parsed[0]


def is_condition_label(label: str) -> bool:
    """Condition phase, stage-qualified or not."""
    return _split_condition_label(label) is not None


def condition_stage_of_label(label: str) -> int | None:
    """The `then where` stage a condition-phase label is qualified with; None
    for the plain condition phase and every blank label."""
    parsed = _split_condition_label(label)
    return parsed[1] if parsed else None


def condition_label(scope: str) -> str:
    return f"{scope}{PHASE_CONDITION_SUFFIX}"


def stage_condition_label(scope: str, stage_index: int) -> str:
    return f"{scope}{PHASE_CONDITION_SUFFIX}{_STAGE_QUALIFIER_PREFIX}{stage_index}"


class Labelled:
    """A record planned under a label: its scope and phase, read off it."""

    label: str

    @property
    def scope(self) -> str:
        return label_scope(self.label)

    @property
    def is_condition(self) -> bool:
        return is_condition_label(self.label)

    @property
    def condition_stage(self) -> int | None:
        return condition_stage_of_label(self.label)
