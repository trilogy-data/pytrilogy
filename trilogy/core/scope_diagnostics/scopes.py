"""The scope a derived value is computed over: its population, grain,
window and row filters, and the role it plays in the statement."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from trilogy.constants import DEFAULT_NAMESPACE

Role = Literal["selected_output", "where_gate", "upstream"]


@dataclass
class ScopeOrder:
    expression: str
    direction: str

    def render(self) -> str:
        return f"{self.expression} {self.direction}"


@dataclass
class DerivedValueScope:
    """Factual scope of one planned aggregate/window computation."""

    name: str
    kind: Literal["aggregate", "window"]
    expression: str
    role: Role = "selected_output"
    input_row_filters: list[str] = field(default_factory=list)
    # The planner's post-normalization spelling of `input_row_filters`, reported
    # ONLY when it materially differs — e.g. a scoped-join equivalence group
    # rewrites a WHERE endpoint to the group representative. Keeps the authored
    # predicate authoritative while still showing the effective form.
    normalized_input_row_filters: list[str] = field(default_factory=list)
    # Scoped-join domain declarations in effect for this statement (`union join
    # a = b`). Reported so a rewritten WHERE endpoint reads as a join equivalence,
    # not a vanished/renamed business filter.
    scoped_joins: list[str] = field(default_factory=list)
    # Conditions admitting rows using an already-computed cross-row value
    # (e.g. `total > 1.2 * benchmark` in WHERE). Kept apart from ordinary
    # input row filters so a recursive aggregate gate never reads as a
    # plain source-population restriction.
    admitted_by: list[str] = field(default_factory=list)
    input_grain: list[str] = field(default_factory=list)
    # Identity of the counted argument itself (count/count-distinct only) —
    # NOT the input relation's row grain, which discovery decides and lineage
    # extraction cannot know. Named to keep the two from being conflated.
    argument_grain: list[str] = field(default_factory=list)
    group_by: list[str] = field(default_factory=list)
    partition_by: list[str] = field(default_factory=list)
    order_by: list[ScopeOrder] = field(default_factory=list)
    output_row_filters: list[str] = field(default_factory=list)
    input_values: list[str] = field(default_factory=list)
    # Aggregate only: the author pinned no grain, so this value took the
    # enclosing select's grain. Drives the "inherited select grain" warning;
    # internal — never serialized into `to_dict`.
    grain_inherited: bool = False
    # Window only: salt-stripped addresses the statement's WHERE and HAVING
    # constrain and the ones this window orders by. Drive the bookend
    # suppression below; internal — never serialized into `to_dict`.
    where_concepts: frozenset[str] = frozenset()
    having_concepts: frozenset[str] = frozenset()
    order_by_concepts: frozenset[str] = frozenset()

    def to_dict(self) -> dict:
        """JSON form. `input_row_filters`/`output_row_filters` are schema-stable
        (serialized even when empty — an empty `input_row_filters` means the
        unrestricted population); genuinely inapplicable fields are omitted.
        `kind`/`order_by` are not serialized: the expression is
        self-describing and ordering is deferred until grain + conditions
        prove out."""
        out: dict = {
            "name": self.name,
            "expression": self.expression,
            "role": self.role,
        }
        if self.input_values:
            out["input_values"] = self.input_values
        out["input_row_filters"] = self.input_row_filters
        if self.normalized_input_row_filters:
            out["normalized_input_row_filters"] = self.normalized_input_row_filters
        if self.scoped_joins:
            out["scoped_joins"] = self.scoped_joins
        if self.admitted_by:
            out["admitted_by"] = self.admitted_by
        if self.input_grain:
            out["input_grain"] = self.input_grain
        if self.argument_grain:
            out["argument_grain"] = self.argument_grain
        if self.kind == "aggregate":
            out["group_by"] = self.group_by
        if self.kind == "window":
            out["partition_by"] = self.partition_by
        out["output_row_filters"] = self.output_row_filters
        return out


def _short(address: str) -> str:
    parts = address.split(".")
    if parts and parts[0] == DEFAULT_NAMESPACE:
        parts = parts[1:]
    # anonymous inline-subquery namespaces are planner bookkeeping, not names
    while len(parts) > 1 and parts[0].startswith("_subquery"):
        parts = parts[1:]
    return ".".join(parts)
