"""How a datasource is kept fresh: its update keys and the lag it may run."""

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING

from trilogy.constants import MagicConstants
from trilogy.core.enums import BooleanOperator, ComparisonOperator, DatePart
from trilogy.core.models.author.conditions import Comparison, Conditional, WhereClause

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


class UpdateKeyType(Enum):
    INCREMENTAL_KEY = "incremental_key"
    UPDATE_TIME = "update_time"
    KEY_HASH = "key_hash"


# Units with a fixed duration. month/quarter/year are deliberately excluded —
# they aren't fixed-length, so a lag expressed in them would be a lie.
LAG_UNIT_SECONDS: dict[DatePart, int] = {
    DatePart.SECOND: 1,
    DatePart.MINUTE: 60,
    DatePart.HOUR: 3600,
    DatePart.DAY: 86400,
    DatePart.WEEK: 604800,
}


@dataclass(kw_only=True)
class FreshnessLag:
    """How far behind its upstream a datasource may be and still count as fresh.

    ``unit`` set means a temporal watermark and a timedelta tolerance; ``unit``
    unset means the tolerance is in the watermark's own units (e.g. 500 ids
    behind on a monotonic incremental key).
    """

    value: int
    unit: DatePart | None = None

    @property
    def as_timedelta(self) -> timedelta | None:
        if self.unit is None:
            return None
        return timedelta(seconds=self.value * LAG_UNIT_SECONDS[self.unit])

    def render(self) -> str:
        if self.unit is None:
            return str(self.value)
        plural = "s" if self.value != 1 else ""
        return f"{self.value} {self.unit.value}{plural}"


@dataclass
class UpdateKey:
    """Represents a key used to track data freshness for incremental updates."""

    #: The watermark key: the concept's full address as known to the emitting
    #: environment, or the literal ``update_time`` for a table-mtime watermark.
    concept_name: str
    type: UpdateKeyType
    value: str | int | float | Decimal | datetime | date | None

    def to_comparison(self, environment: "Environment") -> "Comparison":
        """Convert this update key to a Comparison for use in WHERE clauses."""

        concept = environment.concepts[self.concept_name]
        right_value = self.value if self.value is not None else MagicConstants.NULL
        return Comparison(
            left=concept.reference,
            # A DECIMAL watermark stays exact; the build layer and every
            # dialect render it as a literal.
            right=right_value,  # type: ignore[arg-type]
            operator=ComparisonOperator.GT,
        )


@dataclass
class UpdateKeys:
    """Collection of update keys for a datasource."""

    keys: dict[str, UpdateKey] = field(default_factory=dict)

    def to_where_clause(self, environment: "Environment") -> WhereClause | None:
        """Convert update keys to a WhereClause for filtering."""

        comparisons = [
            key.to_comparison(environment)
            for key in self.keys.values()
            if key.value is not None
        ]
        if not comparisons:
            return None
        if len(comparisons) == 1:
            return WhereClause(conditional=comparisons[0])
        conditional = Conditional(
            left=comparisons[0],
            right=comparisons[1],
            operator=BooleanOperator.AND,
        )
        for comp in comparisons[2:]:
            conditional = Conditional(
                left=conditional, right=comp, operator=BooleanOperator.AND
            )
        return WhereClause(conditional=conditional)
