"""Whether a predicate is safe past a CTE's grouping, windows and null
extension, and the padding a child adds."""

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConceptArgs
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.condition_utility import gather_windows
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.functions import BuildWindowItem
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.optimizations.utils import (
    null_padded_nodes,
    output_addresses,
    zero_filled_reads,
)
from trilogy.core.processing.utility import equivalent_addresses


def _predicate_safe_past_null_extension(
    candidate: BuildComparison | BuildConditional | BuildParenthetical,
    cte: CTE | UnionCTE,
    parent_cte: CTE | UnionCTE,
) -> bool:
    """A predicate that NULL operands can satisfy (`x IS NULL`, null-defaulted
    coalesce forms) may hold at this CTE precisely because an outer join
    null-extended the parent's columns: a presence probe's `IS NULL` is true
    exactly on the rows the parent contributed nothing to. Evaluated inside
    the parent it reads real rows instead and inverts meaning. Only
    null-rejecting predicates commute with a null-extending join: rows they
    keep must have real parent values, so pre- and post-join filtering agree."""
    # `null_padded_nodes` also names the implicit left of a RIGHT/FULL join:
    # the FROM base and every side joined before it.
    if not isinstance(cte, CTE) or not _parent_nullable_in_cte(cte, parent_cte.name):
        return True
    # a COUNT this CTE coalesces to 0 (`zero_fills_count`) is accepted by
    # `count = 0` on the very rows the join padded
    proven = condition_proves_non_null(candidate) - zero_filled_reads(cte, candidate)
    return {x.address for x in candidate.row_arguments} <= proven


def _parent_materialized_addrs(parent: CTE | UnionCTE) -> set[str]:
    """Addresses a parent CTE exposes as plain output columns: a non-empty
    ``source_map`` entry means the concept is pulled from upstream rather than
    derived inline. Handed to ``is_scalar_condition`` so an aggregate-derived
    concept already materialized in the parent counts as scalar there.
    """
    if isinstance(parent, UnionCTE):
        return output_addresses(parent)
    return {addr for addr, sources in parent.source_map.items() if sources}


def _parent_nullable_in_cte(cte: CTE, parent_name: str) -> bool:
    """True if ``parent_name`` is on the nullable side of any outer join on
    ``cte``. A nullable parent can be NULL-padded by the join, so rows whose
    filter column is NULL slip through a removed predicate but would have
    failed the original WHERE."""
    return any(node.name == parent_name for node in null_padded_nodes(cte))


def _passes_padding_a_child_adds(
    candidate: BuildConditional | BuildComparison | BuildParenthetical,
    parent: CTE | UnionCTE,
    children: list[CTE | UnionCTE],
) -> bool:
    """A child that outer-joins the parent tests the atom on rows the join
    padded too. One the all-NULL row passes (`cost is null`) keeps those
    rows, so filtering the parent first changes which rows the child pads:
    a product the WHERE drops comes back as a padded NULL cost."""
    if set(condition_proves_non_null(candidate)) & {
        c.address for c in candidate.row_arguments
    }:
        return False
    return any(
        isinstance(child, CTE) and _parent_nullable_in_cte(child, parent.name)
        for child in children
    )


def _reads_padded(cte: CTE | UnionCTE, address: str) -> bool:
    """`cte`'s column of `address` comes off a side a join pads, here or in
    the CTE it is read from."""
    if not isinstance(cte, CTE):
        return False
    sources = set(cte.source_map.get(address) or ())
    return bool(sources & {node.name for node in null_padded_nodes(cte)}) or any(
        _reads_padded(parent, address)
        for parent in cte.parent_ctes
        if parent.name in sources
    )


def _parent_pads_a_default(
    candidate: BuildComparison | BuildConditional | BuildParenthetical,
    cte: CTE | UnionCTE,
    parent: CTE,
) -> bool:
    """The candidate tests a named default (`coalesce(weight, 1)`) `cte` reads
    elsewhere, and `parent` holds it padded: NULL where the default passes
    (`QueryDatasource._padded_suffix`)."""
    return any(
        arg.derivation is Derivation.BASIC
        and null_sensitive(arg)
        and parent.name not in (cte.source_map.get(arg.address) or ())
        and _reads_padded(parent, arg.address)
        for arg in candidate.row_arguments
    )


def _predicate_safe_past_windows(candidate, cte: CTE | UnionCTE) -> bool:
    """True if ``candidate`` can be pushed into/below ``cte`` without changing
    the result of any window function ``cte`` computes.

    A row predicate may only cross a window when it references only that
    window's PARTITION BY keys: dropping whole partitions leaves every surviving
    row's window value unchanged. A predicate on an ORDER BY key or any other
    input changes lead/lag/rank results, so it must stay above the window.
    Window virt-concepts are not in ``source_map``, so detection keys off
    output-column lineage, including windows nested inside arithmetic.
    """
    materialized = _parent_materialized_addrs(cte)
    window_lineages: list[BuildWindowItem] = []
    # one walk for the CTE: columns share most of their lineage
    seen: set[str] = set()
    for col in cte.output_columns:
        window_lineages.extend(gather_windows(col.lineage, materialized, seen))
    if not window_lineages:
        return True
    if not isinstance(candidate, BuildConceptArgs):
        return False
    row_args = {x.address for x in candidate.row_arguments}
    if not row_args:
        return False
    for lineage in window_lineages:
        partition = {p.address for p in lineage.over}
        if not row_args.issubset(partition):
            return False
    return True


def _predicate_safe_past_grouping(candidate, cte: CTE | UnionCTE) -> bool:
    """True if ``candidate`` can be applied inside ``cte`` without changing any
    aggregate it computes.

    A scalar predicate lands in a grouping CTE as a pre-aggregation WHERE,
    which preserves the aggregates only when the predicate is constant within
    each group and so drops whole groups: every row argument must be a group
    key (or pseudonym of one), or a property whose keys are all group keys.
    Anything else filters rows inside groups and silently changes the
    aggregates. This holds for every atom regardless of provenance;
    pre-aggregation placement of a WHERE is discovery's job, not this pass's.

    An atom over an aggregate lands as a HAVING, which may name only grouped
    columns: a property its keys determine is no column there
    (`tree_form = 'broadleaf' or sum(x) < 0` over a group by species).
    """
    if isinstance(cte, UnionCTE) or not cte.group_to_grain:
        return True
    if not isinstance(candidate, BuildConceptArgs):
        return False
    group_addrs = equivalent_addresses(cte.group_concepts)
    having = any(arg.is_aggregate for arg in candidate.row_arguments)
    for arg in candidate.row_arguments:
        if arg.address in group_addrs or set(arg.pseudonyms) & group_addrs:
            continue
        if (
            arg.keys
            and set(arg.keys).issubset(group_addrs)
            and (arg.is_aggregate or not having)
        ):
            continue
        return False
    return True
