"""What a `~` extension region's rows decide: the aggregates evaluated over
them and the WHERE inputs tested over them. Shared by the region-domain
decision (`region_domains`) and condition placement, which must agree."""

from collections.abc import Callable, Collection, Iterable
from typing import TypeGuard

from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.models.keyspace import Keyspace, Region

from .extent_ownership import null_on_padding
from .projection import decided_at_output_grain, iter_row_lineage


def inline_arguments_taking_a_value(
    concept: BuildConcept | None,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> list[BuildConceptArgs]:
    """The arguments of the aggregate `concept` written inline (`sum(coalesce(
    amount, 0))`) that take a value on a padded row of `region`: they read
    something absent there and are not NULL for it. No concept node stands for
    one, so nothing computes it on the solid rows before they are padded."""
    if concept is None or not isinstance(concept.lineage, BuildAggregateWrapper):
        return []
    return [
        arg
        for arg in concept.lineage.function.arguments
        if isinstance(arg, BuildConceptArgs)
        and not isinstance(arg, BuildConcept)
        and not null_on_padding(arg, region, keyspace, environment)
        and any(
            not keyspace.defined_on(read.address, region)
            for read in arg.concept_arguments
        )
    ]


def nameable(argument: BuildConceptArgs) -> TypeGuard[BuildFunction]:
    """An inline argument the strategy builder can stand a concept in for and
    project on the solid rows (`_name_inline_arguments`)."""
    return isinstance(argument, BuildFunction)


def arguments_within(
    concept: BuildConcept | None,
    keys_of: Callable[[str], frozenset[str]],
    reach: frozenset[str],
) -> bool:
    """An aggregate is evaluated OVER a region's rows when they hold its every
    argument: `count(customer_id) by status` counts the customer with no order,
    under the NULL status of a row that has none."""
    if concept is None or not isinstance(concept.lineage, BuildAggregateWrapper):
        return False
    arguments = concept.lineage.function.concept_arguments
    return bool(arguments) and all(
        (keys := keys_of(arg.address)) and keys <= reach for arg in arguments
    )


def aggregates_over_region(
    members: Iterable[str],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """Every member is an aggregate evaluated over the region's rows."""
    members = tuple(members)
    return bool(members) and all(
        arguments_within(environment.concepts.get(m), keyspace.keys_of, region.reach)
        for m in members
    )


def filtered_beside(grain: Iterable[str], keyspace: Keyspace) -> bool:
    """The WHERE tests a value absent on a region the grain is carried on
    (`Region.filtered`): the aggregate reads that region's rows, and every
    other region's it groups, so the one input the WHERE is tested on holds
    them all."""
    grain = tuple(grain)
    return any(
        region.filtered and any(keyspace.carried_on(g, region) for g in grain)
        for region in keyspace.live_regions
    )


def _is_a_total(address: str, environment: BuildEnvironment) -> bool:
    concept = environment.concepts.get(address)
    return concept is not None and concept.derivation == Derivation.AGGREGATE


def evaluated_over_region(
    members: Iterable[str],
    grain: Iterable[str],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
    one_pass: bool = False,
) -> bool:
    """Aggregates the region's rows survive: they count what the region holds,
    or group by something it holds (each extension row its own group; a key
    absent there groups them all under one NULL) with
    no inline argument taking a value on the padding. Grouped by the span key
    alone (`min(amount) by user_id`), the solid rows are the whole input of an
    aggregate that is NULL on the extension row as it is where the FINAL pads
    the group it never had; only one answering a padded row differently from
    no row (`count`: 0, not NULL) takes the region. A property of the span
    (`by state`) reads the region's rows through the lookup it needs anyway,
    a shown total in the grain (`count(order_id) by day`) has its own value on
    them, and one a WHERE testing a region's rows precedes reads the rows the WHERE
    keeps (`filtered_beside`).

    Where no grouping key is held, one member counting the region brings its
    rows under the whole group (`count(model)` beside `count(id)` by `id`); the
    members absent there aggregate their NULLs.

    `one_pass`: a ROLLUP/CUBE/GROUPING SETS pass, whose subtotal rows nothing
    joins back to: an inline argument taking a value there is named and
    projected on the solid rows below the pass."""
    members, grain = tuple(members), tuple(grain)
    if aggregates_over_region(members, region, keyspace, environment):
        return True
    if _stays_solid(members, region, keyspace, environment, one_pass):
        return False
    held = [g for g in grain if keyspace.held_on(g, region)]
    if held:
        return (
            one_pass
            or filtered_beside(grain, keyspace)
            or any(g not in region.spans for g in held)
            or any(_is_a_total(g, environment) for g in grain)
            or any(
                (concept := environment.concepts.get(m)) is not None
                and concept.zero_on_empty
                for m in members
            )
        )
    return any(
        aggregates_over_region((m,), region, keyspace, environment) for m in members
    )


def _stays_solid(
    members: tuple[str, ...],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
    one_pass: bool = False,
) -> bool:
    """An inline argument takes a value on the region's padded rows."""
    return any(
        not (one_pass and nameable(argument))
        for m in members
        for argument in inline_arguments_taking_a_value(
            environment.concepts.get(m), region, keyspace, environment
        )
    )


def joined_back_short_of_a_span(
    members: tuple[str, ...],
    grain: Collection[str],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """The groups drop a span the region's rows are unmatched on (`tail` of a
    `sum(w) by model, o_name`), and a key absent there keeps those rows in a
    group of their own: joined back on `model` alone, an unflown aircraft pairs
    with the flown ones of its model."""
    held = [keyspace.held_on(g, region) for g in grain]
    return (
        any(held)
        and not all(held)
        and any(
            not strict_fd_determines(environment, grain, span) for span in region.spans
        )
        and not _stays_solid(members, region, keyspace, environment)
    )


def keyless(address: str, keyspace: Keyspace) -> bool:
    """One value for every row of the statement (`count(order_id) by *`): it
    filters the region's rows exactly as it filters the solid ones."""
    return not keyspace.keys_by_address.get(address)


def fed_gate(
    address: str, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    """A keyless value the region's rows feed (`avg(bal) by *` over the
    customers, the ones with no order included)."""
    return keyless(address, keyspace) and aggregates_over_region(
        (address,), region, keyspace, environment
    )


def reads_fed_gate(
    concept: BuildConcept,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """`concept` is a `fed_gate` or is computed from one (`count(city) by * +
    pop`, which has keys of its own)."""
    return any(
        fed_gate(c.address, region, keyspace, environment)
        for c in iter_row_lineage(concept)
    )


def restated_over_region(
    address: str,
    region: Region,
    held: set[str],
    keyspace: Keyspace,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """Whether a WHERE reading `address` is tested where a region domain's
    rows join back, not on the domain (`held`, the columns it carries) or
    below it.

    Any host below that pairs on solid keys and never sees the rows the
    domain adds back: a customer whose every order the atom rejected would
    return as an extension row, and `status is null` would never test the
    customer with no order. So is a value the region's rows carry but the
    domain does not hold (`activity`, a scalar over an aggregate by the
    span), when the final rows decide it: every output not evaluated over
    the region is grouped at a grain determining it. An aggregate the domain
    feeds unites the region's rows on its input, and the atom is applied
    there, before it, whatever its grain (`count(customer_id) by status where
    activity = 'dormant'`); beside one, an aggregate it does not feed takes
    the atom on its own input too (`_uncovered_grouping_placements`)."""
    if address in held:
        return False
    if not keyspace.defined_on(address, region) or keyless(address, keyspace):
        return True
    if not keyspace.carried_on(address, region):
        return False
    # an aggregate output a region domain feeds unites the region's rows
    unfed = [
        c
        for c in outputs
        if not (
            isinstance(c.lineage, BuildAggregateWrapper)
            and evaluated_over_region(
                (c.address,),
                c.grain.components if c.grain else (),
                region,
                keyspace,
                environment,
            )
        )
    ]
    if len(unfed) < len(outputs):
        unfed = [c for c in unfed if not isinstance(c.lineage, BuildAggregateWrapper)]
    return decided_at_output_grain(address, unfed, environment)
