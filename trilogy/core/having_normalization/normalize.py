"""Build-time HAVING normalization.

A HAVING clause may reference values that are not projected outputs. The
resolution rules (mirrored by parse-time validation in
``trilogy/parsing/v2/select_finalize/clauses.py``, which reports the genuinely
invalid cases with line positions):

* an aggregate whose value is one-per-grain-row (bare, or ``by`` a grain
  coarser than / equal to the select grain) is promoted to a hidden output and
  computed at the select grain — broadcasting it never changes the grain;
* a named aggregate/window/scalar concept reference is likewise materialized
  as a hidden plain output;
* a dimension finer than / outside the select grain — or a *finer* off-grain
  aggregate, which promotion must skip because it would fan the output out —
  becomes a post-aggregation semijoin on the grain key
  (``key in (filter key where <predicate>)``).

This runs at build time, on ``SelectLineage``, from
``Factory._build_select_lineage`` — so it applies uniformly to top-level
selects, rowset bodies, and multiselect arms, without mutating the authored
statement or the environment: minted concepts land in the (cloned) lineage's
``local_concepts``, which ``materialize_for_select`` exposes to discovery.
The pass is pure and deterministic — a lineage may be rebuilt several times
per query (rowset bodies, multiselect arms) and must normalize identically
each time.

The expression-level helpers here are shared with the parse layer, which
still performs alias substitution and user-facing validation.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from dataclasses import replace as dc_replace
from typing import Any

from trilogy.core.enums import ComparisonOperator, Derivation, FunctionType, Granularity
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.having_normalization.aggregates import (
    _aggregate_full_signature,
    _bare_row_refs,
    _collect_condition_aggregates,
    _expression_contains_window,
    _is_standard_grouping_aggregate,
    _window_key_addresses,
)
from trilogy.core.having_normalization.promotion import (
    _ChainedConcepts,
    _is_single_row_rowset_scalar,
    _promotion_grows_grain,
)
from trilogy.core.having_normalization.substitution import _substitute_having_aggregates
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    UndefinedConcept,
    UndefinedConceptFull,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    HavingClause,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.functions import (
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
)
from trilogy.core.models.author.lineage import RowsetItem, SelectLineage
from trilogy.core.models.author.membership import row_tuple_function
from trilogy.core.models.author.select_grain import set_select_grain
from trilogy.core.models.environment.environment import Environment
from trilogy.core.statements.author import _row_grain_arguments


@dataclass
class _HavingNormalization:
    """Working state for one select's HAVING normalization. Copies of the
    lineage's collections are mutated here and committed via ``dc_replace``
    only when something changed — the input lineage may be a shared
    environment object (a rowset body) and must never be mutated."""

    environment: Environment
    base: SelectLineage
    selection: list[ConceptRef]
    local_concepts: dict[str, Concept]
    hidden: set[str]
    conditional: Any
    changed: bool = False

    @property
    def line_no(self) -> int | None:
        return self.base.meta.line_number if self.base.meta else None

    def resolve(self, address: str) -> Concept | None:
        found = self.local_concepts.get(address)
        if found is not None:
            return found
        return self.environment.concepts.get(address)

    def is_unresolved(self, address: str) -> bool:
        resolved = self.resolve(address)
        return resolved is None or isinstance(
            resolved, (UndefinedConcept, UndefinedConceptFull)
        )

    def rename_map(self) -> dict[str, str]:
        """Pure-rename outputs (`X as Y`) as `source_address -> alias_address`,
        recovered from local concept ALIAS lineages — mirrors the parse layer's
        ``_alias_rename_map`` so signature matching survives the rewrite of
        HAVING refs to output aliases."""
        rename: dict[str, str] = {}
        for ref in self.selection:
            concept = self.local_concepts.get(ref.address)
            if concept is None:
                continue
            lineage = concept.lineage
            if (
                isinstance(lineage, Function)
                and lineage.operator == FunctionType.ALIAS
                and len(lineage.arguments) == 1
                and isinstance(lineage.arguments[0], ConceptRef)
            ):
                rename[lineage.arguments[0].address] = ref.address
        return rename

    def derived_lineages(self) -> Iterator[tuple[str, Any]]:
        """(address, lineage) of transform-derived selection items. Rowset-output
        locals are materialized boundaries, not select-scope derivations, and are
        excluded — matching the parse layer's ConceptTransform-only view."""
        for ref in self.selection:
            concept = self.local_concepts.get(ref.address)
            if concept is None or concept.lineage is None:
                continue
            if isinstance(concept.lineage, RowsetItem):
                continue
            yield ref.address, concept.lineage

    def row_arguments(self) -> list[ConceptRef]:
        return list(HavingClause(conditional=self.conditional).row_arguments)

    def add_hidden_output(self, concept: Concept) -> None:
        self.selection.append(concept.reference)
        self.hidden.add(concept.address)
        self.local_concepts[concept.address] = concept
        self.changed = True

    def base_grain_inputs(self) -> tuple[list[Any], set[str]]:
        """Targets and grain components of the explicit selection, computed the
        way hidden-promotion safety was judged at authoring time (no WHERE
        enrichment)."""
        targets: list[Any] = list(self.selection)
        components = Grain.from_concepts(
            targets,
            where_clause=None,
            environment=self.environment,
            local_concepts=self.local_concepts,
        ).components
        return targets, components

    def promote_aggregates(self) -> None:
        """Mint a hidden output for each HAVING aggregate that is not already a
        SELECT output, and point the HAVING reference at it.

        A HAVING aggregate filters the post-aggregation rows, so it must be a
        materialized column. Promoting a *bare or coarser* aggregate is
        grain-safe: it broadcasts one value per grain row, so the select grain
        (and therefore the grain at which every projection aggregate computes)
        is unchanged. A *finer* off-grain aggregate would instead enter the
        grain as itself and fan the output out, so it is skipped here and left
        for the semijoin rewrite in ``rewrite_finer_dims_to_membership``."""
        from trilogy.core.construction.concepts import arbitrary_to_concept

        rename = self.rename_map()
        # an output whose lineage is the HAVING aggregate (`sum(x)` pinned to
        # the select grain, beside `having sum(x) by <grain>`) is read by its
        # reference: re-inlined, the aggregate reads rows a rolled-up source
        # never carries
        existing: dict[tuple[Any, tuple[str, ...], tuple[str, ...]], ConceptRef] = {}
        for address, lineage in self.derived_lineages():
            sig = _aggregate_full_signature(lineage, rename)
            if sig is not None:
                existing.setdefault(sig, self.local_concepts[address].reference)
        base_targets: list[Any] | None = None
        base_components: set[str] = set()
        sig_to_ref: dict[tuple[Any, tuple[str, ...], tuple[str, ...]], ConceptRef] = {}
        for node in _collect_condition_aggregates(self.conditional):
            # Macros (`@rollup()`) and grouping indicators are materialized by
            # the parse layer (they need rollup-spec colocation); only mint
            # plain/off-grain/nested aggregate expressions here.
            if isinstance(node, FunctionCallWrapper) or _is_standard_grouping_aggregate(
                node
            ):
                continue
            sig = _aggregate_full_signature(node, rename)
            if sig is None or sig in sig_to_ref:
                continue
            if sig in existing:
                sig_to_ref[sig] = existing[sig]
                continue
            concept = arbitrary_to_concept(node, self.environment)
            if base_targets is None:
                base_targets, base_components = self.base_grain_inputs()
            if _promotion_grows_grain(
                concept, base_targets, base_components, self.environment
            ):
                continue
            adjusted = set_select_grain(
                concept,
                self.base.grain,
                self.environment,
                # under a select-level grouping spec, bare aggregates stay
                # un-pinned so the build factory can stamp the spec onto them
                pin_bare_aggregates=self.base.grouping is None,
            )
            self.add_hidden_output(adjusted)
            sig_to_ref[sig] = adjusted.reference
        if sig_to_ref:
            self.conditional = _substitute_having_aggregates(
                self.conditional, sig_to_ref, rename
            )
            self.changed = True

    def promote_named_refs(self) -> None:
        """A HAVING reference to a *named* aggregate concept (`auto m <- sum(x)
        by k`, or a `@macro()` aggregate used directly in HAVING) or to a scalar
        (a single-row rowset output like a whole-table `avg(...)`) is the same
        case as an inline aggregate: it must be materialized and broadcast at
        the select grain. It arrives as a plain ConceptRef (not an aggregate
        node) so ``promote_aggregates`` misses it — add it as a hidden plain
        output here. Grain-safe: a metric never contributes to grain and a
        single-row value is constant across every row. A reference *finer* than
        the grain is left for the semijoin rewrite. ``is_aggregate`` is False
        for a macro-wrapped aggregate, so key off ``derivation`` too (and
        SINGLE_ROW granularity for scalars)."""
        output_addrs = {r.address for r in self.selection}
        concepts = _ChainedConcepts(self.local_concepts, self.environment)
        for ref in self.row_arguments():
            if ref.address in output_addrs:
                continue
            named = self.resolve(ref.address)
            if named is None or isinstance(
                named, (UndefinedConcept, UndefinedConceptFull)
            ):
                continue
            grain_determined = (
                named.is_aggregate
                or named.derivation in (Derivation.AGGREGATE, Derivation.WINDOW)
                or named.granularity == Granularity.SINGLE_ROW
                or _is_single_row_rowset_scalar(named, concepts)
            )
            if not grain_determined:
                continue
            self.add_hidden_output(named)
            output_addrs.add(named.address)

    def alias_source_addresses(self) -> set[str]:
        sources: set[str] = set()
        for _, lineage in self.derived_lineages():
            for arg in _row_grain_arguments(lineage):
                sources.add(arg.address)
        return sources

    def row_grain_allowed_addresses(self) -> set[str]:
        """Addresses available as row-level references of the post-aggregation
        result: the outputs themselves plus operands of *scalar* select
        derivations (which stay at the output grain). Operands that appear only
        inside a selected aggregate or window are excluded — the grouping
        collapses them. Stricter than ``alias_source_addresses``, which
        intentionally exposes aggregate operands so an inline HAVING aggregate
        can match its projected twin."""
        allowed = {r.address for r in self.selection}
        for _, lineage in self.derived_lineages():
            for ref in _bare_row_refs(lineage):
                allowed.add(ref.address)
        return allowed | _scoped_join_mates(self.base, allowed)

    def stable_grain_keys(self) -> list[str]:
        """Grain keys usable as the semijoin anchor. A window-derived grain key
        is not stable pre-aggregation — substitute the window's own partition/
        order keys instead."""
        grain_keys = sorted(self.base.grain.components)
        stable: list[str] = []
        window_keys: set[str] = set()
        for address in grain_keys:
            concept = self.resolve(address)
            lineage = concept.lineage if concept is not None else None
            if isinstance(lineage, (NavigationWindowItem, NumberingWindowItem)):
                window_keys |= _window_key_addresses(lineage)
                continue
            if lineage is not None and _expression_contains_window(lineage):
                window_keys |= _window_key_addresses(lineage)
                continue
            stable.append(address)
        stable.extend(sorted(window_keys - set(stable)))
        return stable if stable else grain_keys

    def build_grain_key_membership(
        self, leaf: Comparison | Between, grain_keys: list[str]
    ) -> SubselectComparison:
        """Turn a HAVING predicate on a non-output dimension into a semijoin
        against the select grain key(s): the row-wise composite ``(k1, k2) in
        (filter k1 where <leaf>, filter k2 where <leaf>)``. The per-key
        filtered sets share the same predicate and are sourced together, so
        they stay correlated (the surviving key *combinations*, not the cross
        product). Always the ROW_TUPLE form — even for a single-key grain — so
        rendering is null-safe row identity matching; a scalar ``key IN
        (select ...)`` deletes any group whose key is NULL (q11/q59).

        The set is planned under the select's WHERE (``append_existence_check``),
        so a group only survives if it has a matching row *that also passed
        WHERE*. The WHERE is not restated in the filter: a copy there reads
        its aggregates and sets off the rows the WHERE kept
        (``SelectGrain.having_restated_where_recounts``)."""
        from trilogy.core.construction.concepts import arbitrary_to_concept

        if not grain_keys:
            raise InvalidSyntaxException(
                f"HAVING filters on a dimension outside the SELECT projection, but "
                f"the select has no grain key to anchor a post-aggregation semijoin "
                f"(line {self.line_no}). Move the filter to WHERE to filter before "
                f"aggregation."
            )
        key_refs: list[ConceptRef] = []
        filtered_refs: list[ConceptRef] = []
        for addr in grain_keys:
            key_concept = self.resolve(addr)
            if key_concept is None or isinstance(
                key_concept, (UndefinedConcept, UndefinedConceptFull)
            ):
                raise InvalidSyntaxException(
                    f"HAVING filters on a dimension outside the SELECT projection "
                    f"but the select grain key '{addr}' could not be resolved to "
                    f"build the semijoin (line {self.line_no}). Move the filter to "
                    f"WHERE instead."
                )
            key_ref = key_concept.reference
            filtered = arbitrary_to_concept(
                FilterItem(content=key_ref, where=WhereClause(conditional=leaf)),
                self.environment,
            )
            self.local_concepts[filtered.address] = filtered
            key_refs.append(key_ref)
            filtered_refs.append(filtered.reference)
        left = row_tuple_function(list(key_refs))
        right = row_tuple_function(list(filtered_refs))
        return SubselectComparison(
            left=left, right=right, operator=ComparisonOperator.IN
        )

    def _wrap_memberships(
        self, node: Any, needs_membership: Callable[[Any], bool], grain_keys: list[str]
    ) -> Any:
        """`node` with each leaf that needs it wrapped; `node` itself when
        none does."""
        if isinstance(node, Conditional):
            new_left = self._wrap_memberships(node.left, needs_membership, grain_keys)
            new_right = self._wrap_memberships(node.right, needs_membership, grain_keys)
            if new_left is node.left and new_right is node.right:
                return node
            return Conditional(left=new_left, right=new_right, operator=node.operator)
        if isinstance(node, Parenthetical):
            new_content = self._wrap_memberships(
                node.content, needs_membership, grain_keys
            )
            if new_content is node.content:
                return node
            return Parenthetical(content=new_content)
        if needs_membership(node):
            return self.build_grain_key_membership(node, grain_keys)
        return node

    def rewrite_finer_dims_to_membership(self, allowed_addresses: set[str]) -> None:
        """Rewrite each HAVING predicate on a dimension outside the select grain
        into a post-aggregation semijoin ``key in (filter key where <predicate>)``.

        HAVING filters *after* aggregation, so a finer-grain predicate must never
        change the value of a select-grain aggregate — it may only decide which
        select-grain rows survive (those that have at least one matching finer
        row). Filtering the select grain *key* against the keys that satisfy the
        predicate is exactly that, and — because it filters whole groups rather
        than rows within a group — it is invariant to predicate pushdown. The
        membership reuses the existing existence machinery, which sources the
        filtered set as an independent subquery that never contaminates the
        aggregate.

        A leaf needs the rewrite under either rule:

        - any of its *bare* row references (outside aggregates/windows) is not
          materialized at the output grain (``row_grain_allowed_addresses``). The
          broader ``allowed_addresses`` cannot decide this: it includes aggregate
          operands, but ``sum(x ? dim = 1) as c`` consumes ``dim`` without
          carrying it through the group CTE, so a bare HAVING ``dim`` would
          otherwise slip through unrewritten and either get pushed
          pre-aggregation (silent wrong result) or reach rendering with no
          source (INVALID_REFERENCE_BUG, q72);
        - any reference at all (including inside a finer off-grain aggregate
          that ``promote_aggregates`` deliberately skipped) is outside
          ``allowed_addresses`` — the pre-existing rule.
        """
        grain_keys = self.stable_grain_keys()
        row_grain_allowed = self.row_grain_allowed_addresses()

        def needs_membership(leaf: Any) -> bool:
            # SubselectComparison subclasses Comparison: an existing `x in <set>`
            # whose *row* side x is a non-output dimension is wrapped too (its
            # row_arguments exclude the existence RHS, so only the row side
            # counts).
            if not isinstance(leaf, (Comparison, Between)):
                return False
            extra = [
                r for r in leaf.row_arguments if r.address not in allowed_addresses
            ]
            extra += [
                r for r in _bare_row_refs(leaf) if r.address not in row_grain_allowed
            ]
            if not extra:
                return False
            # A genuinely undefined reference is reported by the final ref
            # check; don't wrap it.
            return not any(self.is_unresolved(r.address) for r in extra)

        new_conditional = self._wrap_memberships(
            self.conditional, needs_membership, grain_keys
        )
        built_membership = new_conditional is not self.conditional
        if new_conditional is not self.conditional:
            self.conditional = new_conditional
            self.changed = True

        # The membership left side is the full select-grain key tuple, but a
        # grain key need not be a projected output (e.g. a window's `order by`/
        # `partition by` key that's pulled into the grain but not selected).
        # Such a key is absent from the final CTE, so the rendered left tuple
        # resolves to INVALID_REFERENCE_BUG. Materialize any unprojected grain
        # key as a hidden output so it survives to the final CTE for the
        # semijoin to reference.
        if built_membership:
            output_addrs = {r.address for r in self.selection}
            for addr in grain_keys:
                if addr in output_addrs:
                    continue
                key_concept = self.resolve(addr)
                if key_concept is None or isinstance(
                    key_concept, (UndefinedConcept, UndefinedConceptFull)
                ):
                    continue
                self.add_hidden_output(key_concept)
                output_addrs.add(key_concept.address)

    def validate_remaining_refs(self, allowed_addresses: set[str]) -> None:
        """After promotion and the semijoin rewrite, the only row references
        left should be SELECT outputs and grain keys. Anything else is either
        undefined (normally caught at parse; backstop here) or a reference the
        rewrite could not route — report it rather than let it reach planning
        with no backing column."""
        grain = set(self.base.grain.components)
        allowed_for_having = (
            allowed_addresses | grain | {r.address for r in self.selection}
        )
        row_grain_allowed = self.row_grain_allowed_addresses() | grain
        flagged = [
            ref.address
            for ref in self.row_arguments()
            if ref.address not in allowed_for_having
        ]
        flagged += [
            ref.address
            for ref in _bare_row_refs(self.conditional)
            if ref.address not in row_grain_allowed
        ]
        undefined_refs: list[str] = []
        unhandled_refs: list[str] = []
        for address in flagged:
            if self.is_unresolved(address):
                if address not in undefined_refs:
                    undefined_refs.append(address)
            elif address not in unhandled_refs:
                unhandled_refs.append(address)
        if undefined_refs:
            refs = ", ".join(f"'{a}'" for a in undefined_refs)
            verb = "is" if len(undefined_refs) == 1 else "are"
            raise InvalidSyntaxException(
                f"HAVING references {refs}, which {verb} not defined (line "
                f"{self.line_no}). Check for a typo or import the relevant concept."
            )
        if unhandled_refs:
            refs = ", ".join(f"'{a}'" for a in unhandled_refs)
            raise InvalidSyntaxException(
                f"HAVING references {refs} outside the SELECT projection and could "
                f"not be resolved as a post-aggregation filter (line {self.line_no})."
                f" Move the filter to WHERE to filter before aggregation."
            )


def _scoped_join_mates(base: SelectLineage, addresses: set[str]) -> set[str]:
    """The scoped-join mates of `addresses`: one axis row carries every member
    of a join key group, so a HAVING test on a mate (`having b.k is null`
    beside a projected `a.k`) reads that row's presence, not a finer dim."""
    groups: list[set[str]] = []
    for left, right, _ in base.scoped_joins:
        joined = {left, right}
        for group in [g for g in groups if g & joined]:
            groups.remove(group)
            joined |= group
        groups.append(joined)
    return set().union(*(g for g in groups if g & addresses))


def normalize_select_having(
    base: SelectLineage, environment: Environment
) -> SelectLineage:
    """Resolve every non-output HAVING reference before the lineage is built:
    grain-safe aggregates and named metrics/scalars become hidden outputs;
    finer dimensions become grain-key semijoins. Returns ``base`` untouched
    when there is nothing to do; otherwise a modified copy — the input may be
    a shared environment object (rowset body) and is never mutated."""
    if base.having_clause is None:
        return base
    state = _HavingNormalization(
        environment=environment,
        base=base,
        selection=list(base.selection),
        local_concepts=dict(base.local_concepts),
        hidden=set(base.hidden_components),
        conditional=base.having_clause.conditional,
    )
    state.promote_aggregates()
    state.promote_named_refs()
    allowed_addresses = {
        r.address for r in state.selection
    } | state.alias_source_addresses()
    allowed_addresses |= _scoped_join_mates(base, allowed_addresses)
    state.rewrite_finer_dims_to_membership(allowed_addresses)
    state.validate_remaining_refs(allowed_addresses)
    if not state.changed:
        return base
    return dc_replace(
        base,
        selection=state.selection,
        local_concepts=state.local_concepts,
        hidden_components=state.hidden,
        having_clause=HavingClause(conditional=state.conditional),
    )
