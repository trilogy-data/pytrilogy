"""An environment's concept dictionary: lookup through overlays, namespace
suffixes and derived names, and the advice an undefined name gets."""

from __future__ import annotations

import copy
import difflib
from collections import UserDict
from collections.abc import ItemsView, Iterator, Mapping, ValuesView
from contextlib import contextmanager
from pathlib import Path
from types import MappingProxyType
from typing import Any, Never

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import Purpose
from trilogy.core.exceptions import UndefinedConceptException
from trilogy.core.models.author.concept import Concept, ConceptRef, UndefinedConceptFull
from trilogy.core.models.core import DataType


def _is_subsequence(needle: list[str], haystack: list[str]) -> bool:
    """True if every element of `needle` appears in `haystack` in order (gaps ok)."""
    it = iter(haystack)
    return all(seg in it for seg in needle)


def _subsequence_gaps(needle: list[str], haystack: list[str]) -> int:
    """Haystack segments skipped between the matched `needle` segments (greedy
    earliest match); 0 == a contiguous run. Assumes `needle` is a subsequence of
    `haystack`. Used to rank a partial-path match's tightness."""
    positions: list[int] = []
    i = 0
    for seg in needle:
        while haystack[i] != seg:
            i += 1
        positions.append(i)
        i += 1
    return positions[-1] - positions[0] - (len(positions) - 1)


def _strip_local(input: str):
    if input.startswith(f"{DEFAULT_NAMESPACE}."):
        return input[len(DEFAULT_NAMESPACE) + 1 :]
    return input


def _suggestion_pool(concept_name: str, keys: list[str]) -> list[str]:
    # Never suggest the very address being looked up (a staged placeholder for
    # it may be present in the candidate set).
    keys = [k for k in keys if k != concept_name]
    # Hide internal names — any path segment starting with `_` (mangled
    # per-rowset aliases like `_rs_alias`, model-private helpers) — unless
    # the user's own reference uses one, in which case they're fair game.
    if not any(seg.startswith("_") for seg in concept_name.split(".")):
        keys = [k for k in keys if not any(seg.startswith("_") for seg in k.split("."))]
    return keys


def _path_matches(concept_name: str, keys: list[str]) -> list[str]:
    # Partial-path match: a reference that drops an intermediate namespace
    # segment (e.g. `y1999.item_id` for the real `y1999.agg.item_id`, where the
    # rowset column kept its source namespace) shares the looked-up segments as
    # an ordered subsequence of the candidate's. Gated to >=2 segments so a bare
    # leaf doesn't match deep inside an unrelated path; ranked first because a
    # shared namespace prefix is a strong relevance signal.
    q_segs = _strip_local(concept_name).split(".")
    if len(q_segs) < 2:
        return []
    path_candidates = [
        _strip_local(k)
        for k in keys
        if k != concept_name and _is_subsequence(q_segs, _strip_local(k).split("."))
    ]
    # Rank by closeness before the cap: fewest extra segments beyond the query,
    # then the tightest (fewest-gap) match. So a bare-alias reference
    # (`ns.alias` -> `ns.alias.id`, extra 1, contiguous) outranks a deep
    # near-miss (`ns.other.alias.deep.id`, extra 3) even when the deep key was
    # inserted first. Without the sort, dict-insertion order lets deep matches
    # consume the 6-cap and bury the obvious shallow child.
    return sorted(
        path_candidates,
        key=lambda m: (
            len(m.split(".")) - len(q_segs),
            _subsequence_gaps(q_segs, m.split(".")),
        ),
    )


def _leaf_matches(concept_name: str, keys: list[str]) -> list[str]:
    # Leaf-name match: a bare reference like `first_name` (e.g. in ORDER BY,
    # where the full path is required) has no fuzzy match against the long
    # full-path keys, so difflib returns nothing. Surface every concept whose
    # path ends in `.<leaf>` so the user sees the real path(s) to use.
    leaf = concept_name.rsplit(".", 1)[-1]
    leaf_matches = [
        _strip_local(k)
        for k in keys
        if k != concept_name and k.rsplit(".", 1)[-1] == leaf
    ]
    # An exact leaf match means the user knows the NAME and missed the path —
    # a stronger signal than character-level fuzz (`warehouse_count` must
    # surface `all_orders.warehouse_count` ahead of `warehouse.county`). Rank
    # leaf matches by whole-string similarity so, within the flood of a
    # common leaf like `id`, the candidate closest to the full reference
    # (e.g. the same name in a sibling namespace) still leads.
    stripped_q = _strip_local(concept_name)
    leaf_matches.sort(
        key=lambda m: difflib.SequenceMatcher(None, stripped_q, m).ratio(),
        reverse=True,
    )
    return leaf_matches


def _same_namespace_fuzzy(stripped_q: str, stripped_keys: list[str]) -> list[str]:
    # Same-namespace fuzzy: when the reference is namespaced (`cs.x`), a fuzzy
    # match sharing that leading segment (`cs.bill_customer.id` for the typo
    # `cs.billing_customer.id`) is a far stronger signal than the generic
    # same-leaf flood or an identical name in a *different* namespace
    # (`ws.billing_customer.id`). Without this, a common leaf like `id` fills
    # every slot with unrelated `*.id` concepts and buries the near-miss.
    ns = stripped_q.split(".", 1)[0] if "." in stripped_q else None
    if not ns:
        return []
    return difflib.get_close_matches(
        stripped_q, [k for k in stripped_keys if k.split(".", 1)[0] == ns]
    )


class EnvironmentConceptDict(UserDict[str, Concept]):
    def __init__(self, *args, **kwargs) -> None:
        # Write counter for content-addressed caches over the AUTHOR
        # environment (e.g. domain_graph's minted-edge cache): unlike a
        # BuildEnvironment this dict mutates between statements, so identity
        # alone cannot prove freshness. Set before super().__init__, which may
        # already route initial data through __setitem__.
        self.mutations: int = 0
        # Effective-content counter: bumps only when a key's VALUE OBJECT
        # actually changes. Unlike `mutations` it ignores overlay push/pop and
        # identical-object rewrites, so caches that only read the durable dict
        # outside any overlay scope (the cross-statement BuildCaches store) can
        # survive a re-parse of identical statements.
        self.content_version: int = 0
        # Bumps only when an EXISTING address is rebound or deleted, never on
        # a pure addition. A concept-set cache whose every entry is keyed by
        # address stays valid across additions (a new address cannot collide
        # with an entry already made), so the cross-statement build bundle
        # stamps on this and extends itself with the new units instead of
        # rebuilding the whole environment for every `select ... as alias`.
        self.structure_version: int = 0
        super().__init__(*args, **kwargs)
        self.undefined: dict[str, UndefinedConceptFull] = {}
        self.fail_on_missing: bool = True
        self.hidden: set[str] = set()
        # Leading namespaces of rowset outputs; bounds leaf-shorthand resolution
        # (`rs.col` -> `rs.a.b.col`) to rowset namespaces. Populated by add_rowset.
        self.rowset_namespaces: set[str] = set()
        # Addresses of explicit rowset alias/transform outputs (`... as yr` ->
        # `rs.yr`), as opposed to passed-through source refs (`rs.src.yr`). A
        # leaf-shorthand that IS such a direct output must resolve to itself, not
        # expand into its deeper source path. Populated at COLLECT_SYMBOLS.
        self.rowset_alias_outputs: set[str] = set()
        # Rowset output addresses (`rs.src.col`) that leak ONLY from a scoped-join
        # condition (e.g. the other side of `cur.dow = nxt.dow`) and are never a
        # projected SELECT output. Tracked so leaf-shorthand resolution can drop
        # them as phantom candidates even before the genuine output commits (q02
        # self-relation referenced from inside a `def` body). Populated at
        # COLLECT_SYMBOLS.
        self.rowset_join_key_leaks: set[str] = set()
        self._resolving: set[str] = set()
        self._overlay_stack: list[Mapping[str, Concept]] = []
        self.populate_default_concepts()

    def duplicate(self, memo: dict[int, Any] | None = None) -> EnvironmentConceptDict:
        new = EnvironmentConceptDict()
        # One memo for the whole dict, so concepts that share structure (and
        # one concept under several keys) copy it once and keep sharing it.
        memo = {} if memo is None else memo
        # include hidden items via raw iteration
        new.update({k: copy.deepcopy(v, memo) for k, v in self.data.items()})
        new.undefined = self.undefined
        new.fail_on_missing = self.fail_on_missing
        new.hidden = set(self.hidden)
        new.rowset_namespaces = set(self.rowset_namespaces)
        new.rowset_alias_outputs = set(self.rowset_alias_outputs)
        new.rowset_join_key_leaks = set(self.rowset_join_key_leaks)
        return new

    def populate_default_concepts(self):
        from trilogy.core.internal import DEFAULT_CONCEPTS

        for concept in DEFAULT_CONCEPTS.values():
            self[concept.address] = concept

    @contextmanager
    def push_overlay(
        self, overlay: Mapping[str, Concept]
    ) -> Iterator[Mapping[str, Concept]]:
        """Install a read-only concept overlay for the duration of the scope.

        While active, reads through ``__getitem__``/``get``/``__contains__``
        consult the overlay before ``self.data``. Mutable dicts are wrapped
        in ``MappingProxyType`` so this API cannot be used as a write path;
        ``self.data`` is never mutated by overlay installation or teardown.
        The wrapper is a *live* view of the caller's dict, so concepts added
        to the underlying dict during the scope become visible immediately.
        """
        if isinstance(overlay, dict):
            view: Mapping[str, Concept] = MappingProxyType(overlay)
        else:
            view = overlay
        # Overlays redirect reads without touching self.data, so they count as
        # writes for `mutations`-stamped caches (see the field's comment).
        self.mutations += 1
        self._overlay_stack.append(view)
        try:
            yield view
        finally:
            popped = self._overlay_stack.pop()
            self.mutations += 1
            assert popped is view, "overlay stack corrupted"

    @contextmanager
    def without_overlays(self) -> Iterator[None]:
        """Temporarily detach every installed overlay.

        Commit-time write paths (``semantic_state.commit`` running
        ``add_concept``/``merge_concept``) must consult durable
        ``self.data`` rather than the pending overlay view; otherwise
        ``merge_concept``'s equality shortcut reads a staged alias and
        skips rewiring a stale ``alias_origin_lookup`` entry.
        """
        self.mutations += 1
        saved, self._overlay_stack = self._overlay_stack, []
        try:
            yield
        finally:
            self._overlay_stack = saved
            self.mutations += 1

    def __setitem__(self, key: str, item: Concept) -> None:
        self.mutations += 1
        existing = self.data.get(key)
        if existing is not item:
            self.content_version += 1
            if existing is not None:
                self.structure_version += 1
        super().__setitem__(key, item)

    def __delitem__(self, key: str) -> None:
        self.mutations += 1
        self.content_version += 1
        self.structure_version += 1
        super().__delitem__(key)

    @property
    def has_overlays(self) -> bool:
        return bool(self._overlay_stack)

    def _overlay_lookup(self, key: str) -> Concept | None:
        if not self._overlay_stack:
            return None
        for overlay in reversed(self._overlay_stack):
            hit = overlay.get(key)
            if hit is not None:
                return hit
            if "." in key and key.split(".", 1)[0] == DEFAULT_NAMESPACE:
                hit = overlay.get(key.split(".", 1)[1])
                if hit is not None:
                    return hit
            elif "." not in key:
                hit = overlay.get(f"{DEFAULT_NAMESPACE}.{key}")
                if hit is not None:
                    return hit
        return None

    def __contains__(self, key: object) -> bool:
        if isinstance(key, str) and self._overlay_lookup(key) is not None:
            return True
        if key in self.data and key not in self.hidden:
            return True
        return bool(isinstance(key, str) and DEFAULT_NAMESPACE + "." + key in self.data)

    def __iter__(self):
        return (k for k in self.data if k not in self.hidden)

    def __len__(self) -> int:
        return sum(1 for _ in self)

    def keys(self):  # type: ignore
        return [k for k in self.data if k not in self.hidden]

    def values(self) -> ValuesView[Concept]:  # type: ignore
        return [v for k, v in self.data.items() if k not in self.hidden]  # type: ignore

    def items(self) -> ItemsView[str, Concept]:  # type: ignore
        return [(k, v) for k, v in self.data.items() if k not in self.hidden]  # type: ignore

    def all_items(self) -> list[tuple[str, Concept]]:
        """Iterate all concepts including hidden ones (for build-time resolution)."""
        return list(self.data.items())

    def get(self, key: str, default: Concept | None = None) -> Concept | None:  # type: ignore[override]
        try:
            # `suggest=False`: this miss is answered with `default`, so the
            # difflib pass behind the exception's "Suggestions:" text is built
            # and thrown away. It is O(concepts) per miss and every call on a
            # successful parse lands here.
            return self.__getitem__(key, suggest=False)  # type: ignore[call-arg]
        except UndefinedConceptException:
            return default

    def raise_undefined(
        self,
        key: str,
        line_no: int | None = None,
        file: Path | str | None = None,
        suggest: bool = True,
    ) -> Never:

        matches = self._find_similar_concepts(key) if suggest else []
        message = f"Undefined concept: {key}."
        if matches:
            message += f" Suggestions: {matches}"

        if line_no:
            if file:
                raise UndefinedConceptException(
                    f"{file}: {line_no}: " + message, matches
                )
            raise UndefinedConceptException(f"line: {line_no}: " + message, matches)
        raise UndefinedConceptException(message, matches)

    def __getitem__(
        self,
        key: str,
        line_no: int | None = None,
        file: Path | None = None,
        suggest: bool = True,
    ) -> Concept | UndefinedConceptFull:
        if self._overlay_stack:
            overlay_hit = self._overlay_lookup(key)
            if overlay_hit is not None:
                return overlay_hit
        # fast access path — includes hidden (needed for build resolution)
        if key in self.data:
            return self.data[key]
        if isinstance(key, ConceptRef):
            return self.__getitem__(key.address, line_no=line_no, file=file, suggest=suggest)  # type: ignore[call-arg]
        try:
            return self.data[key]
        except KeyError:
            if "." in key and key.split(".", 1)[0] == DEFAULT_NAMESPACE:
                return self.__getitem__(key.split(".", 1)[1], line_no, suggest=suggest)  # type: ignore[call-arg]
            if DEFAULT_NAMESPACE + "." + key in self:
                return self.__getitem__(  # type: ignore[call-arg]
                    DEFAULT_NAMESPACE + "." + key, line_no, suggest=suggest
                )
            # lazy resolution of derived concepts (e.g. signup_date.year)
            derived = self._try_resolve_derived(key)
            if derived is not None:
                return derived
            # leaf-shorthand on a rowset output (`rs.col` -> `rs.a.b.col`)
            shorthand = self._try_resolve_namespace_suffix(key)
            if shorthand is not None:
                return shorthand
            if not self.fail_on_missing:
                if "." in key:
                    ns, rest = key.rsplit(".", 1)
                else:
                    ns = DEFAULT_NAMESPACE
                    rest = key
                if key in self.undefined:
                    return self.undefined[key]
                undefined = UndefinedConceptFull(
                    line_no=line_no,
                    datatype=DataType.UNKNOWN,
                    name=rest,
                    purpose=Purpose.UNKNOWN,
                    namespace=ns,
                )
                self.undefined[key] = undefined
                return undefined
        self.raise_undefined(key, line_no, file, suggest=suggest)

    def _try_resolve_namespace_suffix(self, key: str) -> Concept | None:
        """Resolve `rs.col` to a rowset output `rs.<...>.col` when exactly one
        output under namespace `rs` matches the shorthand as an ordered dotted
        subsequence. Two matches -> ambiguity error; zero -> caller's undefined.
        Scoped to rowset namespaces so it never collapses import paths."""
        q_segs = key.split(".")
        if len(q_segs) < 2 or q_segs[0] not in self.rowset_namespaces:
            return None
        prefix = q_segs[0] + "."
        candidates = [
            k
            for k in self.data
            if k != key
            and k.startswith(prefix)
            and _is_subsequence(q_segs, k.split("."))
        ]
        if len(candidates) == 1:
            return self.data[candidates[0]]
        if len(candidates) > 1:
            raise UndefinedConceptException(
                f"Ambiguous reference {key!r}: matches {sorted(candidates)}. "
                "Qualify the full path to disambiguate.",
                sorted(candidates),
            )
        return None

    def _try_resolve_derived(self, key: str) -> Concept | None:
        """Lazily resolve a derived concept like 'signup_date.year' by checking
        if the suffix matches a single-arg function valid for the parent's datatype."""

        if key in self._resolving:
            return None
        if "." not in key:
            return None
        self._resolving.add(key)
        try:
            return self._resolve_derived_inner(key)
        finally:
            self._resolving.discard(key)

    def _resolve_derived_inner(self, key: str) -> Concept | None:
        from trilogy.core.functions.factory import auto_derived_in

        parent_addr, suffix = key.rsplit(".", 1)

        parent = self.data.get(parent_addr)
        if parent is None and DEFAULT_NAMESPACE + "." + parent_addr in self.data:
            parent = self.data[DEFAULT_NAMESPACE + "." + parent_addr]
        if parent is None:
            return None

        derived = auto_derived_in(self, parent, suffix)
        if derived is None:
            return None
        self[derived.address] = derived
        return derived

    def _find_similar_concepts(
        self, concept_name: str, extra_keys: list[str] | None = None
    ):
        # Candidate set = committed concepts plus `extra_keys` — concepts STAGED
        # during the current parse (e.g. a rowset output referenced before the
        # parse commits) which aren't in `self.keys()` yet, so the suggestion
        # can still point at them.
        keys = list(self.keys())
        if extra_keys:
            keys += [k for k in extra_keys if k not in keys]
        # Ambiguity of a rowset leaf shorthand is judged against every candidate,
        # including the hidden ones filtered out of the suggestion pool below —
        # a shorthand two outputs can claim resolves to neither.
        resolvable = {_strip_local(k) for k in keys}
        keys = _suggestion_pool(concept_name, keys)
        stripped_q = _strip_local(concept_name)
        stripped_keys = [_strip_local(x) for x in keys]
        fuzzy = difflib.get_close_matches(stripped_q, stripped_keys)

        # Prefer partial-path, then same-namespace near-miss, then exact-leaf
        # matches, then general fuzzy — de-duplicated, capped. A rowset output's
        # leaf shorthand rides immediately behind its own full path, so ranking
        # is unchanged and the shorter spelling is never the missing one.
        out: list[str] = []
        for m in (
            _path_matches(concept_name, keys)
            + _same_namespace_fuzzy(stripped_q, stripped_keys)
            + _leaf_matches(concept_name, keys)
            + fuzzy
        ):
            if m in out:
                continue
            out.append(m)
            shorthand = self._rowset_leaf_shorthand(m, resolvable)
            if shorthand is not None and shorthand not in out:
                out.append(shorthand)
        return out[:6]

    def _rowset_leaf_shorthand(self, address: str, keys: set[str]) -> str | None:
        """`rs.a.b.col` -> `rs.col`, the spelling `_try_resolve_namespace_suffix`
        accepts and the docs teach. None when the address is not a deep rowset
        output, or when a sibling output shares the leaf so the shorthand would
        resolve ambiguously (or not to this address at all)."""
        segs = address.split(".")
        if len(segs) < 3 or segs[0] not in self.rowset_namespaces:
            return None
        shorthand = [segs[0], segs[-1]]
        prefix = segs[0] + "."
        matches = {
            k
            for k in keys
            if k.startswith(prefix) and _is_subsequence(shorthand, k.split("."))
        }
        return ".".join(shorthand) if matches == {address} else None
