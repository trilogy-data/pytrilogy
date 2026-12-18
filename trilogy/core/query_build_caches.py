"""The build caches a session shares across statements, and the baseline
factory they fork from."""

import weakref
from collections import OrderedDict
from functools import partial
from threading import RLock

from trilogy.core.enums import JoinType
from trilogy.core.models.build.factory.factory import Factory
from trilogy.core.models.build.scope import rebase_locals
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.reference_index import dependents
from trilogy.core.processing.nodes import BuildCaches

# id(environment) -> (weak handle, {stamp: {join key: BuildCaches}}). Same
# identity idiom + mutation stamp as domain_graph._MINTED_CACHE.
_SESSION_CACHE_STORE: dict[int, tuple] = {}


# Stamp generations retained per environment. More than one because refresh
# planning alternates between two long-lived states, the full environment and
# the probes' hidden-datasource window (see execution/state/isolation.py, which
# restores the stamp on exit exactly when content is restored); a single
# generation would rebuild the baseline on every alternation.
_SESSION_CACHE_GENERATIONS = 4


def _evict_session_caches(key: int, _dead) -> None:
    _SESSION_CACHE_STORE.pop(key, None)


def _session_build_caches(
    environment: Environment,
    scoped_joins: list[tuple[str, str, JoinType]] | None,
) -> BuildCaches:
    """The BuildCaches bundle for this (environment state, scoped-join set),
    reused across statements. Every entry in the bundle is a pure function of
    the author environment and the folded join set, so it stays valid exactly
    until either changes. The stamp covers every author mutation channel a
    build reads: the concept structure counter (rebinds and deletions only:
    a concept ADDED since is a new address no entry can already be keyed on,
    and `ensure_baseline` appends its unit to the cached baseline rather than
    rebuilding it), the datasource effective-write counter (content_version
    rather than mutations, so overlay push/pop and identical re-registrations
    do not evict the bundle), in-place datasource status
    flips (persist marks PUBLISHED without a dict write), datasource
    membership, and the alias map; env merges ride in the join key. While a
    concept overlay is live, the raw mutation counter is used instead so
    overlay-visible state is covered. Address/grain-keyed cache entries are
    only shareable under one join set, so a statement with its own scoped
    joins gets its own bundle. Correctness rests on a stamp identifying
    exactly one content state, which holds because counters only rewind on
    provably identical content."""
    stamp = environment.build_stamp()
    store_key = id(environment)
    cached = _SESSION_CACHE_STORE.get(store_key)
    if cached is None or cached[0]() is not environment:
        generations: OrderedDict[tuple, dict[tuple, BuildCaches]] = OrderedDict()
        _SESSION_CACHE_STORE[store_key] = (
            weakref.ref(environment, partial(_evict_session_caches, store_key)),
            generations,
        )
    else:
        generations = cached[1]
    bundles = generations.get(stamp)
    if bundles is None:
        bundles = {}
        generations[stamp] = bundles
        while len(generations) > _SESSION_CACHE_GENERATIONS:
            generations.popitem(last=False)
    else:
        generations.move_to_end(stamp)
    key = environment.materialize_join_key(scoped_joins)
    caches = bundles.get(key)
    if caches is None:
        caches = _inherited_caches(environment, scoped_joins, key) or BuildCaches()
        bundles[key] = caches
    return caches


# Priming a parent's bundle and forking it read and write the parent's caches,
# which sibling duplicates on other threads share.
_INHERIT_LOCK = RLock()


def _inherited_caches(
    environment: Environment,
    scoped_joins: list[tuple[str, str, JoinType]] | None,
    key: tuple,
) -> BuildCaches | None:
    """The bundle of the environment this one was duplicated from, rebased
    onto this one. A duplicate builds, name for name, what its parent builds
    wherever it still holds its parent's concepts, so the parent's baseline is
    built once and each duplicate builds only what it added, rebound, or
    reads those through, instead of materializing the whole model again."""
    found = environment.origin_changes()
    if found is None:
        return None
    parent, changed = found
    # an alias origin names another concept's build; left to a full build
    if changed and environment.alias_origin_lookup:
        return None
    with _INHERIT_LOCK:
        held = _session_build_caches(parent, scoped_joins)
        donor = held.env_baselines.get(key) or _shared_baseline(
            parent, held, _baseline_factory(parent, held, scoped_joins)
        )
        dirty = dependents(parent, environment, changed, key) if changed else set()
        if len(dirty) * 2 > len(donor.units):
            return None
        try:
            caches = held.fork(dirty)
        except RuntimeError:
            # the parent is planning on another thread, writing these caches
            return None
        factory = _baseline_factory(environment, caches, scoped_joins)
        caches.env_baselines[key] = environment._materialize_factory(
            rebase_locals(donor, dirty),
            factory.pseudonym_map,
            factory.grain_build_cache,
            caches.canonical_build_cache,
            caches.datasource_build_cache,
            caches.scoped_joins,
            caches.multi_select_build_cache,
        ).build_environment_rebased(environment, donor, dirty)
        return caches


def _baseline_factory(
    environment: Environment,
    caches: BuildCaches,
    scoped_joins: list[tuple[str, str, JoinType]] | None,
) -> Factory:
    if scoped_joins:
        caches.scoped_joins = scoped_joins
    if environment.merges:
        existing = set(caches.scoped_joins)
        caches.scoped_joins = caches.scoped_joins + [
            m for m in environment.merges if m not in existing
        ]
    caches.sync_pseudonym_map(environment)
    return Factory(
        environment=environment,
        canonical_build_cache=caches.canonical_build_cache,
        multi_select_build_cache=caches.multi_select_build_cache,
        grain_build_cache=caches.grain_build_cache,
        pseudonym_map=caches.pseudonym_map,
        scoped_joins=caches.scoped_joins,
    )


def _shared_baseline(environment: Environment, caches: BuildCaches, factory: Factory):
    return environment.shared_baseline(
        caches.env_baselines,
        pseudonym_map=factory.pseudonym_map,
        grain_build_cache=factory.grain_build_cache,
        canonical_build_cache=caches.canonical_build_cache,
        multi_select_build_cache=caches.multi_select_build_cache,
        datasource_build_cache=caches.datasource_build_cache,
        scoped_joins=caches.scoped_joins,
    )
