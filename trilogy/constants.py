import os
import random
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from enum import Enum
from logging import getLogger
from typing import Any

# Parquet footer key: what the build that wrote the file was current to.
BUILT_THROUGH_METADATA = "trilogy_built_through"

logger = getLogger("trilogy")

DEFAULT_NAMESPACE = "local"

RECURSIVE_GATING_CONCEPT = "_terminal"

VIRTUAL_CONCEPT_PREFIX = "_virt"

# Per-side presence probes for coalescing (`full`/`union`) and subset join
# key-group members: a null test on a member reads the member's OWN side, not
# the group's mandatory coalesce. Minted in Factory._coalescing_presence_probe;
# materialized pre-merge by gen_rowset (ROWSET members) or, for
# datasource-bound ROOT members, by source_planning's
# `_datasource_renders_probe` pinning.
PRESENCE_PROBE_PREFIX = f"{VIRTUAL_CONCEPT_PREFIX}_presence_"
# A constant a join side with no solid key projects so a later join's padding
# guard can tell its rows from the rows an earlier join padded it on
# (`join_padding._presence_marker`).
PRESENCE_MARKER_PREFIX = f"{VIRTUAL_CONCEPT_PREFIX}_row_present_"

# Magic rowset name for an inline `from union(...) -> (...)` TVF; its outputs are
# exposed as bare select-local bindings, so the name never collides.
MAGIC_TVF_UNION_NAME = "_tvf_union"
# A UNION ALL's synthetic per-arm key: each arm's tuples are distinct, so
# (arm, outputs) identifies every stacked tuple and the stack is a set.
UNION_ARM_KEY = "__arm"

ENV_CACHE_NAME = ".preql_cache.json"

REMOTE_PREFIXES = (
    "gs://",
    "gcs://",
    "s3://",
    "az://",
    "abfs://",
    "abfss://",
    "http://",
    "https://",
)


class MagicConstants(Enum):
    NULL = "null"
    LINE_SEPARATOR = "\n"


NULL_VALUE = MagicConstants.NULL

AGENT_MODE_ENV = "TRILOGY_AGENT_MODE"


def agent_mode_from_env() -> bool:
    """Whether the environment declares that an agent, not a person, is writing
    the queries and reading the output."""
    value = os.environ.get(AGENT_MODE_ENV) or ""
    return value.strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Optimizations:
    predicate_pushdown: bool = True
    datasource_inlining: bool = True
    constant_inline_cutoff: int = 10
    hide_unused_concepts: bool = True
    merge_aggregate: bool = True
    # Expression terms a single-parent fold may repeat (render_probe.fold_growth:
    # each read past the first of a computed column, times the terms of its
    # expression); past it the parent stays a CTE. A term renders to ~8
    # characters and DuckDB plans ~2.4us a character and runs a fold no
    # faster, so this is ~10ms of planning.
    fold_growth_budget: int = 512
    merge_irrelevant_group_by: bool = True
    push_filtered_aggregate_input: bool = True
    push_filtered_count_into_join: bool = True
    push_semi_join_into_aggregate: bool = True
    prune_preserved_join_keys: bool = True
    simplify_null_safe_joins: bool = True
    strip_redundant_not_null: bool = True
    drop_identity_group: bool = True
    reuse_parent_lookup: bool = True
    reuse_grouping: bool = True
    drop_projection_join: bool = True
    drop_constant_base: bool = True
    merge_twin_scans: bool = True
    fold_existence_into_aggregate: bool = True
    join_hoist: bool = True
    union_dim_pushdown: bool = True
    order_inner_joins_first: bool = True
    # Raise instead of warn when the optimizer driver hits a pass or loop cap
    # (rules are deterministic, so a cap hit is a cycle between them), and
    # check each phase keeps the WHERE-atom contract (atom_contract) and each
    # render probe stays inside `may_read`'s bound. The test suite turns this on.
    enforce_fixpoint_contract: bool = False


@dataclass
class Generation:
    datasource_build_cache: bool = True


@dataclass
class Comments:
    """Control what is placed in CTE comments"""

    show: bool = False
    basic: bool = True
    joins: bool = False
    nullable: bool = False
    partial: bool = False
    source_map: bool = False


@dataclass
class Rendering:
    """Control how the SQL is rendered"""

    parameters: bool = True
    concise: bool = False

    @contextmanager
    def temporary(self, **kwargs: Any):
        """
        Context manager to temporarily set attributes and revert them afterwards.

        Usage:
            r = Rendering()
            with r.temporary(parameters=False, concise=True):
                # parameters is False, concise is True here
                do_something()
            # parameters and concise are back to their original values
        """
        # Store original values
        original_values = {key: vars(self)[key] for key in kwargs}

        # Set new values
        for key, value in kwargs.items():
            setattr(self, key, value)

        try:
            yield self
        finally:
            # Restore original values
            for key, value in original_values.items():
                setattr(self, key, value)


@dataclass
class Parsing:
    """Control Parsing"""

    strict_name_shadow_enforcement: bool = False
    select_as_definition: bool = True
    # `count(1)` counts its one record, rarely the rows its author meant: raise
    # on it in the parsed text (its imports are not checked). None raises in
    # agent mode only.
    reject_constant_count: bool | None = None

    @property
    def rejects_constant_count(self) -> bool:
        if self.reject_constant_count is None:
            return CONFIG.agent_mode
        return self.reject_constant_count


class ParserBackend(Enum):
    LARK = "lark"
    PEST = "pest"


# TODO: support loading from environments
@dataclass
class Config:
    strict_mode: bool = True
    human_identifiers: bool = True
    randomize_cte_names: bool = False
    validate_missing: bool = True
    # `--agent` sets it for one CLI run
    agent_mode: bool = field(default_factory=agent_mode_from_env)
    # Full gc pass when a DuckDB executor closes, so a long-lived process (a
    # server cycling engines) frees DuckDB instances held by reference cycles.
    collect_on_close: bool = True
    # In-memory DuckDB executors draw a recycled instance (trilogy.dialect.
    # duckdb_pool) instead of paying ~12ms to open and close their own.
    reuse_duckdb_instances: bool = True
    comments: Comments = field(default_factory=Comments)
    optimizations: Optimizations = field(default_factory=Optimizations)
    rendering: Rendering = field(default_factory=Rendering)
    parsing: Parsing = field(default_factory=Parsing)
    generation: Generation = field(default_factory=Generation)
    parser_backend: ParserBackend = ParserBackend.PEST

    @property
    def show_comments(self) -> bool:
        return self.comments.show

    def set_random_seed(self, seed: int):
        random.seed(seed)


CONFIG = Config()

CONFIG.set_random_seed(42)


def agent_parsing() -> Parsing:
    """The settings for a query an agent wrote, whatever mode the process runs in."""
    if CONFIG.parsing.reject_constant_count is None:
        return replace(CONFIG.parsing, reject_constant_count=True)
    return CONFIG.parsing
