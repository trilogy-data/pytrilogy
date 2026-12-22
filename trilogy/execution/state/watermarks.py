import json
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any

from trilogy import Executor
from trilogy.constants import REMOTE_PREFIXES, logger
from trilogy.core.enums import AddressType, Purpose
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.build.factory.factory import Factory
from trilogy.core.models.core import DataType
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.datasource.columns import ColumnAssignment, RawColumnExpr
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.datasource.freshness import (
    FreshnessLag,
    UpdateKey,
    UpdateKeys,
    UpdateKeyType,
)
from trilogy.core.models.execute.cte import CTE
from trilogy.execution.state.cache import ColumnStatsCache
from trilogy.execution.state.exceptions import (
    UNRESOLVABLE_ERRORS,
    is_corrupt_source_error,
    is_missing_source_error,
    is_schema_mismatch_error,
)
from trilogy.execution.state.isolation import hidden_datasources
from trilogy.utility import utc_now_iso

WatermarkValueType = str | int | float | Decimal | datetime | date | None


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


@dataclass
class ScalarProbe:
    """One probe query's answer, plus whether the source was readable at all.

    A value of None is ambiguous on its own - an empty table, a column the file
    does not carry, and a half-uploaded object all read as None - so corruption
    is carried alongside rather than inferred from it. Only corruption makes an
    asset stale by itself; the other two are ordinary states a comparison
    against the roots already judges.
    """

    value: WatermarkValueType = None
    unreadable: bool = False


@dataclass
class DatasourceWatermark:
    """Watermark values for one datasource, keyed by watermark key.

    The key is the concept's **full address** as known to the emitting
    environment (``order_item.created_at.date``), or the literal
    ``"update_time"`` for a table-mtime watermark, which has no concept.
    Addresses are the one deterministic identity inside an environment —
    names collide (``events.created_at`` and ``orders.created_at`` are both
    ``created_at``) and a derived property's dotted name is ambiguous
    against them. Watermarks never cross environments by key: a snapshot
    read by a different model is re-keyed through the physical column
    binding (``snapshot._rekey_for``), and cross-script root injection is
    keyed by datasource identifier, which only matches when the namespaces
    — and therefore the addresses — match too.
    """

    keys: dict[str, UpdateKey]
    #: The source could not be read (corrupt/truncated file). Its watermarks are
    #: all None for a reason that has nothing to do with what the table holds,
    #: so staleness must not compare them - the asset needs rebuilding outright.
    unreadable: bool = False
    #: When the values were read. They can be reported much later (the post-run
    #: snapshot reuses the plan's), and a reader ordering observations by age
    #: must see this time, not the report's. Not part of what was observed.
    probed_at: str = field(default_factory=utc_now_iso, compare=False)


class RefreshKind(Enum):
    SQL = "sql"
    SCRIPT = "script"


@dataclass
class StaleAsset:
    """Represents an asset that needs to be refreshed."""

    datasource_id: str
    reason: str
    filters: UpdateKeys = field(default_factory=UpdateKeys)
    kind: RefreshKind = RefreshKind.SQL
    # Stale slices of a partitioned asset, when the verdict was reached per
    # partition. The refresh narrows its select to exactly these, so a hole in
    # the middle of a range is filled without rebuilding its healthy neighbours.
    # Mutually exclusive with ``filters``: a missing slice may hold rows OLDER
    # than the incremental watermark, so ANDing the two would filter out the
    # very rows the refresh exists to write. Typed loosely to keep this module
    # free of a partitions.py import (which imports watermarks.py).
    partitions: list = field(default_factory=list)
    # The caller asked for this refresh by name (``--force``, ``--partition``)
    # rather than a probe deciding it. Execution must not re-derive it from live
    # staleness: a forced rebuild is wanted regardless, and a targeted slice may
    # look fresh (a backfill of a day the watermark is already past) while still
    # being exactly what the run was told to load.
    explicit: bool = False


def _compare_watermark_values(
    a: str | float | Decimal | date, b: str | float | Decimal | date
) -> int:
    """Compare two watermark values, returning -1, 0, or 1.

    Numbers order by value whatever their python type: a DECIMAL root against
    a DOUBLE target (a sniffed CSV) is the same order SQL's ``>`` refreshes by.
    Other type mismatches compare string representations.
    """
    if _is_number(a) and _is_number(b):
        return (a > b) - (a < b)  # type: ignore[operator]
    if type(a) is type(b):
        if isinstance(a, datetime):
            a_aware = a.tzinfo is not None
            b_aware = b.tzinfo is not None  # type: ignore[union-attr]
            if a_aware != b_aware:
                raise TypeError(
                    f"offset-naive and offset-aware datetimes: {a!r} vs {b!r}"
                )
        if a < b:  # type: ignore[operator]
            return -1
        elif a > b:  # type: ignore[operator]
            return 1
        return 0
    sa, sb = str(a), str(b)
    if sa < sb:
        return -1
    elif sa > sb:
        return 1
    return 0


def _watermark_distance(
    current: str | float | Decimal | date, expected: str | float | Decimal | date
) -> timedelta | float | Decimal | None:
    """How far ``current`` trails ``expected``, or None if not measurable.

    Ordering (``_compare_watermark_values``) is enough to say *whether* an asset
    is behind; a tolerance needs *how far*, which only exists for temporal and
    numeric values — not hashes or opaque strings.
    """
    if isinstance(current, datetime) and isinstance(expected, datetime):
        if (current.tzinfo is None) != (expected.tzinfo is None):
            raise TypeError(
                f"offset-naive and offset-aware datetimes: {current!r} vs {expected!r}"
            )
        return expected - current
    if isinstance(current, datetime) or isinstance(expected, datetime):
        return None
    if isinstance(current, date) and isinstance(expected, date):
        return expected - current
    if isinstance(current, bool) or isinstance(expected, bool):
        return None
    if _is_number(current) and _is_number(expected):
        if isinstance(current, float) or isinstance(expected, float):
            return float(expected) - float(current)  # type: ignore[arg-type]
        return expected - current  # type: ignore[operator]
    return None


def within_allowed_lag(
    current: str | float | Decimal | date | None,
    expected: str | float | Decimal | date,
    lag: FreshnessLag,
    key: str,
) -> bool:
    """Whether trailing ``expected`` by this much is still fresh.

    A missing value is never lag — an asset with no rows is empty, not behind.
    A tolerance that can't be applied to these values is a modelling error and
    raises rather than silently deciding either way.
    """
    if current is None:
        return False
    distance = _watermark_distance(current, expected)
    if distance is None:
        raise TypeError(
            f"`within` lag is set for '{key}' but its watermark values are not"
            f" measurable ({type(current).__name__} vs {type(expected).__name__});"
            " lag requires temporal or numeric watermarks"
        )
    tolerance = lag.as_timedelta
    if isinstance(distance, timedelta) and tolerance is not None:
        return distance <= tolerance
    if not isinstance(distance, timedelta) and tolerance is None:
        return distance <= lag.value
    raise TypeError(
        f"`within {lag.render()}` does not fit the watermark for '{key}'"
        f" ({type(current).__name__});"
        " use a unit for temporal watermarks and a bare number otherwise"
    )


def _execute_raw_sql_scalar(query: str, executor: Executor) -> ScalarProbe:
    """Execute a raw SQL query and return the first column of the first row.

    Yields an empty probe if the source is missing or unparseable; rolls back
    and suppresses the error. Re-raises all other exceptions.
    """
    dialect = executor.generator
    try:
        result = executor.execute_raw_sql(query).fetchone()
        return ScalarProbe(value=result[0] if result else None)
    except Exception as e:
        if is_corrupt_source_error(e, dialect):
            executor.connection.rollback()
            logger.warning(
                "[STATE_STORE] source is unreadable, treating as unbuilt: %s", e
            )
            return ScalarProbe(unreadable=True)
        if is_missing_source_error(e, dialect) or is_schema_mismatch_error(e, dialect):
            executor.connection.rollback()
            return ScalarProbe()
        raise


def _resolve_table_ref(datasource: Datasource, executor: Executor) -> str:
    if isinstance(datasource.address, Address):
        return executor.generator.render_source(datasource.address)
    return datasource.safe_address


def is_missing_local_file(datasource: Datasource) -> bool:
    """Return True if the datasource points to a local file pattern that matches no files."""
    if not isinstance(datasource.address, Address):
        return False
    return datasource.address.is_missing_locally


def _file_missing(address: Address, executor: Executor) -> bool:
    """Whether the engine reports nothing at a file address. A corrupt file
    exists - that is its own verdict - so only a missing-source error counts."""
    dialect = executor.generator
    try:
        dialect.get_file_columns(executor, address)
    except Exception as e:
        if is_missing_source_error(e, dialect):
            executor.connection.rollback()
            return True
        if is_corrupt_source_error(e, dialect):
            executor.connection.rollback()
            return False
        raise
    return False


def is_missing_file(
    datasource: Datasource,
    executor: Executor,
    cache: ColumnStatsCache | None = None,
) -> bool:
    """Return True if a file-backed datasource has no file behind it.

    A local pattern is globbed; a remote data file is only described when the
    (cached) schema read came back empty, since that is also what a missing
    file yields."""
    address = datasource.address
    if not isinstance(address, Address) or not address.is_file:
        return False
    if address.is_missing_locally:
        return True
    if (
        not address.location.startswith(REMOTE_PREFIXES)
        or address.type not in DATA_FILE_TYPES
    ):
        return False
    if _file_columns(datasource, executor, cache) is not None:
        return False
    return _file_missing(address, executor)


def _is_table_address(datasource: Datasource) -> bool:
    return not (
        isinstance(datasource.address, Address)
        and (datasource.address.is_file or datasource.address.is_query)
    )


def _cached_columns(
    datasource: Datasource,
    cache: ColumnStatsCache | None,
    fetch: Callable[[], dict[str, DataType] | None],
) -> dict[str, DataType] | None:
    key = datasource.safe_address
    if cache is None:
        return fetch()
    hit, actual = cache.get_columns(key)
    if not hit:
        actual = fetch()
        cache.set_columns(key, actual)
    return actual


def _table_columns(
    datasource: Datasource, executor: Executor, cache: ColumnStatsCache | None
) -> dict[str, DataType] | None:
    return _cached_columns(
        datasource,
        cache,
        lambda: executor.generator.get_table_columns(executor, datasource.safe_address),
    )


def _describe_file(address: Address, executor: Executor) -> dict[str, DataType] | None:
    """A missing or unreadable file has no schema to compare; those are their
    own verdicts, reached after this one. Anything else still raises."""
    dialect = executor.generator
    try:
        return dialect.get_file_columns(executor, address)
    except Exception as e:
        if is_missing_source_error(e, dialect) or is_corrupt_source_error(e, dialect):
            executor.connection.rollback()
            return None
        raise


def _file_columns(
    datasource: Datasource, executor: Executor, cache: ColumnStatsCache | None
) -> dict[str, DataType] | None:
    address = datasource.address
    assert isinstance(address, Address)
    return _cached_columns(datasource, cache, lambda: _describe_file(address, executor))


# Files whose columns are the asset's own. A script or SQL file names whatever
# its code returns, so it has no declaration to drift from.
DATA_FILE_TYPES = frozenset({AddressType.CSV, AddressType.TSV, AddressType.PARQUET})


def is_missing_table(
    datasource: Datasource,
    executor: Executor,
    cache: ColumnStatsCache | None = None,
) -> bool:
    """Return True if a table-addressed datasource has no table behind it.

    The information_schema lookup can't resolve a schema-qualified or quoted
    address, so a miss there is only confirmed by the engine itself rejecting a
    zero-row read as a missing source."""
    if not _is_table_address(datasource):
        return False
    if _table_columns(datasource, executor, cache) is not None:
        return False
    table_ref = _resolve_table_ref(datasource, executor)
    try:
        executor.execute_raw_sql(f"SELECT 1 FROM {table_ref} WHERE 1 = 0").fetchall()
    except Exception as e:
        if is_missing_source_error(e, executor.generator):
            executor.connection.rollback()
            return True
        raise
    return False


# Widths an engine picks on its own when it stores a value: DuckDB writes a
# trilogy float as DOUBLE and a count as BIGINT. A numeric the engine computes
# in floating point (`geo_y`, arithmetic over a double) is stored as DOUBLE too.
# A declared type change is caught by the model fingerprint, so only a change of
# kind is drift.
_STORAGE_FAMILY = {
    DataType.DOUBLE: DataType.FLOAT,
    DataType.NUMERIC: DataType.FLOAT,
    DataType.BIGINT: DataType.INTEGER,
}

# Zone-awareness is a kind for a table, whose DDL is rendered from the model: a
# naive column under an aware declaration coerces every write and yields naive
# watermarks the aware roots cannot be compared with. A file is written by
# `COPY (select)`, so its awareness is the source's, which a rewrite cannot
# change - judging it would rebuild forever.
_FILE_STORAGE_FAMILY = {**_STORAGE_FAMILY, DataType.TIMESTAMP: DataType.DATETIME}


def _same_storage_kind(
    actual: DataType, expected: DataType, family: dict[DataType, DataType]
) -> bool:
    return family.get(actual, actual) == family.get(expected, expected)


def schema_mismatch(
    datasource: Datasource,
    executor: Executor,
    cache: ColumnStatsCache | None = None,
) -> str | None:
    """How the existing table's columns (names or types) differ from the
    definition, or None when they agree.

    A data file is judged the same way: a watermark cannot see a column added to
    the model, so without this a file that lacks one stays "fresh" until its
    roots happen to move. Its types are compared only where the file stores
    them (parquet) — a CSV's are sniffed from the values, so a string column of
    digits reads back as an integer without any schema having changed."""
    address = datasource.address
    if _is_table_address(datasource):
        actual = _table_columns(datasource, executor, cache)
        compare_types = True
        family = _STORAGE_FAMILY
    elif (
        isinstance(address, Address)
        and address.type in DATA_FILE_TYPES
        and not address.is_missing_locally
    ):
        actual = _file_columns(datasource, executor, cache)
        compare_types = address.type == AddressType.PARQUET
        family = _FILE_STORAGE_FAMILY
    else:
        return None
    if actual is None:
        return None
    expected = {}
    for col in datasource.columns:
        concept = executor.environment.concepts[col.concept.address]
        # A concrete alias IS the physical column name — it is what the persist
        # DDL writes — so it, not the concept's safe_address, is what an
        # existing table must be compared against. Declaring
        # `carrier_code: flight.carrier.code` otherwise reads as a permanent
        # schema mismatch against a table trilogy itself just created. A
        # non-concrete alias (raw expression or function) names no column of its
        # own, so the concept's address stays the best available guess.
        name = col.alias if isinstance(col.alias, str) else concept.safe_address
        # A trait's `data_type` is the type it wraps, which is still a
        # NumericType for `numeric(p,s)::latitude`; one more step is its kind.
        expected[name.lower()] = concept.datatype.data_type.data_type
    drift = [f"missing column {n}" for n in expected if n not in actual]
    drift += [f"undeclared column {n}" for n in actual if n not in expected]
    if compare_types and not drift:
        # Only where the dialect can resolve the type (skip UNKNOWN — can't map it)
        drift = [
            f"type of {n} ({actual[n].value} vs {expected[n].value})"
            for n in expected
            if actual[n] != DataType.UNKNOWN
            and not _same_storage_kind(actual[n], expected[n], family)
        ]
    return ", ".join(drift) or None


def get_last_update_time_watermarks(
    datasource: Datasource, executor: Executor
) -> DatasourceWatermark:
    update_time = executor.generator.get_table_last_modified(
        executor, datasource.safe_address
    )
    return DatasourceWatermark(
        keys={
            "update_time": UpdateKey(
                concept_name="update_time",
                type=UpdateKeyType.UPDATE_TIME,
                value=update_time,
            )
        }
    )


def get_unique_key_hash_watermarks(
    datasource: Datasource, executor: Executor
) -> DatasourceWatermark:
    key_columns: list[ColumnAssignment] = [
        col
        for col in datasource.columns
        if executor.environment.concepts[col.concept.address].purpose == Purpose.KEY
    ]

    if not key_columns:
        return DatasourceWatermark(keys={})

    table_ref = _resolve_table_ref(datasource, executor)
    dialect = executor.generator
    watermarks = {}
    unreadable = False

    for col in key_columns:
        if isinstance(col.alias, str):
            column_name = col.alias
        elif isinstance(col.alias, RawColumnExpr):
            column_name = col.alias.text
        else:
            column_name = str(col.alias)
        hash_expr = dialect.hash_column_value(column_name)
        checksum_expr = dialect.aggregate_checksum(hash_expr)
        query = f"SELECT {checksum_expr} as checksum FROM {table_ref}"
        probe = _execute_raw_sql_scalar(query, executor)
        unreadable = unreadable or probe.unreadable

        watermarks[col.concept.address] = UpdateKey(
            concept_name=col.concept.address,
            type=UpdateKeyType.KEY_HASH,
            value=probe.value,
        )

    return DatasourceWatermark(keys=watermarks, unreadable=unreadable)


def _get_max_watermarks(
    concept_refs: list[ConceptRef],
    datasource: Datasource,
    executor: Executor,
    key_type: UpdateKeyType,
) -> DatasourceWatermark:
    """Fetch MAX watermarks for concept refs using the appropriate query expression."""
    if not concept_refs:
        return DatasourceWatermark(keys={})

    table_ref = _resolve_table_ref(datasource, executor)
    factory = Factory(environment=executor.environment)
    dialect = executor.generator
    output_addresses = {c.address for c in datasource.output_concepts}
    watermarks = {}
    unreadable = False

    for concept_ref in concept_refs:
        concept = executor.environment.concepts[concept_ref.address]
        build_concept = factory.build(concept)
        build_datasource = factory.build(datasource)
        cte: CTE = CTE.from_datasource(build_datasource)

        if concept.address in output_addresses:
            query = f"SELECT MAX({dialect.render_concept_sql(build_concept, cte=cte, alias=False)}) as max_value FROM {table_ref} as {dialect.quote(cte.base_alias)}"
        elif build_concept.lineage is None:
            raise ValueError(
                f"Concept '{concept.address}' is set as a freshness field but does not"
                f" exist on datasource '{datasource.identifier}' and cannot be derived"
                f" from other datasource fields. Add it to the datasource column list"
                f" or change the freshness field."
            )
        else:
            query = f"SELECT MAX({dialect.render_expr(build_concept.lineage, cte=cte)}) as max_value FROM {table_ref} as {dialect.quote(cte.base_alias)}"

        probe = _execute_raw_sql_scalar(query, executor)
        unreadable = unreadable or probe.unreadable

        watermarks[concept.address] = UpdateKey(
            concept_name=concept.address,
            type=key_type,
            value=probe.value,
        )

    return DatasourceWatermark(keys=watermarks, unreadable=unreadable)


def get_incremental_key_watermarks(
    datasource: Datasource, executor: Executor
) -> DatasourceWatermark:
    return _get_max_watermarks(
        datasource.incremental_by, datasource, executor, UpdateKeyType.INCREMENTAL_KEY
    )


def get_freshness_watermarks(
    datasource: Datasource, executor: Executor
) -> DatasourceWatermark:
    observed = _get_max_watermarks(
        datasource.freshness_by, datasource, executor, UpdateKeyType.UPDATE_TIME
    )
    if observed.unreadable or all(k.value is not None for k in observed.keys.values()):
        return observed
    built_through = _empty_build_watermarks(datasource, executor)
    for address, key in observed.keys.items():
        column = freshness_column(datasource, address)
        if key.value is None and column in built_through:
            key.value = built_through[column]
    return observed


def freshness_column(datasource: Datasource, address: str) -> str | None:
    return next(
        (
            col.alias
            for col in datasource.columns
            if col.concept.address == address and isinstance(col.alias, str)
        ),
        None,
    )


def encode_built_through(
    datasource: Datasource, expected: Mapping[str, UpdateKey]
) -> str | None:
    """What a build of ``datasource`` is current to, for its file to carry."""
    from trilogy.io.contract import typed_value
    from trilogy.io.errors import ContractError

    columns = {
        freshness_column(datasource, ref.address): expected[ref.address].value
        for ref in datasource.freshness_by
        if ref.address in expected
    }
    try:
        encoded = {
            column: typed_value(value)
            for column, value in columns.items()
            if column is not None and value is not None
        }
    except ContractError as e:
        logger.debug("[STATE_STORE] %s is not stamped: %s", datasource.identifier, e)
        return None
    return json.dumps(encoded) if encoded else None


def _empty_build_watermarks(datasource: Datasource, executor: Executor) -> dict:
    """What the build of a file holding no rows was current to. MAX over no rows
    is null, which would read as behind, and rebuild the same nothing, forever."""
    from trilogy.io.contract import read_typed_value

    address = datasource.address
    if not isinstance(address, Address):
        return {}
    query = executor.generator.empty_build_watermark_sql(address)
    stamped = _execute_raw_sql_scalar(query, executor).value if query else None
    if stamped is None:
        return {}
    return {
        column: read_typed_value(value)
        for column, value in json.loads(str(stamped)).items()
    }


def _probe_root_max_values(
    concept_addresses: list[str],
    executor: Executor,
    root_assets: set[str],
    where: str = "",
) -> list[Any] | None:
    """One root-only MAX probe statement; None when planning fails.

    Only planning failures are absorbed (:data:`UNRESOLVABLE_ERRORS`)."""
    non_roots = [
        ds_id
        for ds_id in list(executor.environment.datasources)
        if ds_id not in root_assets
    ]
    # Positional aliases: an address contains dots, which no alias can carry.
    selected = ", ".join(
        f"MAX({address}) -> _wm_max_{i}" for i, address in enumerate(concept_addresses)
    )
    with hidden_datasources(executor.environment, non_roots):
        try:
            result = executor.execute_ephemeral(f"SELECT {selected}{where};")
            row = result.fetchone() if result else None
        except UNRESOLVABLE_ERRORS as e:
            logger.debug(
                "[STATE_STORE] no root-derived expectation for %s: %s",
                concept_addresses,
                e,
            )
            return None
    if row is None:
        return [None] * len(concept_addresses)
    return list(row)


def get_concept_max_watermarks_abstract(
    concept_addresses: list[str],
    executor: Executor,
    root_assets: set[str],
    where: str = "",
) -> dict[str, UpdateKey]:
    """Compute MAX watermarks for derived concepts using only root datasources.

    Temporarily hides non-root datasources so the query planner is forced to
    resolve each concept exclusively from authoritative root sources. All
    concepts are grain-() scalars, so they batch into a single planned
    statement — one plan instead of one per concept.

    A concept the roots cannot answer yields a null value, not an exception —
    which is what the caller already codes against (it keeps the key only ``if
    wm.value is not None``), and the rule ``probe_expected_partitions`` follows
    for the partition-level version of the same question. It is also the normal
    answer for a model declaring no ``root`` at all: everything is hidden, so
    raising took the whole snapshot down and such a project could not report
    state. A batched statement fails planning as a unit, so on failure each
    concept is re-probed alone to preserve that per-concept contract.
    """
    unique = list(dict.fromkeys(concept_addresses))
    values: dict[str, Any] = {}
    if unique:
        batched = _probe_root_max_values(unique, executor, root_assets, where)
        if batched is not None:
            values = dict(zip(unique, batched))
        else:
            for address in unique:
                single = _probe_root_max_values([address], executor, root_assets, where)
                values[address] = None if single is None else single[0]
    return {
        address: UpdateKey(
            concept_name=address,
            type=UpdateKeyType.INCREMENTAL_KEY,
            value=values[address],
        )
        for address in unique
    }


def get_concept_max_watermark_abstract(
    concept_address: str,
    executor: Executor,
    root_assets: set[str],
) -> UpdateKey:
    """Single-concept form of :func:`get_concept_max_watermarks_abstract`."""
    return get_concept_max_watermarks_abstract(
        [concept_address], executor, root_assets
    )[concept_address]


def get_concept_max_watermarks(
    datasource: Datasource,
    concept_refs: list[ConceptRef],
    executor: Executor,
) -> DatasourceWatermark:
    """Fetch MAX watermarks for given concept refs from a root datasource.

    Used to auto-watermark roots when non-root datasources reference those concepts
    in their freshness_by/incremental_by without requiring explicit root declarations.
    """
    table_ref = _resolve_table_ref(datasource, executor)
    output_addresses = {c.address for c in datasource.output_concepts}
    factory = Factory(environment=executor.environment)
    dialect = executor.generator
    watermarks = {}
    unreadable = False

    for concept_ref in concept_refs:
        if concept_ref.address not in output_addresses:
            continue
        concept = executor.environment.concepts[concept_ref.address]
        build_concept = factory.build(concept)
        build_datasource = factory.build(datasource)
        cte: CTE = CTE.from_datasource(build_datasource)
        query = f"SELECT MAX({dialect.render_concept_sql(build_concept, cte=cte, alias=False)}) as max_value FROM {table_ref} as {dialect.quote(cte.base_alias)}"

        probe = _execute_raw_sql_scalar(query, executor)
        unreadable = unreadable or probe.unreadable

        watermarks[concept.address] = UpdateKey(
            concept_name=concept.address,
            type=UpdateKeyType.INCREMENTAL_KEY,
            value=probe.value,
        )

    return DatasourceWatermark(keys=watermarks, unreadable=unreadable)


def run_freshness_probe(probe_path: str) -> bool:
    """Run a probe script to check datasource freshness.

    The script should exit 0 and print a truthy value (true/1/yes) if up-to-date,
    or a falsy value (false/0/no) if stale. A non-zero exit code raises RuntimeError.
    """
    result = subprocess.run(
        ["uv", "run", "--no-project", "--quiet", probe_path],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Freshness probe '{probe_path}' failed (exit {result.returncode}): {result.stderr.strip()}"
        )
    return result.stdout.strip().lower() in ("true", "1", "yes")


def run_refresh_script(script_path: str, cwd: str | None = None) -> None:
    """Run a refresh script to make a refreshable-root datasource fresh.

    Exit code 0 = success; any non-zero code raises RuntimeError. stdout/stderr
    are forwarded to the trilogy logger; the script is opaque to trilogy beyond
    its exit code.
    """
    result = subprocess.run(
        ["uv", "run", "--no-project", "--quiet", script_path],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=cwd,
        check=False,
    )
    if result.stdout:
        logger.info("refresh_script %s stdout: %s", script_path, result.stdout.strip())
    if result.stderr:
        logger.info("refresh_script %s stderr: %s", script_path, result.stderr.strip())
    if result.returncode != 0:
        raise RuntimeError(
            f"Refresh script '{script_path}' failed (exit {result.returncode}): {result.stderr.strip()}"
        )
