"""Writing a table by partition, and building one in a staging table
for dialects without transactional DDL."""

import re

from trilogy.constants import logger
from trilogy.core.enums import PersistMode
from trilogy.core.models.execute.cte import CompiledCTE
from trilogy.core.statements.execute import ProcessedQueryPersist
from trilogy.core.table_processor import CreateTableInfo
from trilogy.dialect.base_ctes import CTERenderer
from trilogy.dialect.base_settings import LOGGER_PREFIX


class PartitionWriter(CTERenderer):
    """Writing a table by partition, and building one in a staging table
    for dialects without transactional DDL."""

    def validate_partition_keys(self, query: ProcessedQueryPersist) -> None:
        """Reject an append whose partition keys this engine cannot partition on."""
        if query.persist_mode != PersistMode.APPEND:
            return
        # str() rather than .value: a traited key renders through TraitDataType.
        supported = ", ".join(
            sorted(str(x) for x in self.SUPPORTED_PARTITION_KEY_TYPES)
        )
        for key, datatype in zip(query.partition_by, query.partition_types):
            if datatype not in self.SUPPORTED_PARTITION_KEY_TYPES:
                raise ValueError(
                    f"Cannot partition an append to"
                    f" {query.output_to.address.location} by {key}: it is"
                    f" {datatype}, and {type(self).__name__} can partition"
                    f" only on {supported}."
                )

    def generate_partitioned_insert_statements(
        self,
        query: ProcessedQueryPersist,
        recursive: bool,
        compiled_ctes: list[CompiledCTE],
    ) -> list[str]:
        """Replace exactly the partitions this append produces, as staged
        DELETE + INSERT.

        A partitioned append must be idempotent per partition: rerunning one
        slice may not duplicate its rows, and may not touch any other slice.
        Standard SQL has no single statement for that (``INSERT OVERWRITE`` is
        Hive-family only), so the portable form stages the new rows, deletes the
        partition keys they cover, and inserts. Staging (rather than running the
        select twice) is what makes the DELETE and the INSERT agree on the same
        set of keys, and it lets the partition columns be named by the *target's*
        schema, which is the only place their physical names are authoritative.

        An empty select touches nothing: no keys stage, so no slice is cleared.

        Dialects that only differ in how they spell one step override that step
        (SQL Server has no ``CREATE TEMPORARY TABLE ... AS`` and no row-value
        ``IN``); BigQuery overrides the packaging, because its temp tables do
        not outlive the job that declared them. Replacing the *mechanism*
        belongs to the engine rather than here: see ``SupportsNativePersist``,
        which lets a connected API perform the write while this stays the
        renderable form and the fallback.
        """
        target = self.safe_quote(query.output_to.address.location)
        staged = self.quote(self.staging_table_name(query))
        # Rendered with no ``output``: what that keyword means is dialect-specific
        # (postgres' template turns it into a CREATE TABLE AS), so the prefix is
        # attached here rather than handed to the template.
        select = self.render_sql_template(
            recursive=recursive,
            output=None,
            full_select=compiled_ctes[-1].statement + self.render_settings(query),
            ctes=compiled_ctes[:-1],
        )
        return [
            self.render_staging_create(target, staged),
            f"INSERT INTO {staged} {select}",
            self.render_partition_delete(target, staged, query.partition_by),
            f"INSERT INTO {target} SELECT * FROM {staged}",
            self.render_staging_drop(staged),
        ]

    def render_staging_create(self, target: str, staged: str) -> str:
        """An empty table shaped like the target, to stage the new rows in."""
        return f"CREATE TEMPORARY TABLE {staged} AS SELECT * FROM {target} WHERE 1=0"

    def render_staging_drop(self, staged: str) -> str:
        return f"DROP TABLE {staged}"

    def partition_key_match(
        self, left: str, right: str, partition_by: list[str]
    ) -> str:
        """Null-safe equality across every partition key, as a boolean expression.

        Spelled out as ``a = b OR (a IS NULL AND b IS NULL)`` rather than
        ``IS NOT DISTINCT FROM``: the long form is universal, and the operator
        form is missing on older SQLite and inconsistent elsewhere. A NULL slice
        is a real slice (the state format names it ``__NULL__``), so plain ``=``
        (or a row-value ``IN``, which has the same hole) would leave it behind to
        re-append on every run."""
        return " AND ".join(
            f"({left}.{self.quote(key)} = {right}.{self.quote(key)}"
            f" OR ({left}.{self.quote(key)} IS NULL"
            f" AND {right}.{self.quote(key)} IS NULL))"
            for key in partition_by
        )

    def render_partition_delete(
        self, target: str, staged: str, partition_by: list[str]
    ) -> str:
        """Clear exactly the partition keys the staged rows cover.

        A correlated ``EXISTS`` rather than a row-value ``IN`` so the match can
        be null-safe (see :meth:`partition_key_match`) and so multi-key
        partitioning works on engines without row-value ``IN``. MySQL forbids
        referencing the delete target in a subquery and overrides this with the
        multi-table ``DELETE ... FROM ... JOIN`` form."""
        matches = self.partition_key_match(staged, target, partition_by)
        return (
            f"DELETE FROM {target} WHERE EXISTS"
            f" (SELECT 1 FROM {staged} WHERE {matches})"
        )

    def staged_table_location(self, location: str, token: str) -> str:
        """Where an audited build lands before it is published: a permanent
        table beside the target, so the swap stays within one schema."""
        head, dot, table = location.rpartition(".")
        return f"{head}{dot}{table}_trilogy_stage_{token}"

    def render_empty_copy(self, target: str, staged: str) -> list[str]:
        """Statements that create ``staged`` as a permanent, empty table shaped
        like ``target`` (unquoted locations): where an audited append lands
        its new rows. Unlike ``render_staging_create`` it must outlive the
        statement, since the rows are merged twice (clone, then target)."""
        target, staged = self.safe_quote(target), self.safe_quote(staged)
        return [f"CREATE TABLE {staged} AS SELECT * FROM {target} WHERE 1=0"]

    def render_table_clone(self, target: str, staged: str) -> list[str]:
        """Statements that make ``staged`` a full copy of ``target``, rows and
        shape, for an append to be applied to before it is audited. Both are
        unquoted locations."""
        copy = f"INSERT INTO {self.safe_quote(staged)} SELECT * FROM {self.safe_quote(target)}"
        return [*self.render_empty_copy(target, staged), copy]

    def render_partition_merge(
        self, target: str, rows: str, partition_by: list[str]
    ) -> list[str]:
        """Replace in ``target`` exactly the slices ``rows`` covers (unquoted
        locations): the publish step of an audited partitioned append, the
        same delete-and-insert the unaudited path stages through a temp table.
        Runs inside the executor's write transaction where the engine has
        one, so a slice another writer published meanwhile is kept."""
        target, rows = self.safe_quote(target), self.safe_quote(rows)
        return [
            self.render_partition_delete(target, rows, partition_by),
            f"INSERT INTO {target} SELECT * FROM {rows}",
        ]

    def render_table_swap(self, target: str, staged: str, replace: bool) -> list[str]:
        """Statements that publish ``staged`` as ``target`` (unquoted locations).

        ``replace`` is False for a plain ``create``, which must still fail when
        the target exists. The portable form is a drop and a rename, which is
        not atomic; dialects with a swap, exchange or clone override it. The
        new name is qualified like the old one: Trino resolves a bare name
        against the session schema, not the table's.

        Whole-table by design: it publishes an overwrite, or an unpartitioned
        append. A partitioned append publishes through
        ``render_partition_merge`` instead, so that only its own slices move."""
        rename = (
            f"ALTER TABLE {self.safe_quote(staged)} RENAME TO {self.safe_quote(target)}"
        )
        if not replace:
            return [rename]
        return [self.render_drop_table(target), rename]

    def render_drop_table(self, location: str) -> str:
        return f"DROP TABLE IF EXISTS {self.safe_quote(location)}"

    def staging_table_name(self, query: ProcessedQueryPersist) -> str:
        """Name of the temp table a partitioned append stages through.

        Temp tables are connection-local, so concurrent per-partition writers
        never collide on it; the target name is folded in only to keep the
        statements readable in a debug log."""
        base = re.sub(r"\W+", "_", query.output_to.address.location)
        return f"_trilogy_stage_{base}"

    def generate_partitioned_insert(
        self,
        query: ProcessedQueryPersist,
        recursive: bool,
        compiled_ctes: list[CompiledCTE],
    ) -> str:
        return ";\n".join(
            self.generate_partitioned_insert_statements(query, recursive, compiled_ctes)
        )

    def render_partition_clause(self, target: CreateTableInfo) -> str:
        """The dialect's physical partitioning DDL for a create.

        Overridden where an engine can declare partitioning in a bare CREATE:
        BigQuery (``PARTITION BY``) and Presto/Trino (``partitioned_by`` table
        property). Everywhere else the default logs and skips, because emitting
        a partition clause would either be rejected or be actively harmful:

        - **DuckDB, SQLite**: no table partitioning at all. (DuckDB partitions
          *files*; that rides on ``Address.partition_columns``, not here.)
        - **Postgres, MySQL, SQL Server**: declarative partitioning exists but
          a partitioned parent is unusable until its child partitions/boundaries
          exist: Postgres rejects an insert with "no partition of relation found
          for row", MySQL RANGE needs explicit ``VALUES LESS THAN``, SQL Server
          needs a partition function and scheme created first. Emitting the
          parent clause alone would turn a working table into one that refuses
          every write. Doing it properly means creating each slice's partition
          as it is first written, which per-partition state has the information
          to drive, but which is a feature, not a render change.
        - **Snowflake**: no declarative partitioning; ``CLUSTER BY`` is the
          pruning analogue but it is clustering, not partitioning, and automatic
          reclustering bills credits. Not something to opt a user into silently.

        A logical ``partition by`` still does real work on every dialect: it
        drives per-partition state, expected-slice discovery, and per-slice
        replacement on write."""
        if target.partition_keys:
            logger.warning(
                "%s %s declares partition keys (%s), but %s cannot express "
                "partitioning in CREATE TABLE; creating an unpartitioned table",
                LOGGER_PREFIX,
                target.name,
                ", ".join(target.partition_keys),
                type(self).__name__,
            )
        return ""
