"""Datasource `assert` clauses: parsed on both backends, round-tripped by the
renderer, and enforced between a build's write and its swap into the asset."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pytest

from trilogy import Dialects, Executor
from trilogy import executor as executor_module
from trilogy.core.assertions import (
    AssertionSpecError,
    map_expression,
    plan_assertion,
    substitute,
)
from trilogy.core.enums import FunctionType
from trilogy.core.exceptions import InvalidSyntaxException, ModelValidationError
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.functions import Function
from trilogy.core.models.environment.environment import Environment
from trilogy.execution.assertions import (
    DatasourceAssertionError,
    UnanswerableAssertionError,
    pinned_datasource,
)
from trilogy.execution.staged_write import STAGING_DIR
from trilogy.parsing.render import Renderer
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.model import HydrationError
from trilogy.parsing.v2.pest_backend import parse_pest

HEADER = """
key id int;
property id.source string;
"""

ASSERTS = """
assert count(id) >= 0.75 * prior(count(id))
assert count(id) by source >= 0.75 * prior(count(id) by source)
assert count(id ? source = 'A') >= 100
"""


def _model(target: str) -> str:
    return (
        HEADER
        + "root datasource raw (id: id, source: source) grain (id) address raw;\n"
        + "datasource built (id: id, source: source)\ngrain (id)\n"
        + target
        + "\nfreshness by id"
        + ASSERTS
        + ";"
    )


def _parse_datasource(trailer: str):
    env = Environment()
    env.parse(
        HEADER
        + "datasource plain (id: id, source: source) grain (id) address plain "
        + trailer
        + ";"
    )
    return env.datasources["plain"]


class TestSyntax:
    @pytest.mark.parametrize("backend", [parse_lark, parse_pest])
    def test_parses_on_both_backends(self, backend) -> None:
        backend(_model("address built"))

    def test_hydrates_in_order(self) -> None:
        ds = _parse_datasource(ASSERTS)
        rendered = [Renderer().to_string(a.condition) for a in ds.assertions]
        assert rendered == [
            "count(id) >= 0.75 * prior(count(id))",
            "count(id) by source >= 0.75 * prior(count(id) by source)",
            "count(id ? source = 'A') >= 100",
        ]
        assert ds.assertions[0].line_no is not None

    def test_round_trips(self) -> None:
        rendered = Renderer().to_string(_parse_datasource(ASSERTS))
        env = Environment()
        env.parse(HEADER + rendered)
        again = env.datasources["plain"]
        assert [str(a) for a in again.assertions] == [
            str(a) for a in _parse_datasource(ASSERTS).assertions
        ]

    def test_namespaced_import_keeps_assertions(self, tmp_path: Path) -> None:
        (tmp_path / "plain.preql").write_text(
            HEADER
            + "datasource plain (id: id, source: source) grain (id) address plain"
            + ASSERTS
            + ";",
            encoding="utf-8",
        )
        env = Environment(working_path=tmp_path)
        env.parse("import plain as p;")
        ds = env.datasources["p.plain"]
        assert len(ds.assertions) == 3
        assert "p.id" in {
            r.address for r in ds.assertions[0].condition.concept_arguments
        }

    @pytest.mark.parametrize(
        "trailer,message",
        [
            ("assert count(id) by source >= prior(count(id))", "no `by` grain"),
            ("assert count(id) >= id", "outside an aggregate"),
            ("assert prior(prior(count(id))) > 0", "cannot be nested"),
            ("assert id > 0", "measures nothing"),
            ("assert count(id) by source >= count(id) by id", "share one `by` grain"),
        ],
    )
    def test_rejects_shapes(self, trailer: str, message: str) -> None:
        with pytest.raises(HydrationError, match=message):
            _parse_datasource(trailer)

    def test_rejects_unstored_column(self) -> None:
        env = Environment()
        with pytest.raises(HydrationError, match="neither store nor derive"):
            env.parse(
                HEADER
                + "property id.extra int;\n"
                + "datasource plain (id: id) grain (id) address plain"
                + " assert count(extra) > 0;"
            )

    def test_prior_outside_assert_has_no_sql(self) -> None:
        executor = Dialects.DUCK_DB.default_executor(environment=Environment())
        executor.parse_text(HEADER + "datasource plain (id, source) address plain;")
        with pytest.raises(InvalidSyntaxException, match="only valid inside"):
            executor.generate_sql("select prior(count(id)) as x;")


class TestPlan:
    def test_terms_and_template(self) -> None:
        ds = _parse_datasource(
            "assert abs(count(id) - prior(count(id))) / prior(count(id)) < 0.25"
        )
        plan = plan_assertion(ds.assertions[0].condition)
        assert [t.placeholder for t in plan.new_terms] == ["__assert_new_0"]
        # the repeated prior term is read once
        assert [t.placeholder for t in plan.prior_terms] == ["__assert_prior_0"]
        assert plan.group_keys == []
        assert (
            Renderer().to_string(
                substitute(
                    plan.template, {"__assert_new_0": 80, "__assert_prior_0": 100}
                )
            )
            == "abs(80 - 100) / 100 < 0.25"
        )

    def test_group_keys(self) -> None:
        ds = _parse_datasource(ASSERTS)
        plan = plan_assertion(ds.assertions[1].condition)
        assert [k.address for k in plan.group_keys] == ["local.source"]

    def test_map_expression_reaches_leaves(self) -> None:
        tree = Function(
            operator=FunctionType.ADD,
            output_datatype="int",  # type: ignore[arg-type]
            output_purpose="property",  # type: ignore[arg-type]
            arguments=[ConceptRef(address="x.a"), 1],
            arg_count=2,
        )
        swapped = map_expression(
            tree, lambda n: 5 if isinstance(n, ConceptRef) else None
        )
        assert list(swapped.arguments) == [5, 1]

    def test_spec_error_type(self) -> None:
        with pytest.raises(AssertionSpecError):
            plan_assertion(ConceptRef(address="local.id"))


def _executor(tmp_path: Path, target: str) -> tuple[Executor, object]:
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    executor.execute_raw_sql(
        "CREATE TABLE raw AS SELECT i AS id,"
        " CASE WHEN i % 10 = 0 THEN 'B' ELSE 'A' END AS source FROM range(1000) t(i)"
    )
    executor.parse_text(_model(target))
    return executor, executor.environment.datasources["built"]


class TestFileTarget:
    def test_failed_build_keeps_asset(self, tmp_path: Path, caplog) -> None:
        target = tmp_path / "built.parquet"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        with caplog.at_level("WARNING", logger="trilogy"):
            executor.update_datasource(built)
        assert "no previous asset" in caplog.text
        before = target.read_bytes()

        executor.execute_raw_sql("DELETE FROM raw WHERE id >= 10")
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(built)
        message = str(info.value)
        assert "count(id) = 10, prior(count(id)) = 1000" in message
        assert "for source = 'B': count(id) by source = 1" in message
        assert "count(id ? source = 'A') = 9" in message
        assert target.read_bytes() == before
        assert not (tmp_path / STAGING_DIR).exists()
        assert duckdb.sql(f"SELECT count(*) FROM '{target.as_posix()}'").fetchall() == [
            (1000,)
        ]

    def test_modest_drop_and_new_group_pass(self, tmp_path: Path, caplog) -> None:
        target = tmp_path / "built.parquet"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        executor.update_datasource(built)
        executor.execute_raw_sql("DELETE FROM raw WHERE id > 800 AND source = 'A'")
        executor.execute_raw_sql(
            "INSERT INTO raw SELECT i, 'C' FROM range(5000, 5100) t(i)"
        )
        with caplog.at_level("WARNING", logger="trilogy"):
            executor.update_datasource(built)
        assert "no previous value for source = 'C'" in caplog.text
        assert duckdb.sql(
            f"SELECT source, count(*) FROM '{target.as_posix()}' GROUP BY 1 ORDER BY 1"
        ).fetchall() == [("A", 720), ("B", 100), ("C", 100)]


@contextmanager
def _unstageable(target: str, staging_root: str | None = None) -> Iterator[str]:
    """What ``staged_write`` does for an object store it cannot stage in."""
    yield target


class TestUnstageableFileTarget:
    """A target the object store gives nothing to stage into used to be written
    in place and audited afterwards, so a failed check had already replaced
    the asset. The build now lands locally, is audited there, and is written
    through only when it passes."""

    @pytest.mark.parametrize("fmt", ["parquet", "csv"])
    def test_failed_audit_never_touches_the_target(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fmt: str
    ) -> None:
        monkeypatch.setattr("trilogy.executor.staged_write", _unstageable)
        target = tmp_path / f"built.{fmt}"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        executor.update_datasource(built)
        before = target.read_bytes()
        assert duckdb.sql(f"SELECT count(*) FROM '{target.as_posix()}'").fetchall() == [
            (1000,)
        ]

        executor.execute_raw_sql("DELETE FROM raw WHERE id >= 10")
        with pytest.raises(DatasourceAssertionError):
            executor.update_datasource(built)
        assert target.read_bytes() == before
        staging = Path(executor._local_staging_root())
        assert not list(staging.glob("built.*.tmp"))

    def test_passing_build_is_written_through_as_audited(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("trilogy.executor.staged_write", _unstageable)
        target = tmp_path / "built.csv"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        executor.update_datasource(built)
        executor.execute_raw_sql("DELETE FROM raw WHERE id > 800 AND source = 'A'")
        executor.update_datasource(built)
        assert duckdb.sql(
            f"SELECT source, count(*) FROM '{target.as_posix()}' GROUP BY 1 ORDER BY 1"
        ).fetchall() == [("A", 720), ("B", 100)]

    def test_without_an_audit_the_write_is_in_place_as_before(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: list[str] = []
        original = executor_module._local_stage_reader
        monkeypatch.setattr("trilogy.executor.staged_write", _unstageable)
        monkeypatch.setattr(
            "trilogy.executor._local_stage_reader",
            lambda t, p: seen.append(p) or original(t, p),
        )
        target = tmp_path / "built.parquet"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        executor.update_datasource(built, check_assertions=False)
        assert seen == []
        assert duckdb.sql(f"SELECT count(*) FROM '{target.as_posix()}'").fetchall() == [
            (1000,)
        ]


class TestTableTarget:
    def test_failed_build_rolls_back(self, tmp_path: Path) -> None:
        executor, built = _executor(tmp_path, "address built")
        executor.update_datasource(built)
        executor.execute_raw_sql("DELETE FROM raw WHERE source = 'B' OR id > 800")
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(built)
        assert "for source = 'B': group has no rows in the new build" in str(info.value)
        assert executor.execute_raw_sql("SELECT count(*) FROM built").fetchall() == [
            (1000,)
        ]

    def test_first_build_against_empty_table(self, tmp_path: Path, caplog) -> None:
        executor, built = _executor(tmp_path, "address built")
        with caplog.at_level("WARNING", logger="trilogy"):
            executor.update_datasource(built)
        assert "previous asset has no rows" in caplog.text
        assert executor.execute_raw_sql("SELECT count(*) FROM built").fetchall() == [
            (1000,)
        ]

    def test_persist_statement_is_checked(self, tmp_path: Path) -> None:
        executor, built = _executor(tmp_path, "address built")
        executor.update_datasource(built)
        executor.execute_raw_sql("DELETE FROM raw WHERE id >= 10")
        with pytest.raises(DatasourceAssertionError):
            executor.execute_text("persist into built from select id, source;")


class TestReadCost:
    """A check reads the asset, usually remote, once per side per output grain,
    and checks every group's condition in one constant query."""

    def test_the_same_grain_in_another_key_order_shares_a_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        executor = Dialects.DUCK_DB.default_executor(
            environment=Environment(working_path=tmp_path)
        )
        executor.execute_raw_sql(
            "CREATE TABLE raw AS SELECT i AS id, CASE WHEN i % 10 = 0 THEN 'B'"
            " ELSE 'A' END AS source, i % 2 AS parity FROM range(100) t(i)"
        )
        executor.parse_text("""
key id int;
property id.source string;
property id.parity int;
root datasource raw (id: id, source: source, parity: parity) grain (id) address raw;
datasource built (id: id, source: source, parity: parity)
grain (id)
address built
assert count(id) by source, parity >= 40
assert max(id) by parity, source >= 0;
""")
        statements: list[str] = []
        original = executor.execute_ephemeral
        monkeypatch.setattr(
            executor,
            "execute_ephemeral",
            lambda text, *a, **k: statements.append(text) or original(text, *a, **k),
        )
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(executor.environment.datasources["built"])
        assert len([s for s in statements if "__assert_ok" not in s]) == 1
        message = str(info.value)
        # each assertion names its groups in its own key order
        assert "for source = 'B', parity = 0: count(id) by source, parity = 10" in (
            message
        )
        assert "max(id)" not in message

    def test_assertions_sharing_a_grain_share_a_read(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = tmp_path / "built.parquet"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        executor.update_datasource(built)
        statements: list[str] = []
        original = executor.execute_ephemeral
        monkeypatch.setattr(
            executor,
            "execute_ephemeral",
            lambda text, *a, **k: statements.append(text) or original(text, *a, **k),
        )
        executor.update_datasource(built)
        reads = [s for s in statements if "__assert_ok" not in s]
        checks = [s for s in statements if "__assert_ok" in s]
        # prior: the ungrouped grain and `by source`; new: the same two grains,
        # the ungrouped one answering both of its assertions.
        assert len(reads) == 4
        assert any(
            "__a0__assert_new_0" in r and "__a2__assert_new_0" in r for r in reads
        )
        # one per assertion, though `by source` holds two groups
        assert len(checks) == 3

    def test_an_unanswerable_term_keeps_its_neighbours_history(
        self, tmp_path: Path, caplog
    ) -> None:
        executor = Dialects.DUCK_DB.default_executor(
            environment=Environment(working_path=tmp_path)
        )
        executor.execute_raw_sql(
            "CREATE TABLE raw AS SELECT i AS id, i % 2 = 0 AS flag FROM range(1000) t(i)"
        )
        # the previous build predates `flag`
        executor.execute_raw_sql("CREATE TABLE built AS SELECT id FROM raw")
        executor.parse_text("""
key id int;
property id.flag bool;
root datasource raw (id: id, flag: flag) grain (id) address raw;
datasource built (id: id, flag: flag)
grain (id)
address built
freshness by id
assert count(id) >= 0.75 * prior(count(id))
assert count(id ? flag) >= 0.5 * prior(count(id ? flag));
""")
        executor.execute_raw_sql("DELETE FROM raw WHERE id >= 10")
        with (
            caplog.at_level("WARNING", logger="trilogy"),
            pytest.raises(DatasourceAssertionError) as info,
        ):
            executor.update_datasource(executor.environment.datasources["built"])
        assert "previous asset cannot answer `count(id ? flag)" in caplog.text
        assert "count(id) = 10, prior(count(id)) = 1000" in str(info.value)
        assert "count(id ? flag" not in str(info.value)


class TestSkipAndValidate:
    def test_check_assertions_false_builds_past_a_violation(
        self, tmp_path: Path, caplog
    ) -> None:
        target = tmp_path / "built.parquet"
        executor, built = _executor(tmp_path, f"file `{target.as_posix()}`")
        executor.update_datasource(built)
        executor.execute_raw_sql("DELETE FROM raw WHERE id >= 10")
        with caplog.at_level("WARNING", logger="trilogy"):
            executor.update_datasource(built, check_assertions=False)
        assert "Skipping 3 assertion(s) on built" in caplog.text
        assert duckdb.sql(f"SELECT count(*) FROM '{target.as_posix()}'").fetchall() == [
            (10,)
        ]
        # the next build is checked again, against the new baseline
        with pytest.raises(DatasourceAssertionError):
            executor.execute_raw_sql("DELETE FROM raw WHERE id >= 2")
            executor.update_datasource(built)

    def test_validate_datasource_runs_prior_free_assertions(self) -> None:
        executor = Dialects.DUCK_DB.default_executor(environment=Environment())
        query = (
            "query '''select 1 as id, 'A' as source union all"
            " select 2, 'A' union all select 3, 'B' '''\n"
        )
        executor.parse_text(
            HEADER
            + "datasource plain (id: id, source: source) grain (id)\n"
            + query
            + "assert count(id ? source = 'A') >= 2\n"
            + "assert count(id) >= prior(count(id));\n"
            + "datasource low (id: id, source: source) grain (id)\n"
            + query
            + "assert count(id) >= 5;"
        )
        rows = executor.execute_text("validate datasources plain;")[0].fetchall()
        checks = {
            row["expected"]: row for row in rows if row["check_type"] == "assertion"
        }
        passed = checks["count(id ? source = 'A') >= 2"]
        assert passed["ran"] is True and passed["result"] is None
        not_run = checks["count(id) >= prior(count(id))"]
        assert not_run["ran"] is False and not_run["result"] is None
        with pytest.raises(ModelValidationError, match=r"count\(id\) = 3"):
            executor.execute_text("validate datasources low;")


PARTIAL_MODEL = """
key id int;
key city string;
property id.source string;
property id.raw_dbh float;
property id.dbh float;
property city.scale float;
root datasource cells (city: city, scale: scale) grain (city) address cells;
root datasource raw (id: id, city: city, source: source, raw_dbh: raw_dbh)
grain (id) address raw;
auto merged_dbh <- max(raw_dbh * scale) by id;
merge merged_dbh into dbh;
partial datasource built (id: id, city: city, source: source, dbh: dbh)
grain (id)
complete where city = 'X'
address built
assert count(id ? source = 'A') >= 2
assert count(id ? city = 'X') >= 3;
"""


class TestPartialTarget:
    def test_filtered_assertions_plan_on_the_pinned_asset(self) -> None:
        executor = Dialects.DUCK_DB.default_executor(environment=Environment())
        executor.execute_raw_sql(
            "CREATE TABLE cells AS SELECT 'X' AS city, 2.0 AS scale"
        )
        executor.execute_raw_sql(
            "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'X', 'A', 1.0),"
            " (2, 'X', 'A', 2.0), (3, 'X', 'B', 3.0)) t(id, city, source, raw_dbh)"
        )
        executor.parse_text(PARTIAL_MODEL)
        built = executor.environment.datasources["built"]
        executor.update_datasource(built)
        executor.execute_raw_sql("DELETE FROM raw WHERE id = 1")
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(built)
        assert "count(id ? source = 'A') = 1" in str(info.value)
        assert "count(id ? city = 'X') = 2" in str(info.value)

    def test_partial_target_without_scope_is_rejected(self) -> None:
        with pytest.raises(HydrationError, match="no `complete where`"):
            Environment().parse(
                "key id int; property id.city string;\n"
                "partial datasource built (id: id, city: city) grain (id)"
                " address built assert count(id) >= 1;"
            )

    def test_partial_key_target_checks_its_own_rows(self) -> None:
        executor = Dialects.DUCK_DB.default_executor(environment=Environment())
        executor.execute_raw_sql(
            "CREATE TABLE raw AS SELECT * FROM (VALUES ('a', 'x'), ('b', 'x'),"
            " ('c', 'y'), ('d', 'y')) t(species, genus)"
        )
        executor.parse_text("""
key species string;
property species.genus string;
root datasource raw (species: species, genus: genus) grain (species) address raw;
datasource enrichment (species: ~species, genus: ?genus)
grain (species)
address enrichment
assert count(species) >= 0.75 * prior(count(species));
""")
        enrichment = executor.environment.datasources["enrichment"]
        executor.update_datasource(enrichment)
        executor.execute_raw_sql("DELETE FROM raw WHERE species IN ('a', 'b')")
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(enrichment)
        assert "count(species) = 2, prior(count(species)) = 4" in str(info.value)
        assert executor.execute_raw_sql(
            "SELECT count(*) FROM enrichment"
        ).fetchall() == [(4,)]


DERIVED_GRAIN_MODEL = """
key id int;
property id.species string;
auto cls <- case when species = 'a' then 'x' else 'y' end;
auto n_by_cls <- count(id) by cls;
root datasource raw (id: id, species: species) grain (id) address raw;
datasource fits (fit_class: cls, n: n_by_cls)
grain (cls)
address fits
"""


def _derived_grain(asserts: str) -> tuple[Executor, object]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.execute_raw_sql(
        "CREATE TABLE raw AS SELECT i AS id, CASE WHEN i % 3 = 0 THEN 'a'"
        " WHEN i % 3 = 1 THEN 'b' ELSE 'c' END AS species FROM range(30) t(i)"
    )
    executor.parse_text(DERIVED_GRAIN_MODEL + asserts + ";")
    return executor, executor.environment.datasources["fits"]


class TestDerivedGrainTarget:
    @pytest.mark.parametrize(
        "query, expected",
        [
            ("select count_distinct(cls) as v;", 2),
            ("select min(cls) as v;", "x"),
            ("select max(cls) as v;", "y"),
            ("select sum(n_by_cls) as v;", 30),
            ("select count(n_by_cls) as v;", 2),
            ("select count(id) as v;", 30),
        ],
    )
    def test_pinned_asset_answers_its_own_columns(self, query, expected) -> None:
        executor, fits = _derived_grain("")
        executor.update_datasource(fits)
        with pinned_datasource(executor.environment, fits, fits.address):
            assert executor.execute_ephemeral(query).fetchall() == [(expected,)]

    def test_assertions_on_derived_grain_keys_check_the_asset(self) -> None:
        executor, fits = _derived_grain(
            "assert count_distinct(cls) >= prior(count_distinct(cls))\n"
            "assert sum(n_by_cls) >= 0.75 * prior(sum(n_by_cls))"
        )
        executor.update_datasource(fits)
        executor.execute_raw_sql("DELETE FROM raw WHERE species = 'a'")
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(fits)
        message = str(info.value)
        assert "= 1, prior(" in message and "= 2" in message
        assert "= 20, prior(" in message and "= 30" in message
        assert executor.execute_raw_sql(
            "SELECT fit_class, n FROM fits ORDER BY 1"
        ).fetchall() == [("x", 10), ("y", 20)]

    def test_unanswerable_assertion_fails_the_first_build(self) -> None:
        executor, fits = _derived_grain("assert count(cls) >= 0.75 * prior(count(cls))")
        with pytest.raises(UnanswerableAssertionError, match=r"count\(cls\)"):
            executor.update_datasource(fits)

    def test_validate_reports_an_unanswerable_assertion(self) -> None:
        executor, fits = _derived_grain("assert count(cls) >= 0.75 * prior(count(cls))")
        executor.update_datasource(fits, check_assertions=False)
        with pytest.raises(ModelValidationError, match="cannot be answered"):
            executor.execute_text("validate datasources fits;")


def test_asset_keyed_by_a_stored_property_answers_its_distinct_values() -> None:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.execute_raw_sql(
        "CREATE TABLE raw AS SELECT i AS id, CASE WHEN i % 2 = 0 THEN 'oak'"
        " ELSE 'elm' END AS genus FROM range(10) t(i)"
    )
    executor.parse_text("""
key id int;
property id.genus string;
auto n_by_genus <- count(id) by genus;
root datasource raw (id: id, genus: genus) grain (id) address raw;
datasource genus_fits (genus: genus, n: n_by_genus)
grain (genus)
address genus_fits
assert count_distinct(genus) >= prior(count_distinct(genus));
""")
    fits = executor.environment.datasources["genus_fits"]
    executor.update_datasource(fits)
    executor.execute_raw_sql("DELETE FROM raw WHERE genus = 'oak'")
    with pytest.raises(DatasourceAssertionError, match=r"= 1, prior\(.*\) = 2"):
        executor.update_datasource(fits)


JOINED_SCOPE_MODEL = """
key city string;
key tree_id string;
property tree_id.x float;
property city.x_max float;
root datasource trees (tree_id: tree_id, city: city, x: x) grain (tree_id)
address trees;
root datasource bounds (city: city, x_max: x_max) grain (city) address bounds;
auto in_bounds <- x < x_max;
partial datasource published (tree_id, city, x)
grain (tree_id)
complete where city = 'A' and in_bounds = true
address published
"""


def _joined_scope(asserts: str) -> tuple[Executor, object]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.execute_raw_sql(
        "CREATE TABLE trees AS SELECT * FROM (VALUES ('a1', 'A', 1.0),"
        " ('a2', 'A', 9.0), ('a3', 'A', 2.0), ('b1', 'B', 1.0)) t(tree_id, city, x)"
    )
    executor.execute_raw_sql(
        "CREATE TABLE bounds AS SELECT * FROM (VALUES ('A', 5.0), ('B', 5.0))"
        " t(city, x_max)"
    )
    executor.parse_text(JOINED_SCOPE_MODEL + asserts + ";")
    return executor, executor.environment.datasources["published"]


class TestCompleteWhereThroughJoin:
    def test_assertions_read_the_build_without_the_joined_scope(self) -> None:
        executor, published = _joined_scope(
            "assert count(tree_id) >= prior(count(tree_id))\n"
            "assert count(tree_id) = 2"
        )
        executor.update_datasource(published)
        assert executor.execute_raw_sql(
            "SELECT tree_id FROM published ORDER BY 1"
        ).fetchall() == [("a1",), ("a3",)]

        executor.execute_raw_sql("DELETE FROM trees WHERE tree_id = 'a3'")
        with pytest.raises(DatasourceAssertionError) as info:
            executor.update_datasource(published)
        assert "count(tree_id) = 1, prior(count(tree_id)) = 2" in str(info.value)

    def test_validate_runs_assertions_on_the_published_asset(self) -> None:
        executor, published = _joined_scope("assert count(tree_id) = 2")
        executor.update_datasource(published)
        executor.execute_text("validate datasources published;")
        executor.execute_raw_sql("DELETE FROM published WHERE tree_id = 'a3'")
        with pytest.raises(ModelValidationError, match=r"count\(tree_id\) = 1"):
            executor.execute_text("validate datasources published;")


@pytest.mark.parametrize(
    "scope, kept",
    [
        ("city = 'A' and in_bounds = true", "city = 'A'"),
        ("(city = 'A' and x > 0) and in_bounds = true", "city = 'A' and x > 0"),
        ("city = 'A' and x > 0", "city = 'A' and x > 0"),
        ("city = 'A' or in_bounds = true", None),
        ("in_bounds = true", None),
    ],
)
def test_self_scope_keeps_the_conjuncts_the_columns_answer(
    scope: str, kept: str | None
) -> None:
    env = Environment()
    env.parse(
        JOINED_SCOPE_MODEL.replace("city = 'A' and in_bounds = true", scope) + ";"
    )
    found = env.datasources["published"].self_scope(env.concepts.get)
    assert (Renderer().to_string(found) if found else None) == kept


def test_a_conjunction_with_prior_is_checked_as_one_condition() -> None:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.execute_raw_sql(
        "CREATE TABLE raw AS SELECT i AS id, 'A' AS source FROM range(10) t(i)"
    )
    executor.parse_text(
        HEADER
        + "root datasource raw (id: id, source: source) grain (id) address raw;\n"
        + "datasource built (id: id, source: source) grain (id) address built\n"
        + "assert count(id) >= prior(count(id)) and count(id) < 15;"
    )
    built = executor.environment.datasources["built"]
    executor.update_datasource(built)
    executor.update_datasource(built)

    executor.execute_raw_sql("INSERT INTO raw SELECT i, 'A' FROM range(10, 20) t(i)")
    with pytest.raises(DatasourceAssertionError) as info:
        executor.update_datasource(built)
    assert "count(id) = 20, prior(count(id)) = 10" in str(info.value)
