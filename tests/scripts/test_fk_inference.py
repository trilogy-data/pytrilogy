import tempfile
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

from click.testing import CliRunner

from tests.scripts._fault_dialect import FailingExecutor
from trilogy.core.models.datasource.datasource import Datasource
from trilogy.core.models.environment.environment import Environment
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.enums import Dialects
from trilogy.scripts.ingest import create_datasource_from_table
from trilogy.scripts.ingest_helpers.fk_inference import (
    FKBinding,
    FKCandidate,
    InferredFK,
    TableFKInfo,
    _grain_key_columns,
    _rollback,
    _stem_related,
    _target_key_options,
    build_table_fk_info,
    enrich_explicit_fks_partial,
    generate_candidates,
    generate_composite_candidates,
    infer_foreign_keys,
    measure_overlap,
    merge_fk_maps,
)
from trilogy.scripts.ingest_helpers.formatting import canonicalize_names
from trilogy.scripts.ingest_helpers.introspection import IntrospectionLevel
from trilogy.scripts.trilogy import cli

_DIALECT = BaseDialect()


def _info(name, columns, key_columns, relation=None, alternate_keys=None):
    return TableFKInfo(
        name=name,
        sql_relation=relation or f'"{name}"',
        raw_columns=columns,
        raw_to_canonical=canonicalize_names(columns),
        key_raw_columns=key_columns,
        alternate_key_raw_columns=alternate_keys or [],
    )


def _targets(candidates, from_table, from_column):
    return {(c.to_table, c.to_column) for c in candidates[(from_table, from_column)]}


class TestCandidateGeneration:
    """Stage 1 — fuzzy name matching on canonical (prefix-stripped) names."""

    def test_tpcds_store_returns(self):
        store_returns = _info(
            "store_returns",
            [
                "sr_returned_date_sk",
                "sr_return_time_sk",
                "sr_item_sk",
                "sr_customer_sk",
                "sr_store_sk",
                "sr_ticket_number",
            ],
            ["sr_return_time_sk", "sr_ticket_number"],
        )
        date_dim = _info("date_dim", ["d_date_sk", "d_year"], ["d_date_sk"])
        time_dim = _info("time_dim", ["t_time_sk", "t_hour"], ["t_time_sk"])
        store = _info("store", ["s_store_sk", "s_market_id"], ["s_store_sk"])
        customer = _info(
            "customer", ["c_customer_sk", "c_first_name"], ["c_customer_sk"]
        )
        item = _info("item", ["i_item_sk", "i_brand"], ["i_item_sk"])
        candidates = generate_candidates(
            [store_returns, date_dim, time_dim, store, customer, item]
        )

        # Exact canonical matches.
        assert ("store", "s_store_sk") in _targets(
            candidates, "store_returns", "sr_store_sk"
        )
        assert ("customer", "c_customer_sk") in _targets(
            candidates, "store_returns", "sr_customer_sk"
        )
        assert ("item", "i_item_sk") in _targets(
            candidates, "store_returns", "sr_item_sk"
        )
        # Suffix match: returned_date_sk -> date_sk.
        assert ("date_dim", "d_date_sk") in _targets(
            candidates, "store_returns", "sr_returned_date_sk"
        )
        # Composite-key member that is also an FK: return_time_sk -> time_sk.
        assert ("time_dim", "t_time_sk") in _targets(
            candidates, "store_returns", "sr_return_time_sk"
        )

    def test_match_kinds(self):
        store_returns = _info(
            "store_returns",
            ["sr_store_sk", "sr_returned_date_sk", "sr_ticket_number"],
            ["sr_ticket_number"],
        )
        store = _info("store", ["s_store_sk", "s_market_id"], ["s_store_sk"])
        date_dim = _info("date_dim", ["d_date_sk", "d_year"], ["d_date_sk"])
        candidates = generate_candidates([store_returns, store, date_dim])

        store_edge = candidates[("store_returns", "sr_store_sk")][0]
        assert store_edge.match_kind == "exact"
        date_edge = candidates[("store_returns", "sr_returned_date_sk")][0]
        assert date_edge.match_kind == "suffix"

    def test_tpch_exact_after_prefix_strip(self):
        orders = _info(
            "orders",
            ["o_orderkey", "o_custkey", "o_orderdate"],
            ["o_orderkey"],
        )
        customer = _info(
            "customer", ["c_custkey", "c_name", "c_nationkey"], ["c_custkey"]
        )
        nation = _info(
            "nation", ["n_nationkey", "n_name", "n_regionkey"], ["n_nationkey"]
        )
        region = _info("region", ["r_regionkey", "r_name"], ["r_regionkey"])
        candidates = generate_candidates([orders, customer, nation, region])

        assert ("customer", "c_custkey") in _targets(candidates, "orders", "o_custkey")
        assert ("nation", "n_nationkey") in _targets(
            candidates, "customer", "c_nationkey"
        )
        assert ("region", "r_regionkey") in _targets(
            candidates, "nation", "n_regionkey"
        )

    def test_own_key_is_not_a_candidate(self):
        orders = _info("orders", ["order_id", "total"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        candidates = generate_candidates([orders, customers])
        # order_id is the table's own identity, not an FK.
        assert ("orders", "order_id") not in candidates

    def test_generic_id_suffix_does_not_overmatch(self):
        # order_id must NOT suffix-match a table merely keyed `id`.
        orders = _info("orders", ["order_id", "shipped"], [])
        customers = _info("customers", ["id", "name"], ["id"])
        candidates = generate_candidates([orders, customers])
        assert ("orders", "order_id") not in candidates

    def test_stem_to_table_name_match(self):
        # customer_id -> customers.id via stem<->table-name (plural) match.
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        candidates = generate_candidates([orders, customers])
        assert ("customers", "id") in _targets(candidates, "orders", "customer_id")

    def test_abbreviation_substring_match(self):
        # addr_sk -> customer_address.address_sk via stem substring (addr <- address).
        store_returns = _info(
            "store_returns", ["sr_addr_sk", "sr_ticket_number"], ["sr_ticket_number"]
        )
        customer_address = _info(
            "customer_address",
            ["ca_address_sk", "ca_state"],
            ["ca_address_sk"],
        )
        candidates = generate_candidates([store_returns, customer_address])
        assert ("customer_address", "ca_address_sk") in _targets(
            candidates, "store_returns", "sr_addr_sk"
        )

    def test_compound_stem_abbreviation_match(self):
        # `c_current_addr_sk` -> `customer_address.ca_address_sk`. The from-stem
        # is the compound ``current_addr``; the ``addr`` token must still be
        # recognized as abbreviating ``address``. Also covers role-playing FKs
        # like ``bill_addr_sk`` / ``ship_addr_sk`` on web_sales / catalog_sales.
        customer = _info(
            "customer",
            ["c_customer_sk", "c_current_addr_sk"],
            ["c_customer_sk"],
        )
        customer_address = _info(
            "customer_address",
            ["ca_address_sk", "ca_state"],
            ["ca_address_sk"],
        )
        candidates = generate_candidates([customer, customer_address])
        assert ("customer_address", "ca_address_sk") in _targets(
            candidates, "customer", "c_current_addr_sk"
        )


class TestAlternateKeyTargets:
    """Alternate (non-grain) unique columns as FK targets."""

    def test_exact_match_on_alternate_key(self):
        # Lahman People: row-number `id` elected as grain, `playerID` unique.
        people = _info(
            "people",
            ["id", "playerID", "birthYear"],
            ["id"],
            alternate_keys=["playerID"],
        )
        batting = _info(
            "batting",
            ["playerID", "yearID", "stint", "HR"],
            ["playerID", "yearID", "stint"],
        )
        candidates = generate_candidates([batting, people])
        edges = candidates[("batting", "playerID")]
        assert [(e.to_table, e.to_column, e.alternate) for e in edges] == [
            ("people", "playerID", True)
        ]
        assert edges[0].match_kind == "exact"

    def test_table_stem_match_not_applied_to_alternates(self):
        # customer_id must not latch onto an arbitrary unique column of
        # `customers` via the stem->table-name rule; that rule only makes
        # sense for the table's single identity.
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info(
            "customers",
            ["id", "email", "name"],
            ["id"],
            alternate_keys=["email"],
        )
        candidates = generate_candidates([orders, customers])
        assert ("customers", "email") not in _targets(
            candidates, "orders", "customer_id"
        )
        # The grain target still matches via the table-name rule.
        assert ("customers", "id") in _targets(candidates, "orders", "customer_id")

    def test_grain_target_preferred_over_alternate_on_tie(self):
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info(
            "customers",
            ["customer_id", "customer_code"],
            ["customer_id"],
            alternate_keys=["customer_code"],
        )
        edges = generate_candidates([orders, customers])[("orders", "customer_id")]
        assert (edges[0].to_column, edges[0].alternate) == ("customer_id", False)

    def test_fast_level_skips_alternate_targets(self):
        people = _info(
            "people",
            ["id", "playerID"],
            ["id"],
            alternate_keys=["playerID"],
        )
        batting = _info("batting", ["playerID", "yearID"], ["playerID", "yearID"])
        accepted = infer_foreign_keys(
            [batting, people], executor=None, level=IntrospectionLevel.FAST
        )
        assert accepted == []

    def _lahman_db(self):
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql(
            "CREATE TABLE people(id INTEGER, playerID VARCHAR, birthYear INTEGER)"
        )
        # Ten people: an alternate key is only trusted once uniqueness holds
        # over MIN_ALTERNATE_KEY_DISTINCT rows.
        exec.execute_raw_sql(
            "INSERT INTO people SELECT i, 'p' || i, 1979 + i FROM range(1, 11) t(i)"
        )
        exec.execute_raw_sql(
            "CREATE TABLE batting(playerID VARCHAR, yearID INTEGER, HR INTEGER)"
        )
        exec.execute_raw_sql(
            "INSERT INTO batting VALUES ('p1',2001,10),('p2',2001,20),('p1',2002,5)"
        )
        return exec

    def test_full_level_accepts_verified_alternate_edge(self):
        exec = self._lahman_db()
        people = _info(
            "people",
            ["id", "playerID", "birthYear"],
            ["id"],
            relation="people",
            alternate_keys=["playerID"],
        )
        batting = _info(
            "batting",
            ["playerID", "yearID", "HR"],
            ["playerID", "yearID"],
            relation="batting",
        )
        inferred = infer_foreign_keys([batting, people], exec, IntrospectionLevel.FULL)
        assert len(inferred) == 1
        edge = inferred[0]
        assert edge.target_ref == "people.playerID"
        assert edge.overlap == 1.0
        # p3 never batted -> reverse coverage short -> partial.
        assert edge.partial is True

    def test_full_level_rejects_alternate_on_tiny_table(self):
        # ACME: Claim has 2 rows, so its insurable_object_identifier (a shared
        # FK to an absent entity) is trivially unique; that is no identity.
        exec = self._lahman_db()
        exec.execute_raw_sql("DELETE FROM people WHERE id > 2")
        people = _info(
            "people",
            ["id", "playerID", "birthYear"],
            ["id"],
            relation="people",
            alternate_keys=["playerID"],
        )
        batting = _info(
            "batting",
            ["playerID", "yearID", "HR"],
            ["playerID", "yearID"],
            relation="batting",
        )
        inferred = infer_foreign_keys([batting, people], exec, IntrospectionLevel.FULL)
        assert inferred == []
        assert people.unique_verdicts["playerID"] is False

    def test_full_level_rejects_non_unique_alternate(self):
        exec = self._lahman_db()
        # Duplicate playerID in people: sample said unique, full table disagrees.
        exec.execute_raw_sql("INSERT INTO people VALUES (11,'p1',1979)")
        people = _info(
            "people",
            ["id", "playerID", "birthYear"],
            ["id"],
            relation="people",
            alternate_keys=["playerID"],
        )
        batting = _info(
            "batting",
            ["playerID", "yearID", "HR"],
            ["playerID", "yearID"],
            relation="batting",
        )
        inferred = infer_foreign_keys([batting, people], exec, IntrospectionLevel.FULL)
        assert inferred == []
        # Verdict is cached for any later column hitting the same target.
        assert people.unique_verdicts["playerID"] is False


class TestCompositeCandidates:
    """Stage 1 for composite-keyed targets."""

    def _lahman(self):
        batting = _info(
            "batting",
            ["playerID", "yearID", "stint", "teamID", "lgID", "HR"],
            ["playerID", "yearID", "stint"],
        )
        teams = _info(
            "teams",
            ["teamID", "yearID", "lgID", "name"],
            ["teamID", "yearID"],
        )
        return batting, teams

    def test_every_component_exact_match(self):
        batting, teams = self._lahman()
        out = generate_composite_candidates([batting, teams])
        assert len(out) == 1
        cand = out[0]
        assert (cand.from_table, cand.to_table) == ("batting", "teams")
        assert sorted(cand.pairs) == [("teamID", "teamID"), ("yearID", "yearID")]
        assert cand.match_kinds == ["exact", "exact"]

    def test_missing_component_disqualifies(self):
        _, teams = self._lahman()
        no_year = _info(
            "batting2", ["playerID", "teamID", "HR"], ["playerID", "teamID"]
        )
        out = generate_composite_candidates([no_year, teams])
        assert out == []

    def test_ambiguous_component_disqualifies(self):
        # Role-playing composite: two columns match teamID — don't guess.
        games = _info(
            "games",
            ["game_id", "home_teamID", "away_teamID", "yearID"],
            ["game_id"],
        )
        _, teams = self._lahman()
        out = generate_composite_candidates([games, teams])
        assert out == []

    def test_own_grain_is_identity_not_fk(self):
        # Two fact tables at the same grain are peers, not dimensions.
        batting = _info("batting", ["playerID", "yearID", "HR"], ["playerID", "yearID"])
        pitching = _info(
            "pitching", ["playerID", "yearID", "ERA"], ["playerID", "yearID"]
        )
        assert generate_composite_candidates([batting, pitching]) == []

    def test_proper_subset_of_own_grain_allowed(self):
        # batting (player, year, stint) -> appearances (player, year): N:1.
        batting = _info(
            "batting",
            ["playerID", "yearID", "stint", "HR"],
            ["playerID", "yearID", "stint"],
        )
        appearances = _info(
            "appearances", ["playerID", "yearID", "G"], ["playerID", "yearID"]
        )
        out = generate_composite_candidates([batting, appearances])
        assert len(out) == 1
        assert out[0].to_table == "appearances"

    def test_suffix_component_match(self):
        sales = _info(
            "sales",
            ["sale_id", "store_teamID", "store_yearID"],
            ["sale_id"],
        )
        _, teams = self._lahman()
        out = generate_composite_candidates([sales, teams])
        assert len(out) == 1
        assert out[0].match_kinds == ["suffix", "suffix"]


class TestCompositeInference:
    """End-to-end composite acceptance over synthetic DuckDB tables."""

    def _db(self):
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql(
            "CREATE TABLE teams(teamID VARCHAR, yearID INTEGER, name VARCHAR)"
        )
        exec.execute_raw_sql(
            "INSERT INTO teams VALUES ('NYA',2001,'y01'),('NYA',2002,'y02'),"
            "('BOS',2001,'b01')"
        )
        exec.execute_raw_sql(
            "CREATE TABLE batting(playerID VARCHAR, yearID INTEGER, "
            "teamID VARCHAR, HR INTEGER)"
        )
        exec.execute_raw_sql(
            "INSERT INTO batting VALUES ('p1',2001,'NYA',10),"
            "('p2',2001,'BOS',20),('p3',2002,'NYA',5)"
        )
        return exec

    def _infos(self):
        batting = _info(
            "batting",
            ["playerID", "yearID", "teamID", "HR"],
            ["playerID", "yearID"],
            relation="batting",
        )
        teams = _info(
            "teams",
            ["teamID", "yearID", "name"],
            ["teamID", "yearID"],
            relation="teams",
        )
        return batting, teams

    def test_full_accepts_contained_tuples(self):
        exec = self._db()
        batting, teams = self._infos()
        inferred = infer_foreign_keys([batting, teams], exec, IntrospectionLevel.FULL)
        assert {(fk.from_column, fk.target_ref) for fk in inferred} == {
            ("teamID", "teams.teamID"),
            ("yearID", "teams.yearID"),
        }
        assert all(fk.match_kind == "composite" for fk in inferred)
        # Every team-season appears in batting -> both components complete.
        assert all(fk.partial is False for fk in inferred)

    def test_full_rejects_uncontained_tuples(self):
        exec = self._db()
        # A team-season batting claims but teams doesn't have.
        exec.execute_raw_sql("INSERT INTO batting VALUES ('p4',2009,'ATL',7)")
        exec.execute_raw_sql("INSERT INTO batting VALUES ('p5',2010,'ATL',8)")
        batting, teams = self._infos()
        inferred = infer_foreign_keys([batting, teams], exec, IntrospectionLevel.FULL)
        assert inferred == []

    def test_fast_accepts_by_name(self):
        batting, teams = self._infos()
        inferred = infer_foreign_keys([batting, teams], None, IntrospectionLevel.FAST)
        assert {(fk.from_column, fk.to_column) for fk in inferred} == {
            ("teamID", "teamID"),
            ("yearID", "yearID"),
        }
        assert all(fk.overlap is None for fk in inferred)

    def test_single_edge_takes_precedence_over_composite(self):
        exec = self._db()
        exec.execute_raw_sql("CREATE TABLE years(yearID INTEGER, era VARCHAR)")
        exec.execute_raw_sql("INSERT INTO years VALUES (2001,'a'),(2002,'b')")
        batting, teams = self._infos()
        years = _info("years", ["yearID", "era"], ["yearID"], relation="years")
        inferred = infer_foreign_keys(
            [batting, teams, years], exec, IntrospectionLevel.FULL
        )
        # yearID binds to the single-keyed years table; the composite onto
        # teams is skipped because its component is claimed.
        by_column = {fk.from_column: fk for fk in inferred}
        assert by_column["yearID"].to_table == "years"
        assert "teamID" not in by_column


class TestValueOverlap:
    """Stage 2 — value-overlap verification on synthetic DuckDB tables."""

    def _executor(self):
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql("CREATE TABLE dim(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO dim VALUES (1),(2),(3),(4)")
        return exec

    def test_complete_containment(self):
        exec = self._executor()
        exec.execute_raw_sql("CREATE TABLE fact(dim_id INTEGER)")
        exec.execute_raw_sql("INSERT INTO fact VALUES (1),(2),(1),(3)")
        src = _info("fact", ["dim_id"], [])
        target = _info("dim", ["id"], ["id"])
        candidate = FKCandidate("fact", "dim_id", "dim", "id", "exact")
        assert measure_overlap(exec, src, candidate, target) == 1.0

    def test_no_overlap(self):
        exec = self._executor()
        exec.execute_raw_sql("CREATE TABLE fact(dim_id INTEGER)")
        exec.execute_raw_sql("INSERT INTO fact VALUES (90),(91),(92)")
        src = _info("fact", ["dim_id"], [])
        target = _info("dim", ["id"], ["id"])
        candidate = FKCandidate("fact", "dim_id", "dim", "id", "exact")
        assert measure_overlap(exec, src, candidate, target) == 0.0

    def test_subset_overlap(self):
        exec = self._executor()
        exec.execute_raw_sql("CREATE TABLE fact(dim_id INTEGER)")
        # 3 of 4 distinct values present in dim.
        exec.execute_raw_sql("INSERT INTO fact VALUES (1),(2),(3),(99)")
        src = _info("fact", ["dim_id"], [])
        target = _info("dim", ["id"], ["id"])
        candidate = FKCandidate("fact", "dim_id", "dim", "id", "exact")
        assert measure_overlap(exec, src, candidate, target) == 0.75

    def test_all_null_column_unverifiable(self):
        exec = self._executor()
        exec.execute_raw_sql("CREATE TABLE fact(dim_id INTEGER)")
        exec.execute_raw_sql("INSERT INTO fact VALUES (NULL),(NULL)")
        src = _info("fact", ["dim_id"], [])
        target = _info("dim", ["id"], ["id"])
        candidate = FKCandidate("fact", "dim_id", "dim", "id", "exact")
        assert measure_overlap(exec, src, candidate, target) is None

    def test_decimal_result_is_normalized_to_float(self):
        exec = Mock()
        exec.generator.safe_quote.side_effect = lambda value: f"`{value}`"
        exec.execute_raw_sql.return_value.fetchall.return_value = [
            (Decimal(4), Decimal(1))
        ]
        src = _info("fact", ["dim_id"], [])
        target = _info("dim", ["id"], ["id"])
        candidate = FKCandidate("fact", "dim_id", "dim", "id", "exact")

        overlap = measure_overlap(exec, src, candidate, target)

        assert overlap == 0.75
        assert isinstance(overlap, float)


class TestInferForeignKeys:
    """End-to-end of the inference engine (Stage 1 + Stage 2)."""

    def _two_table_db(self):
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql("CREATE TABLE customers(id INTEGER, name VARCHAR)")
        exec.execute_raw_sql("INSERT INTO customers VALUES (1,'a'),(2,'b'),(3,'c')")
        exec.execute_raw_sql(
            "CREATE TABLE orders(order_id INTEGER, customer_id INTEGER)"
        )
        exec.execute_raw_sql("INSERT INTO orders VALUES (10,1),(11,2),(12,1)")
        return exec

    def test_full_level_accepts_verified_edge(self):
        exec = self._two_table_db()
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], exec, IntrospectionLevel.FULL
        )
        assert len(inferred) == 1
        edge = inferred[0]
        assert edge.from_table == "orders"
        assert edge.from_column == "customer_id"
        assert edge.target_ref == "customers.id"
        assert edge.overlap == 1.0

    def test_full_level_rejects_unverified_edge(self):
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql("CREATE TABLE customers(id INTEGER, name VARCHAR)")
        exec.execute_raw_sql("INSERT INTO customers VALUES (1,'a'),(2,'b')")
        exec.execute_raw_sql(
            "CREATE TABLE orders(order_id INTEGER, customer_id INTEGER)"
        )
        # customer_id values are not contained in customers.id at all.
        exec.execute_raw_sql("INSERT INTO orders VALUES (10,77),(11,88)")
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], exec, IntrospectionLevel.FULL
        )
        assert inferred == []

    def test_fast_level_skips_sniffing(self):
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], None, IntrospectionLevel.FAST
        )
        assert len(inferred) == 1
        assert inferred[0].overlap is None

    def test_off_level_returns_nothing(self):
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        assert (
            infer_foreign_keys([orders, customers], None, IntrospectionLevel.OFF) == []
        )


class TestRolePlayingDimensions:
    """Multiple FKs from one table to the same dim get role-aliased instead of
    dropped, so each retains its own import + reference."""

    def test_conflicting_fks_role_aliased_not_dropped(self):
        customer = _info(
            "customer",
            ["c_customer_sk", "c_first_shipto_date_sk", "c_first_sales_date_sk"],
            ["c_customer_sk"],
        )
        date_dim = _info("date_dim", ["d_date_sk", "d_year"], ["d_date_sk"])
        inferred = infer_foreign_keys(
            [customer, date_dim], None, IntrospectionLevel.FAST
        )
        assert len(inferred) == 2
        aliases = sorted(fk.role_alias for fk in inferred)
        assert aliases == ["first_sales_date", "first_shipto_date"]

    def test_role_aliased_target_ref_encodes_alias(self):
        customer = _info(
            "customer",
            ["c_customer_sk", "c_first_shipto_date_sk", "c_first_sales_date_sk"],
            ["c_customer_sk"],
        )
        date_dim = _info("date_dim", ["d_date_sk", "d_year"], ["d_date_sk"])
        inferred = infer_foreign_keys(
            [customer, date_dim], None, IntrospectionLevel.FAST
        )
        refs = sorted(fk.target_ref for fk in inferred)
        assert refs == [
            "date_dim.d_date_sk@first_sales_date",
            "date_dim.d_date_sk@first_shipto_date",
        ]

    def test_singleton_fk_keeps_bare_alias(self):
        # No conflict — backward compatible: no role alias, no `@` in target_ref.
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], None, IntrospectionLevel.FAST
        )
        assert len(inferred) == 1
        assert inferred[0].role_alias is None
        assert inferred[0].target_ref == "customers.id"


class TestCompositeRoleAliasing:
    """`_resolve_target_conflicts` groups by (from, to_table, to_column), so a
    composite group's components each land in their own group. Pinned because a
    change to that key would silently role-alias every composite component and
    split the one import back into N."""

    def test_composite_components_are_not_role_aliased(self):
        batting, teams = _info(
            "batting",
            ["playerID", "yearID", "teamID", "HR"],
            ["playerID", "yearID"],
        ), _info("teams", ["teamID", "yearID", "name"], ["teamID", "yearID"])
        inferred = infer_foreign_keys([batting, teams], None, IntrospectionLevel.FAST)
        assert len(inferred) == 2
        assert all(fk.role_alias is None for fk in inferred)
        assert {fk.target_ref for fk in inferred} == {
            "teams.teamID",
            "teams.yearID",
        }


class TestDigitLeadingNames:
    """Digit-leading raw columns are padded (`2B` -> `x_2_b`) to stay legal
    identifiers. Matching runs on canonical names, so the padding has to be
    applied on both sides or a digit-leading key stops being reachable."""

    def test_digit_leading_key_is_still_an_fk_target(self):
        events = _info("events", ["event_id", "2_team_id"], ["event_id"])
        teams = _info("teams", ["2_team_id", "name"], ["2_team_id"])
        inferred = infer_foreign_keys([events, teams], None, IntrospectionLevel.FAST)
        assert len(inferred) == 1
        # The edge carries RAW column names; only matching went through the
        # padded canonical form.
        assert inferred[0].target_ref == "teams.2_team_id"
        assert inferred[0].from_column == "2_team_id"

    def test_digit_leading_composite_component_matches(self):
        batting = _info(
            "batting", ["player_id", "2_year", "team_id"], ["player_id", "2_year"]
        )
        teams = _info("teams", ["team_id", "2_year", "name"], ["team_id", "2_year"])
        out = generate_composite_candidates([batting, teams])
        assert len(out) == 1
        assert sorted(out[0].pairs) == [("2_year", "2_year"), ("team_id", "team_id")]


class TestTargetKeyOptions:
    """`_target_key_options` — what a table offers as an FK target."""

    def test_grain_first_then_alternates(self):
        people = _info(
            "people",
            ["id", "playerID", "ssn"],
            ["id"],
            alternate_keys=["playerID", "ssn"],
        )
        assert _target_key_options(people) == [
            ("id", False),
            ("playerID", True),
            ("ssn", True),
        ]

    def test_composite_grain_offers_no_grain_option(self):
        teams = _info("teams", ["teamID", "yearID", "name"], ["teamID", "yearID"])
        assert _target_key_options(teams) == []

    def test_alternate_duplicating_the_grain_is_not_offered_twice(self):
        people = _info("people", ["id", "name"], ["id"], alternate_keys=["id"])
        assert _target_key_options(people) == [("id", False)]


class TestBuildTableFKInfoAlternates:
    """`build_table_fk_info` over a real ingested datasource — the alternate
    list it is handed is filtered against the datasource's own columns."""

    def _ingested(self):
        exec = Dialects.DUCK_DB.default_executor()
        # `weight` is distinct across the sample but is a measure — the grain
        # penalties that keep it out of the grain must also keep it out of the
        # alternate-key offer. `name` repeats, so it is not a candidate at all.
        exec.execute_raw_sql(
            "CREATE TABLE people(id INTEGER, player_id VARCHAR, name VARCHAR, "
            "weight DOUBLE)"
        )
        exec.execute_raw_sql(
            "INSERT INTO people VALUES (1,'p1','a',1.5),(2,'p2','b',2.5),"
            "(3,'p3','a',3.5)"
        )
        datasource, _concepts, _imports, alternate_keys = create_datasource_from_table(
            exec, "people", None, root=True
        )
        return exec, datasource, alternate_keys

    def test_ingest_offers_the_unelected_unique_column(self):
        _exec, datasource, alternate_keys = self._ingested()
        assert sorted(datasource.grain.components) == ["local.id"]
        assert alternate_keys == ["player_id"]

    def test_unknown_and_grain_columns_dropped(self):
        exec, datasource, _alt = self._ingested()
        info = build_table_fk_info(
            "people",
            datasource,
            exec.generator,
            alternate_keys=["player_id", "id", "not_a_column"],
        )
        assert info.alternate_key_raw_columns == ["player_id"]

    def test_grain_seeds_a_true_uniqueness_verdict(self):
        exec, datasource, _alt = self._ingested()
        info = build_table_fk_info("people", datasource, exec.generator)
        assert info.unique_verdicts == {"id": True}


class TestGrainKeyColumns:
    """Grain components are concept addresses, and the datasource states which
    column backs which address — so resolution is a lookup through its own
    bindings. Ingest and the parser must agree on the spelling."""

    def _parsed(self, grain: str) -> "Datasource":
        env = Environment()
        env.parse(
            "key id int;\nkey region string;\nproperty id.name string;\n"
            "datasource people (id:id, region:region, name:name)\n"
            f"grain ({grain})\naddress people;"
        )
        return env.datasources["people"]

    def _ingested(self) -> "Datasource":
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql(
            "CREATE TABLE people(id INTEGER, region VARCHAR, name VARCHAR)"
        )
        exec.execute_raw_sql("INSERT INTO people VALUES (1,'a','x'),(2,'b','y')")
        datasource, _c, _i, _alt = create_datasource_from_table(
            exec, "people", None, root=True
        )
        return datasource

    def test_parsed_and_ingested_grains_are_spelled_the_same(self):
        # The point of the fix: ingest emitted a bare `id` here while the
        # parser emitted `local.id`, so every consumer had to guess.
        assert self._parsed("id").grain.component_order == ["local.id"]
        assert self._ingested().grain.component_order == ["local.id"]

    def test_ingest_property_keys_are_addresses(self):
        datasource = self._ingested()
        name_column = next(c for c in datasource.columns if c.alias == "name")
        assert name_column.concept.address == "local.name"

    def test_parsed_datasource_resolves(self):
        info = build_table_fk_info("people", self._parsed("id"), _DIALECT)
        assert info.key_raw_columns == ["id"]
        assert info.single_key_raw == "id"

    def test_ingested_datasource_resolves_identically(self):
        info = build_table_fk_info("people", self._ingested(), _DIALECT)
        assert info.key_raw_columns == ["id"]

    def test_composite_resolves_whole(self):
        info = build_table_fk_info("people", self._parsed("id, region"), _DIALECT)
        assert sorted(info.key_raw_columns) == ["id", "region"]
        # Composite: no single identity to offer, so no single-key FK target.
        assert info.single_key_raw is None

    def test_bare_default_namespace_component_still_resolves(self):
        # `id` and `local.id` name one concept — the same fallback
        # `Environment.__getitem__` applies, so a grain written the old bare
        # way keeps working.
        datasource = self._parsed("id")
        datasource.grain.component_order = ["id"]
        assert _grain_key_columns("people", datasource) == ["id"]

    def test_unresolvable_component_yields_no_key_not_a_short_one(self):
        # A partially-resolved composite would look like a single identity and
        # advertise a non-unique FK target; the whole grain drops instead.
        datasource = self._parsed("id, region")
        datasource.grain.component_order = ["local.id", "local.gone"]
        assert _grain_key_columns("people", datasource) == []


class TestStemHelpers:
    """Cover the short-stem rejection and token-length guard in _stem_related."""

    def test_short_stem_rejected(self):
        # _MIN_STEM_LEN is 3 — a 2-char stem must not match anything.
        assert _stem_related("ab", "abcdef") is False
        assert _stem_related("address", "ab") is False

    def test_compound_long_with_short_tokens_skipped(self):
        # Compound long stem has 1-char tokens that must be skipped (length
        # guard); the remaining tokens don't match the short stem, so result
        # is False — but the per-token skip branch was exercised.
        assert _stem_related("a_b_address", "phone") is False


class TestRollbackSwallow:
    """``_rollback`` must swallow rollback failures so callers stay clean."""

    def test_rollback_swallows_executor_failure(self):
        class _NoisyExec:
            class _Conn:
                def rollback(self):
                    raise RuntimeError("connection died")

            connection = _Conn()

        # No exception should escape.
        _rollback(_NoisyExec())


class TestMeasureOverlapSniffFailure:
    """Sniff queries that raise return None and roll back via _rollback."""

    def test_measure_overlap_returns_none_on_sql_error(self):
        # FailingExecutor.execute_raw_sql always raises; measure_overlap must
        # catch, warn, attempt rollback, and return None.
        exec = FailingExecutor(error=RuntimeError("sql blew up"))
        src = _info("fact", ["dim_id"], [])
        target = _info("dim", ["id"], ["id"])
        candidate = FKCandidate("fact", "dim_id", "dim", "id", "exact")
        assert measure_overlap(exec, src, candidate, target) is None
        # And the rollback path was hit.
        assert exec.connection.rolled_back is True


class TestTieBreakByReverseCoverage:
    """When two candidates tie on equal forward overlap and confidence, the
    reverse-coverage tie-break (_break_overlap_tie + _reverse_coverage) picks
    the parent whose key values are more densely used by the child."""

    def test_break_overlap_tie_picks_denser_parent(self):
        exec = Dialects.DUCK_DB.default_executor()
        # Two equally-named target dims; both fully contain `fact.id`.
        exec.execute_raw_sql("CREATE TABLE fact(id INTEGER, label VARCHAR)")
        exec.execute_raw_sql("INSERT INTO fact VALUES (1,'a'),(2,'b'),(3,'c')")
        # `dim_dense` exactly mirrors fact.id — reverse coverage 1.0.
        exec.execute_raw_sql("CREATE TABLE dim_dense(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO dim_dense VALUES (1),(2),(3)")
        # `dim_sparse` is a strict superset — reverse coverage 3/6 = 0.5.
        exec.execute_raw_sql("CREATE TABLE dim_sparse(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO dim_sparse VALUES (1),(2),(3),(4),(5),(6)")

        # `fact` has no own key, so its `id` column becomes an FK candidate.
        fact = _info("fact", ["id", "label"], [])
        dim_dense = _info("dim_dense", ["id"], ["id"])
        dim_sparse = _info("dim_sparse", ["id"], ["id"])

        inferred = infer_foreign_keys(
            [fact, dim_dense, dim_sparse], exec, IntrospectionLevel.FULL
        )
        assert len(inferred) == 1
        # Dense parent wins.
        assert inferred[0].to_table == "dim_dense"


class TestVerifyColumnContinuesOnNoneOverlap:
    """A sniff that returns None (all-null column) must let the loop advance
    to the next candidate."""

    def test_skip_unverifiable_candidate(self):
        exec = Dialects.DUCK_DB.default_executor()
        # `fact.dim_id` is all NULL → sniff returns None.
        exec.execute_raw_sql("CREATE TABLE fact(dim_id INTEGER)")
        exec.execute_raw_sql("INSERT INTO fact VALUES (NULL),(NULL)")
        exec.execute_raw_sql("CREATE TABLE dim(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO dim VALUES (1),(2)")

        fact = _info("fact", ["dim_id"], [])
        dim = _info("dim", ["id"], ["id"])
        # No accepted edge — but the continue branch was exercised.
        assert infer_foreign_keys([fact, dim], exec, IntrospectionLevel.FULL) == []


class TestFKCandidateTargetRef:
    def test_target_ref_is_table_dot_column(self):
        assert (
            FKCandidate("orders", "customer_id", "customers", "id", "exact").target_ref
            == "customers.id"
        )


class TestPartialInference:
    """Reverse-coverage decides whether an inferred FK is marked partial."""

    def test_full_mode_marks_complete_when_parent_fully_covered(self):
        exec = Dialects.DUCK_DB.default_executor()
        # Every customer has at least one order — reverse coverage is 1.0.
        exec.execute_raw_sql("CREATE TABLE customers(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO customers VALUES (1),(2)")
        exec.execute_raw_sql(
            "CREATE TABLE orders(order_id INTEGER, customer_id INTEGER)"
        )
        exec.execute_raw_sql("INSERT INTO orders VALUES (10,1),(11,2),(12,1)")

        customers = _info("customers", ["id"], ["id"])
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        inferred = infer_foreign_keys(
            [orders, customers], exec, IntrospectionLevel.FULL
        )
        assert len(inferred) == 1
        assert inferred[0].partial is False

    def test_full_mode_marks_partial_when_parent_keys_missing(self):
        exec = Dialects.DUCK_DB.default_executor()
        # Customer 3 has no orders — reverse coverage is 2/3, partial.
        exec.execute_raw_sql("CREATE TABLE customers(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO customers VALUES (1),(2),(3)")
        exec.execute_raw_sql(
            "CREATE TABLE orders(order_id INTEGER, customer_id INTEGER)"
        )
        exec.execute_raw_sql("INSERT INTO orders VALUES (10,1),(11,2)")

        customers = _info("customers", ["id"], ["id"])
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        inferred = infer_foreign_keys(
            [orders, customers], exec, IntrospectionLevel.FULL
        )
        assert len(inferred) == 1
        assert inferred[0].partial is True

    def test_fast_mode_defaults_partial_true(self):
        # Fast mode has no value evidence; default conservatively to partial.
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], None, IntrospectionLevel.FAST
        )
        assert len(inferred) == 1
        assert inferred[0].partial is True


class TestEnrichExplicitFKsPartial:
    """Explicit ``--fks`` start partial; reverse-coverage can upgrade them."""

    def test_complete_explicit_fk_is_flipped_to_non_partial(self):
        exec = Dialects.DUCK_DB.default_executor()
        exec.execute_raw_sql("CREATE TABLE customers(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO customers VALUES (1),(2)")
        exec.execute_raw_sql(
            "CREATE TABLE orders(order_id INTEGER, customer_id INTEGER)"
        )
        exec.execute_raw_sql("INSERT INTO orders VALUES (10,1),(11,2)")

        explicit = {"orders": {"customer_id": FKBinding("customers.id", partial=True)}}
        by_name = {
            "orders": _info(
                "orders", ["order_id", "customer_id"], ["order_id"], relation="orders"
            ),
            "customers": _info("customers", ["id"], ["id"], relation="customers"),
        }
        enrich_explicit_fks_partial(explicit, by_name, exec)
        assert explicit["orders"]["customer_id"].partial is False

    def test_partial_explicit_fk_stays_partial(self):
        exec = Dialects.DUCK_DB.default_executor()
        # Customer 3 has no orders.
        exec.execute_raw_sql("CREATE TABLE customers(id INTEGER)")
        exec.execute_raw_sql("INSERT INTO customers VALUES (1),(2),(3)")
        exec.execute_raw_sql(
            "CREATE TABLE orders(order_id INTEGER, customer_id INTEGER)"
        )
        exec.execute_raw_sql("INSERT INTO orders VALUES (10,1),(11,2)")

        explicit = {"orders": {"customer_id": FKBinding("customers.id", partial=True)}}
        by_name = {
            "orders": _info(
                "orders", ["order_id", "customer_id"], ["order_id"], relation="orders"
            ),
            "customers": _info("customers", ["id"], ["id"], relation="customers"),
        }
        enrich_explicit_fks_partial(explicit, by_name, exec)
        assert explicit["orders"]["customer_id"].partial is True

    def test_unknown_target_table_left_alone(self):
        # An --fks target outside the ingested set is skipped, not crashed.
        explicit = {"orders": {"customer_id": FKBinding("people.id", partial=True)}}
        by_name = {
            "orders": _info(
                "orders", ["order_id", "customer_id"], ["order_id"], relation="orders"
            ),
        }
        # executor=None would crash if we tried to sniff; the skip avoids it.
        enrich_explicit_fks_partial(explicit, by_name, executor=None)
        assert explicit["orders"]["customer_id"].partial is True


class TestInferredFKTargetRefRoleAlias:
    def test_target_ref_with_role_alias(self):
        fk = InferredFK(
            "customer",
            "c_first_shipto_date_sk",
            "date_dim",
            "d_date_sk",
            "stem",
            None,
            role_alias="first_shipto_date",
        )
        assert fk.target_ref == "date_dim.d_date_sk@first_shipto_date"


class TestMergeFKMaps:
    def test_explicit_overrides_inferred(self):
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], None, IntrospectionLevel.FAST
        )
        explicit = {"orders": {"customer_id": FKBinding("people.id", partial=True)}}
        merged = merge_fk_maps(inferred, explicit)
        assert merged["orders"]["customer_id"] == FKBinding("people.id", partial=True)

    def test_inferred_used_when_no_explicit(self):
        orders = _info("orders", ["order_id", "customer_id"], ["order_id"])
        customers = _info("customers", ["id", "name"], ["id"])
        inferred = infer_foreign_keys(
            [orders, customers], None, IntrospectionLevel.FAST
        )
        merged = merge_fk_maps(inferred, {})
        # Fast mode has no data evidence, so partial defaults to True.
        assert merged["orders"]["customer_id"] == FKBinding(
            "customers.id", partial=True
        )


def _fk_config(tmppath: Path) -> Path:
    setup_sql = tmppath / "setup.sql"
    setup_sql.write_text(
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR);\n"
        "CREATE TABLE orders (\n"
        "  order_id INTEGER PRIMARY KEY,\n"
        "  customer_id INTEGER,\n"
        "  total DOUBLE\n"
        ");\n"
        "INSERT INTO customers VALUES (1,'alice'),(2,'bob');\n"
        "INSERT INTO orders VALUES (10,1,99.5),(11,2,42.0),(12,1,10.0);"
    )
    config_file = tmppath / "trilogy.toml"
    config_file.write_text(
        '[engine]\ndialect = "duckdb"\n\n'
        f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
    )
    return config_file


def test_ingest_infers_fk_and_cross_table_query_resolves():
    """ingest with no --fks links the tables; a cross-table query then runs."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        config_file = _fk_config(tmppath)
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "customers,orders",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        orders_preql = (out_dir / "orders.preql").read_text()
        assert "import customers" in orders_preql

        query = tmppath / "query.preql"
        query.write_text(
            "import raw.orders as orders;\n\n"
            "select orders.customers.name, orders.total\n"
            "order by orders.total desc;\n"
        )
        result = runner.invoke(
            cli, ["run", str(query), "duckdb", "--config", str(config_file)]
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0


def _partial_fk_config(tmppath: Path) -> Path:
    """Customer 3 has no orders — orders is partial w.r.t. customer."""
    setup_sql = tmppath / "setup.sql"
    setup_sql.write_text(
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR);\n"
        "CREATE TABLE orders (\n"
        "  order_id INTEGER PRIMARY KEY,\n"
        "  customer_id INTEGER,\n"
        "  total DOUBLE\n"
        ");\n"
        "INSERT INTO customers VALUES (1,'alice'),(2,'bob'),(3,'carol');\n"
        "INSERT INTO orders VALUES (10,1,99.5),(11,2,42.0);"
    )
    config_file = tmppath / "trilogy.toml"
    config_file.write_text(
        '[engine]\ndialect = "duckdb"\n\n'
        f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
    )
    return config_file


def test_ingest_marks_inferred_fk_partial_when_parent_keys_missing():
    """Full-mode ingest emits ~customer_id when reverse coverage is < 100%."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        config_file = _partial_fk_config(tmppath)
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "customers,orders",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        orders_preql = (out_dir / "orders.preql").read_text()
        assert "customer_id: ~customers.id" in orders_preql


def test_ingest_marks_inferred_fk_complete_when_parent_fully_covered():
    """Full-mode ingest omits ~ when every parent key appears in the child."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        config_file = _fk_config(tmppath)
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "customers,orders",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        orders_preql = (out_dir / "orders.preql").read_text()
        # Both customer ids (1,2) appear in orders, so the FK is complete.
        assert "customer_id: customers.id" in orders_preql
        assert "~customers.id" not in orders_preql


def test_ingest_infers_fk_across_csv_files():
    """File sources participate in FK inference; the child imports the parent
    and a cross-file query resolves."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        customers_csv = tmppath / "customers.csv"
        customers_csv.write_text("customer_id,name\n1,alice\n2,bob\n", newline="\n")
        orders_csv = tmppath / "orders.csv"
        orders_csv.write_text(
            "order_id,customer_id,total\n10,1,99.5\n11,2,42.0\n12,1,10.0\n",
            newline="\n",
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"{customers_csv.as_posix()},{orders_csv.as_posix()}",
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        orders_preql = (out_dir / "orders.preql").read_text()
        assert "import customers" in orders_preql
        # All parent keys appear in orders, so the FK binds complete.
        assert "customer_id: customers.customer_id" in orders_preql

        query = tmppath / "query.preql"
        query.write_text(
            "import raw.orders as orders;\n\n"
            "select orders.customers.name, orders.total\n"
            "order by orders.total desc;\n"
        )
        result = runner.invoke(cli, ["run", str(query), "duckdb"])
        if result.exception:
            raise result.exception
        assert result.exit_code == 0


def test_ingest_infers_fk_from_file_child_to_table_parent():
    """A file child links to a warehouse-table parent in one ingest. FK
    inference used to see table records only, so this pairing produced no edge
    at all; it is also the only path where the two records are keyed
    differently (table by source name, file by datasource name)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        orders_csv = tmppath / "orders.csv"
        orders_csv.write_text(
            "order_id,customer_id,total\n10,1,99.5\n11,2,42.0\n12,1,10.0\n",
            newline="\n",
        )
        setup_sql = tmppath / "setup.sql"
        setup_sql.write_text(
            "CREATE TABLE customers (customer_id INTEGER PRIMARY KEY, name VARCHAR);\n"
            "INSERT INTO customers VALUES (1,'alice'),(2,'bob');"
        )
        config_file = tmppath / "trilogy.toml"
        config_file.write_text(
            '[engine]\ndialect = "duckdb"\n\n'
            f'[setup]\nsql = ["{setup_sql.as_posix()}"]\n'
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"customers,{orders_csv.as_posix()}",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        orders_preql = (out_dir / "orders.preql").read_text()
        assert "import customers" in orders_preql
        # Every customer has an order, so the edge binds complete.
        assert "customer_id: customers.customer_id" in orders_preql

        query = tmppath / "query.preql"
        query.write_text(
            "import raw.orders as orders;\n\n"
            "select orders.customers.name, sum(orders.total) -> spend\n"
            "order by spend desc;\n"
        )
        result = runner.invoke(
            cli, ["run", str(query), "duckdb", "--config", str(config_file)]
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0


def test_ingest_infers_fk_onto_alternate_key_csv():
    """A parent whose grain is a row-number `id` still links via its unique
    business key (the Lahman People shape)."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        people_csv = tmppath / "people.csv"
        # Ten people so the alternate key clears MIN_ALTERNATE_KEY_DISTINCT.
        people_csv.write_text(
            "id,player_id,birth_year\n"
            + "".join(f"{i},p{i},{1979 + i}\n" for i in range(1, 11)),
            newline="\n",
        )
        batting_csv = tmppath / "batting.csv"
        batting_csv.write_text(
            "player_id,year_id,hr\np1,2001,10\np2,2001,20\np1,2002,5\n",
            newline="\n",
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"{people_csv.as_posix()},{batting_csv.as_posix()}",
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        batting_preql = (out_dir / "batting.preql").read_text()
        assert "import people" in batting_preql
        # p3 never batted -> the FK is partial.
        assert "player_id: ~people.player_id" in batting_preql

        query = tmppath / "query.preql"
        query.write_text(
            "import raw.batting as batting;\n\n"
            "select batting.people.birth_year, sum(batting.hr) -> total_hr\n"
            "order by total_hr desc;\n"
        )
        result = runner.invoke(cli, ["run", str(query), "duckdb"])
        if result.exception:
            raise result.exception
        assert result.exit_code == 0


def test_ingest_infers_composite_fk_csv():
    """A composite-grain parent (team, year) links as a unit and the child
    imports it once."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        # Every column repeats so no single column is sample-unique; the
        # composite grains (team, year) / (player, year) must be elected.
        teams_csv = tmppath / "teams.csv"
        teams_csv.write_text(
            "team_id,year_id,team_name\n"
            "NYA,2001,Yankees\nNYA,2002,Yankees\n"
            "BOS,2001,RedSox\nBOS,2002,RedSox\n",
            newline="\n",
        )
        batting_csv = tmppath / "batting.csv"
        batting_csv.write_text(
            "player_id,year_id,team_id,hr\n"
            "p1,2001,NYA,10\np2,2001,BOS,20\np1,2002,NYA,10\np2,2002,BOS,20\n",
            newline="\n",
        )
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                f"{teams_csv.as_posix()},{batting_csv.as_posix()}",
                "--output",
                str(out_dir),
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0

        batting_preql = (out_dir / "batting.preql").read_text()
        assert batting_preql.count("import teams") == 1
        assert "team_id: teams.team_id" in batting_preql
        assert "year_id: teams.year_id" in batting_preql

        query = tmppath / "query.preql"
        query.write_text(
            "import raw.batting as batting;\n\n"
            "select batting.teams.team_name, sum(batting.hr) -> total_hr\n"
            "order by total_hr desc;\n"
        )
        result = runner.invoke(cli, ["run", str(query), "duckdb"])
        if result.exception:
            raise result.exception
        assert result.exit_code == 0


def test_ingest_no_infer_fks_leaves_tables_disconnected():
    """--infer-level off keeps the historical independent-datasource output."""
    with tempfile.TemporaryDirectory() as tmpdir:
        tmppath = Path(tmpdir)
        config_file = _fk_config(tmppath)
        out_dir = tmppath / "raw"

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "ingest",
                "customers,orders",
                "duckdb",
                "--config",
                str(config_file),
                "--output",
                str(out_dir),
                "--infer-level",
                "off",
            ],
        )
        if result.exception:
            raise result.exception
        assert result.exit_code == 0
        assert "import customers" not in (out_dir / "orders.preql").read_text()


def test_identifier_suffix_is_fk_like():
    from trilogy.scripts.ingest_helpers.fk_inference import _fk_stem

    assert _fk_stem("policy_identifier") == "policy"
    assert _fk_stem("claim_amount_identifier") == "claim_amount"
    assert _fk_stem("identifier") == ""
