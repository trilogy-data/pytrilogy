from trilogy import parse
from trilogy.core.domain_edges import (
    BindingEdge,
    DomainEdge,
    DomainRelation,
    EdgeProvenance,
    EdgeScope,
    FDEdge,
    ResolvedRelation,
    declared_edge_from_join,
)
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.domain_minting import (
    assemble_full_graph,
    mint_binding_edges,
    mint_fd_edges,
    mint_structural_edges,
)
from trilogy.core.enums import JoinType
from trilogy.core.models.environment.environment import Environment


def subset(source: str, target: str, **kwargs) -> DomainEdge:
    return DomainEdge(
        source=source, target=target, relation=DomainRelation.SUBSET, **kwargs
    )


def equal(source: str, target: str, **kwargs) -> DomainEdge:
    return DomainEdge(
        source=source, target=target, relation=DomainRelation.EQUAL, **kwargs
    )


def incomparable(source: str, target: str, **kwargs) -> DomainEdge:
    return DomainEdge(
        source=source, target=target, relation=DomainRelation.INCOMPARABLE, **kwargs
    )


def test_declared_edge_translation():
    edge = declared_edge_from_join(
        "anchor", "sub", JoinType.LEFT_OUTER, EdgeScope.GLOBAL
    )
    assert edge is not None
    assert (edge.source, edge.target, edge.relation) == (
        "sub",
        "anchor",
        DomainRelation.SUBSET,
    )
    for scope in EdgeScope:
        edge = declared_edge_from_join("a", "b", JoinType.EQUAL, scope)
        assert edge is not None and edge.relation is DomainRelation.EQUAL
        edge = declared_edge_from_join("a", "b", JoinType.FULL, scope)
        assert edge is not None and edge.relation is DomainRelation.INCOMPARABLE
    assert (
        declared_edge_from_join("a", "b", JoinType.INNER, EdgeScope.STATEMENT) is None
    )


def test_registry_derivations():
    graph = DomainGraph.from_scoped_joins(
        [
            (("anchor", "opt", JoinType.LEFT_OUTER), EdgeScope.STATEMENT),
            (("a", "b", JoinType.EQUAL), EdgeScope.GLOBAL),
            (("c", "d", JoinType.FULL), EdgeScope.STATEMENT),
        ]
    )
    assert graph.canonical_map() == {"opt": "anchor", "a": "b", "c": "d"}
    assert graph.subset_sources() == {"opt"}
    assert graph.subset_join_map() == {"opt": "anchor"}
    assert graph.left_anchor_keys() == {"anchor"}
    # EQUAL and INCOMPARABLE endpoints both veto the outer-join upgrade
    assert graph.outer_relation_keys() == {"b", "d"}
    # ... but only the EQUAL key may narrow once completeness is proven
    assert graph.equal_narrowable_keys() == {"b"}
    assert graph.incomparable_keys() == {"d"}
    assert graph.join_key_groups() == {
        "anchor": {"anchor", "opt"},
        "b": {"a", "b"},
        "d": {"c", "d"},
    }


def test_equal_key_also_statement_union_keeps_veto():
    # the same key authored as a global merge AND a statement union join keeps
    # the never-narrow veto (statement declaration wins)
    graph = DomainGraph.from_scoped_joins(
        [
            (("a", "b", JoinType.FULL), EdgeScope.STATEMENT),
            (("a", "b", JoinType.FULL), EdgeScope.GLOBAL),
        ]
    )
    # dedup keeps the first (statement) declaration
    assert graph.equal_narrowable_keys() == set()
    assert graph.outer_relation_keys() == {"b"}


def test_chained_collapse_matches_declaration_order():
    graph = DomainGraph.from_scoped_joins(
        [
            (("a", "b", JoinType.LEFT_OUTER), EdgeScope.STATEMENT),
            (("a", "c", JoinType.LEFT_OUTER), EdgeScope.STATEMENT),
        ]
    )
    # `a` anchors both LEFT relations: both optionals collapse onto it
    assert graph.canonical_map() == {"b": "a", "c": "a"}
    assert graph.subset_sources() == {"b", "c"}
    assert graph.join_key_groups() == {"a": {"a", "b", "c"}}


def test_declared_subset_pairs_is_the_one_scan_the_others_derive_from():
    graph = DomainGraph(
        [
            subset("sub", "anchor_a"),
            subset("sub", "anchor_b"),
            subset("other", "anchor_a"),
            subset("structural", "anchor_a", provenance=EdgeProvenance.STRUCTURAL),
            equal("eq_a", "eq_b"),
        ]
    )
    # edge order, declared SUBSET only
    assert graph.declared_subset_pairs() == [
        ("sub", "anchor_a"),
        ("sub", "anchor_b"),
        ("other", "anchor_a"),
    ]
    assert graph.declared_subset_anchors() == {
        "sub": {"anchor_a", "anchor_b"},
        "other": {"anchor_a"},
    }
    assert graph.subset_sources() == {
        source for source, _ in graph.declared_subset_pairs()
    }
    assert graph.left_anchor_keys() == {
        graph.canonical(target) for _, target in graph.declared_subset_pairs()
    }

    graph.add_edge(subset("late", "anchor_c"))
    assert graph.declared_subset_pairs()[-1] == ("late", "anchor_c")
    assert graph.declared_subset_anchors()["late"] == {"anchor_c"}
    assert "late" in graph.subset_sources()


def test_relation_resolution():
    graph = DomainGraph(
        edges=[
            subset("a", "b"),
            subset("b", "c"),
            equal("c", "d"),
            incomparable("x", "y"),
        ]
    )
    assert graph.relation("a", "c") is ResolvedRelation.SUBSET
    assert graph.relation("c", "a") is ResolvedRelation.SUPERSET
    assert graph.relation("c", "d") is ResolvedRelation.EQUAL
    # subset reachability crosses the ≡-class: a ⊑ b ⊑ c ≡ d
    assert graph.relation("a", "d") is ResolvedRelation.SUBSET
    assert graph.relation("x", "y") is ResolvedRelation.INCOMPARABLE
    assert graph.relation("a", "x") is ResolvedRelation.UNKNOWN
    # mutual subset edges resolve as EQUAL
    mutual = DomainGraph(edges=[subset("m", "n"), subset("n", "m")])
    assert mutual.relation("m", "n") is ResolvedRelation.EQUAL


def test_proven_subset_ignores_incomparable():
    """Rule B's proof query: ⊑ reachability consults containment evidence even
    where an authored ∦ would short-circuit ``relation``; same-class (≡) and
    unrelated pairs stay unproven."""
    graph = DomainGraph(
        edges=[
            subset("a", "b", provenance=EdgeProvenance.STRUCTURAL),
            subset("b", "c", provenance=EdgeProvenance.STRUCTURAL),
            incomparable("a", "c", scope=EdgeScope.STATEMENT),
            equal("c", "d"),
            incomparable("x", "y", scope=EdgeScope.STATEMENT),
        ]
    )
    assert graph.relation("a", "c") is ResolvedRelation.INCOMPARABLE
    assert graph.proven_subset("a", "c")
    assert graph.proven_subset("a", "d")
    assert not graph.proven_subset("c", "a")
    assert not graph.proven_subset("x", "y")
    assert not graph.proven_subset("c", "d")


def test_fd_closure_transitive():
    graph = DomainGraph(
        fd_edges=[
            FDEdge(determinants=frozenset({"a"}), dependent="b"),
            FDEdge(determinants=frozenset({"b"}), dependent="c"),
        ]
    )
    assert graph.determines({"a"}, "c")
    assert not graph.determines({"c"}, "a")


def test_fd_composite_and_equivalence():
    graph = DomainGraph(
        edges=[equal("a", "a2")],
        fd_edges=[FDEdge(determinants=frozenset({"a", "b"}), dependent="c")],
    )
    # the composite FD fires through the ≡-class member
    assert graph.determines({"a2", "b"}, "c")
    assert not graph.determines({"a2"}, "c")


def test_fd_minimal_folds_chain_and_equal_class():
    graph = DomainGraph(
        edges=[equal("b", "b2")],
        fd_edges=[
            FDEdge(determinants=frozenset({"a"}), dependent="b"),
            FDEdge(determinants=frozenset({"b"}), dependent="c"),
        ],
    )
    assert graph.fd_minimal(["a", "c"]) == {"a"}
    assert graph.fd_minimal(["c", "b2", "a"]) == {"a"}
    assert graph.fd_minimal(["b", "x"]) == {"b", "x"}


def test_fd_minimal_memo_tracks_new_edges():
    graph = DomainGraph()
    assert graph.fd_minimal(["a", "b"]) == {"a", "b"}
    graph.add_fd(FDEdge(determinants=frozenset({"a"}), dependent="b"))
    assert graph.fd_minimal(["a", "b"]) == {"a"}


def test_covers_stops_at_a_partial_binding():
    """`id -> user` is one user per item whether or not `items` binds `user`
    completely; only a complete binding says the items' rows hold every user."""
    fds = [
        FDEdge(determinants=frozenset({"id"}), dependent="order"),
        FDEdge(determinants=frozenset({"id"}), dependent="user"),
        FDEdge(determinants=frozenset({"user"}), dependent="state"),
    ]
    graph = DomainGraph(
        binding_edges=[
            BindingEdge("items", "items", "id"),
            BindingEdge("items", "items", "order"),
            BindingEdge("items", "items", "user", complete=False),
            BindingEdge("users", "users", "user"),
            BindingEdge("users", "users", "state"),
        ],
        fd_edges=fds,
    )
    assert graph.determines({"id"}, "user")
    assert graph.determines({"id"}, "state")
    assert graph.covers({"id"}, "order")
    assert not graph.covers({"id"}, "user")
    assert not graph.covers({"id"}, "state")
    assert graph.covers({"user"}, "state")


def test_binding_fd_holds_model_wide():
    """A `~` binding bounds a value's domain, not its uniqueness: the FD it
    declares holds globally."""
    graph = DomainGraph(
        binding_edges=[
            BindingEdge("partial_source", "partial_source", "k", complete=False),
            BindingEdge("partial_source", "partial_source", "v", complete=True),
        ],
        fd_edges=[
            FDEdge(
                determinants=frozenset({"k"}),
                dependent="v",
                provenance=EdgeProvenance.BINDING,
                scope="partial_source",
            )
        ],
    )
    assert graph.determines({"k"}, "v")


def test_arm_fd_carries_its_discriminator():
    """An arm is unique on its grain only among its own rows, so the FD it
    mints is determined by the grain and the discriminator it binds."""
    env, _ = parse(
        "key species string;\n"
        "key city enum<string>['A', 'B'];\n"
        "key tree_id string;\n"
        "partial datasource arm_a (species, city, tree_id) grain (species)"
        " complete where city = 'A' address arm_a;"
    )
    fds = {fd.dependent: fd.determinants for fd in mint_fd_edges(env)}
    assert fds["local.tree_id"] == frozenset({"local.species", "local.city"})
    assert "local.city" not in fds


def test_overlay_does_not_mutate_base():
    base = DomainGraph(edges=[equal("a", "b")])
    overlay = base.with_overlay([subset("c", "a")])
    assert len(base.edges) == 1
    assert overlay.relation("c", "b") is ResolvedRelation.SUBSET
    assert base.relation("c", "b") is ResolvedRelation.UNKNOWN


def test_contradiction_lint():
    graph = DomainGraph(edges=[subset("a", "b")])
    assert graph.contradicts(incomparable("a", "b")) is not None
    assert graph.contradicts(equal("a", "b")) is None
    declared_against_union = DomainGraph(edges=[incomparable("a", "b")])
    assert declared_against_union.contradicts(equal("a", "b")) is not None
    # declaring the reverse of a conditioned (filtered) structural subset is
    # the reversed-operands author error
    structural = DomainGraph(
        edges=[
            subset(
                "rs.k",
                "a.aid",
                provenance=EdgeProvenance.STRUCTURAL,
                condition="cond",
            )
        ]
    )
    assert structural.contradicts(subset("a.aid", "rs.k")) is not None
    assert structural.contradicts(subset("rs.k", "a.aid")) is None


MODEL = """
key aid int;
property aid.name string;

datasource a_source (
    aid: aid,
    name: name
)
grain (aid)
address a_table;

datasource partial_source (
    aid: ~aid
)
grain (aid)
address b_table;

auto filtered <- filter aid where aid > 2;

with rs as
select aid where name = 'x';

with aliased as
select aid as renamed where name = 'y';
"""

SCOPED_BODY_MODEL = """
key aid int;
key bid int;
property aid.av float;
property bid.bv float;

datasource a_source (aid: aid, av: av) grain (aid) address a_table;
datasource b_source (bid: bid, bv: bv) grain (bid) address b_table;

with joined as
union join aid = bid
select aid as k, sum(av) as sa, sum(bv) as sb;
"""


def test_scoped_join_body_mints_no_output_edges():
    """A scoped join in a rowset body collapses join-group members onto one
    rendered key — a FULL body key is the UNION of both members, a proper
    superset of either — so neither ≡ nor ⊑ against the single content
    concept holds and no edge may be minted (a lying ≡ let rule B narrow the
    outer readback FULL and drop union-only rows)."""
    env, _ = parse(SCOPED_BODY_MODEL)
    assert not [e for e in mint_structural_edges(env) if e.source.startswith("joined.")]


def test_mint_structural_edges():
    env, _ = parse(MODEL)
    edges = {(e.source, e.target, e.relation) for e in mint_structural_edges(env)}
    assert ("local.filtered", "local.aid", DomainRelation.SUBSET) in edges
    filtered_edge = next(
        e for e in mint_structural_edges(env) if e.source == "local.filtered"
    )
    assert filtered_edge.condition is not None
    assert filtered_edge.provenance is EdgeProvenance.STRUCTURAL
    rowset_edges = [e for e in mint_structural_edges(env) if e.source.startswith("rs.")]
    assert rowset_edges, "rowset outputs should mint structural edges"
    assert all(
        e.relation is DomainRelation.SUBSET and e.condition is not None
        for e in rowset_edges
    ), "filtered rowset body means every output is a conditioned subset"
    # a pure alias is the identity image: value-EQUAL to its argument, so the
    # aliased-rowset chain proves aliased.renamed ⊑ aid end to end
    graph = assemble_full_graph(env, DomainGraph())
    assert ("local._aliased_renamed", "local.aid", DomainRelation.EQUAL) in {
        (e.source, e.target, e.relation) for e in graph.edges
    }
    assert graph.proven_subset("aliased.renamed", "local.aid")


def test_mint_binding_and_fd_edges():
    env, _ = parse(MODEL)
    bindings = mint_binding_edges(env)
    by_key = {(b.datasource, b.concept): b for b in bindings}
    assert by_key[("a_source", "local.aid")].complete
    assert not by_key[("partial_source", "local.aid")].complete
    fds = mint_fd_edges(env)
    declared = [f for f in fds if f.provenance is EdgeProvenance.DECLARED]
    assert any(
        f.determinants == frozenset({"local.aid"}) and f.dependent == "local.name"
        for f in declared
    )
    grain_scoped = [f for f in fds if f.scope == "a_source"]
    assert any(f.dependent == "local.name" for f in grain_scoped)


def test_assemble_full_graph_grain_fd_globalizes_via_complete_binding():
    env, _ = parse(MODEL)
    declared = DomainGraph()
    graph = assemble_full_graph(env, declared)
    # a_source binds aid and name completely at grain(aid): aid -> name holds
    # globally through the complete-binding rule (and via the property key)
    assert graph.determines({"local.aid"}, "local.name")
    assert graph.binding_sources("local.aid") >= {"a_source", "partial_source"}


def test_build_environment_carries_domain_graph():
    env, _ = parse(MODEL)
    build_env = env.materialize_for_select()
    graph = build_env.domain_graph
    assert graph.determines({"local.aid"}, "local.name")
    assert any(
        e.provenance is EdgeProvenance.STRUCTURAL and e.source == "local.filtered"
        for e in graph.edges
    )


def test_author_lint_reversed_merge_operands():
    import pytest

    from trilogy.core.exceptions import InvalidSyntaxException

    # `filtered` is a conditioned structural subset of `aid`; declaring `aid`
    # as the subset side reverses the provable direction
    with pytest.raises(InvalidSyntaxException, match="reversed operands"):
        parse(MODEL + "\nmerge aid into ~filtered;")
    # the consistent direction is fine
    env, _ = parse(MODEL + "\nmerge filtered into ~aid;")
    assert ("local.aid", "local.filtered", JoinType.LEFT_OUTER) in env.merges


def test_a_column_removed_in_place_is_minted_afresh():
    env = Environment()
    env.parse("""key id int; property id.name string;
        datasource things (id: id, name: name) grain (id) address things;""")
    held = {e.concept for e in assemble_full_graph(env, DomainGraph()).binding_edges}
    assert held == {"local.id", "local.name"}
    env.parse("auto doubled <- id * 2;")
    kept = assemble_full_graph(env, DomainGraph())
    assert {e.concept for e in kept.binding_edges} == held
    env.datasources["things"].columns.pop()
    env.parse("auto tripled <- id * 3;")
    moved = assemble_full_graph(env, DomainGraph())
    assert {e.concept for e in moved.binding_edges} == {"local.id"}
    assert not [e for e in moved.fd_edges if e.scope == "things"]
