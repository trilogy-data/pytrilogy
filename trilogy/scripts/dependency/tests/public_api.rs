//! Exercises the crate the way an external Rust consumer does — only through
//! `trilogy_parser::*`, with default features (no pyo3). Anything this file
//! cannot reach is not actually published API, whatever the internal comments
//! claim.

use pest::Parser;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use trilogy_parser::{
    parse_file, parse_imports, resolve_concepts, AddressKind, ConceptOrigin, DataType,
    Derivation, FileSystemLoader, ParseError, PersistMode, Purpose, Rule, ScalarType,
    TrilogyParser,
};

#[test]
fn full_grammar_parser_is_reachable() {
    let pairs = TrilogyParser::parse(Rule::start, "const x <- 5;\nselect x + 1 -> y;")
        .expect("full trilogy syntax should parse");
    assert!(pairs.count() > 0);
}

#[test]
fn parse_error_rule_is_nameable() {
    // `ParseError::PestError` carries `pest::error::Error<Rule>`; a consumer must
    // be able to name `Rule` to destructure it.
    let err = parse_file("this is not trilogy at all @@@").unwrap_err();
    match err {
        ParseError::PestError(inner) => {
            let _: &pest::error::Error<Rule> = &inner;
        }
        other => panic!("expected a pest error, got {other:?}"),
    }
}

#[test]
fn datasource_metadata_is_public() {
    let parsed = parse_file(
        r#"
        key order_id int;
        root partial datasource orders (
            order_id: order_id
        )
        grain (order_id)
        address warehouse.orders
        partition by order_id;
        "#,
    )
    .unwrap();

    let ds = &parsed.datasources[0];
    assert_eq!(ds.name, "orders");
    assert_eq!(ds.address.as_deref(), Some("warehouse.orders"));
    assert_eq!(ds.address_kind, AddressKind::Literal);
    assert_eq!(ds.address_kind.as_str(), "literal");
    assert!(ds.is_root);
    assert!(ds.is_partial);
    assert!(ds.is_partitioned);
}

#[test]
fn import_and_persist_surfaces_are_public() {
    let imports = parse_imports("import models.orders as ord;\nfrom .models.customer import cid;")
        .unwrap();
    assert_eq!(imports.len(), 2);
    assert_eq!(imports[0].raw_path, "models.orders");
    assert_eq!(imports[0].alias.as_deref(), Some("ord"));
    assert_eq!(imports[1].raw_path, "models.customer");

    let parsed = parse_file("persist orders;").unwrap();
    assert_eq!(parsed.persists[0].mode, PersistMode::Persist);
    assert_eq!(parsed.persists[0].target_datasource, "orders");
}

#[test]
fn concepts_resolve_to_datatypes() {
    let text = "import std.money;
key id int;
property id.price numeric(15,2)::usd;
metric total <- sum(price);
auto half <- price / 2;
select id, upper(id::string) -> label, count(price) -> priced;";
    let resolved = resolve_concepts(text, None, &FileSystemLoader).unwrap();
    assert!(resolved.diagnostics.is_empty(), "{:?}", resolved.diagnostics);
    let half = resolved.get("half").unwrap();
    assert_eq!(half.datatype_text, "numeric(15,2)::usd");
    assert_eq!((half.purpose, half.derivation), (Purpose::Property, Derivation::Basic));
    let total = resolved.get("local.total").unwrap();
    assert_eq!((total.purpose, total.derivation), (Purpose::Metric, Derivation::Aggregate));
    let label = resolved.get("label").unwrap();
    assert_eq!(label.datatype, DataType::Scalar { ty: ScalarType::String });
    assert_eq!(label.origin, ConceptOrigin::Select);
    assert_eq!(resolved.get("priced").unwrap().datatype_text, "int");
}

#[test]
fn concepts_resolve_through_in_memory_imports() {
    let mut files = HashMap::new();
    files.insert(PathBuf::from("model/customer.preql"), "key id int;\nproperty id.joined datetime;".to_string());
    let text = "import customer as customer;\nauto year <- customer.joined.year;";
    let resolved = resolve_concepts(text, Some(Path::new("model/orders.preql")), &files).unwrap();
    assert_eq!(resolved.get("customer.joined").unwrap().datatype_text, "datetime");
    assert_eq!(resolved.get("year").unwrap().datatype_text, "int::year");
    assert_eq!(resolved.get("customer.joined.year").unwrap().origin, ConceptOrigin::AutoDerived);
}

#[test]
fn an_unresolved_name_is_unknown_not_guessed() {
    let resolved = resolve_concepts("auto x <- missing + 1;", None, &FileSystemLoader).unwrap();
    assert_eq!(resolved.get("x").unwrap().datatype_text, "unknown");
    assert_eq!(resolved.diagnostics[0].message, "Undefined concept: missing");
    assert_eq!(resolved.diagnostics[0].line, 1);
}

#[test]
fn row_number_is_refused() {
    for text in ["key x int;\nauto z <- row_number(x) over (order by x asc);", "key x int;\nauto z <- row_number x order by x asc;"] {
        let resolved = resolve_concepts(text, None, &FileSystemLoader).unwrap();
        assert_eq!(resolved.get("z").unwrap().datatype_text, "unknown");
        assert!(resolved.diagnostics[0].message.ends_with("Use rank or dense_rank."));
    }
}
